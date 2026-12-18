//! Integration tests for the testcontainers adapter: real containers via Docker.
// the components only forward to `ctx.run`; `slice` has no real awaits.
#![allow(clippy::unused_async_trait_impl)]

use std::collections::HashMap;
use std::time::Duration;

use testrig::testcontainers::bollard::{
    Docker,
    errors::Error as BollardError,
    query_parameters::{ListContainersOptionsBuilder, RemoveContainerOptionsBuilder},
};
use testrig::testcontainers::{
    GenericImage, ImageExt,
    core::{IntoContainerPort, WaitFor},
};
use testrig::{
    Component, ComponentKey, RigError, Running, SliceId, StartContext, acquire, acquire_fresh,
};

const REDIS_PORT: u16 = 6379;

/// Redis with a per-test nonce so tests never share a shared-scope container.
struct Redis {
    nonce: SliceId,
}

impl Redis {
    fn new() -> Self {
        Self {
            nonce: SliceId::random(),
        }
    }

    fn key_string(&self) -> String {
        self.key().to_string()
    }
}

impl Component for Redis {
    type Handle = Running;
    type Slice = ();

    fn key(&self) -> ComponentKey {
        ComponentKey::new("redis-test").field("nonce", self.nonce.as_str())
    }

    async fn start(&self, ctx: &mut StartContext) -> Result<Running, RigError> {
        ctx.run(
            GenericImage::new("redis", "7-alpine")
                .with_exposed_port(REDIS_PORT.tcp())
                .with_wait_for(WaitFor::message_on_stdout("Ready to accept connections")),
        )
        .await
    }

    async fn slice(&self, _handle: &Running, _id: &SliceId) -> Result<(), RigError> {
        Ok(())
    }
}

/// Container that prints a marker and exits non-zero before becoming ready.
struct Crashing {
    nonce: SliceId,
}

impl Component for Crashing {
    type Handle = Running;
    type Slice = ();

    fn key(&self) -> ComponentKey {
        ComponentKey::new("crashing-test").field("nonce", self.nonce.as_str())
    }

    async fn start(&self, ctx: &mut StartContext) -> Result<Running, RigError> {
        ctx.run(
            GenericImage::new("alpine", "3")
                .with_wait_for(WaitFor::message_on_stdout("never"))
                .with_cmd(["sh", "-c", "echo testrig-boom; exit 3"]),
        )
        .await
    }

    async fn slice(&self, _handle: &Running, _id: &SliceId) -> Result<(), RigError> {
        Ok(())
    }
}

fn docker() -> Docker {
    Docker::connect_with_defaults().expect("connect to docker")
}

/// Removes containers for the given keys on drop, also when a test panics.
struct Cleanup(Vec<String>);

impl Drop for Cleanup {
    fn drop(&mut self) {
        // Drop cannot await; block this worker (tests are multi_thread).
        tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(async {
                for key in &self.0 {
                    cleanup(key).await;
                }
            });
        });
    }
}

/// Force-remove every container carrying this key's label.
async fn cleanup(key: &str) {
    // no panics here: this runs in Drop, maybe while unwinding
    let docker = match Docker::connect_with_defaults() {
        Ok(docker) => docker,
        Err(err) => return eprintln!("cleanup: cannot connect to docker: {err}"),
    };
    let ids = match ids_for_key(&docker, key).await {
        Ok(ids) => ids,
        Err(err) => return eprintln!("cleanup: cannot list containers: {err}"),
    };
    for id in ids {
        let options = RemoveContainerOptionsBuilder::new().force(true).build();
        // already-gone containers are fine
        let _ = docker.remove_container(&id, Some(options)).await;
    }
}

async fn ids_for_key(docker: &Docker, key: &str) -> Result<Vec<String>, BollardError> {
    let filters = HashMap::from([("label".to_owned(), vec![format!("testrig.key={key}")])]);
    let options = ListContainersOptionsBuilder::new()
        .all(true)
        .filters(&filters)
        .build();
    let containers = docker.list_containers(Some(options)).await?;
    Ok(containers.into_iter().filter_map(|c| c.id).collect())
}

fn is_not_found(err: &BollardError) -> bool {
    matches!(
        err,
        BollardError::DockerResponseServerError {
            status_code: 404,
            ..
        }
    )
}

/// Wait until inspect reports 404; panics if the container lingers.
async fn assert_gone(docker: &Docker, id: &str) {
    for _ in 0..50 {
        match docker.inspect_container(id, None).await {
            Err(err) if is_not_found(&err) => return,
            Err(err) => panic!("unexpected inspect error: {err}"),
            Ok(_) => tokio::time::sleep(Duration::from_millis(200)).await,
        }
    }
    panic!("container {id} still exists");
}

#[tokio::test(flavor = "multi_thread")]
async fn shared_acquire_reuses_one_container() {
    let component = Redis::new();
    let key = component.key_string();
    let _cleanup = Cleanup(vec![key.clone()]);

    let first = acquire(Redis {
        nonce: component.nonce.clone(),
    })
    .await
    .unwrap();
    let second = acquire(Redis {
        nonce: component.nonce.clone(),
    })
    .await
    .unwrap();

    let first_id = first.handle().id().to_owned();
    assert_eq!(first_id, second.handle().id());
    let info = docker().inspect_container(&first_id, None).await.unwrap();
    assert_eq!(
        info.name.as_deref(),
        Some(format!("/testrig-{key}").as_str())
    );
    let address = first.handle().address(REDIS_PORT).unwrap();
    tokio::net::TcpStream::connect(address).await.unwrap();

    drop((first, second));
}

#[tokio::test(flavor = "multi_thread")]
async fn shared_concurrent_acquires_start_one_container() {
    let component = Redis::new();
    let key = component.key_string();
    let _cleanup = Cleanup(vec![key.clone()]);

    let tasks: Vec<_> = (0..8)
        .map(|_| {
            let nonce = component.nonce.clone();
            tokio::spawn(async move { acquire(Redis { nonce }).await.unwrap() })
        })
        .collect();
    let mut leases = Vec::new();
    for task in tasks {
        leases.push(task.await.unwrap());
    }

    let first_id = leases[0].handle().id().to_owned();
    assert!(leases.iter().all(|l| l.handle().id() == first_id));
    assert_eq!(
        ids_for_key(&docker(), &key)
            .await
            .expect("list containers")
            .len(),
        1
    );

    drop(leases);
}

#[tokio::test(flavor = "multi_thread")]
async fn distinct_keys_get_distinct_containers() {
    let a = Redis::new();
    let b = Redis::new();
    let _cleanup = Cleanup(vec![a.key_string(), b.key_string()]);

    let lease_a = acquire(Redis {
        nonce: a.nonce.clone(),
    })
    .await
    .unwrap();
    let lease_b = acquire(Redis {
        nonce: b.nonce.clone(),
    })
    .await
    .unwrap();

    assert_ne!(lease_a.handle().id(), lease_b.handle().id());

    drop((lease_a, lease_b));
}

#[tokio::test(flavor = "multi_thread")]
async fn fresh_container_removed_when_lease_drops() {
    let component = Redis::new();
    let key = component.key_string();
    let _cleanup = Cleanup(vec![key.clone()]);
    let lease = acquire_fresh(component).await.unwrap();
    let id = lease.handle().id().to_owned();
    docker().inspect_container(&id, None).await.unwrap();

    drop(lease);

    assert_gone(&docker(), &id).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn fresh_has_session_label_and_differs_from_shared() {
    let component = Redis::new();
    let key = component.key_string();
    let _cleanup = Cleanup(vec![key.clone()]);
    let shared = acquire(Redis {
        nonce: component.nonce.clone(),
    })
    .await
    .unwrap();

    let fresh = acquire_fresh(component).await.unwrap();

    assert_ne!(shared.handle().id(), fresh.handle().id());
    let docker = docker();
    let shared_info = docker
        .inspect_container(shared.handle().id(), None)
        .await
        .unwrap();
    let fresh_info = docker
        .inspect_container(fresh.handle().id(), None)
        .await
        .unwrap();
    let shared_labels = shared_info.config.unwrap().labels.unwrap();
    let fresh_labels = fresh_info.config.unwrap().labels.unwrap();
    assert_eq!(
        fresh_labels.get("testrig.scope").map(String::as_str),
        Some("fresh")
    );
    assert_eq!(fresh_labels.get("testrig.key"), Some(&key));
    assert!(fresh_labels.contains_key("testrig.session"));
    assert_eq!(
        shared_labels.get("testrig.scope").map(String::as_str),
        Some("shared")
    );
    assert_eq!(shared_labels.get("testrig.key"), Some(&key));

    drop((shared, fresh));
}

#[tokio::test(flavor = "multi_thread")]
async fn untrusted_shared_container_is_replaced() {
    let component = Redis::new();
    let key = component.key_string();
    let _cleanup = Cleanup(vec![key.clone()]);
    let first = acquire(Redis {
        nonce: component.nonce.clone(),
    })
    .await
    .unwrap();
    let first_id = first.handle().id().to_owned();
    // Same rule as testrig's lock dir: TESTRIG_LOCK_DIR, else /tmp/testrig.
    let lock_dir = std::env::var("TESTRIG_LOCK_DIR")
        .ok()
        .filter(|dir| !dir.is_empty())
        .unwrap_or_else(|| "/tmp/testrig".into());
    let lock = std::path::Path::new(&lock_dir).join(format!("{key}.lock"));

    std::fs::write(&lock, "bogus").unwrap();
    let second = acquire(component).await.unwrap();

    assert_ne!(first_id, second.handle().id());
    assert_gone(&docker(), &first_id).await;

    drop((first, second));
}

#[tokio::test(flavor = "multi_thread")]
async fn start_failure_reports_log_tail() {
    let component = Crashing {
        nonce: SliceId::random(),
    };
    let key = component.key().to_string();
    let _cleanup = Cleanup(vec![key.clone()]);

    let result = acquire_fresh(component).await;

    // `Lease` is not `Debug`-required; match instead of `unwrap_err`.
    let log_tail = match result {
        Ok(_) => panic!("start should fail"),
        Err(RigError::Start { log_tail, .. } | RigError::StartTimeout { log_tail, .. }) => log_tail,
        Err(other) => panic!("unexpected error: {other}"),
    };
    assert!(
        log_tail.contains("testrig-boom"),
        "log_tail was: {log_tail}"
    );
}
