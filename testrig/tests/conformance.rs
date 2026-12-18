//! Self-test for `testrig::conformance::run`: a correct component passes, a
//! component whose slices share one store fails the isolation check.
// the components only forward to `ctx.run`; the impls have no real awaits.
#![allow(clippy::unused_async_trait_impl)]

use std::collections::HashMap;
use std::sync::{LazyLock, Mutex};

use testrig::conformance::{self, Conformance};
use testrig::testcontainers::bollard::{
    Docker,
    query_parameters::{ListContainersOptionsBuilder, RemoveContainerOptionsBuilder},
};
use testrig::testcontainers::{
    GenericImage,
    core::{IntoContainerPort, WaitFor},
};
use testrig::{BoxError, Component, ComponentKey, RigError, Running, SliceId, StartContext};

/// In-process stand-in for the tool's data, keyed by whatever each impl picks.
static STORE: LazyLock<Mutex<HashMap<String, Vec<String>>>> = LazyLock::new(Mutex::default);

async fn start_redis(ctx: &mut StartContext) -> Result<Running, RigError> {
    ctx.run(
        GenericImage::new("redis", "7-alpine")
            .with_exposed_port(6379.tcp())
            .with_wait_for(WaitFor::message_on_stdout("Ready to accept connections")),
    )
    .await
}

fn push(key: &str, value: &str) {
    STORE
        .lock()
        .unwrap()
        .entry(key.to_owned())
        .or_default()
        .push(value.to_owned());
}

fn items(key: &str) -> Vec<String> {
    STORE.lock().unwrap().get(key).cloned().unwrap_or_default()
}

/// One nonce per test process: `component()` keeps the same key on every call,
/// while the two components and parallel test runs still get distinct keys.
static NONCE: LazyLock<SliceId> = LazyLock::new(SliceId::random);

/// Keys data by slice id: slices are isolated.
struct Correct;

impl Component for Correct {
    type Handle = Running;
    type Slice = String;

    fn key(&self) -> ComponentKey {
        ComponentKey::new("conformance-correct").field("nonce", NONCE.as_str())
    }

    async fn start(&self, ctx: &mut StartContext) -> Result<Running, RigError> {
        start_redis(ctx).await
    }

    async fn slice(&self, _handle: &Running, id: &SliceId) -> Result<String, RigError> {
        Ok(format!("correct-{}", id.as_str()))
    }

    async fn release(&self, slice: String) -> Result<(), RigError> {
        STORE.lock().unwrap().remove(&slice);
        Ok(())
    }
}

impl Conformance for Correct {
    fn component() -> Self {
        Self
    }

    async fn write(slice: &String, value: &str) -> Result<(), BoxError> {
        push(slice, value);
        Ok(())
    }

    async fn read(slice: &String) -> Result<Vec<String>, BoxError> {
        Ok(items(slice))
    }
}

/// Every slice reads and writes one fixed key: slices leak into each other.
struct Leaky;

impl Component for Leaky {
    type Handle = Running;
    type Slice = String;

    fn key(&self) -> ComponentKey {
        ComponentKey::new("conformance-leaky").field("nonce", NONCE.as_str())
    }

    async fn start(&self, ctx: &mut StartContext) -> Result<Running, RigError> {
        start_redis(ctx).await
    }

    async fn slice(&self, _handle: &Running, id: &SliceId) -> Result<String, RigError> {
        Ok(id.as_str().to_owned())
    }
}

impl Conformance for Leaky {
    fn component() -> Self {
        Self
    }

    async fn write(_slice: &String, value: &str) -> Result<(), BoxError> {
        push("leaky-shared", value);
        Ok(())
    }

    async fn read(_slice: &String) -> Result<Vec<String>, BoxError> {
        Ok(items("leaky-shared"))
    }
}

/// Removes the shared container of a key on drop, also when a test panics.
struct Cleanup(String);

impl Drop for Cleanup {
    fn drop(&mut self) {
        // Drop cannot await; block this worker (tests are multi_thread).
        tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(remove_by_key(&self.0));
        });
    }
}

/// Force-remove every container carrying this key's label.
async fn remove_by_key(key: &str) {
    // no panics here: this runs in Drop, maybe while unwinding
    let docker = match Docker::connect_with_defaults() {
        Ok(docker) => docker,
        Err(err) => return eprintln!("cleanup: cannot connect to docker: {err}"),
    };
    let filters = HashMap::from([("label".to_owned(), vec![format!("testrig.key={key}")])]);
    let options = ListContainersOptionsBuilder::new()
        .all(true)
        .filters(&filters)
        .build();
    let containers = match docker.list_containers(Some(options)).await {
        Ok(containers) => containers,
        Err(err) => return eprintln!("cleanup: cannot list containers: {err}"),
    };
    for id in containers.into_iter().filter_map(|c| c.id) {
        let options = RemoveContainerOptionsBuilder::new().force(true).build();
        // already-gone containers are fine
        let _ = docker.remove_container(&id, Some(options)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn correct_component_conforms() {
    let _cleanup = Cleanup(Correct.key().to_string());
    conformance::run::<Correct>().await;
}

#[tokio::test(flavor = "multi_thread")]
#[should_panic(expected = "sees data of slice")]
async fn leaky_component_fails_isolation() {
    let _cleanup = Cleanup(Leaky.key().to_string());
    conformance::run::<Leaky>().await;
}
