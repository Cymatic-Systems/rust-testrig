//! Integration tests for `acquire`, `acquire_fresh` and `Lease`.
// the fake has no real awaits; `async fn` keeps the trait impl readable.
#![allow(clippy::unused_async_trait_impl)]

use std::sync::{Arc, Mutex};

use testrig::{
    Component, ComponentKey, RigError, Scope, SliceId, StartContext, acquire, acquire_fresh,
};

type Log = Arc<Mutex<Vec<String>>>;

struct Fake {
    tag: &'static str,
    log: Log,
    fail_start: bool,
    fail_slice: bool,
}

impl Fake {
    fn new(tag: &'static str) -> (Self, Log) {
        let log = Log::default();
        let fake = Self {
            tag,
            log: Arc::clone(&log),
            fail_start: false,
            fail_slice: false,
        };
        (fake, log)
    }

    fn record(&self, entry: String) {
        self.log.lock().unwrap().push(entry);
    }
}

impl Component for Fake {
    type Handle = String;
    type Slice = String;

    fn key(&self) -> ComponentKey {
        ComponentKey::new("fake").field("tag", self.tag)
    }

    async fn start(&self, ctx: &mut StartContext) -> Result<String, RigError> {
        let scope = match ctx.scope() {
            Scope::Shared => "shared",
            Scope::Fresh => "fresh",
            _ => "other",
        };
        self.record(format!("start:{scope}:{}", ctx.key()));
        if self.fail_start {
            return Err(RigError::Config("start failed".into()));
        }
        Ok(self.tag.to_owned())
    }

    async fn slice(&self, handle: &String, id: &SliceId) -> Result<String, RigError> {
        self.record(format!("slice:{id}"));
        if self.fail_slice {
            return Err(RigError::Slice("slice failed".into()));
        }
        Ok(format!("{handle}/{id}"))
    }

    async fn release(&self, slice: String) -> Result<(), RigError> {
        self.record(format!("release:{slice}"));
        Ok(())
    }
}

fn entries(log: &Log) -> Vec<String> {
    log.lock().unwrap().clone()
}

#[tokio::test]
async fn acquire_derefs_to_slice_for_its_id() {
    let (fake, _log) = Fake::new("a1");

    let lease = acquire(fake).await.unwrap();

    let expected = format!("a1/{}", lease.id());
    assert_eq!(*lease, expected);
    assert_eq!(lease.handle(), "a1");
}

#[tokio::test]
async fn acquire_passes_shared_scope_and_component_key() {
    let (fake, log) = Fake::new("shared-key");
    let key = fake.key();

    let _lease = acquire(fake).await.unwrap();

    assert_eq!(entries(&log)[0], format!("start:shared:{key}"));
}

#[tokio::test]
async fn acquire_fresh_passes_fresh_scope() {
    let (fake, log) = Fake::new("fresh-key");
    let key = fake.key();

    let _lease = acquire_fresh(fake).await.unwrap();

    assert_eq!(entries(&log)[0], format!("start:fresh:{key}"));
}

#[tokio::test]
async fn each_acquire_gets_distinct_slice_id_and_calls_start() {
    let (first, first_log) = Fake::new("distinct");
    let (second, second_log) = Fake::new("distinct");

    let a = acquire(first).await.unwrap();
    let b = acquire(second).await.unwrap();

    assert_ne!(a.id(), b.id());
    assert!(entries(&first_log)[0].starts_with("start:"));
    assert!(entries(&second_log)[0].starts_with("start:"));
}

#[tokio::test]
async fn start_error_is_returned_and_slice_not_called() {
    let (mut fake, log) = Fake::new("start-fail");
    fake.fail_start = true;

    let result = acquire(fake).await;

    assert!(matches!(result, Err(RigError::Config(ref m)) if m == "start failed"));
    assert!(entries(&log).iter().all(|e| !e.starts_with("slice:")));
}

#[tokio::test]
async fn slice_error_is_returned() {
    let (mut fake, _log) = Fake::new("slice-fail");
    fake.fail_slice = true;

    let result = acquire(fake).await;

    assert!(matches!(result, Err(RigError::Slice(ref e)) if e.to_string() == "slice failed"));
}

#[tokio::test]
async fn release_calls_component_release_once_with_slice() {
    let (fake, log) = Fake::new("rel");
    let lease = acquire(fake).await.unwrap();
    let slice = (*lease).clone();

    lease.release().await.unwrap();

    let releases: Vec<String> = entries(&log)
        .into_iter()
        .filter(|e| e.starts_with("release:"))
        .collect();
    assert_eq!(releases, vec![format!("release:{slice}")]);
}

#[tokio::test]
async fn dropping_lease_does_not_call_release() {
    let (fake, log) = Fake::new("drop");
    let lease = acquire(fake).await.unwrap();

    drop(lease);

    assert!(entries(&log).iter().all(|e| !e.starts_with("release:")));
}

#[tokio::test(flavor = "multi_thread")]
async fn acquire_future_is_send() {
    let (fake, _log) = Fake::new("send");

    let lease = tokio::spawn(acquire(fake)).await.unwrap().unwrap();

    assert!(lease.starts_with("send/"));
}
