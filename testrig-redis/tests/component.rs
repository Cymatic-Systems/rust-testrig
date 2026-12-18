//! Integration tests for the redis component: real containers via Docker.

mod common;

use std::time::{Duration, Instant};

use common::{conn, docker, get, ids_for_key, remove_container_serving, scan_keys, set, set_many};
use testrig::{Component, RigError, acquire, acquire_fresh};
use testrig_redis::Redis;

#[tokio::test(flavor = "multi_thread")]
async fn fresh_lease_has_redis_url_and_answers_ping() {
    let lease = acquire_fresh(Redis::new()).await.unwrap();

    let pong: String = redis::cmd("PING")
        .query_async(&mut conn(lease.url()).await)
        .await
        .unwrap();

    assert!(lease.url().starts_with("redis://"), "url {}", lease.url());
    assert_eq!(pong, "PONG");
    lease.release().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn two_leases_have_distinct_prefixes_and_isolated_values() {
    let a = acquire(Redis::new()).await.unwrap();
    let b = acquire(Redis::new()).await.unwrap();

    set(a.url(), &a.key("shared-name"), "from-a").await;
    set(b.url(), &b.key("shared-name"), "from-b").await;

    assert_ne!(a.prefix(), b.prefix());
    for prefix in [a.prefix(), b.prefix()] {
        assert_eq!(prefix.len(), 14, "prefix {prefix}");
        assert!(
            prefix.starts_with('t') && prefix.ends_with(':'),
            "prefix {prefix}"
        );
    }
    assert_eq!(a.key("orders:1"), format!("{}orders:1", a.prefix()));
    assert_eq!(
        get(a.url(), &a.key("shared-name")).await.as_deref(),
        Some("from-a")
    );
    assert_eq!(
        get(b.url(), &b.key("shared-name")).await.as_deref(),
        Some("from-b")
    );
    a.release().await.unwrap();
    b.release().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn release_deletes_all_prefixed_keys_and_keeps_other_leases_keys() {
    let a = acquire(Redis::new()).await.unwrap();
    let b = acquire(Redis::new()).await.unwrap();
    let url = a.url().to_owned();
    let (pa, pb) = (a.prefix().to_owned(), b.prefix().to_owned());
    set_many(&url, &pa, 1200).await;
    set(&url, &b.key("keep"), "kept").await;
    assert_eq!(scan_keys(&url, &format!("{pa}*")).await.len(), 1200);

    let released = a.release().await;

    released.unwrap();
    assert_eq!(
        scan_keys(&url, &format!("{pa}*")).await,
        Vec::<String>::new()
    );
    assert_eq!(
        get(&url, &format!("{pb}keep")).await.as_deref(),
        Some("kept")
    );
    b.release().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn release_without_keys_returns_ok() {
    let lease = acquire(Redis::new()).await.unwrap();

    let released = lease.release().await;

    released.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn release_after_container_removed_returns_slice_error_within_timeout() {
    let lease = acquire_fresh(Redis::new()).await.unwrap();
    remove_container_serving(&docker(), lease.url()).await;

    let start = Instant::now();
    let released = lease.release().await;

    assert!(
        matches!(released, Err(RigError::Slice(_))),
        "got {released:?}"
    );
    assert!(
        start.elapsed() < Duration::from_secs(25),
        "release took {:?}",
        start.elapsed()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn two_acquires_share_one_container() {
    let a = acquire(Redis::new()).await.unwrap();
    let b = acquire(Redis::new()).await.unwrap();
    let key = Redis::new().key().to_string();

    let ids = ids_for_key(&docker(), &key).await;

    assert_eq!(ids.len(), 1, "containers for key: {ids:?}");
    assert_eq!(a.url(), b.url());
    a.release().await.unwrap();
    b.release().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn second_lease_on_reused_container_can_set_and_get() {
    let first = acquire(Redis::new()).await.unwrap();
    let second = acquire(Redis::new()).await.unwrap();

    set(second.url(), &second.key("reuse"), "rv").await;

    assert_eq!(
        get(second.url(), &second.key("reuse")).await.as_deref(),
        Some("rv")
    );
    first.release().await.unwrap();
    second.release().await.unwrap();
}
