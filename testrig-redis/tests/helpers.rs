//! Docker tests for the `set_json`, `xadd` and `flush_slice` helpers.

mod common;

use std::collections::HashMap;
use std::time::Duration;

use serde_json::json;
use testrig_redis::{Redis, flush_slice, set_json, xadd};

const UNREACHABLE: &str = "redis://127.0.0.1:1";

async fn xrange(url: &str, stream: &str) -> Vec<(String, HashMap<String, String>)> {
    let mut c = common::conn(url).await;
    redis::cmd("XRANGE")
        .arg(stream)
        .arg("-")
        .arg("+")
        .query_async(&mut c)
        .await
        .expect("XRANGE")
}

#[tokio::test(flavor = "multi_thread")]
async fn set_json_with_lease_stores_json_readable_by_raw_get() {
    let lease = testrig::acquire(Redis::new()).await.expect("acquire");
    let key = lease.key("json");

    set_json(&lease, &key, &json!({"a": 1}))
        .await
        .expect("set_json");

    let raw = common::get(lease.url(), &key).await.expect("key exists");
    let parsed: serde_json::Value = serde_json::from_str(&raw).expect("valid json");
    assert_eq!(parsed, json!({"a": 1}));
    lease.release().await.expect("release");
}

#[tokio::test(flavor = "multi_thread")]
async fn set_json_with_raw_url_stores_json_readable_by_raw_get() {
    let lease = testrig::acquire(Redis::new()).await.expect("acquire");
    let key = lease.key("json-url");
    let url = lease.url().to_owned();

    set_json(url.as_str(), &key, &json!({"a": 1}))
        .await
        .expect("set_json");

    let raw = common::get(&url, &key).await.expect("key exists");
    let parsed: serde_json::Value = serde_json::from_str(&raw).expect("valid json");
    assert_eq!(parsed, json!({"a": 1}));
    lease.release().await.expect("release");
}

#[tokio::test(flavor = "multi_thread")]
async fn xadd_returns_ms_seq_id_and_fields_appear_in_xrange() {
    let lease = testrig::acquire(Redis::new()).await.expect("acquire");
    let stream = lease.key("stream");

    let id = xadd(&lease, &stream, &[("k", "v"), ("n", "1")])
        .await
        .expect("xadd");

    let (ms, seq) = id.split_once('-').expect("id is <ms>-<seq>");
    assert!(ms.parse::<u64>().is_ok(), "ms part numeric: {id}");
    assert!(seq.parse::<u64>().is_ok(), "seq part numeric: {id}");
    let entries = xrange(lease.url(), &stream).await;
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].0, id);
    assert_eq!(
        entries[0].1,
        HashMap::from([
            ("k".to_owned(), "v".to_owned()),
            ("n".to_owned(), "1".to_owned())
        ])
    );
    lease.release().await.expect("release");
}

#[tokio::test(flavor = "multi_thread")]
async fn flush_slice_deletes_own_keys_and_spares_other_lease() {
    let lease = testrig::acquire(Redis::new()).await.expect("acquire");
    let other = testrig::acquire(Redis::new()).await.expect("acquire");
    let url = lease.url().to_owned();
    let raw_key = lease.key("raw");
    let stream = lease.key("stream");
    let other_key = other.key("keep");
    common::set(&url, &raw_key, "v").await;
    xadd(&lease, &stream, &[("k", "v")]).await.expect("xadd");
    common::set(other.url(), &other_key, "keep").await;

    flush_slice(&lease).await.expect("flush_slice");

    let pattern = format!("{}*", lease.prefix());
    let left = common::scan_keys(&url, &pattern).await;
    assert_eq!(left.len(), 0, "keys left: {left:?}");
    assert_eq!(
        common::get(other.url(), &other_key).await.as_deref(),
        Some("keep")
    );
    flush_slice(&lease)
        .await
        .expect("second flush on empty slice");
    lease.release().await.expect("release");
    other.release().await.expect("release");
}

#[tokio::test(flavor = "multi_thread")]
async fn set_json_to_unreachable_url_errs_naming_key_within_3s() {
    let result = tokio::time::timeout(
        Duration::from_secs(3),
        set_json(UNREACHABLE, "my-key", &json!({"a": 1})),
    )
    .await
    .expect("returned within 3s, no hang");

    let err = result.expect_err("unreachable server");
    assert!(err.to_string().starts_with("set_json my-key:"), "{err}");
}
