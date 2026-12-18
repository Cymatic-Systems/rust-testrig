//! Integration tests for the redis assertions: real containers via Docker.

mod common;

use std::time::{Duration, Instant};

use common::{del, expire, hset, set, warm, xadd_raw};
use serde_json::{Value, json};
use testrig::acquire;
use testrig::assert::json_subset;
use testrig_redis::Redis;
use testrig_redis::assert::{
    assert_key_absent, assert_key_exists, assert_key_expires_within, assert_stream_entry,
};

const SHORT: Duration = Duration::from_millis(500);
const LONG: Duration = Duration::from_secs(5);
const LATER: Duration = Duration::from_millis(300);

/// Run `fut` on its own task and return its panic text.
async fn panic_text(fut: impl Future<Output = ()> + Send + 'static) -> String {
    let err = tokio::spawn(fut).await.expect_err("assertion should panic");
    let payload = err.into_panic();
    payload
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| payload.downcast_ref::<&str>().map(|s| (*s).to_owned()))
        .expect("string panic payload")
}

#[tokio::test(flavor = "multi_thread")]
async fn key_exists_passes_for_key_set_before_the_call() {
    let lease = acquire(Redis::new()).await.unwrap();
    let key = lease.key("a");
    set(lease.url(), &key, "v").await;

    assert_key_exists(&lease, &key).await;

    lease.release().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn key_exists_passes_when_key_appears_300ms_later() {
    let lease = acquire(Redis::new()).await.unwrap();
    let (url, key) = (lease.url().to_owned(), lease.key("later"));
    warm(&url).await;
    let (u, k) = (url.clone(), key.clone());
    tokio::spawn(async move {
        tokio::time::sleep(LATER).await;
        set(&u, &k, "v").await;
    });

    assert_key_exists(&lease, &key).within(LONG).await;

    lease.release().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn key_exists_works_with_raw_url_string() {
    let lease = acquire(Redis::new()).await.unwrap();
    let url = lease.url().to_owned();
    let key = lease.key("raw");
    set(&url, &key, "v").await;

    assert_key_exists(url.as_str(), &key).await;

    lease.release().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn key_exists_panics_for_missing_key_with_report() {
    let lease = acquire(Redis::new()).await.unwrap();
    let url = lease.url().to_owned();
    let key = lease.key("nope");
    warm(&url).await;
    let k = key.clone();

    let text = panic_text(async move {
        assert_key_exists(url.as_str(), &k).within(SHORT).await;
    })
    .await;

    assert!(text.contains("assert_key_exists"), "{text}");
    assert!(text.contains(&format!("key {key}")), "{text}");
    assert!(text.contains("key exists"), "{text}");
    assert!(text.contains("missing"), "{text}");
    lease.release().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn key_absent_passes_for_missing_key() {
    let lease = acquire(Redis::new()).await.unwrap();

    assert_key_absent(&lease, &lease.key("nope")).await;

    lease.release().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn key_absent_panics_naming_key_and_value_when_key_stays() {
    let lease = acquire(Redis::new()).await.unwrap();
    let (url, key) = (lease.url().to_owned(), lease.key("stays"));
    set(&url, &key, "still-here").await;
    let k = key.clone();

    let text = panic_text(async move {
        assert_key_absent(url.as_str(), &k).within(SHORT).await;
    })
    .await;

    assert!(text.contains("assert_key_absent"), "{text}");
    assert!(text.contains(&format!("key {key}")), "{text}");
    assert!(text.contains("still-here"), "{text}");
    lease.release().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn key_absent_passes_when_key_is_deleted_300ms_later() {
    let lease = acquire(Redis::new()).await.unwrap();
    let (url, key) = (lease.url().to_owned(), lease.key("going"));
    set(&url, &key, "v").await;
    let (u, k) = (url.clone(), key.clone());
    tokio::spawn(async move {
        tokio::time::sleep(LATER).await;
        del(&u, &k).await;
    });

    assert_key_absent(&lease, &key).within(LONG).await;

    lease.release().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn with_value_json_subset_passes_on_superset_and_fails_on_other_value() {
    let lease = acquire(Redis::new()).await.unwrap();
    let url = lease.url().to_owned();
    let ok = lease.key("paid");
    let bad = lease.key("open");
    set(&url, &ok, r#"{"status":"paid","x":1}"#).await;
    set(&url, &bad, r#"{"status":"open"}"#).await;
    warm(&url).await;

    assert_key_exists(url.as_str(), &ok)
        .with_value(json_subset(json!({"status": "paid"})))
        .await;
    let u = url.clone();
    let text = panic_text(async move {
        assert_key_exists(u.as_str(), &bad)
            .with_value(json_subset(json!({"status": "paid"})))
            .within(SHORT)
            .await;
    })
    .await;

    assert!(text.contains("open"), "{text}");
    lease.release().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn with_value_closure_matches_plain_string_as_json_string() {
    let lease = acquire(Redis::new()).await.unwrap();
    let url = lease.url().to_owned();
    let key = lease.key("plain");
    set(&url, &key, "hello").await;

    assert_key_exists(url.as_str(), &key)
        .with_value(move |v: &Value| *v == json!("hello"))
        .await;

    lease.release().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn hash_key_fails_with_value_matcher_and_passes_without() {
    let lease = acquire(Redis::new()).await.unwrap();
    let url = lease.url().to_owned();
    let key = lease.key("h");
    hset(&url, &key, "f", "v").await;
    warm(&url).await;

    assert_key_exists(url.as_str(), &key).await;
    let (u, k) = (url.clone(), key.clone());
    let text = panic_text(async move {
        assert_key_exists(u.as_str(), &k)
            .with_value(move |_: &Value| true)
            .within(SHORT)
            .await;
    })
    .await;

    assert!(text.contains("type=hash"), "{text}");
    lease.release().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn expires_within_passes_for_ttl_30_and_for_expire_set_300ms_later() {
    let lease = acquire(Redis::new()).await.unwrap();
    let url = lease.url().to_owned();
    let (now, later) = (lease.key("ttl"), lease.key("ttl-later"));
    set(&url, &now, "v").await;
    expire(&url, &now, 30).await;
    set(&url, &later, "v").await;
    warm(&url).await;
    let (u, k) = (url.clone(), later.clone());
    tokio::spawn(async move {
        tokio::time::sleep(LATER).await;
        expire(&u, &k, 30).await;
    });

    assert_key_expires_within(url.as_str(), &now, Duration::from_secs(60)).await;
    assert_key_expires_within(url.as_str(), &later, Duration::from_secs(60))
        .within(LONG)
        .await;

    lease.release().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn expires_within_fails_for_long_ttl_no_ttl_and_missing_key() {
    let lease = acquire(Redis::new()).await.unwrap();
    let url = lease.url().to_owned();
    let (long, none, gone) = (lease.key("long"), lease.key("none"), lease.key("gone"));
    set(&url, &long, "v").await;
    expire(&url, &long, 100).await;
    set(&url, &none, "v").await;
    warm(&url).await;

    let mut texts = Vec::new();
    for key in [long, none, gone] {
        let u = url.clone();
        texts.push(
            panic_text(async move {
                assert_key_expires_within(u.as_str(), &key, Duration::from_secs(60))
                    .within(SHORT)
                    .await;
            })
            .await,
        );
    }

    assert!(texts[0].contains("ttl="), "{}", texts[0]);
    assert!(texts[1].contains("no expiry"), "{}", texts[1]);
    assert!(texts[2].contains("missing"), "{}", texts[2]);
    lease.release().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn stream_entry_passes_for_entry_added_before_and_300ms_after() {
    let lease = acquire(Redis::new()).await.unwrap();
    let url = lease.url().to_owned();
    let (before, after) = (lease.key("s-before"), lease.key("s-after"));
    xadd_raw(&url, &before, &[("a", "1")]).await;
    warm(&url).await;
    let (u, s) = (url.clone(), after.clone());
    tokio::spawn(async move {
        tokio::time::sleep(LATER).await;
        xadd_raw(&u, &s, &[("a", "1")]).await;
    });

    assert_stream_entry(url.as_str(), &before).await;
    assert_stream_entry(url.as_str(), &after).within(LONG).await;

    lease.release().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn stream_with_value_passes_if_any_entry_matches_and_fails_listing_entries() {
    let lease = acquire(Redis::new()).await.unwrap();
    let url = lease.url().to_owned();
    let (hit, miss) = (lease.key("s-hit"), lease.key("s-miss"));
    xadd_raw(&url, &hit, &[("status", "open")]).await;
    xadd_raw(&url, &hit, &[("status", "paid")]).await;
    xadd_raw(&url, &miss, &[("status", "open")]).await;
    xadd_raw(&url, &miss, &[("status", "void")]).await;
    warm(&url).await;

    assert_stream_entry(url.as_str(), &hit)
        .with_value(json_subset(json!({"status": "paid"})))
        .await;
    let u = url.clone();
    let text = panic_text(async move {
        assert_stream_entry(u.as_str(), &miss)
            .with_value(json_subset(json!({"status": "paid"})))
            .within(SHORT)
            .await;
    })
    .await;

    assert!(text.contains("id="), "{text}");
    assert!(text.contains("fields="), "{text}");
    assert!(text.contains("fields ⊇"), "{text}");
    lease.release().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn stream_report_shows_last_20_of_25_and_missing_stream_names_stream() {
    let lease = acquire(Redis::new()).await.unwrap();
    let url = lease.url().to_owned();
    let (many, gone) = (lease.key("s-many"), lease.key("s-gone"));
    let mut ids = Vec::new();
    for i in 0..25 {
        let id = testrig_redis::xadd(url.as_str(), &many, &[("n", &i.to_string())])
            .await
            .expect("xadd");
        ids.push(id);
    }
    warm(&url).await;

    let u = url.clone();
    let text = panic_text(async move {
        assert_stream_entry(u.as_str(), &many)
            .with_value(json_subset(json!({"status": "paid"})))
            .within(SHORT)
            .await;
    })
    .await;
    let u = url.clone();
    let g = gone.clone();
    let missing = panic_text(async move {
        assert_stream_entry(u.as_str(), &g).within(SHORT).await;
    })
    .await;

    assert!(text.contains("observed 25 entries"), "{text}");
    assert!(text.contains("5 earlier entries not shown"), "{text}");
    for shown in &ids[5..] {
        assert!(text.contains(&format!("id={shown} ")), "{text}");
    }
    for first in &ids[..5] {
        assert!(!text.contains(&format!("id={first} ")), "{text}");
    }
    assert!(missing.contains(&format!("stream {gone}")), "{missing}");
    lease.release().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn unreachable_server_panics_with_error_in_report_in_time() {
    let url = "redis://127.0.0.1:1";

    let bound = SHORT + Duration::from_millis(1500);

    let started = Instant::now();
    let text = panic_text(async move {
        assert_key_exists(url, "k").within(SHORT).await;
    })
    .await;
    assert!(text.contains("error:"), "{text}");
    assert!(started.elapsed() < bound, "took {:?}", started.elapsed());

    let started = Instant::now();
    let text = panic_text(async move {
        assert_key_absent(url, "k").within(SHORT).await;
    })
    .await;
    assert!(text.contains("error:"), "{text}");
    assert!(started.elapsed() < bound, "took {:?}", started.elapsed());

    let started = Instant::now();
    let text = panic_text(async move {
        assert_key_expires_within(url, "k", Duration::from_secs(60))
            .within(SHORT)
            .await;
    })
    .await;
    assert!(text.contains("error:"), "{text}");
    assert!(started.elapsed() < bound, "took {:?}", started.elapsed());

    let started = Instant::now();
    let text = panic_text(async move {
        assert_stream_entry(url, "s").within(SHORT).await;
    })
    .await;
    assert!(text.contains("error:"), "{text}");
    assert!(started.elapsed() < bound, "took {:?}", started.elapsed());
}

#[tokio::test(flavor = "multi_thread")]
async fn binary_key_value_passes_exists_and_shows_lossy_text_on_mismatch() {
    let lease = acquire(Redis::new()).await.unwrap();
    let url = lease.url().to_owned();
    let key = lease.key("bin");
    common::set_bytes(&url, &key, &[0xff, 0xfe]).await;

    assert_key_exists(&lease, &key).within(LONG).await;

    let u = url.clone();
    let k = key.clone();
    let text = panic_text(async move {
        assert_key_exists(u.as_str(), &k)
            .with_value(|v: &Value| v == "nope")
            .within(SHORT)
            .await;
    })
    .await;
    assert!(text.contains("type=string"), "{text}");
    assert!(text.contains('\u{fffd}'), "{text}");
    lease.release().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn stream_with_binary_entry_still_matches_the_other_entry() {
    let lease = acquire(Redis::new()).await.unwrap();
    let url = lease.url().to_owned();
    let stream = lease.key("bin-stream");
    common::xadd_bytes(&url, &stream, "blob", &[0xff, 0xfe]).await;
    xadd_raw(&url, &stream, &[("status", "paid")]).await;

    assert_stream_entry(&lease, &stream)
        .with_value(json_subset(json!({"status": "paid"})))
        .within(LONG)
        .await;
    lease.release().await.unwrap();
}
