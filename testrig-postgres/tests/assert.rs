//! Integration tests for the postgres assertions: real containers via Docker.

#[allow(dead_code)]
mod common;

use std::time::Duration;

use common::{TempDir, query};
use serde_json::{Value, json};
use testrig::assert::json_subset;
use testrig::{Lease, acquire_fresh};
use testrig_postgres::Postgres;
use testrig_postgres::assert::{assert_row_count, assert_row_exists, assert_table_empty};

const SHORT: Duration = Duration::from_millis(500);

/// Fresh slice with an empty `orders(id, status)` table.
async fn orders_slice() -> (Lease<Postgres>, TempDir) {
    let dir = TempDir::new();
    dir.write(
        "01_orders.sql",
        "CREATE TABLE orders (id serial primary key, status text);",
    );
    let lease = acquire_fresh(Postgres::new("17-alpine").migrations(dir.path()))
        .await
        .unwrap();
    (lease, dir)
}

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
async fn row_exists_passes_for_row_inserted_300ms_later_with_json_subset() {
    let (lease, _dir) = orders_slice().await;
    let url = lease.url().to_owned();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(300)).await;
        query(&url, "INSERT INTO orders (status) VALUES ('placed')").await;
    });

    assert_row_exists(
        lease.url(),
        "orders",
        json_subset(json!({"status": "placed"})),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn row_exists_passes_with_closure_matcher() {
    let (lease, _dir) = orders_slice().await;
    query(lease.url(), "INSERT INTO orders (status) VALUES ('placed')").await;

    assert_row_exists(lease.url(), "orders", |row: &Value| {
        row["status"] == "placed"
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn row_exists_failure_report_names_assertion_table_matcher_and_rows() {
    let (lease, _dir) = orders_slice().await;
    query(lease.url(), "INSERT INTO orders (status) VALUES ('placed')").await;
    let url = lease.url().to_owned();

    let text = panic_text(async move {
        assert_row_exists(
            url.as_str(),
            "orders",
            json_subset(json!({"status": "shipped"})),
        )
        .within(SHORT)
        .await;
    })
    .await;

    assert!(text.contains("assert_row_exists"), "{text}");
    assert!(text.contains("table orders"), "{text}");
    assert!(text.contains(r#"⊇ {"status":"shipped"}"#), "{text}");
    assert!(text.contains(r#""status":"placed""#), "{text}");
}

#[tokio::test(flavor = "multi_thread")]
async fn row_count_passes_when_equal() {
    let (lease, _dir) = orders_slice().await;
    query(
        lease.url(),
        "INSERT INTO orders (status) VALUES ('a'), ('b')",
    )
    .await;

    assert_row_count(lease.url(), "orders", 2).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn row_count_failure_report_shows_last_count() {
    let (lease, _dir) = orders_slice().await;
    query(
        lease.url(),
        "INSERT INTO orders (status) VALUES ('a'), ('b')",
    )
    .await;
    let url = lease.url().to_owned();

    let text = panic_text(async move {
        assert_row_count(url.as_str(), "orders", 5)
            .within(SHORT)
            .await;
    })
    .await;

    assert!(text.contains("table orders"), "{text}");
    assert!(text.contains('2'), "{text}");
    assert!(text.contains('5'), "{text}");
}

#[tokio::test(flavor = "multi_thread")]
async fn table_empty_passes_on_empty_table() {
    let (lease, _dir) = orders_slice().await;

    assert_table_empty(lease.url(), "orders").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn table_empty_failure_lists_rows() {
    let (lease, _dir) = orders_slice().await;
    query(lease.url(), "INSERT INTO orders (status) VALUES ('placed')").await;
    let url = lease.url().to_owned();

    let text = panic_text(async move {
        assert_table_empty(url.as_str(), "orders")
            .within(SHORT)
            .await;
    })
    .await;

    assert!(text.contains("table orders"), "{text}");
    assert!(text.contains(r#""status":"placed""#), "{text}");
}

#[tokio::test(flavor = "multi_thread")]
async fn missing_table_report_shows_error_text() {
    let (lease, _dir) = orders_slice().await;
    let url = lease.url().to_owned();

    let text = panic_text(async move {
        assert_row_count(url.as_str(), "no_such_table", 0)
            .within(SHORT)
            .await;
    })
    .await;

    assert!(text.contains("no_such_table"), "{text}");
    assert!(text.contains("does not exist"), "{text}");
}

#[tokio::test(flavor = "multi_thread")]
async fn assertions_accept_plain_url_string() {
    let (lease, _dir) = orders_slice().await;
    query(lease.url(), "INSERT INTO orders (status) VALUES ('placed')").await;
    let url: &str = lease.url();

    assert_row_exists(url, "orders", json_subset(json!({"status": "placed"}))).await;
    assert_row_count(url, "orders", 1).await;
}
