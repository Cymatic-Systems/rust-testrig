//! Behaviour of the orders app: HTTP in, Postgres, Kafka and Redis effects out.

use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use orders_example::{Config, connect, router};
use serde_json::{Value, json};
use testrig::assert::json_subset;
use testrig::{BoxError, Lease, acquire, acquire_fresh};
use testrig_kafka::assert::{assert_no_record_within, assert_record_created};
use testrig_kafka::{Kafka, create_topic};
use testrig_postgres::assert::{assert_row_count, assert_row_exists, assert_table_empty};
use testrig_postgres::{Postgres, execute};
use testrig_redis::Redis;
use testrig_redis::assert::{assert_key_absent, assert_key_exists, assert_key_expires_within};

use crate::rigs;

/// Leases plus the app wired to them. Kafka topic `orders` already exists.
struct Env {
    kafka: Lease<Kafka>,
    db: Lease<Postgres>,
    cache: Lease<Redis>,
    app: Router,
}

async fn env() -> Result<Env, BoxError> {
    let (kafka, db, cache) = tokio::try_join!(
        acquire(rigs::kafka()),
        acquire(rigs::db()),
        acquire(rigs::cache())
    )?;
    create_topic(&kafka, &kafka.topic("orders"), 1).await?;
    let state = connect(Config {
        db_url: db.url().to_string(),
        kafka_bootstrap: kafka.bootstrap_servers().to_string(),
        topic: kafka.topic("orders"),
        redis_url: cache.url(),
        redis_prefix: cache.prefix().to_string(),
    })
    .await?;
    Ok(Env {
        kafka,
        db,
        cache,
        app: router(state),
    })
}

async fn send(app: &Router, request: Request<Body>) -> (StatusCode, Vec<u8>) {
    let response = tower::ServiceExt::oneshot(app.clone(), request)
        .await
        .expect("router is infallible");
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("read body");
    (status, body.to_vec())
}

fn post_order(body: &Value) -> Request<Body> {
    Request::post("/orders")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body.to_string()))
        .expect("valid request")
}

fn get_order(id: u32) -> Request<Body> {
    Request::get(format!("/orders/{id}"))
        .body(Body::empty())
        .expect("valid request")
}

#[tokio::test(flavor = "multi_thread")]
async fn order_emits_event() -> Result<(), BoxError> {
    let env = Box::pin(env()).await?;

    let (status, _) = send(&env.app, post_order(&json!({"id": 42, "sku": "abc"}))).await;

    assert_eq!(status, StatusCode::CREATED);
    assert_row_exists(
        &env.db,
        "orders",
        json_subset(json!({"id": 42, "sku": "abc"})),
    )
    .await;
    assert_record_created(&env.kafka, &env.kafka.topic("orders"))
        .with_key("order-42")
        .with_value(json_subset(json!({"id": 42, "sku": "abc"})))
        .await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn order_is_cached_on_read() -> Result<(), BoxError> {
    let env = Box::pin(env()).await?;
    execute(&env.db, "insert into orders values (42, 'abc')").await?;

    let (status, body) = send(&env.app, get_order(42)).await;

    assert_eq!(status, StatusCode::OK);
    let order: Value = serde_json::from_slice(&body)?;
    assert_eq!(order, json!({"id": 42, "sku": "abc"}));
    let key = env.cache.key("order:42");
    assert_key_exists(&env.cache, &key)
        .with_value(json_subset(json!({"id": 42, "sku": "abc"})))
        .await;
    assert_key_expires_within(&env.cache, &key, Duration::from_secs(60)).await;

    // Change the row behind the cache: the second read must still be the old one.
    execute(&env.db, "update orders set sku = 'changed' where id = 42").await?;
    let (status, body) = send(&env.app, get_order(42)).await;
    assert_eq!(status, StatusCode::OK);
    let order: Value = serde_json::from_slice(&body)?;
    assert_eq!(order["sku"], "abc");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn unknown_order_is_404_and_not_cached() -> Result<(), BoxError> {
    let env = Box::pin(env()).await?;

    let (status, _) = send(&env.app, get_order(999)).await;

    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_key_absent(&env.cache, &env.cache.key("order:999")).await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn bad_order_body_is_rejected() -> Result<(), BoxError> {
    let env = Box::pin(env()).await?;

    let (status, _) = send(&env.app, post_order(&json!({"sku": "abc"}))).await;

    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_table_empty(&env.db, "orders").await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn runs_on_postgres_16() -> Result<(), BoxError> {
    let db = acquire(rigs::db().image("16-alpine")).await?;

    execute(
        &db,
        "DO $$ BEGIN \
         IF current_setting('server_version_num')::int / 10000 <> 16 THEN \
         RAISE EXCEPTION 'not postgres 16'; END IF; END $$",
    )
    .await?;

    assert_row_count(&db, "orders", 0).await;
    Ok(())
}

/// Shows `acquire_fresh`: a broker of its own, nothing shared with other tests.
/// It does not prove freshness; the topic is new anyway.
#[tokio::test(flavor = "multi_thread")]
async fn starts_from_an_empty_broker() -> Result<(), BoxError> {
    let kafka = acquire_fresh(rigs::kafka()).await?;
    let topic = kafka.topic("orders");
    create_topic(&kafka, &topic, 1).await?;

    assert_no_record_within(&kafka, &topic, Duration::from_secs(2)).await;
    Ok(())
}
