//! An example app tested with testrig.
//!
//! A small axum service: `POST /orders` writes to Postgres and publishes to
//! Kafka, `GET /orders/{id}` reads through a Redis cache. The integration
//! tests in `tests/it` build the [`router`] in process against rigs from
//! `testrig-postgres`, `testrig-kafka` and `testrig-redis`.

use std::sync::Arc;
use std::time::Duration;

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::routing::{get, post};
use axum::{Json, Router};
use rdkafka::ClientConfig;
use rdkafka::producer::{FutureProducer, FutureRecord};
use redis::aio::MultiplexedConnection;
use serde::{Deserialize, Serialize};

/// Boxed error used by this crate.
pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

const CACHE_TTL_SECONDS: u64 = 60;
const PRODUCE_TIMEOUT: Duration = Duration::from_secs(10);

/// Where the app finds its backing services.
pub struct Config {
    /// Postgres connection url.
    pub db_url: String,
    /// Kafka bootstrap servers.
    pub kafka_bootstrap: String,
    /// Topic orders are published to.
    pub topic: String,
    /// Redis connection url.
    pub redis_url: String,
    /// Prefix put in front of every cache key.
    pub redis_prefix: String,
}

/// An order, as stored, published and returned.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Order {
    /// Order id.
    pub id: i64,
    /// Product sku.
    pub sku: String,
}

struct Inner {
    db: tokio_postgres::Client,
    producer: FutureProducer,
    topic: String,
    redis: MultiplexedConnection,
    prefix: String,
}

/// Connections the routes use. Cheap to clone.
#[derive(Clone)]
pub struct AppState {
    inner: Arc<Inner>,
}

/// Connect to Postgres, Kafka and Redis.
///
/// # Errors
///
/// Returns the first connection or client error.
pub async fn connect(cfg: Config) -> Result<AppState, BoxError> {
    let (db, connection) = tokio_postgres::connect(&cfg.db_url, tokio_postgres::NoTls).await?;
    tokio::spawn(async move {
        if let Err(err) = connection.await {
            eprintln!("postgres connection ended: {err}");
        }
    });
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &cfg.kafka_bootstrap)
        .set(
            "message.timeout.ms",
            PRODUCE_TIMEOUT.as_millis().to_string(),
        )
        .create()?;
    let redis = redis::Client::open(cfg.redis_url.as_str())?
        .get_multiplexed_async_connection()
        .await?;
    Ok(AppState {
        inner: Arc::new(Inner {
            db,
            producer,
            topic: cfg.topic,
            redis,
            prefix: cfg.redis_prefix,
        }),
    })
}

/// Build the router: `POST /orders` and `GET /orders/{id}`.
pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/orders", post(create_order))
        .route("/orders/{id}", get(get_order))
        .with_state(state)
}

fn internal(err: impl std::fmt::Display) -> StatusCode {
    eprintln!("request failed: {err}");
    StatusCode::INTERNAL_SERVER_ERROR
}

async fn create_order(
    State(state): State<AppState>,
    Json(order): Json<Order>,
) -> Result<(StatusCode, Json<Order>), StatusCode> {
    let inner = &state.inner;
    // Dual write: the row commits, then the event is sent. Not atomic (a real
    // app would use an outbox). A duplicate id fails the insert with a 500.
    inner
        .db
        .execute(
            "insert into orders (id, sku) values ($1, $2)",
            &[&order.id, &order.sku],
        )
        .await
        .map_err(internal)?;
    let key = format!("order-{}", order.id);
    let payload = serde_json::to_string(&order).map_err(internal)?;
    let record = FutureRecord::to(&inner.topic).key(&key).payload(&payload);
    inner
        .producer
        .send(record, Duration::ZERO)
        .await
        .map_err(|(err, _)| internal(err))?;
    Ok((StatusCode::CREATED, Json(order)))
}

async fn get_order(
    State(state): State<AppState>,
    Path(id): Path<i64>,
) -> Result<Json<Order>, StatusCode> {
    let inner = &state.inner;
    let key = format!("{}order:{id}", inner.prefix);
    let mut redis = inner.redis.clone();
    // A cache failure only costs speed: log it and read from postgres.
    let cached: Option<String> = redis::cmd("GET")
        .arg(&key)
        .query_async(&mut redis)
        .await
        .unwrap_or_else(|err| {
            eprintln!("cache read failed: {err}");
            None
        });
    if let Some(text) = cached {
        let parsed: Result<Order, _> = serde_json::from_str(&text);
        match parsed {
            Ok(order) => return Ok(Json(order)),
            Err(err) => eprintln!("cached order unreadable: {err}"),
        }
    }
    let row = inner
        .db
        .query_opt("select id, sku from orders where id = $1", &[&id])
        .await
        .map_err(internal)?
        .ok_or(StatusCode::NOT_FOUND)?;
    let order = Order {
        id: row.get(0),
        sku: row.get(1),
    };
    let text = serde_json::to_string(&order).map_err(internal)?;
    let stored = redis::cmd("SET")
        .arg(&key)
        .arg(&text)
        .arg("EX")
        .arg(CACHE_TTL_SECONDS)
        .query_async::<()>(&mut redis)
        .await;
    if let Err(err) = stored {
        eprintln!("cache write failed: {err}");
    }
    Ok(Json(order))
}
