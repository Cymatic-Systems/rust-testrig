//! Helpers that talk to a topic on a slice, a lease or a plain bootstrap address.
//!
//! Topic names are used as given: pass the full name, like the one from
//! [`KafkaSlice::topic`](crate::KafkaSlice::topic). That method does not create
//! the topic. If the broker auto-creates topics (testrig's broker does), the
//! first produce creates it; otherwise, or for a given partition count, call
//! [`create_topic`].

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rdkafka::admin::{AdminOptions, NewTopic, TopicReplication};
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::message::{BorrowedMessage, Message};
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::types::RDKafkaErrorCode;
use serde_json::Value;
use testrig::assert::{Observed, Probe, eventually};
use testrig::{BoxError, Lease};
use tokio::sync::Mutex;

use crate::handle::client_config;
use crate::reader::TopicReader;
use crate::{Kafka, KafkaSlice};

/// How long a produce waits for the broker to acknowledge.
const PRODUCE_TIMEOUT: Duration = Duration::from_secs(10);
/// How long a create-topic request may take.
const ADMIN_TIMEOUT: Duration = Duration::from_secs(10);

/// Something that has a Kafka bootstrap address: a slice, a lease, or a
/// `host:port` string for a Kafka testrig did not start.
pub trait KafkaTarget {
    /// The bootstrap servers, `host:port`.
    fn kafka_bootstrap(&self) -> &str;
}

impl KafkaTarget for KafkaSlice {
    fn kafka_bootstrap(&self) -> &str {
        self.bootstrap_servers()
    }
}

impl KafkaTarget for Lease<Kafka> {
    fn kafka_bootstrap(&self) -> &str {
        self.bootstrap_servers()
    }
}

impl KafkaTarget for str {
    fn kafka_bootstrap(&self) -> &str {
        self
    }
}

impl KafkaTarget for String {
    fn kafka_bootstrap(&self) -> &str {
        self
    }
}

impl<T: KafkaTarget + ?Sized> KafkaTarget for &T {
    fn kafka_bootstrap(&self) -> &str {
        (**self).kafka_bootstrap()
    }
}

/// One record read from a topic. Bytes that are not UTF-8 are converted lossily.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Record {
    /// The key, if the record has one.
    pub key: Option<String>,
    /// The value, if the record has one.
    pub value: Option<String>,
}

impl Record {
    pub(crate) fn from_message(message: &BorrowedMessage<'_>) -> Self {
        let text = |bytes: &[u8]| String::from_utf8_lossy(bytes).into_owned();
        Self {
            key: message.key().map(text),
            value: message.payload().map(text),
        }
    }

    /// The value as JSON; a value that is not JSON becomes a string, a record
    /// without a value becomes `null`.
    #[must_use]
    pub fn json(&self) -> Value {
        match &self.value {
            None => Value::Null,
            Some(text) => {
                serde_json::from_str(text).unwrap_or_else(|_| Value::String(text.clone()))
            }
        }
    }
}

/// Create `topic` with `partitions` partitions and replication factor 1. A
/// topic that already exists is fine. Does not retry.
///
/// # Errors
///
/// Returns the client or broker error text.
pub async fn create_topic(
    target: &(impl KafkaTarget + ?Sized),
    topic: &str,
    partitions: i32,
) -> Result<(), BoxError> {
    let bootstrap = target.kafka_bootstrap().to_string();
    let topic = topic.to_string();
    // The admin client joins its poll thread on drop, so it lives and dies on
    // a blocking thread.
    let runtime = tokio::runtime::Handle::current();
    let work = tokio::task::spawn_blocking(move || {
        let admin: rdkafka::admin::AdminClient<rdkafka::client::DefaultClientContext> =
            client_config(&bootstrap)
                .create()
                .map_err(|err| format!("cannot create kafka admin client: {err}"))?;
        let new_topic = NewTopic::new(&topic, partitions, TopicReplication::Fixed(1));
        let options = AdminOptions::new().request_timeout(Some(ADMIN_TIMEOUT));
        let results = runtime
            .block_on(admin.create_topics([&new_topic], &options))
            .map_err(|err| format!("create topic request failed: {err}"))?;
        match results.into_iter().next() {
            Some(Err((name, code))) if code != RDKafkaErrorCode::TopicAlreadyExists => {
                Err(format!("cannot create topic {name}: {code}"))
            }
            _ => Ok(()),
        }
    });
    work.await
        .map_err(|err| format!("create_topic: task failed: {err}"))?
        .map_err(|text: String| format!("create_topic: {text}").into())
}

/// Produce one record and wait for the broker to acknowledge it (at most 10 s).
///
/// # Errors
///
/// Returns the client or delivery error text.
pub async fn produce(
    target: &(impl KafkaTarget + ?Sized),
    topic: &str,
    key: &str,
    value: &str,
) -> Result<(), BoxError> {
    let timeout_ms = PRODUCE_TIMEOUT.as_millis().to_string();
    let producer: FutureProducer = client_config(target.kafka_bootstrap())
        .set("message.timeout.ms", timeout_ms)
        .create()
        .map_err(|err| format!("produce: cannot create producer: {err}"))?;
    let record = FutureRecord::to(topic).key(key).payload(value);
    let sent = producer.send(record, Duration::ZERO).await;
    // Dropping a producer joins its poll thread, so do it off the runtime.
    let _ = tokio::task::spawn_blocking(move || drop(producer)).await;
    sent.map_err(|(err, _)| format!("produce to {topic}: {err}"))?;
    Ok(())
}

/// [`produce`] with `value` as compact JSON.
///
/// # Errors
///
/// Same as [`produce`].
pub async fn produce_json(
    target: &(impl KafkaTarget + ?Sized),
    topic: &str,
    key: &str,
    value: &Value,
) -> Result<(), BoxError> {
    produce(target, topic, key, &value.to_string()).await
}

/// Read the first `n` records of `topic` from the beginning, waiting up to
/// `within` for them.
///
/// # Errors
///
/// Returns `got k of n records` when fewer arrive in time, with the last
/// consumer error if there was one.
pub async fn consume_n(
    target: &(impl KafkaTarget + ?Sized),
    topic: &str,
    n: usize,
    within: Duration,
) -> Result<Vec<Record>, BoxError> {
    let reader = Mutex::new(TopicReader::new(target.kafka_bootstrap(), topic)?);
    let reader = &reader;
    let _outcome = eventually(within, move || async move {
        let mut reader = reader.lock().await;
        let _ = reader.poll().await;
        if reader.seen.len() >= n {
            return Probe::Pass(());
        }
        Probe::Fail(Observed::default())
    })
    .await;
    // The probe may have been cut off after it read records, so look at what
    // the reader holds, not at the probe's result.
    let reader = reader.lock().await;
    let got = reader.seen.len();
    if got >= n {
        return Ok(reader.seen[..n].to_vec());
    }
    let detail = reader
        .last_error
        .as_ref()
        .map_or_else(String::new, |text| format!(" (error: {text})"));
    Err(format!("consume_n {topic}: got {got} of {n} records{detail}").into())
}

/// A consumer on `topic` in a new consumer group, reading from the beginning,
/// without auto-commit.
///
/// # Errors
///
/// Returns the client error text.
pub fn consumer_for(
    target: &(impl KafkaTarget + ?Sized),
    topic: &str,
) -> Result<StreamConsumer, BoxError> {
    let consumer: StreamConsumer = client_config(target.kafka_bootstrap())
        .set("group.id", unique_group())
        .set("auto.offset.reset", "earliest")
        .set("enable.auto.commit", "false")
        .create()
        .map_err(|err| format!("consumer_for: cannot create consumer: {err}"))?;
    consumer
        .subscribe(&[topic])
        .map_err(|err| format!("consumer_for: cannot subscribe to {topic}: {err}"))?;
    Ok(consumer)
}

/// A consumer group name that no other consumer uses.
pub(crate) fn unique_group() -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let count = COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("testrig-{}-{nanos}-{count}", std::process::id())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(value: Option<&str>) -> Record {
        Record {
            key: None,
            value: value.map(str::to_string),
        }
    }

    #[test]
    fn json_parses_json_values() {
        let value = record(Some(r#"{"a":1}"#)).json();
        assert_eq!(value, serde_json::json!({"a": 1}));
    }

    #[test]
    fn json_falls_back_to_string_then_null() {
        assert_eq!(
            record(Some("plain text")).json(),
            Value::String("plain text".into())
        );
        assert_eq!(record(None).json(), Value::Null);
    }
}
