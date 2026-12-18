//! Shared helpers for the kafka integration tests.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use rdkafka::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer, StreamConsumer};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::message::Message;
use rdkafka::producer::{FutureProducer, FutureRecord};
use testrig::SliceId;
use testrig::testcontainers::bollard::{Docker, query_parameters::ListContainersOptionsBuilder};

const TIMEOUT: Duration = Duration::from_secs(30);

pub(crate) fn docker() -> Docker {
    Docker::connect_with_defaults().expect("connect to docker")
}

/// Shared containers only: a concurrent `acquire_fresh` test with the same key
/// must not count as a second shared container.
pub(crate) async fn ids_for_key(docker: &Docker, key: &str) -> Vec<String> {
    let labels = vec![
        format!("testrig.key={key}"),
        "testrig.scope=shared".to_owned(),
    ];
    let filters = HashMap::from([("label".to_owned(), labels)]);
    let options = ListContainersOptionsBuilder::new()
        .all(true)
        .filters(&filters)
        .build();
    docker
        .list_containers(Some(options))
        .await
        .expect("list containers")
        .into_iter()
        .filter_map(|c| c.id)
        .collect()
}

/// Produce one keyed message and wait for the broker ack.
pub(crate) async fn produce(bootstrap: &str, topic: &str, key: &str, value: &str) {
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", bootstrap)
        .set("message.timeout.ms", "30000")
        .create()
        .expect("create producer");
    producer
        .send(FutureRecord::to(topic).key(key).payload(value), TIMEOUT)
        .await
        .map_err(|(e, _)| e)
        .expect("produce message");
}

/// Read the first message of `topic` as `(key, value)`; `None` when none
/// arrives within `wait`. Receive errors are retried until the deadline, then
/// the last one panics; `UnknownTopicOrPartition` only means "nothing yet".
pub(crate) async fn consume_one(
    bootstrap: &str,
    topic: &str,
    wait: Duration,
) -> Option<(String, String)> {
    let consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", bootstrap)
        .set("group.id", format!("g-{}", SliceId::random()))
        .set("auto.offset.reset", "earliest")
        .set("enable.auto.commit", "false")
        .create()
        .expect("create consumer");
    consumer.subscribe(&[topic]).expect("subscribe");
    let deadline = Instant::now() + wait;
    let mut last_error = None;
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        match tokio::time::timeout(left, consumer.recv()).await {
            Err(_) => break,
            Ok(Ok(msg)) => {
                let text = |bytes: Option<&[u8]>| {
                    String::from_utf8_lossy(bytes.unwrap_or_default()).into_owned()
                };
                return Some((text(msg.key()), text(msg.payload())));
            }
            Ok(Err(KafkaError::MessageConsumption(RDKafkaErrorCode::UnknownTopicOrPartition))) => {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Ok(Err(err)) => {
                last_error = Some(err);
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    }
    assert!(last_error.is_none(), "receive failed: {last_error:?}");
    None
}

/// Names of all topics in broker metadata.
pub(crate) async fn topic_names(bootstrap: &str) -> Vec<String> {
    let bootstrap = bootstrap.to_owned();
    tokio::task::spawn_blocking(move || {
        let consumer: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", bootstrap)
            .set("group.id", "metadata")
            .create()
            .expect("create metadata client");
        let metadata = consumer
            .fetch_metadata(None, Duration::from_secs(10))
            .expect("fetch metadata");
        metadata
            .topics()
            .iter()
            .map(|t| t.name().to_owned())
            .collect()
    })
    .await
    .expect("join metadata task")
}
