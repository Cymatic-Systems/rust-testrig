//! Integration tests for the kafka helpers: produce, consume, topics, consumers.

#[allow(dead_code)]
mod common;

use std::time::{Duration, Instant};

use common::topic_names;
use rdkafka::consumer::StreamConsumer;
use rdkafka::message::Message;
use serde_json::json;
use testrig::acquire;
use testrig_kafka::{Kafka, consume_n, consumer_for, create_topic, produce, produce_json};

const WITHIN: Duration = Duration::from_secs(10);

#[tokio::test(flavor = "multi_thread")]
async fn produce_then_consume_n_returns_the_record() {
    let lease = acquire(Kafka::new()).await.unwrap();
    let topic = lease.topic("h1");

    produce(&lease, &topic, "k1", "v1").await.unwrap();
    let records = consume_n(&lease, &topic, 1, WITHIN).await.unwrap();

    assert_eq!(records.len(), 1);
    assert_eq!(records[0].key.as_deref(), Some("k1"));
    assert_eq!(records[0].value.as_deref(), Some("v1"));
    lease.release().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn produce_json_record_parses_back_to_the_same_json() {
    let lease = acquire(Kafka::new()).await.unwrap();
    let topic = lease.topic("h2");

    produce_json(&lease, &topic, "k", &json!({"a": 1}))
        .await
        .unwrap();
    let records = consume_n(&lease, &topic, 1, WITHIN).await.unwrap();

    assert_eq!(records[0].json(), json!({"a": 1}));
    lease.release().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn consume_n_returns_records_in_produced_order() {
    let lease = acquire(Kafka::new()).await.unwrap();
    let topic = lease.topic("h3");

    for i in 1..=3 {
        produce(&lease, &topic, &format!("k{i}"), &format!("v{i}"))
            .await
            .unwrap();
    }
    let records = consume_n(&lease, &topic, 3, WITHIN).await.unwrap();

    let values: Vec<_> = records.iter().map(|r| r.value.as_deref()).collect();
    assert_eq!(values, [Some("v1"), Some("v2"), Some("v3")]);
    lease.release().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn consume_n_errors_with_count_when_too_few_records() {
    let lease = acquire(Kafka::new()).await.unwrap();
    let topic = lease.topic("h4");
    let within = Duration::from_secs(5);
    produce(&lease, &topic, "k", "v").await.unwrap();

    let start = Instant::now();
    let err = consume_n(&lease, &topic, 2, within).await.unwrap_err();
    let elapsed = start.elapsed();

    assert!(err.to_string().contains("got 1 of 2"), "error was: {err}");
    assert!(elapsed >= within, "returned early: {elapsed:?}");
    assert!(
        elapsed < within + Duration::from_secs(5),
        "too slow: {elapsed:?}"
    );
    lease.release().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn create_topic_makes_partitions_and_is_idempotent() {
    let lease = acquire(Kafka::new()).await.unwrap();
    let topic = lease.topic("h5");

    create_topic(&lease, &topic, 3).await.unwrap();
    let second = create_topic(&lease, &topic, 3).await;
    let partitions = partition_count(lease.bootstrap_servers(), &topic).await;

    assert!(second.is_ok(), "second create failed: {second:?}");
    assert!(
        topic_names(lease.bootstrap_servers())
            .await
            .contains(&topic)
    );
    assert_eq!(partitions, 3);
    lease.release().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn consumer_for_receives_record_produced_before_it_was_made() {
    let lease = acquire(Kafka::new()).await.unwrap();
    let topic = lease.topic("h6");
    produce(&lease, &topic, "k", "early").await.unwrap();

    let consumer: StreamConsumer = consumer_for(&lease, &topic).unwrap();
    let msg = tokio::time::timeout(Duration::from_secs(30), consumer.recv())
        .await
        .expect("no record within 30s")
        .expect("receive failed");

    assert_eq!(msg.payload(), Some(b"early".as_slice()));
    lease.release().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn helpers_accept_a_plain_bootstrap_str() {
    let lease = acquire(Kafka::new()).await.unwrap();
    let bootstrap: &str = lease.bootstrap_servers();
    let topic = lease.topic("h7");

    produce(bootstrap, &topic, "k", "v").await.unwrap();
    let records = consume_n(bootstrap, &topic, 1, WITHIN).await.unwrap();

    assert_eq!(records[0].value.as_deref(), Some("v"));
    lease.release().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn produce_to_unreachable_address_errors_without_panic() {
    let start = Instant::now();
    let result = tokio::time::timeout(
        Duration::from_secs(15),
        produce("127.0.0.1:1", "nowhere", "k", "v"),
    )
    .await;

    assert!(result.expect("produce hung past 15s").is_err());
    assert!(start.elapsed() < Duration::from_secs(15));
}

/// Partition count of `topic` from broker metadata.
async fn partition_count(bootstrap: &str, topic: &str) -> usize {
    use rdkafka::ClientConfig;
    use rdkafka::consumer::{BaseConsumer, Consumer};

    let (bootstrap, topic) = (bootstrap.to_owned(), topic.to_owned());
    tokio::task::spawn_blocking(move || {
        let consumer: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", bootstrap)
            .set("group.id", "metadata")
            .create()
            .expect("create metadata client");
        let metadata = consumer
            .fetch_metadata(Some(&topic), Duration::from_secs(10))
            .expect("fetch metadata");
        metadata
            .topics()
            .iter()
            .find(|t| t.name() == topic)
            .map_or(0, |t| t.partitions().len())
    })
    .await
    .expect("join metadata task")
}
