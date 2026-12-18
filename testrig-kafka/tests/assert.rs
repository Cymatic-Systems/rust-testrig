//! Integration tests for the kafka assertions: real containers via Docker.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use rdkafka::ClientConfig;
use rdkafka::producer::{FutureProducer, FutureRecord};
use serde_json::{Value, json};
use testrig::acquire;
use testrig::assert::json_subset;
use testrig_kafka::assert::{
    assert_no_record_within, assert_record_created, assert_records_in_order,
};
use testrig_kafka::{Kafka, create_topic, produce, produce_json};

const SHORT: Duration = Duration::from_millis(500);
/// For failing assertions whose report must list records the consumer first
/// has to read: leaves room on a loaded machine.
const REPORT_WINDOW: Duration = Duration::from_secs(2);

/// A producer that has already connected: it sent one record to `warm_topic`
/// and got the ack. Timing tests use it so a cold connect cannot delay them.
async fn warm_producer(bootstrap: &str, warm_topic: &str) -> FutureProducer {
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", bootstrap)
        .set("message.timeout.ms", "10000")
        .create()
        .unwrap();
    send(&producer, warm_topic, "warm").await;
    producer
}

async fn send(producer: &FutureProducer, topic: &str, key: &str) {
    let record = FutureRecord::to(topic).key(key).payload("v");
    producer.send(record, Duration::ZERO).await.unwrap();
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
async fn record_created_passes_for_record_produced_before_it_starts() {
    let lease = acquire(Kafka::new()).await.unwrap();
    let topic = lease.topic("orders");
    produce_json(lease.bootstrap_servers(), &topic, "k", &json!({"a": 1}))
        .await
        .unwrap();

    assert_record_created(lease.bootstrap_servers(), &topic).await;

    lease.release().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn record_created_passes_for_record_produced_300ms_later() {
    let lease = acquire(Kafka::new()).await.unwrap();
    let topic = lease.topic("orders");
    let (bootstrap, t) = (lease.bootstrap_servers().to_owned(), topic.clone());
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(300)).await;
        produce_json(bootstrap.as_str(), &t, "k", &json!({"a": 1}))
            .await
            .unwrap();
    });

    assert_record_created(lease.bootstrap_servers(), &topic).await;

    lease.release().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn with_key_panics_when_only_other_keys_exist() {
    let lease = acquire(Kafka::new()).await.unwrap();
    let topic = lease.topic("orders");
    produce(lease.bootstrap_servers(), &topic, "other", "v")
        .await
        .unwrap();
    let (bootstrap, t) = (lease.bootstrap_servers().to_owned(), topic);

    let text = panic_text(async move {
        assert_record_created(bootstrap.as_str(), &t)
            .with_key("k")
            .within(SHORT)
            .await;
    })
    .await;

    assert!(text.contains("assert_record_created failed"), "{text}");
    lease.release().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn with_key_passes_for_exact_key() {
    let lease = acquire(Kafka::new()).await.unwrap();
    let topic = lease.topic("orders");
    produce(lease.bootstrap_servers(), &topic, "other", "v")
        .await
        .unwrap();
    produce(lease.bootstrap_servers(), &topic, "k", "v")
        .await
        .unwrap();

    assert_record_created(lease.bootstrap_servers(), &topic)
        .with_key("k")
        .await;

    lease.release().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn with_value_json_subset_passes_when_value_has_extra_fields() {
    let lease = acquire(Kafka::new()).await.unwrap();
    let topic = lease.topic("orders");
    produce_json(
        lease.bootstrap_servers(),
        &topic,
        "k",
        &json!({"status": "placed", "extra": 1}),
    )
    .await
    .unwrap();

    assert_record_created(lease.bootstrap_servers(), &topic)
        .with_value(json_subset(json!({"status": "placed"})))
        .await;

    lease.release().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn with_value_closure_passes() {
    let lease = acquire(Kafka::new()).await.unwrap();
    let topic = lease.topic("orders");
    produce_json(lease.bootstrap_servers(), &topic, "k", &json!({"n": 7}))
        .await
        .unwrap();

    assert_record_created(lease.bootstrap_servers(), &topic)
        .with_value(move |v: &Value| v["n"] == 7)
        .await;

    lease.release().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn non_json_payload_is_matched_by_closure_as_string_value() {
    let lease = acquire(Kafka::new()).await.unwrap();
    let topic = lease.topic("orders");
    produce(lease.bootstrap_servers(), &topic, "k", "plain text")
        .await
        .unwrap();

    assert_record_created(lease.bootstrap_servers(), &topic)
        .with_value(|v: &Value| v.as_str() == Some("plain text"))
        .await;

    lease.release().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn failure_report_names_topic_expectations_records_and_closest() {
    let lease = acquire(Kafka::new()).await.unwrap();
    let topic = lease.topic("orders");
    produce_json(
        lease.bootstrap_servers(),
        &topic,
        "k",
        &json!({"status": "pending"}),
    )
    .await
    .unwrap();
    produce_json(
        lease.bootstrap_servers(),
        &topic,
        "z",
        &json!({"status": "placed"}),
    )
    .await
    .unwrap();
    let (bootstrap, t) = (lease.bootstrap_servers().to_owned(), topic.clone());

    let text = panic_text(async move {
        assert_record_created(bootstrap.as_str(), &t)
            .with_key("k")
            .with_value(json_subset(json!({"status": "placed"})))
            .within(REPORT_WINDOW)
            .await;
    })
    .await;

    assert!(
        text.contains("assert_record_created failed after"),
        "{text}"
    );
    assert!(text.contains(&format!("on topic {topic}")), "{text}");
    assert!(text.contains(r#"expected: key = "k""#), "{text}");
    assert!(text.contains(r#"value ⊇ {"status":"placed"}"#), "{text}");
    assert!(text.contains(r#"key="k""#), "{text}");
    assert!(text.contains(r#"key="z""#), "{text}");
    assert!(text.contains("value="), "{text}");
    assert!(text.contains("<- closest:"), "{text}");
    lease.release().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn report_with_25_records_shows_count_and_hidden_remainder() {
    let lease = acquire(Kafka::new()).await.unwrap();
    let topic = lease.topic("orders");
    for i in 0..25 {
        produce(lease.bootstrap_servers(), &topic, &format!("k{i}"), "v")
            .await
            .unwrap();
    }
    let (bootstrap, t) = (lease.bootstrap_servers().to_owned(), topic.clone());

    let text = panic_text(async move {
        assert_record_created(bootstrap.as_str(), &t)
            .with_key("nope")
            .within(REPORT_WINDOW)
            .await;
    })
    .await;

    assert!(text.contains("observed 25 records"), "{text}");
    assert!(text.contains("5 earlier records not shown"), "{text}");
    lease.release().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn report_on_missing_topic_says_observed_0_records() {
    let lease = acquire(Kafka::new()).await.unwrap();
    let topic = lease.topic("never-created");
    let (bootstrap, t) = (lease.bootstrap_servers().to_owned(), topic);

    let text = panic_text(async move {
        assert_record_created(bootstrap.as_str(), &t)
            .within(SHORT)
            .await;
    })
    .await;

    assert!(text.contains("observed 0 records"), "{text}");
    lease.release().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn record_on_another_leases_topic_is_not_seen() {
    let a = acquire(Kafka::new()).await.unwrap();
    let b = acquire(Kafka::new()).await.unwrap();
    produce(b.bootstrap_servers(), &b.topic("orders"), "k", "v")
        .await
        .unwrap();
    let (bootstrap, t) = (a.bootstrap_servers().to_owned(), a.topic("orders"));

    let text = panic_text(async move {
        assert_record_created(bootstrap.as_str(), &t)
            .within(SHORT)
            .await;
    })
    .await;

    assert!(text.contains("assert_record_created failed"), "{text}");
    a.release().await.unwrap();
    b.release().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn assertions_accept_plain_bootstrap_string() {
    let lease = acquire(Kafka::new()).await.unwrap();
    let topic = lease.topic("orders");
    let bootstrap: &str = lease.bootstrap_servers();
    produce(bootstrap, &topic, "k", "v").await.unwrap();

    assert_record_created(bootstrap, &topic).with_key("k").await;

    lease.release().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn within_500ms_makes_failing_assertion_panic_in_under_3s() {
    let lease = acquire(Kafka::new()).await.unwrap();
    let (bootstrap, t) = (lease.bootstrap_servers().to_owned(), lease.topic("empty"));

    let start = Instant::now();
    panic_text(async move {
        assert_record_created(bootstrap.as_str(), &t)
            .within(SHORT)
            .await;
    })
    .await;

    assert!(
        start.elapsed() < Duration::from_secs(3),
        "{:?}",
        start.elapsed()
    );
    lease.release().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn no_record_passes_on_empty_topic_after_full_window() {
    let lease = acquire(Kafka::new()).await.unwrap();
    let topic = lease.topic("empty");

    let start = Instant::now();
    assert_no_record_within(lease.bootstrap_servers(), &topic, Duration::from_secs(1)).await;

    assert!(
        start.elapsed() >= Duration::from_secs(1),
        "{:?}",
        start.elapsed()
    );
    lease.release().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn no_record_panics_with_failed_within_when_record_present() {
    let lease = acquire(Kafka::new()).await.unwrap();
    let topic = lease.topic("orders");
    produce(lease.bootstrap_servers(), &topic, "present", "v")
        .await
        .unwrap();
    let (bootstrap, t) = (lease.bootstrap_servers().to_owned(), topic);

    let text = panic_text(async move {
        assert_no_record_within(bootstrap.as_str(), &t, Duration::from_secs(1)).await;
    })
    .await;

    assert!(text.contains("failed within"), "{text}");
    assert!(text.contains(r#"key="present""#), "{text}");
    lease.release().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn records_in_order_passes_for_a_x_b_c() {
    let lease = acquire(Kafka::new()).await.unwrap();
    let topic = lease.topic("orders");
    for key in ["a", "x", "b", "c"] {
        produce(lease.bootstrap_servers(), &topic, key, "v")
            .await
            .unwrap();
    }

    assert_records_in_order(lease.bootstrap_servers(), &topic, &["a", "b", "c"]).await;

    lease.release().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn records_in_order_panics_for_c_b_a_and_names_keys() {
    let lease = acquire(Kafka::new()).await.unwrap();
    let topic = lease.topic("orders");
    for key in ["c", "b", "a"] {
        produce(lease.bootstrap_servers(), &topic, key, "v")
            .await
            .unwrap();
    }
    let (bootstrap, t) = (lease.bootstrap_servers().to_owned(), topic);

    let text = panic_text(async move {
        assert_records_in_order(bootstrap.as_str(), &t, &["a", "b", "c"])
            .within(REPORT_WINDOW)
            .await;
    })
    .await;

    assert!(text.contains("assert_records_in_order failed"), "{text}");
    for key in ["a", "b", "c"] {
        assert!(text.contains(&format!("key={key:?}")), "{text}");
    }
    lease.release().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn no_record_fails_when_a_record_arrives_mid_window() {
    let lease = acquire(Kafka::new()).await.unwrap();
    let topic = lease.topic("orders");
    // A connected producer, so only the sleep decides when the record lands.
    let producer = warm_producer(lease.bootstrap_servers(), &lease.topic("warm")).await;
    let t = topic.clone();
    let sender = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(300)).await;
        send(&producer, &t, "late").await;
        tokio::task::spawn_blocking(move || drop(producer))
            .await
            .unwrap();
    });
    let (bootstrap, t) = (lease.bootstrap_servers().to_owned(), topic);

    let text = panic_text(async move {
        assert_no_record_within(bootstrap.as_str(), &t, Duration::from_secs(3)).await;
    })
    .await;
    sender.await.unwrap();

    assert!(text.contains("failed within"), "{text}");
    assert!(text.contains(r#"key="late""#), "{text}");
    lease.release().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn no_record_with_key_passes_when_only_other_keys_exist() {
    let lease = acquire(Kafka::new()).await.unwrap();
    let topic = lease.topic("orders");
    produce(lease.bootstrap_servers(), &topic, "other", "v")
        .await
        .unwrap();

    assert_no_record_within(lease.bootstrap_servers(), &topic, Duration::from_secs(1))
        .with_key("wanted")
        .await;

    lease.release().await.unwrap();
}

struct StopOnDrop(Arc<AtomicBool>);

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn busy_topic_still_finds_and_rejects_the_key_produced_once() {
    let lease = acquire(Kafka::new()).await.unwrap();
    let topic = lease.topic("orders");
    let stop = Arc::new(AtomicBool::new(false));
    // Stops the noise task also when an assertion panics.
    let _stop_on_drop = StopOnDrop(Arc::clone(&stop));
    let noise = {
        let (bootstrap, t, stop) = (
            lease.bootstrap_servers().to_owned(),
            topic.clone(),
            Arc::clone(&stop),
        );
        // One producer for the whole test: a new record every 20ms.
        tokio::spawn(async move {
            let producer: FutureProducer = ClientConfig::new()
                .set("bootstrap.servers", bootstrap)
                .set("message.timeout.ms", "10000")
                .create()
                .unwrap();
            let mut i = 0;
            while !stop.load(Ordering::Relaxed) {
                let key = format!("noise-{i}");
                let record = FutureRecord::to(&t).key(&key).payload("v");
                let _ = producer.send(record, Duration::from_secs(1)).await;
                i += 1;
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            tokio::task::spawn_blocking(move || drop(producer))
                .await
                .unwrap();
        })
    };
    let warm = Arc::new(warm_producer(lease.bootstrap_servers(), &lease.topic("warm")).await);
    let produce_later = |key: &'static str| {
        let (producer, t) = (Arc::clone(&warm), topic.clone());
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(1)).await;
            send(&producer, &t, key).await;
        })
    };

    // The key arrives mid-wait, while many records stream in.
    produce_later("target");
    assert_record_created(lease.bootstrap_servers(), &topic)
        .with_key("target")
        .within(Duration::from_secs(6))
        .await;

    // The key arrives mid-window of a 4s negative check.
    produce_later("forbidden");
    let (bootstrap, t) = (lease.bootstrap_servers().to_owned(), topic.clone());
    let text = panic_text(async move {
        assert_no_record_within(bootstrap.as_str(), &t, Duration::from_secs(4))
            .with_key("forbidden")
            .await;
    })
    .await;

    stop.store(true, Ordering::Relaxed);
    noise.await.unwrap();
    assert!(text.contains("failed within"), "{text}");
    lease.release().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn no_record_against_unreachable_address_panics_could_not_read() {
    let text = panic_text(async {
        assert_no_record_within("127.0.0.1:1", "t.orders", Duration::from_secs(1)).await;
    })
    .await;

    assert!(text.contains("could not read topic"), "{text}");
}

#[tokio::test(flavor = "multi_thread")]
async fn record_created_finds_a_record_on_a_three_partition_topic() {
    let lease = acquire(Kafka::new()).await.unwrap();
    let topic = lease.topic("orders");
    create_topic(&lease, &topic, 3).await.unwrap();
    // Partition 2 explicitly, so the key's hash cannot land it on partition 0.
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", lease.bootstrap_servers())
        .set("message.timeout.ms", "10000")
        .create()
        .unwrap();
    let record = FutureRecord::to(&topic)
        .key("on-p2")
        .payload("v")
        .partition(2);
    producer.send(record, Duration::ZERO).await.unwrap();
    tokio::task::spawn_blocking(move || drop(producer))
        .await
        .unwrap();

    assert_record_created(lease.bootstrap_servers(), &topic)
        .with_key("on-p2")
        .await;

    lease.release().await.unwrap();
}
