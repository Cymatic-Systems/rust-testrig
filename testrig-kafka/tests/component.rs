//! Integration tests for the kafka component: real containers via Docker.

mod common;

use std::time::{Duration, Instant};

use common::{consume_one, docker, ids_for_key, produce, topic_names};
use testrig::{Component, acquire, acquire_fresh};
use testrig_kafka::Kafka;

const WAIT: Duration = Duration::from_secs(30);

#[tokio::test(flavor = "multi_thread")]
async fn fresh_lease_exposes_mapped_address_and_round_trips_a_message() {
    let lease = acquire_fresh(Kafka::new()).await.unwrap();

    let (host, port) = lease.bootstrap_servers().rsplit_once(':').unwrap();
    let topic = lease.topic("orders");
    produce(lease.bootstrap_servers(), &topic, "k1", "v1").await;
    let got = consume_one(lease.bootstrap_servers(), &topic, WAIT).await;

    assert_ne!(host, "");
    assert!(port.parse::<u16>().is_ok());
    assert_eq!(got, Some(("k1".to_owned(), "v1".to_owned())));
    lease.release().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn two_leases_have_distinct_prefixes_and_isolated_topics() {
    let a = acquire(Kafka::new()).await.unwrap();
    let b = acquire(Kafka::new()).await.unwrap();

    let (ta, tb) = (a.topic("orders"), b.topic("orders"));
    produce(a.bootstrap_servers(), &ta, "k", "from-a").await;
    produce(b.bootstrap_servers(), &tb, "k", "from-b").await;
    let seen_by_a = consume_one(a.bootstrap_servers(), &ta, WAIT).await;
    let seen_by_b = consume_one(b.bootstrap_servers(), &tb, WAIT).await;

    assert_ne!(a.prefix(), b.prefix());
    for prefix in [a.prefix(), b.prefix()] {
        assert_eq!(prefix.len(), 14, "prefix {prefix}");
        assert!(
            prefix.starts_with('t') && prefix.ends_with('.'),
            "prefix {prefix}"
        );
    }
    assert_ne!(ta, tb);
    assert_eq!(seen_by_a, Some(("k".to_owned(), "from-a".to_owned())));
    assert_eq!(seen_by_b, Some(("k".to_owned(), "from-b".to_owned())));
    a.release().await.unwrap();
    b.release().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn release_removes_own_topics_and_keeps_other_leases_topics() {
    let a = acquire(Kafka::new()).await.unwrap();
    let b = acquire(Kafka::new()).await.unwrap();
    let (ta, tb) = (a.topic("orders"), b.topic("orders"));
    let bootstrap = a.bootstrap_servers().to_owned();
    produce(&bootstrap, &ta, "k", "v").await;
    produce(&bootstrap, &tb, "k", "v").await;
    assert!(topic_names(&bootstrap).await.contains(&ta));

    let released = a.release().await;

    released.unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut names = topic_names(&bootstrap).await;
    while names.contains(&ta) && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(250)).await;
        names = topic_names(&bootstrap).await;
    }
    assert!(!names.contains(&ta), "topic {ta} still in metadata");
    assert!(names.contains(&tb), "other lease topic {tb} vanished");
    b.release().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn release_without_topics_returns_ok() {
    let lease = acquire(Kafka::new()).await.unwrap();

    let released = lease.release().await;

    released.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn two_acquires_share_one_container() {
    let a = acquire(Kafka::new()).await.unwrap();
    let b = acquire(Kafka::new()).await.unwrap();
    let key = Kafka::new().key().to_string();

    let ids = ids_for_key(&docker(), &key).await;

    assert_eq!(ids.len(), 1, "containers for key: {ids:?}");
    assert_eq!(a.bootstrap_servers(), b.bootstrap_servers());
    a.release().await.unwrap();
    b.release().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn second_lease_on_reused_container_can_produce_and_consume() {
    let first = acquire(Kafka::new()).await.unwrap();
    let second = acquire(Kafka::new()).await.unwrap();

    let topic = second.topic("reuse");
    produce(second.bootstrap_servers(), &topic, "rk", "rv").await;
    let got = consume_one(second.bootstrap_servers(), &topic, WAIT).await;

    assert_eq!(got, Some(("rk".to_owned(), "rv".to_owned())));
    first.release().await.unwrap();
    second.release().await.unwrap();
}
