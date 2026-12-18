//! Tests for the kafka component key: stable, and sensitive to image and repository.

use testrig::Component;
use testrig_kafka::Kafka;

#[test]
fn key_is_stable_across_calls() {
    let kafka = Kafka::new();

    assert_eq!(kafka.key(), kafka.key());
    assert_eq!(Kafka::new().key(), Kafka::new().key());
}

#[test]
fn key_changes_when_image_tag_differs() {
    let a = Kafka::new().image("4.1.0");
    let b = Kafka::new().image("4.1.2");

    assert_ne!(a.key(), b.key());
}

#[test]
fn key_changes_when_repository_differs() {
    let a = Kafka::new().repository("apache/kafka");
    let b = Kafka::new().repository("example/other-kafka");

    assert_ne!(a.key(), b.key());
}

#[test]
fn default_key_equals_key_with_default_image_tag() {
    assert_eq!(Kafka::new().key(), Kafka::new().image("4.1.1").key());
}
