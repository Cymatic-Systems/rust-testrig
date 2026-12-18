//! Conformance suite for testrig-kafka.

use testrig_kafka::Kafka;

#[tokio::test(flavor = "multi_thread")]
async fn conforms() {
    testrig::conformance::run::<Kafka>().await;
}
