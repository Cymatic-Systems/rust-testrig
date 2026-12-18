//! [`Conformance`] for Kafka: one single-partition topic per slice.

use std::time::Duration;

use testrig::BoxError;
use testrig::conformance::Conformance;

use crate::reader::TopicReader;
use crate::{Kafka, KafkaSlice, create_topic, produce};

/// Longest one read keeps polling, well inside the default assert timeout.
const READ_BOUND: Duration = Duration::from_millis(1500);

impl Conformance for Kafka {
    fn component() -> Self {
        Kafka::new()
    }

    async fn write(slice: &KafkaSlice, value: &str) -> Result<(), BoxError> {
        let topic = slice.topic("conformance");
        create_topic(slice, &topic, 1).await?;
        produce(slice, &topic, "conformance", value).await
    }

    async fn read(slice: &KafkaSlice) -> Result<Vec<String>, BoxError> {
        let topic = slice.topic("conformance");
        let mut reader = TopicReader::new(slice.bootstrap_servers(), &topic)?;
        // A new reader starts from offset 0 each call. Poll until a poll
        // brings nothing new: once records arrived, that means caught up;
        // before any record, two empty polls (also a missing topic) end it.
        let deadline = tokio::time::Instant::now() + READ_BOUND;
        let mut empty_polls = 0;
        while tokio::time::Instant::now() < deadline {
            let before = reader.seen.len();
            reader.poll().await?;
            if reader.seen.len() > before {
                empty_polls = 0;
                continue;
            }
            empty_polls += 1;
            if !reader.seen.is_empty() || empty_polls >= 2 {
                break;
            }
        }
        let values = reader
            .seen
            .iter()
            .filter_map(|record| record.value.clone())
            .collect();
        Ok(values)
    }
}
