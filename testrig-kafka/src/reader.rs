//! Reads one topic from offset 0 with a throwaway consumer group.

use std::sync::Arc;
use std::time::Duration;

use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::metadata::MetadataPartition;
use rdkafka::{Offset, TopicPartitionList};
use tokio::time::Instant;

use crate::handle::client_config;
use crate::helpers::{Record, unique_group};

/// How long one poll collects records. A poll is cancel safe, but callers
/// that cut it off at a deadline should check `seen` afterwards.
const POLL_WINDOW: Duration = Duration::from_millis(200);
/// Most records one poll takes.
const MAX_PER_POLL: usize = 500;
const METADATA_TIMEOUT: Duration = Duration::from_secs(5);

pub(crate) struct TopicReader {
    /// `None` only while dropping.
    consumer: Option<Arc<StreamConsumer>>,
    topic: String,
    assigned: bool,
    /// Every record read so far, in arrival order. The source of truth: look
    /// here after a poll was cut off.
    pub(crate) seen: Vec<Record>,
    /// Error of the last poll; cleared by a poll that worked.
    pub(crate) last_error: Option<String>,
    /// Whether any poll worked yet (a topic that does not exist is a poll that worked).
    pub(crate) polled_ok: bool,
}

impl TopicReader {
    pub(crate) fn new(bootstrap: &str, topic: &str) -> Result<Self, String> {
        let consumer: StreamConsumer = client_config(bootstrap)
            .set("group.id", unique_group())
            .set("auto.offset.reset", "earliest")
            .set("enable.auto.commit", "false")
            .create()
            .map_err(|err| format!("cannot create kafka consumer: {err}"))?;
        Ok(Self {
            consumer: Some(Arc::new(consumer)),
            topic: topic.to_string(),
            assigned: false,
            seen: Vec::new(),
            last_error: None,
            polled_ok: false,
        })
    }

    fn consumer(&self) -> Arc<StreamConsumer> {
        Arc::clone(self.consumer.as_ref().expect("consumer is set until drop"))
    }

    /// Read what is there into `seen`, for at most [`POLL_WINDOW`]. A topic
    /// that does not exist yet reads as empty. Cancel safe: each record goes
    /// into `seen` as soon as it is received.
    pub(crate) async fn poll(&mut self) -> Result<(), String> {
        let result = self.read().await;
        match &result {
            Ok(()) => {
                self.polled_ok = true;
                self.last_error = None;
            }
            Err(text) => self.last_error = Some(text.clone()),
        }
        result
    }

    async fn read(&mut self) -> Result<(), String> {
        let deadline = Instant::now() + POLL_WINDOW;
        if !self.assigned && !self.assign().await? {
            return Ok(());
        }
        let consumer = self.consumer();
        for _ in 0..MAX_PER_POLL {
            match tokio::time::timeout_at(deadline, consumer.recv()).await {
                Err(_) => return Ok(()),
                Ok(Ok(message)) => self.seen.push(Record::from_message(&message)),
                Ok(Err(err)) => return Err(format!("kafka consumer: {err}")),
            }
        }
        Ok(())
    }

    /// Assign all partitions at the beginning. `false` when the topic is not
    /// there yet. Partitions added later are not read.
    async fn assign(&mut self) -> Result<bool, String> {
        let consumer = self.consumer();
        let topic = self.topic.clone();
        let partitions = tokio::task::spawn_blocking(move || {
            let metadata = consumer
                .fetch_metadata(Some(&topic), METADATA_TIMEOUT)
                .map_err(|err| format!("metadata request failed: {err}"))?;
            let ids: Vec<i32> = metadata
                .topics()
                .iter()
                .filter(|t| t.name() == topic && t.error().is_none())
                .flat_map(|t| t.partitions().iter().map(MetadataPartition::id))
                .collect();
            Ok::<_, String>(ids)
        })
        .await
        .map_err(|err| format!("metadata task failed: {err}"))??;
        if partitions.is_empty() {
            return Ok(false);
        }
        let mut list = TopicPartitionList::new();
        for id in partitions {
            list.add_partition_offset(&self.topic, id, Offset::Beginning)
                .map_err(|err| format!("cannot assign partition {id}: {err}"))?;
        }
        self.consumer()
            .assign(&list)
            .map_err(|err| format!("cannot assign {}: {err}", self.topic))?;
        self.assigned = true;
        Ok(true)
    }
}

impl Drop for TopicReader {
    /// Dropping a consumer blocks (it leaves its group and joins threads), so
    /// the last handle is dropped on a blocking thread.
    fn drop(&mut self) {
        let Some(consumer) = self.consumer.take() else {
            return;
        };
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            drop(runtime.spawn_blocking(move || drop(consumer)));
        }
    }
}
