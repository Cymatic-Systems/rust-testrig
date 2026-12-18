//! Kafka rig for testrig: one broker, one topic prefix per test.
//!
//! The container runs a single `KRaft` broker (no `ZooKeeper`) and starts once.
//! Each test gets a topic prefix: [`KafkaSlice::topic`] turns `"orders"` into
//! `t<id>.orders`, so tests never see each other's messages.
//!
//! The rig is client-agnostic: [`KafkaSlice::bootstrap_servers`] works with
//! rdkafka or any other Kafka client.
//!
//! # Cleanup
//!
//! `Lease::release` deletes every topic that starts with the test's prefix,
//! also topics the code under test created by itself. A lease that is only
//! dropped leaves its topics in the broker. Topics are cheap and there is no
//! sweep; a `Shared` container is removed after it has been idle for an hour.
//!
//! # Helpers and assertions
//!
//! [`create_topic`], [`produce`], [`produce_json`], [`consume_n`] and
//! [`consumer_for`] work on a slice, a lease or a plain `host:port` string
//! (see [`KafkaTarget`]), so they also work against a Kafka you run yourself.
//! Topic names are used as given. [`KafkaSlice::topic`] does not create the
//! topic: if the broker auto-creates topics (testrig's broker does), the first
//! produce does; otherwise call [`create_topic`].
//!
//! The [`assert`](mod@assert) module has `assert_record_created`,
//! `assert_no_record_within` and `assert_records_in_order`. They poll until a
//! timeout (`TESTRIG_ASSERT_TIMEOUT`, default 10s, `.within()` per call) and
//! panic with a report.
//!
//! ```no_run
//! use std::time::Duration;
//! use serde_json::json;
//! use testrig::assert::json_subset;
//! use testrig_kafka::assert::assert_record_created;
//!
//! # async fn demo(kafka: &testrig_kafka::KafkaSlice) {
//! let topic = kafka.topic("orders");
//! assert_record_created(kafka, &topic)
//!     .with_key("order-42")
//!     .with_value(json_subset(json!({ "status": "placed" })))
//!     .within(Duration::from_secs(10))
//!     .await;
//! # }
//! ```
//!
#![doc = include_str!("../README.md")]

pub mod assert;
mod component;
mod conformance;
mod handle;
pub mod helpers;
mod reader;

pub use component::Kafka;
pub use handle::{KafkaHandle, KafkaSlice};
pub use helpers::{
    KafkaTarget, Record, consume_n, consumer_for, create_topic, produce, produce_json,
};
