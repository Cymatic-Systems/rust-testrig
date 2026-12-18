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
#![doc = include_str!("../README.md")]

mod component;
mod handle;

pub use component::Kafka;
pub use handle::{KafkaHandle, KafkaSlice};
