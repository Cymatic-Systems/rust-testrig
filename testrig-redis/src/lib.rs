//! Redis rig for testrig: one container, one key prefix per test.
//!
//! The container starts once and every test uses database 0. Each test gets a
//! key prefix: [`RedisSlice::key`] turns `"orders:1"` into `t<id>:orders:1`, so
//! tests never see each other's keys.
//!
//! The rig is client-agnostic: [`RedisSlice::url`] works with the `redis`
//! crate or any other Redis client. The url has no database number.
//!
//! The prefix only separates keys that you name with [`RedisSlice::key`]. Pub/sub
//! channels, `FLUSHALL` and `KEYS *` in the code under test are not isolated;
//! use [`RedisSlice::key`] for channel names too. Other images that speak Redis
//! (for example `.repository("valkey/valkey")`) should work, but are untested.
//!
//! # Cleanup
//!
//! `Lease::release` deletes every key that starts with the test's prefix, also
//! keys the code under test created by itself. A lease that is only dropped
//! leaves its keys in the container. There is no sweep; a `Shared` container is
//! removed after it has been idle for an hour.
//!
#![doc = include_str!("../README.md")]

mod component;
mod handle;

pub use component::Redis;
pub use handle::{RedisHandle, RedisSlice};
