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
//! # Helpers and assertions
//!
//! [`set_json`], [`xadd`] and [`flush_slice`] run commands against a lease, a
//! slice or a plain url (`flush_slice` takes a slice only). Names are full key
//! names: use `lease.key("orders:1")`. [`flush_slice`] deletes the same keys as
//! `Lease::release`, but mid-test. [`mod@assert`] polls keys and streams until
//! they match (or, for `assert_key_absent`, until the key is gone), and panics
//! with a report of what it saw.
//!
//! ```no_run
//! use serde_json::json;
//! use testrig::acquire;
//! use testrig::assert::json_subset;
//! use testrig_redis::{Redis, assert::assert_key_exists, set_json};
//!
//! # async fn demo() -> Result<(), testrig::BoxError> {
//! let lease = acquire(Redis::new()).await?;
//! let key = lease.key("orders:1");
//! set_json(&lease, &key, &json!({"status": "placed", "total": 5})).await?;
//! assert_key_exists(&lease, &key)
//!     .with_value(json_subset(json!({"status": "placed"})))
//!     .await;
//! # Ok(())
//! # }
//! ```
//!
//! This crate passes `testrig::conformance::run`.
//!
//! # Cleanup
//!
//! `Lease::release` deletes every key that starts with the test's prefix, also
//! keys the code under test created by itself. A lease that is only dropped
//! leaves its keys in the container. There is no sweep; a `Shared` container is
//! removed after it has been idle for an hour.
//!
#![doc = include_str!("../README.md")]

pub mod assert;
mod component;
mod conformance;
mod handle;
mod helpers;

pub use component::Redis;
pub use handle::{RedisHandle, RedisSlice};
pub use helpers::{RedisTarget, flush_slice, set_json, xadd};
