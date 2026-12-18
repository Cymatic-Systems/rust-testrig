//! testrig turns testcontainers-rs containers into composable, typed test
//! environments called rigs. Each premade tool (Kafka, Postgres, Redis) lives
//! in its own crate that starts the tool and ships helpers and assertions.
//!
//! # Cleanup
//!
//! The first container start in a process removes testrig containers left by
//! other runs. Reaping runs once per process, so once per test process under
//! nextest. It never fails an acquire.
//!
//! - `Fresh` containers of another session (`NEXTEST_RUN_ID`, else one per
//!   process, so each test binary under plain `cargo test`) are removed once
//!   created over an hour ago. Containers of the current session never are.
//! - `Shared` containers are removed when the key's lock file has not been
//!   touched by an acquire for over an hour and no process holds its lock.
//!   The clock runs from the last acquire, not the last use: a lease held
//!   longer than an hour, with no other acquire of that key, can be reaped by
//!   another process.
//!
//! Lock files live in `TESTRIG_LOCK_DIR`, default `/tmp/testrig` on unix
//! (not `$TMPDIR`, so shells with different temp dirs still see each other's
//! locks). Set it the same for every process that shares containers.
//!
//! Several users sharing one Docker daemon are out of scope for 0.1. Lock files
//! that are symlinks are refused.
//!
//! `TESTRIG_KEEP=on-failure` keeps a `Fresh` container when its test panics;
//! see [`Lease`].
//!
//! # Conformance
//!
//! [`conformance::run`] is the shared suite every tool crate passes: start,
//! readiness, slice isolation, release and reuse of a running shared container.
//!
//! Status: pre-0.1, under construction.

mod acquire;
pub mod assert;
mod component;
mod config;
pub mod conformance;
mod docker;
mod error;
mod key;
mod reap;
mod slice;
#[cfg(test)]
mod test_util;

pub use acquire::{Lease, acquire, acquire_fresh};
pub use component::{Component, Scope, StartContext};
pub use docker::Running;
pub use error::{BoxError, RigError};
pub use key::ComponentKey;
pub use slice::SliceId;
pub use testcontainers;
