//! testrig turns testcontainers-rs containers into composable, typed test
//! environments called rigs. Each premade tool (Kafka, Postgres, Redis) lives
//! in its own crate that starts the tool and ships helpers and assertions.
//!
//! Status: pre-0.1, under construction.

mod acquire;
mod component;
mod config;
mod docker;
mod error;
mod key;
mod slice;

pub use acquire::{Lease, acquire, acquire_fresh};
pub use component::{Component, Scope, StartContext};
pub use docker::Running;
pub use error::{BoxError, RigError};
pub use key::ComponentKey;
pub use slice::SliceId;
pub use testcontainers;
