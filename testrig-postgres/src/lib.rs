//! Postgres rig for testrig: one container, one database per test.
//!
//! The container starts once. Your migrations run once against a template
//! database; each test gets its own copy of it, so tests never see each
//! other's data. Needs Postgres 13 or newer (databases are dropped with
//! `WITH (FORCE)`).
//!
//! The rig is client-agnostic: [`PgSlice::url`] works with sqlx,
//! tokio-postgres, diesel-async, `SeaORM` or any other client. Migrations are
//! plain `.sql` files applied in file name order (see [`Postgres::migrations`]
//! for how statements are grouped). A team that uses a migration tool can skip
//! [`Postgres::migrations`] and run the tool against the slice url instead.
//!
//! # Helpers and assertions
//!
//! [`execute`], [`seed_from_file`] and [`truncate_all`] run SQL against a
//! lease, a slice or a plain url. [`mod@assert`] polls table contents until they
//! match, and panics with a report of the last observed rows.
//!
//! [`Postgres`] passes `testrig::conformance::run`.
//!
//! # Cleanup
//!
//! `Lease::release` drops the test's database and ends its open connections.
//! A lease that is only dropped leaves its database in the container. A
//! `Shared` container lives until it has been idle for an hour, and slice
//! databases of other sessions (another nextest run, or another process) are
//! swept on the next start once they are over 15 minutes old. Within one
//! session they stay until released or until the container is reaped.
//!
#![doc = include_str!("../README.md")]

pub mod assert;
mod component;
mod conformance;
mod handle;
pub mod helpers;

pub use component::Postgres;
pub use handle::{PgHandle, PgSlice};
pub use helpers::{PgTarget, execute, seed_from_file, truncate_all};
