//! Shared conformance suite for tool crates.
//!
//! A tool crate implements [`Conformance`] for its component and calls
//! [`run`] from one test. The suite checks, in order:
//!
//! 1. start and readiness: a `Fresh` lease can write a value and read it back
//! 2. isolation: two `Shared` leases held at once have different ids; once
//!    both have seen their own data, neither sees the other's
//! 3. release: [`Lease::release`](crate::Lease::release) on one lease works
//!    and the other lease still reads its own data
//! 4. restart under reuse: after all leases drop, acquiring the same key again
//!    works, and the new slice is clean and works
//!
//! [`run`] panics on the first failed check with
//! `conformance: <check>: <detail>`. It needs Docker.
//!
//! Reads are polled with [`assert::eventually`](crate::assert::eventually)
//! because some tools (Kafka) lag behind writes. Data that must be absent is
//! only checked after the data it could leak from was seen by its own slice,
//! so a slow read cannot pass the check by being empty.
//!
//! # Implementing it
//!
//! Implement [`Conformance`] in the tool crate, next to its [`Component`]
//! (the orphan rule bars an impl elsewhere). [`component`](Conformance::component)
//! must return a component with the same key every call: the suite acquires
//! the shared container again at the end and fails the `reuse` check otherwise.
//!
//! Write the methods as plain `async fn`; the trait's `impl Future + Send`
//! return accepts them. A method that never awaits trips
//! `clippy::unused_async_trait_impl` under pedantic: add
//! `#[allow(clippy::unused_async_trait_impl, reason = "the trait method is async")]`
//! on it. A body that is only an `async move` block behind an
//! `-> impl Future` signature trips `clippy::manual_async_fn` instead.
//! See `testrig-redis/src/conformance.rs` for a real impl.
//!
//! ```ignore
//! impl Conformance for Redis {
//!     fn component() -> Self {
//!         Redis::new()
//!     }
//!
//!     async fn write(slice: &RedisSlice, value: &str) -> Result<(), BoxError> {
//!         // store `value` in the slice
//!     }
//!
//!     async fn read(slice: &RedisSlice) -> Result<Vec<String>, BoxError> {
//!         // return everything stored in the slice
//!     }
//! }
//!
//! #[tokio::test]
//! async fn conforms() {
//!     testrig::conformance::run::<Redis>().await;
//! }
//! ```

use std::fmt::Display;
use std::future::Future;
use std::time::Duration;

use crate::assert::{Observed, Probe, eventually};
use crate::{BoxError, Component, ComponentKey, Lease, SliceId, acquire, acquire_fresh};

/// What a [`Component`] must offer so [`run`] can test it.
pub trait Conformance: Component + Sized {
    /// A component value to acquire. Called for every acquire in the suite.
    fn component() -> Self;

    /// Store `value` in the slice, so a later [`read`](Self::read) returns it.
    ///
    /// Create any table or topic the slice needs here; the suite calls
    /// nothing else first.
    fn write(slice: &Self::Slice, value: &str)
    -> impl Future<Output = Result<(), BoxError>> + Send;

    /// Everything stored in the slice so far, in any order.
    ///
    /// Each call returns everything written to the slice, without consuming
    /// it: the suite reads the same slice many times. For Kafka that means
    /// reading from the start each time (assign and seek to the beginning, no
    /// committed group offsets). A call should return well within the assert
    /// timeout (`TESTRIG_ASSERT_TIMEOUT`).
    fn read(slice: &Self::Slice) -> impl Future<Output = Result<Vec<String>, BoxError>> + Send;
}

/// Run the conformance suite against `T`.
///
/// # Panics
///
/// Panics with `conformance: <check>: <detail>` when a check fails.
pub async fn run<T: Conformance>() {
    let timeout = crate::config::assert_timeout()
        .unwrap_or_else(|err| fail("start", format!("bad assert timeout: {err}")));

    // every `component()` must give the same key, or step 4 misses the
    // container step 2 started
    let key = T::component().key();

    // 1. start and readiness
    let fresh = acquire_fresh(T::component())
        .await
        .unwrap_or_else(|err| fail("start", format!("acquire_fresh failed: {err}")));
    let marker_fresh = marker("fresh");
    write::<T>("start", &fresh, &marker_fresh).await;
    read_until_seen::<T>("start", timeout, &fresh, &marker_fresh).await;
    drop(fresh);

    // 2. isolation: two shared leases held at once
    let a = acquire_shared::<T>("isolation", key).await;
    let b = acquire_shared::<T>("isolation", key).await;
    if a.id() == b.id() {
        fail("isolation", format!("two leases share slice id {}", a.id()));
    }
    let (marker_a, marker_b) = (marker("a"), marker("b"));
    write::<T>("isolation", &a, &marker_a).await;
    write::<T>("isolation", &b, &marker_b).await;
    read_until_seen::<T>("isolation", timeout, &a, &marker_a).await;
    read_until_seen::<T>("isolation", timeout, &b, &marker_b).await;
    // both markers are visible to their own slice now: read again and check
    // that neither slice also shows the other's. b's marker is written last,
    // so an in-order reader of a shared log must pass a's marker to see it.
    let seen_a = read_until_seen::<T>("isolation", timeout, &a, &marker_a).await;
    let seen_b = read_until_seen::<T>("isolation", timeout, &b, &marker_b).await;
    if seen_a.contains(&marker_b) {
        fail(
            "isolation",
            format!("slice {} sees data of slice {}", a.id(), b.id()),
        );
    }
    if seen_b.contains(&marker_a) {
        fail(
            "isolation",
            format!("slice {} sees data of slice {}", b.id(), a.id()),
        );
    }

    // 3. release one, the other keeps its data
    if let Err(err) = a.release().await {
        fail("release", format!("release failed: {err}"));
    }
    read_until_seen::<T>("release", timeout, &b, &marker_b).await;

    // 4. restart under reuse: drop everything, acquire the same key again
    drop(b);
    let again = acquire_shared::<T>("reuse", key).await;
    let marker_new = marker("reuse");
    write::<T>("reuse", &again, &marker_new).await;
    let seen = read_until_seen::<T>("reuse", timeout, &again, &marker_new).await;
    let old = [&marker_fresh, &marker_a, &marker_b];
    if let Some(leaked) = old.into_iter().find(|m| seen.contains(m)) {
        fail("reuse", format!("new slice sees earlier data {leaked}"));
    }
}

#[track_caller]
fn fail(check: &str, detail: impl Display) -> ! {
    panic!("conformance: {check}: {detail}")
}

fn marker(role: &str) -> String {
    format!("{}-{role}", SliceId::random())
}

async fn acquire_shared<T: Conformance>(check: &str, key: ComponentKey) -> Lease<T> {
    let component = T::component();
    if component.key() != key {
        fail(
            check,
            "component() returned different keys on different calls",
        );
    }
    match acquire(component).await {
        Ok(lease) => lease,
        Err(err) => fail(check, format!("acquire failed: {err}")),
    }
}

async fn write<T: Conformance>(check: &str, lease: &Lease<T>, value: &str) {
    if let Err(err) = T::write(lease, value).await {
        fail(
            check,
            format!("write to slice {} failed: {err}", lease.id()),
        );
    }
}

/// Poll reads until `value` shows up; return that read.
async fn read_until_seen<T: Conformance>(
    check: &str,
    timeout: Duration,
    lease: &Lease<T>,
    value: &str,
) -> Vec<String> {
    let outcome = eventually(timeout, || async {
        match T::read(lease).await {
            Ok(items) if items.iter().any(|item| item == value) => Probe::Pass(items),
            Ok(items) => {
                let mut observed = Observed::default();
                for item in items {
                    observed.push(item);
                }
                Probe::Fail(observed)
            }
            Err(err) => {
                let mut observed = Observed::default();
                observed.push(format!("read error: {err}"));
                Probe::Fail(observed)
            }
        }
    })
    .await;
    match outcome {
        Ok(items) => items,
        Err(timeout) => fail(
            check,
            format!(
                "slice {} never returned {value}; last read: {}",
                lease.id(),
                timeout.observed.last_summary()
            ),
        ),
    }
}
