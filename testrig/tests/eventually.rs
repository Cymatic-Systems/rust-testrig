//! Tests for the polling helpers `eventually` and `throughout`.
//!
//! Time is virtual (`start_paused`), so elapsed time is exact and tests are fast.

use std::cell::Cell;
use std::rc::Rc;
use std::time::Duration;

use testrig::assert::{Observed, POLL_INTERVAL, Probe, eventually, throughout};
use tokio::time::Instant;

fn observed_call(n: usize) -> Observed {
    let mut observed = Observed::default();
    observed.push(format!("call {n}"));
    observed
}

#[tokio::test(start_paused = true)]
async fn eventually_returns_value_without_waiting_when_first_probe_passes() {
    let calls = Rc::new(Cell::new(0_usize));
    let start = Instant::now();

    let result = eventually(Duration::from_secs(5), || {
        calls.set(calls.get() + 1);
        async { Probe::Pass(42) }
    })
    .await;

    assert_eq!(result.expect("probe passed"), 42);
    assert_eq!(calls.get(), 1);
    assert_eq!(start.elapsed(), Duration::ZERO);
}

#[tokio::test(start_paused = true)]
async fn eventually_returns_as_soon_as_probe_passes_on_third_call() {
    let calls = Rc::new(Cell::new(0_usize));
    let start = Instant::now();

    let result = eventually(Duration::from_secs(5), || {
        calls.set(calls.get() + 1);
        let n = calls.get();
        async move {
            if n < 3 {
                Probe::Fail(observed_call(n))
            } else {
                Probe::Pass("ready")
            }
        }
    })
    .await;

    assert_eq!(result.expect("probe passed"), "ready");
    assert_eq!(calls.get(), 3);
    assert_eq!(start.elapsed(), POLL_INTERVAL * 2);
}

#[tokio::test(start_paused = true)]
async fn eventually_times_out_with_last_observation_and_polls_every_interval() {
    let calls = Rc::new(Cell::new(0_usize));
    let within = Duration::from_secs(1);

    let result = eventually::<(), _, _>(within, || {
        calls.set(calls.get() + 1);
        let n = calls.get();
        async move { Probe::Fail(observed_call(n)) }
    })
    .await;

    let timeout = result.expect_err("probe never passes");
    assert!(timeout.waited >= within, "waited {:?}", timeout.waited);
    assert_eq!(POLL_INTERVAL, Duration::from_millis(100));
    // 1s / 100ms: 10 or 11 polls depending on whether the boundary poll runs.
    assert!((10..=11).contains(&calls.get()), "calls {}", calls.get());
    assert_eq!(timeout.observed.items(), [format!("call {}", calls.get())]);
}

#[tokio::test(start_paused = true)]
async fn throughout_returns_ok_after_full_window_when_every_probe_passes() {
    let calls = Rc::new(Cell::new(0_usize));
    let window = Duration::from_secs(1);
    let start = Instant::now();

    let result = throughout(window, || {
        calls.set(calls.get() + 1);
        async { Probe::Pass(()) }
    })
    .await;

    result.expect("every probe passed");
    assert!(start.elapsed() >= window, "elapsed {:?}", start.elapsed());
    assert!(calls.get() > 1, "calls {}", calls.get());
}

#[tokio::test(start_paused = true)]
async fn throughout_fails_on_first_failure_without_waiting_rest_of_window() {
    let calls = Rc::new(Cell::new(0_usize));
    let window = Duration::from_secs(10);
    let start = Instant::now();

    let result = throughout(window, || {
        calls.set(calls.get() + 1);
        let n = calls.get();
        async move {
            if n < 3 {
                Probe::Pass(())
            } else {
                Probe::Fail(observed_call(n))
            }
        }
    })
    .await;

    let timeout = result.expect_err("third probe fails");
    assert_eq!(timeout.observed.items(), ["call 3".to_string()]);
    assert_eq!(calls.get(), 3);
    assert!(start.elapsed() < window, "elapsed {:?}", start.elapsed());
}

#[tokio::test(start_paused = true)]
async fn eventually_stops_at_window_when_probe_never_returns() {
    let within = Duration::from_secs(1);
    let start = Instant::now();

    let result = eventually::<(), _, _>(within, std::future::pending).await;

    let timeout = result.expect_err("probe hangs");
    assert_eq!(start.elapsed(), within);
    assert_eq!(timeout.observed.items(), [] as [String; 0]);
    assert_eq!(
        timeout.observed.cutoff(),
        Some("probe still running at end of 1s window")
    );
}

#[tokio::test(start_paused = true)]
async fn eventually_keeps_last_fail_observation_when_later_probe_hangs() {
    let calls = Rc::new(Cell::new(0_usize));
    let within = Duration::from_secs(1);
    let start = Instant::now();

    let result = eventually::<(), _, _>(within, || {
        calls.set(calls.get() + 1);
        let n = calls.get();
        async move {
            if n < 3 {
                Probe::Fail(observed_call(n))
            } else {
                std::future::pending().await
            }
        }
    })
    .await;

    let timeout = result.expect_err("third probe hangs");
    assert_eq!(start.elapsed(), within);
    let items = timeout.observed.items();
    assert_eq!(items.len(), 1, "{items:?}");
    assert_eq!(items[0], "call 2");
    assert_eq!(
        timeout.observed.cutoff(),
        Some("probe still running at end of 1s window")
    );
}

#[tokio::test(start_paused = true)]
async fn throughout_is_ok_at_window_end_when_probe_hangs() {
    let window = Duration::from_secs(1);
    let start = Instant::now();

    let result = throughout(window, std::future::pending).await;

    result.expect("window passed without a failure");
    assert_eq!(start.elapsed(), window);
}
