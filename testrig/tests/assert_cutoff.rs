//! Tests that a cut-off probe note does not change the counts in a failure report.
//!
//! Time is virtual (`start_paused`), so the cut-off probe is exact and tests are fast.

use std::cell::Cell;
use std::rc::Rc;
use std::time::Duration;

use testrig::assert::{Observed, Probe, Report, eventually};

const NOTE: &str = "probe still running at end of 1s window";

fn observed_items(n: usize) -> Observed {
    let mut observed = Observed::default();
    for i in 0..n {
        observed.push(format!("item {i}"));
    }
    observed
}

/// First probe fails with `n` items, every later probe hangs past the window.
async fn report_when_last_probe_cut_off(n: usize) -> String {
    let calls = Rc::new(Cell::new(0_usize));
    let result = eventually::<(), _, _>(Duration::from_secs(1), || {
        calls.set(calls.get() + 1);
        let first = calls.get() == 1;
        async move {
            if first {
                Probe::Fail(observed_items(n))
            } else {
                std::future::pending().await
            }
        }
    })
    .await;
    let timeout = result.expect_err("later probe hangs");
    Report::new("assert_rows", "table t")
        .timeout(timeout, "rows")
        .render()
}

#[tokio::test(start_paused = true)]
async fn cut_off_note_is_shown_but_not_counted_for_small_observation() {
    let text = report_when_last_probe_cut_off(2).await;

    assert!(text.contains("observed 2 rows:"), "{text}");
    assert!(text.contains("#0 item 0"), "{text}");
    assert!(text.contains("#1 item 1"), "{text}");
    assert!(text.contains(NOTE), "{text}");
    assert!(!text.contains("earlier"), "{text}");
}

#[tokio::test(start_paused = true)]
async fn cut_off_note_does_not_inflate_count_or_push_out_a_real_item() {
    let text = report_when_last_probe_cut_off(25).await;

    assert!(text.contains("observed 25 rows:"), "{text}");
    assert!(text.contains("... 5 earlier rows not shown"), "{text}");
    for i in 5..25 {
        assert!(
            text.contains(&format!("#{i} item {i}")),
            "missing {i}: {text}"
        );
    }
    assert!(!text.contains("#4 "), "{text}");
    assert!(!text.contains("#25"), "{text}");
    assert!(text.contains(NOTE), "{text}");
}

#[tokio::test(start_paused = true)]
async fn cut_off_note_is_shown_after_zero_observed_items() {
    let result = eventually::<(), _, _>(Duration::from_secs(1), std::future::pending).await;
    let timeout = result.expect_err("probe hangs");

    let text = Report::new("assert_rows", "table t")
        .timeout(timeout, "rows")
        .render();

    assert!(text.contains("observed 0 rows"), "{text}");
    assert!(text.ends_with(NOTE), "{text}");
}

#[tokio::test(start_paused = true)]
async fn report_has_no_note_when_no_probe_is_cut_off() {
    let result = eventually::<(), _, _>(Duration::from_secs(1), || async {
        Probe::Fail(observed_items(25))
    })
    .await;
    let timeout = result.expect_err("probe never passes");

    let text = Report::new("assert_rows", "table t")
        .timeout(timeout, "rows")
        .render();

    assert!(text.contains("observed 25 rows:"), "{text}");
    assert!(text.contains("... 5 earlier rows not shown"), "{text}");
    assert!(text.contains("#24 item 24"), "{text}");
    assert!(!text.contains("still running"), "{text}");
}
