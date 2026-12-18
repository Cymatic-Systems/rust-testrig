//! Eventually-consistent assertion helpers: polling, matchers and failure
//! reports. Tool crates build their `assert_*` functions on these.
//!
//! `assert_*` functions panic with a [`Report`]; helpers that fetch data
//! return `Result`. Values are matched with closures or [`json_subset`].
//!
//! A tool crate builds an assertion from [`eventually`], a [`Matcher`] and a
//! [`Report`]. A closure matcher describes itself as "matches predicate", so
//! add your own `.expected(...)` line to say what the closure checks.
//!
//! ```
//! use testrig::assert::{
//!     Matcher, Observed, Probe, Report, default_timeout, eventually, json_subset,
//! };
//! use serde_json::{Value, json};
//!
//! async fn fetch_records() -> Vec<Value> {
//!     vec![json!({"id": 42, "status": "placed"})] // a tool crate reads its topic or table
//! }
//!
//! async fn assert_record_created(matcher: impl Matcher<Value>) {
//!     let outcome = eventually(default_timeout(), || async {
//!         let mut observed = Observed::default();
//!         for record in fetch_records().await {
//!             if matcher.check(&record).is_ok() {
//!                 return Probe::Pass(record);
//!             }
//!             observed.push(record.to_string());
//!         }
//!         Probe::Fail(observed)
//!     })
//!     .await;
//!     if let Err(timeout) = outcome {
//!         Report::new("assert_record_created", "topic orders")
//!             .expected(matcher.describe())
//!             .timeout(timeout, "records")
//!             .fail();
//!     }
//! }
//!
//! # tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap().block_on(
//! assert_record_created(json_subset(json!({"status": "placed"})))
//! # );
//! ```

use std::fmt::{Display, Write as _};
use std::future::Future;
use std::time::Duration;

use serde_json::Value;
use tokio::time::Instant;

/// Delay between probes.
pub const POLL_INTERVAL: Duration = Duration::from_millis(100);

/// Most items an [`Observed`] keeps.
pub const MAX_OBSERVED: usize = 20;

/// Assert timeout: `TESTRIG_ASSERT_TIMEOUT` (`"10"` or `"10s"`), default 10s.
///
/// # Panics
///
/// Panics with a clear message when the variable holds a bad value.
#[must_use]
#[track_caller]
pub fn default_timeout() -> Duration {
    unwrap_timeout(crate::config::assert_timeout())
}

#[track_caller]
fn unwrap_timeout(parsed: Result<Duration, crate::RigError>) -> Duration {
    match parsed {
        Ok(timeout) => timeout,
        Err(err) => panic!("assertion cannot start: {err}"),
    }
}

/// Result of one probe.
#[derive(Debug)]
pub enum Probe<T> {
    /// The probe found what it wanted.
    Pass(T),
    /// The probe did not; holds what it saw.
    Fail(Observed),
}

/// What a failed probe saw. Keeps the last [`MAX_OBSERVED`] items.
#[derive(Clone, Debug, Default)]
pub struct Observed {
    items: Vec<String>,
    closest: Option<(usize, String)>,
    total: usize,
    cutoff: Option<String>,
}

impl Observed {
    /// Note that the last probe was cut off at the end of the window. Not an
    /// item: it is not counted and does not push items out of the window.
    #[must_use]
    pub fn cutoff(&self) -> Option<&str> {
        self.cutoff.as_deref()
    }

    /// Rendered items, oldest first, at most [`MAX_OBSERVED`].
    #[must_use]
    pub fn items(&self) -> &[String] {
        &self.items
    }

    /// Count of all items seen, including those dropped from `items()`.
    #[must_use]
    pub fn total(&self) -> usize {
        self.total
    }

    /// Index in the full sequence (`0..total`) of the closest item, with its note.
    #[must_use]
    pub fn closest_item(&self) -> Option<&(usize, String)> {
        self.closest.as_ref()
    }

    /// Add an item, dropping the oldest when over the limit.
    pub fn push(&mut self, item: impl Into<String>) {
        self.total += 1;
        if self.items.len() == MAX_OBSERVED {
            self.items.remove(0);
        }
        self.items.push(item.into());
    }

    /// One-line summary: the last item, then the cut-off note, joined with `; `.
    /// Empty when there is neither.
    #[must_use]
    pub fn last_summary(&self) -> String {
        match (self.items.last(), &self.cutoff) {
            (Some(item), Some(note)) => format!("{item}; {note}"),
            (Some(item), None) => item.clone(),
            (None, Some(note)) => note.clone(),
            (None, None) => String::new(),
        }
    }

    /// Set the cut-off note, shown after the items.
    pub(crate) fn set_cutoff(&mut self, note: impl Into<String>) {
        self.cutoff = Some(note.into());
    }

    /// Mark the item at `idx` (index in the full sequence) as closest, with a mismatch note.
    /// The report shows the note only when that item is among the shown last 20.
    pub fn closest(&mut self, idx: usize, note: impl Into<String>) {
        self.closest = Some((idx, note.into()));
    }
}

/// A probe never passed in time (or, for [`throughout`], failed in the window).
#[derive(Debug)]
pub struct Timeout {
    /// How long the poll ran.
    pub waited: Duration,
    /// The last observation.
    pub observed: Observed,
}

/// Poll `probe` every [`POLL_INTERVAL`] until it passes or `within` elapses.
///
/// Each probe is capped by the time left in the window, so a probe that never
/// returns cannot run past `within`. A probe that is ready at once still runs
/// once, even with a zero window. When a probe is cut off, the [`Timeout`]
/// holds the last failed observation plus a cut-off note "probe still running
/// at end of `<within>` window" (see [`Observed::cutoff`]).
///
/// # Errors
///
/// Returns [`Timeout`] with the last observation when the window ends.
pub async fn eventually<T, F, Fut>(within: Duration, mut probe: F) -> Result<T, Timeout>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Probe<T>>,
{
    let start = Instant::now();
    let mut last = Observed::default();
    loop {
        let remaining = within.saturating_sub(start.elapsed());
        let observed = match tokio::time::timeout(remaining, probe()).await {
            Ok(Probe::Pass(value)) => return Ok(value),
            Ok(Probe::Fail(observed)) => observed,
            Err(_) => {
                last.set_cutoff(format!("probe still running at end of {within:?} window"));
                return Err(Timeout {
                    waited: start.elapsed(),
                    observed: last,
                });
            }
        };
        let waited = start.elapsed();
        if waited >= within {
            return Err(Timeout { waited, observed });
        }
        last = observed;
        tokio::time::sleep(POLL_INTERVAL.min(within.saturating_sub(waited))).await;
    }
}

/// Check `probe` for the whole `window`, for negative assertions.
///
/// Each probe is capped by the time left in the window. A probe still running
/// when the window ends has not failed, so the window counts as held.
///
/// # Errors
///
/// Returns [`Timeout`] on the first failed probe; `waited` is how long the
/// window held.
pub async fn throughout<F, Fut>(window: Duration, mut probe: F) -> Result<(), Timeout>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Probe<()>>,
{
    let start = Instant::now();
    loop {
        let remaining = window.saturating_sub(start.elapsed());
        match tokio::time::timeout(remaining, probe()).await {
            Ok(Probe::Fail(observed)) => {
                return Err(Timeout {
                    waited: start.elapsed(),
                    observed,
                });
            }
            Ok(Probe::Pass(())) => {}
            Err(_) => return Ok(()),
        }
        let waited = start.elapsed();
        if waited >= window {
            return Ok(());
        }
        tokio::time::sleep(POLL_INTERVAL.min(window.saturating_sub(waited))).await;
    }
}

/// Matches a value: closures or [`json_subset`].
pub trait Matcher<T: ?Sized>: Send + Sync {
    /// `Err` holds a short mismatch note, like `status "pending" != "placed"`.
    ///
    /// # Errors
    ///
    /// Returns the mismatch note when `actual` does not match.
    fn check(&self, actual: &T) -> Result<(), String>;

    /// Short text for the report, like `⊇ {"status":"placed"}`.
    fn describe(&self) -> String;
}

impl<T: ?Sized, F: Fn(&T) -> bool + Send + Sync> Matcher<T> for F {
    fn check(&self, actual: &T) -> Result<(), String> {
        if self(actual) {
            Ok(())
        } else {
            Err("predicate returned false".to_string())
        }
    }

    fn describe(&self) -> String {
        "matches predicate".to_string()
    }
}

/// Match JSON that contains `expected`: objects may have extra keys, arrays
/// must have equal length with elementwise subsets, scalars must be equal.
///
/// Values compare with `serde_json::Value` equality, so `1` does not match
/// `1.0`, and `null` matches `null` only when the key is present: a missing
/// key fails with `missing key`, even when the expected value is `null`.
#[must_use]
pub fn json_subset(expected: Value) -> JsonSubset {
    JsonSubset(expected)
}

/// Matcher built by [`json_subset`].
#[derive(Clone, Debug)]
pub struct JsonSubset(Value);

impl Matcher<Value> for JsonSubset {
    fn check(&self, actual: &Value) -> Result<(), String> {
        match mismatch(&self.0, actual, "") {
            Some(note) => Err(note),
            None => Ok(()),
        }
    }

    fn describe(&self) -> String {
        format!("⊇ {}", self.0)
    }
}

fn mismatch(expected: &Value, actual: &Value, path: &str) -> Option<String> {
    let at = |note: String| {
        if path.is_empty() {
            note
        } else {
            format!("{path} {note}")
        }
    };
    match (expected, actual) {
        (Value::Object(want), Value::Object(have)) => want.iter().find_map(|(key, want_value)| {
            let child = if path.is_empty() {
                key.clone()
            } else {
                format!("{path}.{key}")
            };
            match have.get(key) {
                Some(have_value) => mismatch(want_value, have_value, &child),
                None => Some(format!("missing key {child}")),
            }
        }),
        (Value::Array(want), Value::Array(have)) => {
            if want.len() != have.len() {
                return Some(at(format!("len {} != {}", have.len(), want.len())));
            }
            want.iter().zip(have).enumerate().find_map(|(i, (w, h))| {
                let child = if path.is_empty() {
                    i.to_string()
                } else {
                    format!("{path}.{i}")
                };
                mismatch(w, h, &child)
            })
        }
        _ if expected == actual => None,
        _ => Some(at(format!("{actual} != {expected}"))),
    }
}

/// Failure report; [`Report::fail`] panics with the rendered text.
#[derive(Debug)]
pub struct Report {
    assertion: String,
    target: String,
    expected: Vec<String>,
    outcome: Option<Outcome>,
}

#[derive(Debug)]
enum Outcome {
    Timeout { t: Timeout, noun: String },
    Violation { t: Timeout, noun: String },
}

impl Report {
    /// Start a report, like `new("assert_record_created", "topic t7f3a.orders")`.
    #[must_use]
    pub fn new(assertion: &str, target: impl Display) -> Self {
        Self {
            assertion: assertion.to_string(),
            target: target.to_string(),
            expected: Vec::new(),
            outcome: None,
        }
    }

    /// Add an expectation; lines are joined with `, `.
    #[must_use]
    pub fn expected(mut self, line: impl Display) -> Self {
        self.expected.push(line.to_string());
        self
    }

    /// Set waited time and observation after a timeout; `noun` is "records", "rows", ...
    #[must_use]
    pub fn timeout(mut self, t: Timeout, noun: &str) -> Self {
        self.outcome = Some(Outcome::Timeout {
            t,
            noun: noun.to_string(),
        });
        self
    }

    /// Like [`Report::timeout`] for [`throughout`] violations: "failed within".
    #[must_use]
    pub fn violation(mut self, t: Timeout, noun: &str) -> Self {
        self.outcome = Some(Outcome::Violation {
            t,
            noun: noun.to_string(),
        });
        self
    }

    /// Render the report text.
    #[must_use]
    pub fn render(&self) -> String {
        let (t, noun, mut out) = match &self.outcome {
            Some(Outcome::Timeout { t, noun }) => (
                t,
                noun,
                format!(
                    "{} failed after {:.1}s on {}",
                    self.assertion,
                    t.waited.as_secs_f64(),
                    self.target
                ),
            ),
            Some(Outcome::Violation { t, noun }) => (
                t,
                noun,
                format!(
                    "{} failed within {:.1}s on {}",
                    self.assertion,
                    t.waited.as_secs_f64(),
                    self.target
                ),
            ),
            None => {
                let mut out = format!("{} failed on {}", self.assertion, self.target);
                if !self.expected.is_empty() {
                    let _ = write!(out, "\n  expected: {}", self.expected.join(", "));
                }
                return out;
            }
        };
        if !self.expected.is_empty() {
            let _ = write!(out, "\n  expected: {}", self.expected.join(", "));
        }
        {
            let obs = &t.observed;
            if obs.total == 0 {
                let _ = write!(out, "\n  observed 0 {noun}");
            } else {
                let _ = write!(out, "\n  observed {} {noun}:", obs.total);
                let hidden = obs.total.saturating_sub(obs.items.len());
                if hidden > 0 {
                    let _ = write!(out, "\n    ... {hidden} earlier {noun} not shown");
                }
                let first = hidden;
                for (offset, item) in obs.items.iter().enumerate() {
                    let i = first + offset;
                    let _ = write!(out, "\n    #{i} {item}");
                    if let Some((_, note)) = obs.closest.as_ref().filter(|(idx, _)| *idx == i) {
                        let _ = write!(out, "  <- closest: {note}");
                    }
                }
            }
            if let Some(note) = &obs.cutoff {
                let _ = write!(out, "\n    {note}");
            }
        }
        out
    }

    /// Panic with the rendered report.
    ///
    /// # Panics
    ///
    /// Always.
    #[track_caller]
    pub fn fail(&self) -> ! {
        panic!("{}", self.render())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn observed_keeps_last_20_and_counts_all() {
        let mut observed = Observed::default();
        for i in 0..25 {
            observed.push(i.to_string());
        }
        assert_eq!(observed.total(), 25);
        assert_eq!(observed.items().len(), MAX_OBSERVED);
        assert_eq!(observed.items().first().unwrap(), "5");
        assert_eq!(observed.items().last().unwrap(), "24");
    }

    #[test]
    fn last_summary_joins_last_item_and_cutoff() {
        let mut observed = Observed::default();
        assert_eq!(observed.last_summary(), "");
        observed.set_cutoff("cut");
        assert_eq!(observed.last_summary(), "cut");
        observed.push("a");
        observed.push("b");
        assert_eq!(observed.last_summary(), "b; cut");
        let mut no_note = Observed::default();
        no_note.push("a");
        assert_eq!(no_note.last_summary(), "a");
    }

    fn timeout_of(items: &[&str]) -> Timeout {
        let mut observed = Observed::default();
        for item in items {
            observed.push(*item);
        }
        Timeout {
            waited: Duration::from_millis(1500),
            observed,
        }
    }

    #[test]
    fn violation_renders_failed_within() {
        let text = Report::new("assert_no_record", "topic t")
            .violation(timeout_of(&["a"]), "records")
            .render();
        assert_eq!(
            text,
            "assert_no_record failed within 1.5s on topic t\n  observed 1 records:\n    #0 a"
        );
    }

    #[test]
    fn report_without_outcome_has_no_time_or_observed() {
        let text = Report::new("assert_x", "t")
            .expected("a")
            .expected("b")
            .render();
        assert_eq!(text, "assert_x failed on t\n  expected: a, b");
    }

    #[test]
    fn closest_outside_shown_window_renders_no_note() {
        let mut t = timeout_of(&[]);
        for i in 0..25 {
            t.observed.push(i.to_string());
        }
        t.observed.closest(1, "gone");
        let text = Report::new("a", "t").timeout(t, "rows").render();
        assert!(!text.contains("closest"), "{text}");
        assert!(text.contains("... 5 earlier rows not shown"), "{text}");
    }

    #[tokio::test(start_paused = true)]
    async fn zero_window_runs_probe_once() {
        let mut calls = 0;
        let result = eventually(Duration::ZERO, || {
            calls += 1;
            async { Probe::<()>::Fail(Observed::default()) }
        })
        .await;
        assert!(result.is_err());
        assert_eq!(calls, 1);

        let mut calls = 0;
        let result = throughout(Duration::ZERO, || {
            calls += 1;
            async { Probe::Pass(()) }
        })
        .await;
        assert!(result.is_ok());
        assert_eq!(calls, 1);
    }

    #[test]
    #[should_panic(
        expected = "assertion cannot start: invalid config: TESTRIG_ASSERT_TIMEOUT=\"x\""
    )]
    fn bad_timeout_panics_with_clear_message() {
        unwrap_timeout(crate::config::parse_assert_timeout(Some("x")));
    }

    #[test]
    fn json_subset_edge_cases() {
        use serde_json::json;
        let one = json_subset(json!({"n": 1}));
        assert!(one.check(&json!({"n": 1.0})).is_err());
        let null = json_subset(json!({"n": null}));
        assert_eq!(null.check(&json!({"n": null})), Ok(()));
        assert_eq!(null.check(&json!({})), Err("missing key n".to_string()));
        let arr = json_subset(json!({"items": [1, 2]}));
        assert_eq!(
            arr.check(&json!({"items": [1, 2, 3]})),
            Err("items len 3 != 2".to_string())
        );
    }
}
