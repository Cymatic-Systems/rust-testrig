//! Assertions on topic contents. They poll until the timeout
//! (`TESTRIG_ASSERT_TIMEOUT`, default 10s) and panic with a report that lists
//! the last 20 observed records. A missing topic counts as "not yet"; a
//! consumer error shows as an `error:` line in the final report when no
//! record was read. [`assert_no_record_within`] panics when it could not read
//! the topic at all.
//!
//! Each assertion takes a slice, a lease, or a plain bootstrap address, and
//! the full topic name. It reads the topic from offset 0 with a throwaway
//! consumer group, so records produced before the assertion count.
//!
//! Each assertion returns a builder: call `.within(duration)` to override the
//! timeout for one call, then `.await`.
//!
//! A value matcher must be `'static`: a closure that borrows locals needs
//! `move` (`json_subset` owns its value, so it is fine). The value is matched
//! as JSON, or as a string when it is not JSON.
//!
//! Partitions added after an assertion starts are not read.
//!
//! [`assert_no_record_within`] waits its whole window. Windows under about
//! 300 ms are best effort: it panics with `could not read topic` when the
//! broker has not answered a metadata request in that time. A record produced
//! in the last few hundred ms of the window may not be fetched before it
//! closes, so it may not count: leave margin after the action under test.

use std::future::{Future, IntoFuture};
use std::pin::Pin;
use std::time::Duration;

use serde_json::Value;
use testrig::assert::{
    Matcher, Observed, Probe, Report, Timeout, default_timeout, eventually, throughout,
};
use tokio::sync::Mutex;

use crate::KafkaTarget;
use crate::helpers::Record;
use crate::reader::TopicReader;

/// Longest value text shown in a report.
const MAX_VALUE_CHARS: usize = 200;

type Pending = Pin<Box<dyn Future<Output = ()> + Send>>;

/// Matcher that accepts any value: the default of the builders.
#[derive(Clone, Copy, Debug)]
pub struct AnyValue;

impl Matcher<Value> for AnyValue {
    fn check(&self, _actual: &Value) -> Result<(), String> {
        Ok(())
    }

    fn describe(&self) -> String {
        "any value".to_string()
    }
}

/// Key and value conditions shared by the record assertions.
struct Filter<M> {
    key: Option<String>,
    value: Option<M>,
}

impl<M: Matcher<Value>> Filter<M> {
    fn key_ok(&self, record: &Record) -> bool {
        self.key
            .as_ref()
            .is_none_or(|key| record.key.as_ref() == Some(key))
    }

    fn value_check(&self, record: &Record) -> Result<(), String> {
        match &self.value {
            Some(matcher) => matcher.check(&record.json()),
            None => Ok(()),
        }
    }

    fn passes(&self, record: &Record) -> bool {
        self.key_ok(record) && self.value_check(record).is_ok()
    }

    /// Expectation lines for the report.
    fn describe(&self) -> Vec<String> {
        let mut lines = Vec::new();
        if let Some(key) = &self.key {
            lines.push(format!("key = {key:?}"));
        }
        if let Some(matcher) = &self.value {
            lines.push(format!("value {}", matcher.describe()));
        }
        if lines.is_empty() {
            lines.push("any record".to_string());
        }
        lines
    }

    fn report(&self, assertion: &str, topic: &str) -> Report {
        let report = Report::new(assertion, format!("topic {topic}"));
        self.describe().into_iter().fold(report, Report::expected)
    }
}

/// Records as report lines. A record whose key matches but whose value does
/// not is marked as the closest.
fn observe<M: Matcher<Value>>(records: &[Record], filter: &Filter<M>) -> Observed {
    let mut observed = Observed::default();
    for record in records {
        observed.push(describe_record(record));
        if filter.key_ok(record)
            && let Err(note) = filter.value_check(record)
        {
            observed.closest(observed.total() - 1, note);
        }
    }
    observed
}

fn describe_record(record: &Record) -> String {
    let key = record
        .key
        .as_ref()
        .map_or_else(|| "null".to_string(), |key| format!("{key:?}"));
    let value = record
        .value
        .as_deref()
        .map_or_else(|| "null".to_string(), truncate);
    format!("key={key} value={value}")
}

fn truncate(text: &str) -> String {
    match text.char_indices().nth(MAX_VALUE_CHARS) {
        Some((end, _)) => format!("{}…", &text[..end]),
        None => text.to_string(),
    }
}

fn start_reader(assertion: &str, bootstrap: &str, topic: &str) -> Mutex<TopicReader> {
    match TopicReader::new(bootstrap, topic) {
        Ok(reader) => Mutex::new(reader),
        Err(text) => panic!("{assertion} cannot start: {text}"),
    }
}

/// Report items for what the reader holds: its records, or its error when it
/// has read nothing.
fn observed_from<M: Matcher<Value>>(reader: &TopicReader, filter: &Filter<M>) -> Observed {
    match &reader.last_error {
        Some(text) if reader.seen.is_empty() => {
            let mut observed = Observed::default();
            observed.push(format!("error: {text}"));
            observed
        }
        _ => observe(&reader.seen, filter),
    }
}

/// Poll until `satisfied` holds for the records read, or `within` ends. The
/// window can cut a probe off after it read records, so the last word is
/// `satisfied` on what the reader holds, not the probe's result.
async fn wait_until<M: Matcher<Value>>(
    reader: &Mutex<TopicReader>,
    filter: &Filter<M>,
    within: Duration,
    satisfied: impl Fn(&[Record]) -> bool,
) -> Result<(), Timeout> {
    let satisfied = &satisfied;
    let outcome = eventually(within, move || async move {
        let mut reader = reader.lock().await;
        let _ = reader.poll().await;
        if satisfied(&reader.seen) {
            Probe::Pass(())
        } else {
            Probe::Fail(Observed::default())
        }
    })
    .await;
    let Err(mut timeout) = outcome else {
        return Ok(());
    };
    let reader = reader.lock().await;
    if satisfied(&reader.seen) {
        return Ok(());
    }
    timeout.observed = observed_from(&reader, filter);
    Err(timeout)
}

/// Builder from [`assert_record_created`].
#[must_use = "await it to run the assertion"]
pub struct RecordCreated<M = AnyValue> {
    bootstrap: String,
    topic: String,
    filter: Filter<M>,
    within: Option<Duration>,
}

/// Builder from [`assert_no_record_within`].
#[must_use = "await it to run the assertion"]
pub struct NoRecord<M = AnyValue> {
    bootstrap: String,
    topic: String,
    filter: Filter<M>,
    window: Duration,
}

/// Builder from [`assert_records_in_order`].
#[must_use = "await it to run the assertion"]
pub struct RecordsInOrder {
    bootstrap: String,
    topic: String,
    keys: Vec<String>,
    within: Option<Duration>,
}

/// Wait until a record of `topic` matches, else panic. Narrow it with
/// `.with_key(..)` and `.with_value(..)` (closure or `json_subset`).
pub fn assert_record_created(target: &(impl KafkaTarget + ?Sized), topic: &str) -> RecordCreated {
    RecordCreated {
        bootstrap: target.kafka_bootstrap().to_string(),
        topic: topic.to_string(),
        filter: Filter {
            key: None,
            value: None,
        },
        within: None,
    }
}

/// Check that no record of `topic` matches for the whole `window`, else
/// panic. Records that are already in the topic count.
///
/// A record produced in the last few hundred ms of the window may not be
/// fetched before it closes, so it may not count: leave margin after the
/// action under test.
pub fn assert_no_record_within(
    target: &(impl KafkaTarget + ?Sized),
    topic: &str,
    window: Duration,
) -> NoRecord {
    NoRecord {
        bootstrap: target.kafka_bootstrap().to_string(),
        topic: topic.to_string(),
        filter: Filter {
            key: None,
            value: None,
        },
        window,
    }
}

/// Wait until the record keys of `topic` contain `keys` in this order (other
/// records may sit between them), else panic. Order holds per partition, so
/// use a one-partition topic.
pub fn assert_records_in_order(
    target: &(impl KafkaTarget + ?Sized),
    topic: &str,
    keys: &[&str],
) -> RecordsInOrder {
    RecordsInOrder {
        bootstrap: target.kafka_bootstrap().to_string(),
        topic: topic.to_string(),
        keys: keys.iter().map(|key| (*key).to_string()).collect(),
        within: None,
    }
}

impl<M> RecordCreated<M> {
    /// Only records with exactly this key match.
    pub fn with_key(mut self, key: &str) -> Self {
        self.filter.key = Some(key.to_string());
        self
    }

    /// Only records whose value matches (as JSON, else as a string).
    pub fn with_value<N: Matcher<Value> + 'static>(self, matcher: N) -> RecordCreated<N> {
        RecordCreated {
            bootstrap: self.bootstrap,
            topic: self.topic,
            filter: Filter {
                key: self.filter.key,
                value: Some(matcher),
            },
            within: self.within,
        }
    }

    /// Use `within` instead of the default timeout.
    pub fn within(mut self, within: Duration) -> Self {
        self.within = Some(within);
        self
    }
}

impl<M> NoRecord<M> {
    /// Only records with exactly this key count as a violation.
    pub fn with_key(mut self, key: &str) -> Self {
        self.filter.key = Some(key.to_string());
        self
    }

    /// Only records whose value matches (as JSON, else as a string) count.
    pub fn with_value<N: Matcher<Value> + 'static>(self, matcher: N) -> NoRecord<N> {
        NoRecord {
            bootstrap: self.bootstrap,
            topic: self.topic,
            filter: Filter {
                key: self.filter.key,
                value: Some(matcher),
            },
            window: self.window,
        }
    }
}

impl RecordsInOrder {
    /// Use `within` instead of the default timeout.
    pub fn within(mut self, within: Duration) -> Self {
        self.within = Some(within);
        self
    }
}

impl<M: Matcher<Value> + 'static> IntoFuture for RecordCreated<M> {
    type Output = ();
    type IntoFuture = Pending;

    fn into_future(self) -> Pending {
        Box::pin(async move {
            let within = self.within.unwrap_or_else(default_timeout);
            record_created(&self.bootstrap, &self.topic, &self.filter, within).await;
        })
    }
}

impl<M: Matcher<Value> + 'static> IntoFuture for NoRecord<M> {
    type Output = ();
    type IntoFuture = Pending;

    fn into_future(self) -> Pending {
        Box::pin(async move {
            no_record(&self.bootstrap, &self.topic, &self.filter, self.window).await;
        })
    }
}

impl IntoFuture for RecordsInOrder {
    type Output = ();
    type IntoFuture = Pending;

    fn into_future(self) -> Pending {
        Box::pin(async move {
            let within = self.within.unwrap_or_else(default_timeout);
            records_in_order(&self.bootstrap, &self.topic, &self.keys, within).await;
        })
    }
}

async fn record_created<M: Matcher<Value>>(
    bootstrap: &str,
    topic: &str,
    filter: &Filter<M>,
    within: Duration,
) {
    let reader = start_reader("assert_record_created", bootstrap, topic);
    let any_passes = |records: &[Record]| records.iter().any(|record| filter.passes(record));
    if let Err(timeout) = wait_until(&reader, filter, within, any_passes).await {
        filter
            .report("assert_record_created", topic)
            .timeout(timeout, "records")
            .fail();
    }
}

async fn no_record<M: Matcher<Value>>(
    bootstrap: &str,
    topic: &str,
    filter: &Filter<M>,
    window: Duration,
) {
    let reader = start_reader("assert_no_record_within", bootstrap, topic);
    let reader_ref = &reader;
    let outcome = throughout(window, move || async move {
        let mut reader = reader_ref.lock().await;
        let _ = reader.poll().await;
        if reader.seen.iter().any(|record| filter.passes(record)) {
            Probe::Fail(Observed::default())
        } else {
            Probe::Pass(())
        }
    })
    .await;
    // A probe cut off at the window end counts as held, but it may have read
    // records first: look at what the reader holds.
    let reader = reader.lock().await;
    let violated = reader.seen.iter().any(|record| filter.passes(record));
    if !violated {
        if !reader.polled_ok {
            let why = (reader.last_error.clone())
                .unwrap_or_else(|| format!("no metadata response within {window:?}"));
            panic!("assert_no_record_within could not read topic {topic}: {why}");
        }
        return;
    }
    let waited = outcome.err().map_or(window, |timeout| timeout.waited);
    let observed = observed_from(&reader, filter);
    filter
        .report("assert_no_record_within", topic)
        .violation(Timeout { waited, observed }, "records")
        .fail();
}

async fn records_in_order(bootstrap: &str, topic: &str, keys: &[String], within: Duration) {
    let reader = start_reader("assert_records_in_order", bootstrap, topic);
    let no_filter: Filter<AnyValue> = Filter {
        key: None,
        value: None,
    };
    let has_keys = |records: &[Record]| contains_in_order(records, keys);
    if let Err(timeout) = wait_until(&reader, &no_filter, within, has_keys).await {
        Report::new("assert_records_in_order", format!("topic {topic}"))
            .expected(format!("keys in order {keys:?}"))
            .timeout(timeout, "records")
            .fail();
    }
}

/// Whether `keys` is a subsequence of the record keys.
fn contains_in_order(records: &[Record], keys: &[String]) -> bool {
    let mut wanted = keys.iter().peekable();
    for record in records {
        if wanted
            .peek()
            .is_some_and(|key| record.key.as_ref() == Some(*key))
        {
            wanted.next();
        }
    }
    wanted.peek().is_none()
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use testrig::assert::json_subset;

    use super::*;

    fn rec(key: Option<&str>, value: Option<&str>) -> Record {
        Record {
            key: key.map(str::to_string),
            value: value.map(str::to_string),
        }
    }

    fn keys(list: &[&str]) -> Vec<String> {
        list.iter().map(|key| (*key).to_string()).collect()
    }

    #[test]
    fn describe_lists_key_and_value() {
        let filter = Filter {
            key: Some("order-42".to_string()),
            value: Some(json_subset(json!({"status": "placed"}))),
        };
        assert_eq!(
            filter.describe(),
            vec![
                "key = \"order-42\"".to_string(),
                "value ⊇ {\"status\":\"placed\"}".to_string()
            ]
        );
    }

    #[test]
    fn describe_empty_filter_says_any_record() {
        let filter: Filter<AnyValue> = Filter {
            key: None,
            value: None,
        };
        assert_eq!(filter.describe(), vec!["any record".to_string()]);
    }

    #[test]
    fn passes_needs_key_and_value() {
        let filter = Filter {
            key: Some("k".to_string()),
            value: Some(json_subset(json!({"a": 1}))),
        };
        assert!(filter.passes(&rec(Some("k"), Some(r#"{"a":1,"b":2}"#))));
        assert!(!filter.passes(&rec(Some("other"), Some(r#"{"a":1}"#))));
        assert!(!filter.passes(&rec(Some("k"), Some(r#"{"a":2}"#))));
        assert!(!filter.passes(&rec(None, Some(r#"{"a":1}"#))));
    }

    #[test]
    fn closure_matches_plain_text_as_string() {
        let filter = Filter {
            key: None,
            value: Some(|v: &Value| v == "hello"),
        };
        assert!(filter.passes(&rec(None, Some("hello"))));
        assert!(!filter.passes(&rec(None, Some("bye"))));
    }

    #[test]
    fn observe_marks_key_match_value_mismatch_as_closest() {
        let filter = Filter {
            key: Some("k".to_string()),
            value: Some(json_subset(json!({"s": "placed"}))),
        };
        let records = [
            rec(Some("x"), Some("{}")),
            rec(Some("k"), Some(r#"{"s":"pending"}"#)),
        ];
        let observed = observe(&records, &filter);
        let (idx, note) = observed.closest_item().unwrap();
        assert_eq!(*idx, 1);
        assert!(note.contains("pending"), "{note}");
    }

    #[test]
    fn describe_record_quotes_key_and_shows_null() {
        assert_eq!(
            describe_record(&rec(Some("a"), Some("v"))),
            "key=\"a\" value=v"
        );
        assert_eq!(describe_record(&rec(None, None)), "key=null value=null");
    }

    #[test]
    fn truncate_cuts_long_values_on_char_boundary() {
        let long = "é".repeat(MAX_VALUE_CHARS + 5);
        let cut = truncate(&long);
        assert_eq!(cut.chars().count(), MAX_VALUE_CHARS + 1);
        assert!(cut.ends_with('…'));
        assert_eq!(truncate("short"), "short");
    }

    #[test]
    fn subsequence_allows_gaps_but_not_reordering() {
        let records: Vec<Record> = ["a", "x", "b", "c"]
            .iter()
            .map(|k| rec(Some(k), None))
            .collect();
        assert!(contains_in_order(&records, &keys(&["a", "b", "c"])));
        assert!(!contains_in_order(&records, &keys(&["c", "b", "a"])));
        assert!(!contains_in_order(&records, &keys(&["a", "d"])));
        assert!(contains_in_order(&records, &[]));
    }
}
