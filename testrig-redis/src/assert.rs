//! Assertions on keys and streams. They poll until the timeout
//! (`TESTRIG_ASSERT_TIMEOUT`, default 10s) and panic with a report that lists
//! the last 20 observed entries. A failed connection counts as "not yet": the
//! error text shows in the final report, so a server that is never reached
//! fails and never passes.
//!
//! Each assertion takes a slice, a lease, or a plain url string, and the full
//! key name (use `lease.key("name")`).
//!
//! Each assertion returns a builder: call `.within(duration)` to override the
//! timeout for one call, then `.await`.
//!
//! A string value is matched as JSON when it parses, else as a
//! `Value::String`. A stream entry is matched as a JSON object of its fields
//! (all values are strings; field order in the object is not guaranteed, so
//! match on keys, not order). Non-UTF-8 values and field names are shown and
//! matched as lossy UTF-8 text. Streams are read whole (`XRANGE - +`), so
//! these are meant for test-sized streams.
//!
//! Closures need an annotated parameter: `move |v: &Value| v["total"] == 5`.

use std::future::{Future, IntoFuture};
use std::pin::Pin;
use std::time::Duration;

use serde_json::{Map, Value};
use testrig::assert::{Matcher, Observed, Probe, Report, default_timeout, eventually};

use crate::RedisTarget;
use crate::helpers::{KeyState, key_state, pttl, stream_entries};

/// Longest value text shown in a report.
const MAX_VALUE_CHARS: usize = 200;

type BoxedMatcher = Box<dyn Matcher<Value>>;
type Pending = Pin<Box<dyn Future<Output = ()> + Send>>;

/// Builder from [`assert_key_exists`].
#[must_use = "await it to run the assertion"]
pub struct KeyExists {
    url: String,
    key: String,
    matcher: Option<BoxedMatcher>,
    within: Option<Duration>,
}

/// Builder from [`assert_key_absent`].
#[must_use = "await it to run the assertion"]
pub struct KeyAbsent {
    url: String,
    key: String,
    within: Option<Duration>,
}

/// Builder from [`assert_key_expires_within`].
#[must_use = "await it to run the assertion"]
pub struct KeyExpires {
    url: String,
    key: String,
    limit: Duration,
    within: Option<Duration>,
}

/// Builder from [`assert_stream_entry`].
#[must_use = "await it to run the assertion"]
pub struct StreamEntry {
    url: String,
    stream: String,
    matcher: Option<BoxedMatcher>,
    within: Option<Duration>,
}

/// Wait until `key` exists, else panic. Add `.with_value(matcher)` to also
/// match its value: a string value that parses as JSON is matched as that JSON
/// (closure or `json_subset`), any other string as a `Value::String`. A key of
/// another type fails a matcher; without a matcher any type passes. Non-UTF-8
/// values are shown and matched as lossy UTF-8 text.
///
/// `key` is the full key name, like `lease.key("orders:1")`.
pub fn assert_key_exists(target: &(impl RedisTarget + ?Sized), key: &str) -> KeyExists {
    KeyExists {
        url: target.redis_url().to_string(),
        key: key.to_string(),
        matcher: None,
        within: None,
    }
}

/// Wait until `key` does not exist, else panic. It passes at the first read
/// that finds the key missing (it does not require the key to stay missing),
/// like `assert_table_empty` in testrig-postgres. A read error never passes.
///
/// `key` is the full key name, like `lease.key("orders:1")`.
pub fn assert_key_absent(target: &(impl RedisTarget + ?Sized), key: &str) -> KeyAbsent {
    KeyAbsent {
        url: target.redis_url().to_string(),
        key: key.to_string(),
        within: None,
    }
}

/// Wait until `key` exists, has an expiry, and has at most `limit` left, else
/// panic. `limit` is the TTL bound; `.within()` is how long to poll.
///
/// `key` is the full key name, like `lease.key("session")`.
pub fn assert_key_expires_within(
    target: &(impl RedisTarget + ?Sized),
    key: &str,
    limit: Duration,
) -> KeyExpires {
    KeyExpires {
        url: target.redis_url().to_string(),
        key: key.to_string(),
        limit,
        within: None,
    }
}

/// Wait until `stream` has an entry, else panic. Add `.with_value(matcher)` to
/// require an entry whose fields match: the entry is a JSON object of its
/// fields, all values strings. Any entry may satisfy the matcher.
///
/// `stream` is the full key name, like `lease.key("events")`.
pub fn assert_stream_entry(target: &(impl RedisTarget + ?Sized), stream: &str) -> StreamEntry {
    StreamEntry {
        url: target.redis_url().to_string(),
        stream: stream.to_string(),
        matcher: None,
        within: None,
    }
}

impl KeyExists {
    /// Also require the value to match. The matcher must be `'static`: a
    /// closure that borrows locals needs `move`, and it needs an annotated
    /// parameter: `move |v: &Value| ...`.
    pub fn with_value(mut self, matcher: impl Matcher<Value> + 'static) -> Self {
        self.matcher = Some(Box::new(matcher));
        self
    }

    /// Use `within` instead of the default timeout.
    pub fn within(mut self, within: Duration) -> Self {
        self.within = Some(within);
        self
    }
}

impl IntoFuture for KeyExists {
    type Output = ();
    type IntoFuture = Pending;

    fn into_future(self) -> Pending {
        Box::pin(async move {
            let within = self.within.unwrap_or_else(default_timeout);
            key_exists(&self.url, &self.key, self.matcher.as_deref(), within).await;
        })
    }
}

impl KeyAbsent {
    /// Use `within` instead of the default timeout.
    pub fn within(mut self, within: Duration) -> Self {
        self.within = Some(within);
        self
    }
}

impl IntoFuture for KeyAbsent {
    type Output = ();
    type IntoFuture = Pending;

    fn into_future(self) -> Pending {
        Box::pin(async move {
            let within = self.within.unwrap_or_else(default_timeout);
            key_absent(&self.url, &self.key, within).await;
        })
    }
}

impl KeyExpires {
    /// Use `within` as the poll timeout instead of the default.
    pub fn within(mut self, within: Duration) -> Self {
        self.within = Some(within);
        self
    }
}

impl IntoFuture for KeyExpires {
    type Output = ();
    type IntoFuture = Pending;

    fn into_future(self) -> Pending {
        Box::pin(async move {
            let within = self.within.unwrap_or_else(default_timeout);
            key_expires(&self.url, &self.key, self.limit, within).await;
        })
    }
}

impl StreamEntry {
    /// Also require an entry whose fields match. The matcher must be
    /// `'static`: a closure that borrows locals needs `move`, and it needs an
    /// annotated parameter: `move |v: &Value| ...`.
    pub fn with_value(mut self, matcher: impl Matcher<Value> + 'static) -> Self {
        self.matcher = Some(Box::new(matcher));
        self
    }

    /// Use `within` instead of the default timeout.
    pub fn within(mut self, within: Duration) -> Self {
        self.within = Some(within);
        self
    }
}

impl IntoFuture for StreamEntry {
    type Output = ();
    type IntoFuture = Pending;

    fn into_future(self) -> Pending {
        Box::pin(async move {
            let within = self.within.unwrap_or_else(default_timeout);
            stream_entry(&self.url, &self.stream, self.matcher.as_deref(), within).await;
        })
    }
}

async fn key_exists(url: &str, key: &str, matcher: Option<&dyn Matcher<Value>>, within: Duration) {
    let outcome = eventually(within, || async {
        let mut observed = Observed::default();
        match key_state(url, key).await {
            Err(text) => observed.push(format!("error: {text}")),
            Ok(KeyState::Missing) => observed.push(format!("key={key:?} missing")),
            Ok(KeyState::Other(kind)) => {
                if matcher.is_none() {
                    return Probe::Pass(());
                }
                observed.push(format!("key={key:?} type={kind}"));
                observed.closest(0, format!("type is {kind}, not string"));
            }
            Ok(KeyState::Str(text)) => {
                let value = parse_value(&text);
                let verdict = matcher.map_or(Ok(()), |matcher| matcher.check(&value));
                match verdict {
                    Ok(()) => return Probe::Pass(()),
                    Err(note) => {
                        observed.push(format!("key={key:?} type=string value={}", truncate(&text)));
                        observed.closest(0, note);
                    }
                }
            }
        }
        Probe::Fail(observed)
    })
    .await;
    if let Err(timeout) = outcome {
        let mut report = Report::new("assert_key_exists", format!("key {key}"));
        report = report.expected("key exists");
        if let Some(matcher) = matcher {
            report = report.expected(format!("value {}", matcher.describe()));
        }
        report.timeout(timeout, "reads").fail();
    }
}

async fn key_absent(url: &str, key: &str, within: Duration) {
    let outcome = eventually(within, || async {
        let mut observed = Observed::default();
        match key_state(url, key).await {
            Err(text) => observed.push(format!("error: {text}")),
            Ok(KeyState::Missing) => return Probe::Pass(()),
            Ok(KeyState::Other(kind)) => observed.push(format!("key={key:?} type={kind}")),
            Ok(KeyState::Str(text)) => {
                observed.push(format!("key={key:?} type=string value={}", truncate(&text)));
            }
        }
        Probe::Fail(observed)
    })
    .await;
    if let Err(timeout) = outcome {
        Report::new("assert_key_absent", format!("key {key}"))
            .expected("key does not exist")
            .timeout(timeout, "reads")
            .fail();
    }
}

async fn key_expires(url: &str, key: &str, limit: Duration, within: Duration) {
    let outcome = eventually(within, || async {
        let mut observed = Observed::default();
        match pttl(url, key).await {
            Err(text) => observed.push(format!("error: {text}")),
            Ok(-2) => observed.push(format!("key={key:?} missing")),
            Ok(-1) => observed.push(format!("key={key:?} no expiry")),
            Ok(left) => {
                let within_limit = u128::try_from(left).is_ok_and(|ms| ms <= limit.as_millis());
                if within_limit {
                    return Probe::Pass(());
                }
                observed.push(format!("key={key:?} ttl={left}ms"));
            }
        }
        Probe::Fail(observed)
    })
    .await;
    if let Err(timeout) = outcome {
        Report::new("assert_key_expires_within", format!("key {key}"))
            .expected(format!("ttl set and <= {limit:?}"))
            .timeout(timeout, "reads")
            .fail();
    }
}

async fn stream_entry(
    url: &str,
    stream: &str,
    matcher: Option<&dyn Matcher<Value>>,
    within: Duration,
) {
    let outcome = eventually(within, || async {
        let mut observed = Observed::default();
        match stream_entries(url, stream).await {
            Err(text) => observed.push(format!("error: {text}")),
            Ok(entries) => {
                for (idx, (id, fields)) in entries.into_iter().enumerate() {
                    let value = fields_object(fields);
                    let verdict = matcher.map_or(Ok(()), |matcher| matcher.check(&value));
                    match verdict {
                        Ok(()) => return Probe::Pass(()),
                        Err(note) => {
                            observed
                                .push(format!("id={id} fields={}", truncate(&value.to_string())));
                            observed.closest(idx, note);
                        }
                    }
                }
            }
        }
        Probe::Fail(observed)
    })
    .await;
    if let Err(timeout) = outcome {
        let expected = matcher.map_or_else(
            || "any entry".to_string(),
            |matcher| format!("fields {}", matcher.describe()),
        );
        Report::new("assert_stream_entry", format!("stream {stream}"))
            .expected(expected)
            .timeout(timeout, "entries")
            .fail();
    }
}

/// JSON when the text parses, else the text as a string.
fn parse_value(text: &str) -> Value {
    serde_json::from_str(text).unwrap_or_else(|_| Value::String(text.to_string()))
}

fn fields_object(fields: Vec<(String, String)>) -> Value {
    let map: Map<String, Value> = fields
        .into_iter()
        .map(|(name, value)| (name, Value::String(value)))
        .collect();
    Value::Object(map)
}

/// At most [`MAX_VALUE_CHARS`] characters, with `…` when cut.
fn truncate(text: &str) -> String {
    match text.char_indices().nth(MAX_VALUE_CHARS) {
        Some((end, _)) => format!("{}…", &text[..end]),
        None => text.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn json_text_is_parsed_and_other_text_stays_a_string() {
        assert_eq!(parse_value(r#"{"a":1}"#), json!({"a": 1}));
        assert_eq!(parse_value("hello"), json!("hello"));
        assert_eq!(parse_value("42"), json!(42));
    }

    #[test]
    fn entry_fields_become_an_object_of_strings() {
        let fields = vec![("a".to_string(), "1".to_string())];
        assert_eq!(fields_object(fields), json!({"a": "1"}));
    }

    #[test]
    fn long_text_is_cut_at_200_chars() {
        let long = "é".repeat(250);
        let cut = truncate(&long);
        assert_eq!(cut.chars().count(), MAX_VALUE_CHARS + 1);
        assert!(cut.ends_with('…'));
        assert_eq!(truncate("short"), "short");
    }
}
