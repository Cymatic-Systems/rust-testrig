//! Assertions on table contents. They poll until the timeout
//! (`TESTRIG_ASSERT_TIMEOUT`, default 10s) and panic with a report that lists
//! the last 20 observed rows. A missing table or a failed connection counts as
//! "not yet": the error text shows in the final report.
//!
//! Each assertion takes a slice, a lease, or a plain url string.
//!
//! Each assertion returns a builder: call `.within(duration)` to override the
//! timeout for one call, then `.await`.
//!
//! Rows are fetched in full on every poll and matched client-side (no
//! `LIMIT`), so these are meant for test-sized tables.

use std::future::{Future, IntoFuture};
use std::pin::Pin;
use std::time::Duration;

use serde_json::Value;
use testrig::assert::{Matcher, Observed, Probe, Report, default_timeout, eventually};

use crate::PgTarget;
use crate::component::pg_err_text;
use crate::handle::connect;
use crate::helpers::{quote_table, rows};

/// Builder from [`assert_row_exists`].
#[must_use = "await it to run the assertion"]
pub struct RowExists<M> {
    url: String,
    table: String,
    matcher: M,
    within: Option<Duration>,
}

/// Builder from [`assert_row_count`].
#[must_use = "await it to run the assertion"]
pub struct RowCount {
    url: String,
    table: String,
    expected: usize,
    within: Option<Duration>,
}

/// Builder from [`assert_table_empty`].
#[must_use = "await it to run the assertion"]
pub struct TableEmpty {
    url: String,
    table: String,
    within: Option<Duration>,
}

/// Wait until a row of `table` matches (closure or `json_subset`), else panic.
/// The row is its `row_to_json` form.
///
/// The matcher must be `'static`: a closure that borrows locals needs `move`
/// (`json_subset` owns its value, so it is fine).
pub fn assert_row_exists<M: Matcher<Value>>(
    target: &(impl PgTarget + ?Sized),
    table: &str,
    matcher: M,
) -> RowExists<M> {
    RowExists {
        url: target.pg_url().to_string(),
        table: table.to_string(),
        matcher,
        within: None,
    }
}

/// Wait until `table` has exactly `expected` rows, else panic.
pub fn assert_row_count(
    target: &(impl PgTarget + ?Sized),
    table: &str,
    expected: usize,
) -> RowCount {
    RowCount {
        url: target.pg_url().to_string(),
        table: table.to_string(),
        expected,
        within: None,
    }
}

/// Wait until `table` has no rows, else panic.
pub fn assert_table_empty(target: &(impl PgTarget + ?Sized), table: &str) -> TableEmpty {
    TableEmpty {
        url: target.pg_url().to_string(),
        table: table.to_string(),
        within: None,
    }
}

type Pending = Pin<Box<dyn Future<Output = ()> + Send>>;

impl<M: Matcher<Value> + 'static> RowExists<M> {
    /// Use `within` instead of the default timeout.
    pub fn within(mut self, within: Duration) -> Self {
        self.within = Some(within);
        self
    }
}

impl<M: Matcher<Value> + 'static> IntoFuture for RowExists<M> {
    type Output = ();
    type IntoFuture = Pending;

    fn into_future(self) -> Pending {
        Box::pin(async move {
            let within = self.within.unwrap_or_else(default_timeout);
            row_exists(&self.url, &self.table, &self.matcher, within).await;
        })
    }
}

impl RowCount {
    /// Use `within` instead of the default timeout.
    pub fn within(mut self, within: Duration) -> Self {
        self.within = Some(within);
        self
    }
}

impl IntoFuture for RowCount {
    type Output = ();
    type IntoFuture = Pending;

    fn into_future(self) -> Pending {
        Box::pin(async move {
            let within = self.within.unwrap_or_else(default_timeout);
            row_count(&self.url, &self.table, self.expected, within).await;
        })
    }
}

impl TableEmpty {
    /// Use `within` instead of the default timeout.
    pub fn within(mut self, within: Duration) -> Self {
        self.within = Some(within);
        self
    }
}

impl IntoFuture for TableEmpty {
    type Output = ();
    type IntoFuture = Pending;

    fn into_future(self) -> Pending {
        Box::pin(async move {
            let within = self.within.unwrap_or_else(default_timeout);
            table_empty(&self.url, &self.table, within).await;
        })
    }
}

async fn row_exists(url: &str, table: &str, matcher: &impl Matcher<Value>, within: Duration) {
    let outcome = eventually(within, || async {
        let mut observed = Observed::default();
        match rows(url, table).await {
            Err(text) => observed.push(format!("error: {text}")),
            Ok(found) => {
                for row in &found {
                    if matcher.check(row).is_ok() {
                        return Probe::Pass(());
                    }
                    observed.push(row.to_string());
                }
            }
        }
        Probe::Fail(observed)
    })
    .await;
    if let Err(timeout) = outcome {
        Report::new("assert_row_exists", format!("table {table}"))
            .expected(matcher.describe())
            .timeout(timeout, "rows")
            .fail();
    }
}

async fn row_count(url: &str, table: &str, expected: usize, within: Duration) {
    let outcome = eventually(within, || async {
        let mut observed = Observed::default();
        match count(url, table).await {
            Ok(n) if usize::try_from(n) == Ok(expected) => return Probe::Pass(()),
            Ok(n) => observed.push(format!("count = {n}")),
            Err(text) => observed.push(format!("error: {text}")),
        }
        Probe::Fail(observed)
    })
    .await;
    if let Err(timeout) = outcome {
        Report::new("assert_row_count", format!("table {table}"))
            .expected(format!("{expected} rows"))
            .timeout(timeout, "counts")
            .fail();
    }
}

async fn table_empty(url: &str, table: &str, within: Duration) {
    let outcome = eventually(within, || async {
        let mut observed = Observed::default();
        match rows(url, table).await {
            Ok(found) if found.is_empty() => return Probe::Pass(()),
            Ok(found) => {
                for row in &found {
                    observed.push(row.to_string());
                }
            }
            Err(text) => observed.push(format!("error: {text}")),
        }
        Probe::Fail(observed)
    })
    .await;
    if let Err(timeout) = outcome {
        Report::new("assert_table_empty", format!("table {table}"))
            .expected("no rows")
            .timeout(timeout, "rows")
            .fail();
    }
}

async fn count(url: &str, table: &str) -> Result<i64, String> {
    let quoted = quote_table(table)?;
    let client = connect(url).await.map_err(|err| pg_err_text(&err))?;
    let row = client
        .query_one(&format!("SELECT count(*)::bigint FROM {quoted}"), &[])
        .await
        .map_err(|err| pg_err_text(&err))?;
    Ok(row.get(0))
}
