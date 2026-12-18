//! Helpers that run SQL against a slice, a lease or a plain url.

use std::path::Path;

use serde_json::Value;
use testrig::{BoxError, Lease};

use crate::component::pg_err_text;
use crate::handle::connect;
use crate::{PgSlice, Postgres};

/// Something that has a Postgres connection url: a slice, a lease, or a
/// url string for infrastructure testrig did not start.
pub trait PgTarget {
    /// The connection url.
    fn pg_url(&self) -> &str;
}

impl PgTarget for PgSlice {
    fn pg_url(&self) -> &str {
        self.url()
    }
}

impl PgTarget for Lease<Postgres> {
    fn pg_url(&self) -> &str {
        self.url()
    }
}

impl PgTarget for str {
    fn pg_url(&self) -> &str {
        self
    }
}

impl PgTarget for String {
    fn pg_url(&self) -> &str {
        self
    }
}

impl<T: PgTarget + ?Sized> PgTarget for &T {
    fn pg_url(&self) -> &str {
        (**self).pg_url()
    }
}

/// Run `sql` (one or more statements) on a fresh connection. Does not retry.
///
/// # Errors
///
/// Returns the connection or server error text.
pub async fn execute(target: &(impl PgTarget + ?Sized), sql: &str) -> Result<(), BoxError> {
    run_sql(target.pg_url(), sql)
        .await
        .map_err(|text| format!("execute: {text}").into())
}

/// Run all statements of the `.sql` file at `path`. Does not retry.
///
/// # Errors
///
/// Returns an error naming `path` when the file cannot be read or a statement fails.
pub async fn seed_from_file(
    target: &(impl PgTarget + ?Sized),
    path: impl AsRef<Path>,
) -> Result<(), BoxError> {
    let path = path.as_ref();
    let sql = std::fs::read_to_string(path)
        .map_err(|err| format!("seed_from_file {}: {err}", path.display()))?;
    run_sql(target.pg_url(), &sql)
        .await
        .map_err(|text| format!("seed_from_file {}: {text}", path.display()).into())
}

/// Empty every table of the `public` schema and restart identities, cascading
/// to referencing tables. Skips migration tracking tables (`_sqlx_migrations`,
/// `schema_migrations`, `__diesel_schema_migrations`). Other schemas are left
/// alone, but `CASCADE` may still truncate tables outside `public` (or a
/// migration table) that reference a truncated table. Does not retry.
///
/// # Errors
///
/// Returns the connection or server error text.
pub async fn truncate_all(target: &(impl PgTarget + ?Sized)) -> Result<(), BoxError> {
    const SQL: &str = "DO $$ DECLARE r record; BEGIN \
        FOR r IN SELECT tablename FROM pg_tables WHERE schemaname = 'public' \
        AND tablename NOT IN ('_sqlx_migrations', 'schema_migrations', '__diesel_schema_migrations') \
        LOOP EXECUTE format('TRUNCATE public.%I RESTART IDENTITY CASCADE', r.tablename); END LOOP; \
        END $$;";
    run_sql(target.pg_url(), SQL)
        .await
        .map_err(|text| format!("truncate_all: {text}").into())
}

async fn run_sql(url: &str, sql: &str) -> Result<(), String> {
    let client = connect(url).await.map_err(|err| pg_err_text(&err))?;
    client
        .batch_execute(sql)
        .await
        .map_err(|err| pg_err_text(&err))
}

/// Every row of `table` as a JSON object. Fetched in full, no `LIMIT`: for test-sized tables.
pub(crate) async fn rows(url: &str, table: &str) -> Result<Vec<Value>, String> {
    let quoted = quote_table(table)?;
    let client = connect(url).await.map_err(|err| pg_err_text(&err))?;
    let found = client
        .query(&format!("SELECT row_to_json(t) FROM {quoted} t"), &[])
        .await
        .map_err(|err| pg_err_text(&err))?;
    Ok(found.iter().map(|row| row.get::<_, Value>(0)).collect())
}

/// `schema.table` or `table`, each part double-quoted.
pub(crate) fn quote_table(name: &str) -> Result<String, String> {
    let parts: Vec<String> = name
        .split('.')
        .map(|part| {
            if part.is_empty() {
                Err(format!("bad table name {name:?}"))
            } else {
                Ok(format!("\"{}\"", part.replace('"', "\"\"")))
            }
        })
        .collect::<Result<_, _>>()?;
    Ok(parts.join("."))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quotes_plain_and_schema_names() {
        assert_eq!(quote_table("orders").unwrap(), "\"orders\"");
        assert_eq!(quote_table("app.orders").unwrap(), "\"app\".\"orders\"");
    }

    #[test]
    fn doubles_embedded_quotes() {
        assert_eq!(quote_table("a\"b").unwrap(), "\"a\"\"b\"");
    }

    #[test]
    fn empty_names_are_errors() {
        assert!(quote_table("").is_err());
        assert!(quote_table("app.").is_err());
        assert!(quote_table(".t").is_err());
    }
}
