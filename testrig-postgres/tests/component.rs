//! Integration tests for the postgres component: real containers via Docker.

mod common;

use std::collections::HashSet;
use std::error::Error;
use std::path::Path;

use common::{Cleanup, TempDir, admin_url_for_key, docker, ids_for_key, query};
use testrig::{Component, SliceId, acquire, acquire_fresh};
use testrig_postgres::Postgres;

const IMAGE_TAG: &str = "17-alpine";

fn postgres(dir: &Path) -> Postgres {
    Postgres::new(IMAGE_TAG).migrations(dir)
}

fn key_of(dir: &Path) -> String {
    postgres(dir).key().to_string()
}

#[tokio::test(flavor = "multi_thread")]
async fn start_and_url_connects() {
    let lease = acquire_fresh(Postgres::new(IMAGE_TAG)).await.unwrap();

    let rows = query(lease.url(), "SELECT 1").await;

    assert_eq!(rows[0].get::<_, i32>(0), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn migrations_applied_in_filename_order() {
    let dir = TempDir::new();
    dir.write("01_a.sql", "CREATE TABLE a (id int PRIMARY KEY);");
    dir.write("02_b.sql", "CREATE TABLE b (a_id int REFERENCES a (id));");
    dir.write("notes.txt", "this is not valid sql");

    let lease = acquire_fresh(postgres(dir.path())).await.unwrap();

    let rows = query(
        lease.url(),
        "SELECT table_name::text FROM information_schema.tables \
         WHERE table_schema = 'public' ORDER BY table_name",
    )
    .await;
    let tables: Vec<String> = rows.iter().map(|r| r.get(0)).collect();
    assert_eq!(tables, ["a", "b"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn two_slices_cannot_see_each_other() {
    let dir = TempDir::with_nonce_migration("");
    let _cleanup = Cleanup(vec![key_of(dir.path())]);
    let slice_a = acquire(postgres(dir.path())).await.unwrap();
    let slice_b = acquire(postgres(dir.path())).await.unwrap();

    query(slice_a.url(), "CREATE TABLE items (id int)").await;
    query(slice_a.url(), "INSERT INTO items VALUES (1)").await;

    let in_a = query(slice_a.url(), "SELECT count(*) FROM items").await;
    let in_b = query(slice_b.url(), "SELECT to_regclass('public.items')::text").await;
    assert_eq!(in_a[0].get::<_, i64>(0), 1);
    assert_eq!(in_b[0].get::<_, Option<String>>(0), None);
    assert_ne!(slice_a.database(), slice_b.database());
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_acquires_share_one_template() {
    let dir = TempDir::with_nonce_migration("CREATE TABLE seeded (id int);");
    let key = key_of(dir.path());
    let _cleanup = Cleanup(vec![key.clone()]);

    let tasks: Vec<_> = (0..8)
        .map(|_| {
            let component = postgres(dir.path());
            tokio::spawn(async move { acquire(component).await })
        })
        .collect();
    let mut leases = Vec::new();
    for task in tasks {
        leases.push(
            task.await
                .unwrap()
                .unwrap_or_else(|e| panic!("acquire failed: {e}")),
        );
    }

    let databases: HashSet<&str> = leases.iter().map(|l| l.database()).collect();
    assert_eq!(databases.len(), 8);
    for lease in &leases {
        let rows = query(lease.url(), "SELECT count(*) FROM seeded").await;
        assert_eq!(rows[0].get::<_, i64>(0), 0);
    }
    assert_eq!(ids_for_key(&docker(), &key).await.len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn release_drops_database() {
    let dir = TempDir::with_nonce_migration("");
    let _cleanup = Cleanup(vec![key_of(dir.path())]);
    let lease_a = acquire(postgres(dir.path())).await.unwrap();
    let lease_b = acquire(postgres(dir.path())).await.unwrap();
    let released_db = lease_a.database().to_owned();
    let count_sql = format!("SELECT count(*) FROM pg_database WHERE datname = '{released_db}'");
    let before = query(lease_b.url(), &count_sql).await;
    assert_eq!(before[0].get::<_, i64>(0), 1);

    lease_a.release().await.unwrap();

    let after = query(lease_b.url(), &count_sql).await;
    assert_eq!(after[0].get::<_, i64>(0), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn bad_migration_fails_start_and_names_file() {
    let dir = TempDir::new();
    dir.write("01_bad.sql", "THIS IS NOT SQL;");

    let result = acquire_fresh(postgres(dir.path())).await;

    // `Lease` is not `Debug`-required; match instead of `unwrap_err`.
    let Err(err) = result else {
        panic!("start should fail")
    };
    let chain = error_chain(&err);
    assert!(chain.contains("01_bad.sql"), "error chain was: {chain}");
    assert!(chain.contains("syntax error"), "error chain was: {chain}");
}

/// A Shared container outlives a failed start, so the next acquire reuses it:
/// the failed build must leave no template and no build database behind.
#[tokio::test(flavor = "multi_thread")]
async fn failed_migration_is_retried_on_same_container() {
    let nonce = SliceId::random();
    let marker = format!("testrig_marker_{nonce}");
    let dir = TempDir::new();
    dir.write(
        "01.sql",
        &format!(
            "-- nonce {nonce}\n\
             DO $$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = '{marker}') \
             THEN RAISE EXCEPTION 'not yet'; END IF; END $$;\n\
             CREATE TABLE applied (id int);"
        ),
    );
    let _cleanup = Cleanup(vec![key_of(dir.path())]);

    let Err(err) = acquire(postgres(dir.path())).await else {
        panic!("first start should fail")
    };
    let chain = error_chain(&err);
    assert!(chain.contains("01.sql"), "error chain was: {chain}");
    assert!(chain.contains("not yet"), "error chain was: {chain}");

    let admin_url = admin_url_for_key(&docker(), &key_of(dir.path())).await;
    let leftovers = query(
        &admin_url,
        "SELECT datname::text FROM pg_database WHERE datname IN ('testrig_template', 'testrig_build')",
    )
    .await;
    assert!(leftovers.is_empty(), "left behind: {}", leftovers.len());
    query(&admin_url, &format!("CREATE DATABASE {marker}")).await;

    let lease = acquire(postgres(dir.path())).await.unwrap();

    let rows = query(lease.url(), "SELECT to_regclass('public.applied')::text").await;
    assert_eq!(
        rows[0].get::<_, Option<String>>(0).as_deref(),
        Some("applied")
    );
}

fn error_chain(err: &dyn Error) -> String {
    let mut chain = vec![err.to_string()];
    let mut source = err.source();
    while let Some(cause) = source {
        chain.push(cause.to_string());
        source = cause.source();
    }
    chain.join(" | ")
}
