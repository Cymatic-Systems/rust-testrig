//! Integration tests for the sql helpers: `execute`, `seed_from_file`, `truncate_all`.

#[allow(dead_code)]
mod common;

use common::{TempDir, query};
use testrig::{Lease, acquire_fresh};
use testrig_postgres::{Postgres, execute, seed_from_file, truncate_all};

const SCHEMA: &str = "CREATE TABLE orders (id serial PRIMARY KEY, status text); \
                      CREATE TABLE schema_migrations (version text); \
                      INSERT INTO schema_migrations VALUES ('v1');";

/// Fresh container with `orders` and `schema_migrations` tables.
async fn lease_with_schema() -> (Lease<Postgres>, TempDir) {
    let dir = TempDir::with_nonce_migration(SCHEMA);
    let pg = Postgres::new("17-alpine").migrations(dir.path());
    let lease = acquire_fresh(pg).await.unwrap();
    (lease, dir)
}

async fn count(url: &str, table: &str) -> i64 {
    query(url, &format!("SELECT count(*) FROM {table}")).await[0].get(0)
}

#[tokio::test(flavor = "multi_thread")]
async fn execute_runs_multi_statement_sql() {
    let (lease, _dir) = lease_with_schema().await;

    execute(
        &lease,
        "INSERT INTO orders (status) VALUES ('a'); INSERT INTO orders (status) VALUES ('b');",
    )
    .await
    .unwrap();

    assert_eq!(count(lease.url(), "orders").await, 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn execute_accepts_lease_slice_and_url() {
    let (lease, _dir) = lease_with_schema().await;
    let slice: &testrig_postgres::PgSlice = &lease;

    execute(&lease, "INSERT INTO orders (status) VALUES ('lease')")
        .await
        .unwrap();
    execute(lease.url(), "INSERT INTO orders (status) VALUES ('url')")
        .await
        .unwrap();
    execute(slice, "INSERT INTO orders (status) VALUES ('slice')")
        .await
        .unwrap();

    let rows = query(lease.url(), "SELECT status FROM orders ORDER BY id").await;
    let statuses: Vec<String> = rows.iter().map(|r| r.get(0)).collect();
    assert_eq!(statuses, ["lease", "url", "slice"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn seed_from_file_inserts_rows() {
    let (lease, _dir) = lease_with_schema().await;
    let seeds = TempDir::new();
    seeds.write(
        "seed.sql",
        "INSERT INTO orders (status) VALUES ('new');\n\
         INSERT INTO orders (status) VALUES ('paid');\n\
         INSERT INTO orders (status) VALUES ('shipped');\n",
    );

    seed_from_file(&lease, seeds.path().join("seed.sql"))
        .await
        .unwrap();

    assert_eq!(count(lease.url(), "orders").await, 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn seed_from_file_names_missing_path() {
    let (lease, _dir) = lease_with_schema().await;
    let missing = TempDir::new().path().join("nope.sql");

    let err = seed_from_file(&lease, &missing).await.unwrap_err();

    assert!(
        err.to_string().contains(&missing.display().to_string()),
        "error should name the path, got: {err}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn truncate_all_empties_tables_and_resets_ids() {
    let (lease, _dir) = lease_with_schema().await;
    execute(
        &lease,
        "INSERT INTO orders (status) VALUES ('a'); INSERT INTO orders (status) VALUES ('b');",
    )
    .await
    .unwrap();

    truncate_all(&lease).await.unwrap();

    assert_eq!(count(lease.url(), "orders").await, 0);
    let rows = query(
        lease.url(),
        "INSERT INTO orders (status) VALUES ('c') RETURNING id",
    )
    .await;
    assert_eq!(rows[0].get::<_, i32>(0), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn truncate_all_keeps_migration_tables() {
    let (lease, _dir) = lease_with_schema().await;

    truncate_all(&lease).await.unwrap();

    let rows = query(lease.url(), "SELECT version FROM schema_migrations").await;
    let versions: Vec<String> = rows.iter().map(|r| r.get(0)).collect();
    assert_eq!(versions, ["v1"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn helpers_accept_plain_url_string() {
    let (lease, _dir) = lease_with_schema().await;
    let url = lease.url().to_owned();
    let seeds = TempDir::new();
    seeds.write("seed.sql", "INSERT INTO orders (status) VALUES ('seeded');");

    execute(&url, "INSERT INTO orders (status) VALUES ('x')")
        .await
        .unwrap();
    seed_from_file(&url, seeds.path().join("seed.sql"))
        .await
        .unwrap();
    assert_eq!(count(&url, "orders").await, 2);
    truncate_all(&url).await.unwrap();

    assert_eq!(count(&url, "orders").await, 0);
}
