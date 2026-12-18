//! Conformance suite for testrig-postgres.

use testrig_postgres::Postgres;

#[tokio::test(flavor = "multi_thread")]
async fn conforms() {
    testrig::conformance::run::<Postgres>().await;
}
