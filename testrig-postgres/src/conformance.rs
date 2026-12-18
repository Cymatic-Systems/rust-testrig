//! `testrig::conformance` impl for [`Postgres`].

use std::time::Duration;

use testrig::BoxError;
use testrig::conformance::Conformance;
use tokio_postgres::error::SqlState;

use crate::component::pg_err_text;
use crate::handle::connect;
use crate::{PgSlice, Postgres};

/// Longest one write or read may take.
const OP_TIMEOUT: Duration = Duration::from_secs(10);

impl Conformance for Postgres {
    fn component() -> Self {
        Postgres::new("17-alpine")
    }

    async fn write(slice: &PgSlice, value: &str) -> Result<(), BoxError> {
        let work = async {
            let client = connect(slice.url()).await.map_err(|e| pg_err_text(&e))?;
            client
                .batch_execute("CREATE TABLE IF NOT EXISTS testrig_conformance(v text)")
                .await
                .map_err(|e| pg_err_text(&e))?;
            client
                .execute("INSERT INTO testrig_conformance(v) VALUES ($1)", &[&value])
                .await
                .map_err(|e| pg_err_text(&e))?;
            Ok::<(), String>(())
        };
        tokio::time::timeout(OP_TIMEOUT, work)
            .await
            .map_err(|_| "write timed out".to_string())??;
        Ok(())
    }

    async fn read(slice: &PgSlice) -> Result<Vec<String>, BoxError> {
        let work = async {
            let client = connect(slice.url()).await.map_err(|e| pg_err_text(&e))?;
            match client.query("SELECT v FROM testrig_conformance", &[]).await {
                Ok(rows) => Ok(rows.iter().map(|row| row.get(0)).collect()),
                // nothing written yet
                Err(err) if err.code() == Some(&SqlState::UNDEFINED_TABLE) => Ok(Vec::new()),
                Err(err) => Err(pg_err_text(&err)),
            }
        };
        let rows: Result<Vec<String>, String> = tokio::time::timeout(OP_TIMEOUT, work)
            .await
            .map_err(|_| "read timed out".to_string())?;
        Ok(rows?)
    }
}
