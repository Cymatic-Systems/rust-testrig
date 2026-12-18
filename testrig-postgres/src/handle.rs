//! Handle and slice types, and the connection helper.

use tokio_postgres::{Client, NoTls};

/// Where a running Postgres container can be reached.
#[derive(Clone, Debug)]
pub struct PgHandle {
    /// `host:port` (IPv6 hosts bracketed).
    pub(crate) addr: String,
}

impl PgHandle {
    /// Connection url for `database` on this container.
    #[must_use]
    pub fn url(&self, database: &str) -> String {
        format!("postgres://postgres:postgres@{}/{database}", self.addr)
    }

    /// Url of the maintenance database `postgres`.
    pub(crate) fn admin_url(&self) -> String {
        self.url("postgres")
    }
}

/// One test's own database, a copy of the migrated template.
#[derive(Debug)]
pub struct PgSlice {
    pub(crate) url: String,
    pub(crate) database: String,
    pub(crate) admin_url: String,
}

impl PgSlice {
    /// Connection url of this test's database.
    #[must_use]
    pub fn url(&self) -> &str {
        &self.url
    }

    /// Name of this test's database.
    #[must_use]
    pub fn database(&self) -> &str {
        &self.database
    }
}

/// Open one connection. The connection task runs on the caller's runtime and
/// ends when the client drops. No pool.
pub(crate) async fn connect(url: &str) -> Result<Client, tokio_postgres::Error> {
    let (client, connection) = tokio_postgres::connect(url, NoTls).await?;
    tokio::spawn(async move {
        let _ = connection.await;
    });
    Ok(client)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn url_has_credentials_address_and_database() {
        let handle = PgHandle {
            addr: "127.0.0.1:5432".into(),
        };
        assert_eq!(
            handle.url("abc"),
            "postgres://postgres:postgres@127.0.0.1:5432/abc"
        );
        assert_eq!(
            handle.admin_url(),
            "postgres://postgres:postgres@127.0.0.1:5432/postgres"
        );
    }

    #[test]
    fn url_keeps_ipv6_brackets() {
        let handle = PgHandle {
            addr: "[::1]:5432".into(),
        };
        assert_eq!(
            handle.url("abc"),
            "postgres://postgres:postgres@[::1]:5432/abc"
        );
    }
}
