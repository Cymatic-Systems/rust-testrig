//! Shared helpers for the postgres integration tests.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use testrig::SliceId;
use testrig::testcontainers::bollard::{
    Docker,
    query_parameters::{ListContainersOptionsBuilder, RemoveContainerOptionsBuilder},
};
use tokio_postgres::{NoTls, Row};

/// Run one statement against `url` on a fresh connection and return its rows.
pub(crate) async fn query(url: &str, sql: &str) -> Vec<Row> {
    let (client, connection) = tokio_postgres::connect(url, NoTls)
        .await
        .expect("connect to postgres");
    tokio::spawn(connection);
    client.query(sql, &[]).await.expect("run query")
}

/// Directory removed on drop, also when a test panics.
pub(crate) struct TempDir(PathBuf);

impl TempDir {
    pub(crate) fn new() -> Self {
        let path = std::env::temp_dir().join(format!("testrig-pg-{}", SliceId::random()));
        std::fs::create_dir_all(&path).expect("create temp dir");
        Self(path)
    }

    /// Temp dir holding one migration with a unique nonce, so its container key is unique.
    pub(crate) fn with_nonce_migration(sql: &str) -> Self {
        let dir = Self::new();
        dir.write(
            "01_init.sql",
            &format!("-- nonce {}\n{sql}\n", SliceId::random()),
        );
        dir
    }

    pub(crate) fn write(&self, name: &str, contents: &str) {
        std::fs::write(self.0.join(name), contents).expect("write file");
    }

    pub(crate) fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        // best effort
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

pub(crate) fn docker() -> Docker {
    Docker::connect_with_defaults().expect("connect to docker")
}

/// Removes containers for the given keys on drop, also when a test panics.
pub(crate) struct Cleanup(pub(crate) Vec<String>);

impl Drop for Cleanup {
    fn drop(&mut self) {
        // Drop cannot await; block this worker (tests are multi_thread).
        tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(async {
                for key in &self.0 {
                    cleanup(key).await;
                }
            });
        });
    }
}

/// Force-remove every container carrying this key's label.
async fn cleanup(key: &str) {
    let docker = docker();
    for id in ids_for_key(&docker, key).await {
        let options = RemoveContainerOptionsBuilder::new().force(true).build();
        // already-gone containers are fine
        let _ = docker.remove_container(&id, Some(options)).await;
    }
}

/// Admin (`postgres` database) url of the one running container for `key`.
pub(crate) async fn admin_url_for_key(docker: &Docker, key: &str) -> String {
    let ids = ids_for_key(docker, key).await;
    let id = ids.first().expect("container for key");
    let inspect = docker
        .inspect_container(id, None)
        .await
        .expect("inspect container");
    let port = inspect
        .network_settings
        .and_then(|n| n.ports)
        .and_then(|p| p.get("5432/tcp").cloned().flatten())
        .and_then(|bindings| bindings.into_iter().find_map(|b| b.host_port))
        .expect("host port of 5432/tcp");
    format!("postgres://postgres:postgres@127.0.0.1:{port}/postgres")
}

pub(crate) async fn ids_for_key(docker: &Docker, key: &str) -> Vec<String> {
    let filters = HashMap::from([("label".to_owned(), vec![format!("testrig.key={key}")])]);
    let options = ListContainersOptionsBuilder::new()
        .all(true)
        .filters(&filters)
        .build();
    docker
        .list_containers(Some(options))
        .await
        .expect("list containers")
        .into_iter()
        .filter_map(|c| c.id)
        .collect()
}
