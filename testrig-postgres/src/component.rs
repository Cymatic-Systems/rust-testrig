//! The [`Postgres`] component.

use std::collections::HashSet;
use std::error::Error as _;
use std::future::Future;
use std::path::Path;
use std::sync::{LazyLock, Mutex};
use std::time::Duration;

use testrig::assert::{Observed, Probe, Timeout, eventually};
use testrig::testcontainers::core::{IntoContainerPort, WaitFor};
use testrig::testcontainers::{ContainerRequest, GenericImage, ImageExt};
use testrig::{Component, ComponentKey, RigError, SliceId, StartContext};
use tokio_postgres::Client;

use crate::handle::{PgHandle, PgSlice, connect};

const TEMPLATE: &str = "testrig_template";
const BUILD: &str = "testrig_build";
/// Held while the template is built. Session-level: freed when the connection closes.
const TEMPLATE_LOCK: i64 = 7_457_001;
/// Held while copying the template. Without it two concurrent copies fail with
/// `source database "testrig_template" is being accessed by other users`.
const COPY_LOCK: i64 = 7_457_002;
const READY_LINE: &str = "database system is ready to accept connections";
/// Longest one connect-and-query attempt may take; `eventually` only checks
/// its deadline between attempts, and a connect can stall past it.
const ATTEMPT_TIMEOUT: Duration = Duration::from_secs(5);
/// Slice databases of another session are swept once older than this. Long
/// enough for slow tests of a run that is still going on in another process.
const SWEEP_AFTER: Duration = Duration::from_mins(15);
const SWEEP_BUDGET: Duration = Duration::from_secs(10);
/// Longest a slice waits for the copy lock and the copy.
const COPY_TIMEOUT: Duration = Duration::from_mins(1);

/// `s` plus 8 hex chars, stable for this test run (nextest run id, else this
/// process). Prefixes slice database names so a sweep can tell runs apart.
static SESSION: LazyLock<String> = LazyLock::new(|| {
    let raw = std::env::var("NEXTEST_RUN_ID").unwrap_or_else(|_| SliceId::random().to_string());
    let key = ComponentKey::new("pgsession").field("s", raw).to_string();
    format!("s{}", &key[key.len() - 8..])
});

/// Container addresses already swept by this process.
static SWEPT: LazyLock<Mutex<HashSet<String>>> = LazyLock::new(Mutex::default);

/// Postgres component: a container of a `postgres` image tag, with `.sql`
/// migrations applied once to a template database.
#[derive(Clone, Debug)]
pub struct Postgres {
    repository: String,
    tag: String,
    /// `(file name, sql)`, sorted by file name.
    migrations: Vec<(String, String)>,
}

impl Postgres {
    /// Use the `postgres` image with `tag`, like `"17-alpine"`. There is no
    /// default: tests should not move with `latest`.
    #[must_use]
    pub fn new(tag: impl Into<String>) -> Self {
        Self {
            repository: "postgres".into(),
            tag: tag.into(),
            migrations: Vec::new(),
        }
    }

    /// Change the image tag.
    #[must_use]
    pub fn image(mut self, tag: impl Into<String>) -> Self {
        self.tag = tag.into();
        self
    }

    /// Use another image repository than `postgres`, like `postgis/postgis`
    /// or `pgvector/pgvector`. It must behave like the official image: the
    /// `POSTGRES_PASSWORD` variable, port 5432, the same ready log line.
    #[must_use]
    pub fn repository(mut self, repository: impl Into<String>) -> Self {
        self.repository = repository.into();
        self
    }

    /// Apply every `*.sql` file in `dir` (not recursive), in file name order,
    /// to the template database. Replaces earlier migrations. Read now; the
    /// path is relative to the process working directory (the package root
    /// under cargo and nextest). Changing a file starts a new container.
    ///
    /// Each file is sent as one simple query. With several statements,
    /// Postgres runs them as one implicit transaction, and statements that refuse transaction blocks
    /// (`CREATE INDEX CONCURRENTLY`, `VACUUM`) fail unless they are the only
    /// statement in their file. Explicit `BEGIN`/`COMMIT` in a file are
    /// honoured: a failure rolls the file back to its last explicit `COMMIT`
    /// (the whole file if it has none).
    ///
    /// # Panics
    ///
    /// Panics when `dir` or a file in it cannot be read, or has no `.sql` files.
    #[must_use]
    pub fn migrations(mut self, dir: impl AsRef<Path>) -> Self {
        let dir = dir.as_ref();
        let entries = std::fs::read_dir(dir)
            .unwrap_or_else(|err| panic!("cannot read migrations dir {}: {err}", dir.display()));
        let mut migrations = Vec::new();
        for entry in entries {
            let path = entry
                .unwrap_or_else(|err| panic!("cannot read {}: {err}", dir.display()))
                .path();
            let is_sql = path.is_file() && path.extension().is_some_and(|ext| ext == "sql");
            if is_sql {
                let name = path.file_name().unwrap_or_default().to_string_lossy();
                let sql = std::fs::read_to_string(&path)
                    .unwrap_or_else(|err| panic!("cannot read {}: {err}", path.display()));
                migrations.push((name.into_owned(), sql));
            }
        }
        assert!(
            !migrations.is_empty(),
            "no .sql files in migrations dir {}",
            dir.display()
        );
        migrations.sort();
        self.migrations = migrations;
        self
    }

    fn request(&self) -> ContainerRequest<GenericImage> {
        GenericImage::new(&self.repository, &self.tag)
            .with_exposed_port(5432.tcp())
            // Not the stdout line: on first start the init server prints the
            // line to stdout only, the real server prints it to stderr. Once
            // it shows on stderr the real server is up (also when init is skipped).
            .with_wait_for(WaitFor::message_on_stderr(READY_LINE))
            .with_env_var("POSTGRES_USER", "postgres")
            .with_env_var("POSTGRES_PASSWORD", "postgres")
            .with_cmd(["-c", "fsync=off"])
    }
}

impl Component for Postgres {
    type Handle = PgHandle;
    type Slice = PgSlice;

    fn key(&self) -> ComponentKey {
        let key = ComponentKey::new("postgres")
            .field("repository", &self.repository)
            .field("image", &self.tag);
        self.migrations
            .iter()
            .fold(key, |key, (name, sql)| key.field(name, sql))
    }

    async fn start(&self, ctx: &mut StartContext) -> Result<PgHandle, RigError> {
        let running = ctx.run(self.request()).await?;
        let handle = PgHandle {
            addr: running.address(5432)?,
        };
        let image = running.image().to_string();
        let log_tail = format!("(see docker logs {})", running.id());
        // One budget for readiness and the template: a stopped lock holder or a
        // stuck migration must not hang the test forever.
        let budget = ctx.start_timeout();
        let started = std::time::Instant::now();
        let start_err = |text: String| RigError::Start {
            image: image.clone(),
            log_tail: log_tail.clone(),
            source: text.into(),
        };
        // Its own error says what failed to connect.
        wait_ready(&handle, budget).await.map_err(&start_err)?;
        let remaining = budget.saturating_sub(started.elapsed());
        let template = ensure_template(&handle, &self.migrations);
        match tokio::time::timeout(remaining, template).await {
            Ok(result) => result.map_err(&start_err)?,
            Err(_) => {
                return Err(RigError::StartTimeout {
                    image,
                    waited: budget,
                    log_tail,
                });
            }
        }
        sweep_once(&handle).await;
        Ok(handle)
    }

    async fn slice(&self, handle: &PgHandle, id: &SliceId) -> Result<PgSlice, RigError> {
        let database = format!("{}_{id}", *SESSION);
        let admin_url = handle.admin_url();
        let copy = tokio::time::timeout(COPY_TIMEOUT, copy_template(&admin_url, &database));
        copy.await
            .unwrap_or_else(|_| Err("timed out waiting to copy the template".to_string()))
            .map_err(slice_err)?;
        Ok(PgSlice {
            url: handle.url(&database),
            database,
            admin_url,
        })
    }

    async fn release(&self, slice: PgSlice) -> Result<(), RigError> {
        let admin = open(&slice.admin_url).await.map_err(slice_err)?;
        drop_database(&admin, &slice.database)
            .await
            .map_err(slice_err)
    }
}

fn slice_err(text: String) -> RigError {
    RigError::Slice(text.into())
}

/// Readable text of a client error: the server's message, or the whole source chain.
pub(crate) fn pg_err_text(err: &tokio_postgres::Error) -> String {
    if let Some(db) = err.as_db_error() {
        return db.to_string();
    }
    let mut text = err.to_string();
    let mut source = err.source();
    while let Some(cause) = source {
        text = format!("{text}: {cause}");
        source = cause.source();
    }
    text
}

async fn open(url: &str) -> Result<Client, String> {
    connect(url).await.map_err(|err| pg_err_text(&err))
}

async fn run(client: &Client, sql: &str) -> Result<(), String> {
    client
        .batch_execute(sql)
        .await
        .map_err(|err| pg_err_text(&err))
}

async fn drop_database(admin: &Client, name: &str) -> Result<(), String> {
    // FORCE ends open connections to the database (Postgres 13+).
    run(
        admin,
        &format!(
            "DROP DATABASE IF EXISTS \"{}\" WITH (FORCE)",
            name.replace('"', "\"\"")
        ),
    )
    .await
}

/// Run `attempt` until it succeeds or `within` passes; each try is cut off
/// after [`ATTEMPT_TIMEOUT`]. The error says `what` and the last failure.
async fn retry<F, Fut>(within: Duration, what: &str, mut attempt: F) -> Result<(), String>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<(), String>>,
{
    let outcome = eventually(within, || {
        let attempt = attempt();
        async move {
            let result = tokio::time::timeout(ATTEMPT_TIMEOUT, attempt).await;
            match result.unwrap_or_else(|_| Err("attempt timed out".to_string())) {
                Ok(()) => Probe::Pass(()),
                Err(text) => {
                    let mut observed = Observed::default();
                    observed.push(text);
                    Probe::Fail(observed)
                }
            }
        }
    })
    .await;
    outcome.map_err(|Timeout { waited, observed }| {
        let last = observed.items().last().map_or("", String::as_str);
        format!("{what} after {waited:?}: {last}")
    })
}

/// Wait until `SELECT 1` works: the docker proxy may accept before the server does.
async fn wait_ready(handle: &PgHandle, within: Duration) -> Result<(), String> {
    let url = handle.admin_url();
    let url = url.as_str();
    retry(
        within,
        "postgres not accepting connections",
        || async move { run(&open(url).await?, "SELECT 1").await },
    )
    .await
}

async fn template_exists(admin: &Client) -> Result<bool, String> {
    let sql = "SELECT 1 FROM pg_database WHERE datname = $1";
    let found = admin
        .query_opt(sql, &[&TEMPLATE])
        .await
        .map_err(|err| pg_err_text(&err))?;
    Ok(found.is_some())
}

/// Hold a session advisory lock while `work` runs. Unlocks by hand: the
/// backend may outlive a dropped client for a moment.
async fn with_lock<T>(
    admin: &Client,
    lock: i64,
    work: impl Future<Output = Result<T, String>>,
) -> Result<T, String> {
    admin
        .execute("SELECT pg_advisory_lock($1)", &[&lock])
        .await
        .map_err(|err| pg_err_text(&err))?;
    let result = work.await;
    let _ = admin
        .execute("SELECT pg_advisory_unlock($1)", &[&lock])
        .await;
    result
}

/// Build the migrated template unless it exists. Safe to run from many
/// processes at once: the rename at the end is the commit point, so a
/// half-built template is never visible.
async fn ensure_template(handle: &PgHandle, migrations: &[(String, String)]) -> Result<(), String> {
    let admin = open(&handle.admin_url()).await?;
    if template_exists(&admin).await? {
        return Ok(());
    }
    with_lock(&admin, TEMPLATE_LOCK, async {
        if template_exists(&admin).await? {
            return Ok(());
        }
        // Leftover of a crashed build.
        drop_database(&admin, BUILD).await?;
        run(&admin, &format!("CREATE DATABASE {BUILD}")).await?;
        let built = apply_and_rename(&admin, handle, migrations).await;
        if built.is_err() {
            let _ = drop_database(&admin, BUILD).await;
        }
        built
    })
    .await
}

async fn apply_and_rename(
    admin: &Client,
    handle: &PgHandle,
    migrations: &[(String, String)],
) -> Result<(), String> {
    {
        let build = open(&handle.url(BUILD)).await?;
        for (name, sql) in migrations {
            run(&build, sql)
                .await
                .map_err(|text| format!("migration {name} failed: {text}"))?;
        }
    }
    // The build connection closes asynchronously; rename fails until it is gone.
    let rename = format!("ALTER DATABASE {BUILD} RENAME TO {TEMPLATE}");
    let what = format!("cannot rename {BUILD} to {TEMPLATE}");
    retry(Duration::from_secs(5), &what, || run(admin, &rename)).await
}

async fn copy_template(admin_url: &str, database: &str) -> Result<(), String> {
    let admin = open(admin_url).await?;
    with_lock(&admin, COPY_LOCK, async {
        run(
            &admin,
            &format!("CREATE DATABASE \"{database}\" TEMPLATE {TEMPLATE}"),
        )
        .await
    })
    .await
}

/// Once per process and container, drop slice databases that other sessions
/// left behind. Best effort: never fails the acquire.
async fn sweep_once(handle: &PgHandle) {
    let first = SWEPT
        .lock()
        .is_ok_and(|mut swept| swept.insert(handle.addr.clone()));
    if !first {
        return;
    }
    let addr = &handle.addr;
    match tokio::time::timeout(SWEEP_BUDGET, sweep(handle, SWEEP_AFTER)).await {
        Ok(Ok(dropped)) => tracing::debug!(dropped, %addr, "swept old slice databases"),
        Ok(Err(text)) => tracing::debug!(%text, %addr, "slice sweep failed"),
        Err(_) => tracing::debug!(%addr, "slice sweep timed out"),
    }
}

/// Drop slice databases (`s<8 hex>_<12 chars>`) of other sessions created more
/// than `older_than` ago, judged by the mtime of the database's `PG_VERSION`
/// file (needs superuser, which the rig's `postgres` user is). Databases with
/// an open connection are skipped: a test of a concurrent session may still
/// use them. Returns how many were dropped.
pub(crate) async fn sweep(handle: &PgHandle, older_than: Duration) -> Result<usize, String> {
    let admin = open(&handle.admin_url()).await?;
    let sql = "SELECT d.datname::text FROM pg_database d \
               WHERE d.datname ~ '^s[0-9a-f]{8}_[a-z][a-z0-9]{11}$' \
               AND (pg_stat_file('base/' || d.oid || '/PG_VERSION', true)).modification \
                   <= now() - make_interval(secs => $1) \
               AND NOT EXISTS (SELECT 1 FROM pg_stat_activity a WHERE a.datid = d.oid)";
    let rows = admin
        .query(sql, &[&older_than.as_secs_f64()])
        .await
        .map_err(|err| pg_err_text(&err))?;
    let own = format!("{}_", *SESSION);
    let mut dropped = 0;
    for row in rows {
        let name: String = row.get(0);
        if !name.starts_with(&own) {
            drop_database(&admin, &name).await?;
            dropped += 1;
        }
    }
    Ok(dropped)
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::*;

    /// Temp dir with files, removed on drop.
    struct Dir(PathBuf);

    impl Dir {
        fn new(files: &[(&str, &str)]) -> Self {
            let path = std::env::temp_dir().join(format!("testrig-pg-{}", SliceId::random()));
            std::fs::create_dir_all(&path).unwrap();
            for (file, sql) in files {
                std::fs::write(path.join(file), sql).unwrap();
            }
            Self(path)
        }
    }

    impl Drop for Dir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn key_with(tag: &str, files: &[(&str, &str)]) -> ComponentKey {
        let dir = Dir::new(files);
        Postgres::new(tag).migrations(&dir.0).key()
    }

    const ONE: &[(&str, &str)] = &[("1.sql", "create table a();")];

    #[test]
    fn same_inputs_give_same_key() {
        assert_eq!(key_with("17", ONE), key_with("17", ONE));
    }

    #[test]
    fn tag_changes_key() {
        assert_ne!(key_with("17", ONE), key_with("16", ONE));
    }

    #[test]
    fn repository_changes_key() {
        let base = Postgres::new("17");
        assert_ne!(base.key(), base.clone().repository("postgis/postgis").key());
    }

    #[test]
    fn migration_contents_change_key() {
        let other = [("1.sql", "create table b();")];
        assert_ne!(key_with("17", ONE), key_with("17", &other));
    }

    #[test]
    fn migration_file_name_changes_key() {
        let renamed = [("2.sql", "create table a();")];
        assert_ne!(key_with("17", ONE), key_with("17", &renamed));
    }

    #[test]
    fn having_migrations_changes_key() {
        assert_ne!(key_with("17", ONE), Postgres::new("17").key());
    }

    #[test]
    fn migrations_sorted_by_name_and_non_sql_ignored() {
        let dir = Dir::new(&[("2.sql", "two"), ("1.sql", "one"), ("notes.txt", "x")]);
        let pg = Postgres::new("17").migrations(&dir.0);
        let names: Vec<_> = pg.migrations.iter().map(|(n, _)| n.as_str()).collect();
        assert_eq!(names, ["1.sql", "2.sql"]);
    }

    #[test]
    #[should_panic(expected = "cannot read migrations dir")]
    fn missing_dir_panics() {
        let _ = Postgres::new("17").migrations("/nonexistent/testrig-migrations");
    }

    #[test]
    #[should_panic(expected = "no .sql files in migrations dir")]
    fn dir_without_sql_panics() {
        let dir = Dir::new(&[("notes.txt", "x")]);
        let _ = Postgres::new("17").migrations(&dir.0);
    }

    #[test]
    fn session_prefix_is_s_and_8_hex() {
        assert_eq!(SESSION.len(), 9);
        assert!(SESSION[1..].bytes().all(|b| b.is_ascii_hexdigit()));
    }

    async fn names(admin: &Client) -> Vec<String> {
        let rows = admin
            .query("SELECT datname::text FROM pg_database", &[])
            .await
            .unwrap();
        rows.iter().map(|row| row.get(0)).collect()
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn sweep_drops_old_idle_foreign_slices_only() {
        const OLD: &str = "s00000000_aaaaaaaaaaaa";
        const BUSY: &str = "s00000000_bbbbbbbbbbbb";
        let lease = testrig::acquire_fresh(Postgres::new("17-alpine"))
            .await
            .unwrap();
        let handle = lease.handle();
        let admin = connect(&handle.admin_url()).await.unwrap();
        admin
            .batch_execute(&format!("CREATE DATABASE {OLD}"))
            .await
            .unwrap();
        admin
            .batch_execute(&format!("CREATE DATABASE {BUSY}"))
            .await
            .unwrap();
        let _in_use = connect(&handle.url(BUSY)).await.unwrap();

        let young = sweep(handle, Duration::from_hours(1)).await.unwrap();
        assert_eq!(young, 0, "young databases must stay");

        let dropped = sweep(handle, Duration::ZERO).await.unwrap();

        let names = names(&admin).await;
        assert_eq!(dropped, 1, "{names:?}");
        assert!(!names.contains(&OLD.to_string()), "{names:?}");
        for kept in ["postgres", TEMPLATE, BUSY, lease.database()] {
            assert!(names.contains(&kept.to_string()), "{kept} in {names:?}");
        }
    }
}
