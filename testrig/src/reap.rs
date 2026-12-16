//! Remove containers left behind by crashed or interrupted runs.

use std::collections::HashMap;
use std::fs::{File, OpenOptions, TryLockError};
use std::io::ErrorKind;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use testcontainers::bollard::Docker;
use testcontainers::bollard::errors::Error as BollardError;
use testcontainers::bollard::query_parameters::{
    ListContainersOptionsBuilder, RemoveContainerOptionsBuilder,
};
use tracing::{debug, info};

/// A `Shared` container idle for longer than this, or a `Fresh` one older
/// than this, is reaped.
const REAP_AFTER: Duration = Duration::from_secs(3600);

static REAPED: AtomicBool = AtomicBool::new(false);

/// Reap stale testrig containers, once per process. Never fails the caller.
pub(crate) async fn reap_once() {
    if REAPED.swap(true, Ordering::Relaxed) {
        return;
    }
    if let Err(err) = reap(SystemTime::now()).await {
        debug!(%err, "container reaping failed");
    }
}

async fn reap(now: SystemTime) -> Result<(), BollardError> {
    let docker = Docker::connect_with_defaults()?;
    let lock_dir = crate::config::lock_dir();
    let filters = HashMap::from([("label".to_owned(), vec!["testrig.scope".to_owned()])]);
    let options = ListContainersOptionsBuilder::default()
        .all(true)
        .filters(&filters)
        .build();
    for container in docker.list_containers(Some(options)).await? {
        let (Some(id), Some(created), Some(labels)) =
            (container.id, container.created, container.labels)
        else {
            continue;
        };
        let created = UNIX_EPOCH + Duration::from_secs(u64::try_from(created).unwrap_or(0));
        let label = |name: &str| labels.get(name).map(String::as_str);
        // For Shared, the lock is held until the removal is done, so nobody
        // starts using the container meanwhile.
        let (stale, _lock) = if label("testrig.scope") == Some("fresh") {
            let ours = crate::docker::session();
            (
                should_reap_fresh(label("testrig.session"), ours, created, now),
                None,
            )
        } else {
            let key = label("testrig.key");
            let Some((lock, last_use)) = shared_last_use(&lock_dir, key, created, now) else {
                continue; // in use by a live process, or unreadable
            };
            (is_stale(last_use, now), lock)
        };
        if stale {
            info!(id, "reaping stale container");
            let options = RemoveContainerOptionsBuilder::default()
                .force(true)
                .v(true)
                .build();
            if let Err(err) = docker.remove_container(&id, Some(options)).await {
                debug!(id, %err, "could not reap container");
            }
        }
    }
    Ok(())
}

/// Last use of a `Shared` container and, if it looks stale, the held lock.
///
/// Every Shared acquire touches the lock file, so its mtime is the last use;
/// a missing or empty file falls back to `created`. A stale-looking file is
/// locked and re-read. `None` means skip: another process holds the lock, or
/// the file could not be opened or locked.
fn shared_last_use(
    dir: &Path,
    key: Option<&str>,
    created: SystemTime,
    now: SystemTime,
) -> Option<(Option<File>, SystemTime)> {
    let Some(key) = key else {
        return Some((None, created));
    };
    let path = crate::docker::lock_path(dir, key);
    if crate::docker::refuse_symlinks(dir, &path).is_err() {
        return None;
    }
    let file = match OpenOptions::new().read(true).write(true).open(&path) {
        Ok(file) => file,
        Err(err) if err.kind() == ErrorKind::NotFound => return Some((None, created)),
        Err(_) => return None,
    };
    let looks_idle = last_use(&file, created);
    if !is_stale(looks_idle, now) {
        return Some((None, looks_idle));
    }
    match file.try_lock() {
        Ok(()) => {}
        Err(TryLockError::WouldBlock | TryLockError::Error(_)) => return None,
    }
    let locked_use = last_use(&file, created);
    Some((Some(file), locked_use))
}

fn last_use(file: &File, created: SystemTime) -> SystemTime {
    file.metadata()
        .ok()
        .filter(|meta| meta.len() > 0)
        .and_then(|meta| meta.modified().ok())
        .unwrap_or(created)
}

fn should_reap_fresh(
    their_session: Option<&str>,
    ours: &str,
    created: SystemTime,
    now: SystemTime,
) -> bool {
    their_session != Some(ours) && is_stale(created, now)
}

fn is_stale(last: SystemTime, now: SystemTime) -> bool {
    now.duration_since(last).is_ok_and(|idle| idle > REAP_AFTER)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn now() -> SystemTime {
        UNIX_EPOCH + Duration::from_secs(10_000_000)
    }

    #[test]
    fn stale_only_when_strictly_older_than_limit() {
        assert!(!is_stale(now() - REAP_AFTER, now()));
        assert!(is_stale(now() - REAP_AFTER - Duration::from_secs(1), now()));
        assert!(!is_stale(now() + Duration::from_secs(60), now()));
    }

    #[test]
    fn fresh_reaping_spares_own_session_and_young_containers() {
        let old = now() - REAP_AFTER * 2;
        let young = now() - Duration::from_secs(60);
        assert!(!should_reap_fresh(Some("mine"), "mine", old, now()));
        assert!(!should_reap_fresh(Some("other"), "mine", young, now()));
        assert!(should_reap_fresh(Some("other"), "mine", old, now()));
        assert!(should_reap_fresh(None, "mine", old, now()));
    }

    mod shared {
        use crate::test_util::TempDir;

        use super::*;

        fn lock_file(dir: &Path, body: &str, age: Duration) -> File {
            let file = OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(true)
                .open(crate::docker::lock_path(dir, "k"))
                .unwrap();
            std::io::Write::write_all(&mut &file, body.as_bytes()).unwrap();
            file.set_modified(SystemTime::now() - age).unwrap();
            file
        }

        #[test]
        fn missing_file_falls_back_to_created() {
            let dir = TempDir::new();
            let created = SystemTime::now() - REAP_AFTER * 3;
            let (lock, used) =
                shared_last_use(&dir, Some("k"), created, SystemTime::now()).unwrap();
            assert!(lock.is_none());
            assert_eq!(used, created);
        }

        #[test]
        fn empty_file_falls_back_to_created() {
            let dir = TempDir::new();
            let created = SystemTime::now() - REAP_AFTER * 3;
            let _file = lock_file(&dir, "", REAP_AFTER * 2);
            let (_, used) = shared_last_use(&dir, Some("k"), created, SystemTime::now()).unwrap();
            assert_eq!(used, created);
        }

        #[test]
        fn recorded_file_gives_mtime_and_idle_lock() {
            let dir = TempDir::new();
            let created = SystemTime::now() - REAP_AFTER * 3;
            let _file = lock_file(&dir, "id", REAP_AFTER * 2);
            let now = SystemTime::now();
            let (lock, used) = shared_last_use(&dir, Some("k"), created, now).unwrap();
            assert!(lock.is_some());
            assert!(is_stale(used, now) && used > created);
        }

        #[test]
        fn recent_file_is_not_locked() {
            let dir = TempDir::new();
            let _file = lock_file(&dir, "id", Duration::from_secs(5));
            let created = SystemTime::now() - REAP_AFTER * 3;
            let (lock, used) =
                shared_last_use(&dir, Some("k"), created, SystemTime::now()).unwrap();
            assert!(lock.is_none());
            assert!(!is_stale(used, SystemTime::now()));
        }

        #[test]
        fn held_lock_means_skip() {
            let dir = TempDir::new();
            let holder = lock_file(&dir, "id", REAP_AFTER * 2);
            holder.lock().unwrap();
            let created = SystemTime::now() - REAP_AFTER * 3;
            assert!(shared_last_use(&dir, Some("k"), created, SystemTime::now()).is_none());
        }
    }
}
