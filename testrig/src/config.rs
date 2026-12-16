//! Environment configuration.

use std::path::PathBuf;
use std::time::Duration;

use crate::RigError;

const START_TIMEOUT_VAR: &str = "TESTRIG_START_TIMEOUT";
const LOCK_DIR_VAR: &str = "TESTRIG_LOCK_DIR";
const KEEP_VAR: &str = "TESTRIG_KEEP";
const ASSERT_TIMEOUT_VAR: &str = "TESTRIG_ASSERT_TIMEOUT";
const DEFAULT_START_TIMEOUT: Duration = Duration::from_secs(120);
const DEFAULT_ASSERT_TIMEOUT: Duration = Duration::from_secs(10);

/// Start timeout from `TESTRIG_START_TIMEOUT`, default 120s.
pub(crate) fn start_timeout() -> Result<Duration, RigError> {
    match std::env::var(START_TIMEOUT_VAR) {
        Ok(raw) => parse_start_timeout(Some(&raw)),
        Err(std::env::VarError::NotPresent) => parse_start_timeout(None),
        Err(err) => Err(RigError::Config(format!("{START_TIMEOUT_VAR}: {err}"))),
    }
}

/// Parse `"120"` or `"120s"` as seconds. `None` gives the default.
pub(crate) fn parse_start_timeout(raw: Option<&str>) -> Result<Duration, RigError> {
    parse_seconds(START_TIMEOUT_VAR, raw, DEFAULT_START_TIMEOUT)
}

/// Assert timeout from `TESTRIG_ASSERT_TIMEOUT`, default 10s.
pub(crate) fn assert_timeout() -> Result<Duration, RigError> {
    match std::env::var(ASSERT_TIMEOUT_VAR) {
        Ok(raw) => parse_assert_timeout(Some(&raw)),
        Err(std::env::VarError::NotPresent) => parse_assert_timeout(None),
        Err(err) => Err(RigError::Config(format!("{ASSERT_TIMEOUT_VAR}: {err}"))),
    }
}

/// Parse `"10"` or `"10s"` as seconds. `None` gives the default.
pub(crate) fn parse_assert_timeout(raw: Option<&str>) -> Result<Duration, RigError> {
    parse_seconds(ASSERT_TIMEOUT_VAR, raw, DEFAULT_ASSERT_TIMEOUT)
}

fn parse_seconds(var: &str, raw: Option<&str>, default: Duration) -> Result<Duration, RigError> {
    let Some(raw) = raw else {
        return Ok(default);
    };
    let digits = raw.strip_suffix('s').unwrap_or(raw);
    match digits.parse::<u64>() {
        Ok(secs) if secs > 0 => Ok(Duration::from_secs(secs)),
        _ => {
            let example = default.as_secs();
            Err(RigError::Config(format!(
                "{var}={raw:?}: expected whole seconds above 0, like \"{example}\" or \"{example}s\""
            )))
        }
    }
}

/// Directory for `Shared` lock files: `TESTRIG_LOCK_DIR`, else `/tmp/testrig`
/// on unix. `$TMPDIR` is not used there: it can differ between shells of the
/// same user, and then processes would not see each other's locks.
pub(crate) fn lock_dir() -> PathBuf {
    parse_lock_dir(std::env::var(LOCK_DIR_VAR).ok().as_deref())
}

/// Empty or `None` gives the default.
pub(crate) fn parse_lock_dir(raw: Option<&str>) -> PathBuf {
    match raw {
        Some(dir) if !dir.is_empty() => PathBuf::from(dir),
        _ if cfg!(unix) => PathBuf::from("/tmp/testrig"),
        _ => std::env::temp_dir().join("testrig"),
    }
}

/// Whether `TESTRIG_KEEP=on-failure` is set.
pub(crate) fn keep_on_failure() -> Result<bool, RigError> {
    match std::env::var(KEEP_VAR) {
        Ok(raw) => parse_keep(Some(&raw)),
        Err(std::env::VarError::NotPresent) => parse_keep(None),
        Err(err) => Err(RigError::Config(format!("{KEEP_VAR}: {err}"))),
    }
}

/// `None` or `""` is off, `"on-failure"` is on.
pub(crate) fn parse_keep(raw: Option<&str>) -> Result<bool, RigError> {
    match raw {
        None | Some("") => Ok(false),
        Some("on-failure") => Ok(true),
        Some(other) => Err(RigError::Config(format!(
            "{KEEP_VAR}={other:?}: expected \"on-failure\" or unset"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn none_gives_default() {
        assert_eq!(parse_start_timeout(None).unwrap(), Duration::from_secs(120));
    }

    #[test]
    fn plain_and_suffixed_seconds() {
        assert_eq!(
            parse_start_timeout(Some("5")).unwrap(),
            Duration::from_secs(5)
        );
        assert_eq!(
            parse_start_timeout(Some("5s")).unwrap(),
            Duration::from_secs(5)
        );
    }

    #[test]
    fn bad_values_are_config_errors() {
        for raw in ["", "0", "x", "-1"] {
            let err = parse_start_timeout(Some(raw)).unwrap_err();
            assert!(matches!(err, RigError::Config(_)), "{raw:?} gave {err:?}");
        }
    }

    #[test]
    fn assert_timeout_parses() {
        assert_eq!(parse_assert_timeout(None).unwrap(), Duration::from_secs(10));
        assert_eq!(
            parse_assert_timeout(Some("5")).unwrap(),
            Duration::from_secs(5)
        );
        assert_eq!(
            parse_assert_timeout(Some("5s")).unwrap(),
            Duration::from_secs(5)
        );
        let err = parse_assert_timeout(Some("x")).unwrap_err();
        assert!(matches!(err, RigError::Config(_)), "{err:?}");
    }

    #[test]
    fn keep_parses_off_on_and_rejects_others() {
        assert!(!parse_keep(None).unwrap());
        assert!(!parse_keep(Some("")).unwrap());
        assert!(parse_keep(Some("on-failure")).unwrap());
        let err = parse_keep(Some("yes")).unwrap_err();
        assert!(matches!(err, RigError::Config(_)), "{err:?}");
        assert_eq!(
            err.to_string(),
            "invalid config: TESTRIG_KEEP=\"yes\": expected \"on-failure\" or unset"
        );
    }

    #[test]
    fn lock_dir_env_wins_then_default() {
        assert_eq!(parse_lock_dir(Some("/x/locks")), PathBuf::from("/x/locks"));
        #[cfg(unix)]
        {
            assert_eq!(parse_lock_dir(None), PathBuf::from("/tmp/testrig"));
            assert_eq!(parse_lock_dir(Some("")), PathBuf::from("/tmp/testrig"));
        }
    }
}
