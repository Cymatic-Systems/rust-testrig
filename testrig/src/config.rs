//! Environment configuration.

use std::time::Duration;

use crate::RigError;

const START_TIMEOUT_VAR: &str = "TESTRIG_START_TIMEOUT";
const DEFAULT_START_TIMEOUT: Duration = Duration::from_secs(120);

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
    let Some(raw) = raw else {
        return Ok(DEFAULT_START_TIMEOUT);
    };
    let digits = raw.strip_suffix('s').unwrap_or(raw);
    match digits.parse::<u64>() {
        Ok(secs) if secs > 0 => Ok(Duration::from_secs(secs)),
        _ => Err(RigError::Config(format!(
            "{START_TIMEOUT_VAR}={raw:?}: expected whole seconds above 0, like \"120\" or \"120s\""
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
}
