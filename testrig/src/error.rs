//! Error type for rig operations.

use std::time::Duration;

/// Boxed error used as the source of a [`RigError`].
pub type BoxError = Box<dyn std::error::Error + Send + Sync + 'static>;

/// Everything that can go wrong while starting or using a rig.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum RigError {
    /// Docker daemon could not be reached.
    #[error("docker is unavailable")]
    DockerUnavailable(#[source] BoxError),
    /// Pulling an image failed.
    #[error("failed to pull image {image}")]
    ImagePull {
        /// Image that failed to pull.
        image: String,
        /// Underlying error.
        #[source]
        source: BoxError,
    },
    /// Container did not become ready in time.
    #[error("{image} not ready after {waited:?}\n--- last log lines ---\n{log_tail}")]
    StartTimeout {
        /// Image that was starting.
        image: String,
        /// How long we waited.
        waited: Duration,
        /// Last lines of container logs.
        log_tail: String,
    },
    /// Container failed to start.
    #[error("failed to start {image}\n--- last log lines ---\n{log_tail}")]
    Start {
        /// Image that failed to start.
        image: String,
        /// Last lines of container logs.
        log_tail: String,
        /// Underlying error.
        #[source]
        source: BoxError,
    },
    /// Creating or releasing a slice failed.
    #[error("slice failed")]
    Slice(#[source] BoxError),
    /// Configuration was invalid.
    #[error("invalid config: {0}")]
    Config(String),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn start_timeout_display_includes_waited_and_tail() {
        let err = RigError::StartTimeout {
            image: "redis:7".into(),
            waited: Duration::from_secs(30),
            log_tail: "boom line".into(),
        };
        let text = err.to_string();
        assert!(text.contains("redis:7 not ready after 30s"), "{text}");
        assert!(text.contains("--- last log lines ---\nboom line"), "{text}");
    }
}
