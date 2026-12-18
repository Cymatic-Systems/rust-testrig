//! Handle and slice types, and the client config.

use rdkafka::ClientConfig;

/// Longest topic name Kafka accepts.
const MAX_TOPIC_LEN: usize = 249;

/// Where a running Kafka container can be reached.
#[derive(Clone, Debug)]
pub struct KafkaHandle {
    /// `host:port` (IPv6 hosts bracketed).
    pub(crate) bootstrap: String,
}

impl KafkaHandle {
    /// Bootstrap servers for any Kafka client: `host:port`.
    #[must_use]
    pub fn bootstrap_servers(&self) -> &str {
        &self.bootstrap
    }
}

/// One test's own topic prefix on the shared broker.
#[derive(Debug)]
pub struct KafkaSlice {
    pub(crate) bootstrap: String,
    pub(crate) prefix: String,
}

impl KafkaSlice {
    /// Bootstrap servers for any Kafka client: `host:port`.
    #[must_use]
    pub fn bootstrap_servers(&self) -> &str {
        &self.bootstrap
    }

    /// This test's topic prefix, like `t3k9x2m1q7ab.`.
    #[must_use]
    pub fn prefix(&self) -> &str {
        &self.prefix
    }

    /// Topic name for `name`: the prefix plus `name`. Use it for every topic
    /// the test touches; topics with the prefix are deleted on release.
    ///
    /// # Panics
    ///
    /// Panics when `name` is empty, is `.` or `..`, has a character outside
    /// `a-z A-Z 0-9 . _ -`, or makes the topic name longer than 249 chars.
    #[must_use]
    pub fn topic(&self, name: &str) -> String {
        if let Err(message) = validate_topic(&self.prefix, name) {
            panic!("{message}");
        }
        format!("{}{name}", self.prefix)
    }
}

/// Check that `prefix` + `name` is a topic name Kafka accepts.
pub(crate) fn validate_topic(prefix: &str, name: &str) -> Result<(), String> {
    if name.is_empty() {
        return Err("topic name must not be empty".to_string());
    }
    if name == "." || name == ".." {
        return Err(format!("topic name {name:?} is not allowed"));
    }
    let valid = |c: char| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-');
    if let Some(bad) = name.chars().find(|c| !valid(*c)) {
        return Err(format!(
            "topic name {name:?} has {bad:?}; allowed are a-z A-Z 0-9 . _ -"
        ));
    }
    let total = prefix.len() + name.len();
    if total > MAX_TOPIC_LEN {
        return Err(format!(
            "topic name {name:?} is too long: {total} chars with the prefix, at most {MAX_TOPIC_LEN}"
        ));
    }
    Ok(())
}

/// Client config with the bootstrap servers set.
pub(crate) fn client_config(bootstrap: &str) -> ClientConfig {
    let mut config = ClientConfig::new();
    config.set("bootstrap.servers", bootstrap);
    config
}

#[cfg(test)]
mod tests {
    use super::*;

    const PREFIX: &str = "tabcdefghijkl.";

    #[test]
    fn accepts_valid_names() {
        for name in ["orders", "a.b_c-d", "A1", "...", "x"] {
            assert_eq!(validate_topic(PREFIX, name), Ok(()), "{name}");
        }
    }

    #[test]
    fn rejects_empty_dot_and_dotdot() {
        for name in ["", ".", ".."] {
            assert!(validate_topic(PREFIX, name).is_err(), "{name:?}");
        }
    }

    #[test]
    fn rejects_bad_chars_and_names_the_name() {
        for name in ["a b", "a/b", "é", "a:b", "x\n"] {
            let message = validate_topic(PREFIX, name).unwrap_err();
            assert!(message.contains(&format!("{name:?}")), "{message}");
        }
    }

    #[test]
    fn length_limit_counts_the_prefix() {
        let room = MAX_TOPIC_LEN - PREFIX.len();
        assert_eq!(validate_topic(PREFIX, &"a".repeat(room)), Ok(()));
        let message = validate_topic(PREFIX, &"a".repeat(room + 1)).unwrap_err();
        assert!(message.contains("too long"), "{message}");
    }

    #[test]
    fn topic_joins_prefix_and_name() {
        let slice = KafkaSlice {
            bootstrap: "h:1".into(),
            prefix: PREFIX.into(),
        };
        assert_eq!(slice.topic("orders"), "tabcdefghijkl.orders");
    }

    #[test]
    #[should_panic(expected = "\"a b\"")]
    fn topic_panics_naming_the_name() {
        let slice = KafkaSlice {
            bootstrap: "h:1".into(),
            prefix: PREFIX.into(),
        };
        let _ = slice.topic("a b");
    }

    #[test]
    #[should_panic(expected = "too long")]
    fn topic_panics_over_249_chars() {
        let slice = KafkaSlice {
            bootstrap: "h:1".into(),
            prefix: PREFIX.into(),
        };
        let _ = slice.topic(&"a".repeat(MAX_TOPIC_LEN - PREFIX.len() + 1));
    }
}
