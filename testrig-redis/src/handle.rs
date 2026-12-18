//! Handle and slice types, and the connection helper.

use redis::aio::MultiplexedConnection;

/// Where a running Redis container can be reached.
#[derive(Clone, Debug)]
pub struct RedisHandle {
    /// Like `redis://127.0.0.1:6379` (IPv6 hosts bracketed).
    pub(crate) url: String,
}

impl RedisHandle {
    /// Connection url of this container, like `redis://127.0.0.1:6379`.
    #[must_use]
    pub fn url(&self) -> &str {
        &self.url
    }
}

/// One test's own key prefix on a shared container.
#[derive(Debug)]
pub struct RedisSlice {
    /// Like `redis://127.0.0.1:6379` (IPv6 hosts bracketed).
    pub(crate) url: String,
    pub(crate) prefix: String,
}

impl RedisSlice {
    /// Connection url of the container, like `redis://127.0.0.1:6379`.
    #[must_use]
    pub fn url(&self) -> &str {
        &self.url
    }

    /// This test's key prefix, like `tabcdefghijkl:`.
    #[must_use]
    pub fn prefix(&self) -> &str {
        &self.prefix
    }

    /// `name` under this test's prefix. Use it for keys, streams and channels.
    #[must_use]
    pub fn key(&self, name: &str) -> String {
        format!("{}{name}", self.prefix)
    }
}

/// Open one multiplexed connection. Its task runs on the caller's runtime
/// and ends when the connection drops. No pool.
pub(crate) async fn connect(url: &str) -> Result<MultiplexedConnection, redis::RedisError> {
    redis::Client::open(url)?
        .get_multiplexed_async_connection()
        .await
}

#[cfg(test)]
mod tests {
    use testrig::SliceId;

    #[test]
    fn generated_prefix_has_no_glob_characters() {
        let prefix = format!("t{}:", SliceId::random());
        assert_eq!(prefix.len(), 14);
        assert!(!prefix.contains(['*', '?', '[', ']', '\\']), "{prefix}");
    }
}
