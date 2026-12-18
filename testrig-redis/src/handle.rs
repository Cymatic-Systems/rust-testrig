//! Handle and slice types, and the connection helper.

use redis::aio::MultiplexedConnection;

/// Where a running Redis container can be reached.
#[derive(Clone, Debug)]
pub struct RedisHandle {
    /// `host:port` (IPv6 hosts bracketed).
    pub(crate) addr: String,
}

impl RedisHandle {
    /// Connection url of this container, like `redis://127.0.0.1:6379`.
    #[must_use]
    pub fn url(&self) -> String {
        format!("redis://{}", self.addr)
    }
}

/// One test's own key prefix on a shared container.
#[derive(Debug)]
pub struct RedisSlice {
    /// `host:port` (IPv6 hosts bracketed).
    pub(crate) addr: String,
    pub(crate) prefix: String,
}

impl RedisSlice {
    /// Connection url of the container, like `redis://127.0.0.1:6379`.
    #[must_use]
    pub fn url(&self) -> String {
        format!("redis://{}", self.addr)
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

    use super::*;

    fn slice(addr: &str, prefix: &str) -> RedisSlice {
        RedisSlice {
            addr: addr.into(),
            prefix: prefix.into(),
        }
    }

    #[test]
    fn generated_prefix_has_no_glob_characters() {
        let prefix = format!("t{}:", SliceId::random());
        assert_eq!(prefix.len(), 14);
        assert!(!prefix.contains(['*', '?', '[', ']', '\\']), "{prefix}");
    }

    #[test]
    fn urls_have_scheme_and_address() {
        let handle = RedisHandle {
            addr: "127.0.0.1:6379".into(),
        };
        assert_eq!(handle.url(), "redis://127.0.0.1:6379");
        assert_eq!(
            slice("127.0.0.1:6379", "t:").url(),
            "redis://127.0.0.1:6379"
        );
    }

    #[test]
    fn url_keeps_ipv6_brackets() {
        let handle = RedisHandle {
            addr: "[::1]:6379".into(),
        };
        assert_eq!(handle.url(), "redis://[::1]:6379");
        assert_eq!(slice("[::1]:6379", "t:").url(), "redis://[::1]:6379");
    }
}
