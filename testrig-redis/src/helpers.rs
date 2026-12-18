//! Helpers that run Redis commands against a slice, a lease or a plain url.

use std::future::Future;
use std::time::Duration;

use serde_json::Value;
use testrig::{BoxError, Lease};

use crate::component::delete_prefixed;
use crate::handle::connect;
use crate::{Redis, RedisSlice};

/// Longest one helper call may take, connecting and running together.
const OP_TIMEOUT: Duration = Duration::from_secs(10);

/// Something that has a Redis connection url: a slice, a lease, or a url
/// string for infrastructure testrig did not start.
pub trait RedisTarget {
    /// The connection url.
    fn redis_url(&self) -> String;
}

impl RedisTarget for RedisSlice {
    fn redis_url(&self) -> String {
        self.url()
    }
}

impl RedisTarget for Lease<Redis> {
    fn redis_url(&self) -> String {
        self.url()
    }
}

impl RedisTarget for str {
    fn redis_url(&self) -> String {
        self.to_string()
    }
}

impl RedisTarget for String {
    fn redis_url(&self) -> String {
        self.clone()
    }
}

impl<T: RedisTarget + ?Sized> RedisTarget for &T {
    fn redis_url(&self) -> String {
        (**self).redis_url()
    }
}

/// `SET key <value as JSON text>` on a fresh connection. `key` is the full key
/// name (use `lease.key("name")`). Does not retry.
///
/// # Errors
///
/// Returns an error naming `key` with the connection or server error text.
pub async fn set_json(
    target: &(impl RedisTarget + ?Sized),
    key: &str,
    value: &Value,
) -> Result<(), BoxError> {
    let url = target.redis_url();
    let work = async {
        let mut conn = connect(&url).await.map_err(|err| err.to_string())?;
        redis::cmd("SET")
            .arg(key)
            .arg(value.to_string())
            .query_async::<()>(&mut conn)
            .await
            .map_err(|err| err.to_string())
    };
    bounded(work)
        .await
        .map_err(|text| format!("set_json {key}: {text}").into())
}

/// `XADD stream * field value ...` on a fresh connection; returns the new
/// entry id (`<ms>-<seq>`). `stream` is the full key name. Does not retry.
///
/// # Errors
///
/// Returns an error naming `stream` when `fields` is empty (no connection is
/// opened) or when the connection or server fails.
pub async fn xadd(
    target: &(impl RedisTarget + ?Sized),
    stream: &str,
    fields: &[(&str, &str)],
) -> Result<String, BoxError> {
    if fields.is_empty() {
        return Err(format!("xadd {stream}: no fields").into());
    }
    let url = target.redis_url();
    let work = async {
        let mut conn = connect(&url).await.map_err(|err| err.to_string())?;
        let mut cmd = redis::cmd("XADD");
        cmd.arg(stream).arg("*");
        for (field, value) in fields {
            cmd.arg(*field).arg(*value);
        }
        cmd.query_async::<String>(&mut conn)
            .await
            .map_err(|err| err.to_string())
    };
    bounded(work)
        .await
        .map_err(|text| format!("xadd {stream}: {text}").into())
}

/// Delete every key of this slice's prefix, the same as `Lease::release` does,
/// but mid-test. The slice stays usable. No keys is fine. Does not retry.
///
/// # Errors
///
/// Returns the connection or server error text.
pub async fn flush_slice(slice: &RedisSlice) -> Result<(), BoxError> {
    let url = slice.url();
    let work = async {
        let mut conn = connect(&url).await.map_err(|err| err.to_string())?;
        delete_prefixed(&mut conn, &slice.prefix).await
    };
    bounded(work)
        .await
        .map_err(|text| format!("flush_slice: {text}").into())
}

pub(crate) async fn bounded<T>(work: impl Future<Output = Result<T, String>>) -> Result<T, String> {
    tokio::time::timeout(OP_TIMEOUT, work)
        .await
        .unwrap_or_else(|_| Err("timed out".to_string()))
}

/// What a key holds, as far as assertions care.
pub(crate) enum KeyState {
    Missing,
    /// A string value; bytes that are not UTF-8 are replaced (lossy).
    Str(String),
    /// Another type; holds the type name, like `hash`.
    Other(String),
}

/// `GET` first; on `WRONGTYPE` ask `TYPE` for the real type name.
pub(crate) async fn key_state(url: &str, key: &str) -> Result<KeyState, String> {
    let mut conn = connect(url).await.map_err(|err| err.to_string())?;
    let got: Result<Option<Vec<u8>>, _> = redis::cmd("GET").arg(key).query_async(&mut conn).await;
    match got {
        Ok(Some(bytes)) => Ok(KeyState::Str(String::from_utf8_lossy(&bytes).into_owned())),
        Ok(None) => Ok(KeyState::Missing),
        Err(err) if err.code() == Some("WRONGTYPE") => {
            let kind: String = redis::cmd("TYPE")
                .arg(key)
                .query_async(&mut conn)
                .await
                .map_err(|err| err.to_string())?;
            match kind.as_str() {
                // Deleted between GET and TYPE.
                "none" => Ok(KeyState::Missing),
                _ => Ok(KeyState::Other(kind)),
            }
        }
        Err(err) => Err(err.to_string()),
    }
}

/// `PTTL`: milliseconds left, `-2` for a missing key, `-1` for no expiry.
pub(crate) async fn pttl(url: &str, key: &str) -> Result<i64, String> {
    let mut conn = connect(url).await.map_err(|err| err.to_string())?;
    redis::cmd("PTTL")
        .arg(key)
        .query_async(&mut conn)
        .await
        .map_err(|err| err.to_string())
}

/// Every entry of `stream` (`XRANGE - +`, no `COUNT`): for test-sized
/// streams. A missing stream has no entries. Field names and values are
/// lossy UTF-8, in entry order.
pub(crate) async fn stream_entries(
    url: &str,
    stream: &str,
) -> Result<Vec<(String, Vec<(String, String)>)>, String> {
    type RawEntry = (String, Vec<(Vec<u8>, Vec<u8>)>);
    let mut conn = connect(url).await.map_err(|err| err.to_string())?;
    let reply: Vec<RawEntry> = redis::cmd("XRANGE")
        .arg(stream)
        .arg("-")
        .arg("+")
        .query_async(&mut conn)
        .await
        .map_err(|err| err.to_string())?;
    let lossy = |bytes: Vec<u8>| String::from_utf8_lossy(&bytes).into_owned();
    let entries = reply
        .into_iter()
        .map(|(id, fields)| {
            let fields = fields.into_iter().map(|(n, v)| (lossy(n), lossy(v)));
            (id, fields.collect())
        })
        .collect();
    Ok(entries)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn urls_come_from_str_string_and_refs() {
        let url = "redis://127.0.0.1:6379";
        assert_eq!(url.redis_url(), url);
        assert_eq!(url.to_string().redis_url(), url);
        let owned = url.to_string();
        let by_ref: &String = &owned;
        assert_eq!(by_ref.redis_url(), url);
        assert_eq!(RedisTarget::redis_url(&&url), url);
    }

    #[tokio::test]
    async fn flush_slice_to_unreachable_server_errs() {
        let slice = RedisSlice {
            addr: "127.0.0.1:1".into(),
            prefix: "t:".into(),
        };
        let err = flush_slice(&slice).await.unwrap_err();
        assert!(err.to_string().starts_with("flush_slice:"), "{err}");
    }

    #[tokio::test]
    async fn xadd_without_fields_errors_before_connecting() {
        let err = xadd("redis://127.0.0.1:1", "orders", &[])
            .await
            .unwrap_err();
        assert_eq!(err.to_string(), "xadd orders: no fields");
    }
}
