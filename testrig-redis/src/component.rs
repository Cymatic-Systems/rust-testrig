//! The [`Redis`] component.

use std::future::Future;
use std::time::Duration;

use redis::aio::MultiplexedConnection;
use testrig::assert::{Observed, Probe, Timeout, eventually};
use testrig::testcontainers::core::{IntoContainerPort, WaitFor};
use testrig::testcontainers::{ContainerRequest, GenericImage};
use testrig::{Component, ComponentKey, RigError, SliceId, StartContext};

use crate::handle::{RedisHandle, RedisSlice, connect};

const DEFAULT_TAG: &str = "8.4-alpine";
const DEFAULT_REPOSITORY: &str = "redis";
const READY_LINE: &str = "Ready to accept connections";
/// Longest one connect-and-PING attempt may take; `eventually` only checks
/// its deadline between attempts, and a connect can stall past it.
const ATTEMPT_TIMEOUT: Duration = Duration::from_secs(5);
/// Longest a release may take, connecting and deleting together.
const RELEASE_TIMEOUT: Duration = Duration::from_secs(15);
/// Keys asked for per SCAN step.
pub(crate) const SCAN_COUNT: usize = 500;

/// Redis component: one container of a `redis` image tag.
#[derive(Clone, Debug)]
pub struct Redis {
    repository: String,
    tag: String,
}

impl Default for Redis {
    fn default() -> Self {
        Self::new()
    }
}

impl Redis {
    /// Use the `redis` image with a pinned default tag.
    #[must_use]
    pub fn new() -> Self {
        Self {
            repository: DEFAULT_REPOSITORY.into(),
            tag: DEFAULT_TAG.into(),
        }
    }

    /// Change the image tag, like `"7.4-alpine"`.
    #[must_use]
    pub fn image(mut self, tag: impl Into<String>) -> Self {
        self.tag = tag.into();
        self
    }

    /// Use another image repository than `redis`, like `valkey/valkey`. It
    /// must behave like the official image: port 6379 and the same ready log
    /// line. Untested.
    #[must_use]
    pub fn repository(mut self, repository: impl Into<String>) -> Self {
        self.repository = repository.into();
        self
    }

    fn request(&self) -> ContainerRequest<GenericImage> {
        GenericImage::new(&self.repository, &self.tag)
            .with_exposed_port(6379.tcp())
            .with_wait_for(WaitFor::message_on_stdout(READY_LINE))
            .into()
    }
}

impl Component for Redis {
    type Handle = RedisHandle;
    type Slice = RedisSlice;

    fn key(&self) -> ComponentKey {
        ComponentKey::new("redis")
            .field("repository", &self.repository)
            .field("image", &self.tag)
    }

    async fn start(&self, ctx: &mut StartContext) -> Result<RedisHandle, RigError> {
        let running = ctx.run(self.request()).await?;
        let handle = RedisHandle {
            url: redis_url_for(&running.address(6379)?),
        };
        let image = running.image().to_string();
        let log_tail = format!("(see docker logs {})", running.id());
        // The log line says the server is up; make sure a client gets an
        // answer through the mapped port too.
        let url = handle.url();
        retry(
            ctx.start_timeout(),
            "redis not answering PING",
            || async move { ping(url).await },
        )
        .await
        .map_err(|text| RigError::Start {
            image,
            log_tail,
            source: text.into(),
        })?;
        Ok(handle)
    }

    #[allow(clippy::unused_async_trait_impl, reason = "the trait method is async")]
    async fn slice(&self, handle: &RedisHandle, id: &SliceId) -> Result<RedisSlice, RigError> {
        Ok(RedisSlice {
            url: handle.url.clone(),
            prefix: format!("t{id}:"),
        })
    }

    async fn release(&self, slice: RedisSlice) -> Result<(), RigError> {
        let url = slice.url();
        let work = async {
            let mut conn = connect(url).await.map_err(|err| err.to_string())?;
            delete_prefixed(&mut conn, &slice.prefix).await
        };
        tokio::time::timeout(RELEASE_TIMEOUT, work)
            .await
            .unwrap_or_else(|_| Err("timed out deleting keys".to_string()))
            .map_err(|text| RigError::Slice(text.into()))
    }
}

/// `addr` is `host:port`, IPv6 hosts bracketed.
fn redis_url_for(addr: &str) -> String {
    format!("redis://{addr}")
}

async fn ping(url: &str) -> Result<(), String> {
    let mut conn = connect(url).await.map_err(|err| err.to_string())?;
    redis::cmd("PING")
        .query_async::<String>(&mut conn)
        .await
        .map(|_| ())
        .map_err(|err| err.to_string())
}

/// Delete every key that starts with `prefix`: SCAN in batches, UNLINK each.
/// The prefix has no glob characters. No keys is fine.
pub(crate) async fn delete_prefixed(
    conn: &mut MultiplexedConnection,
    prefix: &str,
) -> Result<(), String> {
    let pattern = format!("{prefix}*");
    let mut cursor: u64 = 0;
    loop {
        let (next, keys): (u64, Vec<String>) = redis::cmd("SCAN")
            .arg(cursor)
            .arg("MATCH")
            .arg(&pattern)
            .arg("COUNT")
            .arg(SCAN_COUNT)
            .query_async(conn)
            .await
            .map_err(|err| format!("cannot scan keys: {err}"))?;
        if !keys.is_empty() {
            redis::cmd("UNLINK")
                .arg(&keys)
                .query_async::<()>(conn)
                .await
                .map_err(|err| format!("cannot delete keys: {err}"))?;
        }
        if next == 0 {
            return Ok(());
        }
        cursor = next;
    }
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
        let last = observed.last_summary();
        format!("{what} after {waited:?}: {last}")
    })
}

#[cfg(test)]
mod tests {
    use super::redis_url_for;

    #[test]
    fn url_has_scheme_and_keeps_ipv6_brackets() {
        assert_eq!(redis_url_for("127.0.0.1:6379"), "redis://127.0.0.1:6379");
        assert_eq!(redis_url_for("[::1]:6379"), "redis://[::1]:6379");
    }
}
