//! The [`Component`] trait and its start context.

use std::future::Future;
use std::time::Duration;

use crate::{ComponentKey, RigError, SliceId};

/// How a component instance is shared between tests.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Scope {
    /// One running container reused by many tests.
    Shared,
    /// A new container for each acquire.
    Fresh,
}

/// Context handed to [`Component::start`].
#[derive(Debug)]
pub struct StartContext {
    scope: Scope,
    key: ComponentKey,
    start_timeout: Duration,
}

impl StartContext {
    pub(crate) fn new(scope: Scope, key: ComponentKey, start_timeout: Duration) -> Self {
        Self {
            scope,
            key,
            start_timeout,
        }
    }

    /// Scope this component is being acquired with.
    #[must_use]
    pub fn scope(&self) -> Scope {
        self.scope
    }

    /// Key of the component being started.
    #[must_use]
    pub fn key(&self) -> ComponentKey {
        self.key
    }

    /// Maximum time to wait for the container to become ready.
    #[must_use]
    pub fn start_timeout(&self) -> Duration {
        self.start_timeout
    }
}

/// A tool that can run in a container and hand out per-test slices.
///
/// Impls written with plain `async fn` that never await hit
/// `clippy::unused_async_trait_impl` under pedantic. Add a local allow, or
/// return `impl Future` directly.
pub trait Component: Send + Sync + 'static {
    /// Cheap, cloneable description of a running component (ports, urls).
    type Handle: Clone + Send + Sync + 'static;
    /// Per-test isolated part of a component (database, topic, prefix).
    type Slice: Send + Sync + 'static;

    /// Stable identity of this configuration.
    fn key(&self) -> ComponentKey;

    /// Start the component and return its handle.
    ///
    /// Called on every acquire. For `Shared`, `ctx.run` (coming in a later
    /// PR) finds the already running container instead of starting a new one.
    /// Do one-time setup with image exec hooks, not in `start`. Call
    /// `ctx.run` at most once.
    fn start(
        &self,
        ctx: &mut StartContext,
    ) -> impl Future<Output = Result<Self::Handle, RigError>> + Send;

    /// Create an isolated slice for one test.
    fn slice(
        &self,
        handle: &Self::Handle,
        id: &SliceId,
    ) -> impl Future<Output = Result<Self::Slice, RigError>> + Send;

    /// Clean up a slice. Default does nothing.
    fn release(&self, _slice: Self::Slice) -> impl Future<Output = Result<(), RigError>> + Send {
        async { Ok(()) }
    }
}
