//! The [`Component`] trait and its start context.

use std::any::Any;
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
    pub(crate) run_called: bool,
    pub(crate) guard: Guard,
}

/// Owns what must stay alive as long as the lease: for `Fresh`, the container.
#[derive(Debug, Default)]
pub(crate) struct Guard {
    pub(crate) fresh: Option<Box<dyn Any + Send + Sync>>,
}

impl Drop for Guard {
    fn drop(&mut self) {
        // Removing a container on drop needs a tokio runtime. Without one,
        // leak the container (reaped by a later run) instead of panicking.
        if let Some(container) = self.fresh.take()
            && tokio::runtime::Handle::try_current().is_err()
        {
            tracing::warn!("Fresh container dropped outside a tokio runtime; leaving it running");
            std::mem::forget(container);
        }
    }
}

impl StartContext {
    pub(crate) fn new(scope: Scope, key: ComponentKey, start_timeout: Duration) -> Self {
        Self {
            scope,
            key,
            start_timeout,
            run_called: false,
            guard: Guard::default(),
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
    /// Called on every acquire. Build a container request, pass it to
    /// [`StartContext::run`] and turn the returned [`Running`](crate::Running)
    /// into a handle. For `Shared`, `run` finds the already running container
    /// instead of starting a new one. Do one-time setup with image exec
    /// hooks, not in `start`. Call `ctx.run` at most once.
    ///
    /// ```ignore
    /// async fn start(&self, ctx: &mut StartContext) -> Result<Self::Handle, RigError> {
    ///     let image = GenericImage::new("redis", "7")
    ///         .with_exposed_port(6379.tcp())
    ///         .with_wait_for(WaitFor::message_on_stdout("Ready to accept connections"));
    ///     let running = ctx.run(image).await?;
    ///     Ok(running.address(6379)?)
    /// }
    /// ```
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
