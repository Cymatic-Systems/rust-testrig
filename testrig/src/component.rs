//! The [`Component`] trait and its start context.

use std::any::Any;
use std::future::Future;
use std::io::Write;
use std::time::Duration;

use crate::{ComponentKey, RigError, Running, SliceId};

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
/// When dropped during a panic, reports the leased container.
#[derive(Debug, Default)]
pub(crate) struct Guard {
    pub(crate) fresh: Option<Box<dyn Any + Send + Sync>>,
    pub(crate) running: Option<(Scope, Running)>,
    /// `TESTRIG_KEEP=on-failure`: leave a `Fresh` container after a panic.
    pub(crate) keep_on_failure: bool,
}

impl Drop for Guard {
    fn drop(&mut self) {
        let panicking = std::thread::panicking();
        // Build one string and write it before the container drops: holding
        // the stderr lock across the container's async drop could deadlock
        // with the log output of its drop worker. Not eprintln!: it panics on
        // write errors other than a closed stderr (EPIPE), and a panic in drop
        // while unwinding aborts. Writing to io::stderr bypasses libtest's
        // output capture, so under `cargo test` it prints at once.
        if panicking && let Some((scope, running)) = &self.running {
            let mut text = running.panic_report(*scope);
            if self.keep_on_failure && self.fresh.is_some() {
                let id = running.id();
                text = format!(
                    "{text}  kept (TESTRIG_KEEP=on-failure): docker exec -it {id} sh\n  remove: docker rm -f {id}\n"
                );
            }
            let _ = std::io::stderr().write_all(text.as_bytes());
        }
        let Some(container) = self.fresh.take() else {
            return;
        };
        if panicking && self.keep_on_failure {
            std::mem::forget(container);
        } else if tokio::runtime::Handle::try_current().is_err() {
            // Removing a container on drop needs a tokio runtime. Without one,
            // leak the container (reaped by a later run) instead of panicking.
            tracing::warn!("Fresh container dropped outside a tokio runtime; leaving it running");
            std::mem::forget(container);
        }
    }
}

impl StartContext {
    pub(crate) fn new(
        scope: Scope,
        key: ComponentKey,
        start_timeout: Duration,
        keep_on_failure: bool,
    ) -> Self {
        Self {
            scope,
            key,
            start_timeout,
            run_called: false,
            guard: Guard {
                fresh: None,
                running: None,
                keep_on_failure,
            },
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
    /// instead of starting a new one. `start` runs on every acquire,
    /// so one-time setup in it must be idempotent (a fast-path check plus a
    /// lock); image exec hooks are another option. Call `ctx.run` at most once.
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

#[cfg(test)]
mod tests {
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    use super::*;

    struct DropFlag(Arc<AtomicBool>);

    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    fn guard(flag: &Arc<AtomicBool>, keep: bool) -> Guard {
        Guard {
            fresh: Some(Box::new(DropFlag(flag.clone()))),
            running: Some((Scope::Fresh, Running::for_test())),
            keep_on_failure: keep,
        }
    }

    /// Drop a guard (while panicking or not, in a runtime or not); returns
    /// whether the container was dropped, not forgotten.
    fn container_dropped(keep: bool, panic: bool, runtime: bool) -> bool {
        let flag = Arc::new(AtomicBool::new(false));
        let guard = guard(&flag, keep);
        let work = move || {
            if panic {
                let _ = catch_unwind(AssertUnwindSafe(move || {
                    let _guard = guard;
                    panic!("test panic");
                }));
            } else {
                drop(guard);
            }
        };
        if runtime {
            let rt = tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap();
            rt.block_on(async { work() });
        } else {
            work();
        }
        flag.load(Ordering::SeqCst)
    }

    #[test]
    fn panic_with_keep_leaves_container() {
        assert!(!container_dropped(true, true, true));
    }

    #[test]
    fn panic_without_keep_drops_container() {
        assert!(container_dropped(false, true, true));
    }

    #[test]
    fn keep_is_ignored_without_panic() {
        assert!(container_dropped(true, false, true));
    }

    #[test]
    fn no_runtime_leaves_container() {
        assert!(!container_dropped(false, false, false));
    }
}
