//! Acquire a component and get a lease on a per-test slice.

use std::ops::Deref;

use tracing::Instrument;
use tracing::info_span;

use crate::component::{Component, Guard, Scope, StartContext};
use crate::{RigError, SliceId, config};

/// Acquire a slice of a component with [`Scope::Shared`].
///
/// Calls `start` every time with `Scope::Shared`. The component's `start`
/// reuses the running container for the same key (via `ctx.run`, added in
/// the adapter). Each call gets its own slice with a distinct [`SliceId`].
/// The returned [`Lease`] derefs to the slice.
///
/// The start timeout (`TESTRIG_START_TIMEOUT`, default 120s) is passed to
/// `start` via [`StartContext`]; acquire itself does not enforce it.
///
/// # Errors
///
/// Returns the error from `start` or `slice`, or [`RigError::Config`] if
/// `TESTRIG_START_TIMEOUT` or `TESTRIG_KEEP` is invalid.
pub async fn acquire<C: Component>(component: C) -> Result<Lease<C>, RigError> {
    Box::pin(acquire_in(component, Scope::Shared)).await
}

/// Acquire a slice of a component with [`Scope::Fresh`].
///
/// The component gets its own container, not shared with other tests. It is
/// removed when the [`Lease`] drops. Drop the lease inside a tokio runtime;
/// outside one the container is leaked, not removed.
///
/// The start timeout (`TESTRIG_START_TIMEOUT`, default 120s) is passed to
/// `start` via [`StartContext`]; acquire itself does not enforce it.
///
/// # Errors
///
/// Same as [`acquire`].
pub async fn acquire_fresh<C: Component>(component: C) -> Result<Lease<C>, RigError> {
    Box::pin(acquire_in(component, Scope::Fresh)).await
}

async fn acquire_in<C: Component>(component: C, scope: Scope) -> Result<Lease<C>, RigError> {
    let key = component.key();
    let mut ctx = StartContext::new(
        scope,
        key,
        config::start_timeout()?,
        config::keep_on_failure()?,
    );
    let handle = component
        .start(&mut ctx)
        .instrument(info_span!("testrig.start", %key, ?scope))
        .await?;
    let id = SliceId::random();
    let slice = component
        .slice(&handle, &id)
        .instrument(info_span!("testrig.slice", %key, %id))
        .await?;
    Ok(Lease {
        component,
        handle,
        id,
        slice,
        _guard: ctx.guard,
    })
}

/// A test's hold on one slice of a component.
///
/// If the thread is panicking when the lease drops, stderr gets the leased
/// container's scope, id, image, ports and a `docker logs` command. With
/// `TESTRIG_KEEP=on-failure` a `Fresh` container is then also left running,
/// with `docker exec` and `docker rm -f` hints printed. Only a panic counts:
/// a test that returns `Err` is not kept. `Shared` containers are never
/// removed by this. Kept containers are reaped by another
/// session once it was created over an hour ago. Within the same
/// `NEXTEST_RUN_ID` they are never reaped.
///
/// Derefs to the slice. Dropping a lease does not call `release`. Dropping a
/// lease for a `Fresh` container removes it, which needs a tokio runtime;
/// outside one the container is leaked, not removed.
/// [`Lease::release`] is the only way to run a component's slice cleanup
/// early. It is optional because slices die with their container.
pub struct Lease<C: Component> {
    component: C,
    handle: C::Handle,
    id: SliceId,
    slice: C::Slice,
    // Last field: the slice drops before the container does.
    _guard: Guard,
}

impl<C: Component> Lease<C> {
    /// Id of this lease's slice.
    #[must_use]
    pub fn id(&self) -> &SliceId {
        &self.id
    }

    /// Handle of the running component.
    #[must_use]
    pub fn handle(&self) -> &C::Handle {
        &self.handle
    }

    /// Clean up the slice by calling [`Component::release`].
    ///
    /// # Errors
    ///
    /// Returns the error from [`Component::release`].
    pub async fn release(self) -> Result<(), RigError> {
        let Self {
            component,
            id,
            slice,
            ..
        } = self;
        let key = component.key();
        component
            .release(slice)
            .instrument(info_span!("testrig.release", %key, %id))
            .await
    }
}

impl<C: Component> Deref for Lease<C> {
    type Target = C::Slice;

    fn deref(&self) -> &C::Slice {
        &self.slice
    }
}
