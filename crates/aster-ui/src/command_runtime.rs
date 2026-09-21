//! Library-owned durable commands over the library's existing verified route.
//!
//! Action handles borrow this runtime. Closing a view never stops preparation,
//! delivery, or recovery. The library must await runtime close before closing
//! its RouteSession or Owner, even when the original close observer was dropped.
mod actions;
mod delivery;
mod observe;
mod prepare;
mod worker;

use crate::{Result, UiError};
use aster_client::{execution::ExecutionObservation, outgoing::OutgoingStore};
use std::sync::{Arc, OnceLock};
use tokio::sync::watch;
use weft_core::{
    peer::{RouteSession, RouteStatus},
    relay::RelayTarget,
    service::Owner,
};

pub use actions::RuntimeActions;
pub use aster_client::outgoing::{DeliveryState, OutboxEntry, OutboxPage, PayloadAvailability};

/// The bounded live observation belongs only to this verified route generation.
/// It is revoked on route loss, replacement, observer failure, or runtime close.
#[derive(Clone)]
pub struct RuntimeLive {
    pub route_generation: u64,
    pub observation: ExecutionObservation,
}

/// A complete coalesced observation, not an execution state machine or receipt.
/// `sequence` wakes local outbox readers; query/page return durable command facts.
#[derive(Clone)]
pub struct RuntimeSnapshot {
    pub sequence: u64,
    pub route: RouteStatus,
    pub live: Option<RuntimeLive>,
    pub observation_error: Option<UiError>,
    /// The first background failure is also returned by runtime close.
    pub failure: Option<UiError>,
    pub closed: bool,
}

pub struct CommandRuntime {
    inner: Arc<worker::Inner>,
    done: watch::Receiver<Option<Result<()>>>,
    closed: OnceLock<watch::Receiver<Option<Result<()>>>>,
}

impl CommandRuntime {
    /// The caller supplies the same Owner used to open this RouteSession.
    /// This explicitly initializes then strictly opens that Owner's outgoing
    /// store. No route, connection, execution owner, or publisher is created.
    pub async fn open(
        owner: Arc<Owner>,
        route: Arc<RouteSession>,
        target: RelayTarget,
    ) -> Result<Arc<Self>> {
        let configuration = route.configuration();
        if target.app_id != "aster"
            || configuration.scope.app_id != target.app_id
            || configuration.scope.workspace_id != target.workspace_id
            || configuration.target_node_id != target.node_id
        {
            return Err(UiError::new(
                "PermissionDenied",
                "command runtime route target mismatch",
            ));
        }
        target
            .validate()
            .map_err(|_| UiError::new("InvalidArgument", "invalid command target"))?;
        OutgoingStore::initialize(owner.clone())
            .await
            .map_err(UiError::write)?;
        let store = OutgoingStore::open(owner.clone(), target.workspace_id.clone()).await?;
        let (inner, done) = worker::start(owner, route, target, store)?;
        Ok(Arc::new(Self {
            inner,
            done,
            closed: OnceLock::new(),
        }))
    }

    pub fn target(&self) -> RelayTarget {
        self.inner.target.clone()
    }

    /// This read fences live capabilities against the current route, including
    /// the interval before the route watcher has processed its next signal.
    pub fn snapshot(&self) -> RuntimeSnapshot {
        self.inner.snapshot()
    }

    fn start_close(&self) -> watch::Receiver<Option<Result<()>>> {
        self.closed
            .get_or_init(|| {
                self.inner.operations.stop();
                self.inner.stop.cancel();
                self.done.clone()
            })
            .clone()
    }

    pub async fn close(&self) -> Result<()> {
        worker::completion(self.start_close()).await
    }
}

impl Drop for CommandRuntime {
    fn drop(&mut self) {
        self.start_close();
    }
}

#[cfg(all(test, unix, not(target_os = "ios"), not(target_arch = "wasm32")))]
mod tests;
