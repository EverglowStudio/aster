//! Owner-owned durable commands over an existing direct execution handle or route.
//!
//! Action handles borrow this runtime. Closing a view never stops preparation,
//! delivery, or recovery. The host drains this runtime before its execution
//! owner, route or storage, even when the original close observer was dropped.
mod actions;
mod connection;
mod delivery;
mod observe;
mod prepare;
mod worker;

use crate::{Result, UiError};
use aster_client::{
    execution::{ExecutionClient, ExecutionObservation},
    outgoing::OutgoingStore,
};
use std::sync::{Arc, OnceLock};
use tokio::sync::watch;
use weft_core::{
    peer::{RouteSession, RouteStatus},
    relay::RelayTarget,
    service::Owner,
};

pub use actions::RuntimeActions;
pub use aster_client::outgoing::{DeliveryState, OutboxEntry, OutboxPage, PayloadAvailability};

/// The bounded live observation belongs to the current connection. Direct uses
/// generation zero; routed connections use the verified RouteSession generation.
/// Execution generation remains the real owner's identity in the observation.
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
    /// None for the daemon's in-process execution binding.
    pub route: Option<RouteStatus>,
    pub target: RelayTarget,
    pub live: Option<RuntimeLive>,
    pub observation_error: Option<UiError>,
    /// The first background failure is also returned by runtime close.
    pub failure: Option<UiError>,
    pub closed: bool,
}

pub struct CommandRuntime {
    inner: Arc<worker::Inner>,
    done: crate::Completion,
    closed: OnceLock<crate::Completion>,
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
        let (inner, done) =
            worker::start(owner, connection::Connection::Routed(route), target, store)?;
        Ok(Arc::new(Self {
            inner,
            done,
            closed: OnceLock::new(),
        }))
    }

    /// Reuses the daemon Owner and execution handle; no route or replica is opened.
    pub async fn open_direct(
        owner: Arc<Owner>,
        execution: Arc<dyn aster_client::execution::ExecutionBackend>,
    ) -> Result<Arc<Self>> {
        let execution = ExecutionClient::direct(execution)?;
        let target = execution.target();
        if target.app_id != "aster" || target.node_id != owner.identity() {
            return Err(UiError::new(
                "PermissionDenied",
                "direct command owner mismatch",
            ));
        }
        execution.describe().await?;
        OutgoingStore::initialize(owner.clone())
            .await
            .map_err(UiError::write)?;
        let store = OutgoingStore::open(owner.clone(), target.workspace_id.clone()).await?;
        let (inner, done) = worker::start(
            owner,
            connection::Connection::Direct(execution),
            target,
            store,
        )?;
        Ok(Arc::new(Self {
            inner,
            done,
            closed: OnceLock::new(),
        }))
    }

    /// Observes owned completion without initiating shutdown.
    pub async fn wait(&self) -> Result<()> {
        self.done.wait().await
    }

    pub fn target(&self) -> RelayTarget {
        self.inner.target.clone()
    }

    /// This read fences live capabilities against the current route, including
    /// the interval before the route watcher has processed its next signal.
    pub fn snapshot(&self) -> RuntimeSnapshot {
        self.inner.snapshot()
    }

    fn start_close(&self) -> crate::Completion {
        self.closed
            .get_or_init(|| {
                self.inner.operations.stop();
                self.inner.stop.cancel();
                self.done.clone()
            })
            .clone()
    }

    pub async fn close(&self) -> Result<()> {
        self.start_close().wait().await
    }
}

impl Drop for CommandRuntime {
    fn drop(&mut self) {
        self.start_close();
    }
}

#[cfg(all(test, unix, not(target_os = "ios"), not(target_arch = "wasm32")))]
mod tests;

/// The route and execution process have independent generations. A delivery
/// receipt, a stale observation or a matching request number alone grants nothing.
impl RuntimeSnapshot {
    pub fn current_live(&self) -> Option<&RuntimeLive> {
        let live = self.live.as_ref()?;
        let generation = match &self.route {
            Some(route)
                if route.phase == weft_core::peer::RoutePhase::Connected
                    && route.route.is_some()
                    && route.target_node_id == self.target.node_id =>
            {
                route.generation
            }
            None => 0,
            Some(_) => return None,
        };
        (!self.closed
            && self.failure.is_none()
            && self.observation_error.is_none()
            && live.route_generation == generation
            && !live.observation.state.closed
            && live.observation.state.failure.is_none())
        .then_some(live)
    }
}

impl RuntimeLive {
    pub fn can_answer(
        &self,
        conversation: &str,
        token: &aster_codex_protocol::ServerRequestToken,
    ) -> bool {
        token.generation == self.observation.generation
            && self.observation.requests.iter().any(|request| {
                request.token == *token
                    && request.conversation_id == conversation
                    && !request.responding
            })
    }
}
