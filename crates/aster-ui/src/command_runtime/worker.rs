use super::*;
use crate::{MAX_UI_OPERATIONS, commands::Operations};
use aster_client::{execution::command::CommandEnvelope, outgoing::OutboxLoad};
use aster_core::conversation::Conversations;
use std::{collections::BTreeMap, sync::Mutex, time::Duration};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};
use weft_core::{CancellationToken, client::Client, peer::RouteLease};

pub(super) const POLL_INTERVAL: Duration = Duration::from_secs(1);
pub(super) const MAX_OBSERVERS: usize = 64;

type CompletionReceiver = watch::Receiver<Option<Result<()>>>;

pub(super) struct Response {
    pub envelope: Box<CommandEnvelope>,
    pub generation: u64,
    pub _permit: OwnedSemaphorePermit,
}

pub(super) struct Inner {
    pub target: RelayTarget,
    pub route: Arc<RouteSession>,
    pub store: OutgoingStore,
    pub conversations: Conversations,
    pub local: Client,
    pub owner_stop: CancellationToken,
    pub stop: CancellationToken,
    pub operations: Arc<Operations>,
    pub state: watch::Sender<RuntimeSnapshot>,
    pub wake: Notify,
    pub observers: Arc<Semaphore>,
    pub response_slots: Arc<Semaphore>,
    pub responses: Mutex<BTreeMap<String, Response>>,
}

impl Inner {
    pub fn ensure_open(&self) -> Result<()> {
        if let Some(error) = &self.state.borrow().failure {
            return Err(error.clone());
        }
        if self.stop.is_cancelled() || self.owner_stop.is_cancelled() {
            return Err(UiError::closed());
        }
        Ok(())
    }

    pub fn current(&self, lease: &RouteLease) -> bool {
        !self.stop.is_cancelled()
            && self.route.current().is_some_and(|current| {
                current.generation == lease.generation
                    && current.kind == lease.kind
                    && current.target_node_id == self.target.node_id
            })
    }

    pub fn snapshot(&self) -> RuntimeSnapshot {
        let mut state = self.state.borrow().clone();
        state.route = self.route.status();
        if self.stop.is_cancelled()
            || self.owner_stop.is_cancelled()
            || state.live.as_ref().is_some_and(|live| {
                self.route.current().is_none_or(|lease| {
                    lease.generation != live.route_generation
                        || lease.target_node_id != self.target.node_id
                })
            })
        {
            state.live = None;
        }
        state
    }

    pub fn changed(&self) {
        self.state
            .send_modify(|state| state.sequence = state.sequence.saturating_add(1));
    }

    pub fn discard_response(&self, id: &str) {
        self.responses.lock().unwrap().remove(id);
    }

    pub fn fail(&self, error: UiError) {
        self.operations.stop();
        self.state.send_modify(|state| {
            state.failure.get_or_insert(error);
            state.live = None;
            state.sequence = state.sequence.saturating_add(1);
        });
        self.stop.cancel();
    }

    pub fn observation_error(&self, lease: &RouteLease, error: UiError) {
        if !self.current(lease) {
            return;
        }
        self.state.send_modify(|state| {
            state.live = None;
            state.observation_error = Some(error);
            state.sequence = state.sequence.saturating_add(1);
        });
        self.responses.lock().unwrap().clear();
    }
}

pub(super) fn start(
    owner: Arc<Owner>,
    route: Arc<RouteSession>,
    target: RelayTarget,
    store: OutgoingStore,
) -> Result<(Arc<Inner>, CompletionReceiver)> {
    let local = Client::direct(owner.clone());
    let conversations =
        Conversations::new(local.clone(), target.workspace_id.clone()).map_err(crate::domain)?;
    let stop = CancellationToken::new();
    let owner_stop = owner.lifetime();
    let operations = Operations::new(stop.clone(), owner_stop.clone());
    let (state, _) = watch::channel(RuntimeSnapshot {
        sequence: 0,
        route: route.status(),
        live: None,
        observation_error: None,
        failure: None,
        closed: false,
    });
    let inner = Arc::new(Inner {
        target,
        route,
        store,
        conversations,
        local,
        owner_stop,
        stop,
        operations,
        state,
        wake: Notify::new(),
        observers: Arc::new(Semaphore::new(MAX_OBSERVERS)),
        response_slots: Arc::new(Semaphore::new(MAX_UI_OPERATIONS)),
        responses: Mutex::new(BTreeMap::new()),
    });
    let worker = weft_core::spawn(Box::pin(run(inner.clone())));
    let observer = weft_core::spawn(Box::pin(observe::run(inner.clone())));
    let routes = weft_core::spawn(Box::pin(observe::routes(inner.clone())));
    let (finished, done) = watch::channel(None);
    let shared = inner.clone();
    // This supervisor owns every join. Dropping a public close future cannot
    // cancel storage work, a request, a facts write, or the final local drain.
    weft_core::spawn(async move {
        let wait_worker = async {
            let result = worker
                .wait()
                .await
                .map_err(|_| UiError::new("Internal", "command worker stopped"))
                .and_then(|value| value);
            if let Err(error) = result {
                shared.fail(error);
            }
        };
        let wait_observer = async {
            let result = observer
                .wait()
                .await
                .map_err(|_| UiError::new("Internal", "command observer stopped"))
                .and_then(|value| value);
            if let Err(error) = result {
                shared.fail(error);
            }
        };
        let wait_routes = async {
            let result = routes
                .wait()
                .await
                .map_err(|_| UiError::new("Internal", "command route observer stopped"))
                .and_then(|value| value);
            if let Err(error) = result {
                shared.fail(error);
            }
        };
        tokio::join!(wait_worker, wait_observer, wait_routes);
        if let Err(error) = shared.operations.close().await {
            shared.fail(error);
        }
        shared.responses.lock().unwrap().clear();
        if !shared.local.close().await {
            shared.fail(UiError::new(
                "Internal",
                "command preparation client did not drain",
            ));
        }
        shared.state.send_modify(|state| {
            state.closed = true;
            state.live = None;
            state.sequence = state.sequence.saturating_add(1);
        });
        let result = shared.state.borrow().failure.clone().map_or(Ok(()), Err);
        finished.send_replace(Some(result));
    });
    Ok((inner, done))
}

pub(super) async fn completion(mut done: CompletionReceiver) -> Result<()> {
    loop {
        if let Some(result) = done.borrow_and_update().clone() {
            return result;
        }
        done.changed()
            .await
            .map_err(|_| UiError::new("Internal", "command runtime drain ended"))?;
    }
}

async fn run(inner: Arc<Inner>) -> Result<()> {
    loop {
        responses(&inner).await?;
        let mut after = 0;
        loop {
            if inner.stop.is_cancelled() {
                return Ok(());
            }
            let page = inner
                .store
                .pending_page(after, aster_client::execution::command::MAX_PAGE)
                .await?;
            for entry in page.entries {
                if inner.stop.is_cancelled() {
                    return Ok(());
                }
                // Live responses do not wait behind an arbitrarily large
                // persisted history. They share this single delivery worker.
                responses(&inner).await?;
                if entry.target != inner.target {
                    continue;
                }
                if entry.withdraw_requested {
                    inner.discard_response(&entry.command_id);
                } else if entry.payload == PayloadAvailability::Preparing
                    && let OutboxLoad::Preparing(preparation) =
                        inner.store.load(&entry.command_id).await?
                {
                    prepare::finish(&inner, entry.command_id.clone(), preparation).await?;
                }
                if let Some(lease) = inner.route.current() {
                    delivery::drive(&inner, &lease, &entry.command_id).await?;
                }
            }
            if !page.has_more {
                break;
            }
            if page.through <= after {
                return Err(UiError::new("Internal", "outgoing page did not advance"));
            }
            after = page.through;
        }
        tokio::select! {
            _ = inner.stop.cancelled() => return Ok(()),
            _ = inner.wake.notified() => {},
            _ = weft_core::sleep(POLL_INTERVAL) => {},
        }
    }
}

async fn responses(inner: &Inner) -> Result<()> {
    let ids: Vec<_> = inner.responses.lock().unwrap().keys().cloned().collect();
    for id in ids {
        if inner.stop.is_cancelled() {
            return Ok(());
        }
        if let Some(lease) = inner.route.current() {
            delivery::drive(inner, &lease, &id).await?;
        } else {
            inner.discard_response(&id);
        }
    }
    Ok(())
}
