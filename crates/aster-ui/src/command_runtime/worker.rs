use super::*;
use crate::{MAX_UI_OPERATIONS, commands::Operations};
use aster_client::{execution::command::CommandEnvelope, outgoing::OutboxLoad};
use aster_core::conversation::Conversations;
use std::{collections::BTreeMap, sync::Mutex, time::Duration};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};
use weft_core::{CancellationToken, client::Client};

pub(super) const POLL_INTERVAL: Duration = Duration::from_secs(1);
pub(super) const MAX_OBSERVERS: usize = 64;

pub(super) struct Response {
    pub envelope: Box<CommandEnvelope>,
    pub generation: u64,
    pub _permit: OwnedSemaphorePermit,
}

pub(super) struct Inner {
    pub target: RelayTarget,
    pub connection: connection::Connection,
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

    pub fn current(&self, lease: &connection::Lease) -> bool {
        !self.stop.is_cancelled()
            && !self.owner_stop.is_cancelled()
            && self
                .connection
                .current()
                .is_some_and(|current| current.same(lease))
    }

    pub fn snapshot(&self) -> RuntimeSnapshot {
        let mut state = self.state.borrow().clone();
        state.route = self.connection.status();
        if self.stop.is_cancelled()
            || self.owner_stop.is_cancelled()
            || state.live.as_ref().is_some_and(|live| {
                self.connection
                    .current()
                    .is_none_or(|lease| lease.generation() != live.route_generation)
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

    pub fn observation_error(&self, lease: &connection::Lease, error: UiError) {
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
    connection: connection::Connection,
    target: RelayTarget,
    store: OutgoingStore,
) -> Result<(Arc<Inner>, crate::Completion)> {
    let local = Client::direct(owner.clone());
    let conversations =
        Conversations::new(local.clone(), target.workspace_id.clone()).map_err(crate::domain)?;
    let stop = CancellationToken::new();
    let owner_stop = owner.lifetime();
    let operations = Operations::new(stop.clone(), owner_stop.clone());
    let (state, _) = watch::channel(RuntimeSnapshot {
        sequence: 0,
        route: connection.status(),
        target: target.clone(),
        live: None,
        observation_error: None,
        failure: None,
        closed: false,
    });
    let inner = Arc::new(Inner {
        target,
        connection,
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
    let shared = inner.clone();
    // This supervisor owns every join. Dropping a public close future cannot
    // cancel storage work, a request, a facts write, or the final local drain.
    let done = crate::Completion::spawn(
        inner.stop.clone(),
        async move {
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
            let business = shared.state.borrow().failure.clone().map_or(Ok(()), Err);
            let mut cleanup = shared.operations.close().await;
            shared.responses.lock().unwrap().clear();
            if !shared.local.close().await && cleanup.is_ok() {
                cleanup = Err(UiError::new(
                    "Internal",
                    "command preparation client did not drain",
                ));
            }
            let result =
                weft_core::task::Outcome { business, cleanup }.into_result(|business, cleanup| {
                    UiError::new(
                        &business.code,
                        format!("{}; cleanup failed ({})", business.message, cleanup.code),
                    )
                });
            if let Err(error) = &result {
                shared.fail(error.clone());
            }
            shared.state.send_modify(|state| {
                state.closed = true;
                state.live = None;
                state.sequence = state.sequence.saturating_add(1);
            });
            result
        },
        crate::task_lost,
    );
    Ok((inner, done))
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
                if let Some(lease) = inner.connection.current() {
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
        if let Some(lease) = inner.connection.current() {
            delivery::drive(inner, &lease, &id).await?;
        } else {
            inner.discard_response(&id);
        }
    }
    Ok(())
}
