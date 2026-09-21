//! One configured execution publisher; durable facts and short-lived capabilities.
mod entities;
mod responses;
mod service;
mod store;

use crate::{CloudExecutionConfig, Result, control::wait, unavailable};
use aster_client::execution::{
    command::*,
    facts::{PUBLISHER_HEADER, validate_publisher_token},
    *,
};
use aster_codex::Generation;
use responses::{PendingResponse, QueuedResponse, ResponseRequest};
use std::collections::BTreeMap;
use std::{sync::Arc, time::Duration};
use store::{Head, Repository, stale};
use tokio::{
    sync::{Semaphore, mpsc, oneshot, watch},
    time::Instant,
};
use weft_core::{CancellationToken, ConnectError, relay::RelayTarget, service::Owner};

const PUBLISHER_TTL: Duration = Duration::from_secs(30);
const QUEUE_CAPACITY: usize = 4;

enum Operation {
    Acquire(
        u64,
        Generation,
        CancellationToken,
        mpsc::Sender<u64>,
        oneshot::Sender<Result<PublisherLease>>,
    ),
    Cursor(
        PublisherLease,
        oneshot::Sender<Result<Option<ReceiptCursor>>>,
    ),
    Publish(
        PublisherLease,
        Option<ReceiptCursor>,
        ReceiptChanges,
        Vec<OwnerDelivery>,
        oneshot::Sender<Result<Option<ReceiptCursor>>>,
    ),
    Live(
        PublisherLease,
        ExecutionObservation,
        oneshot::Sender<Result<()>>,
    ),
    Query(String, oneshot::Sender<Result<Option<OwnerFact>>>),
    Page(u64, u32, oneshot::Sender<Result<OwnerFactsPage>>),
    Snapshot(oneshot::Sender<Result<FactsSnapshot>>),
    Respond(Box<ResponseRequest>),
    TakeResponse(
        PublisherLease,
        u64,
        oneshot::Sender<Result<Option<QueuedResponse>>>,
    ),
    Complete(
        PublisherLease,
        u64,
        Result<CommandReceipt>,
        oneshot::Sender<Result<()>>,
    ),
}

#[derive(Clone)]
pub(crate) struct Facts {
    target: RelayTarget,
    publisher: blake3::Hash,
    sender: mpsc::Sender<Operation>,
    responses: Arc<Semaphore>,
    stop: CancellationToken,
    signals: watch::Receiver<Result<FactsSignal>>,
    pub done: watch::Receiver<Option<Result<()>>>,
}
impl Facts {
    pub fn target(workspace: &str, config: &CloudExecutionConfig) -> Result<RelayTarget> {
        let target = RelayTarget {
            app_id: "aster".into(),
            workspace_id: workspace.into(),
            node_id: config.execution_node_id.clone(),
        };
        wire::scope(&target)?;
        Ok(target)
    }
    pub async fn initialize(owner: Arc<Owner>, target: RelayTarget) -> Result<()> {
        Repository::initialize(owner, target).await
    }
    pub async fn start(
        owner: Arc<Owner>,
        target: RelayTarget,
        token: String,
        server_generation: String,
    ) -> Result<Self> {
        validate_publisher_token(&token)?;
        let repository = Repository::open(owner, target.clone()).await?;
        let head = repository.head().await?;
        let (sender, receiver) = mpsc::channel(QUEUE_CAPACITY);
        let (signals, observation) = watch::channel(Ok(FactsSignal {
            revision: head.revision,
            live_revision: 0,
        }));
        let (finished, done) = watch::channel(None);
        let stop = CancellationToken::new();
        let worker = Worker {
            repository,
            target: target.clone(),
            active: None,
            server_generation,
            next_lease: 0,
            live_revision: 0,
            signals,
        };
        let cancellation = stop.clone();
        tokio::spawn(async move {
            finished.send_replace(Some(worker.run(receiver, cancellation).await));
        });
        Ok(Self {
            target,
            publisher: blake3::hash(token.as_bytes()),
            sender,
            responses: Arc::new(Semaphore::new(QUEUE_CAPACITY)),
            stop,
            signals: observation,
            done,
        })
    }
    async fn request<T>(
        &self,
        make: impl FnOnce(oneshot::Sender<Result<T>>) -> Operation,
    ) -> Result<T> {
        if self.stop.is_cancelled() {
            return Err(unavailable("execution facts are closed"));
        }
        let (reply, response) = oneshot::channel();
        self.sender
            .try_send(make(reply))
            .map_err(|error| match error {
                mpsc::error::TrySendError::Full(_) => capacity(),
                mpsc::error::TrySendError::Closed(_) => unavailable("execution facts are closed"),
            })?;
        response
            .await
            .map_err(|_| unavailable("execution facts worker stopped"))?
    }
    pub async fn close(&self) -> Result<()> {
        self.stop.cancel();
        wait(self.done.clone()).await
    }
}

struct Active {
    lease: PublisherLease,
    cancelled: CancellationToken,
    deadline: Instant,
    observation: Option<ExecutionObservation>,
    fingerprint: Option<blake3::Hash>,
    responses: mpsc::Sender<u64>,
    pending: BTreeMap<u64, PendingResponse>,
    next_response: u64,
}
struct Worker {
    repository: Repository,
    target: RelayTarget,
    active: Option<Active>,
    server_generation: String,
    next_lease: u64,
    live_revision: u64,
    signals: watch::Sender<Result<FactsSignal>>,
}
impl Worker {
    async fn run(
        mut self,
        mut receiver: mpsc::Receiver<Operation>,
        stop: CancellationToken,
    ) -> Result<()> {
        let mut interval = tokio::time::interval(Duration::from_secs(1));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut result = loop {
            let disconnected = self.active.as_ref().map(|active| active.cancelled.clone());
            tokio::select! { biased;
                _ = stop.cancelled() => break Ok(()),
                _ = async {
                    match disconnected {
                        Some(cancelled) => cancelled.cancelled().await,
                        None => futures::future::pending().await,
                    }
                } => self.clear(),
                operation = receiver.recv() => match operation {
                    Some(operation) => if let Err(error) = self.execute(operation).await { break Err(error); },
                    None => break Ok(()),
                },
                _ = interval.tick() => if let Err(error) = self.refresh().await { break Err(error); },
            }
        };
        receiver.close();
        self.clear_responses(unavailable("execution facts are closing"));
        // Accepted SQL is owned by this worker, not by the HTTP observer.
        while let Some(operation) = receiver.recv().await {
            if let Operation::Respond(request) = operation {
                request.reject(unavailable("execution facts are closing"));
            } else if result.is_ok() {
                result = self.execute(operation).await;
            } else {
                reject(operation);
            }
        }
        self.clear();
        let _ = self.signals.send_replace(Err(result
            .clone()
            .err()
            .unwrap_or_else(|| unavailable("execution facts are closed"))));
        result
    }
    fn clear(&mut self) {
        self.clear_responses(unavailable(
            "execution publisher ended before response completion",
        ));
        if let Some(active) = self.active.take() {
            active.cancelled.cancel();
            self.live_revision = self.live_revision.saturating_add(1);
        }
    }
    async fn refresh(&mut self) -> Result<Head> {
        self.prune_responses();
        let head = self.repository.head().await?;
        if self.active.as_ref().is_some_and(|active| {
            active.cancelled.is_cancelled()
                || active.deadline <= Instant::now()
                || active.lease.token != head.token
        }) {
            self.clear();
        }
        self.signal(head.revision);
        Ok(head)
    }
    fn signal(&self, revision: u64) {
        let next = FactsSignal {
            revision,
            live_revision: self.live_revision,
        };
        self.signals.send_if_modified(|value| {
            if value.as_ref().is_ok_and(|old| old == &next) {
                false
            } else {
                *value = Ok(next);
                true
            }
        });
    }
    async fn current(&mut self, lease: &PublisherLease) -> Result<Head> {
        let head = self.refresh().await?;
        let active = self.active.as_ref().ok_or_else(stale)?;
        if active.lease.token != lease.token
            || active.lease.incarnation_revision != lease.incarnation_revision
            || active.lease.generation != lease.generation
        {
            return Err(stale());
        }
        Ok(head)
    }
    async fn execute(&mut self, operation: Operation) -> Result<()> {
        match operation {
            Operation::Acquire(incarnation_revision, generation, cancelled, responses, reply) => {
                let result = async {
                    self.next_lease = self.next_lease.checked_add(1).ok_or_else(capacity)?;
                    let mut lease = PublisherLease {
                        token: format!("{}-{}", self.server_generation, self.next_lease),
                        incarnation_revision,
                        generation,
                        source_cursor: None,
                    };
                    let head = self.repository.acquire(lease.clone()).await?;
                    self.clear();
                    lease.source_cursor = head.cursor;
                    self.active = Some(Active {
                        lease: lease.clone(),
                        cancelled,
                        deadline: Instant::now() + PUBLISHER_TTL,
                        observation: None,
                        fingerprint: None,
                        responses,
                        pending: BTreeMap::new(),
                        next_response: 0,
                    });
                    self.live_revision = self.live_revision.saturating_add(1);
                    self.signal(head.revision);
                    Ok(lease)
                }
                .await;
                respond(reply, result)
            }
            Operation::Cursor(lease, reply) => {
                let result = async {
                    let head = self.current(&lease).await?;
                    self.active.as_mut().ok_or_else(stale)?.deadline =
                        Instant::now() + PUBLISHER_TTL;
                    Ok(head.cursor)
                }
                .await;
                respond(reply, result)
            }
            Operation::Publish(lease, after, page, deliveries, reply) => {
                let result = async {
                    self.current(&lease).await?;
                    let head = self
                        .repository
                        .publish(lease, after, page, deliveries)
                        .await?;
                    self.signal(head.revision);
                    Ok(head.cursor)
                }
                .await;
                respond(reply, result)
            }
            Operation::Live(lease, observation, reply) => {
                let result = self.live(lease, observation).await;
                respond(reply, result)
            }
            Operation::Query(command_id, reply) => {
                respond(reply, self.repository.query(command_id).await)
            }
            Operation::Page(after, limit, reply) => {
                respond(reply, self.repository.page(after, limit).await)
            }
            Operation::Snapshot(reply) => {
                let result = async {
                    let head = self.refresh().await?;
                    Ok(FactsSnapshot {
                        revision: head.revision,
                        source_cursor: head.cursor,
                        live: self
                            .active
                            .as_ref()
                            .and_then(|active| active.observation.clone()),
                    })
                }
                .await;
                respond(reply, result)
            }
            Operation::Respond(request) => self.queue_response(*request).await,
            Operation::TakeResponse(lease, delivery_id, reply) => {
                let result = self.take_response(lease, delivery_id).await;
                respond(reply, result)
            }
            Operation::Complete(lease, delivery_id, result, reply) => {
                let result = self.complete_response(lease, delivery_id, result).await;
                respond(reply, result)
            }
        }
    }
    async fn live(
        &mut self,
        lease: PublisherLease,
        observation: ExecutionObservation,
    ) -> Result<()> {
        let head = self.current(&lease).await?;
        if observation.incarnation_revision != lease.incarnation_revision
            || observation.generation != lease.generation
        {
            return Err(stale());
        }
        let fingerprint = observation_fingerprint(&observation)?;
        let closed = observation.state.closed || observation.state.failure.is_some();
        let active = self.active.as_mut().ok_or_else(stale)?;
        if let Some(previous) = &active.observation {
            if observation.state.revision < previous.state.revision
                || (previous.state.closed && !observation.state.closed)
            {
                return Err(stale());
            }
            // A terminal read can retain the last confirmed revision on storage
            // failure. Only that real close transition may change at equal revision.
            if observation.state.revision == previous.state.revision
                && observation.state.closed == previous.state.closed
                && active.fingerprint != Some(fingerprint)
            {
                return Err(conflict());
            }
        }
        if active.fingerprint != Some(fingerprint) {
            active.observation = Some(observation);
            active.fingerprint = Some(fingerprint);
            self.live_revision = self.live_revision.saturating_add(1);
            self.signal(head.revision);
        }
        if closed {
            self.clear_responses(unavailable("execution owner is closed"));
        }
        Ok(())
    }
}
pub(crate) fn observation_fingerprint(value: &ExecutionObservation) -> Result<blake3::Hash> {
    let value = wire::encode_observation(value.clone())?;
    let mut digest = blake3::Hasher::new();
    serde_json::to_writer(&mut digest, &value).map_err(|_| invalid("observation encoding"))?;
    Ok(digest.finalize())
}
fn respond<T>(reply: oneshot::Sender<Result<T>>, result: Result<T>) -> Result<()> {
    let failure = result
        .as_ref()
        .err()
        .filter(|error| {
            matches!(
                error.code,
                weft_core::ErrorCode::Internal
                    | weft_core::ErrorCode::Unavailable
                    | weft_core::ErrorCode::DataLoss
            )
        })
        .cloned();
    let _ = reply.send(result);
    failure.map_or(Ok(()), Err)
}
fn reject(operation: Operation) {
    let error = unavailable("execution facts worker stopped");
    match operation {
        Operation::Acquire(_, _, _, _, reply) => {
            let _ = reply.send(Err(error));
        }
        Operation::Cursor(_, reply) | Operation::Publish(_, _, _, _, reply) => {
            let _ = reply.send(Err(error));
        }
        Operation::Live(_, _, reply) | Operation::Complete(_, _, _, reply) => {
            let _ = reply.send(Err(error));
        }
        Operation::Query(_, reply) => {
            let _ = reply.send(Err(error));
        }
        Operation::Page(_, _, reply) => {
            let _ = reply.send(Err(error));
        }
        Operation::Snapshot(reply) => {
            let _ = reply.send(Err(error));
        }
        Operation::Respond(request) => request.reject(error),
        Operation::TakeResponse(_, _, reply) => {
            let _ = reply.send(Err(error));
        }
    }
}

#[cfg(test)]
mod tests;
