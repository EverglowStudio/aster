use std::{collections::HashSet, time::Duration};

use aster_codex::{Codex, Events, ServerRequestToken};
use aster_core::{
    conversation::{ConversationError, Conversations},
    publisher::ProjectRepository,
};
use futures::{FutureExt, StreamExt, future::BoxFuture, stream::FuturesUnordered};
use tokio::sync::{mpsc, oneshot, watch};
use tokio_util::sync::CancellationToken;
use weft_core::{ConnectError, ErrorCode, relay::RelayCommand};

use super::dispatch::Completion;
use super::events::AppendBatch;
use super::{ExecutionCloseReport, ExecutionObservation, ExecutionState, PendingRequest, closed};
use crate::{command::*, persistence::Repository};

pub(super) enum Operation {
    Accept(
        Box<CommandEnvelope>,
        oneshot::Sender<Result<CommandReceipt>>,
    ),
    Withdraw(RelayCommand, oneshot::Sender<Result<Withdrawal>>),
    Requests(oneshot::Sender<Result<Vec<PendingRequest>>>),
    Observation(oneshot::Sender<Result<ExecutionObservation>>),
    Reconcile(String, oneshot::Sender<Result<()>>),
}
impl Operation {
    fn reject(self) {
        match self {
            Self::Accept(_, reply) => {
                let _ = reply.send(Err(closed()));
            }
            Self::Withdraw(_, reply) => {
                let _ = reply.send(Err(closed()));
            }
            Self::Requests(reply) => {
                let _ = reply.send(Err(closed()));
            }
            Self::Observation(reply) => {
                let _ = reply.send(Err(closed()));
            }
            Self::Reconcile(_, reply) => {
                let _ = reply.send(Err(closed()));
            }
        }
    }
}

pub(super) struct LiveRequest {
    pub view: PendingRequest,
    pub bytes: usize,
    pub response_command: Option<String>,
    pub resolved: bool,
}

// Async operations borrow this single owner exclusively across await. Its
// owned RPC futures are Send without requiring shared concurrent access.
pub(super) struct Worker {
    pub repository: Repository,
    pub projects: ProjectRepository,
    pub conversations: Conversations,
    pub codex: Codex,
    pub events: Events,
    pub(super) append_batch: Option<AppendBatch>,
    operations: mpsc::Receiver<Operation>,
    state: watch::Sender<ExecutionState>,
    cancellation: CancellationToken,
    pub calls: FuturesUnordered<BoxFuture<'static, Completion>>,
    pub reconciling: HashSet<String>,
    pub requests: Vec<LiveRequest>,
    pub cursor: u64,
    pub stopping: bool,
    incarnation_revision: u64,
    confirmed_revision: u64,
    pub terminal_observation: watch::Sender<Option<ExecutionObservation>>,
}

impl Worker {
    pub fn new(
        repository: Repository,
        projects: ProjectRepository,
        conversations: Conversations,
        adapter: (Codex, Events),
        operations: mpsc::Receiver<Operation>,
        state: watch::Sender<ExecutionState>,
        cancellation: CancellationToken,
    ) -> Self {
        let (codex, events) = adapter;
        let incarnation_revision = state.borrow().revision;
        let (terminal_observation, _) = watch::channel(None);
        Self {
            repository,
            projects,
            conversations,
            codex,
            events,
            append_batch: None,
            operations,
            state,
            cancellation,
            calls: FuturesUnordered::new(),
            reconciling: HashSet::new(),
            requests: Vec::new(),
            cursor: 0,
            stopping: false,
            incarnation_revision,
            confirmed_revision: incarnation_revision,
            terminal_observation,
        }
    }
    pub async fn run(&mut self) -> Result<()> {
        self.publish_pending().await?;
        let owner = self.repository.owner.clone();
        let lifetime = owner.lifetime();
        let mut ticks = tokio::time::interval(Duration::from_millis(100));
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            if self.cancellation.is_cancelled() {
                return Ok(());
            }
            if lifetime.is_cancelled() {
                return Err(closed());
            }
            let batching = self.append_batch.is_some();
            tokio::select! {
                _ = self.cancellation.cancelled() => return Ok(()),
                _ = lifetime.cancelled() => return Err(closed()),
                operation = self.operations.recv() => match operation {
                    Some(operation) => {
                        self.flush_appends().await?;
                        self.operation(operation).await?;
                    },
                    None => return Ok(()),
                },
                event = async {
                    if batching {
                        // recv is cancellation-safe. Poll once, without waiting
                        // to fill a batch or introducing another raw event queue.
                        self.events.recv().now_or_never()
                    } else {
                        Some(self.events.recv().await)
                    }
                } => match event {
                    Some(Some(event)) => self.event(event).await?,
                    Some(None) => {
                        self.flush_appends().await?;
                        return Err(ConnectError::unavailable("execution adapter stopped"));
                    },
                    None => self.flush_appends().await?,
                },
                Some(completion) = self.calls.next(), if !self.calls.is_empty() => {
                    self.flush_appends().await?;
                    self.complete(completion).await?;
                },
                _ = ticks.tick() => {
                    self.flush_appends().await?;
                    self.schedule().await?;
                },
            }
            if self.append_batch.is_none() {
                self.signal().await?;
            }
        }
    }
    async fn operation(&mut self, operation: Operation) -> Result<()> {
        match operation {
            Operation::Accept(envelope, reply) => {
                let result = self.accept(*envelope).await;
                let fatal = fatal_result(&result);
                let _ = reply.send(result);
                if let Some(error) = fatal {
                    return Err(error);
                }
            }
            Operation::Withdraw(identity, reply) => {
                let result = self.repository.withdraw(identity).await;
                let fatal = fatal_result(&result);
                let _ = reply.send(result);
                if let Some(error) = fatal {
                    return Err(error);
                }
            }
            Operation::Requests(reply) => {
                let _ = reply.send(Ok(self
                    .requests
                    .iter()
                    .filter(|r| !r.resolved)
                    .map(|r| r.view.clone())
                    .collect()));
            }
            Operation::Observation(reply) => {
                let result = self.observation().await;
                let fatal = fatal_result(&result);
                let _ = reply.send(result);
                if let Some(error) = fatal {
                    return Err(error);
                }
            }
            Operation::Reconcile(conversation, reply) => {
                if let Err((error, reply)) = self.start_reconcile(conversation, Some(reply)).await {
                    let fatal = storage_failure(&error);
                    if let Some(reply) = reply {
                        let _ = reply.send(Err(error.clone()));
                    }
                    if fatal {
                        return Err(error);
                    }
                }
            }
        }
        Ok(())
    }
    pub async fn finish(&mut self, mut failure: Option<ConnectError>) -> ExecutionCloseReport {
        self.stopping = true;
        if failure.is_some() {
            self.state
                .send_modify(|state| state.failure = failure.clone());
        }
        self.operations.close();
        while let Some(operation) = self.operations.recv().await {
            operation.reject();
        }
        // Stop external work first. The adapter preserves ambiguous outcomes and
        // owns its writer, pipes and child until reaped. Pending RPC futures stay
        // alive here; dropping a caller's observation cannot cancel them.
        let adapter = self.codex.close().await;
        if adapter.failure.is_some() || adapter.cleanup_failure.is_some() || !adapter.reaped {
            failure.get_or_insert_with(|| {
                ConnectError::unavailable("execution adapter cleanup retained a failure")
            });
        }
        // Already accepted appends precede control completions, readback, and
        // draining the adapter queue. Preserve the first failure if cleanup also
        // fails; a successful stage transfers replay responsibility to SQL.
        let mut ingest = match self.flush_appends().await {
            Ok(()) => true,
            Err(error) => {
                failure.get_or_insert(error);
                false
            }
        };
        while let Some(completion) = self.calls.next().await {
            if let Err(error) = self.complete(completion).await {
                failure.get_or_insert(error);
            }
        }
        // The finite adapter queue may contain the last real terminal facts.
        while let Some(event) = self.events.recv().await {
            if ingest && let Err(error) = self.event(event).await {
                failure.get_or_insert(error);
                ingest = false;
            }
        }
        if ingest && let Err(error) = self.flush_appends().await {
            failure.get_or_insert(error);
            ingest = false;
        }
        if ingest && let Err(error) = self.publish_pending().await {
            failure.get_or_insert(error);
        }
        let mut recovery_failure = self.repository.recover().await.err();
        self.requests.clear();
        let revision = match self.repository.revision().await {
            Ok(revision) => revision,
            Err(error) => {
                recovery_failure.get_or_insert(error);
                self.confirmed_revision
            }
        };
        let state = ExecutionState {
            revision,
            closed: true,
            failure: failure.clone().or_else(|| recovery_failure.clone()),
        };
        self.terminal_observation
            .send_replace(Some(ExecutionObservation {
                incarnation_revision: self.incarnation_revision,
                generation: self.codex.generation(),
                state: state.clone(),
                requests: Vec::new(),
            }));
        self.state.send_replace(state);
        ExecutionCloseReport {
            adapter,
            failure,
            recovery_failure,
        }
    }
    pub async fn signal(&mut self) -> Result<()> {
        let revision = self.repository.revision().await?;
        self.confirmed_revision = revision;
        self.state.send_if_modified(|state| {
            if state.revision == revision {
                false
            } else {
                state.revision = revision;
                true
            }
        });
        Ok(())
    }
    async fn observation(&mut self) -> Result<ExecutionObservation> {
        let revision = self.repository.revision().await?;
        self.confirmed_revision = revision;
        Ok(ExecutionObservation {
            incarnation_revision: self.incarnation_revision,
            generation: self.codex.generation(),
            state: ExecutionState {
                revision,
                closed: false,
                failure: self.state.borrow().failure.clone(),
            },
            requests: self
                .requests
                .iter()
                .filter(|r| !r.resolved)
                .map(|r| r.view.clone())
                .collect(),
        })
    }
    pub fn request_index(&self, token: &ServerRequestToken) -> Option<usize> {
        self.requests.iter().position(|r| r.view.token == *token)
    }
}

fn fatal_result<T>(result: &Result<T>) -> Option<ConnectError> {
    result
        .as_ref()
        .err()
        .filter(|error| storage_failure(error))
        .cloned()
}
pub(super) fn storage_failure(error: &ConnectError) -> bool {
    matches!(
        error.code,
        ErrorCode::Internal | ErrorCode::Unavailable | ErrorCode::DataLoss
    )
}
pub(super) fn conversation_error(error: ConversationError) -> ConnectError {
    match error {
        ConversationError::Platform(error) => error,
        ConversationError::Capacity => capacity(),
        ConversationError::Invalid(_) | ConversationError::Terminal => invalid("turn content"),
        ConversationError::Preparing | ConversationError::NotReady(_) => {
            ConnectError::failed_precondition("execution body is not ready")
        }
        ConversationError::Conflict | ConversationError::WrongSource => conflict(),
        ConversationError::WrongWriter => {
            ConnectError::permission_denied("conversation belongs to another execution owner")
        }
        _ => ConnectError::failed_precondition("execution conversation contract failed"),
    }
}

pub(super) fn request_size(request: &aster_codex::protocol::ServerRequest) -> Result<usize> {
    use aster_codex::protocol::ServerRequest::*;
    let limit = aster_codex::MAX_LINE_BYTES;
    Ok(match request {
        CommandApproval(value) => bounded_encode(value, limit)?,
        FileChangeApproval(value) => bounded_encode(value, limit)?,
        UserInput(value) => bounded_encode(value, limit)?,
        PermissionsApproval(value) => bounded_encode(value, limit)?,
    }
    .len())
}

pub(super) fn own<T: Send + 'static>(
    pending: std::result::Result<aster_codex::Pending<T>, aster_codex::CallError>,
) -> BoxFuture<'static, std::result::Result<T, aster_codex::CallError>> {
    Box::pin(async move {
        match pending {
            Ok(pending) => pending.result().await,
            Err(error) => Err(error),
        }
    })
}
