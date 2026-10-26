//! One native execution owner per node/workspace. Transport ACKs are separate.
//! Accepted operations and external calls are owned by the worker, not observers.

mod dispatch;
mod events;
mod publication_failure;
#[cfg(test)]
mod tests;
mod worker;

use std::{
    collections::HashSet,
    fmt,
    sync::{Arc, LazyLock, Mutex},
};

use aster_codex::{CloseReport, Codex, Options, StartupError};
use aster_core::{conversation::Conversations, publisher::ProjectRepository};
use futures::FutureExt;
use tokio::sync::{mpsc, oneshot, watch};
use tokio_util::sync::CancellationToken;
use weft_core::{
    ConnectError,
    relay::{RelayCommand, RelayDelivery, RelayEnvelope},
    service::Owner,
};

use crate::{
    command::*,
    persistence::{Repository, receipt},
};
use worker::{Operation, Worker};

pub const MAX_OPERATIONS: usize = 64;
pub const MAX_ACTIVE_CONVERSATIONS: u64 = 8;
pub const MAX_LIVE_REQUESTS: usize = 128;
pub const MAX_LIVE_REQUEST_BYTES: usize = 16 * 1024 * 1024;

pub use aster_client::execution::{
    DeliveryAcceptance, ExecutionObservation, ExecutionState, PendingRequest, ReceiptChanges,
    ReceiptCursor,
};

#[derive(Clone, Debug)]
pub struct ExecutionCloseReport {
    pub adapter: CloseReport,
    pub failure: Option<ConnectError>,
    pub recovery_failure: Option<ConnectError>,
}

#[derive(Debug)]
pub enum OpenError {
    Storage(ConnectError),
    Adapter(StartupError),
}
impl From<ConnectError> for OpenError {
    fn from(error: ConnectError) -> Self {
        Self::Storage(error)
    }
}
impl fmt::Display for OpenError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Storage(error) => write!(f, "{error}"),
            Self::Adapter(error) => write!(f, "{error}"),
        }
    }
}
impl std::error::Error for OpenError {}

#[derive(Clone)]
pub struct ExecutionHandle {
    operations: mpsc::Sender<Operation>,
    repository: Repository,
    state: watch::Receiver<ExecutionState>,
    terminal_observation: watch::Receiver<Option<ExecutionObservation>>,
}

impl ExecutionHandle {
    /// The durable scope owned by this handle; transports cannot select another owner.
    pub fn target(&self) -> weft_core::relay::RelayTarget {
        weft_core::relay::RelayTarget {
            app_id: "aster".into(),
            workspace_id: self.repository.workspace.clone(),
            node_id: self.repository.node.clone(),
        }
    }

    /// A successful receipt is the durable local inbox fact required before a
    /// RelayPuller may ACK. It never asserts that Codex executed this command.
    pub async fn accept(&self, envelope: CommandEnvelope) -> Result<CommandReceipt> {
        envelope.validate()?;
        self.request(|reply| Operation::Accept(Box::new(envelope), reply))
            .await
    }

    pub async fn withdraw(&self, identity: RelayCommand) -> Result<Withdrawal> {
        self.request(|reply| Operation::Withdraw(identity, reply))
            .await
    }

    /// Deliver the same identity through LAN or relay. A cloud tombstone still
    /// needs the local withdraw/dispatch decision; TooLate is preserved.
    pub async fn accept_delivery(&self, delivery: RelayDelivery) -> Result<DeliveryAcceptance> {
        delivery.validate().map_err(|_| invalid("relay delivery"))?;
        if delivery.receipt.withdrawn {
            return self
                .withdraw(delivery.receipt.command)
                .await
                .map(DeliveryAcceptance::Withdrawal);
        }
        let envelope = RelayEnvelope {
            command: delivery.receipt.command,
            context: delivery.context.ok_or_else(|| invalid("relay context"))?,
            payload: delivery.payload.ok_or_else(|| invalid("relay payload"))?,
        };
        self.accept(CommandEnvelope::from_relay(envelope)?)
            .await
            .map(DeliveryAcceptance::Command)
    }

    pub async fn query(&self, command_id: &str) -> Result<Option<CommandReceipt>> {
        self.repository
            .get(command_id)
            .await?
            .as_ref()
            .map(receipt)
            .transpose()
    }
    pub async fn page(&self, after: u64, limit: u32) -> Result<CommandPage> {
        self.repository.page(after, limit).await
    }
    pub fn changes(&self) -> watch::Receiver<ExecutionState> {
        self.state.clone()
    }
    pub async fn receipt_changes(
        &self,
        after: Option<ReceiptCursor>,
        limit: u32,
    ) -> Result<ReceiptChanges> {
        self.repository.receipt_changes(after, limit).await
    }
    pub async fn observation(&self) -> Result<ExecutionObservation> {
        match self.request(Operation::Observation).await {
            Ok(value) => Ok(value),
            Err(error) if !self.operations.is_closed() => Err(error),
            Err(_) => {
                // finish owns the terminal snapshot after the operation queue closes.
                let mut terminal = self.terminal_observation.clone();
                loop {
                    if let Some(value) = terminal.borrow().clone() {
                        return Ok(value);
                    }
                    terminal.changed().await.map_err(|_| {
                        ConnectError::internal("execution terminal observation was lost")
                    })?;
                }
            }
        }
    }
    pub async fn requests(&self) -> Result<Vec<PendingRequest>> {
        self.request(Operation::Requests).await
    }
    /// Read/resume only the thread already bound in this owner's registry. This
    /// does not resend an ambiguous command or attach arbitrary desktop threads.
    pub async fn reconcile(&self, conversation_id: String) -> Result<()> {
        identifier(&conversation_id)?;
        self.request(|reply| Operation::Reconcile(conversation_id, reply))
            .await
    }
    async fn request<T>(
        &self,
        make: impl FnOnce(oneshot::Sender<Result<T>>) -> Operation,
    ) -> Result<T> {
        let (reply, receive) = oneshot::channel();
        self.operations
            .try_send(make(reply))
            .map_err(|error| match error {
                mpsc::error::TrySendError::Full(_) => capacity(),
                mpsc::error::TrySendError::Closed(_) => closed(),
            })?;
        receive.await.map_err(|_| closed())?
    }
}

/// Owns only its execution worker and Codex process. The host owns the shared
/// Weft Owner and must close it after this guard and its other business services.
pub struct ExecutionOwner {
    handle: ExecutionHandle,
    cancellation: CancellationToken,
    completion: watch::Receiver<Option<ExecutionCloseReport>>,
}

impl ExecutionOwner {
    pub async fn open(
        owner: Arc<Owner>,
        workspace: String,
        options: Options,
    ) -> std::result::Result<Self, OpenError> {
        let lease = Lease::acquire(owner.identity(), &workspace)?;
        let repository = Repository::open(owner.clone(), workspace.clone()).await?;
        repository.recover().await?;
        let projects = ProjectRepository::open(owner.clone(), workspace.clone()).await?;
        let conversations =
            Conversations::for_owner(owner, workspace).map_err(worker::conversation_error)?;
        let revision = repository.revision().await?;
        let adapter = Codex::spawn(options).await.map_err(OpenError::Adapter)?;
        let (operations, receiver) = mpsc::channel(MAX_OPERATIONS);
        let (state_tx, state) = watch::channel(ExecutionState {
            revision,
            closed: false,
            failure: None,
        });
        let (completion_tx, completion) = watch::channel(None);
        let cancellation = CancellationToken::new();
        let mut worker = Worker::new(
            repository.clone(),
            projects,
            conversations,
            adapter,
            receiver,
            state_tx,
            cancellation.clone(),
        );
        let handle = ExecutionHandle {
            operations,
            repository,
            state,
            terminal_observation: worker.terminal_observation.subscribe(),
        };
        tokio::spawn(async move {
            // A dropped observer or close future never drops the owned RPCs or
            // the process cleanup. A panic is retained as a host-visible failure.
            let failure = match std::panic::AssertUnwindSafe(worker.run())
                .catch_unwind()
                .await
            {
                Ok(result) => result.err(),
                Err(_) => Some(ConnectError::internal("execution worker failed")),
            };
            let report = worker.finish(failure).await;
            drop(lease);
            completion_tx.send_replace(Some(report));
        });
        Ok(Self {
            handle,
            cancellation,
            completion,
        })
    }
    pub fn handle(&self) -> ExecutionHandle {
        self.handle.clone()
    }
    pub async fn close(&self) -> Result<ExecutionCloseReport> {
        self.cancellation.cancel();
        self.wait_closed().await
    }
    pub async fn wait_closed(&self) -> Result<ExecutionCloseReport> {
        let mut completion = self.completion.clone();
        loop {
            if let Some(report) = completion.borrow().clone() {
                return Ok(report);
            }
            if completion.changed().await.is_err() {
                // The worker always owns cleanup. A runtime torn down without
                // awaiting close cannot provide reaping or persistence evidence.
                return Err(ConnectError::internal("execution cleanup task was lost"));
            }
        }
    }
}
impl Drop for ExecutionOwner {
    fn drop(&mut self) {
        self.cancellation.cancel();
    }
}

fn closed() -> ConnectError {
    ConnectError::unavailable("execution owner is closed")
}

static OWNERS: LazyLock<Mutex<HashSet<(String, String)>>> =
    LazyLock::new(|| Mutex::new(HashSet::new()));
struct Lease((String, String));
impl Lease {
    fn acquire(node: &str, workspace: &str) -> Result<Self> {
        identifier(workspace)?;
        let mut owners = OWNERS.lock().map_err(|_| closed())?;
        let key = (node.to_owned(), workspace.to_owned());
        if owners.contains(&key) {
            return Err(ConnectError::already_exists(
                "execution owner is already open",
            ));
        }
        if owners.len() >= 64 {
            return Err(capacity());
        }
        owners.insert(key.clone());
        Ok(Self(key))
    }
}
impl Drop for Lease {
    fn drop(&mut self) {
        if let Ok(mut owners) = OWNERS.lock() {
            owners.remove(&self.0);
        }
    }
}
