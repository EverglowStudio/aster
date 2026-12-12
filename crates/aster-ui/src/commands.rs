//! Submission preparation and bounded observations. Scheduling remains in `aster-runtime`.
use crate::{ConversationUi, MAX_UI_OPERATIONS, Result, UiError, domain};
use aster_client::execution::{
    EXECUTION_CALL_TIMEOUT, ExecutionClient, ExecutionState, PendingRequest, command::*,
};
use aster_codex_protocol::{Answers, ServerRequestToken, TurnTarget};
use futures::{StreamExt, stream::BoxStream};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use tokio::sync::{Semaphore, oneshot, watch};
use weft_core::{CancellationToken, client::Client, relay::RelayReceipt};

/// Delivery uncertainty is independent of the owner's durable CommandStatus.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeliveryPhase {
    Prepared,
    Submitting,
    RelayAccepted,
    OwnerObserved,
    OutcomeUnknown,
    Failed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WithdrawalState {
    NotRequested,
    AwaitingOwner,
    Withdrawn,
    TooLate,
}

#[derive(Clone, Debug)]
pub struct CommandViewState {
    pub sequence: u64,
    pub command_id: String,
    pub target: weft_core::relay::RelayTarget,
    pub digest: Vec<u8>,
    pub conversation_id: String,
    pub phase: DeliveryPhase,
    pub owner: Option<CommandReceipt>,
    pub relay: Option<RelayReceipt>,
    pub withdrawal: WithdrawalState,
    pub error: Option<UiError>,
    pub observation_error: Option<UiError>,
    pub closed: bool,
}

/// Owns at most eight started UI calls. Dropped observers never cancel accepted work.
pub(super) struct Operations {
    parent: CancellationToken,
    upstream: CancellationToken,
    gate: Mutex<bool>,
    permits: Arc<Semaphore>,
}
impl Operations {
    pub(super) fn new(parent: CancellationToken, upstream: CancellationToken) -> Arc<Self> {
        Arc::new(Self {
            parent,
            upstream,
            gate: Mutex::new(false),
            permits: Arc::new(Semaphore::new(MAX_UI_OPERATIONS)),
        })
    }
    pub(super) fn run<T: Send + 'static>(
        &self,
        operation: impl std::future::Future<Output = Result<T>> + Send + 'static,
    ) -> impl std::future::Future<Output = Result<T>> + '_ {
        // Box before constructing either wrapper: spawn synchronously polls its submission
        // future on the caller's thread, including Swift's smaller cooperative stacks.
        let operation = Box::pin(operation);
        async move {
            let permit = {
                let closed = self.gate.lock().unwrap();
                if *closed || self.parent.is_cancelled() || self.upstream.is_cancelled() {
                    return Err(UiError::closed());
                }
                self.permits.clone().try_acquire_owned().map_err(|_| {
                    UiError::new("ResourceExhausted", "conversation operations are full")
                })?
            };
            let (reply, receive) = oneshot::channel();
            let task = weft_core::spawn(async move {
                let _permit = permit;
                operation.await
            });
            weft_core::spawn(async move {
                let result = task
                    .wait()
                    .await
                    .map_err(|error| UiError::new("Internal", error.to_string()))
                    .and_then(|v| v);
                let _ = reply.send(result);
            });
            receive
                .await
                .map_err(|_| UiError::new("Internal", "conversation operation ended"))?
        }
    }
    async fn cancelled(&self) {
        tokio::select! { _ = self.parent.cancelled() => {}, _ = self.upstream.cancelled() => {} }
    }
    pub(super) fn stop(&self) {
        *self.gate.lock().unwrap() = true;
    }
    pub(super) async fn close(&self) -> Result<()> {
        self.stop();
        let _drained = self
            .permits
            .acquire_many(MAX_UI_OPERATIONS as u32)
            .await
            .map_err(|_| UiError::closed())?;
        Ok(())
    }
}

pub struct ConversationActions {
    commands: Mutex<Vec<Weak<PreparedCommand>>>,
    changes: Mutex<Option<ChangesObservation>>,
    observers: Arc<Semaphore>,
    ui: Arc<ConversationUi>,
    execution: ExecutionClient,
    relay: Option<Client>,
    operations: Arc<Operations>,
    stop: CancellationToken,
    closed: OnceLock<crate::Completion>,
}
impl ConversationActions {
    /// Borrow the library-owned mobile queue without changing the typed conversation API Unix API.
    pub fn borrow_runtime(
        runtime: Arc<crate::CommandRuntime>,
    ) -> Result<Arc<crate::RuntimeActions>> {
        crate::RuntimeActions::new(runtime)
    }

    pub fn new(
        ui: Arc<ConversationUi>,
        execution: ExecutionClient,
        relay: Option<Client>,
    ) -> Result<Arc<Self>> {
        if execution.target().workspace_id != ui.conversations.space().workspace_id {
            return Err(UiError::new(
                "PermissionDenied",
                "execution workspace mismatch",
            ));
        }
        ui.ensure_open()?;
        let operations = Operations::new(ui.stop.clone(), ui.parent.clone());
        Ok(Arc::new(Self {
            commands: Mutex::new(vec![]),
            changes: Mutex::new(None),
            observers: Arc::new(Semaphore::new(64)),
            ui,
            execution,
            relay,
            operations,
            stop: CancellationToken::new(),
            closed: OnceLock::new(),
        }))
    }
    pub async fn create_task(
        &self,
        command_id: String,
        title: String,
        project_id: String,
        model: Option<String>,
    ) -> Result<Arc<PreparedCommand>> {
        self.ui.ensure_open()?;
        if let Some(model) = &model {
            identifier(model)?;
        }
        let conversations = self.ui.conversations.clone();
        let target = self.execution.target();
        let envelope = self
            .operations
            .run(async move {
                identifier(&command_id).map_err(UiError::from)?;
                let created = conversations
                    .create_conversation(&command_id, title, project_id, target.node_id.clone())
                    .await
                    .map_err(preparation_write)?;
                CommandEnvelope::new(
                    target.workspace_id,
                    target.node_id,
                    command_id,
                    CommandPayload {
                        conversation_id: created.conversation.item_id,
                        command: Command::CreateTask { model },
                    },
                )
                .map_err(Into::into)
            })
            .await?;
        self.prepared(envelope)
    }
    pub async fn send(
        &self,
        command_id: String,
        conversation_id: String,
        cause_item_id: Option<String>,
        text: String,
        document_ids: Vec<String>,
    ) -> Result<Arc<PreparedCommand>> {
        self.prepare_input(
            command_id,
            conversation_id,
            cause_item_id,
            text,
            document_ids,
            None,
        )
        .await
    }
    pub async fn steer(
        &self,
        command_id: String,
        conversation_id: String,
        cause_item_id: Option<String>,
        text: String,
        target: TurnTarget,
    ) -> Result<Arc<PreparedCommand>> {
        self.prepare_input(
            command_id,
            conversation_id,
            cause_item_id,
            text,
            vec![],
            Some(target),
        )
        .await
    }
    async fn prepare_input(
        &self,
        command_id: String,
        conversation_id: String,
        cause_item_id: Option<String>,
        text: String,
        document_ids: Vec<String>,
        turn: Option<TurnTarget>,
    ) -> Result<Arc<PreparedCommand>> {
        self.ui.ensure_open()?;
        if text.len() > weft_core::items::MAX_ITEM_BODY_BYTES || document_ids.len() > MAX_DOCUMENTS
        {
            return Err(UiError::new(
                "ResourceExhausted",
                "input preparation exceeds its budget",
            ));
        }
        identifier(&command_id).map_err(UiError::from)?;
        for id in &document_ids {
            identifier(id)?;
        }
        if let Some(turn) = &turn {
            identifier(&turn.thread_id)?;
            identifier(&turn.turn_id)?;
        }
        let conversations = self.ui.conversations.clone();
        let target = self.execution.target();
        let envelope = self
            .operations
            .run(async move {
                let conversation = conversations
                    .conversation(&conversation_id)
                    .await
                    .map_err(domain)?;
                if conversation.execution_node_id != target.node_id {
                    return Err(UiError::new(
                        "PermissionDenied",
                        "conversation execution node mismatch",
                    ));
                }
                let value = conversations
                    .submit_input(&command_id, &conversation_id, cause_item_id, text)
                    .await
                    .map_err(preparation_write)?;
                let input = InputReference {
                    item_id: value.turn.snapshot.record.key.item_id,
                    version: value.turn.snapshot.state.applied_version,
                    text_digest: value.text_digest,
                };
                let command = match turn {
                    Some(target) => Command::Steer { target, input },
                    None => Command::Send {
                        input,
                        document_ids,
                    },
                };
                CommandEnvelope::new(
                    target.workspace_id,
                    target.node_id,
                    command_id,
                    CommandPayload {
                        conversation_id,
                        command,
                    },
                )
                .map_err(Into::into)
            })
            .await?;
        self.prepared(envelope)
    }
    pub fn interrupt(
        &self,
        command_id: String,
        conversation_id: String,
        target: TurnTarget,
    ) -> Result<Arc<PreparedCommand>> {
        self.control(command_id, conversation_id, Command::Interrupt { target })
    }
    pub fn respond_approval(
        &self,
        command_id: String,
        conversation_id: String,
        token: ServerRequestToken,
        response: ApprovalResponse,
    ) -> Result<Arc<PreparedCommand>> {
        self.control(
            command_id,
            conversation_id,
            Command::RespondApproval { token, response },
        )
    }
    pub fn respond_input(
        &self,
        command_id: String,
        conversation_id: String,
        token: ServerRequestToken,
        answers: Answers,
    ) -> Result<Arc<PreparedCommand>> {
        self.control(
            command_id,
            conversation_id,
            Command::RespondInput { token, answers },
        )
    }
    fn control(
        &self,
        command_id: String,
        conversation_id: String,
        command: Command,
    ) -> Result<Arc<PreparedCommand>> {
        self.ui.ensure_open()?;
        let target = self.execution.target();
        self.prepared(CommandEnvelope::new(
            target.workspace_id,
            target.node_id,
            command_id,
            CommandPayload {
                conversation_id,
                command,
            },
        )?)
    }
    pub fn prepared(&self, envelope: CommandEnvelope) -> Result<Arc<PreparedCommand>> {
        self.ui.ensure_open()?;
        if self.stop.is_cancelled() {
            return Err(UiError::closed());
        }
        envelope.validate()?;
        if envelope.identity.target != self.execution.target() {
            return Err(UiError::new(
                "PermissionDenied",
                "execution target mismatch",
            ));
        }
        let permit =
            self.observers.clone().try_acquire_owned().map_err(|_| {
                UiError::new("ResourceExhausted", "command observation window is full")
            })?;
        let mut commands = self.commands.lock().unwrap();
        if self.stop.is_cancelled() {
            return Err(UiError::closed());
        }
        commands.retain(|v| v.strong_count() > 0);
        let value = PreparedCommand::new(
            envelope,
            self.execution.clone(),
            self.relay.clone(),
            self.operations.clone(),
            self.stop.clone(),
            permit,
        );
        commands.push(Arc::downgrade(&value));
        Ok(value)
    }
    pub async fn receipts(&self, after: u64, limit: u32) -> Result<CommandPage> {
        self.ui.ensure_open()?;
        let execution = self.execution.clone();
        self.operations
            .run(async move { execution.page(after, limit).await.map_err(Into::into) })
            .await
    }
    pub async fn requests(&self) -> Result<Vec<PendingRequest>> {
        self.ui.ensure_open()?;
        let execution = self.execution.clone();
        self.operations
            .run(async move { execution.requests().await.map_err(Into::into) })
            .await
    }
    pub async fn reconcile(&self, conversation_id: String) -> Result<()> {
        let execution = self.execution.clone();
        self.operations
            .run(async move {
                execution
                    .reconcile(conversation_id)
                    .await
                    .map_err(UiError::write)
            })
            .await
    }
    /// Subscribers share the latest state; close awaits release of the owned watch.
    pub fn changes(&self) -> BoxStream<'static, Result<ExecutionState>> {
        let mut changes = self.changes.lock().unwrap();
        if self.stop.is_cancelled()
            || self.operations.parent.is_cancelled()
            || self.operations.upstream.is_cancelled()
        {
            return Box::pin(futures::stream::empty());
        }
        let observation = changes.get_or_insert_with(|| {
            ChangesObservation::new(
                self.execution.clone(),
                self.stop.clone(),
                self.operations.clone(),
            )
        });
        let mut state = observation.state.clone();
        let stop = self.stop.clone();
        let operations = self.operations.clone();
        Box::pin(
            async_stream::stream! {
                loop {
                    let value = state.borrow_and_update().clone();
                    if let Some(value) = value.transpose() { yield value; }
                    if state.changed().await.is_err() { break; }
                }
            }
            .take_until(async move {
                tokio::select! { _ = stop.cancelled() => {}, _ = operations.cancelled() => {} }
            }),
        )
    }
    fn start_close(&self) -> crate::Completion {
        self.closed
            .get_or_init(|| {
                let commands = {
                    let mut commands = self.commands.lock().unwrap();
                    self.operations.stop();
                    self.stop.cancel();
                    std::mem::take(&mut *commands)
                        .into_iter()
                        .filter_map(|v| v.upgrade())
                        .collect::<Vec<_>>()
                };
                let changes = self.changes.lock().unwrap().take();
                let operations = self.operations.clone();
                crate::Completion::spawn(
                    self.stop.clone(),
                    async move {
                        let mut result = operations.close().await;
                        for command in commands {
                            result = result.and(command.close().await);
                        }
                        if let Some(changes) = changes {
                            result = result.and(changes.done.wait().await);
                        }
                        result
                    },
                    crate::task_lost,
                )
            })
            .clone()
    }
    pub async fn close(&self) -> Result<()> {
        self.start_close().wait().await
    }
}
impl Drop for ConversationActions {
    fn drop(&mut self) {
        self.start_close();
    }
}

/// Foreign streams retain only a coalesced value, never the borrowed client's watch.
struct ChangesObservation {
    state: watch::Receiver<Result<Option<ExecutionState>>>,
    done: crate::Completion,
}
impl ChangesObservation {
    fn new(
        execution: ExecutionClient,
        stop: CancellationToken,
        operations: Arc<Operations>,
    ) -> Self {
        let (publish, state) = watch::channel(Ok(None));
        let updates = publish.clone();
        let worker_stop = stop.clone();
        let task = weft_core::spawn(async move {
            let mut source = execution.changes();
            loop {
                let value = tokio::select! { biased;
                    _ = stop.cancelled() => return Ok(()),
                    _ = operations.cancelled() => return Ok(()),
                    value = source.next() => value,
                };
                match value {
                    Some(Ok(value)) => {
                        let closed = value.closed;
                        let _ = updates.send_replace(Ok(Some(value)));
                        if closed {
                            return Ok(());
                        }
                    }
                    Some(Err(error)) => return Err(UiError::from(error)),
                    None => return Ok(()),
                }
            }
        });
        let done = crate::Completion::spawn(
            worker_stop,
            async move {
                // Completion drops the real stream before close can observe this result.
                let result = task
                    .wait()
                    .await
                    .map_err(|error| UiError::new("Internal", error.to_string()))
                    .and_then(|v| v);
                if let Err(error) = &result {
                    let _ = publish.send_replace(Err(error.clone()));
                }
                result
            },
            crate::task_lost,
        );
        Self { state, done }
    }
}

pub(super) fn preparation_write(error: aster_core::conversation::ConversationError) -> UiError {
    match error {
        aster_core::conversation::ConversationError::Platform(error) => UiError::write(error),
        error => domain(error),
    }
}

/// An immutable canonical envelope. Changing route never changes command ID or digest.
pub struct PreparedCommand {
    envelope: CommandEnvelope,
    execution: ExecutionClient,
    relay: Option<Client>,
    operations: Arc<Operations>,
    publish: watch::Sender<CommandViewState>,
    stop: CancellationToken,
    done: crate::Completion,
}
impl PreparedCommand {
    fn new(
        envelope: CommandEnvelope,
        execution: ExecutionClient,
        relay: Option<Client>,
        operations: Arc<Operations>,
        parent: CancellationToken,
        permit: tokio::sync::OwnedSemaphorePermit,
    ) -> Arc<Self> {
        let (publish, _) = watch::channel(CommandViewState {
            sequence: 1,
            command_id: envelope.identity.command_id.clone(),
            target: envelope.identity.target.clone(),
            digest: envelope.identity.digest.clone(),
            conversation_id: envelope.payload.conversation_id.clone(),
            phase: DeliveryPhase::Prepared,
            owner: None,
            relay: None,
            withdrawal: WithdrawalState::NotRequested,
            error: None,
            observation_error: None,
            closed: false,
        });
        let stop = CancellationToken::new();
        let task = weft_core::spawn(observe_command(
            execution.clone(),
            envelope.identity.clone(),
            publish.clone(),
            stop.clone(),
            parent,
            operations.clone(),
            permit,
        ));
        let completed = publish.clone();
        let done = crate::Completion::spawn(
            stop.clone(),
            async move {
                let result = task
                    .wait()
                    .await
                    .map_err(|error| UiError::new("Internal", error.to_string()))
                    .and_then(|v| v);
                if let Err(error) = &result {
                    change(&completed, |state| {
                        state.closed = true;
                        state.observation_error = Some(error.clone());
                    });
                }
                result
            },
            crate::task_lost,
        );
        Arc::new(Self {
            envelope,
            execution,
            relay,
            operations,
            publish,
            stop,
            done,
        })
    }
    pub fn envelope(&self) -> CommandEnvelope {
        self.envelope.clone()
    }
    pub fn current(&self) -> CommandViewState {
        self.publish.borrow().clone()
    }
    pub fn states(&self) -> BoxStream<'static, CommandViewState> {
        let mut state = self.publish.subscribe();
        Box::pin(async_stream::stream! {
            loop {
                let value = state.borrow_and_update().clone();
                let closed = value.closed;
                yield value;
                if closed || state.changed().await.is_err() { break; }
            }
        })
    }
    pub async fn submit(&self) -> Result<CommandReceipt> {
        if self.stop.is_cancelled() {
            return Err(UiError::closed());
        }
        let envelope = self.envelope.clone();
        let execution = self.execution.clone();
        let publish = self.publish.clone();
        self.operations
            .run(async move {
                change(&publish, |state| {
                    state.phase = DeliveryPhase::Submitting;
                    state.error = None;
                });
                match execution.accept(envelope).await {
                    Ok(receipt) => {
                        owner(&publish, receipt.clone())?;
                        Ok(receipt)
                    }
                    Err(error) => {
                        let error = UiError::write(error);
                        failed(&publish, &error);
                        Err(error)
                    }
                }
            })
            .await
    }
    pub async fn submit_relay(&self) -> Result<RelayReceipt> {
        if self.stop.is_cancelled() {
            return Err(UiError::closed());
        }
        if !self.envelope.payload.command.retain_payload() {
            return Err(UiError::new(
                "FailedPrecondition",
                "approval decisions and answers require live delivery",
            ));
        }
        let relay = self.relay.clone().ok_or_else(|| {
            UiError::new("FailedPrecondition", "no relay connection was supplied")
        })?;
        let envelope = self.envelope.to_relay()?;
        let publish = self.publish.clone();
        self.operations
            .run(async move {
                change(&publish, |state| {
                    state.phase = DeliveryPhase::Submitting;
                    state.error = None;
                });
                match weft_core::timeout(EXECUTION_CALL_TIMEOUT, relay.relay_submit(envelope))
                    .await
                    .and_then(|v| v)
                {
                    Ok(receipt) => {
                        relay_fact(&publish, receipt.clone())?;
                        Ok(receipt)
                    }
                    Err(error) => {
                        let error = UiError::write(error);
                        failed(&publish, &error);
                        Err(error)
                    }
                }
            })
            .await
    }
    pub async fn withdraw(&self) -> Result<Withdrawal> {
        if self.stop.is_cancelled() {
            return Err(UiError::closed());
        }
        let identity = self.envelope.identity.clone();
        let execution = self.execution.clone();
        let publish = self.publish.clone();
        self.operations
            .run(async move {
                change(&publish, |state| {
                    if state.withdrawal == WithdrawalState::NotRequested {
                        state.withdrawal = WithdrawalState::AwaitingOwner;
                    }
                    state.error = None;
                });
                match execution.withdraw(identity).await {
                    Ok(value) => {
                        let (receipt, status) = match &value {
                            Withdrawal::Withdrawn(receipt) => (receipt, WithdrawalState::Withdrawn),
                            Withdrawal::TooLate(receipt) => (receipt, WithdrawalState::TooLate),
                        };
                        owner(&publish, receipt.clone())?;
                        change(&publish, |state| state.withdrawal = status);
                        Ok(value)
                    }
                    Err(error) => {
                        let error = UiError::write(error);
                        failed(&publish, &error);
                        Err(error)
                    }
                }
            })
            .await
    }
    pub async fn withdraw_relay(&self) -> Result<RelayReceipt> {
        if self.stop.is_cancelled() {
            return Err(UiError::closed());
        }
        let relay = self.relay.clone().ok_or_else(|| {
            UiError::new("FailedPrecondition", "no relay connection was supplied")
        })?;
        let identity = self.envelope.identity.clone();
        let publish = self.publish.clone();
        self.operations
            .run(async move {
                change(&publish, |state| {
                    if state.withdrawal == WithdrawalState::NotRequested {
                        state.withdrawal = WithdrawalState::AwaitingOwner;
                    }
                    state.error = None;
                });
                match weft_core::timeout(EXECUTION_CALL_TIMEOUT, relay.relay_withdraw(identity))
                    .await
                    .and_then(|v| v)
                {
                    Ok(receipt) => {
                        relay_fact(&publish, receipt.clone())?;
                        Ok(receipt)
                    }
                    Err(error) => {
                        let error = UiError::write(error);
                        failed(&publish, &error);
                        Err(error)
                    }
                }
            })
            .await
    }
    /// Closes this observation only. The actions owner drains accepted calls separately.
    pub async fn close(&self) -> Result<()> {
        self.stop.cancel();
        self.done.wait().await
    }
}
impl Drop for PreparedCommand {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

fn change(publish: &watch::Sender<CommandViewState>, update: impl FnOnce(&mut CommandViewState)) {
    publish.send_modify(|state| {
        update(state);
        state.sequence = state.sequence.saturating_add(1);
    });
}
fn failed(publish: &watch::Sender<CommandViewState>, error: &UiError) {
    change(publish, |state| {
        state.phase = if error.code == "OutcomeUnknown" {
            DeliveryPhase::OutcomeUnknown
        } else {
            DeliveryPhase::Failed
        };
        state.error = Some(error.clone());
    });
}
fn owner(publish: &watch::Sender<CommandViewState>, receipt: CommandReceipt) -> Result<()> {
    let current = publish.borrow();
    if receipt.command_id != current.command_id
        || receipt.digest != current.digest
        || receipt
            .conversation_id
            .as_ref()
            .is_some_and(|v| v != &current.conversation_id)
    {
        return Err(UiError::new(
            "Conflict",
            "execution receipt identity mismatch",
        ));
    }
    drop(current);
    change(publish, |state| {
        if state
            .owner
            .as_ref()
            .is_none_or(|old| old.revision <= receipt.revision)
        {
            if receipt.status == CommandStatus::Withdrawn {
                state.withdrawal = WithdrawalState::Withdrawn;
            }
            state.owner = Some(receipt);
            state.phase = DeliveryPhase::OwnerObserved;
            state.error = None;
        }
    });
    Ok(())
}
fn relay_fact(publish: &watch::Sender<CommandViewState>, receipt: RelayReceipt) -> Result<()> {
    let current = publish.borrow();
    if receipt.command.command_id != current.command_id
        || receipt.command.digest != current.digest
        || receipt.command.target != current.target
    {
        return Err(UiError::new("Conflict", "relay receipt identity mismatch"));
    }
    drop(current);
    change(publish, |state| {
        if state
            .relay
            .as_ref()
            .is_none_or(|old| old.revision <= receipt.revision)
        {
            state.relay = Some(receipt);
        }
        if state.owner.is_none() {
            state.phase = DeliveryPhase::RelayAccepted;
        }
    });
    Ok(())
}
async fn observe_command(
    execution: ExecutionClient,
    identity: weft_core::relay::RelayCommand,
    publish: watch::Sender<CommandViewState>,
    stop: CancellationToken,
    parent: CancellationToken,
    operations: Arc<Operations>,
    _permit: tokio::sync::OwnedSemaphorePermit,
) -> Result<()> {
    let mut failures = 0u32;
    'watch: loop {
        let mut source = execution.changes();
        loop {
            let update = tokio::select! { biased;
                _ = stop.cancelled() => break 'watch,
                _ = parent.cancelled() => break 'watch,
                _ = operations.cancelled() => break 'watch,
                value = source.next() => value,
            };
            match update {
                Some(Ok(update)) => {
                    let receipt = tokio::select! { biased;
                            _ = stop.cancelled() => break 'watch,
                            _ = parent.cancelled() => break 'watch,
                    _ = operations.cancelled() => break 'watch,
                            value = execution.query(identity.command_id.clone()) => value,
                        };
                    match receipt {
                        Ok(Some(receipt)) => {
                            if let Err(error) = owner(&publish, receipt) {
                                change(&publish, |state| state.observation_error = Some(error));
                                break;
                            }
                            change(&publish, |state| state.observation_error = None);
                            if !update.closed {
                                failures = 0;
                            }
                        }
                        Ok(None) => {
                            if !update.closed {
                                failures = 0;
                            }
                            change(&publish, |state| state.observation_error = None);
                        }
                        Err(error) => {
                            change(&publish, |state| {
                                state.observation_error = Some(error.into())
                            });
                            break;
                        }
                    }
                    if let Some(error) = update.failure {
                        change(&publish, |state| {
                            state.observation_error = Some(error.into())
                        });
                    }
                    if update.closed {
                        change(&publish, |state| {
                            state.observation_error.get_or_insert_with(|| {
                                UiError::new("Unavailable", "execution owner is closed")
                            });
                        });
                        break;
                    }
                }
                Some(Err(error)) => {
                    change(&publish, |state| {
                        state.observation_error = Some(error.into())
                    });
                    break;
                }
                None => {
                    change(&publish, |state| {
                        state.observation_error =
                            Some(UiError::new("Unavailable", "execution observation ended"))
                    });
                    break;
                }
            }
        }
        drop(source);
        failures = failures.saturating_add(1);
        // Only read-only observation reconnects, at a bounded rate and with one live stream.
        // This loop never submits, withdraws, reconciles, or retries an external effect.
        let delay = std::time::Duration::from_millis(250 * (1u64 << failures.min(4)));
        tokio::select! { biased;
            _ = stop.cancelled() => break,
            _ = parent.cancelled() => break,
            _ = operations.cancelled() => break,
            _ = weft_core::sleep(delay) => {},
        }
    }
    change(&publish, |state| state.closed = true);
    Ok(())
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;

    #[tokio::test]
    async fn large_operation_is_boxed_before_spawn_and_drained_after_waiter_drop() {
        tokio::time::timeout(std::time::Duration::from_secs(12), async {
            let operations = Operations::new(CancellationToken::new(), CancellationToken::new());
            let (started, entered) = oneshot::channel();
            let (release, released) = oneshot::channel();
            let (finished, completed) = oneshot::channel();
            let payload = [1u8; 64 * 1024];
            let operation = async move {
                started.send(()).unwrap();
                released.await.unwrap();
                let sum: usize = std::hint::black_box(payload)
                    .into_iter()
                    .map(usize::from)
                    .sum();
                finished.send(sum).unwrap();
                Ok(sum)
            };
            assert!(std::mem::size_of_val(&operation) >= 64 * 1024);
            let waiter = operations.run(operation);
            // This bounds the transit state, not a platform thread's total stack usage.
            assert!(std::mem::size_of_val(&waiter) < 1024);
            assert_eq!(operations.permits.available_permits(), MAX_UI_OPERATIONS);
            let mut waiter = Box::pin(waiter);
            assert!(futures::poll!(waiter.as_mut()).is_pending());
            entered.await.unwrap();
            assert_eq!(
                operations.permits.available_permits(),
                MAX_UI_OPERATIONS - 1
            );

            drop(waiter);
            operations.parent.cancel();
            let mut closing = Box::pin(operations.close());
            assert!(futures::poll!(closing.as_mut()).is_pending());
            release.send(()).unwrap();
            closing.await.unwrap();
            assert_eq!(completed.await.unwrap(), 64 * 1024);
            assert!(operations.run(async { Ok(()) }).await.is_err());
        })
        .await
        .expect("owned operation did not drain");
    }
}
