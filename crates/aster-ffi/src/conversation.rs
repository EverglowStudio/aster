//! Product conversation bindings. Native execution is supplied by a real client, never embedded.
pub mod durable;
pub use durable::*;

use crate::*;
use aster_client::execution::ExecutionClient;
use futures::StreamExt;
use std::sync::{
    Arc, Mutex, OnceLock, Weak,
    atomic::{AtomicBool, Ordering},
};
use uniffi::async_runtime::BoxStream;
use weft_core::client::Client;

#[derive(uniffi::Object)]
pub struct AsterConversations {
    ui: Arc<aster_ui::ConversationUi>,
    client: Client,
    execution: Option<ExecutionClient>,
    relay: Option<Client>,
    runtime: Option<Arc<aster_ui::CommandRuntime>>,
    daemon: Option<aster_client::DaemonClient>,
    select_bodies: bool,
    owns_client: bool,
    closing: AtomicBool,
    actions: Mutex<Vec<Weak<AsterConversationActions>>>,
    durable_actions: Mutex<Vec<Weak<AsterDurableConversationActions>>>,
    opening_durable: tokio::sync::Semaphore,
    closed: OnceLock<tokio::sync::watch::Receiver<Option<Result<(), AsterError>>>>,
}

impl AsterConversations {
    fn ensure_open(&self) -> Result<(), AsterError> {
        if self.closing.load(Ordering::Acquire) {
            return Err(aster_ui::UiError::closed().into());
        }
        Ok(())
    }
    /// Borrow an existing document and execution connection.
    pub fn from_clients(
        client: Client,
        workspace: String,
        execution: Option<ExecutionClient>,
        relay: Option<Client>,
        select_bodies: bool,
    ) -> Result<Arc<Self>, AsterError> {
        Self::create(client, workspace, execution, relay, select_bodies, false)
    }
    fn create(
        client: Client,
        workspace: String,
        execution: Option<ExecutionClient>,
        relay: Option<Client>,
        select_bodies: bool,
        owns_client: bool,
    ) -> Result<Arc<Self>, AsterError> {
        let ui = aster_ui::ConversationUi::new(client.clone(), workspace)?;
        Ok(Arc::new(Self {
            ui,
            client,
            execution,
            relay,
            runtime: None,
            daemon: None,
            select_bodies,
            owns_client,
            closing: AtomicBool::new(false),
            actions: Mutex::new(vec![]),
            durable_actions: Mutex::new(vec![]),
            opening_durable: tokio::sync::Semaphore::new(8),
            closed: OnceLock::new(),
        }))
    }

    fn from_daemon(
        daemon: aster_client::DaemonClient,
        owns_client: bool,
    ) -> Result<Arc<Self>, AsterError> {
        let client = daemon.platform_client();
        let ui = aster_ui::ConversationUi::new(client.clone(), daemon.info().workspace)?;
        Ok(Arc::new(Self {
            ui,
            client,
            execution: None,
            relay: None,
            runtime: None,
            daemon: Some(daemon),
            select_bodies: false,
            owns_client,
            closing: AtomicBool::new(false),
            actions: Mutex::new(vec![]),
            durable_actions: Mutex::new(vec![]),
            opening_durable: tokio::sync::Semaphore::new(8),
            closed: OnceLock::new(),
        }))
    }

    fn from_runtime(
        client: Client,
        workspace: String,
        runtime: Arc<aster_ui::CommandRuntime>,
    ) -> Result<Arc<Self>, AsterError> {
        if runtime.target().workspace_id != workspace {
            return Err(
                weft_core::ConnectError::permission_denied("execution workspace mismatch").into(),
            );
        }
        let ui = aster_ui::ConversationUi::new(client.clone(), workspace)?;
        Ok(Arc::new(Self {
            ui,
            client,
            execution: None,
            relay: None,
            runtime: Some(runtime),
            daemon: None,
            select_bodies: true,
            owns_client: false,
            closing: AtomicBool::new(false),
            actions: Mutex::new(vec![]),
            durable_actions: Mutex::new(vec![]),
            opening_durable: tokio::sync::Semaphore::new(8),
            closed: OnceLock::new(),
        }))
    }
}

#[uniffi::export]
impl AsterLibrary {
    /// Reuses the existing document replica/IPC connection; no additional SQLite Owner.
    pub fn conversations(&self) -> Result<Arc<AsterConversations>, AsterError> {
        let (client, workspace) = self.conversation_context()?;
        if let Some(runtime) = self.command_runtime() {
            return AsterConversations::from_runtime(client, workspace, runtime);
        }
        if let Some(daemon) = self.command_daemon() {
            return AsterConversations::from_daemon(daemon, false);
        }
        let local = client.connection().is_none();
        AsterConversations::from_clients(client, workspace, None, None, local)
    }
}

#[uniffi::export]
impl AsterConversations {
    /// This requires an actually mounted `aster-runtime` service. Document-only daemons return an error.
    #[cfg(unix)]
    #[uniffi::constructor]
    pub async fn connect_daemon(
        socket: String,
        workspace: String,
        execution_node: String,
    ) -> Result<Arc<Self>, AsterError> {
        let daemon = aster_client::DaemonClient::connect_ipc(&socket, workspace).await?;
        let result = async {
            if daemon.info().node_id != execution_node {
                return Err(
                    weft_core::ConnectError::permission_denied("execution node mismatch").into(),
                );
            }
            // Validate that this is an execution-enabled daemon before returning a view.
            aster_client::durable::DaemonCommands::open(daemon.clone()).await?;
            Self::from_daemon(daemon.clone(), true)
        }
        .await;
        if result.is_err() {
            let _ = daemon.close().await;
        }
        result
    }
    pub async fn page(
        &self,
        after: String,
        limit: u32,
    ) -> Result<ChatConversationPage, AsterError> {
        self.ensure_open()?;
        let page = self.ui.conversations(after, limit).await?;
        Ok(ChatConversationPage {
            entries: page.entries.into_iter().map(Into::into).collect(),
            next_cursor: page.next_cursor,
        })
    }
    pub async fn turns(
        &self,
        conversation_id: String,
        after: String,
        limit: u32,
    ) -> Result<ChatTurnPage, AsterError> {
        self.ensure_open()?;
        let page = self.ui.turns(conversation_id, after, limit).await?;
        Ok(ChatTurnPage {
            entries: page
                .entries
                .into_iter()
                .map(|v| ChatTurnRow {
                    turn: v.summary.record.into(),
                    edge_id: v.summary.edge_id,
                    position: v.summary.position,
                    body: v.body.into(),
                })
                .collect(),
            next_cursor: page.next_cursor,
        })
    }
    pub fn changes(&self) -> BoxStream<'static, Result<ChatCatalogChange, AsterError>> {
        Box::pin(self.ui.changes().map(|v| {
            v.map(|v| ChatCatalogChange {
                epoch: v.epoch,
                change_head: v.change_head,
            })
            .map_err(Into::into)
        }))
    }
    pub async fn open_turn(
        &self,
        item_id: String,
        limit: u32,
    ) -> Result<Arc<AsterTurnReader>, AsterError> {
        self.ensure_open()?;
        Ok(Arc::new(AsterTurnReader {
            inner: self
                .ui
                .open_turn(item_id, self.select_bodies, limit)
                .await?,
        }))
    }
    pub async fn commands(
        &self,
        execution_node: String,
    ) -> Result<Arc<AsterConversationActions>, AsterError> {
        if self.closing.load(Ordering::Acquire) {
            return Err(aster_ui::UiError::closed().into());
        }
        if self.runtime.is_some() || self.daemon.is_some() {
            return Err(crate::mobile::failure(
                "FailedPrecondition",
                "Use durable commands for a product library.",
            ));
        }
        let execution = match &self.execution {
            Some(execution) if execution.target().node_id == execution_node => execution.clone(),
            Some(_) => {
                return Err(
                    weft_core::ConnectError::permission_denied("execution node mismatch").into(),
                );
            }
            None => {
                ExecutionClient::connect(self.client.clone(), self.workspace(), execution_node)?
            }
        };
        execution.describe().await?;
        let actions = Arc::new(AsterConversationActions {
            inner: aster_ui::ConversationActions::new(
                self.ui.clone(),
                execution,
                self.relay.clone(),
            )?,
        });
        let retained = {
            let mut current = self.actions.lock().unwrap();
            current.retain(|v| v.strong_count() > 0);
            if self.closing.load(Ordering::Acquire) || current.len() >= 8 {
                false
            } else {
                current.push(Arc::downgrade(&actions));
                true
            }
        };
        if !retained {
            actions.close().await?;
            return Err(weft_core::ConnectError::resource_exhausted(
                "conversation command views are closed or full",
            )
            .into());
        }
        Ok(actions)
    }

    /// Borrows the library's existing runtime or verifies its original Unix daemon.
    pub async fn durable_commands(
        &self,
    ) -> Result<Arc<AsterDurableConversationActions>, AsterError> {
        self.ensure_open()?;
        let _opening = self.opening_durable.try_acquire().map_err(|_| {
            weft_core::ConnectError::resource_exhausted("conversation command opens are full")
        })?;
        let actions = if let Some(runtime) = &self.runtime {
            AsterDurableConversationActions::borrow(runtime.clone())?
        } else if let Some(daemon) = &self.daemon {
            AsterDurableConversationActions::daemon(daemon.clone()).await?
        } else {
            return Err(crate::mobile::failure(
                "FailedPrecondition",
                "Durable commands require a product library.",
            ));
        };
        let retained = {
            let mut current = self.durable_actions.lock().unwrap();
            current.retain(|view| view.strong_count() > 0);
            if self.closing.load(Ordering::Acquire) || current.len() >= 8 {
                false
            } else {
                current.push(Arc::downgrade(&actions));
                true
            }
        };
        if !retained {
            actions.close().await?;
            return Err(weft_core::ConnectError::resource_exhausted(
                "conversation command views are closed or full",
            )
            .into());
        }
        Ok(actions)
    }
    pub async fn close(&self) -> Result<(), AsterError> {
        let mut result = self.start_close();
        loop {
            if let Some(result) = result.borrow_and_update().clone() {
                return result;
            }
            result.changed().await.map_err(|_| {
                AsterError::from(aster_ui::UiError::new(
                    "Internal",
                    "conversation close ended without result",
                ))
            })?;
        }
    }
}
impl AsterConversations {
    fn workspace(&self) -> String {
        self.ui.workspace()
    }
}
impl AsterConversations {
    fn start_close(&self) -> tokio::sync::watch::Receiver<Option<Result<(), AsterError>>> {
        self.closing.store(true, Ordering::Release);
        self.closed
            .get_or_init(|| {
                let actions = std::mem::take(&mut *self.actions.lock().unwrap())
                    .into_iter()
                    .filter_map(|v| v.upgrade())
                    .collect::<Vec<_>>();
                let ui = self.ui.clone();
                let durable_actions = std::mem::take(&mut *self.durable_actions.lock().unwrap())
                    .into_iter()
                    .filter_map(|view| view.upgrade())
                    .collect::<Vec<_>>();
                let client = self.owns_client.then(|| self.client.clone());
                let (publish, result) = tokio::sync::watch::channel(None);
                let task = weft_core::spawn(async move {
                    let mut result = Ok(());
                    for action in actions {
                        result = result.and(action.close().await);
                    }
                    for action in durable_actions {
                        result = result.and(action.close().await);
                    }
                    result = result.and(ui.close().await.map_err(Into::into));
                    if let Some(client) = client {
                        client.close().await;
                        if client.stats.calls.load(Ordering::Acquire) != 0
                            || client.stats.watches.load(Ordering::Acquire) != 0
                        {
                            result = result.and(Err(weft_core::ConnectError::unavailable(
                                "conversation connection did not drain",
                            )
                            .into()));
                        }
                    }
                    result
                });
                weft_core::spawn(async move {
                    let result = task
                        .wait()
                        .await
                        .map_err(|error| {
                            AsterError::from(aster_ui::UiError::new("Internal", error.to_string()))
                        })
                        .and_then(|v| v);
                    publish.send_replace(Some(result));
                });
                result
            })
            .clone()
    }
}
impl Drop for AsterConversations {
    fn drop(&mut self) {
        self.start_close();
    }
}

#[derive(uniffi::Object)]
pub struct AsterTurnReader {
    inner: Arc<aster_ui::TurnReader>,
}
#[uniffi::export]
impl AsterTurnReader {
    pub fn states(&self) -> BoxStream<'static, Result<ChatTurnState, AsterError>> {
        Box::pin(self.inner.states().map(|v| Ok(v.into())))
    }
    pub fn current(&self) -> ChatTurnState {
        self.inner.current().into()
    }
    pub async fn page(
        &self,
        cursor: Option<ChatEntryCursor>,
        limit: u32,
    ) -> Result<ChatTurnState, AsterError> {
        Ok(self.inner.page(cursor.map(Into::into), limit).await?.into())
    }
    pub async fn page_after_entry(
        &self,
        entry_id: String,
        limit: u32,
    ) -> Result<ChatTurnState, AsterError> {
        Ok(self.inner.page_after_entry(entry_id, limit).await?.into())
    }
    pub async fn close(&self) -> Result<(), AsterError> {
        self.inner.close().await.map_err(Into::into)
    }
}

#[derive(uniffi::Object)]
pub struct AsterConversationActions {
    inner: Arc<aster_ui::ConversationActions>,
}
#[uniffi::export]
impl AsterConversationActions {
    pub async fn create_task(
        self: Arc<Self>,
        command_id: String,
        title: String,
        project_id: String,
        model: Option<String>,
    ) -> Result<Arc<AsterPreparedCommand>, AsterError> {
        let inner = self
            .inner
            .create_task(command_id, title, project_id, model)
            .await?;
        Ok(Arc::new(AsterPreparedCommand {
            inner,
            _actions: self,
        }))
    }
    pub async fn send(
        self: Arc<Self>,
        command_id: String,
        conversation_id: String,
        cause_item_id: Option<String>,
        text: String,
        document_ids: Vec<String>,
    ) -> Result<Arc<AsterPreparedCommand>, AsterError> {
        let inner = self
            .inner
            .send(
                command_id,
                conversation_id,
                cause_item_id,
                text,
                document_ids,
            )
            .await?;
        Ok(Arc::new(AsterPreparedCommand {
            inner,
            _actions: self,
        }))
    }
    pub async fn steer(
        self: Arc<Self>,
        command_id: String,
        conversation_id: String,
        cause_item_id: Option<String>,
        text: String,
        target: ChatTurnTarget,
    ) -> Result<Arc<AsterPreparedCommand>, AsterError> {
        let inner = self
            .inner
            .steer(
                command_id,
                conversation_id,
                cause_item_id,
                text,
                target.try_into()?,
            )
            .await?;
        Ok(Arc::new(AsterPreparedCommand {
            inner,
            _actions: self,
        }))
    }
    pub fn interrupt(
        self: Arc<Self>,
        command_id: String,
        conversation_id: String,
        target: ChatTurnTarget,
    ) -> Result<Arc<AsterPreparedCommand>, AsterError> {
        let inner = self
            .inner
            .interrupt(command_id, conversation_id, target.try_into()?)?;
        Ok(Arc::new(AsterPreparedCommand {
            inner,
            _actions: self,
        }))
    }
    pub fn respond_approval(
        self: Arc<Self>,
        command_id: String,
        conversation_id: String,
        token: ChatRequestToken,
        response: ChatApprovalResponse,
    ) -> Result<Arc<AsterPreparedCommand>, AsterError> {
        let inner = self.inner.respond_approval(
            command_id,
            conversation_id,
            token.try_into()?,
            response.into(),
        )?;
        Ok(Arc::new(AsterPreparedCommand {
            inner,
            _actions: self,
        }))
    }
    pub fn respond_input(
        self: Arc<Self>,
        command_id: String,
        conversation_id: String,
        token: ChatRequestToken,
        answers: Vec<ChatAnswer>,
    ) -> Result<Arc<AsterPreparedCommand>, AsterError> {
        let inner = self.inner.respond_input(
            command_id,
            conversation_id,
            token.try_into()?,
            crate::conversation_requests::answers(answers)?,
        )?;
        Ok(Arc::new(AsterPreparedCommand {
            inner,
            _actions: self,
        }))
    }
    pub async fn receipts(&self, after: u64, limit: u32) -> Result<ChatReceiptPage, AsterError> {
        let page = self.inner.receipts(after, limit).await?;
        Ok(ChatReceiptPage {
            entries: page.entries.into_iter().map(Into::into).collect(),
            through: page.through,
            has_more: page.has_more,
        })
    }
    pub async fn requests(&self) -> Result<Vec<ChatPendingRequest>, AsterError> {
        Ok(self
            .inner
            .requests()
            .await?
            .into_iter()
            .map(Into::into)
            .collect())
    }
    pub fn changes(&self) -> BoxStream<'static, Result<ChatExecutionChange, AsterError>> {
        Box::pin(self.inner.changes().map(|v| {
            v.map(|v| ChatExecutionChange {
                revision: v.revision,
                closed: v.closed,
                failure: v.failure.map(|v| aster_ui::UiError::from(v).into()),
            })
            .map_err(Into::into)
        }))
    }
    pub async fn reconcile(&self, conversation_id: String) -> Result<(), AsterError> {
        self.inner
            .reconcile(conversation_id)
            .await
            .map_err(Into::into)
    }
    pub async fn close(&self) -> Result<(), AsterError> {
        self.inner.close().await.map_err(Into::into)
    }
}

#[derive(uniffi::Object)]
pub struct AsterPreparedCommand {
    inner: Arc<aster_ui::PreparedCommand>,
    _actions: Arc<AsterConversationActions>,
}
#[uniffi::export]
impl AsterPreparedCommand {
    pub fn current(&self) -> ChatCommandState {
        self.inner.current().into()
    }
    pub fn states(&self) -> BoxStream<'static, Result<ChatCommandState, AsterError>> {
        Box::pin(self.inner.states().map(|v| Ok(v.into())))
    }
    pub async fn submit(&self) -> Result<ChatReceipt, AsterError> {
        Ok(self.inner.submit().await?.into())
    }
    pub async fn submit_relay(&self) -> Result<ChatRelayReceipt, AsterError> {
        Ok(self.inner.submit_relay().await?.into())
    }
    pub async fn withdraw(&self) -> Result<ChatWithdrawal, AsterError> {
        use aster_client::execution::command::Withdrawal;
        Ok(match self.inner.withdraw().await? {
            Withdrawal::Withdrawn(receipt) => ChatWithdrawal {
                too_late: false,
                receipt: receipt.into(),
            },
            Withdrawal::TooLate(receipt) => ChatWithdrawal {
                too_late: true,
                receipt: receipt.into(),
            },
        })
    }
    pub async fn withdraw_relay(&self) -> Result<ChatRelayReceipt, AsterError> {
        Ok(self.inner.withdraw_relay().await?.into())
    }
    pub async fn close(&self) -> Result<(), AsterError> {
        self.inner.close().await.map_err(Into::into)
    }
}
