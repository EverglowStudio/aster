//! Thin typed actions over the library runtime or the daemon-owned Unix runtime.
use crate::*;
use futures::StreamExt;
use std::sync::Arc;
use uniffi::async_runtime::BoxStream;

enum Actions {
    Local(Arc<aster_ui::RuntimeActions>),
    Daemon(Arc<aster_ui::DaemonActions>),
}
#[derive(uniffi::Object)]
pub struct AsterDurableConversationActions {
    inner: Actions,
}
macro_rules! call {
    ($this:ident, $method:ident($($arg:expr),* $(,)?)) => {
        match &$this.inner { Actions::Local(inner) => inner.$method($($arg),*), Actions::Daemon(inner) => inner.$method($($arg),*) }
    };
}
macro_rules! call_async {
    ($this:ident, $method:ident($($arg:expr),* $(,)?)) => {
        match &$this.inner { Actions::Local(inner) => inner.$method($($arg),*).await, Actions::Daemon(inner) => inner.$method($($arg),*).await }
    };
}
impl AsterDurableConversationActions {
    pub(super) fn borrow(runtime: Arc<aster_ui::CommandRuntime>) -> Result<Arc<Self>, AsterError> {
        Ok(Arc::new(Self {
            inner: Actions::Local(aster_ui::ConversationActions::borrow_runtime(runtime)?),
        }))
    }
    pub(super) async fn daemon(
        daemon: aster_client::DaemonClient,
    ) -> Result<Arc<Self>, AsterError> {
        Ok(Arc::new(Self {
            inner: Actions::Daemon(aster_ui::DaemonActions::open(daemon).await?),
        }))
    }
    fn daemon_actions(&self) -> Result<&aster_ui::DaemonActions, AsterError> {
        match &self.inner {
            Actions::Daemon(inner) => Ok(inner),
            Actions::Local(_) => Err(weft_core::ConnectError::failed_precondition(
                "Owner receipt pages and reconciliation require the local daemon connection.",
            )
            .into()),
        }
    }
}
#[uniffi::export]
impl AsterDurableConversationActions {
    /// Complete observation; its sequence invalidates outbox and owner receipt reads.
    pub fn snapshot(&self) -> ChatCommandRuntimeSnapshot {
        call!(self, snapshot()).into()
    }
    pub fn watch(&self) -> BoxStream<'static, Result<ChatCommandRuntimeSnapshot, AsterError>> {
        Box::pin(call!(self, watch()).map(|value| value.map(Into::into).map_err(Into::into)))
    }
    pub async fn query(&self, command_id: String) -> Result<Option<ChatOutboxEntry>, AsterError> {
        Ok(call_async!(self, query(command_id))?.map(Into::into))
    }
    pub async fn page(&self, after: u64, limit: u32) -> Result<ChatOutboxPage, AsterError> {
        Ok(call_async!(self, page(after, limit))?.into())
    }
    /// Unix owner receipts, including commands from other clients. This cursor
    /// is independent of the local outbox; mobile retains its existing outbox API.
    pub async fn receipts(&self, after: u64, limit: u32) -> Result<ChatReceiptPage, AsterError> {
        let page = self.daemon_actions()?.receipts(after, limit).await?;
        Ok(ChatReceiptPage {
            entries: page.entries.into_iter().map(Into::into).collect(),
            through: page.through,
            has_more: page.has_more,
        })
    }
    /// Explicit Unix owner readback of its original thread. Unknown is never resent.
    pub async fn reconcile(&self, conversation_id: String) -> Result<(), AsterError> {
        self.daemon_actions()?
            .reconcile(conversation_id)
            .await
            .map_err(Into::into)
    }
    /// Success commits preparation in the runtime's Owner, before any User Item.
    pub async fn create_task(
        &self,
        command_id: String,
        title: String,
        project_id: String,
        model: Option<String>,
    ) -> Result<ChatOutboxEntry, AsterError> {
        Ok(call_async!(self, create_task(command_id, title, project_id, model))?.into())
    }
    pub async fn send(
        &self,
        command_id: String,
        conversation_id: String,
        cause_item_id: Option<String>,
        text: String,
        document_ids: Vec<String>,
    ) -> Result<ChatOutboxEntry, AsterError> {
        Ok(call_async!(
            self,
            send(
                command_id,
                conversation_id,
                cause_item_id,
                text,
                document_ids
            )
        )?
        .into())
    }
    pub async fn steer(
        &self,
        command_id: String,
        conversation_id: String,
        cause_item_id: Option<String>,
        text: String,
        target: ChatTurnTarget,
    ) -> Result<ChatOutboxEntry, AsterError> {
        Ok(call_async!(
            self,
            steer(
                command_id,
                conversation_id,
                cause_item_id,
                text,
                target.try_into()?
            )
        )?
        .into())
    }
    pub async fn interrupt(
        &self,
        command_id: String,
        conversation_id: String,
        target: ChatTurnTarget,
    ) -> Result<ChatOutboxEntry, AsterError> {
        Ok(call_async!(
            self,
            interrupt(command_id, conversation_id, target.try_into()?)
        )?
        .into())
    }
    pub async fn respond_approval(
        &self,
        command_id: String,
        conversation_id: String,
        token: ChatRequestToken,
        response: ChatApprovalResponse,
    ) -> Result<ChatOutboxEntry, AsterError> {
        Ok(call_async!(
            self,
            respond_approval(
                command_id,
                conversation_id,
                token.try_into()?,
                response.into()
            )
        )?
        .into())
    }
    pub async fn respond_input(
        &self,
        command_id: String,
        conversation_id: String,
        token: ChatRequestToken,
        answers: Vec<ChatAnswer>,
    ) -> Result<ChatOutboxEntry, AsterError> {
        Ok(call_async!(
            self,
            respond_input(
                command_id,
                conversation_id,
                token.try_into()?,
                crate::conversation_requests::answers(answers)?
            )
        )?
        .into())
    }
    pub async fn withdraw(&self, command_id: String) -> Result<ChatOutboxEntry, AsterError> {
        Ok(call_async!(self, withdraw(command_id))?.into())
    }
    /// Refresh recorded facts only; does not reconcile an original thread or resend Unknown.
    pub fn refresh(&self) -> Result<(), AsterError> {
        call!(self, refresh()).map_err(Into::into)
    }
    /// Drains this view's RPC calls. Does not stop the library or daemon runtime.
    pub async fn close(&self) -> Result<(), AsterError> {
        call_async!(self, close()).map_err(Into::into)
    }
}
