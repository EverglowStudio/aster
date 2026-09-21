//! Thin bindings for the library-owned durable queue. No envelope or response cache lives here.
use crate::*;
use futures::StreamExt;
use std::sync::Arc;
use uniffi::async_runtime::BoxStream;

#[derive(uniffi::Object)]
pub struct AsterDurableConversationActions {
    inner: Arc<aster_ui::RuntimeActions>,
}

impl AsterDurableConversationActions {
    pub(super) fn borrow(runtime: Arc<aster_ui::CommandRuntime>) -> Result<Arc<Self>, AsterError> {
        Ok(Arc::new(Self {
            inner: aster_ui::ConversationActions::borrow_runtime(runtime)?,
        }))
    }
}

#[uniffi::export]
impl AsterDurableConversationActions {
    /// A complete coalesced observation; its sequence only wakes outbox readers.
    pub fn snapshot(&self) -> ChatCommandRuntimeSnapshot {
        self.inner.snapshot().into()
    }

    pub fn watch(&self) -> BoxStream<'static, Result<ChatCommandRuntimeSnapshot, AsterError>> {
        Box::pin(
            self.inner
                .watch()
                .map(|value| value.map(Into::into).map_err(Into::into)),
        )
    }

    pub async fn query(&self, command_id: String) -> Result<Option<ChatOutboxEntry>, AsterError> {
        Ok(self.inner.query(command_id).await?.map(Into::into))
    }

    /// Use the returned through cursor; the runtime snapshot sequence is unrelated.
    pub async fn page(&self, after: u64, limit: u32) -> Result<ChatOutboxPage, AsterError> {
        Ok(self.inner.page(after, limit).await?.into())
    }

    /// Success records local intent; Preparing may have no digest or conversation identity yet.
    pub async fn create_task(
        &self,
        command_id: String,
        title: String,
        project_id: String,
        model: Option<String>,
    ) -> Result<ChatOutboxEntry, AsterError> {
        Ok(self
            .inner
            .create_task(command_id, title, project_id, model)
            .await?
            .into())
    }

    pub async fn send(
        &self,
        command_id: String,
        conversation_id: String,
        cause_item_id: Option<String>,
        text: String,
        document_ids: Vec<String>,
    ) -> Result<ChatOutboxEntry, AsterError> {
        Ok(self
            .inner
            .send(
                command_id,
                conversation_id,
                cause_item_id,
                text,
                document_ids,
            )
            .await?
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
        Ok(self
            .inner
            .steer(
                command_id,
                conversation_id,
                cause_item_id,
                text,
                target.try_into()?,
            )
            .await?
            .into())
    }

    pub async fn interrupt(
        &self,
        command_id: String,
        conversation_id: String,
        target: ChatTurnTarget,
    ) -> Result<ChatOutboxEntry, AsterError> {
        Ok(self
            .inner
            .interrupt(command_id, conversation_id, target.try_into()?)
            .await?
            .into())
    }

    pub async fn respond_approval(
        &self,
        command_id: String,
        conversation_id: String,
        token: ChatRequestToken,
        response: ChatApprovalResponse,
    ) -> Result<ChatOutboxEntry, AsterError> {
        Ok(self
            .inner
            .respond_approval(
                command_id,
                conversation_id,
                token.try_into()?,
                response.into(),
            )
            .await?
            .into())
    }

    pub async fn respond_input(
        &self,
        command_id: String,
        conversation_id: String,
        token: ChatRequestToken,
        answers: Vec<ChatAnswer>,
    ) -> Result<ChatOutboxEntry, AsterError> {
        Ok(self
            .inner
            .respond_input(
                command_id,
                conversation_id,
                token.try_into()?,
                crate::conversation_requests::answers(answers)?,
            )
            .await?
            .into())
    }

    /// Local withdrawal intent and the owner's eventual decision stay separate.
    pub async fn withdraw(&self, command_id: String) -> Result<ChatOutboxEntry, AsterError> {
        Ok(self.inner.withdraw(command_id).await?.into())
    }

    /// Wakes bounded reads/reconciliation; it does not authorize an uncertain replay.
    pub fn refresh(&self) -> Result<(), AsterError> {
        self.inner.refresh().map_err(Into::into)
    }

    /// Ends this view only. The library continues to own preparation, delivery and recovery.
    pub async fn close(&self) -> Result<(), AsterError> {
        self.inner.close().await.map_err(Into::into)
    }
}
