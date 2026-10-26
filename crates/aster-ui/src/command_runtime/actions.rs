use super::*;
use aster_client::{
    execution::command::{ApprovalResponse, Command},
    outgoing::Preparation,
};
use aster_codex_protocol::{Answers, ServerRequestToken, TurnTarget};
use futures::stream::BoxStream;
use weft_core::CancellationToken;

/// A view lifetime only. Started mutations are owned and drained by the runtime.
pub struct RuntimeActions {
    runtime: Arc<CommandRuntime>,
    stop: CancellationToken,
}

impl RuntimeActions {
    pub(crate) fn new(runtime: Arc<CommandRuntime>) -> Result<Arc<Self>> {
        runtime.inner.ensure_open()?;
        Ok(Arc::new(Self {
            runtime,
            stop: CancellationToken::new(),
        }))
    }

    fn ensure_open(&self) -> Result<()> {
        if self.stop.is_cancelled() {
            return Err(UiError::closed());
        }
        self.runtime.inner.ensure_open()
    }

    pub fn target(&self) -> RelayTarget {
        self.runtime.target()
    }

    pub fn snapshot(&self) -> RuntimeSnapshot {
        let mut state = self.runtime.snapshot();
        if self.stop.is_cancelled() {
            state.closed = true;
            state.live = None;
        }
        state
    }

    /// Initial full snapshot followed by coalesced full snapshots. Durable
    /// changes advance sequence; use query/page to read their committed facts.
    pub fn watch(&self) -> BoxStream<'static, Result<RuntimeSnapshot>> {
        observe::subscribe(self.runtime.inner.clone(), self.stop.clone())
    }

    pub async fn query(&self, command_id: String) -> Result<Option<OutboxEntry>> {
        self.ensure_open()?;
        let inner = self.runtime.inner.clone();
        self.runtime
            .inner
            .operations
            .run(async move {
                let entry = inner.store.query(&command_id).await?;
                if entry
                    .as_ref()
                    .is_some_and(|entry| entry.target != inner.target)
                {
                    return Err(UiError::new(
                        "PermissionDenied",
                        "outgoing execution target mismatch",
                    ));
                }
                Ok(entry)
            })
            .await
    }

    pub async fn page(&self, after: u64, limit: u32) -> Result<OutboxPage> {
        self.ensure_open()?;
        let inner = self.runtime.inner.clone();
        self.runtime
            .inner
            .operations
            .run(async move {
                let mut page = inner.store.page(after, limit).await?;
                // Keep the storage cursor even when this target has an empty page.
                page.entries.retain(|entry| entry.target == inner.target);
                Ok(page)
            })
            .await
    }

    /// Commits preparation before the worker creates any conversation or body.
    /// Success means local persistence, not relay acceptance or owner execution.
    pub async fn create_task(
        &self,
        command_id: String,
        title: String,
        project_id: String,
        model: Option<String>,
    ) -> Result<OutboxEntry> {
        self.prepare(
            command_id,
            Preparation::CreateTask {
                title,
                project_id,
                model,
            },
        )
        .await
    }

    pub async fn send(
        &self,
        command_id: String,
        conversation_id: String,
        cause_item_id: Option<String>,
        text: String,
        document_ids: Vec<String>,
    ) -> Result<OutboxEntry> {
        self.prepare(
            command_id,
            Preparation::Send {
                conversation_id,
                cause_item_id,
                text,
                document_ids,
            },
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
    ) -> Result<OutboxEntry> {
        self.prepare(
            command_id,
            Preparation::Steer {
                conversation_id,
                cause_item_id,
                text,
                target,
            },
        )
        .await
    }

    pub async fn prepare(
        &self,
        command_id: String,
        preparation: Preparation,
    ) -> Result<OutboxEntry> {
        self.ensure_open()?;
        let inner = self.runtime.inner.clone();
        self.runtime
            .inner
            .operations
            .run(async move {
                let entry = inner
                    .store
                    .begin_prepare(command_id, inner.target.clone(), preparation)
                    .await
                    .map_err(UiError::write)?;
                inner.changed();
                inner.wake.notify_one();
                Ok(entry)
            })
            .await
    }

    pub async fn interrupt(
        &self,
        command_id: String,
        conversation_id: String,
        target: TurnTarget,
    ) -> Result<OutboxEntry> {
        self.control(command_id, conversation_id, Command::Interrupt { target })
            .await
    }

    pub async fn respond_approval(
        &self,
        command_id: String,
        conversation_id: String,
        token: ServerRequestToken,
        response: ApprovalResponse,
    ) -> Result<OutboxEntry> {
        self.control(
            command_id,
            conversation_id,
            Command::RespondApproval { token, response },
        )
        .await
    }

    pub async fn respond_input(
        &self,
        command_id: String,
        conversation_id: String,
        token: ServerRequestToken,
        answers: Answers,
    ) -> Result<OutboxEntry> {
        self.control(
            command_id,
            conversation_id,
            Command::RespondInput { token, answers },
        )
        .await
    }

    pub async fn control(
        &self,
        command_id: String,
        conversation_id: String,
        command: Command,
    ) -> Result<OutboxEntry> {
        if !matches!(
            command,
            Command::Interrupt { .. }
                | Command::RespondApproval { .. }
                | Command::RespondInput { .. }
        ) {
            return Err(UiError::new("InvalidArgument", "invalid durable control"));
        }
        self.ensure_open()?;
        let inner = self.runtime.inner.clone();
        self.runtime
            .inner
            .operations
            .run(
                async move { prepare::control(&inner, command_id, conversation_id, command).await },
            )
            .await
    }

    /// The local intent commits first. Only an owner fact can report Withdrawn
    /// or TooLate; a relay tombstone alone is never an owner decision.
    pub async fn withdraw(&self, command_id: String) -> Result<OutboxEntry> {
        self.ensure_open()?;
        let inner = self.runtime.inner.clone();
        self.runtime
            .inner
            .operations
            .run(async move {
                let existing = inner
                    .store
                    .query(&command_id)
                    .await?
                    .ok_or_else(|| UiError::new("NotFound", "outgoing command not found"))?;
                if existing.target != inner.target {
                    return Err(UiError::new(
                        "PermissionDenied",
                        "outgoing execution target mismatch",
                    ));
                }
                // A command's target is immutable, so this read fences the
                // durable intent even when another local operation runs next.
                let entry = inner
                    .store
                    .request_withdraw(&command_id)
                    .await
                    .map_err(UiError::write)?;
                inner.discard_response(&command_id);
                inner.changed();
                inner.wake.notify_one();
                Ok(entry)
            })
            .await
    }

    /// A bounded read/reconciliation wake, never permission to replay an
    /// uncertain command or to reconstruct a response whose payload was lost.
    pub fn refresh(&self) -> Result<()> {
        self.ensure_open()?;
        self.runtime.inner.wake.notify_one();
        Ok(())
    }

    pub async fn close(&self) -> Result<()> {
        self.stop.cancel();
        Ok(())
    }
}

impl Drop for RuntimeActions {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}
