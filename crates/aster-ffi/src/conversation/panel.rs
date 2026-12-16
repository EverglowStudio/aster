use super::*;
use aster_ui::CommandAction;

#[derive(Clone, Debug, uniffi::Record)]
pub struct ChatCommandPanelState {
    pub runtime: ChatCommandRuntimeSnapshot,
    pub outbox: Vec<ChatOutboxEntry>,
    pub owner_receipts: Vec<ChatReceipt>,
    pub owner_only: Vec<ChatReceipt>,
    pub has_more_outbox: bool,
    pub has_more_owner: bool,
    pub has_owner_page: bool,
    pub available: bool,
    pub can_submit: bool,
    pub can_prepare: bool,
    pub steer: Option<ChatTurnTarget>,
    pub unconfirmed: Option<String>,
    pub busy: bool,
    pub refreshing: bool,
    pub closed: bool,
    pub error: Option<DocumentErrorInfo>,
    pub accepted_draft: Option<String>,
}

impl From<aster_ui::CommandPanelState> for ChatCommandPanelState {
    fn from(value: aster_ui::CommandPanelState) -> Self {
        let receipt = |row| ChatReceipt::project(row, Some(&value));
        Self {
            available: value.available(),
            can_submit: value.can_submit(),
            can_prepare: value.can_prepare(),
            has_owner_page: value.has_owner_page,
            owner_only: value.owner_only().cloned().map(receipt).collect(),
            has_more_outbox: value.outbox.has_more,
            has_more_owner: value.owner.has_more,
            outbox: value
                .outbox
                .entries
                .iter()
                .cloned()
                .map(|row| ChatOutboxEntry::project(row, Some(&value)))
                .collect(),
            owner_receipts: value.owner.entries.iter().cloned().map(receipt).collect(),
            runtime: Arc::unwrap_or_clone(value.runtime).into(),
            steer: value.steer.map(Into::into),
            unconfirmed: value.unconfirmed,
            busy: value.busy,
            refreshing: value.refreshing,
            closed: value.closed,
            error: value.error,
            accepted_draft: value.accepted_draft,
        }
    }
}

#[derive(uniffi::Object)]
pub struct AsterCommandPanel {
    inner: Arc<aster_ui::CommandPanel>,
    _scope: Arc<durable::DurableScope>,
}

#[uniffi::export]
impl AsterDurableConversationActions {
    pub fn panel(&self, execution_node: String) -> Result<Arc<AsterCommandPanel>, AsterError> {
        let mut panel = self.scope.panel.lock().unwrap();
        if self.scope.closed.get().is_some() {
            return Err(aster_ui::UiError::closed().into());
        }
        if let Some(current) = self.panel.get() {
            current.inner.check_binding(&execution_node)?;
            return Ok(current.clone());
        }
        let inner = Arc::new(aster_ui::CommandPanel::open(
            self.scope.inner.clone(),
            &execution_node,
            self.metrics.clone(),
            self.notices.clone(),
        )?);
        *panel = Some(inner.clone());
        Ok(self
            .panel
            .get_or_init(|| {
                Arc::new(AsterCommandPanel {
                    inner,
                    _scope: self.scope.clone(),
                })
            })
            .clone())
    }
}

#[uniffi::export]
impl AsterCommandPanel {
    pub fn states(&self) -> BoxStream<'static, Result<ChatCommandPanelState, AsterError>> {
        Box::pin(self.inner.states().map(|state| Ok(state.into())))
    }

    pub fn current(&self) -> ChatCommandPanelState {
        self.inner.current().into()
    }

    pub fn can_bind(&self, execution_node: String) -> bool {
        self.inner.check_binding(&execution_node).is_ok()
    }
    pub fn select(&self, conversation_id: Option<String>) {
        self.inner.select(conversation_id);
    }
    pub fn steer(&self, target: Option<ChatTurnTarget>) -> Result<(), AsterError> {
        self.inner.steer(target.map(TryInto::try_into).transpose()?);
        Ok(())
    }
    pub fn can_control(&self, target: ChatTurnTarget) -> bool {
        target
            .try_into()
            .is_ok_and(|target| self.inner.current().can_control(&target))
    }
    pub fn can_answer(&self, conversation_id: String, token: ChatRequestToken) -> bool {
        token
            .try_into()
            .is_ok_and(|token| self.inner.current().can_answer(&conversation_id, &token))
    }
    pub fn refresh(&self) -> Result<(), AsterError> {
        self.inner.refresh().map_err(Into::into)
    }
    pub fn next_outbox(&self) {
        self.inner.next_outbox();
    }
    pub fn next_owner(&self) {
        self.inner.next_owner();
    }
    pub fn dismiss_notice(&self) {
        self.inner.dismiss();
    }
    pub fn check_original(&self, command_id: String) -> Result<bool, AsterError> {
        Ok(self.inner.submit(CommandAction::Query(command_id))?)
    }
    pub fn create_task(
        &self,
        project: LibraryProject,
        title: String,
        model: Option<String>,
    ) -> Result<bool, AsterError> {
        Ok(self.inner.submit(CommandAction::Create {
            node: project.execution_node_id,
            project: project.project_id,
            title,
            model,
        })?)
    }
    pub fn send(
        &self,
        conversation: ChatConversation,
        text: String,
        target: Option<ChatTurnTarget>,
        draft: String,
    ) -> Result<bool, AsterError> {
        Ok(self.inner.submit(CommandAction::Message {
            node: conversation.execution_node_id,
            conversation: conversation.item_id,
            text,
            target: target.map(TryInto::try_into).transpose()?,
            draft,
        })?)
    }
    pub fn interrupt(
        &self,
        conversation_id: String,
        target: ChatTurnTarget,
    ) -> Result<bool, AsterError> {
        Ok(self.inner.submit(CommandAction::Stop {
            conversation: conversation_id,
            target: target.try_into()?,
        })?)
    }
    pub fn respond_approval(
        &self,
        conversation_id: String,
        token: ChatRequestToken,
        response: ChatApprovalResponse,
    ) -> Result<bool, AsterError> {
        Ok(self.inner.submit(CommandAction::Approval {
            conversation: conversation_id,
            token: token.try_into()?,
            response: response.into(),
        })?)
    }
    pub fn respond_input(
        &self,
        conversation_id: String,
        token: ChatRequestToken,
        answers: Vec<ChatAnswer>,
    ) -> Result<bool, AsterError> {
        Ok(self.inner.submit(CommandAction::Input {
            conversation: conversation_id,
            token: token.try_into()?,
            answers: crate::conversation_requests::answers(answers)?,
        })?)
    }
    pub fn withdraw(&self, command_id: String) -> Result<bool, AsterError> {
        Ok(self.inner.submit(CommandAction::Withdraw(command_id))?)
    }
    pub fn check_receipt(&self, action: ChatReceiptAction) -> Result<bool, AsterError> {
        Ok(self.inner.submit(CommandAction::Receipt(action))?)
    }
    pub async fn close(&self) -> Result<(), AsterError> {
        self.inner.close().await.map_err(Into::into)
    }
}
