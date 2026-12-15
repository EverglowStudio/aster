use super::*;

/// One frame covers both metadata and the bodies of its current turn window.
#[derive(Clone, Debug, uniffi::Record)]
pub struct ChatWindowState {
    pub execution_node: Option<String>,
    pub conversations: Vec<ChatConversation>,
    pub next_conversation: Option<String>,
    pub project: Option<LibraryProject>,
    pub selected: Option<ChatConversation>,
    pub turns: Vec<ChatTurnRow>,
    pub next_turn: Option<String>,
    pub bodies: Vec<ChatTurnState>,
    pub window: u64,
    pub loading: bool,
    pub closed: bool,
    pub error: Option<DocumentErrorInfo>,
    pub cleanup_error: Option<DocumentErrorInfo>,
}

impl From<aster_ui::TurnRow> for ChatTurnRow {
    fn from(v: aster_ui::TurnRow) -> Self {
        Self {
            turn: v.summary.record.into(),
            edge_id: v.summary.edge_id,
            position: v.summary.position,
            body: v.body.into(),
        }
    }
}

impl From<aster_ui::WindowState> for ChatWindowState {
    fn from(v: aster_ui::WindowState) -> Self {
        Self {
            execution_node: v.execution_node(),
            conversations: v.conversations.into_iter().map(Into::into).collect(),
            next_conversation: v.next_conversation,
            project: v.project,
            selected: v.selected.map(Into::into),
            turns: v.turns.into_iter().map(Into::into).collect(),
            next_turn: v.next_turn,
            bodies: v
                .bodies
                .into_values()
                .map(|body| Arc::unwrap_or_clone(body).into())
                .collect(),
            window: v.window,
            loading: v.loading,
            closed: v.closed,
            error: v.error,
            cleanup_error: v.cleanup_error,
        }
    }
}

#[derive(uniffi::Object)]
pub struct AsterConversationWindow {
    inner: aster_ui::ConversationWindow,
}

#[uniffi::export]
impl AsterConversations {
    pub fn window(&self) -> Result<Arc<AsterConversationWindow>, AsterError> {
        let mut current = self.window.lock().unwrap();
        self.ensure_open()?;
        if let Some(window) = &*current
            && !window.inner.current().closed
        {
            return Ok(window.clone());
        }
        let window = Arc::new(AsterConversationWindow {
            inner: aster_ui::ConversationWindow::open(self.ui.clone(), self.select_bodies)?,
        });
        *current = Some(window.clone());
        Ok(window)
    }
}

#[uniffi::export]
impl AsterConversationWindow {
    pub fn states(&self) -> BoxStream<'static, Result<ChatWindowState, AsterError>> {
        Box::pin(self.inner.states().map(|s| Ok(s.into())))
    }
    pub fn current(&self) -> ChatWindowState {
        self.inner.current().into()
    }
    pub fn select(&self, item_id: Option<String>) {
        self.inner.select(item_id);
    }
    pub fn use_project(&self, project: LibraryProject) {
        self.inner.project(project);
    }
    pub fn refresh(&self) {
        self.inner.refresh();
    }
    pub fn next_conversations(&self) {
        self.inner.next_conversations();
    }
    pub fn first_turns(&self) {
        self.inner.first_turns();
    }
    pub fn latest_turns(&self) {
        self.inner.latest_turns();
    }
    pub fn next_turns(&self) {
        self.inner.next_turns();
    }
    pub fn reload_bodies(&self) {
        self.inner.reload_bodies();
    }
    pub fn entry(&self, window: u64, item: String, after: Option<String>) {
        self.inner.entry(window, item, after);
    }
    pub async fn close(&self) -> Result<(), AsterError> {
        self.inner.close().await.map_err(Into::into)
    }
}
