use super::*;
use aster_client::execution::command::ApprovalResponse;
use aster_codex_protocol::Answers;
use futures::{StreamExt, stream::BoxStream};
use std::sync::Mutex;
use tokio::sync::watch;
use weft_core::{CancellationToken, relay::RelayTarget};

#[derive(Clone)]
pub enum CommandEndpoint {
    Local(Arc<RuntimeActions>),
    Daemon(Arc<DaemonActions>),
}

macro_rules! call {
    ($this:expr, $method:ident($($arg:expr),* $(,)?)) => {
        match $this {
            CommandEndpoint::Local(inner) => inner.$method($($arg),*).await,
            CommandEndpoint::Daemon(inner) => inner.$method($($arg),*).await,
        }
    }
}

/// Text and response payloads stay with the admitted operation, outside the Store.
pub enum CommandAction {
    Create {
        node: String,
        title: String,
        project: String,
        model: Option<String>,
    },
    Message {
        node: String,
        conversation: String,
        text: String,
        target: Option<TurnTarget>,
        draft: String,
    },
    Stop {
        conversation: String,
        target: TurnTarget,
    },
    Approval {
        conversation: String,
        token: ServerRequestToken,
        response: ApprovalResponse,
    },
    Input {
        conversation: String,
        token: ServerRequestToken,
        answers: Answers,
    },
    Withdraw(String),
    Receipt(ReceiptAction),
    Query(String),
}

impl CommandAction {
    fn access(&self) -> Access {
        match self {
            Self::Create { node, title, .. } => Access::Create {
                node: node.clone(),
                valid_title: !title.trim().is_empty(),
            },
            Self::Message {
                node,
                conversation,
                text,
                target,
                draft,
            } => Access::Message {
                node: node.clone(),
                conversation: conversation.clone(),
                target: target.clone(),
                has_text: !text.trim().is_empty(),
                draft: draft.clone(),
            },
            Self::Stop {
                conversation,
                target,
            } => Access::Stop {
                conversation: conversation.clone(),
                target: target.clone(),
            },
            Self::Approval {
                conversation,
                token,
                ..
            }
            | Self::Input {
                conversation,
                token,
                ..
            } => Access::Respond {
                conversation: conversation.clone(),
                token: token.clone(),
            },
            Self::Withdraw(id) => Access::Withdraw(id.clone()),
            Self::Receipt(action) => Access::Receipt(action.clone()),
            Self::Query(id) => Access::Query(id.clone()),
        }
    }
}

impl CommandEndpoint {
    fn current(&self) -> RuntimeSnapshot {
        let mut snapshot = match self {
            Self::Local(handle) => handle.snapshot(),
            Self::Daemon(handle) => handle.snapshot(),
        };
        if snapshot.current_live().is_none() {
            snapshot.live = None;
        }
        snapshot
    }

    fn watch(&self) -> BoxStream<'static, Result<RuntimeSnapshot>> {
        match self {
            Self::Local(handle) => handle.watch(),
            Self::Daemon(handle) => handle.watch(),
        }
    }

    fn refresh(&self) -> Result<()> {
        match self {
            Self::Local(handle) => handle.refresh(),
            Self::Daemon(handle) => handle.refresh(),
        }
    }

    async fn read(&self, position: Position) -> Result<(Arc<OutboxPage>, Arc<CommandPage>)> {
        let outbox = call!(self, page(position.outbox, MAX_PAGE))?;
        let owner = match self {
            Self::Daemon(handle) => handle.receipts(position.owner, MAX_PAGE).await?,
            Self::Local(_) => CommandPage {
                entries: vec![],
                through: 0,
                has_more: false,
            },
        };
        Ok((Arc::new(outbox), Arc::new(owner)))
    }

    async fn execute(&self, id: String, action: CommandAction) -> Result<bool> {
        match action {
            CommandAction::Create {
                title,
                project,
                model,
                ..
            } => {
                call!(self, create_task(id, title, project, model))?;
            }
            CommandAction::Message {
                conversation,
                text,
                target,
                ..
            } => {
                match target {
                    Some(target) => call!(self, steer(id, conversation, None, text, target))?,
                    None => call!(self, send(id, conversation, None, text, vec![]))?,
                };
            }
            CommandAction::Stop {
                conversation,
                target,
            } => {
                call!(self, interrupt(id, conversation, target))?;
            }
            CommandAction::Approval {
                conversation,
                token,
                response,
            } => {
                call!(self, respond_approval(id, conversation, token, response))?;
            }
            CommandAction::Input {
                conversation,
                token,
                answers,
            } => {
                call!(self, respond_input(id, conversation, token, answers))?;
            }
            CommandAction::Withdraw(command) => {
                call!(self, withdraw(command))?;
            }
            CommandAction::Receipt(ReceiptAction::RefreshFacts { .. }) => self.refresh()?,
            CommandAction::Receipt(ReceiptAction::ReconcileOriginal {
                conversation_id, ..
            }) => {
                let Self::Daemon(handle) = self else {
                    return Err(UiError::new(
                        "PermissionDenied",
                        "Reconciliation requires the execution owner",
                    ));
                };
                handle.reconcile(conversation_id).await?;
            }
            CommandAction::Query(command) => return Ok(call!(self, query(command))?.is_some()),
        }
        Ok(true)
    }
}

/// Library-scoped original identities. Concurrent panels can lose separate
/// acknowledgements. Never retain the input or a replacement operation here.
#[derive(Clone)]
pub struct CommandNotices(watch::Sender<Vec<(RelayTarget, String)>>);

impl Default for CommandNotices {
    fn default() -> Self {
        Self(watch::channel(Vec::new()).0)
    }
}

struct Session {
    pages: Pages<Panel>,
    endpoint: CommandEndpoint,
    notices: CommandNotices,
    stop: CancellationToken,
    call: Mutex<Option<crate::Completion>>,
}

impl Session {
    fn restore(&self, notices: &[(RelayTarget, String)]) {
        let state = self.pages.current();
        let original = notices
            .iter()
            .find(|(target, _)| target == &state.runtime.target)
            .map(|(_, id)| id);
        if original != state.unconfirmed.as_ref() {
            self.pages.send(Intent::Notice(original.cloned()));
        }
    }

    // Serialize admission and resolution with other panels on this library.
    // The reducer decides when a notice is created or cleared.
    fn command(&self, intent: Intent) -> Vec<Fact> {
        let mut facts = Vec::new();
        self.notices.0.send_if_modified(|notices| {
            if matches!(intent, Intent::Begin { .. }) {
                self.restore(notices);
            }
            let before = self.pages.current().unconfirmed;
            facts = self.pages.send(intent);
            let state = self.pages.current();
            if state.closed || before == state.unconfirmed {
                return false;
            }
            let target = &state.runtime.target;
            if let Some(id) = state.unconfirmed {
                notices.push((target.clone(), id));
            } else {
                notices.retain(|(owner, id)| owner != target || Some(id) != before.as_ref());
            }
            self.restore(notices);
            true
        });
        facts
    }
}

pub struct CommandPanel {
    session: Arc<Session>,
    done: crate::Completion,
}

impl CommandPanel {
    pub fn open(
        endpoint: CommandEndpoint,
        node: &str,
        metrics: UiMetrics,
        notices: CommandNotices,
    ) -> Result<Self> {
        let panel = Panel::new(
            endpoint.current(),
            matches!(endpoint, CommandEndpoint::Daemon(_)),
        );
        panel.state.check_binding(node)?;
        let session = Arc::new(Session {
            pages: Pages::new(panel, metrics),
            endpoint,
            notices,
            stop: CancellationToken::new(),
            call: Mutex::new(None),
        });
        session.restore(&session.notices.0.borrow());
        session.pages.send(Intent::Refresh);
        let done = crate::Completion::spawn(
            session.stop.clone(),
            Box::pin(run(session.clone())),
            crate::task_lost,
        );
        Ok(Self { session, done })
    }
    pub fn states(&self) -> BoxStream<'static, CommandPanelState> {
        self.session.pages.states(|p| p.closed)
    }
    pub fn current(&self) -> CommandPanelState {
        self.session.pages.current()
    }
    pub fn check_binding(&self, node: &str) -> Result<()> {
        if self.session.stop.is_cancelled() {
            return Err(UiError::closed());
        }
        self.current().check_binding(node)
    }
    pub fn select(&self, conversation: Option<String>) {
        self.session.pages.send(Intent::Select(conversation));
    }
    pub fn steer(&self, target: Option<TurnTarget>) {
        self.session.pages.send(Intent::Steer(target));
    }
    pub fn dismiss(&self) {
        self.session.command(Intent::Dismiss);
    }
    pub fn next_outbox(&self) {
        self.session.pages.send(Intent::NextOutbox);
    }
    pub fn next_owner(&self) {
        self.session.pages.send(Intent::NextOwner);
    }
    pub fn refresh(&self) -> Result<()> {
        if self.session.stop.is_cancelled() {
            return Err(UiError::closed());
        }
        self.session.endpoint.refresh()?;
        self.session.pages.send(Intent::Refresh);
        Ok(())
    }

    /// Admission is synchronous. One accepted call is retained until it returns,
    /// independently of the lifetime of the observer or any Swift task.
    pub fn submit(&self, action: CommandAction) -> Result<bool> {
        let session = self.session.clone();
        let mut call = self.session.call.lock().unwrap();
        if session.stop.is_cancelled() {
            return Err(UiError::closed());
        }
        let id = uuid::Uuid::now_v7().to_string();
        session
            .pages
            .send(Intent::Observe(Arc::new(session.endpoint.current())));
        if session.command(Intent::Begin {
            id: id.clone(),
            access: action.access(),
        }) != [Fact::Admitted]
        {
            return Ok(false);
        }
        *call = Some(crate::Completion::observe(
            Box::pin(async move {
                let result = session.endpoint.execute(id.clone(), action).await;
                session.command(Intent::Finished { id, result });
                Ok(())
            }),
            crate::task_lost,
        ));
        Ok(true)
    }

    pub fn stop_admission(&self) {
        self.done.shutdown();
    }

    pub async fn close(&self) -> Result<()> {
        self.done.close().await
    }
}

impl Drop for CommandPanel {
    fn drop(&mut self) {
        self.done.shutdown();
    }
}

async fn run(session: Arc<Session>) -> Result<()> {
    let mut changes = session.endpoint.watch();
    let notices = async {
        let mut updates = session.notices.0.subscribe();
        loop {
            session.restore(&updates.borrow_and_update());
            if updates.changed().await.is_err() {
                return;
            }
        }
    };
    let observe = async {
        while let Some(value) = changes.next().await {
            match value {
                Ok(_) => {
                    let snapshot = session.endpoint.current();
                    let closed = snapshot.closed;
                    session.pages.send(Intent::Observe(Arc::new(snapshot)));
                    if closed {
                        return;
                    }
                }
                Err(error) => {
                    session.pages.send(Intent::Lost(error));
                    return;
                }
            }
        }
    };
    let mut owner = crate::pages::ReadOwner::default();
    let read = async {
        let mut reads = session.pages.reads();
        while reads.changed().await.is_ok() {
            let Some((id, position)) = *reads.borrow_and_update() else {
                continue;
            };
            // Accepted RPCs retain their permit until completion. Coalesce wakes
            // during a read instead of repeatedly starting unobserved calls.
            let result = owner.run(session.endpoint.read(position)).await;
            session.pages.receive(id, (position, result));
        }
    };
    tokio::select! {
        _ = session.stop.cancelled() => (),
        _ = notices => (),
        _ = observe => (),
        _ = read => (),
    }
    session.stop.cancel();
    drop(changes);
    let cleanup = owner.finish().await;
    let call = session.call.lock().unwrap().take();
    let result = match call {
        Some(call) => call.wait().await,
        None => Ok(()),
    };
    session.pages.send(Intent::Close);
    result.and(cleanup)
}
