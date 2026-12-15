//! Screen-local command admission and projections. The action handles still
//! own their real RPCs and the execution runtime owns all durable delivery.
mod driver;
pub use driver::{CommandAction, CommandEndpoint, CommandPanel};

use crate::{pages::Pages, *};
use aster_client::execution::command::{CommandPage, CommandReceipt, CommandStatus};
use aster_codex_protocol::{ServerRequestToken, TurnTarget};
use rust_state::{Context, Feature, Input, Step, TaskId};
use std::sync::Arc;

/// A control refers to one original thread and turn, even if another client sent it.
pub fn control_target(receipt: &CommandReceipt) -> Option<TurnTarget> {
    if !matches!(
        receipt.status,
        CommandStatus::Running | CommandStatus::WaitingForUser
    ) {
        return None;
    }
    Some(TurnTarget {
        generation: receipt.generation?,
        thread_id: receipt.thread_id.clone()?,
        turn_id: receipt.turn_id.clone()?,
    })
}

#[derive(Clone)]
pub struct CommandPanelState {
    pub runtime: Arc<RuntimeSnapshot>,
    pub outbox: Arc<OutboxPage>,
    pub owner: Arc<CommandPage>,
    pub steer: Option<TurnTarget>,
    pub unconfirmed: Option<String>,
    pub busy: bool,
    pub refreshing: bool,
    pub closed: bool,
    pub error: Option<UiError>,
    pub accepted_draft: Option<String>,
}

impl CommandPanelState {
    pub fn available(&self) -> bool {
        !self.closed && !self.runtime.closed && self.runtime.failure.is_none()
    }
    pub fn can_prepare(&self) -> bool {
        self.available() && !self.busy && self.unconfirmed.is_none()
    }
    pub fn can_control(&self, target: &TurnTarget) -> bool {
        self.can_prepare()
            && self
                .runtime
                .current_live()
                .is_some_and(|live| live.observation.generation == target.generation)
    }
    pub fn can_answer(&self, conversation: &str, token: &ServerRequestToken) -> bool {
        self.can_prepare()
            && self
                .runtime
                .current_live()
                .is_some_and(|live| live.can_answer(conversation, token))
    }
    pub fn owner_only(&self) -> impl Iterator<Item = &CommandReceipt> {
        self.owner.entries.iter().filter(|receipt| {
            !self
                .outbox
                .entries
                .iter()
                .any(|row| row.command_id == receipt.command_id)
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Access {
    Create {
        node: String,
        valid_title: bool,
    },
    Message {
        node: String,
        conversation: String,
        target: Option<TurnTarget>,
        has_text: bool,
        draft: String,
    },
    Stop {
        conversation: String,
        target: TurnTarget,
    },
    Respond {
        conversation: String,
        token: ServerRequestToken,
    },
    Query(String),
    Withdraw,
    Reconcile,
}

#[derive(Clone)]
enum Intent {
    Observe(Arc<RuntimeSnapshot>),
    Lost(UiError),
    Select(Option<String>),
    Steer(Option<TurnTarget>),
    Begin { id: String, access: Access },
    Finished { id: String, result: Result<bool> },
    Refresh,
    NextOutbox,
    NextOwner,
    Dismiss,
    Close,
}

#[derive(Clone, Copy, Default)]
struct Position {
    outbox: u64,
    owner: u64,
}

#[derive(Clone)]
struct Panel {
    state: CommandPanelState,
    position: Position,
    reading: Option<TaskId>,
    selected: Option<String>,
    call: Option<(String, Access)>,
}

impl Panel {
    fn new(mut snapshot: RuntimeSnapshot) -> Self {
        if snapshot.current_live().is_none() {
            snapshot.live = None;
        }
        Self {
            state: CommandPanelState {
                runtime: Arc::new(snapshot),
                outbox: Arc::new(OutboxPage {
                    entries: vec![],
                    through: 0,
                    has_more: false,
                }),
                owner: Arc::new(CommandPage {
                    entries: vec![],
                    through: 0,
                    has_more: false,
                }),
                steer: None,
                unconfirmed: None,
                busy: false,
                refreshing: false,
                closed: false,
                error: None,
                accepted_draft: None,
            },
            position: Position::default(),
            reading: None,
            selected: None,
            call: None,
        }
    }

    fn allows(&self, access: &Access) -> bool {
        let state = &self.state;
        if !state.available() || state.busy {
            return false;
        }
        let selected =
            |conversation: &String| self.selected.as_ref().is_none_or(|id| id == conversation);
        match access {
            Access::Create { node, valid_title } => {
                state.can_prepare() && node == &state.runtime.target.node_id && *valid_title
            }
            Access::Message {
                node,
                conversation,
                target,
                has_text,
                draft,
            } => {
                state.can_prepare()
                    && selected(conversation)
                    && node == &state.runtime.target.node_id
                    && *has_text
                    && state.accepted_draft.as_ref() != Some(draft)
                    && target
                        .as_ref()
                        .is_none_or(|target| state.can_control(target))
            }
            Access::Stop {
                conversation,
                target,
            } => selected(conversation) && state.can_control(target),
            Access::Respond {
                conversation,
                token,
            } => selected(conversation) && state.can_answer(conversation, token),
            Access::Query(id) => state.unconfirmed.as_ref() == Some(id),
            Access::Withdraw => true,
            Access::Reconcile => state.runtime.route.is_none(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fact {
    Admitted,
    Read,
    Uncertain,
}

impl Feature for Panel {
    const SCHEMA: &'static str = "aster/command-panel/v1";
    type Intent = Intent;
    type Work = Position;
    type Reply = Result<(Arc<OutboxPage>, Arc<CommandPage>)>;
    type Fact = Fact;
    type Metric = UiMetric;
    type View = CommandPanelState;
    fn view(&self) -> Self::View {
        self.state.clone()
    }
    fn metrics(
        &self,
        _: &Input<Self::Intent, Self::Reply>,
        step: &Step<Position, Fact>,
    ) -> Vec<UiMetric> {
        step.facts
            .iter()
            .map(|fact| match fact {
                Fact::Admitted => UiMetric::CommandAdmitted,
                Fact::Read => UiMetric::ReceiptPage,
                Fact::Uncertain => UiMetric::OutcomeUnknown,
            })
            .collect()
    }
    fn reduce(&mut self, input: &Input<Intent, Self::Reply>, cx: &mut Context<Position, Fact>) {
        if self.state.closed {
            return;
        }
        let intent = match input {
            Input::Receive { reply, .. } => {
                self.reading = None;
                self.state.refreshing = false;
                match reply {
                    Ok((outbox, owner)) => {
                        self.state.outbox = outbox.clone();
                        self.state.owner = owner.clone();
                        cx.fact(Fact::Read);
                    }
                    Err(error) => self.state.error = Some(error.clone()),
                }
                return;
            }
            Input::Send(intent) => intent,
        };
        match intent {
            Intent::Observe(snapshot) => {
                if snapshot.target != self.state.runtime.target {
                    return;
                }
                let previous = &self.state.runtime;
                let route = |s: &RuntimeSnapshot| s.route.as_ref().map(|r| r.generation);
                if route(snapshot) < route(previous) {
                    return;
                }
                if route(snapshot) != route(previous)
                    || snapshot.current_live().is_none_or(|live| {
                        self.state
                            .steer
                            .as_ref()
                            .is_some_and(|target| target.generation != live.observation.generation)
                    })
                {
                    self.state.steer = None;
                }
                let changed =
                    snapshot.sequence != previous.sequence || route(snapshot) != route(previous);
                self.state.runtime = snapshot.clone();
                if !self.state.available() {
                    self.state.refreshing = false;
                    cx.cancel_slot(&mut self.reading);
                    return;
                }
                if !changed {
                    return;
                }
            }
            Intent::Lost(error) => {
                self.state.steer = None;
                let runtime = Arc::make_mut(&mut self.state.runtime);
                runtime.live = None;
                runtime.observation_error = Some(error.clone());
                return;
            }
            Intent::Select(id) => {
                if &self.selected != id {
                    self.state.steer = None;
                }
                self.selected = id.clone();
                return;
            }
            Intent::Steer(target) => {
                self.state.steer = target.clone();
                return;
            }
            Intent::Begin { id, access } => {
                if !self.allows(access) {
                    if matches!(
                        access,
                        Access::Message {
                            target: Some(_),
                            ..
                        }
                    ) {
                        self.state.steer = None;
                    }
                    return;
                }
                self.call = Some((id.clone(), access.clone()));
                self.state.busy = true;
                self.state.error = None;
                cx.fact(Fact::Admitted);
                return;
            }
            Intent::Finished { id, result } => {
                if self.call.as_ref().is_none_or(|(current, _)| current != id) {
                    return;
                }
                let (_, access) = self.call.take().unwrap();
                self.state.busy = false;
                self.state.error = result.as_ref().err().cloned();
                match (&access, result) {
                    (Access::Query(_), Ok(true)) => self.state.unconfirmed = None,
                    (Access::Message { draft, .. }, Ok(_)) => {
                        self.state.accepted_draft = Some(draft.clone())
                    }
                    (
                        Access::Create { .. }
                        | Access::Message { .. }
                        | Access::Stop { .. }
                        | Access::Respond { .. },
                        Err(error),
                    ) => {
                        self.state.unconfirmed = Some(id.clone());
                        if error.code == "OutcomeUnknown" {
                            cx.fact(Fact::Uncertain);
                        }
                    }
                    _ => {}
                }
                if result.is_err() {
                    return;
                }
                self.position = Position::default();
            }
            Intent::Dismiss => {
                if !self.state.busy {
                    self.state.unconfirmed = None;
                }
                return;
            }
            Intent::Refresh => self.position = Position::default(),
            Intent::NextOutbox => {
                if self.state.refreshing || !self.state.outbox.has_more {
                    return;
                }
                self.position.outbox = self.state.outbox.through;
            }
            Intent::NextOwner => {
                if self.state.refreshing || !self.state.owner.has_more {
                    return;
                }
                self.position.owner = self.state.owner.through;
            }
            Intent::Close => {
                cx.cancel_slot(&mut self.reading);
                self.state.closed = true;
                self.state.steer = None;
                self.state.refreshing = false;
                let runtime = Arc::make_mut(&mut self.state.runtime);
                runtime.live = None;
                runtime.closed = true;
                return;
            }
        }
        if self.state.available() {
            self.state.refreshing = true;
            cx.run_latest(&mut self.reading, self.position);
        }
    }
}

#[cfg(test)]
mod tests;
