//! Screen-local command admission and projections. The action handles still
//! own their real RPCs and the execution runtime owns all durable delivery.
mod driver;
pub use driver::{CommandAction, CommandEndpoint, CommandNotices, CommandPanel};

use crate::{pages::Pages, *};
use aster_client::execution::command::{CommandPage, CommandReceipt, CommandStatus};
use aster_codex_protocol::{ServerRequestToken, TurnTarget};
use rust_state::{Context, Feature, Input, Step, TaskId};
use std::sync::Arc;

pub fn may_request_withdrawal(row: &OutboxEntry) -> bool {
    !row.withdraw_requested
}

/// Once a withdrawal or an owner receipt exists, a previous attempt no longer
/// describes current delivery.
pub fn show_delivery(row: &OutboxEntry) -> bool {
    row.owner.is_none() && may_request_withdrawal(row)
}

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

/// A receipt button must still refer to the same command when tapped.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReceiptAction {
    RefreshFacts {
        command_id: String,
        digest: Vec<u8>,
    },
    ReconcileOriginal {
        command_id: String,
        digest: Vec<u8>,
        conversation_id: String,
    },
}

#[derive(Clone)]
pub struct CommandPanelState {
    pub runtime: Arc<RuntimeSnapshot>,
    pub outbox: Arc<OutboxPage>,
    pub owner: Arc<CommandPage>,
    pub has_owner_page: bool,
    pub steer: Option<TurnTarget>,
    pub unconfirmed: Option<String>,
    pub selected: Option<String>,
    pub busy: bool,
    pub refreshing: bool,
    pub closed: bool,
    pub error: Option<UiError>,
    pub accepted_draft: Option<String>,
}

// Pointer equality handles the unchanged-page fast path. Independently
// materialized pages, including merges during replay, compare by visible
// facts. Never use a transport error's opaque source as a UI identity.
fn same_outbox(a: &Arc<OutboxPage>, b: &Arc<OutboxPage>) -> bool {
    Arc::ptr_eq(a, b)
        || (a.through == b.through
            && a.has_more == b.has_more
            && a.entries.len() == b.entries.len()
            && a.entries.iter().zip(&b.entries).all(|(a, b)| {
                a.command_id == b.command_id
                    && a.target == b.target
                    && a.digest == b.digest
                    && a.conversation_id == b.conversation_id
                    && a.sequence == b.sequence
                    && a.revision == b.revision
                    && a.delivery == b.delivery
                    && a.payload == b.payload
                    && a.withdraw_requested == b.withdraw_requested
                    && a.owner == b.owner
                    && a.relay == b.relay
                    && a.withdrawal == b.withdrawal
                    && a.error.as_ref().map(|e| (e.code, &e.message))
                        == b.error.as_ref().map(|e| (e.code, &e.message))
            }))
}

fn same_runtime(a: &Arc<RuntimeSnapshot>, b: &Arc<RuntimeSnapshot>) -> bool {
    Arc::ptr_eq(a, b)
        || (a.sequence == b.sequence
            && a.route == b.route
            && a.target == b.target
            && a.observation_error == b.observation_error
            && a.failure == b.failure
            && a.closed == b.closed
            && match (&a.live, &b.live) {
                (Some(left), Some(right)) => {
                    let (a, b) = (&left.observation, &right.observation);
                    left.route_generation == right.route_generation
                        && a.incarnation_revision == b.incarnation_revision
                        && a.generation == b.generation
                        && a.state.revision == b.state.revision
                        && a.state.closed == b.state.closed
                        && a.state.failure.as_ref().map(|e| (e.code, &e.message))
                            == b.state.failure.as_ref().map(|e| (e.code, &e.message))
                        && a.requests.len() == b.requests.len()
                        && a.requests.iter().zip(&b.requests).all(|(x, y)| {
                            x.conversation_id == y.conversation_id
                                && x.token == y.token
                                && x.responding == y.responding
                                && Arc::ptr_eq(&x.request, &y.request)
                        })
                }
                (None, None) => true,
                _ => false,
            })
}

impl PartialEq for CommandPanelState {
    fn eq(&self, other: &Self) -> bool {
        same_runtime(&self.runtime, &other.runtime)
            && same_outbox(&self.outbox, &other.outbox)
            && self.owner == other.owner
            && self.has_owner_page == other.has_owner_page
            && self.steer == other.steer
            && self.unconfirmed == other.unconfirmed
            && self.selected == other.selected
            && self.busy == other.busy
            && self.refreshing == other.refreshing
            && self.closed == other.closed
            && self.error == other.error
            && self.accepted_draft == other.accepted_draft
    }
}

impl CommandPanelState {
    pub fn available(&self) -> bool {
        !self.closed && !self.runtime.closed && self.runtime.failure.is_none()
    }
    fn check_binding(&self, node: &str) -> Result<()> {
        if !self.available() {
            return Err(self.runtime.failure.clone().unwrap_or_else(UiError::closed));
        }
        if self.runtime.target.node_id != node {
            return Err(UiError::new(
                "PermissionDenied",
                "This project belongs to a different execution computer.",
            ));
        }
        Ok(())
    }
    pub fn can_submit(&self) -> bool {
        self.available() && !self.busy
    }
    pub fn can_prepare(&self) -> bool {
        self.can_submit() && self.unconfirmed.is_none()
    }
    pub fn can_withdraw(&self, row: &OutboxEntry) -> bool {
        self.can_prepare() && self.runtime.target == row.target && may_request_withdrawal(row)
    }
    pub fn receipt_action(&self, receipt: &CommandReceipt) -> Option<ReceiptAction> {
        if !self.available() || self.unconfirmed.is_some() {
            return None;
        }
        if let Some(conversation) = &receipt.conversation_id {
            if self.selected.as_ref().is_some_and(|id| id != conversation) {
                return None;
            }
            if self.has_owner_page && receipt.status == CommandStatus::OutcomeUnknown {
                return Some(ReceiptAction::ReconcileOriginal {
                    command_id: receipt.command_id.clone(),
                    digest: receipt.digest.clone(),
                    conversation_id: conversation.clone(),
                });
            }
        }
        // Only the server can confirm that a live response was resolved.
        matches!(
            receipt.status,
            CommandStatus::OutcomeUnknown | CommandStatus::AwaitingResolution
        )
        .then(|| ReceiptAction::RefreshFacts {
            command_id: receipt.command_id.clone(),
            digest: receipt.digest.clone(),
        })
    }
    fn receipts(&self) -> impl Iterator<Item = &CommandReceipt> {
        self.outbox
            .entries
            .iter()
            .filter_map(|v| v.owner.as_ref())
            .chain(self.owner_only())
    }

    fn control_matches(&self, conversation: Option<&str>, target: &TurnTarget) -> bool {
        self.can_prepare()
            && self.receipts().any(|receipt| {
                receipt
                    .conversation_id
                    .as_deref()
                    .is_some_and(|id| conversation.is_none_or(|v| v == id))
                    && control_target(receipt).as_ref() == Some(target)
            })
            && self
                .runtime
                .current_live()
                .is_some_and(|live| live.observation.generation == target.generation)
    }
    pub fn can_control(&self, target: &TurnTarget) -> bool {
        self.control_matches(self.selected.as_deref(), target)
    }

    pub fn can_answer(&self, conversation: &str, token: &ServerRequestToken) -> bool {
        self.can_prepare()
            && self.selected.as_deref().is_none_or(|v| v == conversation)
            && self
                .runtime
                .current_live()
                .is_some_and(|live| live.can_answer(conversation, token))
    }
    pub fn owner_only(&self) -> impl Iterator<Item = &CommandReceipt> {
        self.owner.entries.iter().filter(|receipt| {
            !self.outbox.entries.iter().any(|row| {
                row.command_id == receipt.command_id && row.digest.as_ref() == Some(&receipt.digest)
            })
        })
    }
}

// Owner and outbox pages have independent cursors. Only an exact command and
// digest match can advance the receipt shown on a local entry.
fn merged_page(outbox: &Arc<OutboxPage>, owner: &CommandPage) -> Arc<OutboxPage> {
    let mut result = outbox.clone();
    for (index, row) in outbox.entries.iter().enumerate() {
        if let Some(receipt) = owner
            .entries
            .iter()
            .find(|r| r.command_id == row.command_id)
            && row.digest.as_ref() == Some(&receipt.digest)
            && row
                .owner
                .as_ref()
                .is_none_or(|old| old.revision < receipt.revision)
        {
            Arc::make_mut(&mut result).entries[index].owner = Some(receipt.clone());
        }
    }
    result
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
    Withdraw(String),
    Receipt(ReceiptAction),
}

#[derive(Clone)]
enum Intent {
    Observe(Arc<RuntimeSnapshot>),
    Notice(Option<String>),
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

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Position {
    outbox: u64,
    owner: u64,
}

#[derive(Clone, PartialEq)]
struct Panel {
    state: CommandPanelState,
    position: Position,
    reading: Option<TaskId>,
    call: Option<(String, Access)>,
}

impl Panel {
    fn new(mut snapshot: RuntimeSnapshot, has_owner_page: bool) -> Self {
        if snapshot.current_live().is_none() {
            snapshot.live = None;
        }
        Self {
            state: CommandPanelState {
                runtime: Arc::new(snapshot),
                has_owner_page,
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
                selected: None,
                unconfirmed: None,
                busy: false,
                refreshing: false,
                closed: false,
                error: None,
                accepted_draft: None,
            },
            position: Position::default(),
            reading: None,
            call: None,
        }
    }

    fn allows(&self, access: &Access) -> bool {
        let state = &self.state;
        if !state.can_submit() {
            return false;
        }
        let selected =
            |conversation: &String| state.selected.as_ref().is_none_or(|id| id == conversation);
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
                    && state.selected.as_ref() == Some(conversation)
                    && node == &state.runtime.target.node_id
                    && *has_text
                    && state.accepted_draft.as_ref() != Some(draft)
                    && target
                        .as_ref()
                        .is_none_or(|target| state.control_matches(Some(conversation), target))
            }
            Access::Stop {
                conversation,
                target,
            } => selected(conversation) && state.control_matches(Some(conversation), target),
            Access::Respond {
                conversation,
                token,
            } => selected(conversation) && state.can_answer(conversation, token),
            Access::Query(id) => state.unconfirmed.as_ref() == Some(id),
            Access::Withdraw(id) => state
                .outbox
                .entries
                .iter()
                .any(|row| row.command_id == *id && state.can_withdraw(row)),
            Access::Receipt(action) => state
                .receipts()
                .any(|receipt| state.receipt_action(receipt).as_ref() == Some(action)),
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
    const SCHEMA: &'static str = "aster/command-panel/v2";
    type Intent = Intent;
    type Work = Position;
    type Reply = (Position, Result<(Arc<OutboxPage>, Arc<CommandPage>)>);
    type ExpectedReply = Position;
    type Fact = Fact;
    type Metric = UiMetric;
    type View = CommandPanelState;
    fn expected(work: &Position) -> Position {
        *work
    }
    fn accepts(&self, id: TaskId, expected: &Position, (position, result): &Self::Reply) -> bool {
        self.state.available()
            && self.reading == Some(id)
            && expected == &self.position
            && position == expected
            && match result {
                Err(_) => true,
                Ok((outbox, owner)) => {
                    outbox
                        .entries
                        .iter()
                        .all(|row| row.target == self.state.runtime.target)
                        && (self.state.has_owner_page || owner.entries.is_empty())
                }
            }
    }
    fn view(&self) -> Self::View {
        #[cfg(test)]
        crate::pages::contract::projected();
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
            Input::Receive {
                reply: (_, reply), ..
            } => {
                self.reading = None;
                self.state.refreshing = false;
                match reply {
                    Ok((outbox, owner)) => {
                        self.state.outbox = merged_page(outbox, owner);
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
            Intent::Notice(original) => {
                self.state.unconfirmed = original.clone();
                return;
            }
            Intent::Observe(snapshot) => {
                if snapshot.target != self.state.runtime.target {
                    return;
                }
                let previous = &self.state.runtime;
                let route = |s: &RuntimeSnapshot| s.route.as_ref().map(|r| r.generation);
                if route(snapshot) < route(previous)
                    || (route(snapshot) == route(previous) && snapshot.sequence < previous.sequence)
                {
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
                if &self.state.selected != id {
                    self.state.steer = None;
                }
                self.state.selected = id.clone();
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
                    (Access::Query(original), Ok(true))
                        if self.state.unconfirmed.as_ref() == Some(original) =>
                    {
                        self.state.unconfirmed = None
                    }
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
                let mut runtime = self.state.runtime.as_ref().clone();
                runtime.live = None;
                runtime.closed = true;
                *self = Self::new(runtime, false);
                self.state.closed = true;
                return;
            }
        }
        if self.state.available() {
            // A background read keeps the displayed cursors usable. If it replaces
            // a foreground read, keep navigation blocked until the latest reply.
            if !matches!(intent, Intent::Observe(_)) {
                self.state.refreshing = true;
            }
            cx.run_latest(&mut self.reading, self.position);
        }
    }
}

#[cfg(test)]
mod tests;
