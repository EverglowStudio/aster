//! Durable local facts and generation-scoped live observations have separate bindings.
use crate::*;
use aster_client::{execution, outgoing};

pub type ChatPayloadAvailability = outgoing::PayloadAvailability;
#[uniffi::remote(Enum)]
pub enum ChatPayloadAvailability {
    Preparing,
    Retained,
    NotRetained,
    Released,
}

pub type ChatOutboxDelivery = outgoing::DeliveryState;
#[uniffi::remote(Enum)]
pub enum ChatOutboxDelivery {
    Pending,
    Attempted,
    InputNotReady,
    Uncertain,
    Failed,
}

#[derive(Clone, Debug, uniffi::Record)]
pub struct ChatOutboxEntry {
    pub command_id: String,
    pub workspace_id: String,
    pub execution_node_id: String,
    pub digest: Option<Vec<u8>>,
    pub conversation_id: Option<String>,
    pub sequence: u64,
    pub revision: u64,
    pub delivery: ChatOutboxDelivery,
    pub payload: ChatPayloadAvailability,
    pub withdraw_requested: bool,
    pub may_request_withdrawal: bool,
    pub show_delivery: bool,
    pub owner: Option<ChatReceipt>,
    pub relay: Option<ChatRelayReceipt>,
    pub withdrawal: Option<ChatWithdrawal>,
    pub error: Option<DocumentErrorInfo>,
}

impl From<outgoing::OutboxEntry> for ChatOutboxEntry {
    fn from(value: outgoing::OutboxEntry) -> Self {
        Self::project(value, None)
    }
}
impl ChatOutboxEntry {
    pub(crate) fn project(
        value: outgoing::OutboxEntry,
        panel: Option<&aster_ui::CommandPanelState>,
    ) -> Self {
        Self {
            may_request_withdrawal: panel.map_or_else(
                || aster_ui::may_request_withdrawal(&value),
                |state| state.can_withdraw(&value),
            ),
            show_delivery: aster_ui::show_delivery(&value),
            command_id: value.command_id,
            workspace_id: value.target.workspace_id,
            execution_node_id: value.target.node_id,
            digest: value.digest,
            conversation_id: value.conversation_id,
            sequence: value.sequence,
            revision: value.revision,
            delivery: value.delivery,
            payload: value.payload,
            withdraw_requested: value.withdraw_requested,
            owner: value
                .owner
                .map(|receipt| ChatReceipt::project(receipt, panel)),
            relay: value.relay.map(Into::into),
            withdrawal: value.withdrawal.map(Into::into),
            error: value.error.map(Into::into),
        }
    }
}

impl From<execution::command::Withdrawal> for ChatWithdrawal {
    fn from(value: execution::command::Withdrawal) -> Self {
        match value {
            execution::command::Withdrawal::Withdrawn(receipt) => Self {
                too_late: false,
                receipt: receipt.into(),
            },
            execution::command::Withdrawal::TooLate(receipt) => Self {
                too_late: true,
                receipt: receipt.into(),
            },
        }
    }
}

#[derive(Clone, Debug, uniffi::Record)]
pub struct ChatOutboxPage {
    pub entries: Vec<ChatOutboxEntry>,
    pub through: u64,
    pub has_more: bool,
}

impl From<outgoing::OutboxPage> for ChatOutboxPage {
    fn from(value: outgoing::OutboxPage) -> Self {
        Self {
            entries: value.entries.into_iter().map(Into::into).collect(),
            through: value.through,
            has_more: value.has_more,
        }
    }
}

#[derive(Clone, Debug, uniffi::Record)]
pub struct ChatExecutionObservation {
    pub incarnation_revision: u64,
    pub generation: String,
    pub state: ChatExecutionChange,
    pub requests: Vec<ChatPendingRequest>,
}

impl From<execution::ExecutionObservation> for ChatExecutionObservation {
    fn from(value: execution::ExecutionObservation) -> Self {
        Self {
            incarnation_revision: value.incarnation_revision,
            generation: value.generation.to_string(),
            state: value.state.into(),
            requests: value.requests.into_iter().map(Into::into).collect(),
        }
    }
}

#[derive(Clone, Debug, uniffi::Record)]
pub struct ChatRuntimeLive {
    pub route_generation: u64,
    pub observation: ChatExecutionObservation,
}

#[derive(Clone, Debug, uniffi::Record)]
pub struct ChatCommandRoute {
    pub phase: LibraryConnectionPhase,
    pub generation: u64,
    pub target_node_id: String,
    pub route: Option<LibraryRoute>,
    pub connected_node_id: Option<String>,
    pub service_generation: Option<String>,
    pub error: Option<DocumentErrorInfo>,
    pub candidates: u32,
    pub attempt_in_flight: bool,
}

impl From<weft_core::peer::RouteStatus> for ChatCommandRoute {
    fn from(value: weft_core::peer::RouteStatus) -> Self {
        let connection = LibraryConnection::from(value.clone());
        Self {
            phase: connection.phase,
            generation: value.generation,
            target_node_id: value.target_node_id,
            route: value.route.map(|route| match route {
                weft_core::peer::RouteKind::Lan => LibraryRoute::Lan,
                weft_core::peer::RouteKind::Cloud => LibraryRoute::Cloud,
            }),
            connected_node_id: value.connected_node_id,
            service_generation: value.service_generation,
            error: connection.error,
            candidates: value.candidates,
            attempt_in_flight: value.attempt_in_flight,
        }
    }
}

#[derive(Clone, Debug, uniffi::Record)]
pub struct ChatCommandRuntimeSnapshot {
    /// Subscription invalidation only; never an outbox, receipt or cloud page cursor.
    pub sequence: u64,
    pub route: ChatCommandRoute,
    pub live: Option<ChatRuntimeLive>,
    pub observation_error: Option<DocumentErrorInfo>,
    pub failure: Option<DocumentErrorInfo>,
    pub closed: bool,
}

impl From<aster_ui::RuntimeSnapshot> for ChatCommandRuntimeSnapshot {
    fn from(value: aster_ui::RuntimeSnapshot) -> Self {
        Self {
            sequence: value.sequence,
            route: value
                .route
                .map(Into::into)
                .unwrap_or_else(|| ChatCommandRoute {
                    phase: if value.closed {
                        LibraryConnectionPhase::Closed
                    } else if value.observation_error.is_some() || value.failure.is_some() {
                        LibraryConnectionPhase::Reconnecting
                    } else {
                        LibraryConnectionPhase::Connected
                    },
                    generation: 0,
                    target_node_id: value.target.node_id.clone(),
                    route: Some(LibraryRoute::Daemon),
                    connected_node_id: (!value.closed
                        && value.observation_error.is_none()
                        && value.failure.is_none())
                    .then_some(value.target.node_id),
                    // Unix Describe binds the node, not a PeerService generation.
                    service_generation: None,
                    error: value
                        .observation_error
                        .as_ref()
                        .or(value.failure.as_ref())
                        .cloned(),
                    candidates: 0,
                    attempt_in_flight: false,
                }),
            live: value.live.map(|live| ChatRuntimeLive {
                route_generation: live.route_generation,
                observation: live.observation.into(),
            }),
            observation_error: value.observation_error,
            failure: value.failure,
            closed: value.closed,
        }
    }
}
