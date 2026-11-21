//! Typed conversation projections. Bodies never cross the binding as JSON strings.
pub mod durable;
pub use durable::*;

use crate::{DocumentErrorInfo, DocumentIdentity, DocumentPeerVersion, DocumentPhase};
use aster_client::execution::command;
use aster_core::conversation as core;
use weft_core::items::{ItemBodyAvailability, ItemBodyValue};

#[derive(Clone, Debug, uniffi::Record)]
pub struct ChatConversation {
    pub item_id: String,
    pub title: String,
    pub project_id: String,
    pub execution_node_id: String,
}
impl From<core::Conversation> for ChatConversation {
    fn from(v: core::Conversation) -> Self {
        Self {
            item_id: v.item_id,
            title: v.title,
            project_id: v.project_id,
            execution_node_id: v.execution_node_id,
        }
    }
}
#[derive(Clone, Debug, uniffi::Record)]
pub struct ChatConversationPage {
    pub entries: Vec<ChatConversation>,
    pub next_cursor: Option<String>,
}
#[derive(Clone, Copy, Debug, uniffi::Enum)]
pub enum ChatRole {
    User,
    Assistant,
}
#[derive(Clone, Debug, uniffi::Record)]
pub struct ChatTurn {
    pub identity: DocumentIdentity,
    pub conversation_id: String,
    pub role: ChatRole,
    pub execution_node_id: String,
    pub cause_item_id: Option<String>,
    pub thread_id: Option<String>,
    pub turn_id: Option<String>,
}
impl From<core::TurnRecord> for ChatTurn {
    fn from(v: core::TurnRecord) -> Self {
        Self {
            identity: v.key.into(),
            conversation_id: v.conversation_id,
            role: match v.role {
                core::TurnRole::User => ChatRole::User,
                core::TurnRole::Assistant => ChatRole::Assistant,
            },
            execution_node_id: v.execution_node_id,
            cause_item_id: v.cause_item_id,
            thread_id: v.source.as_ref().map(|v| v.thread_id.clone()),
            turn_id: v.source.map(|v| v.turn_id),
        }
    }
}
#[derive(Clone, Copy, Debug, uniffi::Enum)]
pub enum ChatAvailability {
    NotLoaded,
    AwaitingInitialization,
    Ready,
}
impl From<ItemBodyAvailability> for ChatAvailability {
    fn from(v: ItemBodyAvailability) -> Self {
        match v {
            ItemBodyAvailability::NotLoaded => Self::NotLoaded,
            ItemBodyAvailability::AwaitingInitialization => Self::AwaitingInitialization,
            ItemBodyAvailability::Ready => Self::Ready,
        }
    }
}
#[derive(Clone, Debug, uniffi::Record)]
pub struct ChatBodyHeader {
    pub availability: ChatAvailability,
    pub version: Vec<DocumentPeerVersion>,
    pub head: u64,
    pub pending: u32,
    pub selected: bool,
}
impl From<weft_core::items::ItemBodyState> for ChatBodyHeader {
    fn from(v: weft_core::items::ItemBodyState) -> Self {
        Self {
            availability: v.availability.into(),
            version: v.applied_version.into_iter().map(Into::into).collect(),
            head: v.head,
            pending: v.pending,
            selected: v.selected,
        }
    }
}
#[derive(Clone, Debug, uniffi::Record)]
pub struct ChatTurnRow {
    pub turn: ChatTurn,
    pub edge_id: String,
    pub position: String,
    pub body: ChatBodyHeader,
}
#[derive(Clone, Debug, uniffi::Record)]
pub struct ChatTurnPage {
    pub entries: Vec<ChatTurnRow>,
    pub next_cursor: Option<String>,
}
#[derive(Clone, Debug, uniffi::Record)]
pub struct ChatCatalogChange {
    pub epoch: String,
    pub change_head: u64,
}
#[derive(Clone, Debug, uniffi::Record)]
pub struct ChatEntryCursor {
    pub identity: DocumentIdentity,
    pub version: Vec<DocumentPeerVersion>,
    pub next_index: u32,
}
impl From<core::EntryCursor> for ChatEntryCursor {
    fn from(v: core::EntryCursor) -> Self {
        Self {
            identity: v.key.into(),
            version: v.version.into_iter().map(Into::into).collect(),
            next_index: v.next_index,
        }
    }
}
impl From<ChatEntryCursor> for core::EntryCursor {
    fn from(v: ChatEntryCursor) -> Self {
        Self {
            key: weft_core::items::ItemBodyKey {
                space: weft_core::items::ItemSpaceKey {
                    app_id: "aster".into(),
                    workspace_id: v.identity.workspace_id,
                },
                item_id: v.identity.item_id,
            },
            version: v.version.into_iter().map(Into::into).collect(),
            next_index: v.next_index,
        }
    }
}
#[derive(Clone, Copy, Debug, uniffi::Enum)]
pub enum ChatTurnStatus {
    Running,
    Completed,
    Interrupted,
    Failed,
}
impl From<core::TurnStatus> for ChatTurnStatus {
    fn from(v: core::TurnStatus) -> Self {
        match v {
            core::TurnStatus::Running => Self::Running,
            core::TurnStatus::Completed => Self::Completed,
            core::TurnStatus::Interrupted => Self::Interrupted,
            core::TurnStatus::Failed => Self::Failed,
        }
    }
}
#[derive(Clone, Copy, Debug, uniffi::Enum)]
pub enum ChatEntryRole {
    User,
    Assistant,
    Tool,
}
#[derive(Clone, Debug, uniffi::Record)]
pub struct ChatEntry {
    pub entry_id: String,
    pub source_item_id: Option<String>,
    pub role: ChatEntryRole,
    pub tool_call_id: Option<String>,
    pub status: ChatTurnStatus,
    pub blocks: Vec<ChatBlock>,
}
impl From<core::Entry> for ChatEntry {
    fn from(v: core::Entry) -> Self {
        Self {
            entry_id: v.entry_id,
            source_item_id: v.source_item_id,
            role: match v.role {
                core::EntryRole::User => ChatEntryRole::User,
                core::EntryRole::Assistant => ChatEntryRole::Assistant,
                core::EntryRole::Tool => ChatEntryRole::Tool,
            },
            tool_call_id: v.tool_call_id,
            status: v.status.into(),
            blocks: v.blocks.into_iter().map(Into::into).collect(),
        }
    }
}
#[derive(Clone, Debug, uniffi::Record)]
pub struct ChatBlock {
    pub block_id: String,
    pub content: ChatBlockContent,
}
#[derive(Clone, Debug, uniffi::Enum)]
pub enum ChatBlockContent {
    Text {
        text: String,
    },
    Thought {
        text: String,
    },
    Plan {
        text: String,
    },
    PlanSteps {
        explanation: Option<String>,
        steps: Vec<ChatPlanStep>,
    },
    Tool {
        name: String,
        status: ChatTurnStatus,
        input: ChatValue,
        output: String,
        result: ChatValue,
    },
    DocumentRef {
        item_id: String,
    },
}
#[derive(Clone, Copy, Debug, uniffi::Enum)]
pub enum ChatPlanStatus {
    Pending,
    InProgress,
    Completed,
}
#[derive(Clone, Debug, uniffi::Record)]
pub struct ChatPlanStep {
    pub step: String,
    pub status: ChatPlanStatus,
}
impl From<core::Block> for ChatBlock {
    fn from(v: core::Block) -> Self {
        Self {
            block_id: v.block_id,
            content: match v.content {
                core::BlockContent::Text { text } => ChatBlockContent::Text { text },
                core::BlockContent::Thought { text } => ChatBlockContent::Thought { text },
                core::BlockContent::Plan { text } => ChatBlockContent::Plan { text },
                core::BlockContent::DocumentRef { item_id } => {
                    ChatBlockContent::DocumentRef { item_id }
                }
                core::BlockContent::Tool {
                    name,
                    status,
                    input,
                    output,
                    result,
                } => ChatBlockContent::Tool {
                    name,
                    status: status.into(),
                    input: input.into(),
                    output,
                    result: result.into(),
                },
                core::BlockContent::PlanSteps { explanation, steps } => {
                    ChatBlockContent::PlanSteps {
                        explanation,
                        steps: steps
                            .into_iter()
                            .map(|v| ChatPlanStep {
                                step: v.step,
                                status: match v.status {
                                    core::PlanStepStatus::Pending => ChatPlanStatus::Pending,
                                    core::PlanStepStatus::InProgress => ChatPlanStatus::InProgress,
                                    core::PlanStepStatus::Completed => ChatPlanStatus::Completed,
                                },
                            })
                            .collect(),
                    }
                }
            },
        }
    }
}
#[derive(Clone, Debug, uniffi::Enum)]
pub enum ChatValue {
    Null,
    Bool { value: bool },
    Integer { value: i64 },
    Number { decimal: String },
    Text { value: String },
    Map { fields: Vec<ChatField> },
    List { values: Vec<ChatValue> },
}
#[derive(Clone, Debug, uniffi::Record)]
pub struct ChatField {
    pub key: String,
    pub value: ChatValue,
}
impl From<ItemBodyValue> for ChatValue {
    fn from(v: ItemBodyValue) -> Self {
        match v {
            ItemBodyValue::Null => Self::Null,
            ItemBodyValue::Bool(value) => Self::Bool { value },
            ItemBodyValue::Integer(value) => Self::Integer { value },
            ItemBodyValue::Text(value) => Self::Text { value },
            ItemBodyValue::Map(fields) => Self::Map {
                fields: fields
                    .into_iter()
                    .map(|(key, value)| ChatField {
                        key,
                        value: value.into(),
                    })
                    .collect(),
            },
            ItemBodyValue::List(values) => Self::List {
                values: values.into_iter().map(Into::into).collect(),
            },
        }
    }
}
#[derive(Clone, Debug, uniffi::Enum)]
pub enum ChatBodyContent {
    Loading,
    Unavailable {
        availability: ChatAvailability,
    },
    Preparing,
    Page {
        status: ChatTurnStatus,
        error: Option<String>,
        entries: Vec<ChatEntry>,
        next: Option<ChatEntryCursor>,
    },
}
#[derive(Clone, Debug, uniffi::Record)]
pub struct ChatTurnState {
    pub sequence: u64,
    pub phase: DocumentPhase,
    pub turn: ChatTurn,
    pub body: Option<ChatBodyHeader>,
    pub content: ChatBodyContent,
    pub error: Option<DocumentErrorInfo>,
}
impl From<aster_ui::TurnViewState> for ChatTurnState {
    fn from(v: aster_ui::TurnViewState) -> Self {
        Self {
            sequence: v.sequence,
            phase: match v.phase {
                aster_ui::UiPhase::Connecting => DocumentPhase::Connecting,
                aster_ui::UiPhase::Ready => DocumentPhase::Ready,
                aster_ui::UiPhase::Reconnecting => DocumentPhase::Reconnecting,
                aster_ui::UiPhase::Disconnected => DocumentPhase::Disconnected,
                aster_ui::UiPhase::Closed => DocumentPhase::Closed,
            },
            turn: v.record.into(),
            body: v.body.map(Into::into),
            content: match v.content {
                aster_ui::BodyContent::Loading => ChatBodyContent::Loading,
                aster_ui::BodyContent::Unavailable(value) => ChatBodyContent::Unavailable {
                    availability: value.into(),
                },
                aster_ui::BodyContent::Preparing => ChatBodyContent::Preparing,
                aster_ui::BodyContent::Page {
                    status,
                    error,
                    entries,
                    next,
                } => ChatBodyContent::Page {
                    status: status.into(),
                    error,
                    entries: entries.into_iter().map(Into::into).collect(),
                    next: next.map(Into::into),
                },
            },
            error: v.error.map(Into::into),
        }
    }
}

#[derive(Clone, Copy, Debug, uniffi::Enum)]
pub enum ChatCommandStatus {
    Queued,
    WaitingForInput,
    WaitingForProject,
    Dispatching,
    Running,
    WaitingForUser,
    AwaitingResolution,
    Completed,
    Cancelled,
    Failed,
    Withdrawn,
    OutcomeUnknown,
}
impl From<command::CommandStatus> for ChatCommandStatus {
    fn from(v: command::CommandStatus) -> Self {
        match v {
            command::CommandStatus::Queued => Self::Queued,
            command::CommandStatus::WaitingForInput => Self::WaitingForInput,
            command::CommandStatus::WaitingForProject => Self::WaitingForProject,
            command::CommandStatus::Dispatching => Self::Dispatching,
            command::CommandStatus::Running => Self::Running,
            command::CommandStatus::WaitingForUser => Self::WaitingForUser,
            command::CommandStatus::AwaitingResolution => Self::AwaitingResolution,
            command::CommandStatus::Completed => Self::Completed,
            command::CommandStatus::Cancelled => Self::Cancelled,
            command::CommandStatus::Failed => Self::Failed,
            command::CommandStatus::Withdrawn => Self::Withdrawn,
            command::CommandStatus::OutcomeUnknown => Self::OutcomeUnknown,
        }
    }
}
#[derive(Clone, Copy, Debug, uniffi::Enum)]
pub enum ChatCommandFailure {
    InvalidInput,
    InvalidProject,
    UnknownTask,
    StaleControl,
    NotSent,
    Rejected,
    ProcessLost,
    Publication,
    Storage,
}
impl From<command::CommandFailure> for ChatCommandFailure {
    fn from(v: command::CommandFailure) -> Self {
        match v {
            command::CommandFailure::InvalidInput => Self::InvalidInput,
            command::CommandFailure::InvalidProject => Self::InvalidProject,
            command::CommandFailure::UnknownTask => Self::UnknownTask,
            command::CommandFailure::StaleControl => Self::StaleControl,
            command::CommandFailure::NotSent => Self::NotSent,
            command::CommandFailure::Rejected => Self::Rejected,
            command::CommandFailure::ProcessLost => Self::ProcessLost,
            command::CommandFailure::Publication => Self::Publication,
            command::CommandFailure::Storage => Self::Storage,
        }
    }
}
#[derive(Clone, Debug, uniffi::Record)]
pub struct ChatReceipt {
    pub command_id: String,
    pub digest: Vec<u8>,
    pub conversation_id: Option<String>,
    pub accepted_sequence: u64,
    pub revision: u64,
    pub status: ChatCommandStatus,
    pub failure: Option<ChatCommandFailure>,
    pub thread_id: Option<String>,
    pub turn_id: Option<String>,
    pub generation: Option<String>,
    pub publication_pending: bool,
}
impl From<command::CommandReceipt> for ChatReceipt {
    fn from(v: command::CommandReceipt) -> Self {
        Self {
            command_id: v.command_id,
            digest: v.digest,
            conversation_id: v.conversation_id,
            accepted_sequence: v.accepted_sequence,
            revision: v.revision,
            status: v.status.into(),
            failure: v.failure.map(Into::into),
            thread_id: v.thread_id,
            turn_id: v.turn_id,
            generation: v.generation.map(|v| v.to_string()),
            publication_pending: v.publication_pending,
        }
    }
}
#[derive(Clone, Debug, uniffi::Record)]
pub struct ChatReceiptPage {
    pub entries: Vec<ChatReceipt>,
    pub through: u64,
    pub has_more: bool,
}
#[derive(Clone, Debug, uniffi::Record)]
pub struct ChatRelayReceipt {
    pub command_id: String,
    pub digest: Vec<u8>,
    pub sequence: u64,
    pub revision: u64,
    pub withdrawn: bool,
    pub acknowledged_revision: u64,
}
impl From<weft_core::relay::RelayReceipt> for ChatRelayReceipt {
    fn from(v: weft_core::relay::RelayReceipt) -> Self {
        Self {
            command_id: v.command.command_id,
            digest: v.command.digest,
            sequence: v.sequence,
            revision: v.revision,
            withdrawn: v.withdrawn,
            acknowledged_revision: v.acknowledged_revision,
        }
    }
}
#[derive(Clone, Copy, Debug, uniffi::Enum)]
pub enum ChatDeliveryPhase {
    Prepared,
    Submitting,
    RelayAccepted,
    OwnerObserved,
    OutcomeUnknown,
    Failed,
}
#[derive(Clone, Copy, Debug, uniffi::Enum)]
pub enum ChatWithdrawalState {
    NotRequested,
    AwaitingOwner,
    Withdrawn,
    TooLate,
}
#[derive(Clone, Debug, uniffi::Record)]
pub struct ChatCommandState {
    pub workspace_id: String,
    pub execution_node_id: String,
    pub sequence: u64,
    pub command_id: String,
    pub digest: Vec<u8>,
    pub conversation_id: String,
    pub phase: ChatDeliveryPhase,
    pub owner: Option<ChatReceipt>,
    pub relay: Option<ChatRelayReceipt>,
    pub withdrawal: ChatWithdrawalState,
    pub error: Option<DocumentErrorInfo>,
    pub observation_error: Option<DocumentErrorInfo>,
    pub closed: bool,
}
impl From<aster_ui::CommandViewState> for ChatCommandState {
    fn from(v: aster_ui::CommandViewState) -> Self {
        Self {
            workspace_id: v.target.workspace_id,
            execution_node_id: v.target.node_id,
            sequence: v.sequence,
            command_id: v.command_id,
            digest: v.digest,
            conversation_id: v.conversation_id,
            phase: match v.phase {
                aster_ui::DeliveryPhase::Prepared => ChatDeliveryPhase::Prepared,
                aster_ui::DeliveryPhase::Submitting => ChatDeliveryPhase::Submitting,
                aster_ui::DeliveryPhase::RelayAccepted => ChatDeliveryPhase::RelayAccepted,
                aster_ui::DeliveryPhase::OwnerObserved => ChatDeliveryPhase::OwnerObserved,
                aster_ui::DeliveryPhase::OutcomeUnknown => ChatDeliveryPhase::OutcomeUnknown,
                aster_ui::DeliveryPhase::Failed => ChatDeliveryPhase::Failed,
            },
            owner: v.owner.map(Into::into),
            relay: v.relay.map(Into::into),
            withdrawal: match v.withdrawal {
                aster_ui::WithdrawalState::NotRequested => ChatWithdrawalState::NotRequested,
                aster_ui::WithdrawalState::AwaitingOwner => ChatWithdrawalState::AwaitingOwner,
                aster_ui::WithdrawalState::Withdrawn => ChatWithdrawalState::Withdrawn,
                aster_ui::WithdrawalState::TooLate => ChatWithdrawalState::TooLate,
            },
            error: v.error.map(Into::into),
            observation_error: v.observation_error.map(Into::into),
            closed: v.closed,
        }
    }
}
#[derive(Clone, Debug, uniffi::Record)]
pub struct ChatWithdrawal {
    pub too_late: bool,
    pub receipt: ChatReceipt,
}
#[derive(Clone, Debug, uniffi::Record)]
pub struct ChatExecutionChange {
    pub revision: u64,
    pub closed: bool,
    pub failure: Option<DocumentErrorInfo>,
}
