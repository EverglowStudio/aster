//! Typed conversation projections. Bodies never cross the binding as JSON strings.
pub mod durable;
pub use durable::*;

use crate::{
    DocumentBodyAvailability, DocumentErrorInfo, DocumentIdentity, DocumentPeerVersion,
    DocumentPhase,
};
use aster_client::execution::command;
use aster_core::conversation as core;
use weft_core::items::ItemBodyValue;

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
pub type ChatRole = core::TurnRole;
#[uniffi::remote(Enum)]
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
            role: v.role,
            execution_node_id: v.execution_node_id,
            cause_item_id: v.cause_item_id,
            thread_id: v.source.as_ref().map(|v| v.thread_id.clone()),
            turn_id: v.source.map(|v| v.turn_id),
        }
    }
}
#[derive(Clone, Debug, uniffi::Record)]
pub struct ChatBodyHeader {
    pub availability: DocumentBodyAvailability,
    pub version: Vec<DocumentPeerVersion>,
    pub head: u64,
    pub pending: u32,
    pub selected: bool,
}
impl From<weft_core::items::ItemBodyState> for ChatBodyHeader {
    fn from(v: weft_core::items::ItemBodyState) -> Self {
        Self {
            availability: v.availability,
            version: v.applied_version,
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
pub type ChatCatalogChange = aster_ui::CatalogChange;
#[uniffi::remote(Record)]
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
            version: v.version,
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
            version: v.version,
            next_index: v.next_index,
        }
    }
}
pub type ChatTurnStatus = core::TurnStatus;
#[uniffi::remote(Enum)]
pub enum ChatTurnStatus {
    Running,
    Completed,
    Interrupted,
    Failed,
}
pub type ChatEntryRole = core::EntryRole;
#[uniffi::remote(Enum)]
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
            role: v.role,
            tool_call_id: v.tool_call_id,
            status: v.status,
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
pub type ChatPlanStatus = core::PlanStepStatus;
#[uniffi::remote(Enum)]
pub enum ChatPlanStatus {
    Pending,
    InProgress,
    Completed,
}
pub type ChatPlanStep = core::PlanStep;
#[uniffi::remote(Record)]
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
                    status,
                    input: input.into(),
                    output,
                    result: result.into(),
                },
                core::BlockContent::PlanSteps { explanation, steps } => {
                    ChatBlockContent::PlanSteps { explanation, steps }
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
        availability: DocumentBodyAvailability,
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
            phase: v.phase,
            turn: v.record.into(),
            body: v.body.map(Into::into),
            content: match v.content {
                aster_ui::BodyContent::Loading => ChatBodyContent::Loading,
                aster_ui::BodyContent::Unavailable(value) => ChatBodyContent::Unavailable {
                    availability: value,
                },
                aster_ui::BodyContent::Preparing => ChatBodyContent::Preparing,
                aster_ui::BodyContent::Page {
                    status,
                    error,
                    entries,
                    next,
                } => ChatBodyContent::Page {
                    status,
                    error,
                    entries: entries.into_iter().map(Into::into).collect(),
                    next: next.map(Into::into),
                },
            },
            error: v.error,
        }
    }
}

pub type ChatCommandStatus = command::CommandStatus;
#[uniffi::remote(Enum)]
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
pub type ChatCommandFailure = command::CommandFailure;
#[uniffi::remote(Enum)]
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
pub type ChatReceiptAction = aster_ui::ReceiptAction;
#[uniffi::remote(Enum)]
pub enum ChatReceiptAction {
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
#[derive(Clone, Debug, uniffi::Record)]
pub struct ChatReceipt {
    pub control_target: Option<crate::ChatTurnTarget>,
    /// Only the panel projects an action. Return it unchanged to check_receipt.
    pub action: Option<ChatReceiptAction>,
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
        Self::project(v, None)
    }
}
impl ChatReceipt {
    pub(crate) fn project(
        v: command::CommandReceipt,
        panel: Option<&aster_ui::CommandPanelState>,
    ) -> Self {
        Self {
            control_target: aster_ui::control_target(&v).map(Into::into),
            action: panel.and_then(|state| state.receipt_action(&v)),
            command_id: v.command_id,
            digest: v.digest,
            conversation_id: v.conversation_id,
            accepted_sequence: v.accepted_sequence,
            revision: v.revision,
            status: v.status,
            failure: v.failure,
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
impl From<command::CommandPage> for ChatReceiptPage {
    fn from(value: command::CommandPage) -> Self {
        Self {
            entries: value.entries.into_iter().map(Into::into).collect(),
            through: value.through,
            has_more: value.has_more,
        }
    }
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
pub type ChatDeliveryPhase = aster_ui::DeliveryPhase;
#[uniffi::remote(Enum)]
pub enum ChatDeliveryPhase {
    Prepared,
    Submitting,
    RelayAccepted,
    OwnerObserved,
    OutcomeUnknown,
    Failed,
}
pub type ChatWithdrawalState = aster_ui::WithdrawalState;
#[uniffi::remote(Enum)]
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
            phase: v.phase,
            owner: v.owner.map(Into::into),
            relay: v.relay.map(Into::into),
            withdrawal: v.withdrawal,
            error: v.error,
            observation_error: v.observation_error,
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
impl From<aster_client::execution::ExecutionState> for ChatExecutionChange {
    fn from(value: aster_client::execution::ExecutionState) -> Self {
        Self {
            revision: value.revision,
            closed: value.closed,
            failure: value.failure.map(Into::into),
        }
    }
}
