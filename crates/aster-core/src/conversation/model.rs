use serde::{Deserialize, Serialize};
use weft_core::items::{
    ItemBatchReceipt, ItemBodyAvailability, ItemBodyKey, ItemBodyState, ItemBodyValue,
    ItemSpaceKey, ItemVersion,
};

/// Conversation and turn organization metadata; independent of the body layout.
pub const CONVERSATION_SCHEMA_VERSION: u32 = 1;
pub const CONVERSATION_BODY_SCHEMA_VERSION: u32 = 2;
pub const MAX_TURN_ENTRIES: usize = 1024;
pub const MAX_ENTRY_BLOCKS: usize = 128;
/// A full receipt segment is immutable. The complete body retains every segment
/// under the existing shared body byte/node/history limits, not a per-turn count.
pub const MAX_RECEIPT_SEGMENT_EVENTS: usize = 4096;
pub const MAX_EVENT_BATCH: usize = 32;
/// A publication command performs at most this many changes or entry seals.
/// Larger events retain their durable cursor and continue in another command.
pub const MAX_PUBLICATION_STEPS: usize = 32;
pub const MAX_EVENT_CHANGES: usize = MAX_TURN_ENTRIES * 2 + 1;
pub const MAX_PAGE_SIZE: u32 = 128;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Conversation {
    pub space: ItemSpaceKey,
    pub item_id: String,
    pub title: String,
    pub project_id: String,
    pub execution_node_id: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TurnRole {
    User,
    Assistant,
}

/// Codex identifiers are source references, never Graph Item identities.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceTurn {
    pub thread_id: String,
    pub turn_id: String,
}

/// Immutable, small organization metadata. Status and content live in the body.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnRecord {
    pub key: ItemBodyKey,
    pub conversation_id: String,
    pub role: TurnRole,
    pub execution_node_id: String,
    pub cause_item_id: Option<String>,
    pub source: Option<SourceTurn>,
    /// Fixed at organization creation, before the independent body write.
    pub input_digest: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EntryRole {
    User,
    Assistant,
    Tool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TurnStatus {
    Running,
    Completed,
    Interrupted,
    Failed,
}

impl TurnStatus {
    pub fn is_terminal(self) -> bool {
        self != Self::Running
    }

    pub(super) fn permits_entry_observation(self, entry: &Entry) -> bool {
        entry.status.is_terminal()
            || (self == Self::Completed
                && entry.status == Self::Running
                && matches!(entry.role, EntryRole::Assistant | EntryRole::Tool)
                && entry.tool_call_id.is_some()
                && !entry.blocks.is_empty()
                && entry.blocks.iter().all(|block| {
                    matches!(
                        &block.content,
                        BlockContent::Tool {
                            status: Self::Running,
                            ..
                        }
                    )
                }))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Entry {
    pub entry_id: String,
    pub source_item_id: Option<String>,
    pub role: EntryRole,
    pub tool_call_id: Option<String>,
    pub status: TurnStatus,
    pub blocks: Vec<Block>,
}

impl Entry {
    /// Validate a normalized entry against its enclosing role and the shared
    /// structured-body limits before persisting a publication intent.
    pub fn validate(&self, role: TurnRole) -> super::ConversationResult<()> {
        super::schema::validate_entry(self, role)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Block {
    pub block_id: String,
    pub content: BlockContent,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PlanStepStatus {
    Pending,
    InProgress,
    Completed,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlanStep {
    pub step: String,
    pub status: PlanStepStatus,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum BlockContent {
    Text {
        text: String,
    },
    Thought {
        text: String,
    },
    Plan {
        text: String,
    },
    /// A turn-level plan snapshot, distinct from streamed plan prose. Step
    /// statuses are source facts and do not become completed on cancellation.
    PlanSteps {
        explanation: Option<String>,
        steps: Vec<PlanStep>,
    },
    Tool {
        name: String,
        status: TurnStatus,
        input: ItemBodyValue,
        output: String,
        result: ItemBodyValue,
    },
    DocumentRef {
        item_id: String,
    },
}

/// A normalized publication event, persisted by `aster-runtime` before calling the reducer.
/// `sequence` starts at one for this role record, regardless of adapter restarts.
/// Replays retain both the original ID and the original sequence. A gap is
/// rejected without buffering; it must be repaired from the durable source log.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceEvent {
    pub event_id: String,
    pub sequence: u64,
    pub source: SourceTurn,
    pub changes: Vec<TurnChange>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum TurnChange {
    /// New entries append in source order. Full item/completed snapshots reconcile
    /// existing blocks by stable ID and edit their Text containers in place.
    UpsertEntry {
        entry: Entry,
    },
    AppendBlock {
        entry_id: String,
        block: Block,
    },
    /// Text, thought and plan content, or the output Text of a tool block.
    AppendText {
        entry_id: String,
        block_id: String,
        text: String,
    },
    CompleteEntry {
        entry_id: String,
        status: TurnStatus,
    },
    /// Completed turns retain the last observed state of identified running
    /// tool call/result entries. Other entries must already be terminal. A
    /// retained running tool is neither an active owner nor a live request;
    /// the entire transcript remains immutable after this event. Failure and
    /// interruption still seal unfinished entries with the terminal status.
    Finish {
        status: TurnStatus,
        error: Option<String>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TurnProjection {
    pub status: TurnStatus,
    pub error: Option<String>,
    pub entries: Vec<Entry>,
    pub next_sequence: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TurnContent {
    Unavailable(ItemBodyAvailability),
    /// Initialization or publication is incomplete. A causally ready Weft raw
    /// prefix can still lack Aster's closing publication marker.
    Preparing,
    Ready(TurnProjection),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TurnSnapshot {
    pub record: TurnRecord,
    pub state: ItemBodyState,
    pub content: TurnContent,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TurnSummary {
    pub record: TurnRecord,
    pub edge_id: String,
    pub position: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Page<T> {
    pub entries: Vec<T>,
    /// Opaque live Weft keyset cursor; restart when the organization watch changes.
    pub through: String,
    pub has_more: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EntryCursor {
    pub key: ItemBodyKey,
    pub version: ItemVersion,
    pub next_index: u32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EntryPage {
    pub record: TurnRecord,
    pub state: ItemBodyState,
    pub status: Option<TurnStatus>,
    pub error: Option<String>,
    pub preparing: bool,
    pub entries: Vec<Entry>,
    pub next: Option<EntryCursor>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CreatedConversation {
    pub conversation: Conversation,
    pub receipt: ItemBatchReceipt,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Publication {
    /// Receipt of the final acknowledged command; a large publication may have
    /// committed earlier bounded commands before this final receipt.
    Applied(ItemBatchReceipt),
    /// The body already contains the same durable initialization/event digest.
    AlreadyApplied,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PublishedTurn {
    pub snapshot: TurnSnapshot,
    pub publication: Publication,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SubmittedInput {
    pub turn: PublishedTurn,
    /// Digest of the submitted UTF-8 text; pair it with key and body version.
    pub text_digest: String,
}
