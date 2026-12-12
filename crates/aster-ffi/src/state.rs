//! Small typed projections of the existing Document Item contract, without JSON payloads.

use aster_core as core;

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct DocumentIdentity {
    pub workspace_id: String,
    pub item_id: String,
}
impl From<core::ItemBodyKey> for DocumentIdentity {
    fn from(value: core::ItemBodyKey) -> Self {
        Self {
            workspace_id: value.space.workspace_id,
            item_id: value.item_id,
        }
    }
}

pub type DocumentPeerVersion = core::ItemPeerVersion;
#[uniffi::remote(Record)]
pub struct DocumentPeerVersion {
    pub peer_id: u64,
    pub counter: u32,
}

pub type DocumentReceipt = core::ItemBatchReceipt;
#[uniffi::remote(Record)]
pub struct DocumentReceipt {
    pub durable: bool,
    pub applied: bool,
    pub duplicate: bool,
    pub batch_id: String,
    pub sequence: u64,
}

#[derive(Clone, Debug, uniffi::Record)]
pub struct CreatedDocument {
    pub identity: DocumentIdentity,
    pub receipt: DocumentReceipt,
}

pub type DocumentErrorInfo = core::UiError;
#[uniffi::remote(Record)]
pub struct DocumentErrorInfo {
    pub code: String,
    pub message: String,
}

pub type DocumentPhase = core::UiPhase;
#[uniffi::remote(Enum)]
pub enum DocumentPhase {
    Connecting,
    Ready,
    Reconnecting,
    Disconnected,
    Closed,
}

pub type DocumentBodyAvailability = core::ItemBodyAvailability;
#[uniffi::remote(Enum)]
pub enum DocumentBodyAvailability {
    NotLoaded,
    AwaitingInitialization,
    Ready,
}

pub type DocumentSaveOutcome = core::ItemDocumentUiOutcome;
#[uniffi::remote(Enum)]
pub enum DocumentSaveOutcome {
    Idle,
    Acknowledged,
    Conflict,
    Failure,
    OutcomeUnknown,
}

#[derive(Clone, Debug, uniffi::Record)]
pub struct DocumentMetadata {
    pub title: String,
    pub alive: bool,
    pub body_ref: Option<String>,
    pub version: Vec<DocumentPeerVersion>,
}

#[derive(Clone, Debug, uniffi::Record)]
pub struct DocumentBody {
    pub availability: DocumentBodyAvailability,
    /// None is unavailable; Some("") is an initialized, empty document.
    pub text: Option<String>,
    pub selected: bool,
    pub version: Vec<DocumentPeerVersion>,
}

#[derive(Clone, Debug, uniffi::Record)]
pub struct DocumentSaveState {
    pub pending: u32,
    pub command_id: String,
    pub expected_version: Option<Vec<DocumentPeerVersion>>,
    pub outcome: DocumentSaveOutcome,
    pub receipt: Option<DocumentReceipt>,
    pub error: Option<DocumentErrorInfo>,
}
impl From<core::ItemDocumentSaveState> for DocumentSaveState {
    fn from(value: core::ItemDocumentSaveState) -> Self {
        Self {
            pending: value.pending,
            command_id: value.last_command_id,
            expected_version: value.last_expected_version,
            outcome: value.outcome,
            receipt: value.last_ack,
            error: value.error,
        }
    }
}

#[derive(Clone, Debug, uniffi::Record)]
pub struct DocumentState {
    pub sequence: u64,
    pub identity: DocumentIdentity,
    pub phase: DocumentPhase,
    pub metadata: Option<DocumentMetadata>,
    pub body: Option<DocumentBody>,
    pub title_save: DocumentSaveState,
    pub body_save: DocumentSaveState,
    pub error: Option<DocumentErrorInfo>,
}
impl From<core::ItemDocumentUiState> for DocumentState {
    fn from(value: core::ItemDocumentUiState) -> Self {
        Self {
            sequence: value.sequence,
            identity: value.key.into(),
            phase: value.phase,
            metadata: value.metadata.map(|metadata| DocumentMetadata {
                title: metadata.item.summary.title,
                alive: metadata.item.summary.alive,
                body_ref: metadata.item.body_ref,
                version: metadata.state.applied_version,
            }),
            body: value.body.map(|body| DocumentBody {
                availability: body.state.availability,
                text: body.text,
                selected: body.state.selected,
                version: body.state.applied_version,
            }),
            title_save: value.title_save.into(),
            body_save: value.body_save.into(),
            error: value.error,
        }
    }
}
