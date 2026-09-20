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

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct DocumentPeerVersion {
    pub peer_id: u64,
    pub counter: u32,
}
impl From<core::ItemPeerVersion> for DocumentPeerVersion {
    fn from(value: core::ItemPeerVersion) -> Self {
        Self {
            peer_id: value.peer_id,
            counter: value.counter,
        }
    }
}
impl From<DocumentPeerVersion> for core::ItemPeerVersion {
    fn from(value: DocumentPeerVersion) -> Self {
        Self {
            peer_id: value.peer_id,
            counter: value.counter,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct DocumentReceipt {
    pub durable: bool,
    pub applied: bool,
    pub duplicate: bool,
    pub batch_id: String,
    pub sequence: u64,
}
impl From<core::ItemBatchReceipt> for DocumentReceipt {
    fn from(value: core::ItemBatchReceipt) -> Self {
        Self {
            durable: value.durable,
            applied: value.applied,
            duplicate: value.duplicate,
            batch_id: value.batch_id,
            sequence: value.sequence,
        }
    }
}

#[derive(Clone, Debug, uniffi::Record)]
pub struct CreatedDocument {
    pub identity: DocumentIdentity,
    pub receipt: DocumentReceipt,
}

#[derive(Clone, Debug, uniffi::Record)]
pub struct DocumentErrorInfo {
    pub code: String,
    pub message: String,
}
impl From<core::UiError> for DocumentErrorInfo {
    fn from(value: core::UiError) -> Self {
        Self {
            code: value.code,
            message: value.message,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum DocumentPhase {
    Connecting,
    Ready,
    Reconnecting,
    Disconnected,
    Closed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum DocumentBodyAvailability {
    NotLoaded,
    AwaitingInitialization,
    Ready,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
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
            expected_version: value
                .last_expected_version
                .map(|v| v.into_iter().map(Into::into).collect()),
            outcome: match value.outcome {
                core::ItemDocumentUiOutcome::Idle => DocumentSaveOutcome::Idle,
                core::ItemDocumentUiOutcome::Acknowledged => DocumentSaveOutcome::Acknowledged,
                core::ItemDocumentUiOutcome::Conflict => DocumentSaveOutcome::Conflict,
                core::ItemDocumentUiOutcome::Failure => DocumentSaveOutcome::Failure,
                core::ItemDocumentUiOutcome::OutcomeUnknown => DocumentSaveOutcome::OutcomeUnknown,
            },
            receipt: value.last_ack.map(Into::into),
            error: value.error.map(Into::into),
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
            phase: match value.phase {
                core::UiPhase::Connecting => DocumentPhase::Connecting,
                core::UiPhase::Ready => DocumentPhase::Ready,
                core::UiPhase::Reconnecting => DocumentPhase::Reconnecting,
                core::UiPhase::Disconnected => DocumentPhase::Disconnected,
                core::UiPhase::Closed => DocumentPhase::Closed,
            },
            metadata: value.metadata.map(|metadata| DocumentMetadata {
                title: metadata.item.summary.title,
                alive: metadata.item.summary.alive,
                body_ref: metadata.item.body_ref,
                version: metadata
                    .state
                    .applied_version
                    .into_iter()
                    .map(Into::into)
                    .collect(),
            }),
            body: value.body.map(|body| DocumentBody {
                availability: match body.state.availability {
                    core::ItemBodyAvailability::NotLoaded => DocumentBodyAvailability::NotLoaded,
                    core::ItemBodyAvailability::AwaitingInitialization => {
                        DocumentBodyAvailability::AwaitingInitialization
                    }
                    core::ItemBodyAvailability::Ready => DocumentBodyAvailability::Ready,
                },
                text: body.text,
                selected: body.state.selected,
                version: body
                    .state
                    .applied_version
                    .into_iter()
                    .map(Into::into)
                    .collect(),
            }),
            title_save: value.title_save.into(),
            body_save: value.body_save.into(),
            error: value.error.map(Into::into),
        }
    }
}
