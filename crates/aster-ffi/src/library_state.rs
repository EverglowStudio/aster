//! Bounded, path-free product projections consumed by the native document UI.
use crate::{
    DocumentBodyAvailability, DocumentErrorInfo, DocumentIdentity, DocumentPhase, DocumentState,
};
use weft_core::peer::{RouteKind, RoutePhase, RouteStatus};

#[derive(Clone, Debug, uniffi::Record)]
pub struct LibraryProject {
    pub project_id: String,
    pub execution_node_id: String,
    pub title: String,
    pub item_id: String,
}

impl From<aster_client::ProjectRef> for LibraryProject {
    fn from(value: aster_client::ProjectRef) -> Self {
        Self {
            project_id: value.project_id,
            execution_node_id: value.execution_node_id,
            title: value.title,
            item_id: value.item_id,
        }
    }
}

#[derive(Clone, Debug, uniffi::Record)]
pub struct LibraryProjectPage {
    pub entries: Vec<LibraryProject>,
    pub next_cursor: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum LibrarySourceStatus {
    Ready,
    Missing,
    Deselected,
    Failed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum LibrarySourceProblem {
    PermissionDenied,
    Symlink,
    NotRegular,
    InvalidUtf8,
    Binary,
    TooLarge,
    Unstable,
    Io,
    DepthLimit,
    InvalidPath,
}

#[derive(Clone, Debug, uniffi::Record)]
pub struct LibrarySource {
    pub source_id: String,
    pub project_id: String,
    pub source_node_id: String,
    pub item_id: String,
    pub title: String,
    /// Relative to an explicitly selected project; never a computer root.
    pub relative_path: String,
    pub status: LibrarySourceStatus,
    pub problem: Option<LibrarySourceProblem>,
    pub markdown: bool,
}

impl From<aster_client::SourceDTO> for LibrarySource {
    fn from(value: aster_client::SourceDTO) -> Self {
        let (status, problem) = source_status(value.status);
        let markdown = std::path::Path::new(&value.relative_path)
            .extension()
            .and_then(|extension| extension.to_str())
            .is_some_and(|extension| {
                extension.eq_ignore_ascii_case("md") || extension.eq_ignore_ascii_case("markdown")
            });
        Self {
            source_id: value.source_id,
            project_id: value.project_id,
            source_node_id: value.source_node_id,
            item_id: value.item_id,
            title: value.title,
            relative_path: value.relative_path,
            status,
            problem,
            markdown,
        }
    }
}

fn source_status(
    value: aster_client::SourceStatus,
) -> (LibrarySourceStatus, Option<LibrarySourceProblem>) {
    use aster_client::{SourceProblem as P, SourceStatus as S};
    match value {
        S::Ready => (LibrarySourceStatus::Ready, None),
        S::Missing => (LibrarySourceStatus::Missing, None),
        S::Deselected => (LibrarySourceStatus::Deselected, None),
        S::Failed(problem) => (
            LibrarySourceStatus::Failed,
            Some(match problem {
                P::PermissionDenied => LibrarySourceProblem::PermissionDenied,
                P::Symlink => LibrarySourceProblem::Symlink,
                P::NotRegular => LibrarySourceProblem::NotRegular,
                P::InvalidUtf8 => LibrarySourceProblem::InvalidUtf8,
                P::Binary => LibrarySourceProblem::Binary,
                P::TooLarge => LibrarySourceProblem::TooLarge,
                P::Unstable => LibrarySourceProblem::Unstable,
                P::Io => LibrarySourceProblem::Io,
                P::DepthLimit => LibrarySourceProblem::DepthLimit,
                P::InvalidPath => LibrarySourceProblem::InvalidPath,
            }),
        ),
    }
}

#[derive(Clone, Debug, uniffi::Record)]
pub struct LibrarySourcePage {
    pub entries: Vec<LibrarySource>,
    pub next_cursor: Option<String>,
}

/// One lookup page; an empty page with a cursor is not a missing document.
#[derive(Clone, Debug, uniffi::Record)]
pub struct DocumentLinkPage {
    pub identities: Vec<DocumentIdentity>,
    pub next_cursor: Option<String>,
}

#[derive(Clone, Debug, uniffi::Record)]
pub struct LibraryLocalSource {
    pub source_id: String,
    pub project_id: String,
    pub selection_id: String,
    pub relative_path: String,
    pub item_id: Option<String>,
    pub status: LibrarySourceStatus,
    pub problem: Option<LibrarySourceProblem>,
}

impl From<aster_client::LocalSource> for LibraryLocalSource {
    fn from(value: aster_client::LocalSource) -> Self {
        let (status, problem) = source_status(value.status);
        Self {
            source_id: value.source_id,
            project_id: value.project_id,
            selection_id: value.selection_id,
            relative_path: value.relative_path,
            item_id: value.item_id,
            status,
            problem,
        }
    }
}

#[derive(Clone, Debug, uniffi::Record)]
pub struct LibraryLocalSourcePage {
    pub entries: Vec<LibraryLocalSource>,
    pub next_cursor: Option<String>,
}

#[derive(Clone, Copy, Debug, uniffi::Enum)]
pub enum LibrarySelectionKind {
    File,
    Directory,
}

impl From<LibrarySelectionKind> for aster_client::SelectionKind {
    fn from(value: LibrarySelectionKind) -> Self {
        match value {
            LibrarySelectionKind::File => Self::File,
            LibrarySelectionKind::Directory => Self::Directory,
        }
    }
}

#[derive(Clone, Debug, uniffi::Record)]
pub struct LibrarySelection {
    pub id: String,
    pub project_id: String,
    pub relative_path: String,
    pub kind: LibrarySelectionKind,
    pub selected: bool,
}

impl From<aster_client::Selection> for LibrarySelection {
    fn from(value: aster_client::Selection) -> Self {
        Self {
            id: value.id,
            project_id: value.project_id,
            relative_path: value.relative_path,
            kind: match value.kind {
                aster_client::SelectionKind::File => LibrarySelectionKind::File,
                aster_client::SelectionKind::Directory => LibrarySelectionKind::Directory,
            },
            selected: value.selected,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum LibraryRoute {
    LocalCache,
    Daemon,
    Lan,
    Cloud,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum LibraryConnectionPhase {
    LocalOnly,
    Connecting,
    Connected,
    Reconnecting,
    Closed,
    Failed,
}

#[derive(Clone, Debug, uniffi::Record)]
pub struct LibraryConnection {
    pub phase: LibraryConnectionPhase,
    pub route: LibraryRoute,
    pub generation: u64,
    pub error: Option<DocumentErrorInfo>,
}

impl LibraryConnection {
    pub(crate) fn local() -> Self {
        Self {
            phase: LibraryConnectionPhase::LocalOnly,
            route: LibraryRoute::LocalCache,
            generation: 0,
            error: None,
        }
    }
}

impl From<RouteStatus> for LibraryConnection {
    fn from(value: RouteStatus) -> Self {
        Self {
            phase: match value.phase {
                RoutePhase::Connecting => LibraryConnectionPhase::Connecting,
                RoutePhase::Connected => LibraryConnectionPhase::Connected,
                RoutePhase::Reconnecting => LibraryConnectionPhase::Reconnecting,
                RoutePhase::Closed => LibraryConnectionPhase::Closed,
                RoutePhase::Failed => LibraryConnectionPhase::Failed,
            },
            route: match value.route {
                Some(RouteKind::Lan) => LibraryRoute::Lan,
                Some(RouteKind::Cloud) => LibraryRoute::Cloud,
                None => LibraryRoute::LocalCache,
            },
            generation: value.generation,
            error: value.last_error.map(|error| DocumentErrorInfo {
                code: format!("{error:?}"),
                message: error.to_string(),
            }),
        }
    }
}

#[derive(Clone, Debug, uniffi::Record)]
pub struct LibraryChange {
    pub head: u64,
    pub pending: u32,
}

/// Subscription-local invalidation only; never a durable publication receipt.
#[derive(Clone, Debug, uniffi::Record)]
pub struct LibrarySourceChange {
    pub revision: Option<u64>,
    pub error: Option<DocumentErrorInfo>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum DocumentReadAccess {
    NotLoaded,
    Syncing,
    Readable,
    Cached,
    Unavailable,
    Error,
    Closed,
}

#[derive(Clone, Debug, uniffi::Record)]
pub struct DocumentReadState {
    pub document: DocumentState,
    pub access: DocumentReadAccess,
}

impl DocumentReadState {
    pub(crate) fn project(document: DocumentState, connection: &LibraryConnection) -> Self {
        let available = document.body.as_ref().is_some_and(|body| {
            body.availability == DocumentBodyAvailability::Ready && body.text.is_some()
        });
        let connected = connection.phase == LibraryConnectionPhase::Connected
            && document.phase == DocumentPhase::Ready;
        let access = if document.phase == DocumentPhase::Closed {
            DocumentReadAccess::Closed
        } else if document
            .metadata
            .as_ref()
            .is_some_and(|metadata| !metadata.alive)
        {
            DocumentReadAccess::Unavailable
        } else if available {
            if connected {
                DocumentReadAccess::Readable
            } else {
                DocumentReadAccess::Cached
            }
        } else if document.error.is_some() || connection.phase == LibraryConnectionPhase::Failed {
            DocumentReadAccess::Error
        } else if connected {
            DocumentReadAccess::Syncing
        } else {
            DocumentReadAccess::NotLoaded
        };
        Self { document, access }
    }
}

#[derive(Clone, Debug, uniffi::Enum)]
pub enum AppleDiscoveryKind {
    Resolved {
        service_id: String,
        hostname: String,
        port: u16,
        txt: Vec<u8>,
    },
    Removed {
        service_id: String,
    },
    NetworkChanged,
    Failed,
}

#[derive(Clone, Debug, uniffi::Record)]
pub struct AppleDiscoveryEvent {
    pub generation: u64,
    pub sequence: u64,
    pub kind: AppleDiscoveryKind,
}
