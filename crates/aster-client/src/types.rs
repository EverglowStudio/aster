use serde::{Deserialize, Serialize};
use weft_core::ConnectError;

pub const MAX_PAGE: u32 = 128;
pub const MAX_CONTROL_BYTES: usize = 3 * 1024 * 1024;

/// A live keyset page. Restart pagination when the organization watch changes.
/// Filtering can produce an empty page with a nonempty next cursor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Page<T> {
    pub entries: Vec<T>,
    pub next_cursor: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProjectRef {
    pub project_id: String,
    pub execution_node_id: String,
    pub title: String,
    pub item_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SourceDTO {
    pub source_id: String,
    pub project_id: String,
    pub source_node_id: String,
    pub item_id: String,
    pub title: String,
    pub relative_path: String,
    pub status: SourceStatus,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SelectionKind {
    File,
    Directory,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Selection {
    pub id: String,
    pub project_id: String,
    pub relative_path: String,
    pub kind: SelectionKind,
    pub selected: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SourceProblem {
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

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SourceStatus {
    Ready,
    Missing,
    Deselected,
    Failed(SourceProblem),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LocalSource {
    pub source_id: String,
    pub project_id: String,
    pub selection_id: String,
    pub relative_path: String,
    pub item_id: Option<String>,
    pub status: SourceStatus,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DaemonInfo {
    pub workspace: String,
    pub node_id: String,
}

/// Coalesced invalidation, local to one subscription. Never a durable receipt.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SourceChange {
    pub revision: u64,
}

pub(crate) fn component(value: &str) -> crate::Result<()> {
    if value.is_empty()
        || value.len() > 128
        || !value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
    {
        return Err(ConnectError::invalid_argument("invalid identity"));
    }
    Ok(())
}

pub(crate) fn page_limit(limit: u32) -> crate::Result<()> {
    if !(1..=MAX_PAGE).contains(&limit) {
        return Err(ConnectError::invalid_argument("page limit must be 1..128"));
    }
    Ok(())
}

pub(crate) fn relative(value: &str) -> crate::Result<()> {
    if value.is_empty()
        || value.len() > 4096
        || value.starts_with('/')
        || value.chars().any(char::is_control)
        || value
            .split('/')
            .any(|s| s.is_empty() || s == "." || s == "..")
    {
        return Err(ConnectError::failed_precondition(
            "invalid replicated source path",
        ));
    }
    Ok(())
}
