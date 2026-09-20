use serde::{Deserialize, Serialize};
use std::path::{Component, Path};
use weft_core::{ConnectError, items::ItemBodyKey};

pub const MAX_TEXT_BYTES: usize = weft_core::items::MAX_ITEM_BODY_BYTES;
pub const SCAN_BATCH: usize = 64;
pub const SOURCE_PAGE: u64 = 128;
pub const MAX_SELECTIONS: u64 = 256;
pub const MAX_DEPTH: usize = 64;
pub const EVENT_CAPACITY: usize = 128;
pub const MAX_LIVE_IDENTITIES: usize = 4096;
pub const MAX_PATH_BYTES: usize = 4096;

pub type Result<T> = std::result::Result<T, ConnectError>;

/// Replicated project identity. An execution path is deliberately absent.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProjectRef {
    pub project_id: String,
    pub execution_node_id: String,
    pub title: String,
    pub item_id: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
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

/// Source failures never replace the last successfully published body.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PublishedSource {
    pub source_id: String,
    pub project_id: String,
    pub selection_id: String,
    pub relative_path: String,
    pub status: SourceStatus,
    pub document: Option<ItemBodyKey>,
    pub content_hash: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BatchReport {
    pub examined: usize,
    pub published: usize,
    pub rejected: usize,
    pub complete: bool,
    pub events_overflowed: bool,
    pub watch_unavailable: bool,
    /// At most SCAN_BATCH entries; paths are relative to an explicitly selected project.
    pub problems: Vec<(String, SourceProblem)>,
}

pub(super) fn relative(path: &Path) -> Result<String> {
    path.to_str()
        .filter(|s| s.len() <= MAX_PATH_BYTES && !s.chars().any(char::is_control))
        .ok_or_else(|| ConnectError::invalid_argument("invalid source path"))?;
    if path
        .components()
        .any(|c| !matches!(c, Component::Normal(_) | Component::CurDir))
    {
        return Err(ConnectError::invalid_argument(
            "source path must stay inside the project",
        ));
    }
    let normalized: std::path::PathBuf = path
        .components()
        .filter_map(|c| match c {
            Component::Normal(v) => Some(v),
            _ => None,
        })
        .collect();
    Ok(normalized.to_string_lossy().into_owned())
}

pub(super) fn included(selection: &Selection, path: &str) -> bool {
    match selection.kind {
        SelectionKind::File => selection.relative_path == path,
        SelectionKind::Directory => {
            Path::new(path).starts_with(&selection.relative_path) && text_extension(Path::new(path))
        }
    }
}

pub(super) fn text_extension(path: &Path) -> bool {
    path.extension().and_then(|v| v.to_str()).is_some_and(|v| {
        v.eq_ignore_ascii_case("md")
            || v.eq_ignore_ascii_case("markdown")
            || v.eq_ignore_ascii_case("txt")
    })
}
