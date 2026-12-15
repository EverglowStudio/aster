use crate::{UiError, UiPhase};
use aster_core::conversation::{
    Conversation, Entry, EntryCursor, TurnRecord, TurnStatus, TurnSummary,
};
use weft_core::items::{ItemBodyAvailability, ItemBodyState};

pub const MAX_PAGE: u32 = 64;
pub const MAX_OPEN_TURNS: usize = 8;
pub const MAX_UI_OPERATIONS: usize = 8;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConversationPage {
    pub entries: Vec<Conversation>,
    pub next_cursor: Option<String>,
}

/// Availability is a storage header, never a claim that Aster publication is complete.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TurnRow {
    pub summary: TurnSummary,
    pub body: ItemBodyState,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TurnPage {
    pub entries: Vec<TurnRow>,
    pub next_cursor: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CatalogChange {
    pub epoch: String,
    pub change_head: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BodyContent {
    Loading,
    Unavailable(ItemBodyAvailability),
    Preparing,
    Page {
        status: TurnStatus,
        error: Option<String>,
        entries: Vec<Entry>,
        next: Option<EntryCursor>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TurnViewState {
    pub sequence: u64,
    pub phase: UiPhase,
    pub record: TurnRecord,
    pub body: Option<ItemBodyState>,
    pub content: BodyContent,
    pub error: Option<UiError>,
}

pub(crate) fn page_limit(limit: u32) -> crate::Result<()> {
    if !(1..=MAX_PAGE).contains(&limit) {
        return Err(UiError::new("InvalidArgument", "page limit must be 1..64"));
    }
    Ok(())
}
