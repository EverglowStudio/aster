//! Conversation metadata graphs and independently persisted role turns.
//!
//! Source events must be durably assigned an ID and a consecutive per-record
//! sequence by the execution owner before publication. Adapter delivery order is
//! not a durable sequence or an exactly-once external execution guarantee.
//! prepare_events returns one bounded command and has_more; publish_events drains
//! those commands. Replaying the same durable events resumes a partial publication
//! after reopening storage. Readers expose Preparing until its final receipt.
//! This module owns no queue, database, task, subscription, or external process.

mod model;
mod reducer;
mod schema;
mod store;

pub use model::*;
pub use reducer::{PreparedEvents, prepare_events};
pub use schema::project_body;
pub use store::Conversations;

pub const CONVERSATION_TYPE: &str = "aster:conversation";
pub const TURN_TYPE: &str = "aster:turn";
pub const CONTAINS_RELATION: &str = "aster:contains";
pub const CAUSES_RELATION: &str = "aster:causes";

/// Declare the business types and the two independently queryable relations.
pub fn graph_schema() -> weft_core::items::schema::SchemaSet {
    use weft_core::items::{ItemSchemaCardinality::Many, schema::SchemaSet};
    let mut schema = SchemaSet::new("aster:conversation:schema:v1");
    schema
        .item_type(CONVERSATION_TYPE)
        .item_type(TURN_TYPE)
        .relation(CONTAINS_RELATION, &[CONVERSATION_TYPE], &[TURN_TYPE], Many)
        .relation(CAUSES_RELATION, &[TURN_TYPE], &[TURN_TYPE], Many);
    schema
}

use std::fmt;
use weft_core::{
    ConnectError,
    items::{ItemBodyAvailability, ItemError},
};

/// A domain failure never logs message content, source parameters, or credentials.
#[derive(Debug)]
pub enum ConversationError {
    Platform(ConnectError),
    Invalid(&'static str),
    Schema,
    Capacity,
    NotReady(ItemBodyAvailability),
    Preparing,
    WrongWriter,
    WrongSource,
    Conflict,
    SequenceGap { expected: u64, actual: u64 },
    Terminal,
    StaleCursor,
    Unacknowledged,
}

impl fmt::Display for ConversationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Platform(error) => write!(f, "conversation storage: {error}"),
            Self::Invalid(field) => write!(f, "invalid conversation {field}"),
            Self::Schema => f.write_str("unsupported or invalid conversation schema"),
            Self::Capacity => f.write_str("conversation resource limit exceeded"),
            Self::NotReady(_) => f.write_str("turn body has not arrived"),
            Self::Preparing => f.write_str("turn body publication is incomplete"),
            Self::WrongWriter => f.write_str("turn belongs to another execution node"),
            Self::WrongSource => f.write_str("event belongs to another source turn"),
            Self::Conflict => f.write_str("turn identity or event contents conflict"),
            Self::SequenceGap { expected, actual } => {
                write!(f, "expected turn event {expected}, received {actual}")
            }
            Self::Terminal => f.write_str("completed turn or entry is immutable"),
            Self::StaleCursor => f.write_str("turn changed; restart entry pagination"),
            Self::Unacknowledged => f.write_str("turn write was not durably acknowledged"),
        }
    }
}

impl std::error::Error for ConversationError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Platform(error) => Some(error),
            _ => None,
        }
    }
}
impl From<ConnectError> for ConversationError {
    fn from(value: ConnectError) -> Self {
        Self::Platform(value)
    }
}

pub type ConversationResult<T> = Result<T, ConversationError>;

/// Retain the original validation failure at the persisted-data boundary.
/// Schema and incomplete publication errors already have distinct semantics.
pub(super) fn stored_validation(error: ConversationError) -> ConversationError {
    match error {
        ConversationError::Invalid(_)
        | ConversationError::Capacity
        | ConversationError::Conflict => ConversationError::Platform(
            ConnectError::data_loss(format!(
                "stored conversation data failed validation: {error}"
            ))
            .with_source(error),
        ),
        error => error,
    }
}

pub(super) fn id(value: &str) -> ConversationResult<()> {
    if value.is_empty() || value.len() > 128 || value.contains('\0') {
        Err(ConversationError::Invalid("identifier"))
    } else {
        Ok(())
    }
}

pub(super) fn digest(value: &impl serde::Serialize) -> ConversationResult<String> {
    // Hash incrementally; rejecting oversized caller input must not first allocate
    // an unbounded serialized event or a second copy of a large tool result.
    struct Writer {
        hash: blake3::Hasher,
        bytes: usize,
        full: bool,
    }
    impl std::io::Write for Writer {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            if bytes.len()
                > weft_core::items::MAX_ITEM_BODY_PROJECTION_BYTES.saturating_sub(self.bytes)
            {
                self.full = true;
                return Err(std::io::ErrorKind::InvalidData.into());
            }
            self.hash.update(bytes);
            self.bytes += bytes.len();
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut writer = Writer {
        hash: blake3::Hasher::new(),
        bytes: 0,
        full: false,
    };
    if serde_json::to_writer(&mut writer, value).is_err() {
        return Err(if writer.full {
            ConversationError::Capacity
        } else {
            ConversationError::Schema
        });
    }
    Ok(writer.hash.finalize().to_hex().to_string())
}

pub(super) fn structure_error(error: ItemError) -> ConversationError {
    match error {
        ItemError::Capacity => ConversationError::Capacity,
        ItemError::InvalidMutation => ConversationError::Invalid("structured content"),
        _ => ConversationError::Schema,
    }
}
