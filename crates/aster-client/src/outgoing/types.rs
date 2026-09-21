use aster_codex_protocol::TurnTarget;
use serde::{Deserialize, Serialize};
use weft_core::relay::{RelayCommand, RelayReceipt, RelayTarget};

use crate::execution::command::{CommandEnvelope, CommandReceipt, MAX_COMMAND_BYTES, Withdrawal};

/// Body preparation has its own budget; command envelopes remain 256 KiB.
pub const MAX_PREPARATION_TEXT_BYTES: usize = weft_core::items::MAX_ITEM_BODY_BYTES;
pub const MAX_PREPARATION_BYTES: u64 = 64 * 1024 * 1024;
pub const MAX_OUTBOX_PAGE_BYTES: usize = 1024 * 1024;
// JSON may escape every byte of a bounded input text as six ASCII characters.
pub(super) const MAX_PREPARATION_JSON_BYTES: usize =
    6 * MAX_PREPARATION_TEXT_BYTES + MAX_COMMAND_BYTES;
pub(super) const MAX_RECEIPT_BYTES: usize = 4096;

/// Exact arguments to replay with the original command ID. It cannot carry
/// approval answers, credentials, transport context, or arbitrary JSON.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Preparation {
    CreateTask {
        title: String,
        project_id: String,
        model: Option<String>,
    },
    Send {
        conversation_id: String,
        cause_item_id: Option<String>,
        text: String,
        document_ids: Vec<String>,
    },
    Steer {
        conversation_id: String,
        cause_item_id: Option<String>,
        text: String,
        target: TurnTarget,
    },
}

impl std::fmt::Debug for Preparation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::CreateTask { .. } => "CreateTask(..)",
            Self::Send { .. } => "Send(..)",
            Self::Steer { .. } => "Steer(..)",
        })
    }
}

/// Storage availability, independent of any remote acceptance or result.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PayloadAvailability {
    Preparing,
    Retained,
    NotRetained,
    Released,
}

/// A persisted Attempted is exposed as Uncertain by query/recovery: a lost
/// observer cannot prove whether the transport sent or received anything.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryState {
    Pending,
    Attempted,
    InputNotReady,
    Uncertain,
    Failed,
}

/// Small durable facts; pages never load preparation text or command payloads.
#[derive(Clone, Debug)]
pub struct OutboxEntry {
    pub command_id: String,
    pub target: RelayTarget,
    /// Absent until preparation has produced its first canonical envelope.
    pub digest: Option<Vec<u8>>,
    pub conversation_id: Option<String>,
    pub sequence: u64,
    pub revision: u64,
    pub delivery: DeliveryState,
    pub payload: PayloadAvailability,
    pub withdraw_requested: bool,
    pub owner: Option<CommandReceipt>,
    pub relay: Option<RelayReceipt>,
    pub withdrawal: Option<Withdrawal>,
    pub error: Option<weft_core::ConnectError>,
}

impl OutboxEntry {
    pub fn identity(&self) -> Option<RelayCommand> {
        self.digest.as_ref().map(|digest| RelayCommand {
            target: self.target.clone(),
            command_id: self.command_id.clone(),
            digest: digest.clone(),
        })
    }
}

#[derive(Clone, Debug)]
pub struct OutboxPage {
    pub entries: Vec<OutboxEntry>,
    pub through: u64,
    pub has_more: bool,
}

/// Load one command only after inspecting its header. A withheld response must
/// come from bounded live memory; recovery never reconstructs or resends it.
#[derive(Clone, Debug)]
pub enum OutboxLoad {
    Preparing(Preparation),
    Prepared(Box<CommandEnvelope>),
    PayloadUnavailable,
    /// Local intent only: it bars command delivery but does not assert that
    /// the execution owner returned Withdrawal::Withdrawn or did not execute.
    WithdrawalRequested,
}
