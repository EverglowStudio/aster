use super::{ExecutionState, PendingRequest, command::*};
use aster_codex_protocol::Generation;

pub const MAX_RECEIPT_PAGE_BYTES: usize = 1024 * 1024;

/// Bound to one execution target. This cursor cannot be reused across targets.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize)]
pub struct ReceiptCursor {
    pub revision: u64,
    pub command_id: String,
}
impl ReceiptCursor {
    pub fn validate(&self) -> Result<()> {
        if self.revision == 0 || self.revision > i64::MAX as u64 {
            return Err(invalid("receipt cursor revision"));
        }
        identifier(&self.command_id)
    }
    pub fn from_receipt(receipt: &CommandReceipt) -> Self {
        Self {
            revision: receipt.revision,
            command_id: receipt.command_id.clone(),
        }
    }
}

/// Latest receipt changes; intermediate transitions may be coalesced.
#[derive(Clone, Debug)]
pub struct ReceiptChanges {
    pub entries: Vec<CommandReceipt>,
    /// Last included row, or the original cursor for an empty page.
    pub through: Option<ReceiptCursor>,
    pub has_more: bool,
}

/// One serial owner observation. Live requests are never command history.
#[derive(Clone)]
pub struct ExecutionObservation {
    /// The confirmed durable revision after this owner's open/recover.
    pub incarnation_revision: u64,
    pub generation: Generation,
    pub state: ExecutionState,
    pub requests: Vec<PendingRequest>,
}

#[derive(Clone, Debug)]
pub enum DeliveryAcceptance {
    Command(CommandReceipt),
    Withdrawal(Withdrawal),
}
