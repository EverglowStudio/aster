//! Durable command identities, separate from transport delivery receipts.

use aster_codex_protocol::{
    Answers, CommandDecision, FileChangeDecision, Generation, PermissionDecision,
    ServerRequestToken, TurnTarget,
};
use serde::{Deserialize, Serialize};
use weft_core::{
    ConnectError,
    items::ItemVersion,
    relay::{RelayCommand, RelayEnvelope, RelayTarget},
};

pub const MAX_COMMAND_BYTES: usize = 256 * 1024;
pub const MAX_COMMANDS: u64 = 100_000;
pub const MAX_PENDING_COMMAND_BYTES: u64 = 64 * 1024 * 1024;
pub const MAX_PUBLICATION_BYTES: u64 = 64 * 1024 * 1024;
pub const MAX_PUBLICATIONS: u64 = 128;
pub const MAX_PAGE: u32 = 64;
pub const MAX_DOCUMENTS: usize = 32;

pub type Result<T> = std::result::Result<T, ConnectError>;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct InputReference {
    pub item_id: String,
    pub version: ItemVersion,
    pub text_digest: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum ApprovalResponse {
    Command(CommandDecision),
    FileChange(FileChangeDecision),
    Permissions(PermissionDecision),
}

#[derive(Clone, Serialize, Deserialize)]
pub enum Command {
    /// Binds an existing Aster Conversation to a newly created owned thread.
    CreateTask {
        model: Option<String>,
    },
    Send {
        input: InputReference,
        document_ids: Vec<String>,
    },
    Steer {
        target: TurnTarget,
        input: InputReference,
    },
    Interrupt {
        target: TurnTarget,
    },
    RespondApproval {
        token: ServerRequestToken,
        response: ApprovalResponse,
    },
    RespondInput {
        token: ServerRequestToken,
        answers: Answers,
    },
}

impl std::fmt::Debug for Command {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::CreateTask { .. } => "CreateTask(..)",
            Self::Send { .. } => "Send(..)",
            Self::Steer { .. } => "Steer(..)",
            Self::Interrupt { .. } => "Interrupt(..)",
            Self::RespondApproval { .. } => "RespondApproval(..)",
            Self::RespondInput { .. } => "RespondInput(..)",
        })
    }
}

impl Command {
    #[doc(hidden)]
    pub fn control(&self) -> bool {
        !matches!(self, Self::CreateTask { .. } | Self::Send { .. })
    }
    #[doc(hidden)]
    pub fn input(&self) -> Option<&InputReference> {
        match self {
            Self::Send { input, .. } | Self::Steer { input, .. } => Some(input),
            _ => None,
        }
    }
    /// User answers and approval decisions are never retained as queue payloads.
    /// Their digest and dispatch outcome remain durable, including on disconnect.
    #[doc(hidden)]
    pub fn retain_payload(&self) -> bool {
        !matches!(
            self,
            Self::RespondApproval { .. } | Self::RespondInput { .. }
        )
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CommandPayload {
    pub conversation_id: String,
    pub command: Command,
}

/// Both LAN and relay use exactly the same Weft envelope identity and digest.
/// A route change must retain the original envelope, not allocate a new ID.
#[derive(Clone, Debug)]
pub struct CommandEnvelope {
    pub identity: RelayCommand,
    pub payload: CommandPayload,
}

impl CommandEnvelope {
    pub fn new(
        workspace: String,
        node: String,
        command_id: String,
        payload: CommandPayload,
    ) -> Result<Self> {
        let bytes = encode(&payload)?;
        let relay = RelayEnvelope::new(
            RelayTarget {
                app_id: "aster".into(),
                workspace_id: workspace,
                node_id: node,
            },
            command_id,
            vec![],
            bytes,
        )
        .map_err(|_| invalid("command envelope"))?;
        let value = Self {
            identity: relay.command,
            payload,
        };
        value.validate()?;
        Ok(value)
    }
    pub fn from_relay(envelope: RelayEnvelope) -> Result<Self> {
        envelope.validate().map_err(|_| invalid("relay envelope"))?;
        if !envelope.context.is_empty() {
            return Err(invalid("command context"));
        }
        let payload =
            serde_json::from_slice(&envelope.payload).map_err(|_| invalid("command payload"))?;
        let value = Self {
            identity: envelope.command,
            payload,
        };
        value.validate()?;
        Ok(value)
    }
    pub fn to_relay(&self) -> Result<RelayEnvelope> {
        let value = RelayEnvelope {
            command: self.identity.clone(),
            context: vec![],
            payload: encode(&self.payload)?,
        };
        value.validate().map_err(|_| invalid("command digest"))?;
        Ok(value)
    }
    pub fn validate(&self) -> Result<()> {
        self.to_relay()?;
        if self.identity.target.app_id != "aster" {
            return Err(invalid("application"));
        }
        identifier(&self.payload.conversation_id)?;
        match &self.payload.command {
            Command::CreateTask { model: Some(model) } => identifier(model)?,
            Command::Steer { target, .. } | Command::Interrupt { target } => {
                identifier(&target.thread_id)?;
                identifier(&target.turn_id)?;
            }
            Command::RespondApproval { token, .. } | Command::RespondInput { token, .. } => {
                validate_token(token)?
            }
            _ => {}
        }
        if let Some(input) = self.payload.command.input() {
            identifier(&input.item_id)?;
            if input.version.len() > 256
                || input.text_digest.len() != 64
                || !input
                    .text_digest
                    .bytes()
                    .all(|v| v.is_ascii_hexdigit() && !v.is_ascii_uppercase())
            {
                return Err(invalid("input reference"));
            }
        }
        if let Command::Send { document_ids, .. } = &self.payload.command {
            if document_ids.len() > MAX_DOCUMENTS {
                return Err(capacity());
            }
            for id in document_ids {
                identifier(id)?;
            }
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CommandStatus {
    Queued,
    WaitingForInput,
    WaitingForProject,
    Dispatching,
    Running,
    WaitingForUser,
    AwaitingResolution,
    Completed,
    Cancelled,
    Failed,
    Withdrawn,
    OutcomeUnknown,
}
impl CommandStatus {
    pub fn terminal(self) -> bool {
        matches!(
            self,
            Self::Completed | Self::Cancelled | Self::Failed | Self::Withdrawn
        )
    }
    #[doc(hidden)]
    pub fn pending(self) -> bool {
        matches!(
            self,
            Self::Queued | Self::WaitingForInput | Self::WaitingForProject
        )
    }
    #[doc(hidden)]
    pub fn name(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::WaitingForInput => "waiting_for_input",
            Self::WaitingForProject => "waiting_for_project",
            Self::Dispatching => "dispatching",
            Self::Running => "running",
            Self::WaitingForUser => "waiting_for_user",
            Self::AwaitingResolution => "awaiting_resolution",
            Self::Completed => "completed",
            Self::Cancelled => "cancelled",
            Self::Failed => "failed",
            Self::Withdrawn => "withdrawn",
            Self::OutcomeUnknown => "outcome_unknown",
        }
    }
    #[doc(hidden)]
    pub fn parse(value: &str) -> Result<Self> {
        serde_json::from_value(serde_json::Value::String(value.into())).map_err(|_| schema())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum CommandFailure {
    InvalidInput,
    InvalidProject,
    UnknownTask,
    StaleControl,
    NotSent,
    Rejected,
    ProcessLost,
    Publication,
    Storage,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandReceipt {
    pub command_id: String,
    pub digest: Vec<u8>,
    pub conversation_id: Option<String>,
    pub accepted_sequence: u64,
    pub revision: u64,
    pub status: CommandStatus,
    pub failure: Option<CommandFailure>,
    pub thread_id: Option<String>,
    pub turn_id: Option<String>,
    pub generation: Option<Generation>,
    pub publication_pending: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommandPage {
    pub entries: Vec<CommandReceipt>,
    pub through: u64,
    pub has_more: bool,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Withdrawal {
    Withdrawn(CommandReceipt),
    TooLate(CommandReceipt),
}

#[doc(hidden)]
pub fn validate_token(token: &ServerRequestToken) -> Result<()> {
    identifier(&token.thread_id)?;
    identifier(&token.turn_id)?;
    identifier(&token.item_id)?;
    if let aster_codex_protocol::RequestId::String(id) = &token.request_id {
        identifier(id)?;
    }
    Ok(())
}

#[doc(hidden)]
pub fn identifier(value: &str) -> Result<()> {
    if value.is_empty() || value.len() > 128 || value.contains('\0') {
        Err(invalid("identifier"))
    } else {
        Ok(())
    }
}
pub fn rollback_error(failure: weft_storage::ledger::Rollback<ConnectError>) -> ConnectError {
    weft_core::task::TaskFailures::combine(
        *failure.operation,
        ConnectError::unavailable("command ledger rollback failed").with_source(failure.rollback),
    )
}

pub fn ledger_error(error: weft_storage::ledger::LedgerError) -> ConnectError {
    use weft_storage::ledger::LedgerError;
    match error {
        LedgerError::Conflict => conflict(),
        LedgerError::Fenced => {
            ConnectError::failed_precondition("command ledger writer was superseded")
        }
        LedgerError::Capacity => capacity(),
        LedgerError::Corrupt => schema(),
        LedgerError::InvalidRevision => invalid("receipt revision"),
        LedgerError::Database(error) => ConnectError::unavailable("command ledger storage failed")
            .with_source(weft_storage::DatabaseError::from(error)),
        LedgerError::Rollback(failure) => rollback_error(failure.map(ledger_error)),
    }
}
#[doc(hidden)]
pub fn invalid(field: &str) -> ConnectError {
    ConnectError::invalid_argument(format!("invalid execution {field}"))
}
#[doc(hidden)]
pub fn conflict() -> ConnectError {
    ConnectError::aborted("execution command identity conflict")
}
#[doc(hidden)]
pub fn capacity() -> ConnectError {
    ConnectError::resource_exhausted("execution budget exceeded")
}
#[doc(hidden)]
pub fn schema() -> ConnectError {
    ConnectError::failed_precondition("unsupported execution storage schema")
}
#[doc(hidden)]
pub fn encode<T: Serialize>(value: &T) -> Result<Vec<u8>> {
    bounded_encode(value, MAX_COMMAND_BYTES)
}

#[doc(hidden)]
pub fn bounded_encode<T: Serialize>(value: &T, limit: usize) -> Result<Vec<u8>> {
    struct Writer {
        bytes: Vec<u8>,
        limit: usize,
        full: bool,
    }
    impl std::io::Write for Writer {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            if bytes.len() > self.limit.saturating_sub(self.bytes.len()) {
                self.full = true;
                return Err(std::io::ErrorKind::InvalidData.into());
            }
            self.bytes.extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut writer = Writer {
        bytes: Vec::new(),
        limit,
        full: false,
    };
    if serde_json::to_writer(&mut writer, value).is_err() {
        return Err(if writer.full { capacity() } else { schema() });
    }
    Ok(writer.bytes)
}
