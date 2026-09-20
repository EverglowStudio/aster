use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::protocol::RequestKey;

/// Raw server details are available to the owner, but never logged by the adapter.
#[derive(Clone, Deserialize, Serialize, PartialEq)]
pub struct RpcError {
    pub code: i64,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
}

impl std::fmt::Debug for RpcError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RpcError")
            .field("code", &self.code)
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Debug, thiserror::Error, PartialEq)]
pub enum Failure {
    #[error("invalid adapter configuration: {0}")]
    Configuration(&'static str),
    #[error("installed Codex CLI does not match the adapter schema")]
    VersionMismatch,
    #[error("Codex executable could not be started ({0:?})")]
    Spawn(std::io::ErrorKind),
    #[error("{stream} I/O failed ({kind:?})")]
    Io {
        stream: &'static str,
        kind: std::io::ErrorKind,
    },
    #[error("Codex exited unexpectedly")]
    ProcessExited,
    #[error("Codex stdout closed unexpectedly")]
    StdoutClosed,
    #[error("Codex protocol violation: {0}")]
    Protocol(&'static str),
    #[error("adapter resource limit exceeded: {0}")]
    Capacity(&'static str),
    #[error("Codex request or write timed out")]
    Timeout,
    #[error("adapter is closed")]
    Closed,
    #[error("stale or already answered server request")]
    StaleRequest,
    #[error("control belongs to another Codex process generation")]
    StaleGeneration,
    #[error("response does not match the pending server request")]
    InvalidResponse,
    #[error("Codex rejected the request")]
    Remote(RpcError),
    #[error("adapter background task failed")]
    WorkerFailed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// No byte from this request was passed to the subprocess writer.
    NotSent,
    /// Codex returned a JSON-RPC error response for this request.
    Rejected,
    /// The writer started, but there is no usable confirmation of the result.
    OutcomeUnknown,
}

#[derive(Clone, Debug, thiserror::Error, PartialEq)]
#[error("{failure} ({outcome:?})")]
pub struct CallError {
    pub request: Option<RequestKey>,
    pub outcome: Outcome,
    pub failure: Failure,
}

impl CallError {
    pub(crate) fn not_sent(failure: Failure) -> Self {
        Self {
            request: None,
            outcome: Outcome::NotSent,
            failure,
        }
    }
}

#[derive(Debug, thiserror::Error)]
#[error("{failure}")]
pub struct StartupError {
    pub failure: Failure,
    /// Includes bounded diagnostics and reaping evidence when initialization
    /// failed after the app-server process was started.
    pub close_report: Option<Box<crate::CloseReport>>,
}

impl From<Failure> for StartupError {
    fn from(failure: Failure) -> Self {
        Self {
            failure,
            close_report: None,
        }
    }
}
