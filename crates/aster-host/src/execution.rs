//! Host error boundaries for the real execution owner. No command/relay protocol.
use crate::{Result, invalid, unavailable};
use aster_codex::Failure;
use aster_runtime::execution::{ExecutionCloseReport, OpenError};
use weft_core::ConnectError;

pub(crate) fn startup(error: OpenError) -> ConnectError {
    match error {
        OpenError::Storage(error) => error,
        OpenError::Adapter(error) => match error.failure {
            Failure::Configuration(_) => invalid("invalid execution adapter configuration"),
            Failure::VersionMismatch => ConnectError::failed_precondition(
                "installed Codex version does not match the execution adapter",
            ),
            Failure::Timeout => ConnectError::deadline_exceeded("execution startup timed out"),
            _ => unavailable("execution adapter could not be started"),
        },
    }
}

pub(crate) fn closed(report: ExecutionCloseReport) -> Result<()> {
    if let Some(error) = report.failure.or(report.recovery_failure) {
        return Err(error);
    }
    if !report.adapter.reaped
        || report.adapter.failure.is_some()
        || report.adapter.cleanup_failure.is_some()
    {
        return Err(unavailable("execution adapter did not close cleanly"));
    }
    Ok(())
}
