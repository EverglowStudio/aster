//! Portable conversation views and command observations over real Rust facts.
mod catalog;
mod command_runtime;
mod commands;
mod daemon_commands;
mod metrics;
pub mod observation;
mod pages;
mod panel;
mod publication;
mod turn;
mod types;
mod window;
mod workspace;
mod writer;

pub use catalog::ConversationUi;
pub use command_runtime::*;
pub use commands::*;
pub use daemon_commands::DaemonActions;
pub use metrics::{UiMetric, UiMetrics};
pub use panel::*;
pub use publication::*;
pub use turn::TurnReader;
pub use types::*;
pub use weft_ui::{UiError, UiPhase};
pub use window::{ConversationWindow, WindowState};
pub use workspace::*;
pub type Result<T> = std::result::Result<T, UiError>;
type Completion = weft_core::task::Owned<Result<()>>;

fn task_lost() -> Result<()> {
    Err(UiError::new(
        "Internal",
        "UI worker stopped before completion",
    ))
}

fn domain(error: aster_core::conversation::ConversationError) -> UiError {
    use aster_core::conversation::ConversationError as E;
    let code = match &error {
        E::Platform(error) => return aster_core::project_error(error.clone()),
        E::Invalid(_) => "InvalidArgument",
        E::Capacity => "ResourceExhausted",
        E::StaleCursor => "StaleCursor",
        E::Conflict | E::WrongSource | E::SequenceGap { .. } => "Conflict",
        E::WrongWriter => "PermissionDenied",
        E::Unacknowledged => "OutcomeUnknown",
        _ => "FailedPrecondition",
    };
    UiError::new(code, error.to_string())
}
