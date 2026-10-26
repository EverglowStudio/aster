//! Portable conversation views and command observations over real Rust facts.
mod catalog;
mod command_runtime;
mod commands;
mod daemon_commands;
mod turn;
mod types;

pub use catalog::ConversationUi;
pub use command_runtime::*;
pub use commands::*;
pub use daemon_commands::DaemonActions;
pub use turn::TurnReader;
pub use types::*;
pub use weft_ui::{UiError, UiPhase};
pub type Result<T> = std::result::Result<T, UiError>;

fn domain(error: aster_core::conversation::ConversationError) -> UiError {
    use aster_core::conversation::ConversationError as E;
    let code = match &error {
        E::Platform(error) => return error.clone().into(),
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
