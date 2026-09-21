use crate::proto::aster::execution::v1::InputNotReady;
use connectrpc::{ConnectError, ErrorCode, ErrorDetail};

const INPUT_NOT_READY: &str = "aster.execution.v1.InputNotReady";

/// The owner has not accepted this control because its input is not ready.
/// It creates no execution receipt or revision and grants no relay ACK. The
/// existing body selection may persist so synchronization can fetch the input.
/// Retry the original envelope, including its identity, digest and full target.
pub fn input_not_ready() -> ConnectError {
    ConnectError::failed_precondition("execution input is not ready").with_detail(
        ErrorDetail::from_message(INPUT_NOT_READY, &InputNotReady::default()),
    )
}

/// Recognizes only the canonical empty Connect detail, never an error message
/// or an unrelated FailedPrecondition. Call before converting to a UI error,
/// since that conversion may discard details. This does not retry the command.
pub fn is_input_not_ready(error: &ConnectError) -> bool {
    error.code == ErrorCode::FailedPrecondition
        && error
            .details
            .iter()
            .any(|detail| detail.type_url == INPUT_NOT_READY && detail.value.as_deref() == Some(""))
}
