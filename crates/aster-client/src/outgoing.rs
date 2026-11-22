//! Private, portable outgoing facts on the caller's existing Weft Owner.
//!
//! Persist a preparation before creating its conversation or input body. Once
//! prepared, transport must use the stored canonical envelope. This module owns
//! no worker, connection, transport, or shutdown; Owner owns started SQL work.
//! A successful local write is never an execution acceptance or a relay ACK.

#[cfg(not(target_arch = "wasm32"))]
macro_rules! sql {
    ($call:expr) => {
        $call.await
    };
}
#[cfg(target_arch = "wasm32")]
macro_rules! sql {
    ($call:expr) => {
        $call
    };
}

mod entities;
mod facts;
mod preparation;
mod repository;
mod schema;
mod types;

pub use repository::OutgoingStore;
pub use types::*;

use crate::Result;
use crate::execution::command::{
    capacity, conflict, identifier, invalid, ledger_error, rollback_error,
};
use weft_core::ConnectError;

fn database(_: weft_storage::sea_orm::DbErr) -> ConnectError {
    ConnectError::unavailable("outgoing database operation failed")
}
fn schema_error() -> ConnectError {
    ConnectError::failed_precondition("unsupported outgoing storage layout")
}
fn missing() -> ConnectError {
    ConnectError::not_found("outgoing command not found")
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests;
