//! Read-only replicated document catalog and the private daemon control client.
//! This crate contains no server runtime, PostgreSQL feature, or execution adapter.

pub mod durable;
pub mod execution;
pub mod outgoing;

mod catalog;
mod control;
mod types;

pub use catalog::{DocumentCatalog, project_from_item, source_from_item};
pub use control::DaemonClient;
pub use types::*;

#[allow(clippy::all)]
pub mod proto {
    include!(concat!(env!("OUT_DIR"), "/_connectrpc.rs"));
}

pub type Result<T> = std::result::Result<T, weft_core::ConnectError>;

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests;
