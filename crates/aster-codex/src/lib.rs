//! Native, bounded stdio adapter for Aster-owned Codex app-server sessions.
//!
//! The execution owner must persist dispatch intent before calling this crate and
//! restore only thread IDs it previously created. No request is retried. A written
//! request without a usable response has an unknown outcome, including on close.
//! Dropping a pending call does not undo an external effect. Explicitly close the
//! adapter before shutting down its Tokio runtime to wait for process reaping.
#![cfg(not(target_arch = "wasm32"))]

mod client;
mod error;
mod io;
pub mod protocol;
mod runtime;

pub use client::{Codex, Events, Options, Pending};
pub use error::{CallError, Failure, Outcome, RpcError, StartupError};
pub use protocol::{Generation, RequestKey, ServerRequestToken, TurnTarget};
pub use runtime::{CloseReport, Diagnostics, Event, Lifecycle};

/// The installed CLI version whose generated schema defines this adapter.
pub const CODEX_VERSION: &str = "0.142.5";
pub const MAX_LINE_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_PENDING_REQUESTS: usize = 128;
pub const MAX_EVENTS: usize = 256;
pub const MAX_DIAGNOSTIC_BYTES: usize = 64 * 1024;
/// Aggregate serialized bytes retained by each outbound/event queue.
pub const MAX_QUEUE_BYTES: usize = 16 * 1024 * 1024;
