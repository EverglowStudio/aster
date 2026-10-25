//! Native composition boundary for Aster's execution owner.
//!
//! `aster-runtime` consumes codex_events, durably stores its typed SourceEvent output, and
//! replays that stored event through aster-core. The core remains independent of
//! the native adapter. On Unix, execution owns the bounded command inbox,
//! publication outbox, adapter process, dispatch, and explicit recovery lifecycle.
#![cfg(not(target_arch = "wasm32"))]

pub mod codex_events;
#[cfg(unix)]
pub mod command;
#[cfg(unix)]
pub mod execution;
#[cfg(unix)]
pub mod execution_service;
#[cfg(unix)]
mod persistence;
