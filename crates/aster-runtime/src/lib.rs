//! Native composition boundary for Aster's execution owner.
//!
//! S09 consumes codex_events, durably stores its typed SourceEvent output, and
//! replays that stored event through aster-core. The core remains independent of
//! the native adapter. This crate currently supplies normalization only; it does
//! not yet implement an execution queue, dispatch, or recovery worker.
#![cfg(not(target_arch = "wasm32"))]

pub mod codex_events;
