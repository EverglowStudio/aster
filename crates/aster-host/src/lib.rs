//! Native document hosts. The Apple-facing client lives in `aster-client`.
#![cfg(all(unix, not(target_os = "ios"), not(target_arch = "wasm32")))]

#[cfg(target_os = "macos")]
mod bonjour;
pub mod cli;
mod config;
mod control;
mod daemon;
mod lease;
mod registration;
#[cfg(feature = "postgres")]
mod server;

pub use config::{
    CloudConfig, DaemonConfig, EndpointConfig, LoggingConfig, NetworkAccess, ServerConfig,
};
pub use daemon::{Daemon, DaemonAddress};
#[cfg(feature = "postgres")]
pub use server::CloudServer;

pub type Result<T> = std::result::Result<T, weft_core::ConnectError>;

fn unavailable(message: &'static str) -> weft_core::ConnectError {
    weft_core::ConnectError::unavailable(message)
}
fn invalid(message: &'static str) -> weft_core::ConnectError {
    weft_core::ConnectError::invalid_argument(message)
}
fn scope(workspace: &str) -> Result<weft_core::peer::PeerScope> {
    let scope = weft_core::peer::PeerScope {
        app_id: "aster".into(),
        workspace_id: workspace.into(),
    };
    scope
        .validate()
        .map_err(|_| invalid("invalid workspace identity"))?;
    Ok(scope)
}
