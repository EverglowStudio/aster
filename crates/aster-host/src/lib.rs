//! Native document and execution hosts. Apple consumes `aster-client` only.
#![cfg(all(unix, not(target_os = "ios"), not(target_arch = "wasm32")))]

#[cfg(target_os = "macos")]
use weft_host::bonjour;
pub mod cli;
mod config;
mod control;
mod daemon;
mod durable;
mod execution;
#[cfg(any(feature = "postgres", test))]
mod facts;
mod outbound;
mod registration;
#[cfg(feature = "postgres")]
mod server;

pub use config::{
    CloudConfig, CloudExecutionConfig, DaemonConfig, EndpointConfig, ExecutionConfig,
    LoggingConfig, NetworkAccess, ServerConfig,
};
pub use daemon::{Daemon, DaemonAddress};
#[cfg(feature = "postgres")]
pub use server::CloudServer;

pub type Result<T> = std::result::Result<T, weft_core::ConnectError>;

type Completion = weft_core::task::Owned<Result<()>>;

fn task_lost() -> Result<()> {
    Err(unavailable("host worker stopped without a result"))
}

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
