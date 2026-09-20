//! Foreground native entry points. stdout is exclusively the startup protocol.
use crate::{Daemon, DaemonConfig, LoggingConfig, Result, config, invalid, unavailable};
use std::{path::PathBuf, process::ExitCode, time::Duration};
use weft_host_logging::Logging;

struct Arguments {
    config: PathBuf,
    initialize: bool,
}
fn arguments() -> Result<Option<Arguments>> {
    let mut args = std::env::args_os().skip(1);
    let mut path = None;
    let mut initialize = false;
    while let Some(arg) = args.next() {
        match arg.to_str() {
            Some("--help" | "-h") => {
                eprintln!(
                    "Usage: aster-daemon|aster-server --config FILE [--initialize]\nPrivate JSON configuration; explicit paths, workspace and trust.\n--initialize creates the current schema and exits without listening."
                );
                return Ok(None);
            }
            Some("--config") if path.is_none() => {
                path = Some(PathBuf::from(
                    args.next()
                        .ok_or_else(|| invalid("--config requires a file"))?,
                ))
            }
            Some("--initialize") if !initialize => initialize = true,
            _ => return Err(invalid("invalid host arguments; use --help")),
        }
    }
    Ok(Some(Arguments {
        config: path.ok_or_else(|| invalid("--config is required"))?,
        initialize,
    }))
}

async fn logging(config: &LoggingConfig) -> Result<Logging> {
    let logging = Logging::open(&config.directory, &config.filter)
        .map_err(|_| unavailable("host logging could not open"))?;
    if logging.install_global().is_err() {
        let _ = logging.close().await;
        return Err(unavailable("host logging subscriber could not install"));
    }
    Ok(logging)
}

pub async fn daemon_main() -> ExitCode {
    finish(daemon().await)
}
async fn daemon() -> Result<()> {
    let Some(args) = arguments()? else {
        return Ok(());
    };
    let config: DaemonConfig = serde_json::from_slice(&config::read(&args.config, 64 * 1024)?)
        .map_err(|_| invalid("invalid daemon configuration"))?;
    let logging = logging(&config.logging).await?;
    let result = if args.initialize {
        Daemon::initialize(&config).await
    } else {
        match Daemon::open(config).await {
            Ok(host) => {
                let address = host.address();
                println!("ASTER_UNIX={}", address.socket.display());
                println!("ASTER_NODE={}", address.node_id);
                if let Some(address) = address.lan {
                    println!("ASTER_LAN=https://{address}");
                }
                let result = supervise(host.wait_stopped(), &logging).await;
                let closed = host.close().await;
                result.and(closed)
            }
            Err(error) => Err(error),
        }
    };
    finish_logging(result, logging).await
}

#[cfg(feature = "postgres")]
pub async fn server_main() -> ExitCode {
    finish(server().await)
}
#[cfg(feature = "postgres")]
async fn server() -> Result<()> {
    let Some(args) = arguments()? else {
        return Ok(());
    };
    let config: crate::ServerConfig =
        serde_json::from_slice(&config::read(&args.config, 64 * 1024)?)
            .map_err(|_| invalid("invalid cloud configuration"))?;
    let logging = logging(&config.logging).await?;
    let scheme = match &config.endpoint.access {
        crate::NetworkAccess::Tls { .. } => "https",
        crate::NetworkAccess::Loopback { .. } => "http",
    };
    let result = if args.initialize {
        crate::CloudServer::initialize(&config).await
    } else {
        match crate::CloudServer::open(config).await {
            Ok(host) => {
                println!("ASTER_CLOUD={scheme}://{}", host.address());
                println!("ASTER_NODE={}", host.node_id());
                let result = supervise(host.wait_stopped(), &logging).await;
                let closed = host.close().await;
                result.and(closed)
            }
            Err(error) => Err(error),
        }
    };
    finish_logging(result, logging).await
}

async fn supervise(
    stopped: impl std::future::Future<Output = Result<()>>,
    logging: &Logging,
) -> Result<()> {
    let observer = logging.observer();
    let mut periodic = tokio::time::interval(Duration::from_secs(60));
    periodic.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    tokio::pin!(stopped);
    let shutdown = shutdown();
    tokio::pin!(shutdown);
    loop {
        tokio::select! {
            result = &mut stopped => return result,
            result = &mut shutdown => return result,
            _ = observer.wait_stopped() => return Err(unavailable("host logging stopped")),
            _ = periodic.tick() => { weft_core::diagnostics::emit_snapshot(); },
        }
    }
}
async fn shutdown() -> Result<()> {
    use tokio::signal::unix::{SignalKind, signal};
    let mut interrupt = signal(SignalKind::interrupt())
        .map_err(|_| unavailable("interrupt handler unavailable"))?;
    let mut terminate = signal(SignalKind::terminate())
        .map_err(|_| unavailable("termination handler unavailable"))?;
    tokio::select! { _ = interrupt.recv() => {}, _ = terminate.recv() => {} }
    Ok(())
}
async fn finish_logging(result: Result<()>, logging: Logging) -> Result<()> {
    weft_core::diagnostics::emit_snapshot();
    if let Err(error) = &result {
        // These finite fields cannot contain a DB URL, selected root, token or body.
        tracing::error!(target: "aster::host", code = ?error.code, "document host stopped with an error");
    }
    let closed = logging
        .close()
        .await
        .map(|_| ())
        .map_err(|_| unavailable("host logging did not drain"));
    let counts = logging.counts();
    if counts.dropped != 0 || counts.oversized != 0 || counts.io_errors != 0 {
        eprintln!(
            "Aster logging: dropped={}, oversized={}, io_errors={}",
            counts.dropped, counts.oversized, counts.io_errors
        );
    }
    result.and(closed)
}
fn finish(result: Result<()>) -> ExitCode {
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("Aster host failed ({:?})", error.code);
            ExitCode::FAILURE
        }
    }
}
