//! Foreground native entry points. stdout is exclusively the startup protocol.
use crate::{Daemon, DaemonConfig, LoggingConfig, Result, config, invalid, unavailable};
use std::{path::PathBuf, process::ExitCode};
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
    weft_host::install_logging(&config.directory, &config.filter)
        .await
        .map_err(|_| unavailable("host logging could not install"))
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
    let mut signals =
        weft_host::Signals::install().map_err(|_| unavailable("signal handlers unavailable"))?;
    let logging = logging(&config.logging).await?;
    let result = if args.initialize {
        Daemon::initialize(&config).await
    } else {
        match Daemon::open(config).await {
            Ok(host) => {
                let result = async {
                    let address = host.address();
                    weft_host::announce(format_args!("ASTER_UNIX={}", address.socket.display()))
                        .map_err(|_| unavailable("startup announcement failed"))?;
                    weft_host::announce(format_args!("ASTER_NODE={}", address.node_id))
                        .map_err(|_| unavailable("startup announcement failed"))?;
                    if let Some(address) = address.lan {
                        weft_host::announce(format_args!("ASTER_LAN=https://{address}"))
                            .map_err(|_| unavailable("startup announcement failed"))?;
                    }
                    supervise(host.wait_stopped(), &logging, &mut signals).await
                }
                .await;
                let closed = host.close().await;
                weft_core::task::Outcome {
                    business: result,
                    cleanup: closed,
                }
                .connect_result()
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
    let mut signals =
        weft_host::Signals::install().map_err(|_| unavailable("signal handlers unavailable"))?;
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
                let result = async {
                    weft_host::announce(format_args!("ASTER_CLOUD={scheme}://{}", host.address()))
                        .map_err(|_| unavailable("startup announcement failed"))?;
                    weft_host::announce(format_args!("ASTER_NODE={}", host.node_id()))
                        .map_err(|_| unavailable("startup announcement failed"))?;
                    supervise(host.wait_stopped(), &logging, &mut signals).await
                }
                .await;
                let closed = host.close().await;
                weft_core::task::Outcome {
                    business: result,
                    cleanup: closed,
                }
                .connect_result()
            }
            Err(error) => Err(error),
        }
    };
    finish_logging(result, logging).await
}

async fn supervise(
    stopped: impl std::future::Future<Output = Result<()>>,
    logging: &Logging,
    signals: &mut weft_host::Signals,
) -> Result<()> {
    let observer = logging.observer();
    weft_host::with_diagnostics(
        async {
            tokio::select! {
                result = stopped => result,
                _ = signals.wait() => Ok(()),
                _ = observer.wait_stopped() => Err(unavailable("host logging stopped")),
            }
        },
        || {},
    )
    .await
}
async fn finish_logging(result: Result<()>, logging: Logging) -> Result<()> {
    weft_core::diagnostics::emit_snapshot();
    if let Err(error) = &result {
        // These finite fields cannot contain a DB URL, selected root, token or body.
        let diagnostic =
            weft_host_logging::diagnostic::Diagnostic::classify_with(error, &[], |cause| {
                cause
                    .downcast_ref::<weft_core::task::TaskFailures>()
                    .map(|failures| {
                        weft_host_logging::diagnostic::Step::Pair(
                            &failures.business as &(dyn std::error::Error + 'static),
                            "host",
                            &failures.cleanup,
                        )
                    })
            });
        let error_id = weft_host_logging::ErrorId::new();
        tracing::error!(target: "aster::host", %error_id, cause = %diagnostic.primary, cleanup = %diagnostic.cleanup, truncated = diagnostic.truncated, "document host stopped with an error");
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
    weft_core::task::Outcome {
        business: result,
        cleanup: closed,
    }
    .connect_result()
}
fn finish(result: Result<()>) -> ExitCode {
    weft_host::exit_code(result, |error| {
        eprintln!("Aster host failed ({:?})", error.code)
    })
}
