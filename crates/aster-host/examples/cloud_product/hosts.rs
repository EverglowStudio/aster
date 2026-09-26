use super::{Failure, Result, api, ensure, input::Config, io, report::Report};
use aster_client::DaemonClient;
use aster_host::{CloudConfig, Daemon, DaemonConfig, LoggingConfig};
use futures::{StreamExt, stream::BoxStream};
use serde_json::{Value, json};
use std::{
    fs,
    os::unix::fs::PermissionsExt,
    path::Path,
    sync::{Arc, atomic::Ordering},
    time::Instant,
};
use weft_core::{
    client::Client,
    items::ItemBodySnapshot,
    peer::{RoutePhase, RouteSession, RouteStatus},
    service::Owner,
    stats::Stats,
};
use weft_storage::{
    Store,
    pairings::{PairingRecord, PairingRoute},
};

pub struct Settings {
    // Short private socket directory outlives every owned close, including late ones.
    _socket_directory: tempfile::TempDir,
    pub daemon: DaemonConfig,
}

impl Settings {
    pub fn new(config: &Config) -> Result<Self> {
        let base = if cfg!(target_os = "macos") {
            "/private/tmp"
        } else {
            "/tmp"
        };
        let directory = io(tempfile::Builder::new()
            .prefix("s18-")
            .permissions(fs::Permissions::from_mode(0o700))
            .tempdir_in(base))?;
        let daemon = DaemonConfig {
            workspace: config.workspace.clone(),
            database: config.output_root.join("publisher.db"),
            socket: directory.path().join("d.sock"),
            lan: None,
            cloud: None,
            execution: None,
            logging: LoggingConfig {
                directory: config.output_root.join("logs"),
                filter: "warn".into(),
            },
        };
        Ok(Self {
            _socket_directory: directory,
            daemon,
        })
    }

    pub fn with_cloud(&self, config: &Config) -> DaemonConfig {
        let mut daemon = self.daemon.clone();
        daemon.cloud = Some(CloudConfig {
            origin: config.origin.clone(),
            node_id: config.node.clone(),
            trusted_certificate_file: None,
            token_file: config.token_file.clone(),
            publisher_token_file: None,
            ssh_loopback: true,
        });
        daemon
    }
}

pub fn sqlite_url(path: &Path) -> Result<String> {
    let file = url::Url::from_file_path(path).map_err(|_| Failure::new("invalid_sqlite_path"))?;
    Ok(format!("sqlite:{}", file.path()))
}

async fn validate_existing(path: &Path, label: &str, report: &mut Report) -> Result<()> {
    let started = Instant::now();
    let store = Store::open_existing(&sqlite_url(path)?)
        .await
        .map_err(|_| Failure::new("sqlite_open_existing_failed"))?;
    let open_ms = started.elapsed().as_secs_f64() * 1000.0;
    // Record only after the store's owned close, even if report I/O fails.
    report
        .close("strict_store", async {
            store
                .close()
                .await
                .map_err(|_| Failure::new("strict_store_close_failed"))?;
            Ok(json!({"node": label}))
        })
        .await;
    report.event(
        "sqlite_open_existing",
        json!({"node": label, "open_validate_ms": open_ms,
        "host_open_is_separate_bootstrap": true}),
    )?;
    report.cleanup_ok()
}

pub struct Reader {
    pub owner: Arc<Owner>,
    pub client: Client,
    pub route: Option<RouteSession>,
    pub watch:
        Option<BoxStream<'static, std::result::Result<ItemBodySnapshot, weft_core::ConnectError>>>,
}

#[derive(Default)]
pub struct Hosts {
    pub daemon: Option<Daemon>,
    pub ipc: Option<DaemonClient>,
    pub local: Option<Client>,
    pub remote: Option<Client>,
    pub reader: Option<Reader>,
}

impl Hosts {
    pub fn daemon(&self) -> Result<&Daemon> {
        self.daemon
            .as_ref()
            .ok_or_else(|| Failure::new("daemon_absent"))
    }
    pub fn ipc(&self) -> Result<&DaemonClient> {
        self.ipc.as_ref().ok_or_else(|| Failure::new("ipc_absent"))
    }
    pub fn local(&self) -> Result<&Client> {
        self.local
            .as_ref()
            .ok_or_else(|| Failure::new("local_absent"))
    }
    pub fn remote(&self) -> Result<&Client> {
        self.remote
            .as_ref()
            .ok_or_else(|| Failure::new("remote_absent"))
    }
    pub fn reader(&self) -> Result<&Reader> {
        self.reader
            .as_ref()
            .ok_or_else(|| Failure::new("reader_absent"))
    }
    pub fn reader_mut(&mut self) -> Result<&mut Reader> {
        self.reader
            .as_mut()
            .ok_or_else(|| Failure::new("reader_absent"))
    }

    pub fn open_remote(&mut self, config: &Config) -> Result<()> {
        ensure(self.remote.is_none(), "remote_already_owned")?;
        self.remote = Some(api(Client::authenticated_loopback(
            &config.origin,
            &config.token()?,
        ))?);
        Ok(())
    }

    pub async fn open_daemon(
        &mut self,
        config: DaemonConfig,
        expected_generation: Option<&str>,
        report: &mut Report,
    ) -> Result<()> {
        ensure(
            self.daemon.is_none() && self.ipc.is_none() && self.local.is_none(),
            "daemon_already_owned",
        )?;
        validate_existing(&config.database, "publisher", report).await?;
        let node = config.cloud.as_ref().map(|cloud| cloud.node_id.clone());
        let workspace = config.workspace.clone();
        let started = Instant::now();
        // Never put resource acquisition under a dropping timeout/select.
        self.daemon = Some(api(Daemon::open(config).await)?);
        self.local = Some(self.daemon()?.platform_client());
        let address = self.daemon()?.address();
        self.ipc = Some(api(DaemonClient::connect_ipc(
            address
                .socket
                .to_str()
                .ok_or_else(|| Failure::new("socket_not_utf8"))?,
            workspace,
        )
        .await)?);
        report.timing("publisher_bootstrap_open_and_ipc", started)?;
        if let Some(node) = node {
            let states = self
                .daemon()?
                .cloud_states()
                .ok_or_else(|| Failure::new("publisher_route_absent"))?;
            wait_route(
                states,
                &node,
                expected_generation,
                "publisher_route",
                report,
            )
            .await?;
        }
        Ok(())
    }

    pub async fn open_reader(&mut self, config: &Config, report: &mut Report) -> Result<()> {
        ensure(self.reader.is_none(), "reader_already_owned")?;
        let database = config.output_root.join("reader.db");
        validate_existing(&database, "reader", report).await?;
        let started = Instant::now();
        // Reserve this exact pairing before restoration; the persisted pairing
        // cannot start its own sync loop before the explicit start_reader_route.
        let owner = api(Owner::open_with_route(&sqlite_url(&database)?, &config.route()).await)?;
        let client = Client::direct(owner.clone());
        self.reader = Some(Reader {
            owner,
            client,
            route: None,
            watch: None,
        });
        report.timing("reader_bootstrap_open_without_route", started)
    }

    pub async fn start_reader_route(
        &mut self,
        config: &Config,
        generation: &str,
        report: &mut Report,
    ) -> Result<()> {
        let record = PairingRecord {
            id: "s18-cloud-reader".into(),
            app_id: "aster".into(),
            workspace_id: config.workspace.clone(),
            base_url: config.origin.clone(),
            trusted_cert_pem: String::new(),
            bearer_token: config.token()?,
            enabled: true,
            route: PairingRoute::SshLoopback,
        };
        let reader = self.reader_mut()?;
        ensure(reader.route.is_none(), "reader_route_already_owned")?;
        api(reader
            .owner
            .storage_write(move |store| {
                Box::pin(async move {
                    store
                        .pairing_save(record)
                        .await
                        .map_err(|_| weft_core::ConnectError::unavailable("pairing write failed"))
                })
            })
            .await)?;
        reader.route = Some(
            RouteSession::open_with_item_sync(&reader.owner, config.route())
                .await
                .map_err(Failure::route)?,
        );
        let route = reader
            .route
            .as_ref()
            .ok_or_else(|| Failure::new("reader_route_absent"))?;
        wait_route(
            route.watch(),
            &config.node,
            Some(generation),
            "reader_route",
            report,
        )
        .await?;
        let current = route
            .current()
            .ok_or_else(|| Failure::new("reader_current_route_absent"))?;
        ensure(
            current.identity.node_id == config.node
                && current.identity.service_generation == generation,
            "reader_lease_identity_mismatch",
        )?;
        report.event("reader_route", json!({"node": current.identity.node_id,
            "service_generation": current.identity.service_generation,
            "route_kind": format!("{:?}", current.kind),
            "topology": "operator SSH loopback to externally deployed cloud; route slot is not physical LAN"}))
    }

    pub async fn close_reader(&mut self, report: &mut Report) {
        if let Some(mut reader) = self.reader.take() {
            let lease_stats = reader
                .route
                .as_ref()
                .and_then(RouteSession::current)
                .map(|r| r.client().stats.clone());
            if let Some(route) = reader.route.take() {
                report
                    .close("reader_route", async {
                        route.close().await.map_err(Failure::route)?;
                        ensure(
                            route.current().is_none() && route.status().phase == RoutePhase::Closed,
                            "closed_route_still_current",
                        )?;
                        Ok(json!({"current_absent": true}))
                    })
                    .await;
            }
            close_client(&reader.client, true, "reader_direct_client", report).await;
            if let Some(mut watch) = reader.watch.take() {
                report
                    .close("reader_watch", async {
                        ensure(watch.next().await.is_none(), "watch_survived_client_close")?;
                        Ok(json!({"ended": true}))
                    })
                    .await;
            }
            report
                .close("reader_owner", async {
                    api(reader.owner.close().await)?;
                    Ok(stats(&reader.owner.stats))
                })
                .await;
            report.cleanup_check(
                "reader_owner_drain",
                ensure(drained(&reader.owner.stats), "owner_not_drained"),
            );
            if let Some(stats) = lease_stats {
                report.cleanup_check(
                    "reader_retired_lease_drain",
                    ensure(drained(&stats), "lease_not_drained"),
                );
            }
        }
    }

    pub async fn close_daemon(&mut self, report: &mut Report) {
        if let Some(ipc) = self.ipc.take() {
            report
                .close("publisher_ipc", async {
                    api(ipc.close().await)?;
                    ensure(drained(&ipc.platform_client().stats), "ipc_not_drained")?;
                    Ok(json!({"local_drained": true, "remote_cleanup_ack_supported": false}))
                })
                .await;
        }
        if let Some(client) = self.local.take() {
            close_client(&client, true, "publisher_direct_client", report).await;
        }
        if let Some(daemon) = self.daemon.take() {
            report
                .close("publisher_daemon", async {
                    api(daemon.close().await)?;
                    Ok(json!({"owned_completion": true, "private_owner_stats": "not_measured"}))
                })
                .await;
        }
    }

    pub async fn cleanup(&mut self, report: &mut Report) {
        self.close_reader(report).await;
        self.close_daemon(report).await;
        if let Some(remote) = self.remote.take() {
            close_client(&remote, false, "remote_http_client", report).await;
        }
    }
}

async fn wait_route(
    mut states: BoxStream<'static, RouteStatus>,
    node: &str,
    generation: Option<&str>,
    label: &str,
    report: &mut Report,
) -> Result<()> {
    report
        .wait(label, 20, async {
            while let Some(state) = states.next().await {
                if let Some(error) = state.last_error {
                    return Err(Failure::route(error));
                }
                if state.phase == RoutePhase::Connected {
                    ensure(
                        state.connected_node_id.as_deref() == Some(node)
                            && state
                                .service_generation
                                .as_deref()
                                .is_some_and(|s| !s.is_empty())
                            && generation
                                .is_none_or(|g| state.service_generation.as_deref() == Some(g)),
                        "route_identity_or_generation_mismatch",
                    )?;
                    return Ok(());
                }
                ensure(
                    !matches!(state.phase, RoutePhase::Closed | RoutePhase::Failed),
                    "route_terminated",
                )?;
            }
            Err(Failure::new("route_stream_ended"))
        })
        .await
}

async fn close_client(client: &Client, direct: bool, label: &str, report: &mut Report) {
    report
        .close(label, async {
            let acknowledged = client.close().await;
            ensure(!direct || acknowledged, "direct_close_not_acknowledged")?;
            ensure(drained(&client.stats), "client_not_drained")?;
            Ok(
                json!({"stats": stats(&client.stats), "close_return": acknowledged,
            "remote_cleanup_ack_supported": false, "local_direct_ack": direct}),
            )
        })
        .await;
}

fn drained(stats: &Stats) -> bool {
    stats.closed.load(Ordering::Acquire)
        && stats.calls.load(Ordering::Acquire) == 0
        && stats.watches.load(Ordering::Acquire) == 0
}

fn stats(stats: &Stats) -> Value {
    json!({"closed": stats.closed.load(Ordering::Acquire), "calls": stats.calls.load(Ordering::Acquire),
        "watches": stats.watches.load(Ordering::Acquire)})
}
