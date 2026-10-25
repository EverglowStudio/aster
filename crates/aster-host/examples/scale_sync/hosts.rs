use super::{
    Failure, Result, api, ensure,
    input::{private_dir, private_file},
    report::Report,
    timed,
};
use aster_client::DaemonClient;
use aster_host::{
    CloudConfig, CloudServer, Daemon, DaemonConfig, EndpointConfig, LoggingConfig, NetworkAccess,
    ServerConfig,
};
use futures::{StreamExt, stream::BoxStream};
use sea_orm::{
    ConnectOptions, ConnectionTrait, Database,
    sea_query::{Alias, Expr, ExprTrait, Query},
};
use serde_json::{Value, json};
use std::{
    fs,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    sync::{Arc, atomic::Ordering},
    time::Instant,
};
use weft_core::{
    client::Client,
    items::ItemBodySnapshot,
    peer::{PeerScope, RouteConfig, RoutePhase, RouteSession},
    service::Owner,
    stats::Stats,
};
use weft_storage::{
    Store,
    pairings::{PairingRecord, PairingRoute},
};

pub struct Settings {
    _private: tempfile::TempDir,
    pub daemon: DaemonConfig,
    pub cloud: ServerConfig,
    pub consumer_database: PathBuf,
    certificate: String,
    token: String,
    token_file: PathBuf,
    certificate_file: PathBuf,
}

impl Settings {
    pub fn prepare(output: &Path, database: &str) -> Result<Self> {
        let private = super::io(
            tempfile::Builder::new()
                .prefix("syn-")
                .permissions(fs::Permissions::from_mode(0o700))
                .tempdir(),
        )?;
        let rcgen::CertifiedKey { cert, signing_key } =
            rcgen::generate_simple_self_signed(vec!["localhost".into(), "127.0.0.1".into()])
                .map_err(|_| Failure::new("tls_generation_failed"))?;
        let key = signing_key.serialize_pem();
        // Fresh entropy comes from the generated private key, never a source constant.
        let token = blake3::derive_key("aster S17 isolated bearer", key.as_bytes())
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>();
        let certificate = cert.pem();
        let certificate_file = private.path().join("cert.pem");
        let key_file = private.path().join("key.pem");
        let token_file = private.path().join("token");
        let database_file = private.path().join("database-url");
        private_file(&certificate_file, certificate.as_bytes())?;
        private_file(&key_file, key.as_bytes())?;
        private_file(&token_file, token.as_bytes())?;
        private_file(&database_file, database.as_bytes())?;
        let workspace = format!(
            "s17-{}",
            &blake3::hash(certificate.as_bytes()).to_hex()[..24]
        );
        let logging = LoggingConfig {
            directory: output.join("logs"),
            filter: "warn".into(),
        };
        private_dir(&logging.directory)?;
        let cloud = ServerConfig {
            workspace: workspace.clone(),
            database_url_file: database_file,
            endpoint: EndpointConfig {
                listen: ([127, 0, 0, 1], 0).into(),
                access: NetworkAccess::Tls {
                    certificate_file: certificate_file.clone(),
                    private_key_file: key_file,
                    token_file: token_file.clone(),
                },
            },
            execution: None,
            logging: logging.clone(),
        };
        let daemon = DaemonConfig {
            workspace,
            database: output.join("daemon.db"),
            socket: private.path().join("d.sock"),
            lan: None,
            cloud: None,
            execution: None,
            logging,
        };
        Ok(Self {
            _private: private,
            daemon,
            cloud,
            consumer_database: output.join("consumer.db"),
            certificate,
            token,
            token_file,
            certificate_file,
        })
    }

    pub fn attach_cloud(&mut self, cloud: &CloudServer) {
        self.daemon.cloud = Some(CloudConfig {
            origin: format!("https://{}", cloud.address()),
            node_id: cloud.node_id(),
            trusted_certificate_file: Some(self.certificate_file.clone()),
            token_file: self.token_file.clone(),
            publisher_token_file: None,
            ssh_loopback: false,
        });
    }

    pub fn scope(&self) -> PeerScope {
        PeerScope {
            app_id: "aster".into(),
            workspace_id: self.daemon.workspace.clone(),
        }
    }

    pub fn remote(&self, cloud: &CloudServer) -> Result<Client> {
        api(Client::peer(
            &format!("https://{}", cloud.address()),
            &self.certificate,
            &self.token,
        ))
    }

    pub fn consumer_route(&self, cloud: &CloudServer) -> RouteConfig {
        RouteConfig {
            scope: self.scope(),
            target_node_id: cloud.node_id(),
            lan_pairing_id: "s17-server".into(),
            cloud: None,
            cached_lan_origins: vec![],
        }
    }

    pub async fn initialize_consumer(&self) -> Result<()> {
        ensure(!self.consumer_database.exists(), "consumer_database_exists")?;
        api(Owner::migrate(&sqlite_url(&self.consumer_database)?).await)
    }
}

pub async fn require_empty_postgres(database: &str) -> Result<()> {
    // Read only; never create/drop a database or clear preexisting product data.
    // SeaQuery builds the catalog query. An operator must still provide exclusive
    // ownership: this cannot fence a second process provisioning the DB afterward.
    let mut options = ConnectOptions::new(database);
    options.max_connections(1).sqlx_logging(false);
    let connection = Database::connect(options)
        .await
        .map_err(|_| Failure::new("isolated_postgres_connect_failed"))?;
    let namespaces = Query::select()
        .column(Alias::new("oid"))
        .from((Alias::new("pg_catalog"), Alias::new("pg_namespace")))
        .and_where(Expr::col(Alias::new("nspname")).not_like(r"pg\_%"))
        .and_where(Expr::col(Alias::new("nspname")).ne("information_schema"))
        .to_owned();
    let query = Query::select()
        .column(Alias::new("oid"))
        .from((Alias::new("pg_catalog"), Alias::new("pg_class")))
        .and_where(Expr::col(Alias::new("relnamespace")).in_subquery(namespaces))
        .limit(1)
        .to_owned();
    let result = connection
        .query_one(&query)
        .await
        .map_err(|_| Failure::new("postgres_freshness_query_failed"));
    let closed = connection
        .close()
        .await
        .map_err(|_| Failure::new("postgres_preflight_close_failed"));
    let row = result?;
    closed?;
    ensure(
        row.is_none(),
        "postgres_not_fresh_refusing_existing_relations",
    )
}

fn sqlite_url(path: &Path) -> Result<String> {
    let file = url::Url::from_file_path(path).map_err(|_| Failure::new("invalid_sqlite_path"))?;
    Ok(format!("sqlite:{}", file.path()))
}

async fn validate_existing_sqlite(path: &Path, node: &str, report: &mut Report) -> Result<()> {
    // The fixed Owner API cannot combine open_existing with route reservation.
    // Validate and close a separate Store before the unchanged bootstrap host API.
    let started = Instant::now();
    let opened = Store::open_existing(&sqlite_url(path)?)
        .await
        .map_err(|_| Failure::new("sqlite_existing_validation_failed"));
    let open_validate_ms = started.elapsed().as_secs_f64() * 1000.0;
    let open_ok = opened.is_ok();
    let (result, close_ms, close_ok) = match opened {
        Ok(store) => {
            let closing = Instant::now();
            let closed = timed(10, async {
                store
                    .close()
                    .await
                    .map_err(|_| Failure::new("sqlite_existing_validation_close_failed"))
            })
            .await;
            let close_ms = closing.elapsed().as_secs_f64() * 1000.0;
            let close_ok = closed.is_ok();
            (closed, Some(close_ms), Some(close_ok))
        }
        Err(error) => (Err(error), None, None),
    };
    report.event(
        "sqlite_existing_validation",
        json!({
            "node": node,
            "entry_point": "weft_storage::Store::open_existing",
            "scope": "separate validate-only Store; no DDL or missing-file creation",
            "host_start_requires_close_ok": true,
            "open_ok": open_ok,
            "open_validate_ms": open_validate_ms,
            "close_ok": close_ok,
            "close_ms": close_ms,
            "error": result.as_ref().err(),
        }),
    )?;
    result
}

pub struct Consumer {
    pub owner: Arc<Owner>,
    pub client: Client,
    pub route: Option<RouteSession>,
    pub body_watch:
        Option<BoxStream<'static, std::result::Result<ItemBodySnapshot, weft_core::ConnectError>>>,
}

impl Consumer {
    pub async fn open(
        settings: &Settings,
        cloud: &CloudServer,
        report: &mut Report,
    ) -> Result<Self> {
        validate_existing_sqlite(&settings.consumer_database, "consumer_sqlite", report).await?;
        // This reserves the pairing before restoration, so no network loop can
        // run until start_route. It still runs SQLite bootstrap after the separate
        // strict validation above; the complete host open is not a no-DDL path.
        ensure(
            settings.consumer_database.is_file(),
            "consumer_requires_initialized_database",
        )?;
        let started = Instant::now();
        let opened = api(Owner::open_with_route(
            &sqlite_url(&settings.consumer_database)?,
            &settings.consumer_route(cloud),
        )
        .await);
        let bootstrap_open_ms = started.elapsed().as_secs_f64() * 1000.0;
        let recorded = report.event(
            "sqlite_bootstrap_host_open",
            json!({"node": "consumer_sqlite", "entry_point": "Owner::open_with_route", "mode": "SQLite bootstrap then validation", "open_ok": opened.is_ok(), "wall_ms": bootstrap_open_ms, "error": opened.as_ref().err()}),
        );
        let owner = opened?;
        if let Err(error) = recorded {
            timed(10, async { api(owner.close().await) }).await?;
            return Err(error);
        }
        let client = Client::direct(owner.clone());
        Ok(Self {
            owner,
            client,
            route: None,
            body_watch: None,
        })
    }

    pub async fn start_route(&mut self, settings: &Settings, cloud: &CloudServer) -> Result<()> {
        let record = PairingRecord {
            id: "s17-server".into(),
            app_id: "aster".into(),
            workspace_id: settings.daemon.workspace.clone(),
            base_url: format!("https://{}", cloud.address()),
            trusted_cert_pem: settings.certificate.clone(),
            bearer_token: settings.token.clone(),
            enabled: true,
            route: PairingRoute::Https,
        };
        api(self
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
        self.route = Some(
            RouteSession::open_with_item_sync(&self.owner, settings.consumer_route(cloud))
                .await
                .map_err(Failure::route)?,
        );
        let route = self
            .route
            .as_ref()
            .ok_or_else(|| Failure::new("consumer_route_absent"))?;
        let mut states = route.watch();
        timed(20, async {
            while let Some(state) = states.next().await {
                if let Some(error) = state.last_error {
                    return Err(Failure::route(error));
                }
                if state.phase == RoutePhase::Connected {
                    ensure(
                        state.connected_node_id.as_deref() == Some(cloud.node_id().as_str()),
                        "consumer_route_identity_mismatch",
                    )?;
                    return Ok(());
                }
                ensure(
                    !matches!(state.phase, RoutePhase::Closed | RoutePhase::Failed),
                    "consumer_route_terminated",
                )?;
            }
            Err(Failure::new("consumer_route_stream_ended"))
        })
        .await
    }

    pub fn route_snapshot(&self) -> Result<Value> {
        let route = self
            .route
            .as_ref()
            .ok_or_else(|| Failure::new("consumer_route_absent"))?;
        let status = route.status();
        let current = route
            .current()
            .ok_or_else(|| Failure::new("consumer_current_route_absent"))?;
        ensure(
            status.phase == RoutePhase::Connected
                && status.generation == current.generation
                && status.connected_node_id.as_deref() == Some(current.identity.node_id.as_str())
                && status.service_generation.as_deref()
                    == Some(current.identity.service_generation.as_str())
                && status.last_error.is_none(),
            "consumer_current_route_inconsistent",
        )?;
        Ok(
            json!({"phase": format!("{:?}", status.phase), "route_kind": format!("{:?}", current.kind), "generation": current.generation, "connected_node_id": current.identity.node_id, "service_generation": current.identity.service_generation, "candidates": status.candidates, "attempt_in_flight": status.attempt_in_flight, "lease_stats": stats(&current.client().stats)}),
        )
    }

    pub async fn close(&mut self, report: &mut Report, label: &str) -> Result<()> {
        let started = Instant::now();
        let lease_stats = self
            .route
            .as_ref()
            .and_then(RouteSession::current)
            .map(|lease| lease.client().stats.clone());
        let before =
            json!({"owner": stats(&self.owner.stats), "client": stats(&self.client.stats)});
        let route_result = match &self.route {
            Some(route) => timed(10, async { route.close().await.map_err(Failure::route) }).await,
            None => Ok(()),
        };
        let client_ack = self.client.close().await;
        let watch_ended = match &mut self.body_watch {
            Some(watch) => {
                timed(10, async {
                    ensure(
                        watch.next().await.is_none(),
                        "body_watch_survived_client_close",
                    )
                })
                .await
            }
            None => Ok(()),
        };
        self.body_watch.take();
        let owner_result = timed(10, async { api(self.owner.close().await) }).await;
        let after = json!({"owner": stats(&self.owner.stats), "client": stats(&self.client.stats), "retired_lease": lease_stats.as_ref().map(|value| stats(value)), "current_route_absent": self.route.as_ref().is_none_or(|route| route.current().is_none()), "route_phase": self.route.as_ref().map(|route| format!("{:?}", route.status().phase)), "direct_client_close_ack": client_ack});
        report.event("consumer_close", json!({"label": label, "before": before, "after": after, "route_join_ok": route_result.is_ok(), "watch_ended": watch_ended.is_ok(), "owner_close_ok": owner_result.is_ok(), "wall_ms": started.elapsed().as_secs_f64() * 1000.0}))?;
        route_result?;
        watch_ended?;
        owner_result?;
        ensure(
            client_ack && drained(&self.client.stats) && drained(&self.owner.stats),
            "consumer_close_not_drained",
        )?;
        if let Some(lease) = lease_stats {
            ensure(drained(&lease), "route_lease_not_drained")?;
        }
        ensure(
            self.route.as_ref().is_none_or(|route| {
                route.current().is_none() && route.status().phase == RoutePhase::Closed
            }),
            "closed_route_still_current",
        )
    }
}

pub fn stats(value: &Stats) -> Value {
    json!({"calls": value.calls.load(Ordering::Acquire), "watches": value.watches.load(Ordering::Acquire), "closed": value.closed.load(Ordering::Acquire), "buffered_port_bytes": value.buffered.load(Ordering::Acquire), "sent_port_messages": value.sent.load(Ordering::Acquire), "received_port_messages": value.received.load(Ordering::Acquire), "stale_port_messages": value.stale.load(Ordering::Acquire), "tls_bytes": "not_measured"})
}

fn drained(value: &Stats) -> bool {
    value.closed.load(Ordering::Acquire)
        && value.calls.load(Ordering::Acquire) == 0
        && value.watches.load(Ordering::Acquire) == 0
}

#[derive(Default)]
pub struct Hosts {
    pub daemon: Option<Daemon>,
    pub ipc: Option<DaemonClient>,
    pub local: Option<Client>,
    pub cloud: Option<CloudServer>,
    pub remote: Option<Client>,
    pub consumer: Option<Consumer>,
}

impl Hosts {
    pub fn daemon(&self) -> Result<&Daemon> {
        self.daemon
            .as_ref()
            .ok_or_else(|| Failure::new("daemon_absent"))
    }
    pub fn cloud(&self) -> Result<&CloudServer> {
        self.cloud
            .as_ref()
            .ok_or_else(|| Failure::new("cloud_absent"))
    }
    pub fn ipc(&self) -> Result<&DaemonClient> {
        self.ipc.as_ref().ok_or_else(|| Failure::new("ipc_absent"))
    }
    pub fn local(&self) -> Result<&Client> {
        self.local
            .as_ref()
            .ok_or_else(|| Failure::new("local_client_absent"))
    }
    pub fn remote(&self) -> Result<&Client> {
        self.remote
            .as_ref()
            .ok_or_else(|| Failure::new("remote_client_absent"))
    }
    pub fn consumer(&self) -> Result<&Consumer> {
        self.consumer
            .as_ref()
            .ok_or_else(|| Failure::new("consumer_absent"))
    }
    pub fn consumer_mut(&mut self) -> Result<&mut Consumer> {
        self.consumer
            .as_mut()
            .ok_or_else(|| Failure::new("consumer_absent"))
    }

    pub async fn open_daemon(&mut self, settings: &Settings, report: &mut Report) -> Result<()> {
        validate_existing_sqlite(&settings.daemon.database, "daemon_sqlite", report).await?;
        let started = Instant::now();
        let opened = api(Daemon::open(settings.daemon.clone()).await);
        let bootstrap_open_ms = started.elapsed().as_secs_f64() * 1000.0;
        let recorded = report.event(
            "sqlite_bootstrap_host_open",
            json!({"node": "daemon_sqlite", "entry_point": "Daemon::open", "mode": "SQLite bootstrap then validation", "open_ok": opened.is_ok(), "wall_ms": bootstrap_open_ms, "error": opened.as_ref().err()}),
        );
        // Keep ownership in Hosts even if writing the timing event fails.
        self.daemon = Some(opened?);
        recorded?;
        self.local = Some(self.daemon()?.platform_client());
        let address = self.daemon()?.address();
        self.ipc = Some(api(DaemonClient::connect_ipc(
            address
                .socket
                .to_str()
                .ok_or_else(|| Failure::new("socket_not_utf8"))?,
            settings.daemon.workspace.clone(),
        )
        .await)?);
        if let Some(mut states) = self.daemon()?.cloud_states() {
            timed(20, async {
                while let Some(state) = states.next().await {
                    if let Some(error) = state.last_error {
                        return Err(Failure::route(error));
                    }
                    if state.phase == RoutePhase::Connected {
                        ensure(
                            state.connected_node_id.as_deref()
                                == Some(self.cloud()?.node_id().as_str()),
                            "daemon_cloud_identity_mismatch",
                        )?;
                        return Ok(());
                    }
                    ensure(
                        !matches!(state.phase, RoutePhase::Closed | RoutePhase::Failed),
                        "daemon_route_terminated",
                    )?;
                }
                Err(Failure::new("daemon_route_stream_ended"))
            })
            .await?;
        }
        Ok(())
    }

    pub async fn close_daemon(&mut self, report: &mut Report) -> Result<()> {
        let started = Instant::now();
        let ipc_result = match &self.ipc {
            Some(ipc) => api(ipc.close().await),
            None => Ok(()),
        };
        let local_ack = match &self.local {
            Some(client) => Some(client.close().await),
            None => None,
        };
        let result = match &self.daemon {
            Some(daemon) => timed(10, async { api(daemon.close().await) }).await,
            None => Ok(()),
        };
        let socket_removed = self
            .daemon
            .as_ref()
            .is_none_or(|daemon| !daemon.address().socket.exists());
        report.event("daemon_close", json!({"ok": result.is_ok(), "ipc_close_ok": ipc_result.is_ok(), "socket_removed": socket_removed, "direct_client_close_ack": local_ack, "local_client": self.local.as_ref().map(|client| stats(&client.stats)), "ipc_client": self.ipc.as_ref().map(|client| stats(&client.platform_client().stats)), "daemon_owner_stats": "not_measured: Owner is private", "wall_ms": started.elapsed().as_secs_f64() * 1000.0}))?;
        ipc_result?;
        result?;
        ensure(
            socket_removed
                && self
                    .local
                    .as_ref()
                    .is_none_or(|client| drained(&client.stats))
                && self
                    .ipc
                    .as_ref()
                    .is_none_or(|client| drained(&client.platform_client().stats)),
            "daemon_close_not_drained",
        )?;
        self.ipc.take();
        self.local.take();
        self.daemon.take();
        Ok(())
    }

    pub async fn close_cloud(&mut self, report: &mut Report) -> Result<()> {
        let started = Instant::now();
        let remote_ack = match &self.remote {
            Some(remote) => Some(remote.close().await),
            None => None,
        };
        let result = match &self.cloud {
            Some(cloud) => timed(10, async { api(cloud.close().await) }).await,
            None => Ok(()),
        };
        report.event("cloud_close", json!({"ok": result.is_ok(), "http_client_close_ack": remote_ack, "http_close_ack_supported": false, "remote_client": self.remote.as_ref().map(|client| stats(&client.stats)), "cloud_owner_stats": "not_measured: Owner is private", "wall_ms": started.elapsed().as_secs_f64() * 1000.0}))?;
        result?;
        ensure(
            self.remote
                .as_ref()
                .is_none_or(|client| drained(&client.stats)),
            "remote_client_not_drained",
        )?;
        self.remote.take();
        self.cloud.take();
        Ok(())
    }

    pub async fn close_consumer(&mut self, report: &mut Report, label: &str) -> Result<()> {
        if let Some(consumer) = &mut self.consumer {
            consumer.close(report, label).await?;
        }
        self.consumer.take();
        Ok(())
    }

    pub async fn cleanup(&mut self, report: &mut Report) -> Result<()> {
        // Attempt every close even after a failure; retain the first failure.
        let consumer = self.close_consumer(report, "cleanup").await;
        let daemon = self.close_daemon(report).await;
        let cloud = self.close_cloud(report).await;
        consumer.and(daemon).and(cloud)
    }
}
