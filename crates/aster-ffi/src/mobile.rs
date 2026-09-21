//! Native foreground owner composition. Configuration and verified origins stay on this device.
use crate::{AsterError, LibraryConnection};
use aster_ui::CommandRuntime;
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use std::{
    io::Read,
    path::{Path, PathBuf},
    sync::Arc,
};
use tokio::io::AsyncWriteExt;
use uniffi::async_runtime::BoxStream;
use weft_core::{
    CancellationToken, ConnectError,
    client::Client,
    peer::{CloudRoute, PeerScope, RouteConfig, RoutePhase, RouteSession},
    relay::RelayTarget,
    service::Owner,
};
use weft_storage::pairings::{PairingRecord, PairingRoute};

const CONFIG_LIMIT: u64 = 128 * 1024;

pub(crate) fn failure(code: &str, message: &str) -> AsterError {
    AsterError::Failure {
        code: code.into(),
        message: message.into(),
    }
}

pub(crate) fn route_error(error: weft_core::peer::RouteError) -> AsterError {
    failure(&format!("{error:?}"), &error.to_string())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ConnectionFile {
    workspace_id: String,
    lan: PeerConfiguration,
    cloud: Option<PeerConfiguration>,
}

// Never derive Debug for configuration that contains credentials.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PeerConfiguration {
    node_id: String,
    origin: String,
    trusted_cert_pem: String,
    bearer_token: String,
    #[serde(default)]
    ssh_loopback: bool,
}

impl PeerConfiguration {
    fn pairing(&self, workspace: &str, id: &str) -> PairingRecord {
        PairingRecord {
            id: id.into(),
            app_id: "aster".into(),
            workspace_id: workspace.into(),
            base_url: self.origin.clone(),
            trusted_cert_pem: self.trusted_cert_pem.clone(),
            bearer_token: self.bearer_token.clone(),
            enabled: true,
            route: if self.ssh_loopback {
                PairingRoute::SshLoopback
            } else {
                PairingRoute::Https
            },
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct VerifiedOrigins {
    workspace_id: String,
    target_node_id: String,
    cloud_node_id: Option<String>,
    origins: Vec<String>,
}

fn read_private(path: &Path) -> Result<Vec<u8>, AsterError> {
    let file = std::fs::File::open(path).map_err(|_| {
        failure(
            "ConfigurationUnavailable",
            "Install the private Aster connection configuration on this device.",
        )
    })?;
    let mut bytes = Vec::new();
    file.take(CONFIG_LIMIT + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| {
            failure(
                "ConfigurationUnavailable",
                "Connection configuration could not be read.",
            )
        })?;
    if bytes.len() as u64 > CONFIG_LIMIT {
        return Err(failure(
            "ResourceExhausted",
            "Connection configuration exceeds its size limit.",
        ));
    }
    Ok(bytes)
}

pub(crate) struct MobileRuntime {
    #[cfg(test)]
    pub owner: Arc<Owner>,
    pub client: Client,
    pub route: Arc<RouteSession>,
    pub commands: Arc<CommandRuntime>,
    cache: Arc<RouteCache>,
    pub closed: Arc<LibraryClose>,
}

pub(crate) type CloseResult = tokio::sync::watch::Receiver<Option<Result<(), AsterError>>>;

/// Spawn while opening on the Rust executor. Foreign destructors only signal it.
pub(crate) struct LibraryClose {
    stop: CancellationToken,
    result: CloseResult,
}

impl LibraryClose {
    pub fn new(
        operation: impl std::future::Future<Output = Result<(), AsterError>> + Send + 'static,
    ) -> Arc<Self> {
        let stop = CancellationToken::new();
        let closing = stop.clone();
        let operation = Box::pin(operation);
        let result = own_close(async move {
            closing.cancelled().await;
            operation.await
        });
        Arc::new(Self { stop, result })
    }

    pub fn start(&self) -> CloseResult {
        self.stop.cancel();
        self.result.clone()
    }
}

impl Drop for LibraryClose {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

/// Retain the entire cleanup operation independently of its FFI observer.
pub(crate) fn own_close(
    operation: impl std::future::Future<Output = Result<(), AsterError>> + Send + 'static,
) -> CloseResult {
    let (publish, result) = tokio::sync::watch::channel(None);
    // Box before spawn polls the submission on the calling Swift thread.
    let task = weft_core::spawn(Box::pin(operation));
    weft_core::spawn(async move {
        let result = task
            .wait()
            .await
            .map_err(|_| failure("Internal", "Library cleanup task ended unexpectedly."))
            .and_then(|value| value);
        publish.send_replace(Some(result));
    });
    result
}

pub(crate) async fn close_result(mut result: CloseResult) -> Result<(), AsterError> {
    loop {
        if let Some(value) = result.borrow_and_update().clone() {
            return value;
        }
        result
            .changed()
            .await
            .map_err(|_| failure("Internal", "Library cleanup ended without a result."))?;
    }
}

impl MobileRuntime {
    pub async fn open(
        database_url: &str,
        workspace: &str,
        configuration_path: &str,
    ) -> Result<Self, AsterError> {
        if !database_url.starts_with("sqlite:") {
            return Err(failure(
                "InvalidArgument",
                "The mobile library requires its private SQLite database.",
            ));
        }
        let path = PathBuf::from(configuration_path);
        let configuration: ConnectionFile = serde_json::from_slice(&read_private(&path)?)
            .map_err(|_| failure("InvalidArgument", "Connection configuration is invalid."))?;
        if configuration.workspace_id != workspace {
            return Err(failure(
                "PermissionDenied",
                "Connection configuration belongs to another workspace.",
            ));
        }
        let cache_path = path.with_extension("routes.json");
        let mut config = RouteConfig {
            scope: PeerScope {
                app_id: "aster".into(),
                workspace_id: workspace.into(),
            },
            target_node_id: configuration.lan.node_id.clone(),
            lan_pairing_id: "apple-lan".into(),
            cloud: configuration.cloud.as_ref().map(|peer| CloudRoute {
                pairing_id: "apple-cloud".into(),
                node_id: peer.node_id.clone(),
            }),
            cached_lan_origins: Vec::new(),
        };
        if cache_path.exists() {
            let cached: VerifiedOrigins = serde_json::from_slice(&read_private(&cache_path)?)
                .map_err(|_| {
                    failure("InvalidArgument", "The saved connection cache is invalid.")
                })?;
            if cached.workspace_id != workspace
                || cached.target_node_id != config.target_node_id
                || cached.cloud_node_id != config.cloud.as_ref().map(|cloud| cloud.node_id.clone())
            {
                return Err(failure(
                    "FailedPrecondition",
                    "Route identities cannot change inside an existing library profile.",
                ));
            }
            config.cached_lan_origins = cached.origins;
        }
        config.validate().map_err(route_error)?;
        let mut pairings = vec![configuration.lan.pairing(workspace, "apple-lan")];
        if let Some(cloud) = configuration.cloud {
            pairings.push(cloud.pairing(workspace, "apple-cloud"));
        }
        for pairing in &pairings {
            pairing
                .validate()
                .map_err(|_| failure("InvalidArgument", "A configured pairing is invalid."))?;
            let probe = match pairing.route {
                PairingRoute::Https => weft_core::client::Client::peer(
                    &pairing.base_url,
                    &pairing.trusted_cert_pem,
                    &pairing.bearer_token,
                ),
                PairingRoute::SshLoopback => weft_core::client::Client::authenticated_loopback(
                    &pairing.base_url,
                    &pairing.bearer_token,
                ),
            }
            .map_err(|_| {
                failure(
                    "InvalidArgument",
                    "Pairing transport or TLS configuration is invalid.",
                )
            })?;
            probe.close().await;
        }
        // Persist the reservation identity before the first pairing write. Removing
        // cloud from an existing profile must never restore that old pairing as a
        // fixed-address, unverified sync loop after a crash or configuration edit.
        let cache = Arc::new(RouteCache {
            path: cache_path,
            written: tokio::sync::Mutex::new(None),
        });
        cache.save(config.clone()).await?;
        // Reserve route pairing IDs before the Owner can restore any synchronization.
        let owner = Owner::open_with_route(database_url, &config).await?;
        let target = RelayTarget {
            app_id: config.scope.app_id.clone(),
            workspace_id: config.scope.workspace_id.clone(),
            node_id: config.target_node_id.clone(),
        };
        let opened = async {
            owner
                .storage_write(move |store| {
                    Box::pin(async move {
                        for pairing in pairings {
                            store.pairing_save(pairing).await.map_err(|_| {
                                ConnectError::unavailable(
                                    "connection configuration could not be saved",
                                )
                            })?;
                        }
                        Ok(())
                    })
                })
                .await?;
            RouteSession::open_with_item_sync(&owner, config)
                .await
                .map_err(route_error)
        }
        .await;
        let route = match opened {
            Ok(route) => Arc::new(route),
            Err(error) => {
                let _ = close_result(own_close(
                    async move { owner.close().await.map_err(Into::into) },
                ))
                .await;
                return Err(error);
            }
        };
        let commands = match CommandRuntime::open(owner.clone(), route.clone(), target).await {
            Ok(commands) => commands,
            Err(error) => {
                let _ = close_result(own_close(async move {
                    let route_result = route.close().await.map_err(route_error);
                    let owner_result = owner.close().await.map_err(AsterError::from);
                    route_result.and(owner_result)
                }))
                .await;
                return Err(error.into());
            }
        };
        let client = Client::direct(owner.clone());
        let closed = {
            let commands = commands.clone();
            let client = client.clone();
            let cache = cache.clone();
            let route = route.clone();
            let owner = owner.clone();
            LibraryClose::new(async move {
                let commands = commands.close().await.map_err(AsterError::from);
                let document = if client.close().await {
                    Ok(())
                } else {
                    Err(failure(
                        "Unavailable",
                        "Local document subscriptions did not finish closing.",
                    ))
                };
                let cached = cache.save(route.configuration()).await;
                let route = route.close().await.map_err(route_error);
                let owner = owner.close().await.map_err(AsterError::from);
                // Evaluate every cleanup before retaining the earliest failure.
                commands.and(document).and(cached).and(route).and(owner)
            })
        };
        Ok(Self {
            client,
            #[cfg(test)]
            owner,
            route,
            commands,
            cache,
            closed,
        })
    }

    pub fn connection_states(&self) -> BoxStream<'static, Result<LibraryConnection, AsterError>> {
        let route = Arc::downgrade(&self.route);
        let cache = self.cache.clone();
        Box::pin(self.route.watch().then(move |status| {
            let route = route.clone();
            let cache = cache.clone();
            async move {
                if status.phase == RoutePhase::Connected
                    && let Some(route) = route.upgrade()
                {
                    cache.save(route.configuration()).await?;
                }
                Ok(status.into())
            }
        }))
    }

    pub(crate) fn start_close(&self) -> CloseResult {
        self.closed.start()
    }

    pub async fn close(&self) -> Result<(), AsterError> {
        close_result(self.start_close()).await
    }
}

impl Drop for MobileRuntime {
    fn drop(&mut self) {
        self.start_close();
    }
}

struct RouteCache {
    path: PathBuf,
    written: tokio::sync::Mutex<Option<Vec<u8>>>,
}

impl RouteCache {
    async fn save(&self, config: RouteConfig) -> Result<(), AsterError> {
        let bytes = serde_json::to_vec(&VerifiedOrigins {
            workspace_id: config.scope.workspace_id,
            target_node_id: config.target_node_id,
            cloud_node_id: config.cloud.map(|cloud| cloud.node_id),
            origins: config.cached_lan_origins,
        })
        .map_err(|_| failure("Internal", "The connection cache could not be encoded."))?;
        let mut written = self.written.lock().await;
        if written.as_ref() == Some(&bytes) {
            return Ok(());
        }
        let result: std::io::Result<()> = async {
            let temporary = self.path.with_extension("tmp");
            let mut options = tokio::fs::OpenOptions::new();
            options.write(true).create(true).truncate(true);
            #[cfg(unix)]
            {
                options.mode(0o600);
            }
            let mut file = options.open(&temporary).await?;
            file.write_all(&bytes).await?;
            file.sync_all().await?;
            tokio::fs::rename(&temporary, &self.path).await
        }
        .await;
        result.map_err(|_| {
            failure(
                "Unavailable",
                "Verified connection routes could not be saved on this device.",
            )
        })?;
        *written = Some(bytes);
        Ok(())
    }
}

#[cfg(test)]
mod tests;
