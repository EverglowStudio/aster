//! Native foreground owner composition. Configuration and verified origins stay on this device.
use crate::{AsterError, LibraryConnection};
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
    ConnectError,
    peer::{CloudRoute, PeerScope, RouteConfig, RoutePhase, RouteSession},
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
    pub owner: Arc<Owner>,
    pub route: Arc<RouteSession>,
    cache: Arc<RouteCache>,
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
        match opened {
            Ok(route) => Ok(Self {
                owner,
                route: Arc::new(route),
                cache,
            }),
            Err(error) => {
                let _ = owner.close().await;
                Err(error)
            }
        }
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

    pub async fn close(&self) -> Result<(), AsterError> {
        let cached = self.cache.save(self.route.configuration()).await;
        let route = self.route.close().await.map_err(route_error);
        let owner = self.owner.close().await.map_err(AsterError::from);
        cached.and(route).and(owner)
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
