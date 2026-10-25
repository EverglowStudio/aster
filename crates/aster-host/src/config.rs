use crate::{Result, invalid, unavailable};
use serde::Deserialize;
use std::{
    io::Read,
    net::SocketAddr,
    path::{Path, PathBuf},
};
use weft_core::{
    lan::{AccessConfig, LanConfig},
    peer::PeerScope,
};

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LoggingConfig {
    pub directory: PathBuf,
    pub filter: String,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DaemonConfig {
    pub workspace: String,
    pub database: PathBuf,
    pub socket: PathBuf,
    pub lan: Option<EndpointConfig>,
    pub cloud: Option<CloudConfig>,
    #[serde(default)]
    pub execution: Option<ExecutionConfig>,
    pub logging: LoggingConfig,
}

/// An explicitly provisioned, isolated Codex profile. Never derives Debug or
/// falls back to the desktop executable, home, credentials, or working directory.
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecutionConfig {
    pub executable: PathBuf,
    pub codex_home: PathBuf,
    pub cwd: PathBuf,
    #[serde(default)]
    pub config_overrides: Vec<String>,
    #[serde(default = "request_timeout_ms")]
    pub request_timeout_ms: u64,
    #[serde(default = "shutdown_timeout_ms")]
    pub shutdown_timeout_ms: u64,
}

fn request_timeout_ms() -> u64 {
    60_000
}
fn shutdown_timeout_ms() -> u64 {
    3_000
}

impl ExecutionConfig {
    pub(crate) fn options(&self) -> Result<aster_codex::Options> {
        if !self.executable.is_absolute()
            || !self.executable.is_file()
            || !self.codex_home.is_absolute()
            || !self.codex_home.is_dir()
            || !self.cwd.is_absolute()
            || !self.cwd.is_dir()
        {
            return Err(invalid(
                "execution requires an explicit executable and existing absolute home/cwd",
            ));
        }
        let mut options = aster_codex::Options::new(self.cwd.clone());
        options.executable = self.executable.clone();
        options.codex_home = Some(self.codex_home.clone());
        options.config_overrides = self.config_overrides.clone();
        options.request_timeout = std::time::Duration::from_millis(self.request_timeout_ms);
        options.shutdown_timeout = std::time::Duration::from_millis(self.shutdown_timeout_ms);
        // The adapter applies its existing timeout/configuration bounds before
        // spawning even the version probe. It never logs override contents.
        Ok(options)
    }
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServerConfig {
    pub workspace: String,
    pub database_url_file: PathBuf,
    pub endpoint: EndpointConfig,
    pub execution: Option<CloudExecutionConfig>,
    pub logging: LoggingConfig,
}

/// A single independently authenticated facts publisher; never a cloud executor.
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CloudExecutionConfig {
    pub execution_node_id: String,
    pub publisher_token_file: PathBuf,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EndpointConfig {
    pub listen: SocketAddr,
    pub access: NetworkAccess,
}

#[derive(Clone, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum NetworkAccess {
    Tls {
        certificate_file: PathBuf,
        private_key_file: PathBuf,
        token_file: PathBuf,
    },
    /// Only for a locally authenticated TLS reverse proxy or explicit test tunnel.
    Loopback { token_file: PathBuf },
}

pub(crate) enum Access {
    Tls(LanConfig),
    Loopback(AccessConfig),
}

impl Access {
    pub async fn serve(
        self,
        listener: tokio::net::TcpListener,
        service: weft_core::rpc::Service,
        stop: weft_core::CancellationToken,
    ) -> std::io::Result<()> {
        match self {
            Self::Tls(config) => {
                weft_core::lan::serve_lan_service(listener, service, stop, config).await
            }
            Self::Loopback(config) => {
                weft_core::lan::serve_ssh_loopback_service(listener, service, stop, config).await
            }
        }
    }
}

impl EndpointConfig {
    pub(crate) fn prepare(&self, allow_loopback: bool) -> Result<Access> {
        match &self.access {
            NetworkAccess::Tls {
                certificate_file,
                private_key_file,
                token_file,
            } => {
                let certificate = read(certificate_file, 64 * 1024)?;
                let key = read(private_key_file, 64 * 1024)?;
                let token = token(token_file)?;
                Ok(Access::Tls(
                    LanConfig::from_pem(&certificate, &key, &token)
                        .map_err(|_| invalid("invalid TLS or access configuration"))?,
                ))
            }
            NetworkAccess::Loopback { token_file }
                if allow_loopback && self.listen.ip().is_loopback() =>
            {
                Ok(Access::Loopback(
                    AccessConfig::new(&token(token_file)?)
                        .map_err(|_| invalid("invalid access configuration"))?,
                ))
            }
            _ => Err(invalid(
                "plaintext requires an explicit numeric loopback listener",
            )),
        }
    }
}

/// Explicit outbound trust. No discovery event supplies any of these credentials.
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CloudConfig {
    pub origin: String,
    pub node_id: String,
    pub trusted_certificate_file: Option<PathBuf>,
    pub token_file: PathBuf,
    pub publisher_token_file: Option<PathBuf>,
    /// Requires a numeric HTTP loopback origin; never used for LAN discovery.
    pub ssh_loopback: bool,
}

impl CloudConfig {
    pub(crate) fn record(&self, scope: PeerScope) -> Result<weft_storage::pairings::PairingRecord> {
        let record = weft_storage::pairings::PairingRecord {
            id: "aster-cloud".into(),
            app_id: scope.app_id,
            workspace_id: scope.workspace_id,
            base_url: self.origin.clone(),
            trusted_cert_pem: match &self.trusted_certificate_file {
                Some(path) => text(path, 64 * 1024)?,
                None => String::new(),
            },
            bearer_token: token(&self.token_file)?,
            enabled: true,
            route: if self.ssh_loopback {
                weft_storage::pairings::PairingRoute::SshLoopback
            } else {
                weft_storage::pairings::PairingRoute::Https
            },
        };
        record
            .validate()
            .map_err(|_| invalid("invalid outbound cloud pairing"))?;
        Ok(record)
    }

    pub(crate) fn route(&self, scope: PeerScope) -> Result<weft_core::peer::RouteConfig> {
        // The daemon has a single explicitly paired outbound peer. `weft-core` route verification verifies
        // its identity and owns both sync domains; no Bonjour browser runs here.
        let config = weft_core::peer::RouteConfig {
            scope,
            target_node_id: self.node_id.clone(),
            lan_pairing_id: "aster-cloud".into(),
            cloud: None,
            cached_lan_origins: Vec::new(),
        };
        config
            .validate()
            .map_err(|_| invalid("invalid cloud identity"))?;
        Ok(config)
    }
}

pub(crate) fn read(path: &Path, maximum: usize) -> Result<Vec<u8>> {
    let file =
        std::fs::File::open(path).map_err(|_| unavailable("configuration file is unavailable"))?;
    let mut bytes = Vec::new();
    file.take(maximum as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| unavailable("configuration file could not be read"))?;
    if bytes.len() > maximum {
        return Err(invalid("configuration file exceeds limit"));
    }
    Ok(bytes)
}
pub(crate) fn text(path: &Path, maximum: usize) -> Result<String> {
    String::from_utf8(read(path, maximum)?).map_err(|_| invalid("configuration must be UTF-8"))
}
pub(crate) fn token(path: &Path) -> Result<String> {
    Ok(text(path, 514)?.trim_end_matches(['\r', '\n']).into())
}
#[cfg(feature = "postgres")]
impl ServerConfig {
    pub(crate) fn database_url(&self) -> Result<String> {
        let value = text(&self.database_url_file, 8192)?.trim().to_owned();
        if !(value.starts_with("postgres://") || value.starts_with("postgresql://")) {
            return Err(invalid("cloud host requires PostgreSQL"));
        }
        Ok(value)
    }
}
