use super::{Failure, Result, ensure, io};
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, File, OpenOptions},
    io::{Read, Write},
    os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
};

pub const HELP: &str = "用法: cloud_product prepare --config PRIVATE_JSON\n      cloud_product verify-reopen --config PRIVATE_JSON --control PRIVATE_JSON\n\nconfig 仅包含 origin、node、token_file、workspace、input_root、output_root（绝对路径）。\nprepare 要求全新输出目录，只发布 documents/文档-0000.md；全部本地 owner 关闭后保存 checkpoint。\n主正常停止 server→PG、同库启动 PG→server 后写控制文件并显式执行 verify-reopen。\n不管理远端服务，不接受 PG 配置；不覆盖旧证据，无 deadline 覆盖参数。";
pub const RELATIVE: &str = "documents/文档-0000.md";
pub const ORIGINAL_BYTES: usize = 1_048_576;
pub const DECLARED_SHA256: &str =
    "8291a2738e4fa2fb5ebd462d2e0fb97d3621b53616d0399904898d92f8ea9ff8";
pub const UPDATE: &str = "\nS18 deployed-cloud offline backlog / reader closed / 持久更新\n";
pub const MAX_CHECKPOINT: usize = 512 * 1024;

pub struct Args {
    pub config: PathBuf,
    pub control: Option<PathBuf>,
}

impl Args {
    pub fn parse() -> Result<Option<Self>> {
        let mut args = std::env::args_os().skip(1);
        let command = args
            .next()
            .ok_or_else(|| Failure::new("command_required"))?;
        if command == "--help" || command == "-h" {
            ensure(args.next().is_none(), "help_must_stand_alone")?;
            return Ok(None);
        }
        ensure(
            command == "prepare" || command == "verify-reopen",
            "invalid_command",
        )?;
        let (mut config, mut control) = (None, None);
        while let Some(flag) = args.next() {
            let value = args
                .next()
                .ok_or_else(|| Failure::new("missing_cli_value"))?;
            match flag.to_str() {
                Some("--config") if config.is_none() => config = Some(PathBuf::from(value)),
                Some("--control") if control.is_none() => control = Some(PathBuf::from(value)),
                _ => return Err(Failure::new("unknown_or_duplicate_option")),
            }
        }
        ensure(
            (command == "verify-reopen") == control.is_some(),
            "control_required_only_for_reopen",
        )?;
        Ok(Some(Self {
            config: config.ok_or_else(|| Failure::new("private_config_required"))?,
            control,
        }))
    }
}

// Do not derive Debug: configuration is private, even though it contains a token
// path rather than the bearer itself. No raw parser/transport errors are logged.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub origin: String,
    pub node: String,
    pub token_file: PathBuf,
    pub workspace: String,
    pub input_root: PathBuf,
    pub output_root: PathBuf,
}

impl Config {
    pub fn load(path: &Path) -> Result<Self> {
        let mut config: Self = serde_json::from_slice(&private_read(path, 16 * 1024)?)
            .map_err(|_| Failure::new("invalid_private_config"))?;
        let origin = url::Url::parse(&config.origin).map_err(|_| Failure::new("invalid_origin"))?;
        let loopback = match origin.host() {
            Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
            Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
            _ => false,
        };
        ensure(
            origin.scheme() == "http"
                && loopback
                && origin.username().is_empty()
                && origin.password().is_none()
                && origin.path() == "/"
                && origin.query().is_none()
                && origin.fragment().is_none(),
            "explicit_numeric_ssh_loopback_origin_required",
        )?;
        ensure(
            config.input_root.is_absolute()
                && config.output_root.is_absolute()
                && config.token_file.is_absolute(),
            "absolute_config_paths_required",
        )?;
        config.input_root = io(fs::canonicalize(&config.input_root))?;
        let parent = config
            .output_root
            .parent()
            .ok_or_else(|| Failure::new("output_parent_required"))?;
        let name = config
            .output_root
            .file_name()
            .ok_or_else(|| Failure::new("output_name_required"))?;
        config.output_root = io(fs::canonicalize(parent))?.join(name);
        ensure(
            config.input_root.to_str().is_some() && config.output_root.to_str().is_some(),
            "canonical_paths_must_be_utf8",
        )?;
        ensure(
            !config.output_root.starts_with(&config.input_root),
            "output_must_not_modify_corpus",
        )?;
        config.route().validate().map_err(Failure::route)?;
        Ok(config)
    }

    pub fn scope(&self) -> weft_core::peer::PeerScope {
        weft_core::peer::PeerScope {
            app_id: "aster".into(),
            workspace_id: self.workspace.clone(),
        }
    }

    pub fn route(&self) -> weft_core::peer::RouteConfig {
        weft_core::peer::RouteConfig {
            scope: self.scope(),
            target_node_id: self.node.clone(),
            lan_pairing_id: "s18-cloud-reader".into(),
            cloud: None,
            cached_lan_origins: vec![],
        }
    }

    pub fn token(&self) -> Result<String> {
        let text = String::from_utf8(private_read(&self.token_file, 514)?)
            .map_err(|_| Failure::new("invalid_token_file"))?;
        let token = text.trim_end_matches(['\r', '\n']);
        ensure(!token.is_empty(), "empty_token_file")?;
        Ok(token.to_owned())
    }

    pub fn binding(&self) -> String {
        // Binds the checkpoint to public routing and local paths, never token bytes.
        let fields = serde_json::json!({"origin": self.origin, "node": self.node,
            "workspace": self.workspace, "input_root": self.input_root, "output_root": self.output_root});
        blake3::hash(fields.to_string().as_bytes())
            .to_hex()
            .to_string()
    }
}

pub fn private_dir(path: &Path) -> Result<()> {
    io(fs::DirBuilder::new().mode(0o700).create(path))
}

pub fn require_private(path: &Path, directory: bool) -> Result<()> {
    let metadata = io(fs::symlink_metadata(path))?;
    ensure(
        (if directory {
            metadata.is_dir()
        } else {
            metadata.is_file()
        }) && metadata.mode() & 0o077 == 0
            && metadata.uid() == rustix::process::geteuid().as_raw(),
        "private_owned_regular_path_required",
    )
}

pub fn private_file(path: &Path, bytes: &[u8]) -> Result<()> {
    let mut file = io(OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path))?;
    io(file.write_all(bytes))?;
    io(file.sync_all())?;
    sync_parent(path)
}

pub fn sync_parent(path: &Path) -> Result<()> {
    let parent = path
        .parent()
        .ok_or_else(|| Failure::new("file_parent_required"))?;
    io(io(File::open(parent))?.sync_all())
}

pub fn read_bounded(path: &Path, maximum: usize) -> Result<Vec<u8>> {
    let metadata = io(fs::symlink_metadata(path))?;
    ensure(
        metadata.is_file() && metadata.len() <= maximum as u64,
        "input_not_bounded_regular_file",
    )?;
    let mut bytes = Vec::new();
    io(io(File::open(path))?
        .take(maximum as u64 + 1)
        .read_to_end(&mut bytes))?;
    ensure(bytes.len() <= maximum, "input_grew_past_limit")?;
    Ok(bytes)
}

pub fn private_read(path: &Path, maximum: usize) -> Result<Vec<u8>> {
    require_private(path, false)?;
    read_bounded(path, maximum)
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TextProof {
    pub bytes: usize,
    pub blake3: String,
}

impl TextProof {
    pub fn of(text: &str) -> Self {
        Self {
            bytes: text.len(),
            blake3: blake3::hash(text.as_bytes()).to_hex().to_string(),
        }
    }
    pub fn verify(&self, text: &str) -> Result<()> {
        ensure(
            self.bytes == text.len() && self.blake3 == Self::of(text).blake3,
            "text_length_or_hash_mismatch",
        )
    }
}

pub fn original(config: &Config) -> Result<String> {
    ensure(
        io(fs::symlink_metadata(config.input_root.join("documents")))?.is_dir(),
        "corpus_directory_must_not_be_symlink",
    )?;
    let bytes = read_bounded(&config.input_root.join(RELATIVE), ORIGINAL_BYTES)?;
    ensure(
        bytes.len() == ORIGINAL_BYTES && !bytes.contains(&0),
        "original_requires_one_mib_text",
    )?;
    String::from_utf8(bytes).map_err(|_| Failure::new("corpus_not_utf8"))
}

pub fn prepare_source(config: &Config, text: &str) -> Result<()> {
    private_dir(&config.output_root.join("sources"))?;
    private_dir(&config.output_root.join("sources/documents"))?;
    private_file(
        &config.output_root.join("sources").join(RELATIVE),
        text.as_bytes(),
    )
}

pub fn update_source(config: &Config, original: &str) -> Result<String> {
    let path = config.output_root.join("sources").join(RELATIVE);
    ensure(
        read_bounded(&path, ORIGINAL_BYTES)? == original.as_bytes(),
        "source_changed_before_update",
    )?;
    let text = format!("{original}{UPDATE}");
    let staging = path.with_extension("cloud-pending");
    private_file(&staging, text.as_bytes())?;
    io(fs::rename(&staging, &path))?;
    sync_parent(&path)?;
    Ok(text)
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Control {
    pub action: String,
    pub checkpoint_blake3: String,
    pub server_then_postgres_stopped: bool,
    pub same_postgres_then_server_started: bool,
}

impl Control {
    pub fn read(path: &Path, checkpoint: &[u8]) -> Result<Self> {
        let control: Self = serde_json::from_slice(&private_read(path, 4096)?)
            .map_err(|_| Failure::new("invalid_restart_control"))?;
        ensure(
            control.action == "verify-reopen"
                && control.server_then_postgres_stopped
                && control.same_postgres_then_server_started
                && control.checkpoint_blake3 == blake3::hash(checkpoint).to_hex().as_str(),
            "restart_control_does_not_authorize_this_checkpoint",
        )?;
        Ok(control)
    }
}
