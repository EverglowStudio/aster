use super::{Failure, Result, ensure, io};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    fs::{self, File, OpenOptions},
    io::{Read, Write},
    os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt},
    path::{Component, Path, PathBuf},
};

pub const HELP: &str = "用法: scale_sync --input-root PATH --output NEW_DIR --documents 1..1000 (--postgres-url-env NAME | --postgres-url-file PRIVATE_FILE)\n\n仅使用主队列显式提供的 fresh 独立 PostgreSQL 数据库；拒绝已有输出目录。\n运行真实 TLS/Connect 三节点、离线积压和固定 20 次同库生命周期。\n无默认数据库、无裸 URL 参数、无超时或预算覆盖参数。";

pub struct Args {
    pub input: PathBuf,
    pub output: PathBuf,
    pub documents: usize,
    database: DatabaseSource,
}

enum DatabaseSource {
    Env(String),
    File(PathBuf),
}

impl Args {
    pub fn parse() -> Result<Option<Self>> {
        let mut args = std::env::args_os().skip(1);
        let (mut input, mut output, mut documents, mut database) = (None, None, None, None);
        while let Some(flag) = args.next() {
            if flag == "--help" || flag == "-h" {
                ensure(
                    input.is_none()
                        && output.is_none()
                        && documents.is_none()
                        && database.is_none()
                        && args.next().is_none(),
                    "help_must_stand_alone",
                )?;
                return Ok(None);
            }
            let value = args
                .next()
                .ok_or_else(|| Failure::new("missing_cli_value"))?;
            match flag.to_str() {
                Some("--input-root") if input.is_none() => input = Some(PathBuf::from(value)),
                Some("--output") if output.is_none() => output = Some(PathBuf::from(value)),
                Some("--documents") if documents.is_none() => {
                    let count = value
                        .to_str()
                        .and_then(|s| s.parse::<usize>().ok())
                        .ok_or_else(|| Failure::new("invalid_document_count"))?;
                    ensure((1..=1000).contains(&count), "invalid_document_count")?;
                    documents = Some(count);
                }
                Some("--postgres-url-env") if database.is_none() => {
                    let name = value
                        .to_str()
                        .ok_or_else(|| Failure::new("invalid_env_name"))?;
                    ensure(
                        !name.is_empty()
                            && name.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
                            && !name.as_bytes()[0].is_ascii_digit(),
                        "invalid_env_name",
                    )?;
                    database = Some(DatabaseSource::Env(name.into()));
                }
                Some("--postgres-url-file") if database.is_none() => {
                    database = Some(DatabaseSource::File(value.into()))
                }
                _ => return Err(Failure::new("unknown_or_duplicate_cli_option")),
            }
        }
        Ok(Some(Self {
            input: input.ok_or_else(|| Failure::new("input_root_required"))?,
            output: output.ok_or_else(|| Failure::new("output_required"))?,
            documents: documents.ok_or_else(|| Failure::new("documents_required"))?,
            database: database
                .ok_or_else(|| Failure::new("explicit_isolated_postgres_required"))?,
        }))
    }

    pub fn database_url(&self) -> Result<String> {
        let text = match &self.database {
            DatabaseSource::Env(name) => {
                std::env::var(name).map_err(|_| Failure::new("postgres_env_unavailable"))?
            }
            DatabaseSource::File(path) => {
                let metadata = io(fs::symlink_metadata(path))?;
                ensure(
                    metadata.is_file() && metadata.permissions().mode() & 0o077 == 0,
                    "postgres_file_must_be_private_regular_file",
                )?;
                String::from_utf8(read_bounded(path, 8192)?)
                    .map_err(|_| Failure::new("invalid_postgres_file"))?
            }
        };
        let value = text.trim();
        ensure(
            !value.is_empty() && value.len() <= 8192,
            "invalid_postgres_url",
        )?;
        let url = url::Url::parse(value).map_err(|_| Failure::new("invalid_postgres_url"))?;
        ensure(
            matches!(url.scheme(), "postgres" | "postgresql")
                && url.host_str().is_some()
                && url.path().len() > 1
                && url.fragment().is_none(),
            "explicit_postgres_database_required",
        )?;
        // The caller, not a naming heuristic or a flag, must provision an isolated DB.
        Ok(value.to_owned())
    }
}

pub fn private_dir(path: &Path) -> Result<()> {
    io(fs::DirBuilder::new().mode(0o700).create(path))
}

pub fn private_file(path: &Path, bytes: &[u8]) -> Result<()> {
    let mut file = io(OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path))?;
    io(file.write_all(bytes))?;
    io(file.sync_all())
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

pub fn file_hash(path: &Path) -> Result<String> {
    let mut reader = io(File::open(path))?;
    let mut hash = blake3::Hasher::new();
    let mut buffer = [0u8; 64 * 1024];
    loop {
        let count = io(reader.read(&mut buffer))?;
        if count == 0 {
            break;
        }
        hash.update(&buffer[..count]);
    }
    Ok(hash.finalize().to_hex().to_string())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Row {
    path: String,
    bytes: usize,
    sha256: String,
}

pub struct Document {
    pub ordinal: usize,
    pub relative: String,
    pub path: PathBuf,
    pub bytes: usize,
    pub blake3: String,
    pub declared_sha256: String,
}

impl Document {
    pub fn contents(&self) -> Result<String> {
        let bytes = read_bounded(&self.path, weft_core::items::MAX_ITEM_BODY_BYTES)?;
        ensure(
            bytes.len() == self.bytes && blake3::hash(&bytes).to_hex().as_str() == self.blake3,
            "copied_input_changed",
        )?;
        String::from_utf8(bytes).map_err(|_| Failure::new("input_not_utf8"))
    }

    pub fn offline_update(&mut self) -> Result<()> {
        let mut text = self.contents()?;
        text.push_str(&format!(
            "\nS17 offline backlog / {:04} / 已停止 consumer 后修改\n",
            self.ordinal
        ));
        ensure(
            text.len() <= weft_core::items::MAX_ITEM_BODY_BYTES,
            "offline_text_exceeds_product_budget",
        )?;
        let staging = self.path.with_extension("sync-pending");
        private_file(&staging, text.as_bytes())?;
        io(fs::rename(staging, &self.path))?;
        self.bytes = text.len();
        self.blake3 = blake3::hash(text.as_bytes()).to_hex().to_string();
        Ok(())
    }
}

pub struct Corpus {
    pub root: PathBuf,
    pub documents: Vec<Document>,
    pub provenance: Value,
}

impl Corpus {
    pub fn prepare(args: &Args, output: &Path) -> Result<Self> {
        let input = io(fs::canonicalize(&args.input))?;
        let manifest_bytes = read_bounded(&input.join("manifest.json"), 4 * 1024 * 1024)?;
        let manifest: Value = serde_json::from_slice(&manifest_bytes)
            .map_err(|_| Failure::new("invalid_corpus_manifest"))?;
        ensure(
            manifest["schema"] == 1
                && manifest["kind"] == "aster"
                && manifest["counts"]["documents"] == 1000
                && manifest["counts"]["largest_document_bytes"] == 1_048_576,
            "unexpected_corpus_shape",
        )?;
        let list_bytes = read_bounded(&input.join("documents.ndjson"), 1024 * 1024)?;
        let list = std::str::from_utf8(&list_bytes)
            .map_err(|_| Failure::new("invalid_document_manifest"))?;
        let rows: Vec<Row> = list
            .lines()
            .map(|line| {
                serde_json::from_str(line).map_err(|_| Failure::new("invalid_document_manifest"))
            })
            .collect::<Result<_>>()?;
        ensure(
            rows.len() == 1000 && rows[0].bytes == 1_048_576,
            "corpus_requires_1000_documents_and_first_1mib",
        )?;
        ensure(
            io(fs::symlink_metadata(input.join("documents")))?.is_dir(),
            "document_directory_must_not_be_symlink",
        )?;
        let root = output.join("sources");
        private_dir(&root)?;
        private_dir(&root.join("documents"))?;
        let mut documents = Vec::new();
        let mut unique = BTreeSet::new();
        for (ordinal, row) in rows.into_iter().enumerate() {
            let relative = Path::new(&row.path);
            ensure(
                relative
                    .components()
                    .all(|part| matches!(part, Component::Normal(_)))
                    && relative.components().count() == 2
                    && relative.starts_with("documents")
                    && relative.extension().is_some_and(|v| v == "md")
                    && unique.insert(row.path.clone()),
                "invalid_or_duplicate_document_path",
            )?;
            ensure(
                row.bytes > 0
                    && row.bytes <= weft_core::items::MAX_ITEM_BODY_BYTES
                    && row.sha256.len() == 64
                    && row.sha256.bytes().all(|b| b.is_ascii_hexdigit()),
                "invalid_document_manifest_entry",
            )?;
            if ordinal >= args.documents {
                continue;
            }
            let bytes = read_bounded(&input.join(relative), weft_core::items::MAX_ITEM_BODY_BYTES)?;
            ensure(
                bytes.len() == row.bytes
                    && !bytes.contains(&0)
                    && std::str::from_utf8(&bytes).is_ok(),
                "document_size_or_utf8_mismatch",
            )?;
            let path = root.join(relative);
            private_file(&path, &bytes)?;
            documents.push(Document {
                ordinal,
                relative: row.path,
                path,
                bytes: bytes.len(),
                blake3: blake3::hash(&bytes).to_hex().to_string(),
                declared_sha256: row.sha256,
            });
        }
        let provenance = json!({
            "manifest_blake3": blake3::hash(&manifest_bytes).to_hex().to_string(),
            "documents_manifest_blake3": blake3::hash(&list_bytes).to_hex().to_string(),
            "selected_documents": documents.len(),
            "selected_bytes": documents.iter().map(|doc| doc.bytes).sum::<usize>(),
            "digest_contract": "BLAKE3 of actual input bytes and exact UTF-8 byte comparison at every replica; SHA-256 values are corpus declarations, independently checked by the main queue, not computed by this executable",
        });
        Ok(Self {
            root,
            documents,
            provenance,
        })
    }
}
