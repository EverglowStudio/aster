use super::{
    cli::{Args, MAX_DOCUMENTS},
    report::{Context, Failure, Result, SCHEMA, elapsed, emit, require},
};
use aster_core::publisher::{MAX_PATH_BYTES, MAX_TEXT_BYTES};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{
    collections::BTreeSet,
    fs::{self, File, OpenOptions},
    io::{Read, Write},
    path::{Component, Path, PathBuf},
    process::Command,
    time::Instant,
};

const MANIFEST_LIMIT: usize = 8 * 1024 * 1024;

#[derive(Deserialize)]
struct InputDocument {
    path: String,
    bytes: usize,
    sha256: String,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Document {
    pub path: String,
    pub bytes: usize,
    pub blake3: String,
    pub input_sha256: String,
}

#[derive(Serialize, Deserialize)]
pub struct Prepared {
    pub schema: String,
    pub input_manifest_blake3: String,
    pub corpus_blake3: String,
    pub documents: Vec<Document>,
}

pub fn new_file(path: &Path) -> std::io::Result<File> {
    OpenOptions::new().write(true).create_new(true).open(path)
}

pub fn read_bounded(path: &Path, limit: usize) -> Result<Vec<u8>> {
    let file = File::open(path).at("input")?;
    require(
        file.metadata().at("input")?.is_file(),
        "input",
        "not_regular",
    )?;
    let mut bytes = Vec::new();
    file.take(limit as u64 + 1)
        .read_to_end(&mut bytes)
        .at("input")?;
    require(bytes.len() <= limit, "input", "input_budget")?;
    Ok(bytes)
}

fn valid_path(path: &str) -> bool {
    let parts: Vec<_> = Path::new(path).components().collect();
    path.len() <= MAX_PATH_BYTES
        && !path.chars().any(char::is_control)
        && matches!(parts.as_slice(), [Component::Normal(dir), Component::Normal(_)] if *dir == "documents")
        && Path::new(path)
            .extension()
            .is_some_and(|ext| ext == "md" || ext == "txt" || ext == "markdown")
}

fn valid_hash(hash: &str) -> bool {
    hash.len() == 64
        && hash
            .bytes()
            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
}

pub fn corpus_hash(documents: &[Document]) -> String {
    let mut hash = blake3::Hasher::new();
    for document in documents {
        hash.update(&(document.path.len() as u64).to_le_bytes());
        hash.update(document.path.as_bytes());
        hash.update(&(document.bytes as u64).to_le_bytes());
        hash.update(document.blake3.as_bytes());
        hash.update(document.input_sha256.as_bytes());
    }
    hash.finalize().to_hex().to_string()
}

fn regular(path: &Path, directory: bool) -> Result<()> {
    let kind = fs::symlink_metadata(path).at("input")?.file_type();
    require(
        if directory {
            kind.is_dir()
        } else {
            kind.is_file()
        },
        "input",
        "symlink_or_wrong_kind",
    )
}

pub fn prepare(args: &Args) -> Result<()> {
    let start = Instant::now();
    let input = args
        .input_root
        .as_ref()
        .ok_or_else(|| Failure::check("prepare", "input_required"))?;
    regular(input, true)?;
    let input = input.canonicalize().at("prepare")?;
    regular(&input.join("documents"), true)?;
    regular(&input.join("documents.ndjson"), false)?;
    let manifest = read_bounded(&input.join("documents.ndjson"), MANIFEST_LIMIT)?;
    let manifest_text =
        std::str::from_utf8(&manifest).map_err(|_| Failure::check("prepare", "manifest_utf8"))?;
    let selected: Vec<InputDocument> = manifest_text
        .lines()
        .take(args.documents)
        .map(serde_json::from_str)
        .collect::<std::result::Result<_, _>>()
        .at("prepare")?;
    require(
        selected.len() == args.documents,
        "prepare",
        "not_enough_documents",
    )?;
    let mut paths = BTreeSet::new();
    for document in &selected {
        require(
            valid_path(&document.path) && paths.insert(document.path.clone()),
            "prepare",
            "manifest_path",
        )?;
        require(
            valid_hash(&document.sha256) && (1..=MAX_TEXT_BYTES).contains(&document.bytes),
            "prepare",
            "manifest_record",
        )?;
    }
    let leaf = args
        .output
        .file_name()
        .ok_or_else(|| Failure::check("prepare", "output_path"))?;
    let parent = args
        .output
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let output = parent.canonicalize().at("prepare")?.join(leaf);
    require(
        !output.starts_with(&input) && !input.starts_with(&output),
        "prepare",
        "output_not_isolated",
    )?;
    // Creating the root is the ownership boundary. Never reuse or remove it on failure.
    fs::create_dir(&output).at("prepare")?;
    fs::create_dir(output.join("sources")).at("prepare")?;
    fs::create_dir(output.join("sources/documents")).at("prepare")?;
    let mut documents = Vec::with_capacity(selected.len());
    let mut hashes = BTreeSet::new();
    let mut largest = 0;
    let mut total_bytes = 0u64;
    for input_document in selected {
        let source = input.join(&input_document.path);
        regular(&source, false)?;
        let bytes = read_bounded(&source, MAX_TEXT_BYTES)?;
        let text =
            std::str::from_utf8(&bytes).map_err(|_| Failure::check("prepare", "source_utf8"))?;
        require(
            bytes.len() == input_document.bytes && !text.is_ascii() && !text.contains('\0'),
            "prepare",
            "source_content",
        )?;
        let hash = blake3::hash(&bytes).to_hex().to_string();
        require(hashes.insert(hash.clone()), "prepare", "duplicate_content")?;
        let destination = output.join("sources").join(&input_document.path);
        let mut copied = new_file(&destination).at("prepare")?;
        copied.write_all(&bytes).at("prepare")?;
        copied.sync_all().at("prepare")?;
        drop(copied);
        require(
            read_bounded(&destination, MAX_TEXT_BYTES)? == bytes,
            "prepare",
            "copy_bytes",
        )?;
        largest = largest.max(bytes.len());
        total_bytes += bytes.len() as u64;
        documents.push(Document {
            path: input_document.path,
            bytes: bytes.len(),
            blake3: hash,
            input_sha256: input_document.sha256,
        });
    }
    require(
        largest >= 1024 * 1024,
        "prepare",
        "one_mib_document_required",
    )?;
    // SHA-256 is not an existing direct Rust dependency. Use the installed system
    // utility once, without a shell, exclusively in the unmeasured prepare phase.
    let checksums = Command::new("shasum")
        .args(["-a", "256", "--"])
        .args(documents.iter().map(|document| document.path.as_str()))
        .current_dir(output.join("sources"))
        .output()
        .at("prepare")?;
    require(checksums.status.success(), "prepare", "sha256_tool_failed")?;
    let checksums = std::str::from_utf8(&checksums.stdout)
        .map_err(|_| Failure::check("prepare", "sha256_output"))?;
    let checksums: Vec<_> = checksums.lines().collect();
    require(
        checksums.len() == documents.len(),
        "prepare",
        "sha256_output",
    )?;
    for (line, document) in checksums.iter().zip(&documents) {
        require(
            line.split_whitespace().next() == Some(document.input_sha256.as_str()),
            "prepare",
            "input_sha256_mismatch",
        )?;
    }
    let prepared = Prepared {
        schema: SCHEMA.into(),
        input_manifest_blake3: blake3::hash(&manifest).to_hex().to_string(),
        corpus_blake3: corpus_hash(&documents),
        documents,
    };
    let mut file = new_file(&output.join("prepared.json")).at("prepare")?;
    serde_json::to_writer(&mut file, &prepared).at("prepare")?;
    file.write_all(b"\n").at("prepare")?;
    file.sync_all().at("prepare")?;
    emit(
        "prepared",
        "prepare",
        json!({
            "elapsed_ns": elapsed(start), "documents": prepared.documents.len(),
            "input_bytes": total_bytes, "largest_document_bytes": largest,
            "input_manifest_blake3": prepared.input_manifest_blake3,
            "corpus_blake3": prepared.corpus_blake3,
            "input_sha256_verified": true, "copy_bytes_equal": true,
            "distinct_multibyte_documents": prepared.documents.len(),
            "excluded_from_product_timing": true,
        }),
    )
}

pub fn load(output: &Path) -> Result<(PathBuf, Prepared)> {
    regular(output, true)?;
    let output = output.canonicalize().at("measure_setup")?;
    regular(&output.join("prepared.json"), false)?;
    regular(&output.join("sources"), true)?;
    regular(&output.join("sources/documents"), true)?;
    let prepared: Prepared = serde_json::from_slice(&read_bounded(
        &output.join("prepared.json"),
        MANIFEST_LIMIT,
    )?)
    .at("measure_setup")?;
    require(
        prepared.schema == SCHEMA && (1..=MAX_DOCUMENTS).contains(&prepared.documents.len()),
        "measure_setup",
        "prepared_schema",
    )?;
    let mut paths = BTreeSet::new();
    for document in &prepared.documents {
        require(
            valid_path(&document.path)
                && paths.insert(document.path.clone())
                && valid_hash(&document.blake3)
                && valid_hash(&document.input_sha256)
                && (1..=MAX_TEXT_BYTES).contains(&document.bytes),
            "measure_setup",
            "prepared_record",
        )?;
        regular(&output.join("sources").join(&document.path), false)?;
    }
    require(
        prepared.documents.iter().any(|d| d.bytes >= 1024 * 1024)
            && corpus_hash(&prepared.documents) == prepared.corpus_blake3
            && valid_hash(&prepared.input_manifest_blake3),
        "measure_setup",
        "prepared_digest",
    )?;
    // Marker stays after success or failure. A second attempt needs another prepare.
    let marker = new_file(&output.join("measure.started")).at("measure_setup")?;
    marker.sync_all().at("measure_setup")?;
    require(
        !output
            .join("owner.sqlite")
            .try_exists()
            .at("measure_setup")?,
        "measure_setup",
        "database_exists",
    )?;
    Ok((output, prepared))
}

pub fn replace(output: &Path, document: &mut Document, offline: bool) -> Result<()> {
    let phase = if offline {
        "offline_replace"
    } else {
        "single_replace"
    };
    let start = Instant::now();
    let destination = output.join("sources").join(&document.path);
    regular(&destination, false)?;
    let mut bytes = read_bounded(&destination, MAX_TEXT_BYTES)?;
    require(
        bytes.len() == document.bytes && blake3::hash(&bytes).to_hex().as_str() == document.blake3,
        phase,
        "pre_replace_digest",
    )?;
    // Keep the original nonrepeating payload (including the large document) intact.
    bytes.extend_from_slice(if offline {
        b"\nS17 offline replacement: \xe6\x96\xb0\n"
    } else {
        b"\nS17 atomic replacement: \xe6\x96\xb0\n"
    });
    require(bytes.len() <= MAX_TEXT_BYTES, phase, "replacement_budget")?;
    let staging = output.join(if offline {
        "offline-save.tmp"
    } else {
        "online-save.tmp"
    });
    let mut file = new_file(&staging).at(phase)?;
    file.write_all(&bytes).at(phase)?;
    file.sync_all().at(phase)?;
    drop(file);
    // Same filesystem, rename-over; the Publisher must retain the existing Item ID.
    fs::rename(staging, &destination).at(phase)?;
    File::open(
        destination
            .parent()
            .ok_or_else(|| Failure::check(phase, "parent"))?,
    )
    .at(phase)?
    .sync_all()
    .at(phase)?;
    document.bytes = bytes.len();
    document.blake3 = blake3::hash(&bytes).to_hex().to_string();
    emit(
        "phase",
        phase,
        json!({
            "elapsed_ns": elapsed(start), "changed": 1,
            "new_body_bytes": document.bytes, "new_body_blake3": document.blake3,
            "atomic_rename_over": true, "excluded_from_publication_timing": true,
        }),
    )
}
