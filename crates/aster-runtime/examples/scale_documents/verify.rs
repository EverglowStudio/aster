use super::{
    corpus::{Document, corpus_hash, read_bounded},
    owned::Owned,
    report::{Context, Failure, Result, elapsed, emit, require},
};
use aster_core::publisher::{MAX_TEXT_BYTES, PublishedSource, SOURCE_PAGE, SourceStatus};
use serde_json::json;
use std::{collections::BTreeMap, path::Path, time::Instant};
use weft_core::items::{ItemBodyAvailability, ItemBodyState};

pub type Sources = BTreeMap<String, PublishedSource>;
pub type Versions = BTreeMap<String, ItemBodyState>;

pub async fn sources(owned: &Owned, project: &str, documents: &[Document]) -> Result<Sources> {
    let mut sources = BTreeMap::new();
    let mut after = String::new();
    loop {
        let page = owned
            .publisher()?
            .repository()
            .sources(project, after.clone(), SOURCE_PAGE)
            .await
            .at("source_catalog")?;
        require(
            page.len() <= SOURCE_PAGE as usize,
            "source_catalog",
            "page_budget",
        )?;
        if page.is_empty() {
            break;
        }
        for row in page {
            require(row.source_id > after, "source_catalog", "cursor_order")?;
            after = row.source_id.clone();
            require(
                row.project_id == project
                    && row.status == SourceStatus::Ready
                    && row.document.is_some(),
                "source_catalog",
                "source_not_ready",
            )?;
            require(
                sources.insert(row.relative_path.clone(), row).is_none(),
                "source_catalog",
                "duplicate_path",
            )?;
            require(
                sources.len() <= documents.len(),
                "source_catalog",
                "unexpected_source",
            )?;
        }
    }
    require(
        sources.len() == documents.len(),
        "source_catalog",
        "source_count",
    )?;
    for document in documents {
        let row = sources
            .get(&document.path)
            .ok_or_else(|| Failure::check("source_catalog", "source_missing"))?;
        require(
            row.content_hash.as_deref() == Some(document.blake3.as_str()),
            "source_catalog",
            "source_hash",
        )?;
    }
    Ok(sources)
}

pub fn changes(
    before: Option<&Sources>,
    after: &Sources,
    phase: &'static str,
) -> Result<(usize, usize)> {
    let Some(before) = before else {
        return Ok((after.len(), 0));
    };
    require(before.len() == after.len(), phase, "source_count_changed")?;
    let mut changed = 0;
    let mut unmodified = 0;
    for (path, row) in after {
        let previous = before
            .get(path)
            .ok_or_else(|| Failure::check(phase, "source_added"))?;
        require(
            previous.source_id == row.source_id
                && previous.document == row.document
                && previous.selection_id == row.selection_id
                && previous.project_id == row.project_id,
            phase,
            "source_identity_changed",
        )?;
        if previous.content_hash == row.content_hash {
            unmodified += 1;
        } else {
            changed += 1;
        }
    }
    Ok((changed, unmodified))
}

pub fn identity_hash(sources: &Sources) -> Result<String> {
    let mut hash = blake3::Hasher::new();
    for (path, row) in sources {
        let bytes = serde_json::to_vec(&(path, &row.source_id, &row.selection_id, &row.document))
            .at("source_catalog")?;
        hash.update(&(bytes.len() as u64).to_le_bytes());
        hash.update(&bytes);
    }
    Ok(hash.finalize().to_hex().to_string())
}

/// Read one full body at a time, retaining only the small version projections.
pub async fn bodies(
    owned: &Owned,
    output: &Path,
    documents: &[Document],
    sources: &Sources,
    previous: Option<&Versions>,
    changed_path: Option<&str>,
    phase: &'static str,
) -> Result<Versions> {
    let start = Instant::now();
    let mut versions = BTreeMap::new();
    let mut version_hash = blake3::Hasher::new();
    let mut bytes = 0u64;
    let mut body_reads = 0;
    for document in documents {
        let source = sources
            .get(&document.path)
            .ok_or_else(|| Failure::check(phase, "source_missing"))?;
        let key = source
            .document
            .clone()
            .ok_or_else(|| Failure::check(phase, "body_key_missing"))?;
        // Owner::storage runs the real Store read on its actor. No simulated
        // publisher, body import, transport or test-only access is involved.
        let snapshot = owned
            .owner()?
            .storage(move |store| Box::pin(async move { Ok(store.item_body_get(&key).await) }))
            .await
            .at(phase)?
            .at(phase)?;
        body_reads += 1;
        require(
            snapshot.state.availability == ItemBodyAvailability::Ready
                && snapshot.state.selected
                && snapshot.state.pending == 0
                && snapshot.structured.is_none(),
            phase,
            "body_not_ready",
        )?;
        require(
            source.document.as_ref() == Some(&snapshot.state.key),
            phase,
            "body_key_changed",
        )?;
        let text = snapshot
            .text
            .as_ref()
            .ok_or_else(|| Failure::check(phase, "body_text_missing"))?;
        let expected =
            read_bounded(&output.join("sources").join(&document.path), MAX_TEXT_BYTES).at(phase)?;
        require(
            expected.len() == document.bytes
                && blake3::hash(&expected).to_hex().as_str() == document.blake3,
            phase,
            "expected_file_hash",
        )?;
        require(
            text.as_bytes() == expected.as_slice()
                && blake3::hash(text.as_bytes()).to_hex().as_str() == document.blake3,
            phase,
            "body_bytes_or_hash",
        )?;
        if let Some(previous) = previous {
            let old = previous
                .get(&document.path)
                .ok_or_else(|| Failure::check(phase, "previous_version_missing"))?;
            if changed_path == Some(document.path.as_str()) {
                require(
                    snapshot.state.head > old.head
                        && snapshot.state.applied_version != old.applied_version,
                    phase,
                    "changed_version_did_not_advance",
                )?;
            } else {
                require(snapshot.state == *old, phase, "unmodified_version_changed")?;
            }
        }
        bytes += text.len() as u64;
        let encoded = serde_json::to_vec(&snapshot.state).at(phase)?;
        version_hash.update(&(encoded.len() as u64).to_le_bytes());
        version_hash.update(&encoded);
        versions.insert(document.path.clone(), snapshot.state);
    }
    emit(
        "verification",
        phase,
        json!({
            "elapsed_ns": elapsed(start), "documents": documents.len(), "verified_body_bytes": bytes,
            "body_reads": body_reads, "body_bytes_equal": true, "body_hashes_equal": true,
            "corpus_blake3": corpus_hash(documents), "version_blake3": version_hash.finalize().to_hex().to_string(),
            "compared_previous_versions": previous.is_some(),
            "excluded_from_publication_timing": true,
        }),
    )?;
    Ok(versions)
}
