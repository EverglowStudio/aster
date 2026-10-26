use super::{Failure, Result, WINDOW, api, ensure, input::Document, report::Report, timed};
use aster_client::{DocumentCatalog, ProjectRef, SourceDTO, SourceStatus};
use serde::Serialize;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    time::{Duration, Instant},
};
use weft_core::{client::Client, items::*};

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct RawProof {
    batch_id: String,
    bytes: usize,
    blake3: String,
}

pub struct Frozen {
    pub source: SourceDTO,
    pub item: Item,
    pub body: ItemBodyState,
    pub raw: Vec<RawProof>,
}

// Only observes DTOs returned by the existing wait calls. No task, subscription,
// extra RPC, or retained body/version-vector payload belongs to this observer.
struct WaitDiagnostic<'a> {
    report: &'a mut Report,
    context: Value,
    started: Instant,
    calls_started: u64,
    calls_completed: u64,
    dtos_completed: u64,
    last_dto_ms: Option<f64>,
    last_dto: Option<Value>,
    emitted_dto: Option<Value>,
    emitted_at: Option<Instant>,
    report_error: Option<Failure>,
    finished: bool,
}

impl<'a> WaitDiagnostic<'a> {
    fn new(report: &'a mut Report, context: Value) -> Self {
        let mut diagnostic = Self {
            report,
            context,
            started: Instant::now(),
            calls_started: 0,
            calls_completed: 0,
            dtos_completed: 0,
            last_dto_ms: None,
            last_dto: None,
            emitted_dto: None,
            emitted_at: None,
            report_error: None,
            finished: false,
        };
        diagnostic.emit("entered", None);
        diagnostic
    }

    fn observe(&mut self, dto: Value) {
        self.dtos_completed += 1;
        self.last_dto_ms = Some(self.started.elapsed().as_secs_f64() * 1000.0);
        self.last_dto = Some(dto);
    }

    fn progress(&mut self) {
        // First incomplete DTO immediately; subsequent changed DTOs at most once
        // per second. Entry and terminal records are outside this progress limit.
        if self.last_dto != self.emitted_dto
            && self
                .emitted_at
                .is_none_or(|last| last.elapsed() >= Duration::from_secs(1))
        {
            self.emit("progress", None);
            self.emitted_dto = self.last_dto.clone();
            self.emitted_at = Some(Instant::now());
        }
    }

    fn emit(&mut self, outcome: &str, error_code: Option<&str>) {
        if self.report_error.is_none() {
            self.report_error = self
                .report
                .event(
                    "wait_diagnostic",
                    json!({
                        "context": self.context,
                        "outcome": outcome,
                        "wait_elapsed_ms": self.started.elapsed().as_secs_f64() * 1000.0,
                        "calls_started": self.calls_started,
                        "calls_completed": self.calls_completed,
                        "dtos_completed": self.dtos_completed,
                        "call_in_flight": self.calls_started > self.calls_completed,
                        "last_dto_elapsed_ms": self.last_dto_ms,
                        "last_dto": self.last_dto,
                        "error_code": error_code,
                    }),
                )
                .err();
            if let Some(error) = &self.report_error {
                eprintln!("scale_sync diagnostic report failed: {}", error.code);
            }
        }
    }

    fn finish<T>(mut self, result: Result<T>) -> Result<T> {
        self.finished = true;
        self.emit(
            if result.is_ok() {
                "succeeded"
            } else {
                "failed"
            },
            result.as_ref().err().map(|error| error.code.as_str()),
        );
        // A timeout or business error always wins over diagnostic I/O failure.
        match result {
            Err(error) => Err(error),
            Ok(value) => self.report_error.take().map_or(Ok(value), Err),
        }
    }
}

impl Drop for WaitDiagnostic<'_> {
    fn drop(&mut self) {
        if !self.finished {
            // Outer SIGINT/SIGTERM cancellation drops the wait before cleanup.
            self.emit("cancelled", None);
        }
    }
}

pub fn key(space: &ItemSpaceKey, item_id: &str) -> ItemBodyKey {
    ItemBodyKey {
        space: space.clone(),
        item_id: item_id.into(),
    }
}

pub async fn sources(
    catalog: &DocumentCatalog,
    project: &ProjectRef,
    maximum: usize,
) -> Result<Vec<SourceDTO>> {
    let mut after = String::new();
    let mut cursors = BTreeSet::new();
    let mut rows = Vec::new();
    loop {
        let page = api(catalog.sources(project.item_id.clone(), after, 64).await)?;
        ensure(page.entries.len() <= 64, "catalog_page_exceeded_limit")?;
        rows.extend(page.entries);
        ensure(rows.len() <= maximum, "unexpected_extra_sources")?;
        match page.next_cursor {
            Some(cursor) => {
                ensure(
                    !cursor.is_empty()
                        && cursors.insert(cursor.clone())
                        && cursors.len() <= maximum + 1,
                    "catalog_cursor_did_not_advance",
                )?;
                after = cursor;
            }
            None => return Ok(rows),
        }
    }
}

pub async fn wait_published(
    catalog: &DocumentCatalog,
    project: &ProjectRef,
    count: usize,
    report: &mut Report,
) -> Result<Vec<SourceDTO>> {
    let mut best = 0;
    let mut progress = Instant::now();
    loop {
        let rows = timed(15, sources(catalog, project, count)).await?;
        ensure(
            rows.iter()
                .all(|source| source.status == SourceStatus::Ready),
            "publisher_reported_source_failure",
        )?;
        if rows.len() == count {
            return Ok(rows);
        }
        if rows.len() > best {
            best = rows.len();
            progress = Instant::now();
            report.event(
                "publication_progress",
                json!({"ready_sources": best, "expected": count}),
            )?;
        }
        ensure(
            progress.elapsed() < Duration::from_secs(15),
            "publisher_progress_timeout_15s",
        )?;
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

pub async fn freeze(
    client: &Client,
    space: &ItemSpaceKey,
    document: &Document,
    source: SourceDTO,
    previous: Option<&Frozen>,
    report: &mut Report,
) -> Result<Frozen> {
    let body_key = key(space, &source.item_id);
    let expected = document.contents()?;
    let snapshot = timed(40, async {
        loop {
            let snapshot = api(client.item_body_get(body_key.clone()).await)?;
            if snapshot.state.availability == ItemBodyAvailability::Ready
                && snapshot.state.pending == 0
                && snapshot.state.selected
                && snapshot.text.as_deref() == Some(expected.as_str())
            {
                return Ok(snapshot);
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await?;
    ensure(
        snapshot.structured.is_none(),
        "published_text_has_structured_body",
    )?;
    if let Some(previous) = previous {
        ensure(
            source == previous.source
                && snapshot.state.key == previous.body.key
                && snapshot.state.applied_version != previous.body.applied_version,
            "offline_update_changed_identity_or_did_not_advance_version",
        )?;
    }
    let item = api(client
        .item_get(GetItem {
            space: space.clone(),
            item_id: source.item_id.clone(),
        })
        .await)?;
    ensure(
        item.summary.alive
            && item.summary.kind == ItemContentKind::Text
            && item.body_ref.as_deref() == Some(source.item_id.as_str()),
        "published_item_identity_invalid",
    )?;
    let raw = audit_raw(
        client,
        &snapshot.state,
        None,
        report,
        "daemon_sqlite",
        document.ordinal,
    )
    .await?;
    let frozen = Frozen {
        source,
        item,
        body: snapshot.state,
        raw,
    };
    report.event("source_frozen", json!({"ordinal": document.ordinal, "source_id": frozen.source.source_id, "item_id": frozen.source.item_id, "bytes": document.bytes, "blake3": document.blake3, "corpus_declared_sha256": document.declared_sha256, "body": frozen.body, "raw": frozen.raw}))?;
    Ok(frozen)
}

pub async fn wait_organization(
    client: &Client,
    expected: &ItemSpaceState,
    report: &mut Report,
    node: &str,
) -> Result<ItemSpaceState> {
    let mut diagnostic = WaitDiagnostic::new(
        report,
        json!({"wait": "organization", "node": node,
            "expected_item_count": expected.item_count,
            "expected_edge_count": expected.edge_count,
            "expected_version_elements": expected.applied_version.len()}),
    );
    let (mut max_head, mut max_change_head, mut max_item_count, mut max_edge_count) =
        (0_u64, 0_u64, 0_u64, 0_u64);
    let result = timed(40, async {
        loop {
            diagnostic.calls_started += 1;
            let received = client.item_state(expected.key.clone()).await;
            diagnostic.calls_completed += 1;
            let state = api(received)?;
            max_head = max_head.max(state.head);
            max_change_head = max_change_head.max(state.change_head);
            max_item_count = max_item_count.max(state.item_count);
            max_edge_count = max_edge_count.max(state.edge_count);
            diagnostic.observe(json!({
                "head": state.head, "change_head": state.change_head,
                "item_count": state.item_count, "edge_count": state.edge_count,
                "pending": state.pending,
                "version_elements": state.applied_version.len(),
                "version_equal": state.applied_version == expected.applied_version,
                "max_head": max_head, "max_change_head": max_change_head,
                "max_item_count": max_item_count, "max_edge_count": max_edge_count,
            }));
            if state.applied_version == expected.applied_version && state.pending == 0 {
                ensure(
                    state.item_count == expected.item_count
                        && state.edge_count == expected.edge_count,
                    "organization_counts_mismatch",
                )?;
                return Ok(state);
            }
            diagnostic.progress();
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await;
    diagnostic.finish(result)
}

pub async fn verify_catalog(
    client: &Client,
    project: &ProjectRef,
    state: &ItemSpaceState,
    frozen: &[Frozen],
) -> Result<()> {
    let catalog = api(DocumentCatalog::new(
        client.clone(),
        state.key.workspace_id.clone(),
    ))?;
    let project_item = api(client
        .item_get(GetItem {
            space: state.key.clone(),
            item_id: project.item_id.clone(),
        })
        .await)?;
    ensure(
        api(aster_client::project_from_item(&project_item))?.as_ref() == Some(project),
        "replica_project_identity_mismatch",
    )?;
    let actual = sources(&catalog, project, frozen.len()).await?;
    ensure(
        actual.len() == frozen.len(),
        "replica_catalog_count_mismatch",
    )?;
    let actual: BTreeMap<_, _> = actual
        .into_iter()
        .map(|source| (source.item_id.clone(), source))
        .collect();
    ensure(
        actual.len() == frozen.len(),
        "duplicate_replica_item_identity",
    )?;
    for proof in frozen {
        ensure(
            actual.get(&proof.source.item_id) == Some(&proof.source),
            "replica_source_identity_mismatch",
        )?;
        let item = api(client
            .item_get(GetItem {
                space: state.key.clone(),
                item_id: proof.source.item_id.clone(),
            })
            .await)?;
        ensure(item == proof.item, "replica_item_metadata_mismatch")?;
    }
    let after = api(client.item_state(state.key.clone()).await)?;
    ensure(
        after.applied_version == state.applied_version && after.pending == 0,
        "organization_changed_during_verification",
    )
}

pub async fn wait_body(
    client: &Client,
    frozen: &Frozen,
    report: &mut Report,
    node: &str,
    ordinal: usize,
    total: usize,
) -> Result<ItemBodyState> {
    let mut diagnostic = WaitDiagnostic::new(
        report,
        json!({"wait": "body", "node": node, "ordinal": ordinal, "total": total,
            "expected_version_elements": frozen.body.applied_version.len()}),
    );
    let mut max_head = 0_u64;
    let result = timed(40, async {
        loop {
            diagnostic.calls_started += 1;
            let received = client.item_body_state(frozen.body.key.clone()).await;
            diagnostic.calls_completed += 1;
            let state = api(received)?;
            max_head = max_head.max(state.head);
            diagnostic.observe(json!({
                "availability": state.availability, "selected": state.selected,
                "pending": state.pending, "head": state.head, "max_head": max_head,
                "version_elements": state.applied_version.len(),
                "version_equal": state.applied_version == frozen.body.applied_version,
            }));
            if state.availability == ItemBodyAvailability::Ready
                && state.pending == 0
                && state.applied_version == frozen.body.applied_version
            {
                return Ok(state);
            }
            diagnostic.progress();
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await;
    diagnostic.finish(result)
}

pub async fn verify_body(
    client: &Client,
    document: &Document,
    frozen: &Frozen,
    report: &mut Report,
    node: &str,
) -> Result<()> {
    let snapshot = api(client.item_body_get(frozen.body.key.clone()).await)?;
    ensure(
        snapshot.state.key == frozen.body.key
            && snapshot.state.availability == ItemBodyAvailability::Ready
            && snapshot.state.pending == 0
            && snapshot.state.applied_version == frozen.body.applied_version
            && snapshot.structured.is_none(),
        "replica_body_state_mismatch",
    )?;
    let text = snapshot
        .text
        .as_deref()
        .ok_or_else(|| Failure::new("ready_body_has_no_text"))?;
    let expected = document.contents()?;
    ensure(
        text.as_bytes() == expected.as_bytes()
            && text.len() == document.bytes
            && blake3::hash(text.as_bytes()).to_hex().as_str() == document.blake3,
        "replica_full_bytes_or_hash_mismatch",
    )?;
    let started = Instant::now();
    audit_raw(
        client,
        &snapshot.state,
        Some(&frozen.raw),
        report,
        node,
        document.ordinal,
    )
    .await?;
    report.event("body_verified", json!({"node": node, "ordinal": document.ordinal, "item_id": frozen.source.item_id, "source_id": frozen.source.source_id, "bytes": text.len(), "blake3": document.blake3, "body": snapshot.state, "receipt_audit_ms": started.elapsed().as_secs_f64() * 1000.0}))
}

async fn audit_raw(
    client: &Client,
    state: &ItemBodyState,
    expected: Option<&[RawProof]>,
    report: &mut Report,
    node: &str,
    ordinal: usize,
) -> Result<Vec<RawProof>> {
    ensure(
        state.head > 0 && state.pending == 0 && state.availability == ItemBodyAvailability::Ready,
        "raw_audit_requires_applied_body",
    )?;
    let mut after = 0;
    let mut proofs = Vec::new();
    let mut ids = BTreeSet::new();
    while after < state.head {
        let page = api(client
            .item_body_page(PageItemBody {
                key: state.key.clone(),
                after,
                limit: MAX_ITEM_IMPORT_BATCHES as u32,
            })
            .await)?;
        ensure(
            page.state == *state
                && page.through > after
                && page.through <= state.head
                && !page.entries.is_empty()
                && page.entries.len() <= MAX_ITEM_IMPORT_BATCHES
                && page
                    .entries
                    .iter()
                    .map(|batch| batch.bytes.len())
                    .sum::<usize>()
                    <= MAX_ITEM_BODY_PAGE_BYTES,
            "raw_page_state_cursor_or_budget_mismatch",
        )?;
        let mut through = after;
        for batch in &page.entries {
            ensure(
                batch.key == state.key
                    && batch.schema_version == ITEM_BODY_SCHEMA_VERSION
                    && Some(batch.sequence) == through.checked_add(1)
                    && batch.bytes.len() <= MAX_ITEM_BODY_BATCH_BYTES
                    && ids.insert(batch.batch_id.clone()),
                "raw_batch_identity_sequence_or_budget_mismatch",
            )?;
            let proof = RawProof {
                batch_id: batch.batch_id.clone(),
                bytes: batch.bytes.len(),
                blake3: blake3::hash(&batch.bytes).to_hex().to_string(),
            };
            if let Some(expected) = expected {
                ensure(
                    expected.contains(&proof),
                    "replica_raw_batch_differs_from_source",
                )?;
            }
            proofs.push(proof);
            through = batch.sequence;
        }
        ensure(through == page.through, "raw_page_through_mismatch")?;
        // Only replay bytes just read from THIS node. Never deliver missing bytes
        // from the source via the audit path. Every receipt must be a duplicate.
        let imported = api(client
            .item_body_import_many(ImportItemBody {
                key: state.key.clone(),
                entries: page
                    .entries
                    .iter()
                    .map(|batch| ItemBodyImport {
                        key: batch.key.clone(),
                        schema_version: batch.schema_version,
                        batch_id: batch.batch_id.clone(),
                        bytes: batch.bytes.clone(),
                    })
                    .collect(),
            })
            .await)?;
        ensure(
            imported.state == *state && imported.receipts.len() == page.entries.len(),
            "duplicate_receipt_changed_state_or_cardinality",
        )?;
        for (batch, receipt) in page.entries.iter().zip(&imported.receipts) {
            ensure(
                receipt.duplicate
                    && receipt.durable
                    && receipt.applied
                    && receipt.batch_id == batch.batch_id
                    && receipt.sequence == batch.sequence
                    && receipt.sequence <= state.head,
                "duplicate_durable_receipt_invalid",
            )?;
        }
        report.event("durable_duplicate_receipts", json!({"node": node, "ordinal": ordinal, "item_id": state.key.item_id, "receipts": imported.receipts}))?;
        after = page.through;
    }
    proofs.sort_by(|a, b| a.batch_id.cmp(&b.batch_id));
    if let Some(expected) = expected {
        ensure(
            proofs.as_slice() == expected,
            "replica_raw_batch_set_mismatch",
        )?;
    }
    let final_state = api(client.item_body_state(state.key.clone()).await)?;
    ensure(final_state == *state, "body_changed_during_receipt_audit")?;
    Ok(proofs)
}

pub async fn set_window(
    client: &Client,
    space: &ItemSpaceKey,
    frozen: &[Frozen],
) -> Result<Vec<ItemBodyState>> {
    ensure(frozen.len() <= WINDOW, "consumer_window_exceeded")?;
    let selected = api(client
        .item_body_selected(ListItemBodies {
            space: space.clone(),
            after: String::new(),
            limit: (WINDOW + 1) as u32,
        })
        .await)?;
    ensure(
        !selected.has_more && selected.entries.len() <= WINDOW,
        "preexisting_consumer_selection_unbounded",
    )?;
    for body in selected.entries {
        api(client
            .item_body_select(SelectItemBody {
                key: body.key,
                selected: false,
            })
            .await)?;
    }
    for proof in frozen {
        api(client
            .item_body_select(SelectItemBody {
                key: proof.body.key.clone(),
                selected: true,
            })
            .await)?;
    }
    selected_window(client, space, frozen).await
}

pub async fn selected_window(
    client: &Client,
    space: &ItemSpaceKey,
    frozen: &[Frozen],
) -> Result<Vec<ItemBodyState>> {
    let page = api(client
        .item_body_selected(ListItemBodies {
            space: space.clone(),
            after: String::new(),
            limit: (WINDOW + 1) as u32,
        })
        .await)?;
    let actual: BTreeSet<_> = page.entries.iter().map(|body| body.key.clone()).collect();
    let expected: BTreeSet<_> = frozen.iter().map(|proof| proof.body.key.clone()).collect();
    ensure(
        !page.has_more
            && page.entries.len() <= WINDOW
            && actual == expected
            && actual.len() == page.entries.len()
            && page.entries.iter().all(|body| body.selected),
        "consumer_selection_not_exact_bounded_window",
    )?;
    let heads = api(client
        .item_body_states(ReadItemBodyStates {
            space: space.clone(),
            item_ids: frozen
                .iter()
                .map(|proof| proof.source.item_id.clone())
                .collect(),
        })
        .await)?;
    ensure(
        heads.entries.len() == frozen.len()
            && heads
                .entries
                .iter()
                .zip(frozen)
                .all(|(body, proof)| body.key == proof.body.key && body.selected),
        "bounded_header_order_or_selection_mismatch",
    )?;
    Ok(heads.entries)
}

pub async fn cloud_transfer(
    client: &Client,
    state: &ItemSpaceState,
    project: &ProjectRef,
    documents: &[Document],
    frozen: &[Frozen],
    report: &mut Report,
) -> Result<()> {
    ensure(
        documents.len() == frozen.len(),
        "cloud_document_proof_count_mismatch",
    )?;
    let started = Instant::now();
    let remote_state = wait_organization(client, state, report, "cloud_postgres").await?;
    for (index, proof) in frozen.iter().enumerate() {
        wait_body(
            client,
            proof,
            report,
            "cloud_postgres",
            index + 1,
            frozen.len(),
        )
        .await?;
    }
    report.timing("cloud_catchup_headers_ready", started)?;
    report.event(
        "organization_verified",
        json!({"node": "cloud_postgres", "state": remote_state}),
    )?;
    let audit = Instant::now();
    verify_catalog(client, project, state, frozen).await?;
    for (document, proof) in documents.iter().zip(frozen) {
        verify_body(client, document, proof, report, "cloud_postgres_tls").await?;
    }
    report.timing("cloud_full_bytes_versions_receipts_audit", audit)
}
