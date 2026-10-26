use super::{
    Failure, Result, api, ensure,
    input::{self, Config, TextProof},
    report::Report,
};
use aster_client::{DocumentCatalog, ProjectRef, SourceDTO, SourceStatus};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{
    collections::BTreeSet,
    time::{Duration, Instant},
};
use weft_core::{client::Client, items::*};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RawProof {
    batch_id: String,
    bytes: usize,
    blake3: String,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Frozen {
    #[serde(with = "SourceEvidence")]
    pub source: SourceDTO,
    pub item: Item,
    pub body: ItemBodyState,
    pub raw: Vec<RawProof>,
    pub text: TextProof,
}

// SourceDTO deliberately has no serde implementation in the public client.
// This example's metadata file preserves its exact fields without changing it.
#[derive(Serialize, Deserialize)]
#[serde(remote = "SourceDTO", deny_unknown_fields)]
struct SourceEvidence {
    source_id: String,
    project_id: String,
    source_node_id: String,
    item_id: String,
    title: String,
    relative_path: String,
    status: SourceStatus,
}

pub async fn identify(client: &Client, config: &Config, report: &mut Report) -> Result<String> {
    let identity = report
        .wait("identify", 20, async {
            api(client.peer_identity(config.scope()).await)
        })
        .await?;
    ensure(
        identity.app_id == "aster"
            && identity.workspace_id == config.workspace
            && identity.node_id == config.node
            && !identity.service_generation.is_empty(),
        "external_cloud_identity_mismatch",
    )?;
    report.event(
        "cloud_identity",
        json!({"app": identity.app_id, "workspace": identity.workspace_id,
        "node": identity.node_id, "service_generation": identity.service_generation}),
    )?;
    Ok(identity.service_generation)
}

pub async fn source(
    client: &Client,
    workspace: &str,
    project: &ProjectRef,
) -> Result<Option<SourceDTO>> {
    let catalog = api(DocumentCatalog::new(client.clone(), workspace.into()))?;
    let page = api(catalog
        .sources(project.item_id.clone(), String::new(), 64)
        .await)?;
    ensure(
        page.entries.len() <= 1 && page.next_cursor.is_none(),
        "single_document_catalog_required",
    )?;
    let source = page.entries.into_iter().next();
    if let Some(source) = &source {
        ensure(
            source.relative_path == input::RELATIVE
                && source.project_id == project.project_id
                && source.source_node_id == project.execution_node_id
                && source.status == SourceStatus::Ready,
            "publisher_source_identity_or_status_invalid",
        )?;
    }
    Ok(source)
}

pub async fn wait_source(
    client: &Client,
    workspace: &str,
    project: &ProjectRef,
    report: &mut Report,
) -> Result<SourceDTO> {
    report
        .wait("publisher_catalog", 15, async {
            loop {
                if let Some(source) = source(client, workspace, project).await? {
                    return Ok(source);
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
}

pub async fn freeze(
    client: &Client,
    space: &ItemSpaceKey,
    source: SourceDTO,
    text: &str,
    previous: Option<&Frozen>,
    report: &mut Report,
) -> Result<Frozen> {
    let key = ItemBodyKey {
        space: space.clone(),
        item_id: source.item_id.clone(),
    };
    let snapshot = report
        .wait("publisher_body", 40, async {
            loop {
                let snapshot = api(client.item_body_get(key.clone()).await)?;
                if snapshot.state.availability == ItemBodyAvailability::Ready
                    && snapshot.state.pending == 0
                    && snapshot.state.selected
                    && snapshot.text.as_deref() == Some(text)
                {
                    return Ok(snapshot);
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await?;
    ensure(
        snapshot.state.key == key && snapshot.structured.is_none(),
        "publisher_body_shape_invalid",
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
        "publisher_item_shape_invalid",
    )?;
    let raw = audit_raw(client, &snapshot.state, None, "publisher", report).await?;
    let frozen = Frozen {
        source,
        item,
        body: snapshot.state,
        raw,
        text: TextProof::of(text),
    };
    report.event("frozen", json!({"proof": frozen}))?;
    Ok(frozen)
}

pub async fn wait_organization(
    client: &Client,
    expected: &ItemSpaceState,
    label: &str,
    report: &mut Report,
) -> Result<()> {
    let mut last = None;
    let result = report
        .wait("organization", 40, async {
            loop {
                let state = api(client.item_state(expected.key.clone()).await)?;
                let ready = state.applied_version == expected.applied_version && state.pending == 0;
                last = Some(state.clone());
                if ready {
                    ensure(
                        state.item_count == expected.item_count
                            && state.edge_count == expected.edge_count,
                        "organization_counts_mismatch",
                    )?;
                    return Ok(());
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await;
    let recorded = report.event(
        "organization_observation",
        json!({"node": label, "last_state": last}),
    );
    if result.is_err() {
        report.cleanup_check("organization_observation_report", recorded);
        return result;
    }
    recorded
}

pub async fn wait_body(
    client: &Client,
    frozen: &Frozen,
    label: &str,
    report: &mut Report,
) -> Result<()> {
    let mut last = None;
    let result = report
        .wait("body", 40, async {
            loop {
                let state = api(client.item_body_state(frozen.body.key.clone()).await)?;
                let ready = state.availability == ItemBodyAvailability::Ready
                    && state.pending == 0
                    && state.applied_version == frozen.body.applied_version;
                last = Some(state);
                if ready {
                    return Ok(());
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await;
    let recorded = report.event(
        "body_observation",
        json!({"node": label, "last_state": last}),
    );
    if result.is_err() {
        report.cleanup_check("body_observation_report", recorded);
        return result;
    }
    recorded
}

pub async fn verify_catalog(
    client: &Client,
    project: &ProjectRef,
    organization: &ItemSpaceState,
    frozen: &Frozen,
) -> Result<()> {
    let state = api(client.item_state(organization.key.clone()).await)?;
    ensure(
        state.pending == 0
            && state.applied_version == organization.applied_version
            && state.item_count == organization.item_count
            && state.edge_count == organization.edge_count,
        "replica_organization_mismatch",
    )?;
    let item = api(client
        .item_get(GetItem {
            space: organization.key.clone(),
            item_id: project.item_id.clone(),
        })
        .await)?;
    ensure(
        api(aster_client::project_from_item(&item))?.as_ref() == Some(project),
        "replica_project_mismatch",
    )?;
    let source = source(client, &organization.key.workspace_id, project).await?;
    ensure(
        source.as_ref() == Some(&frozen.source),
        "replica_typed_source_dto_mismatch",
    )?;
    let item = api(client
        .item_get(GetItem {
            space: organization.key.clone(),
            item_id: frozen.source.item_id.clone(),
        })
        .await)?;
    ensure(item == frozen.item, "replica_complete_item_mismatch")?;
    let after = api(client.item_state(organization.key.clone()).await)?;
    ensure(after == state, "organization_changed_during_audit")
}

pub async fn verify_body(
    client: &Client,
    frozen: &Frozen,
    expected: &str,
    label: &str,
    report: &mut Report,
) -> Result<ItemBodyState> {
    frozen.text.verify(expected)?;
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
    ensure(
        text.as_bytes() == expected.as_bytes(),
        "replica_full_bytes_mismatch",
    )?;
    frozen.text.verify(text)?;
    audit_raw(client, &snapshot.state, Some(&frozen.raw), label, report).await?;
    report.event(
        "full_body_verified",
        json!({"node": label, "body": snapshot.state, "text": frozen.text,
        "full_byte_comparison": true, "source_id": frozen.source.source_id,
        "item_id": frozen.source.item_id}),
    )?;
    Ok(snapshot.state)
}

pub async fn transfer(
    client: &Client,
    organization: &ItemSpaceState,
    project: &ProjectRef,
    frozen: &Frozen,
    expected: &str,
    label: &str,
    report: &mut Report,
) -> Result<()> {
    let started = Instant::now();
    wait_organization(client, organization, label, report).await?;
    wait_body(client, frozen, label, report).await?;
    report.timing(&format!("{label}_headers_ready"), started)?;
    let audit = Instant::now();
    verify_catalog(client, project, organization, frozen).await?;
    verify_body(client, frozen, expected, label, report).await?;
    report.timing(
        &format!("{label}_full_bytes_versions_receipts_audit"),
        audit,
    )
}

pub async fn selected(client: &Client, frozen: &Frozen) -> Result<ItemBodyState> {
    let page = api(client
        .item_body_selected(ListItemBodies {
            space: frozen.body.key.space.clone(),
            after: String::new(),
            limit: 2,
        })
        .await)?;
    ensure(
        !page.has_more && page.entries.len() == 1,
        "reader_selection_not_exactly_one",
    )?;
    let state = page
        .entries
        .into_iter()
        .next()
        .ok_or_else(|| Failure::new("reader_selection_missing"))?;
    ensure(
        state.selected && state.key == frozen.body.key,
        "reader_selection_identity_mismatch",
    )?;
    Ok(state)
}

// Adapted from scale_sync's receipt proof. Local sequence is validated within
// each node; only the complete batch-ID/length/digest set crosses node boundaries.
async fn audit_raw(
    client: &Client,
    state: &ItemBodyState,
    expected: Option<&[RawProof]>,
    label: &str,
    report: &mut Report,
) -> Result<Vec<RawProof>> {
    ensure(
        state.head > 0
            && state.head <= MAX_ITEM_BODY_BATCHES as u64
            && state.pending == 0
            && state.availability == ItemBodyAvailability::Ready,
        "raw_audit_requires_bounded_applied_body",
    )?;
    let (mut after, mut proofs, mut ids) = (0, Vec::new(), BTreeSet::new());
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
                && page.entries.iter().map(|b| b.bytes.len()).sum::<usize>()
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
        // Only this receiver's own bytes. Never deliver a missing source batch
        // through the auditing client, even if the transfer has failed.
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
        report.event(
            "durable_duplicate_receipts",
            json!({"node": label, "item_id": state.key.item_id,
            "through": page.through, "receipts": imported.receipts}),
        )?;
        after = page.through;
    }
    proofs.sort_by(|a, b| a.batch_id.cmp(&b.batch_id));
    if let Some(expected) = expected {
        ensure(
            proofs.as_slice() == expected,
            "replica_raw_batch_set_mismatch",
        )?;
    }
    ensure(
        api(client.item_body_state(state.key.clone()).await)? == *state,
        "body_changed_during_receipt_audit",
    )?;
    Ok(proofs)
}
