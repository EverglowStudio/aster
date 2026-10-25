use super::{
    cli::Args,
    corpus::{self, Document, Prepared},
    owned::Owned,
    report::{
        Context, Failure, Result, elapsed, emit, not_measured, operations_since, require, resources,
    },
    verify::{self, Sources},
};
use aster_core::publisher::{
    EVENT_CAPACITY, MAX_DEPTH, MAX_LIVE_IDENTITIES, MAX_SELECTIONS, MAX_TEXT_BYTES, ProjectRef,
    SCAN_BATCH, SOURCE_PAGE, Selection, SelectionKind, SourceProblem,
};
use serde::Serialize;
use serde_json::json;
use std::{
    fs,
    os::unix::fs::MetadataExt,
    path::Path,
    time::{Duration, Instant},
};
use weft_core::diagnostics;

pub const WORKSPACE: &str = "s17-document-scale";
const MAX_BATCHES: usize = 4_096;
const PHASE_TIMEOUT: Duration = Duration::from_secs(1_200);

#[derive(Default, Serialize)]
struct Batches {
    batches: usize,
    examined_steps: usize,
    published: usize,
    rejected: usize,
    problems: Vec<SourceProblem>,
    max_examined: usize,
    overflow_batches: usize,
    watch_unavailable_batches: usize,
    complete: bool,
}

pub async fn run(args: &Args) -> Result<()> {
    let (output, mut prepared) = corpus::load(&args.output)?;
    let path = output.join("owner.sqlite");
    let path_text = path
        .to_str()
        .filter(|p| !p.chars().any(|c| matches!(c, '?' | '#' | '%')))
        .ok_or_else(|| Failure::check("measure_setup", "sqlite_path"))?;
    let url = format!("sqlite:{path_text}");
    emit(
        "configuration",
        "measure_setup",
        json!({
            "documents": prepared.documents.len(), "cycles": args.cycles,
            "input_manifest_blake3": prepared.input_manifest_blake3,
            "input_corpus_blake3": prepared.corpus_blake3,
            "budgets": {
                "scan_batch_steps": SCAN_BATCH, "source_page": SOURCE_PAGE,
                "watch_event_capacity": EVENT_CAPACITY, "max_text_bytes": MAX_TEXT_BYTES,
                "max_depth": MAX_DEPTH, "max_selections": MAX_SELECTIONS,
                "max_live_identities": MAX_LIVE_IDENTITIES,
                "driver_max_batches_per_phase": MAX_BATCHES,
                "driver_phase_timeout_seconds": PHASE_TIMEOUT.as_secs(),
            },
            "profile": if cfg!(debug_assertions) { "debug_assertions_enabled" } else { "debug_assertions_disabled" },
            "transport": "direct_local_owner", "database": "sqlite",
            "statistics_scope": "one isolated sample; aggregate three fresh outputs externally; no tail latency claim",
            "not_measured": not_measured(),
        }),
    )?;
    let mut owned = Owned::default();
    let result = Box::pin(exercise(
        &mut owned,
        &output,
        &url,
        &mut prepared,
        args.cycles,
    ))
    .await;
    // The first failed operation survives every subsequent close/report failure.
    let cleanup = owned.close("failure_cleanup", None).await;
    match result {
        Err(mut error) => {
            error.attach(cleanup);
            Err(error)
        }
        Ok(()) => cleanup,
    }
}

async fn exercise(
    owned: &mut Owned,
    output: &Path,
    url: &str,
    prepared: &mut Prepared,
    cycles: usize,
) -> Result<()> {
    let start = Instant::now();
    owned.open(url, false, "initial_open", None).await?;
    let node = owned.owner()?.identity().to_owned();
    let db = fs::metadata(output.join("owner.sqlite")).at("initial_open")?;
    let database_identity = (db.dev(), db.ino());
    let project_start = Instant::now();
    let project = owned
        .publisher()?
        .repository()
        .create_project(output.join("sources"), "scale document scale".into())
        .await
        .at("create_project")?;
    emit(
        "phase",
        "create_project",
        json!({ "elapsed_ns": elapsed(project_start) }),
    )?;

    let initial = publish(
        owned,
        &project,
        &prepared.documents,
        None,
        true,
        prepared.documents.len(),
        "initial_publish",
    )
    .await?;
    let selection = owned
        .publisher()?
        .repository()
        .selections()
        .await
        .at("initial_publish")?;
    require(selection.len() == 1, "initial_publish", "selection_count")?;
    let selection = selection
        .into_iter()
        .next()
        .ok_or_else(|| Failure::check("initial_publish", "selection_missing"))?;
    let original_identity_hash = verify::identity_hash(&initial)?;
    let original_versions = verify::bodies(
        owned,
        output,
        &prepared.documents,
        &initial,
        None,
        None,
        "initial_verify",
    )
    .await?;

    // The stationary scan contains no full-body readback or per-document RPC.
    let stationary = publish(
        owned,
        &project,
        &prepared.documents,
        Some(&initial),
        false,
        0,
        "rescan",
    )
    .await?;

    let changed_path = prepared.documents[0].path.clone();
    corpus::replace(output, &mut prepared.documents[0], false)?;
    let updated = publish(
        owned,
        &project,
        &prepared.documents,
        Some(&stationary),
        false,
        1,
        "single_update",
    )
    .await?;
    let updated_versions = verify::bodies(
        owned,
        output,
        &prepared.documents,
        &updated,
        Some(&original_versions),
        Some(&changed_path),
        "single_update_verify",
    )
    .await?;
    owned.close("offline_close", None).await?;

    let offline_index = prepared.documents.len() - 1;
    let offline_path = prepared.documents[offline_index].path.clone();
    corpus::replace(output, &mut prepared.documents[offline_index], true)?;
    let reopen_start = Instant::now();
    owned.open(url, true, "offline_reopen", None).await?;
    same_library(
        owned,
        output,
        &node,
        database_identity,
        &project,
        &selection,
    )
    .await?;
    let caught_up = publish(
        owned,
        &project,
        &prepared.documents,
        Some(&updated),
        false,
        1,
        "offline_catchup",
    )
    .await?;
    emit(
        "phase",
        "offline_reopen_to_caught_up",
        json!({
            "elapsed_ns": elapsed(reopen_start), "includes": "strict reopen, identity checks, reconciliation, catalog checks and phase reporting",
            "strict_same_database": true,
        }),
    )?;
    let final_versions = verify::bodies(
        owned,
        output,
        &prepared.documents,
        &caught_up,
        Some(&updated_versions),
        Some(&offline_path),
        "offline_verify",
    )
    .await?;
    require(
        verify::identity_hash(&caught_up)? == original_identity_hash,
        "offline_verify",
        "identity_digest",
    )?;
    owned.close("caught_up_close", None).await?;

    let lifecycle_start = Instant::now();
    for cycle in 1..=cycles {
        let cycle_start = Instant::now();
        owned.open(url, true, "lifecycle_open", Some(cycle)).await?;
        same_library(
            owned,
            output,
            &node,
            database_identity,
            &project,
            &selection,
        )
        .await?;
        let watch = owned.owner()?.changes();
        watch.borrow().clone().at("lifecycle_read")?;
        // The first repeat verifies every final version after strict reopen. Every
        // later repeat reads the complete largest body while the change watch lives.
        let documents = if cycle == 1 {
            &prepared.documents[..]
        } else {
            &prepared.documents[..1]
        };
        let read_start = Instant::now();
        let verified = verify::bodies(
            owned,
            output,
            documents,
            &caught_up,
            Some(&final_versions),
            None,
            if cycle == 1 {
                "final_reopen_verify"
            } else {
                "lifecycle_read"
            },
        )
        .await?;
        let read_ns = elapsed(read_start);
        drop(watch);
        let open_resources = resources(owned.owner()?);
        owned.close("lifecycle_close", Some(cycle)).await?;
        emit(
            "lifecycle",
            "lifecycle_cycle",
            json!({
                "elapsed_ns": elapsed(cycle_start), "cycle": cycle, "read_ns": read_ns,
                "verified_documents": verified.len(), "strict_same_database": true,
                "owner_change_watch_created_and_dropped": true,
                "open_resources": open_resources, "closed": true,
            }),
        )?;
    }
    let operations = diagnostics::snapshot();
    require(
        operations.iter().all(|operation| operation.in_flight == 0),
        "summary",
        "operation_in_flight",
    )?;
    emit(
        "summary",
        "complete",
        json!({
            "passed": true, "documents": prepared.documents.len(), "cycles": cycles,
            "elapsed_ns": elapsed(start), "lifecycle_elapsed_ns": elapsed(lifecycle_start),
            "elapsed_scope": "measure orchestration including verification and reporting; copy excluded",
            "owner_publisher_close_pairs": cycles + 2,
            "input_manifest_blake3": prepared.input_manifest_blake3,
            "input_corpus_blake3": prepared.corpus_blake3,
            "final_corpus_blake3": corpus::corpus_hash(&prepared.documents),
            "identity_blake3": original_identity_hash,
            "assertions": {
                "all_bodies_equal": true, "all_hashes_equal": true,
                "stable_source_and_item_ids": true, "unmodified_versions_unchanged": true,
                "updated_versions_advanced": true, "final_versions_survive_strict_reopen": true,
                "stationary_rescan_body_edit_attempts_zero": true,
                "scan_batches_within_budget": true, "every_owned_close_succeeded": true,
                "every_closed_owner_resource_check_passed": true,
            },
            "operations_process_total": operations, "not_measured": not_measured(),
        }),
    )
}

async fn same_library(
    owned: &Owned,
    output: &Path,
    node: &str,
    database_identity: (u64, u64),
    project: &ProjectRef,
    selection: &Selection,
) -> Result<()> {
    let metadata = fs::metadata(output.join("owner.sqlite")).at("strict_reopen_identity")?;
    require(
        (metadata.dev(), metadata.ino()) == database_identity && owned.owner()?.identity() == node,
        "strict_reopen_identity",
        "database_identity_changed",
    )?;
    let repository = owned.publisher()?.repository();
    require(
        repository
            .project(&project.project_id)
            .await
            .at("strict_reopen_identity")?
            == *project,
        "strict_reopen_identity",
        "project_identity_changed",
    )?;
    let selections = repository.selections().await.at("strict_reopen_identity")?;
    require(
        selections.as_slice() == std::slice::from_ref(selection),
        "strict_reopen_identity",
        "selection_changed",
    )
}

async fn publish(
    owned: &mut Owned,
    project: &ProjectRef,
    documents: &[Document],
    previous: Option<&Sources>,
    select: bool,
    expected_changed: usize,
    phase: &'static str,
) -> Result<Sources> {
    let before = diagnostics::snapshot();
    let start = Instant::now();
    let mut totals = Batches::default();
    let result = tokio::time::timeout(PHASE_TIMEOUT, async {
        let publisher = owned.publisher_mut()?;
        if select {
            publisher
                .select(
                    &project.project_id,
                    "documents".into(),
                    SelectionKind::Directory,
                )
                .await
                .at(phase)?;
        }
        publisher.request_reconcile();
        for batch in 0..MAX_BATCHES {
            // Dirty/startup next_batch never waits for the periodic timer. Later
            // calls advance bounded reconciliation until this cycle completes.
            let report = if batch == 0 {
                publisher.next_batch().await
            } else {
                publisher.reconcile_batch().await
            }
            .at(phase)?;
            totals.batches += 1;
            totals.examined_steps += report.examined;
            totals.published += report.published;
            totals.rejected += report.rejected;
            totals
                .problems
                .extend(report.problems.iter().map(|(_, problem)| *problem));
            totals.max_examined = totals.max_examined.max(report.examined);
            totals.overflow_batches += usize::from(report.events_overflowed);
            totals.watch_unavailable_batches += usize::from(report.watch_unavailable);
            totals.complete = report.complete;
            require(
                report.examined <= SCAN_BATCH && report.problems.len() <= SCAN_BATCH,
                phase,
                "batch_budget",
            )?;
            require(
                report.rejected == 0 && report.problems.is_empty(),
                phase,
                "source_rejected",
            )?;
            if report.complete {
                return Ok(());
            }
        }
        Err(Failure::check(phase, "batch_limit"))
    })
    .await
    .unwrap_or_else(|_| Err(Failure::check(phase, "phase_timeout")));
    let elapsed_ns = elapsed(start);
    let operations = operations_since(&before).at(phase);
    if let Err(mut error) = result {
        match operations {
            Ok(operations) => error.attach(emit(
                "phase_failed",
                phase,
                json!({ "elapsed_ns": elapsed_ns, "scan": totals, "operations_delta": operations }),
            )),
            Err(observation_error) => error.cleanup.push(observation_error),
        }
        return Err(error);
    }
    let operations = operations?;
    let catalog_start = Instant::now();
    let sources = verify::sources(owned, &project.project_id, documents)
        .await
        .at(phase)?;
    let (changed, unmodified) = verify::changes(previous, &sources, phase)?;
    let catalog_ns = elapsed(catalog_start);
    let edits = operations
        .iter()
        .find(|operation| operation.operation == "item.body.edit")
        .ok_or_else(|| Failure::check(phase, "body_edit_meter_missing"))?;
    require(
        changed == expected_changed
            && unmodified + changed == documents.len()
            && totals.published == changed,
        phase,
        "changed_count",
    )?;
    require(
        edits.started == changed as u64 && edits.succeeded == changed as u64,
        phase,
        "body_edit_count",
    )?;
    require(
        operations.iter().all(|operation| {
            operation.failed == 0 && operation.interrupted == 0 && operation.in_flight == 0
        }),
        phase,
        "operation_failure",
    )?;
    emit(
        "phase",
        phase,
        json!({
            "elapsed_ns": elapsed_ns, "catalog_check_ns": catalog_ns,
            "batches": totals.batches, "changed": changed, "unmodified": unmodified,
            "scan": totals, "operations_delta": operations, "resources": resources(owned.owner()?),
            "identity_blake3": verify::identity_hash(&sources)?,
            "timing_includes": if select { "directory selection and bounded publication through complete" } else { "request_reconcile and bounded publication through complete" },
            "timing_excludes": "file copy/replacement, catalog checks, body verification and reporting",
        }),
    )?;
    Ok(sources)
}
