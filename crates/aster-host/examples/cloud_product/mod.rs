mod hosts;
mod input;
mod proof;
mod report;

use aster_client::{ProjectRef, SelectionKind};
use aster_host::Daemon;
use futures::StreamExt;
use hosts::{Hosts, Settings};
use input::{Args, Config, TextProof};
use proof::Frozen;
use report::Report;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{path::Path, process::ExitCode, time::Instant};
use weft_core::{CancellationToken, items::*, peer::RouteError, service::Owner};

const BASE_ASTER: &str = "e22fa115fad585a396acaa6dc24936f1fa297c28";
const FIXED_WEFT: &str = "6396f1f0bce5814fd9e07d1c573b85d3614d76cc";
type Result<T> = std::result::Result<T, Failure>;

#[derive(Debug, Clone, Serialize)]
struct Failure {
    code: String,
}
impl Failure {
    fn new(code: &str) -> Self {
        Self { code: code.into() }
    }
    fn api(error: weft_core::ConnectError) -> Self {
        Self::new(&format!("api_{:?}", error.code))
    }
    fn route(error: RouteError) -> Self {
        Self::new(&format!("route_{error:?}"))
    }
}
fn api<T>(result: std::result::Result<T, weft_core::ConnectError>) -> Result<T> {
    result.map_err(Failure::api)
}
fn io<T>(result: std::io::Result<T>) -> Result<T> {
    result.map_err(|error| Failure::new(&format!("io_{:?}", error.kind())))
}
fn ensure(value: bool, code: &str) -> Result<()> {
    if value {
        Ok(())
    } else {
        Err(Failure::new(code))
    }
}

// Metadata only: no text, raw batch bytes, credentials, or database contents.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Checkpoint {
    schema: u32,
    config_binding: String,
    created_unix_ms: u128,
    publisher_node: String,
    reader_node: String,
    cloud_node: String,
    cloud_generation: String,
    project: ProjectRef,
    organization: ItemSpaceState,
    original_text: TextProof,
    updated: Frozen,
    reader_body: ItemBodyState,
    all_local_owners_closed: bool,
}

pub async fn main() -> ExitCode {
    let args = match Args::parse() {
        Ok(Some(args)) => args,
        Ok(None) => {
            println!("{}", input::HELP);
            return ExitCode::SUCCESS;
        }
        Err(error) => {
            eprintln!("cloud_product 参数错误: {}\n{}", error.code, input::HELP);
            return ExitCode::FAILURE;
        }
    };
    let result = run_with_signals(args).await;
    match result {
        Ok(()) => {
            println!("cloud_product 本段完成；范围和待办见输出中的 summary.json");
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!(
                "cloud_product 失败: {}；保留首错、清理错与现有证据",
                error.code
            );
            ExitCode::FAILURE
        }
    }
}

async fn run_with_signals(args: Args) -> Result<()> {
    let mut interrupt = io(tokio::signal::unix::signal(
        tokio::signal::unix::SignalKind::interrupt(),
    ))?;
    let mut terminate = io(tokio::signal::unix::signal(
        tokio::signal::unix::SignalKind::terminate(),
    ))?;
    let stop = CancellationToken::new();
    let work = execute(args, stop.clone());
    tokio::pin!(work);
    tokio::select! {
        result = &mut work => result,
        _ = interrupt.recv() => { stop.cancel(); work.await },
        _ = terminate.recv() => { stop.cancel(); work.await },
    }
    // A signal asks business waits to stop; it never drops acquisition/cleanup.
}

async fn execute(args: Args, stop: CancellationToken) -> Result<()> {
    let config = Config::load(&args.config)?;
    let reopen = args.control.is_some();
    if reopen {
        input::require_private(&config.output_root, true)?;
    } else {
        input::private_dir(&config.output_root)?;
    }
    let report_directory = config.output_root.join(if reopen {
        format!(
            "verify-reopen-{}-{}",
            report::unix_ms()?,
            std::process::id()
        )
    } else {
        "prepare".into()
    });
    input::private_dir(&report_directory)?;
    let mut report = Report::create(&report_directory, stop)?;
    let mut hosts = Hosts::default();
    let mut settings = None;
    let outcome = async {
        report.begin("provenance")?;
        report.event("provenance", report::provenance()?)?;
        settings = Some(Settings::new(&config)?);
        let settings = settings
            .as_ref()
            .ok_or_else(|| Failure::new("settings_absent"))?;
        match &args.control {
            Some(control) => {
                verify_reopen(&config, settings, control, &mut hosts, &mut report).await?;
                Ok(None)
            }
            None => prepare(&config, settings, &mut hosts, &mut report)
                .await
                .map(Some),
        }
    }
    .await;
    let phase_at_exit = report.phase;
    report.phase = "owned_cleanup";
    hosts.cleanup(&mut report).await;
    // Keep Settings and its socket directory alive until all closes finish.
    drop(settings);
    let outcome = outcome.and_then(|value| {
        ensure(!report.stop.is_cancelled(), "interrupted")?;
        Ok(value)
    });
    let first_error = outcome
        .as_ref()
        .err()
        .filter(|error| error.code != "owned_cleanup_failed")
        .cloned();
    let ready = outcome.is_ok() && report.cleanup_errors.is_empty();
    let finalization = (|| -> Result<()> {
        let mut checkpoint_hash = None;
        if ready
            && let Some(mut checkpoint) = outcome.as_ref().ok().and_then(|v| v.as_ref()).cloned()
        {
            checkpoint.all_local_owners_closed = true;
            checkpoint.created_unix_ms = report::unix_ms()?;
            report.sync()?;
            let bytes =
                report::write_json(&config.output_root.join("checkpoint.json"), &checkpoint)?;
            checkpoint_hash = Some(blake3::hash(&bytes).to_hex().to_string());
        }
        let summary = json!({"schema": 1,
            "status": if ready { if reopen { "passed" } else { "waiting_for_operator" } } else { "failed" },
            "phase_at_exit": phase_at_exit, "first_error": first_error,
            "cleanup_errors": report.cleanup_errors, "checkpoint_blake3": checkpoint_hash,
            "documents": 1, "input_bytes": input::ORIGINAL_BYTES, "lifecycle_cycles": "one reopen proof, not 20 cycles",
            "all_local_owners_close_attempts_awaited": true,
            "operator_wait": "separate process boundary; excluded from every business deadline",
            "remote_service_close": "operator owned; caller cannot acknowledge server/PG termination",
            "scope": "deployed cloud native single-document path only; not full product acceptance",
            "not_measured": ["Apple_UI", "1000_documents", "20_cycles", "network_bytes", "remote_CPU_RSS", "total_tasks", "database_handles", "internal_queue_high_water"]});
        report.event("result", summary.clone())?;
        report::write_json(&report_directory.join("summary.json"), &summary)?;
        report.sync()?;
        println!("cloud_product 报告: {}", report_directory.display());
        if ready && !reopen {
            println!(
                "checkpoint 已落盘，全部本地 owner 已关闭；主正常重启 server/PG 后显式运行 verify-reopen"
            );
        }
        Ok(())
    })();
    // Final report I/O must not replace the first business failure.
    if let Err(error) = &finalization {
        eprintln!("cloud_product 最终证据写入失败: {}", error.code);
    }
    if let Some(error) = first_error {
        return Err(error);
    }
    report.cleanup_ok()?;
    finalization
}

async fn prepare(
    config: &Config,
    settings: &Settings,
    hosts: &mut Hosts,
    report: &mut Report,
) -> Result<Checkpoint> {
    let started = report.begin("input_copy")?;
    let original = input::original(config)?;
    input::prepare_source(config, &original)?;
    input::private_dir(&config.output_root.join("logs"))?;
    report.event("input", json!({"relative": input::RELATIVE, "actual": TextProof::of(&original),
        "corpus_declared_sha256": input::DECLARED_SHA256,
        "sha256_contract": "provided corpus declaration; main independently checks SHA-256; caller uses BLAKE3 and full-byte comparison"}))?;
    report.timing("input_copy", started)?;

    report.begin("external_cloud_identify")?;
    hosts.open_remote(config)?;
    let generation = proof::identify(hosts.remote()?, config, report).await?;
    let space = ItemSpaceKey {
        app_id: "aster".into(),
        workspace_id: config.workspace.clone(),
    };
    let empty = api(hosts.remote()?.item_state(space.clone()).await)?;
    ensure(
        empty.item_count == 0 && empty.edge_count == 0 && empty.pending == 0,
        "external_workspace_must_be_empty_before_first_publication",
    )?;

    let started = report.begin("local_storage_initialize_once")?;
    ensure(
        !settings.daemon.database.exists() && !config.output_root.join("reader.db").exists(),
        "local_database_already_exists",
    )?;
    api(Daemon::initialize(&settings.daemon).await)?;
    api(Owner::migrate(&hosts::sqlite_url(&config.output_root.join("reader.db"))?).await)?;
    report.timing("local_sqlite_initialize", started)?;

    report.begin("publisher_local_only")?;
    hosts
        .open_daemon(settings.daemon.clone(), None, report)
        .await?;
    let publisher_node = hosts.daemon()?.address().node_id;
    ensure(
        publisher_node != config.node,
        "publisher_and_cloud_share_node",
    )?;
    let root = config.output_root.join("sources");
    let root = root
        .to_str()
        .ok_or_else(|| Failure::new("source_root_not_utf8"))?
        .to_owned();
    let published = Instant::now();
    let project = api(hosts
        .ipc()?
        .register_project(
            "s18-cloud-corpus".into(),
            "cloud product deployed cloud corpus".into(),
            root,
        )
        .await)?;
    ensure(
        project.execution_node_id == publisher_node,
        "project_owner_mismatch",
    )?;
    api(hosts
        .ipc()?
        .select(
            project.project_id.clone(),
            "documents".into(),
            SelectionKind::Directory,
        )
        .await)?;
    let source = proof::wait_source(hosts.local()?, &config.workspace, &project, report).await?;
    report.timing("publisher_catalog_ready", published)?;
    let full = Instant::now();
    let initial = proof::freeze(hosts.local()?, &space, source, &original, None, report).await?;
    let initial_organization = organization(hosts.local()?, &space).await?;
    proof::verify_catalog(hosts.local()?, &project, &initial_organization, &initial).await?;
    report.timing("publisher_full_bytes_versions_receipts", full)?;

    report.begin("publisher_to_external_cloud")?;
    hosts.close_daemon(report).await;
    report.cleanup_ok()?;
    hosts
        .open_daemon(settings.with_cloud(config), Some(&generation), report)
        .await?;
    ensure(
        hosts.daemon()?.address().node_id == publisher_node,
        "publisher_reopen_identity_changed",
    )?;
    proof::transfer(
        hosts.remote()?,
        &initial_organization,
        &project,
        &initial,
        &original,
        "cloud_initial",
        report,
    )
    .await?;
    hosts.close_daemon(report).await;
    report.cleanup_ok()?;
    proof::verify_catalog(hosts.remote()?, &project, &initial_organization, &initial).await?;
    proof::verify_body(
        hosts.remote()?,
        &initial,
        &original,
        "cloud_without_publisher",
        report,
    )
    .await?;

    report.begin("independent_reader_initial")?;
    hosts.open_reader(config, report).await?;
    let reader_node = hosts.reader()?.owner.identity().to_owned();
    ensure(
        reader_node != publisher_node && reader_node != config.node,
        "reader_is_not_independent",
    )?;
    report.event(
        "nodes",
        json!({"publisher": publisher_node, "reader": reader_node, "cloud": config.node}),
    )?;
    hosts
        .start_reader_route(config, &generation, report)
        .await?;
    proof::wait_organization(
        &hosts.reader()?.client,
        &initial_organization,
        "reader",
        report,
    )
    .await?;
    proof::verify_catalog(
        &hosts.reader()?.client,
        &project,
        &initial_organization,
        &initial,
    )
    .await?;
    let reader = hosts.reader()?;
    let selected = api(reader
        .client
        .item_body_selected(ListItemBodies {
            space: space.clone(),
            after: String::new(),
            limit: 2,
        })
        .await)?;
    let unloaded = api(reader
        .client
        .item_body_state(initial.body.key.clone())
        .await)?;
    ensure(
        selected.entries.is_empty()
            && !selected.has_more
            && !unloaded.selected
            && unloaded.availability == ItemBodyAvailability::NotLoaded
            && unloaded.head == 0
            && unloaded.pending == 0
            && unloaded.applied_version.is_empty(),
        "organization_loaded_unselected_body",
    )?;
    report.event("reader_initial_not_loaded", json!({"body": unloaded}))?;
    api(reader
        .client
        .item_body_select(SelectItemBody {
            key: initial.body.key.clone(),
            selected: true,
        })
        .await)?;
    let activity = api(reader
        .owner
        .item_body_activity(vec![initial.body.key.clone()]))?;
    proof::transfer(
        &reader.client,
        &initial_organization,
        &project,
        &initial,
        &original,
        "reader_initial",
        report,
    )
    .await?;
    let initial_reader_body = proof::selected(&reader.client, &initial).await?;
    drop(activity);
    observe_reader(hosts, &initial, &original, report).await?;
    hosts.close_reader(report).await;
    report.cleanup_ok()?;

    report.begin("reader_closed_persistent_backlog")?;
    hosts
        .open_daemon(settings.with_cloud(config), Some(&generation), report)
        .await?;
    ensure(
        hosts.daemon()?.address().node_id == publisher_node,
        "publisher_backlog_identity_changed",
    )?;
    let changed = Instant::now();
    let updated_text = input::update_source(config, &original)?;
    report.timing("offline_input_atomic_write", changed)?;
    let source = proof::wait_source(hosts.local()?, &config.workspace, &project, report).await?;
    let updated = proof::freeze(
        hosts.local()?,
        &space,
        source,
        &updated_text,
        Some(&initial),
        report,
    )
    .await?;
    let updated_organization = organization(hosts.local()?, &space).await?;
    proof::verify_catalog(hosts.local()?, &project, &updated_organization, &updated).await?;
    proof::transfer(
        hosts.remote()?,
        &updated_organization,
        &project,
        &updated,
        &updated_text,
        "cloud_updated",
        report,
    )
    .await?;
    hosts.close_daemon(report).await;
    report.cleanup_ok()?;
    proof::verify_body(
        hosts.remote()?,
        &updated,
        &updated_text,
        "cloud_updated_without_publisher",
        report,
    )
    .await?;

    report.begin("reader_same_database_stale_without_route")?;
    hosts.open_reader(config, report).await?;
    ensure(
        hosts.reader()?.owner.identity() == reader_node,
        "reader_reopen_identity_changed",
    )?;
    let stale = proof::selected(&hosts.reader()?.client, &initial).await?;
    ensure(
        stale == initial_reader_body && stale.applied_version != updated.body.applied_version,
        "offline_backlog_not_demonstrated",
    )?;
    proof::verify_catalog(
        &hosts.reader()?.client,
        &project,
        &initial_organization,
        &initial,
    )
    .await?;
    proof::verify_body(
        &hosts.reader()?.client,
        &initial,
        &original,
        "reader_persisted_old_body_no_route",
        report,
    )
    .await?;
    report.event(
        "persistent_backlog",
        json!({"old_body": stale, "route_started": false,
        "publisher_running": false, "physical_outage_claimed": false}),
    )?;

    report.begin("reader_only_cloud_catchup")?;
    let catchup = Instant::now();
    hosts
        .start_reader_route(config, &generation, report)
        .await?;
    let reader = hosts.reader()?;
    let activity = api(reader
        .owner
        .item_body_activity(vec![updated.body.key.clone()]))?;
    proof::transfer(
        &reader.client,
        &updated_organization,
        &project,
        &updated,
        &updated_text,
        "reader_catchup",
        report,
    )
    .await?;
    let reader_body = proof::selected(&reader.client, &updated).await?;
    drop(activity);
    report.timing("reader_route_connect_through_full_audit", catchup)?;
    observe_reader(hosts, &updated, &updated_text, report).await?;
    ensure(
        proof::identify(hosts.remote()?, config, report).await? == generation,
        "cloud_restarted_before_checkpoint",
    )?;
    Ok(Checkpoint {
        schema: 1,
        config_binding: config.binding(),
        created_unix_ms: 0,
        publisher_node,
        reader_node,
        cloud_node: config.node.clone(),
        cloud_generation: generation,
        project,
        organization: updated_organization,
        original_text: TextProof::of(&original),
        updated,
        reader_body,
        all_local_owners_closed: false,
    })
}

async fn verify_reopen(
    config: &Config,
    settings: &Settings,
    control_path: &Path,
    hosts: &mut Hosts,
    report: &mut Report,
) -> Result<()> {
    report.begin("operator_restart_control")?;
    let bytes = input::private_read(
        &config.output_root.join("checkpoint.json"),
        input::MAX_CHECKPOINT,
    )?;
    let checkpoint: Checkpoint =
        serde_json::from_slice(&bytes).map_err(|_| Failure::new("invalid_checkpoint"))?;
    let control = input::Control::read(control_path, &bytes)?;
    let summary: serde_json::Value = serde_json::from_slice(&input::private_read(
        &config.output_root.join("prepare/summary.json"),
        input::MAX_CHECKPOINT,
    )?)
    .map_err(|_| Failure::new("invalid_prepare_summary"))?;
    ensure(
        summary["status"] == "waiting_for_operator"
            && summary["checkpoint_blake3"].as_str() == Some(control.checkpoint_blake3.as_str()),
        "prepare_not_successfully_checkpointed",
    )?;
    ensure(
        checkpoint.schema == 1
            && checkpoint.all_local_owners_closed
            && checkpoint.config_binding == config.binding()
            && checkpoint.cloud_node == config.node,
        "checkpoint_scope_mismatch",
    )?;
    report.event("operator_control", json!({"control": control,
        "assertions_are_operator_supplied": true, "remote_process_exit_receipts": "maintained by main operator",
        "checkpoint_to_verify_ms": report::unix_ms()?.checked_sub(checkpoint.created_unix_ms),
        "operator_wait_excluded_from_business_deadlines": true}))?;
    let original = input::original(config)?;
    checkpoint.original_text.verify(&original)?;
    let updated_text = format!("{original}{}", input::UPDATE);
    checkpoint.updated.text.verify(&updated_text)?;
    ensure(
        input::read_bounded(
            &config.output_root.join("sources").join(input::RELATIVE),
            MAX_ITEM_BODY_BYTES,
        )? == updated_text.as_bytes(),
        "persisted_source_copy_changed",
    )?;

    report.begin("cloud_same_database_reopen_without_any_local_owner")?;
    hosts.open_remote(config)?;
    let generation = proof::identify(hosts.remote()?, config, report).await?;
    ensure(
        generation != checkpoint.cloud_generation,
        "cloud_generation_did_not_change",
    )?;
    // No Publisher, reader Owner, route, or transfer can repair this cloud proof.
    proof::verify_catalog(
        hosts.remote()?,
        &checkpoint.project,
        &checkpoint.organization,
        &checkpoint.updated,
    )
    .await?;
    proof::verify_body(
        hosts.remote()?,
        &checkpoint.updated,
        &updated_text,
        "cloud_restarted_without_publisher",
        report,
    )
    .await?;
    report.event(
        "cloud_same_database_generation",
        json!({"node": config.node,
        "before": checkpoint.cloud_generation, "after": generation}),
    )?;

    report.begin("reader_persisted_current_without_route")?;
    hosts.open_reader(config, report).await?;
    ensure(
        hosts.reader()?.owner.identity() == checkpoint.reader_node,
        "reader_persisted_identity_changed",
    )?;
    ensure(
        proof::selected(&hosts.reader()?.client, &checkpoint.updated).await?
            == checkpoint.reader_body,
        "reader_persisted_selection_or_version_changed",
    )?;
    proof::verify_catalog(
        &hosts.reader()?.client,
        &checkpoint.project,
        &checkpoint.organization,
        &checkpoint.updated,
    )
    .await?;
    proof::verify_body(
        &hosts.reader()?.client,
        &checkpoint.updated,
        &updated_text,
        "reader_reopened_no_route",
        report,
    )
    .await?;
    observe_reader(hosts, &checkpoint.updated, &updated_text, report).await?;
    hosts.close_reader(report).await;
    report.cleanup_ok()?;

    report.begin("publisher_persisted_current_without_route")?;
    hosts
        .open_daemon(settings.daemon.clone(), None, report)
        .await?;
    ensure(
        hosts.daemon()?.address().node_id == checkpoint.publisher_node,
        "publisher_persisted_identity_changed",
    )?;
    proof::verify_catalog(
        hosts.local()?,
        &checkpoint.project,
        &checkpoint.organization,
        &checkpoint.updated,
    )
    .await?;
    proof::verify_body(
        hosts.local()?,
        &checkpoint.updated,
        &updated_text,
        "publisher_reopened_cloud_disabled",
        report,
    )
    .await?;
    Ok(())
}

async fn organization(
    client: &weft_core::client::Client,
    space: &ItemSpaceKey,
) -> Result<ItemSpaceState> {
    let state = api(client.item_state(space.clone()).await)?;
    ensure(
        // One project, one document, and the two publisher query definitions.
        state.pending == 0 && state.item_count == 4,
        "single_project_document_and_source_query_schema_required",
    )?;
    Ok(state)
}

async fn observe_reader(
    hosts: &mut Hosts,
    frozen: &Frozen,
    expected: &str,
    report: &mut Report,
) -> Result<()> {
    let reader = hosts.reader_mut()?;
    ensure(reader.watch.is_none(), "reader_watch_already_owned")?;
    reader.watch = Some(reader.client.item_body_watch(frozen.body.key.clone()));
    let watch = reader
        .watch
        .as_mut()
        .ok_or_else(|| Failure::new("reader_watch_absent"))?;
    let snapshot = report
        .wait("reader_watch", 40, async {
            api(watch
                .next()
                .await
                .ok_or_else(|| Failure::new("reader_watch_ended_early"))?)
        })
        .await?;
    ensure(
        snapshot.state.applied_version == frozen.body.applied_version
            && snapshot.text.as_deref() == Some(expected),
        "reader_watch_not_current",
    )?;
    report.event("reader_watch_current", json!({"body": snapshot.state}))
}
