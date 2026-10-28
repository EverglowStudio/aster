mod hosts;
mod input;
mod proof;
mod report;

use aster_client::SelectionKind;
use aster_host::{CloudServer, Daemon};
use futures::StreamExt;
use hosts::{Consumer, Hosts, Settings};
use input::{Args, Corpus};
use report::Report;
use serde::Serialize;
use serde_json::json;
use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    process::ExitCode,
    time::{Duration, Instant},
};
use weft_core::{items::*, peer::RouteError};

const WINDOW: usize = 8;
const CYCLES: usize = 20;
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
async fn timed<T>(seconds: u64, future: impl Future<Output = Result<T>>) -> Result<T> {
    tokio::time::timeout(Duration::from_secs(seconds), future)
        .await
        .map_err(|_| Failure::new(&format!("deadline_{seconds}s")))?
}

pub async fn main() -> ExitCode {
    let args = match Args::parse() {
        Ok(Some(args)) => args,
        Ok(None) => {
            println!("{}", input::HELP);
            return ExitCode::SUCCESS;
        }
        Err(error) => {
            eprintln!("scale_sync 参数错误: {}\n{}", error.code, input::HELP);
            return ExitCode::FAILURE;
        }
    };
    match execute(args).await {
        Ok(()) => {
            println!(
                "scale_sync 完成；证明、分段计时与边界见新目录中的 events.ndjson / summary.json"
            );
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!(
                "scale_sync 失败: {}；保留已写证据，不重试或覆盖",
                error.code
            );
            ExitCode::FAILURE
        }
    }
}

async fn execute(args: Args) -> Result<()> {
    let database = args.database_url()?;
    let input_root = io(std::fs::canonicalize(&args.input))?;
    let parent = args
        .output
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or_else(|| std::path::Path::new("."));
    let parent = io(std::fs::canonicalize(parent))?;
    ensure(
        !parent.starts_with(&input_root),
        "output_must_not_modify_corpus",
    )?;
    // Atomic create refuses existing files, directories and symlinks alike.
    input::private_dir(&args.output)?;
    let output = io(std::fs::canonicalize(&args.output))?;
    let mut report = Report::create(&output)?;
    let mut hosts = Hosts::default();
    let mut settings = None;
    let outcome = async {
        let started = report.begin("provenance")?;
        report.event("provenance", report::provenance()?)?;
        report.timing("provenance", started)?;
        let started = report.begin("input_preparation")?;
        let mut corpus = Corpus::prepare(&args, &output)?;
        report.event("input", corpus.provenance.clone())?;
        report.timing("input_read_validate_copy", started)?;
        let started = report.begin("isolated_storage_initialization")?;
        hosts::require_empty_postgres(&database).await?;
        settings = Some(Settings::prepare(&output, &database)?);
        let settings = settings
            .as_mut()
            .ok_or_else(|| Failure::new("settings_absent"))?;
        api(CloudServer::initialize(&settings.cloud).await)?;
        api(Daemon::initialize(&settings.daemon).await)?;
        settings.initialize_consumer().await?;
        report.timing("fresh_pg_and_sqlite_initialize", started)?;
        scenario(&mut hosts, settings, &mut corpus, &mut report).await
    };
    let mut terminate = io(tokio::signal::unix::signal(
        tokio::signal::unix::SignalKind::terminate(),
    ))?;
    let result = tokio::select! {
        result = outcome => result,
        _ = tokio::signal::ctrl_c() => Err(Failure::new("interrupted_sigint")),
        _ = terminate.recv() => Err(Failure::new("interrupted_sigterm")),
    };
    let failed_phase = report.phase;
    report.phase = "owned_cleanup";
    // Settings (TLS material and socket directory) outlive every close attempt.
    let cleanup = hosts.cleanup(&mut report).await;
    let counters = weft_core::diagnostics::snapshot();
    let complete = result.is_ok() && cleanup.is_ok();
    let summary = json!({"schema_version": 1, "status": if complete { "passed" } else { "failed" }, "documents": args.documents, "cycles_requested": CYCLES, "phase_at_exit": failed_phase, "error": result.as_ref().err(), "cleanup_error": cleanup.as_ref().err(), "operation_counters": counters, "scope": "local native TLS/Connect scale driver; not a deployed cloud or Apple acceptance", "network_bytes": "not_measured", "queue_high_water": "not_measured", "database_handles": "not_measured", "total_tasks": "not_measured", "sqlite_open_contract": "each consumer/daemon open requires separate Store::open_existing validation and explicit close before the unchanged bootstrap host entry; no no-DDL claim for the whole host", "timing_contract": "input/provenance/schema preparation separated; body-header convergence and exact-byte/receipt audits reported separately; SQLite validation/close and bootstrap host open have separate events, while outer open totals include both; host open may overlap owned background replication; same-process reopen is not OS-cache-cold"});
    report.event("result", summary.clone())?;
    input::private_file(
        &output.join("summary.json"),
        &serde_json::to_vec_pretty(&summary)
            .map_err(|_| Failure::new("summary_serialization_failed"))?,
    )?;
    drop(settings);
    result.and(cleanup)
}

async fn scenario(
    hosts: &mut Hosts,
    settings: &mut Settings,
    corpus: &mut Corpus,
    report: &mut Report,
) -> Result<()> {
    let started = report.begin("hosts_open_without_replication")?;
    hosts.cloud = Some(api(CloudServer::open(settings.cloud.clone()).await)?);
    let cloud_id = hosts.cloud()?.node_id();
    hosts.remote = Some(settings.remote(hosts.cloud()?)?);
    let identity = api(hosts.remote()?.peer_identity(settings.scope()).await)?;
    ensure(
        identity.node_id == cloud_id
            && identity.app_id == "aster"
            && identity.workspace_id == settings.daemon.workspace,
        "tls_cloud_identity_mismatch",
    )?;
    hosts.open_daemon(settings, report).await?;
    let daemon_id = hosts.daemon()?.address().node_id;
    ensure(daemon_id != cloud_id, "daemon_and_cloud_share_identity")?;
    report.timing("cloud_and_daemon_open_no_sync", started)?;

    let started = report.begin("publisher_initial")?;
    let root = corpus
        .root
        .to_str()
        .ok_or_else(|| Failure::new("source_root_not_utf8"))?
        .to_owned();
    let project = api(hosts
        .ipc()?
        .register_project("s17-project".into(), "scale corpus".into(), root)
        .await)?;
    ensure(
        project.execution_node_id == daemon_id,
        "project_owner_identity_mismatch",
    )?;
    // A single explicit directory selection preserves the production 256-selection
    // budget while Publisher itself scans the 1,000 files in its usual batches.
    api(hosts
        .ipc()?
        .select(
            project.project_id.clone(),
            "documents".into(),
            SelectionKind::Directory,
        )
        .await)?;
    let catalog = hosts.ipc()?.catalog();
    let rows = proof::wait_published(&catalog, &project, corpus.documents.len(), report).await?;
    report.timing("publisher_catalog_ready_not_ack", started)?;
    let space = catalog.space();
    let mut by_path: BTreeMap<_, _> = rows
        .into_iter()
        .map(|source| (source.relative_path.clone(), source))
        .collect();
    ensure(
        by_path.len() == corpus.documents.len(),
        "duplicate_published_path",
    )?;
    let mut frozen = Vec::new();
    let mut identities = BTreeSet::new();
    for document in &corpus.documents {
        let source = by_path
            .remove(&document.relative)
            .ok_or_else(|| Failure::new("published_source_path_missing"))?;
        ensure(
            identities.insert(source.item_id.clone()),
            "duplicate_published_item_id",
        )?;
        frozen.push(proof::freeze(hosts.local()?, &space, document, source, None, report).await?);
    }
    report.timing("publisher_to_full_bytes_versions_receipts", started)?;
    let mut organization = api(hosts.local()?.item_state(space.clone()).await)?;
    ensure(
        // The publisher also persists projectId/sourceNodeId schema Items.
        organization.pending == 0 && organization.item_count == corpus.documents.len() as u64 + 3,
        "published_organization_count_mismatch",
    )?;
    proof::verify_catalog(hosts.local()?, &project, &organization, &frozen).await?;
    report.event("organization_frozen", json!({"state": organization}))?;

    report.begin("enable_daemon_cloud_route")?;
    hosts.close_daemon(report).await?;
    settings.attach_cloud(hosts.cloud()?);
    let started = Instant::now();
    hosts.open_daemon(settings, report).await?;
    ensure(
        hosts.daemon()?.address().node_id == daemon_id,
        "daemon_reopen_identity_changed",
    )?;
    report.timing("daemon_same_database_reopen_and_route_connected", started)?;
    proof::cloud_transfer(
        hosts.remote()?,
        &organization,
        &project,
        &corpus.documents,
        &frozen,
        report,
    )
    .await?;
    report.timing("daemon_reopen_to_cloud_complete_including_audit", started)?;

    let started = report.begin("consumer_initial_transfer")?;
    hosts.consumer = Some(Consumer::open(settings, hosts.cloud()?, report).await?);
    let consumer_id = hosts.consumer()?.owner.identity().to_owned();
    ensure(
        consumer_id != daemon_id && consumer_id != cloud_id,
        "consumer_is_not_independent",
    )?;
    report.event("nodes", json!({"daemon_sqlite": daemon_id, "cloud_postgres": cloud_id, "consumer_sqlite": consumer_id, "tls_authenticated": true}))?;
    start_consumer_route(hosts, settings).await?;
    proof::wait_organization(
        &hosts.consumer()?.client,
        &organization,
        report,
        "consumer_sqlite",
    )
    .await?;
    proof::verify_catalog(&hosts.consumer()?.client, &project, &organization, &frozen).await?;
    proof::selected_window(&hosts.consumer()?.client, &space, &[]).await?;
    for page in frozen.chunks(MAX_ITEM_BODY_HEADS as usize) {
        let headers = api(hosts
            .consumer()?
            .client
            .item_body_states(ReadItemBodyStates {
                space: space.clone(),
                item_ids: page
                    .iter()
                    .map(|proof| proof.source.item_id.clone())
                    .collect(),
            })
            .await)?;
        ensure(
            headers.entries.len() == page.len()
                && headers.entries.iter().zip(page).all(|(state, proof)| {
                    state.key == proof.body.key
                        && !state.selected
                        && state.availability == ItemBodyAvailability::NotLoaded
                        && state.head == 0
                        && state.applied_version.is_empty()
                }),
            "organization_replication_loaded_unselected_bodies",
        )?;
    }
    report.timing(
        "consumer_open_connect_catalog_no_body_materialization",
        started,
    )?;
    for (window, (documents, proofs)) in corpus
        .documents
        .chunks(WINDOW)
        .zip(frozen.chunks(WINDOW))
        .enumerate()
    {
        let window_started = Instant::now();
        let consumer = hosts.consumer()?;
        proof::set_window(&consumer.client, &space, proofs).await?;
        let activity = api(consumer
            .owner
            .item_body_activity(proofs.iter().map(|proof| proof.body.key.clone()).collect()))?;
        for (index, proof) in proofs.iter().enumerate() {
            proof::wait_body(
                &consumer.client,
                proof,
                report,
                "consumer_sqlite",
                window * WINDOW + index + 1,
                frozen.len(),
            )
            .await?;
        }
        report.event("consumer_window_headers_ready", json!({"window": window, "documents": proofs.len(), "wall_ms": window_started.elapsed().as_secs_f64() * 1000.0, "selected": proof::selected_window(&consumer.client, &space, proofs).await?, "current_route": consumer.route_snapshot()?}))?;
        for (document, proof) in documents.iter().zip(proofs) {
            proof::verify_body(&consumer.client, document, proof, report, "consumer_sqlite")
                .await?;
        }
        report.event("consumer_window_complete", json!({"window": window, "documents": proofs.len(), "wall_ms_including_audit": window_started.elapsed().as_secs_f64() * 1000.0}))?;
        drop(activity);
    }
    report.timing("consumer_initial_complete_including_audit", started)?;

    let backlog = WINDOW.min(frozen.len());
    report.begin("consumer_offline_backlog")?;
    let before = proof::set_window(&hosts.consumer()?.client, &space, &frozen[..backlog]).await?;
    let old_bytes: Vec<_> = corpus.documents[..backlog]
        .iter()
        .map(|doc| (doc.bytes, doc.blake3.clone()))
        .collect();
    hosts
        .close_consumer(report, "before_offline_mutation")
        .await?;
    let offline = Instant::now();
    let started = Instant::now();
    for document in &mut corpus.documents[..backlog] {
        document.offline_update()?;
    }
    report.timing("offline_input_atomic_write", started)?;
    let started = Instant::now();
    for (index, document) in corpus.documents[..backlog].iter().enumerate() {
        let next = proof::freeze(
            hosts.local()?,
            &space,
            document,
            frozen[index].source.clone(),
            Some(&frozen[index]),
            report,
        )
        .await?;
        frozen[index] = next;
    }
    report.timing("offline_changes_publisher_full_proof", started)?;
    organization = api(hosts.local()?.item_state(space.clone()).await)?;
    proof::cloud_transfer(
        hosts.remote()?,
        &organization,
        &project,
        &corpus.documents,
        &frozen,
        report,
    )
    .await?;
    report.timing("consumer_offline_interval_through_cloud_proof", offline)?;

    let started = report.begin("consumer_offline_reopen")?;
    hosts.consumer = Some(Consumer::open(settings, hosts.cloud()?, report).await?);
    ensure(
        hosts.consumer()?.owner.identity() == consumer_id,
        "consumer_reopen_identity_changed",
    )?;
    let stale =
        proof::selected_window(&hosts.consumer()?.client, &space, &frozen[..backlog]).await?;
    ensure(stale == before, "offline_consumer_changed_without_route")?;
    for (index, proof) in frozen[..backlog].iter().enumerate() {
        let snapshot = api(hosts
            .consumer()?
            .client
            .item_body_get(proof.body.key.clone())
            .await)?;
        let text = snapshot
            .text
            .as_deref()
            .ok_or_else(|| Failure::new("offline_persisted_body_missing"))?;
        ensure(
            snapshot.state.applied_version != proof.body.applied_version
                && text.len() == old_bytes[index].0
                && blake3::hash(text.as_bytes()).to_hex().as_str() == old_bytes[index].1,
            "offline_backlog_not_demonstrated",
        )?;
    }
    report.event(
        "offline_persisted_backlog",
        json!({"documents": backlog, "old_headers": stale, "route_started": false}),
    )?;
    report.timing(
        "consumer_reopen_and_stale_local_read_without_route",
        started,
    )?;
    let transfer = Instant::now();
    start_consumer_route(hosts, settings).await?;
    proof::wait_organization(
        &hosts.consumer()?.client,
        &organization,
        report,
        "consumer_sqlite",
    )
    .await?;
    for (index, proof) in frozen[..backlog].iter().enumerate() {
        proof::wait_body(
            &hosts.consumer()?.client,
            proof,
            report,
            "consumer_sqlite",
            index + 1,
            backlog,
        )
        .await?;
    }
    report.timing("offline_backlog_route_connect_to_headers_ready", transfer)?;
    proof::verify_catalog(&hosts.consumer()?.client, &project, &organization, &frozen).await?;
    for (document, proof) in corpus.documents.iter().zip(&frozen) {
        proof::verify_body(
            &hosts.consumer()?.client,
            document,
            proof,
            report,
            "consumer_sqlite_after_backlog",
        )
        .await?;
    }
    report.timing("offline_backlog_to_full_corpus_proof", transfer)?;
    hosts
        .close_consumer(report, "offline_recovery_complete")
        .await?;

    report.begin("same_database_lifecycle")?;
    for cycle in 0..CYCLES {
        let opened = Instant::now();
        hosts.consumer = Some(Consumer::open(settings, hosts.cloud()?, report).await?);
        ensure(
            hosts.consumer()?.owner.identity() == consumer_id,
            "lifecycle_consumer_identity_changed",
        )?;
        start_consumer_route(hosts, settings).await?;
        let consumer = hosts.consumer_mut()?;
        let selected = proof::selected_window(&consumer.client, &space, &frozen[..backlog]).await?;
        ensure(
            selected
                .iter()
                .zip(&frozen[..backlog])
                .all(|(state, proof)| {
                    state.applied_version == proof.body.applied_version
                        && state.availability == ItemBodyAvailability::Ready
                        && state.pending == 0
                }),
            "lifecycle_persisted_selection_or_version_changed",
        )?;
        let index = cycle % backlog;
        consumer.body_watch = Some(
            consumer
                .client
                .item_body_watch(frozen[index].body.key.clone()),
        );
        let watch = consumer
            .body_watch
            .as_mut()
            .ok_or_else(|| Failure::new("lifecycle_watch_absent"))?;
        let snapshot = timed(10, async {
            api(watch
                .next()
                .await
                .ok_or_else(|| Failure::new("lifecycle_watch_ended_early"))?)
        })
        .await?;
        ensure(
            snapshot.state.applied_version == frozen[index].body.applied_version
                && snapshot.text.as_deref() == Some(corpus.documents[index].contents()?.as_str()),
            "lifecycle_watch_not_current",
        )?;
        proof::verify_body(
            &consumer.client,
            &corpus.documents[index],
            &frozen[index],
            report,
            "consumer_lifecycle",
        )
        .await?;
        report.event("lifecycle_read_watch", json!({"cycle": cycle + 1, "ordinal": index, "selected": selected, "current_route": consumer.route_snapshot()?, "client": hosts::stats(&consumer.client.stats), "owner": hosts::stats(&consumer.owner.stats), "open_read_watch_ms": opened.elapsed().as_secs_f64() * 1000.0}))?;
        hosts
            .close_consumer(report, &format!("cycle-{}", cycle + 1))
            .await?;
    }

    report.begin("both_hosts_existing_database_reopen")?;
    hosts.close_daemon(report).await?;
    hosts.close_cloud(report).await?;
    let opened = Instant::now();
    hosts.cloud = Some(api(CloudServer::open(settings.cloud.clone()).await)?);
    ensure(
        hosts.cloud()?.node_id() == cloud_id,
        "cloud_reopen_identity_changed",
    )?;
    hosts.remote = Some(settings.remote(hosts.cloud()?)?);
    let identity = api(hosts.remote()?.peer_identity(settings.scope()).await)?;
    ensure(
        identity.node_id == cloud_id,
        "reopened_cloud_tls_identity_mismatch",
    )?;
    report.timing("cloud_existing_database_open", opened)?;
    // Read while the source daemon is still closed: no route can repair a lost
    // cloud body and turn a persistence failure into an apparent successful read.
    proof::cloud_transfer(
        hosts.remote()?,
        &organization,
        &project,
        &corpus.documents,
        &frozen,
        report,
    )
    .await?;
    settings.daemon.cloud = None;
    let opened = Instant::now();
    hosts.open_daemon(settings, report).await?;
    ensure(
        hosts.daemon()?.address().node_id == daemon_id,
        "final_daemon_identity_changed",
    )?;
    report.timing("daemon_existing_database_open_without_route", opened)?;
    proof::verify_catalog(hosts.local()?, &project, &organization, &frozen).await?;
    for (document, proof) in corpus.documents.iter().zip(&frozen) {
        proof::verify_body(
            hosts.local()?,
            document,
            proof,
            report,
            "daemon_sqlite_reopened",
        )
        .await?;
    }
    hosts.close_daemon(report).await?;
    settings.attach_cloud(hosts.cloud()?);
    let opened = Instant::now();
    hosts.open_daemon(settings, report).await?;
    ensure(
        hosts.daemon()?.address().node_id == daemon_id,
        "final_routed_daemon_identity_changed",
    )?;
    report.timing("daemon_reopen_and_reconnect_new_cloud_listener", opened)?;
    hosts.consumer = Some(Consumer::open(settings, hosts.cloud()?, report).await?);
    ensure(
        hosts.consumer()?.owner.identity() == consumer_id,
        "final_consumer_identity_changed",
    )?;
    start_consumer_route(hosts, settings).await?;
    proof::wait_organization(
        &hosts.consumer()?.client,
        &organization,
        report,
        "consumer_sqlite",
    )
    .await?;
    proof::verify_catalog(&hosts.consumer()?.client, &project, &organization, &frozen).await?;
    report.event("final_current", json!({"selected": proof::selected_window(&hosts.consumer()?.client, &space, &frozen[..backlog]).await?, "route": hosts.consumer()?.route_snapshot()?, "completed_lifecycle_cycles": CYCLES, "operation_counters": weft_core::diagnostics::snapshot()}))?;
    Ok(())
}

async fn start_consumer_route(hosts: &mut Hosts, settings: &Settings) -> Result<()> {
    // Borrow independent fields without moving an owned host out of cleanup.
    let consumer = hosts
        .consumer
        .as_mut()
        .ok_or_else(|| Failure::new("consumer_absent"))?;
    let cloud = hosts
        .cloud
        .as_ref()
        .ok_or_else(|| Failure::new("cloud_absent"))?;
    consumer.start_route(settings, cloud).await
}
