//! Real daemon/SQLite/Connect/process contracts. Only Codex is a protocol fixture.
#![cfg(all(unix, not(target_os = "ios"), not(target_arch = "wasm32")))]

#[cfg(feature = "postgres")]
#[path = "support/execution_cloud.rs"]
mod cloud;
mod common;
#[path = "support/durable_commands.rs"]
mod durable_commands;
#[path = "../../aster-core/tests/support/mod.rs"]
mod replication;

use aster_client::{DaemonClient, SelectionKind, execution::ExecutionClient};
use aster_core::conversation::{BlockContent, Conversations, TurnContent, TurnRole, TurnStatus};
use aster_host::{Daemon, EndpointConfig, ExecutionConfig, NetworkAccess};
use aster_runtime::command::*;
use common::*;
use futures::StreamExt;
use std::{fs, os::unix::fs::PermissionsExt, path::Path, time::Duration};
use weft_core::{
    ErrorCode, client::Client, items::ItemBodyKey, peer::PeerScope,
    proto::weft::items::v1 as items_pb,
};

const WAIT: Duration = Duration::from_secs(15);
const TOKEN: &str = "s16-execution-contract-01234567890123456789";

fn execution_fixture(mode: &str) -> Fixture {
    let mut fixture = Fixture::new();
    let root = fixture.directory.path();
    let executable = root.join("execution-observer.py");
    write_private(&executable, include_str!("fixtures/execution_observer.py"));
    fs::set_permissions(&executable, fs::Permissions::from_mode(0o700)).unwrap();
    write_private(
        &root.join("execution_protocol.py"),
        include_str!("../../aster-runtime/tests/fixtures/execution_server.py"),
    );
    fs::create_dir(root.join("codex-home")).unwrap();
    fixture.config.execution = Some(ExecutionConfig {
        executable,
        codex_home: root.join("codex-home"),
        cwd: root.canonicalize().unwrap(),
        config_overrides: vec![format!("fixture={mode}")],
        request_timeout_ms: 5_000,
        shutdown_timeout_ms: 3_000,
    });
    fixture
}

fn tls(fixture: &mut Fixture) -> String {
    let rcgen::CertifiedKey { cert, signing_key } =
        rcgen::generate_simple_self_signed(vec!["localhost".into(), "127.0.0.1".into()]).unwrap();
    let root = fixture.directory.path();
    write_private(&root.join("certificate"), cert.pem());
    write_private(&root.join("key"), signing_key.serialize_pem());
    write_private(&root.join("token"), TOKEN);
    fixture.config.lan = Some(EndpointConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        access: NetworkAccess::Tls {
            certificate_file: root.join("certificate"),
            private_key_file: root.join("key"),
            token_file: root.join("token"),
        },
    });
    cert.pem()
}

fn execution(fixture: &Fixture, daemon: &Daemon, client: Client) -> ExecutionClient {
    ExecutionClient::connect(
        client,
        fixture.config.workspace.clone(),
        daemon.address().node_id,
    )
    .unwrap()
}

fn envelope(
    client: &ExecutionClient,
    id: &str,
    conversation: &str,
    command: Command,
) -> CommandEnvelope {
    let target = client.target();
    CommandEnvelope::new(
        target.workspace_id,
        target.node_id,
        id.into(),
        CommandPayload {
            conversation_id: conversation.into(),
            command,
        },
    )
    .unwrap()
}

async fn conversation(
    fixture: &Fixture,
    daemon: &Daemon,
    ipc: &DaemonClient,
) -> (Conversations, String) {
    let project = ipc
        .register_project(
            "project".into(),
            "Execution project".into(),
            fixture.root.to_str().unwrap().into(),
        )
        .await
        .unwrap();
    let conversations =
        Conversations::new(ipc.platform_client(), fixture.config.workspace.clone()).unwrap();
    let conversation = conversations
        .create_conversation(
            "conversation",
            "Conversation".into(),
            project.project_id,
            daemon.address().node_id,
        )
        .await
        .unwrap()
        .conversation;
    (conversations, conversation.item_id)
}

async fn status(client: &ExecutionClient, id: &str, expected: CommandStatus) -> CommandReceipt {
    tokio::time::timeout(WAIT, async {
        let mut changes = client.changes();
        while let Some(state) = changes.next().await {
            let state = state.unwrap();
            assert!(!state.closed && state.failure.is_none());
            if let Some(receipt) = client.query(id.into()).await.unwrap()
                && receipt.status == expected
                && (expected != CommandStatus::Completed || !receipt.publication_pending)
            {
                return receipt;
            }
        }
        panic!("execution watch ended before the expected receipt")
    })
    .await
    .expect("durable execution state did not converge")
}

async fn marker(path: &Path) {
    tokio::time::timeout(WAIT, async {
        while !path.exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("owned subprocess did not reach its lifecycle gate");
}

fn process_gone(path: &Path) {
    let raw = fs::read_to_string(path).unwrap().parse().unwrap();
    let pid = rustix::process::Pid::from_raw(raw).unwrap();
    assert_eq!(
        rustix::process::test_kill_process(pid),
        Err(rustix::io::Errno::SRCH)
    );
}

fn calls(fixture: &Fixture, method: &str) -> usize {
    fs::read_to_string(fixture.directory.path().join("calls.jsonl"))
        .unwrap_or_default()
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
        .filter(|value| value["method"] == method)
        .count()
}

async fn create_task(client: &ExecutionClient, id: &str, conversation: &str) -> CommandReceipt {
    client
        .accept(envelope(
            client,
            id,
            conversation,
            Command::CreateTask { model: None },
        ))
        .await
        .unwrap();
    status(client, id, CommandStatus::Completed).await
}

async fn send(
    conversations: &Conversations,
    client: &ExecutionClient,
    conversation: &str,
    text: &str,
) {
    let input = conversations
        .submit_input("input", conversation, None, text.into())
        .await
        .unwrap();
    client
        .accept(envelope(
            client,
            "send",
            conversation,
            Command::Send {
                input: InputReference {
                    item_id: input.turn.snapshot.record.key.item_id,
                    version: input.turn.snapshot.state.applied_version,
                    text_digest: input.text_digest,
                },
                document_ids: vec![],
            },
        ))
        .await
        .unwrap();
}

#[tokio::test]
async fn configured_unix_and_authenticated_lan_share_owner_receipts_and_streams() {
    let mut fixture = execution_fixture("normal");
    let certificate = tls(&mut fixture);
    fs::write(
        fixture.root.join("selected.md"),
        "Published beside execution",
    )
    .unwrap();
    let (daemon, ipc) = fixture.start().await;
    let local = execution(&fixture, &daemon, ipc.platform_client());
    let address = daemon.address();
    let remote = Client::peer(
        &format!("https://{}", address.lan.unwrap()),
        &certificate,
        TOKEN,
    )
    .unwrap();
    let lan = execution(&fixture, &daemon, remote.clone());
    assert_eq!(
        local.describe().await.unwrap(),
        lan.describe().await.unwrap()
    );
    let peer = remote
        .peer_identity(PeerScope {
            app_id: "aster".into(),
            workspace_id: fixture.config.workspace.clone(),
        })
        .await
        .unwrap();
    assert_eq!(peer.node_id, local.target().node_id);
    let denied = Client::peer(
        &format!("https://{}", address.lan.unwrap()),
        &certificate,
        "wrong-token-012345678901234567890123456789",
    )
    .unwrap();
    assert!(
        execution(&fixture, &daemon, denied.clone())
            .describe()
            .await
            .is_err()
    );
    let wrong_scope = ExecutionClient::connect(
        remote.clone(),
        "wrong-workspace".into(),
        address.node_id.clone(),
    )
    .unwrap();
    assert_eq!(
        wrong_scope.describe().await.unwrap_err().code,
        ErrorCode::PermissionDenied
    );

    let (conversations, id) = conversation(&fixture, &daemon, &ipc).await;
    let mut changes = lan.changes();
    let initial = tokio::time::timeout(WAIT, changes.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(!initial.closed);
    let command = envelope(&local, "create", &id, Command::CreateTask { model: None });
    let first = local.accept(command.clone()).await.unwrap();
    let duplicate = lan.accept(command.clone()).await.unwrap();
    assert_eq!(duplicate.command_id, first.command_id);
    assert_eq!(duplicate.digest, first.digest);
    assert_eq!(duplicate.accepted_sequence, first.accepted_sequence);
    status(&lan, "create", CommandStatus::Completed).await;
    assert_eq!(calls(&fixture, "thread/start"), 1);
    tokio::time::timeout(WAIT, async {
        while changes.next().await.unwrap().unwrap().revision <= initial.revision {}
    })
    .await
    .unwrap();
    let changed = envelope(
        &local,
        "create",
        &id,
        Command::CreateTask {
            model: Some("changed".into()),
        },
    );
    assert_eq!(
        lan.accept(changed).await.unwrap_err().code,
        ErrorCode::Aborted
    );
    send(&conversations, &lan, &id, "quick").await;
    let completed = status(&local, "send", CommandStatus::Completed).await;
    assert_eq!(lan.query("send".into()).await.unwrap().unwrap(), completed);
    let turns = conversations.turns(&id, String::new(), 16).await.unwrap();
    let assistant = turns
        .entries
        .iter()
        .find(|turn| turn.record.role == TurnRole::Assistant)
        .unwrap();
    let snapshot = conversations
        .read_turn(&assistant.record.key.item_id)
        .await
        .unwrap();
    let TurnContent::Ready(body) = snapshot.content else {
        panic!("ready transcript")
    };
    assert_eq!(body.status, TurnStatus::Completed);
    assert_eq!(
        body.entries[0].blocks[0].content,
        BlockContent::Text {
            text: "result🙂".into()
        }
    );
    assert_eq!(calls(&fixture, "turn/start"), 1);

    let project = ipc
        .register_project(
            "project".into(),
            "Execution project".into(),
            fixture.root.to_str().unwrap().into(),
        )
        .await
        .unwrap();
    ipc.select(
        project.project_id,
        "selected.md".into(),
        SelectionKind::File,
    )
    .await
    .unwrap();
    let source = sources(&ipc, &project.item_id, 1).await.remove(0);
    assert_eq!(
        remote
            .item_body_get(ItemBodyKey {
                space: ipc.catalog().space(),
                item_id: source.item_id,
            })
            .await
            .unwrap()
            .text
            .as_deref(),
        Some("Published beside execution")
    );
    let (transport, config) = remote.connection().unwrap();
    let control =
        aster_client::proto::aster::documents::v1::SourceControlClient::new(transport, config);
    assert!(
        control
            .describe(aster_client::proto::aster::documents::v1::Scope {
                workspace: fixture.config.workspace.clone(),
                ..Default::default()
            })
            .await
            .is_err()
    );
    // Retain an actual Watch while shutdown drains the execution and listeners.
    tokio::time::timeout(WAIT, daemon.close())
        .await
        .unwrap()
        .unwrap();
    process_gone(&fixture.directory.path().join("execution.pid"));
    assert!(!address.socket.exists());
    drop(
        tokio::net::TcpListener::bind(address.lan.unwrap())
            .await
            .unwrap(),
    );
    drop(changes);
    denied.close().await;
    remote.close().await;
    ipc.close().await.unwrap();
    let reopened = Daemon::open(fixture.config.clone()).await.unwrap();
    assert_eq!(reopened.address().node_id, address.node_id);
    let ipc = fixture.connect(&reopened).await;
    let again = execution(&fixture, &reopened, ipc.platform_client());
    assert_eq!(
        again.accept(command).await.unwrap().accepted_sequence,
        first.accepted_sequence
    );
    assert_eq!(calls(&fixture, "thread/start"), 1);
    ipc.close().await.unwrap();
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn initialization_never_spawns_and_document_only_unix_lan_have_no_execution() {
    let mut fixture = execution_fixture("normal");
    let certificate = tls(&mut fixture);
    fixture.config.execution.as_mut().unwrap().executable = fixture.directory.path().join("absent");
    Daemon::initialize(&fixture.config).await.unwrap();
    assert!(!fixture.directory.path().join("version.pid").exists());
    assert!(Daemon::open(fixture.config.clone()).await.is_err());
    assert!(!fixture.config.socket.exists());
    fixture.config.execution = None;
    let daemon = Daemon::open(fixture.config.clone()).await.unwrap();
    let ipc = fixture.connect(&daemon).await;
    let remote = Client::peer(
        &format!("https://{}", daemon.address().lan.unwrap()),
        &certificate,
        TOKEN,
    )
    .unwrap();
    for client in [ipc.platform_client(), remote.clone()] {
        assert!(
            execution(&fixture, &daemon, client)
                .describe()
                .await
                .is_err()
        );
    }
    assert!(!fixture.directory.path().join("execution.pid").exists());
    remote.close().await;
    ipc.close().await.unwrap();
    daemon.close().await.unwrap();
}

#[tokio::test]
async fn invalid_execution_and_failed_handshake_release_process_database_and_socket() {
    let fixture = execution_fixture("normal");
    Daemon::initialize(&fixture.config).await.unwrap();
    for invalid in ["relative-home", "zero-timeout", "malformed-initialize"] {
        let mut config = fixture.config.clone();
        let execution = config.execution.as_mut().unwrap();
        match invalid {
            "relative-home" => execution.codex_home = "relative".into(),
            "zero-timeout" => execution.request_timeout_ms = 0,
            _ => write_private(&fixture.directory.path().join("reject-initialize"), b""),
        }
        let error = tokio::time::timeout(WAIT, Daemon::open(config))
            .await
            .unwrap()
            .err()
            .unwrap();
        assert_eq!(
            error.code,
            if invalid == "malformed-initialize" {
                ErrorCode::Unavailable
            } else {
                ErrorCode::InvalidArgument
            }
        );
        assert!(!fixture.config.socket.exists());
        let pid = fixture.directory.path().join("execution.pid");
        if pid.exists() {
            process_gone(&pid);
        }
        let mut document = fixture.config.clone();
        document.execution = None;
        Daemon::open(document).await.unwrap().close().await.unwrap();
    }
    process_gone(&fixture.directory.path().join("version.pid"));
}

#[tokio::test]
async fn dropped_startup_observer_still_owns_initialize_and_reap() {
    let fixture = execution_fixture("normal");
    Daemon::initialize(&fixture.config).await.unwrap();
    let root = fixture.directory.path();
    write_private(&root.join("hold-initialize"), b"");
    let mut opening = Box::pin(Daemon::open(fixture.config.clone()));
    assert!(futures::poll!(opening.as_mut()).is_pending());
    marker(&root.join("execution.pid")).await;
    drop(opening);
    // Startup is still owned, including the exclusive database lease.
    assert!(Daemon::open(fixture.config.clone()).await.is_err());
    write_private(&root.join("release-initialize"), b"");
    tokio::time::timeout(WAIT, async {
        while fixture.config.socket.exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    process_gone(&root.join("execution.pid"));
    let daemon = Daemon::open(fixture.config.clone()).await.unwrap();
    daemon.close().await.unwrap();
}

#[tokio::test]
async fn disconnected_observers_do_not_cancel_accepted_execution() {
    let fixture = execution_fixture("slow-create");
    let (daemon, ipc) = fixture.start().await;
    let client = execution(&fixture, &daemon, ipc.platform_client());
    let (_, id) = conversation(&fixture, &daemon, &ipc).await;
    let command = envelope(&client, "create", &id, Command::CreateTask { model: None });
    let receipt = client.accept(command.clone()).await.unwrap();
    let mut watch = client.changes();
    tokio::time::timeout(WAIT, watch.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    status(&client, "create", CommandStatus::Dispatching).await;
    drop(watch);
    ipc.close().await.unwrap();
    write_private(&fixture.directory.path().join("release-create"), b"");
    let next = fixture.connect(&daemon).await;
    let resumed = execution(&fixture, &daemon, next.platform_client());
    status(&resumed, "create", CommandStatus::Completed).await;
    assert_eq!(
        resumed.accept(command).await.unwrap().accepted_sequence,
        receipt.accepted_sequence
    );
    assert_eq!(calls(&fixture, "thread/start"), 1);
    next.close().await.unwrap();
    daemon.close().await.unwrap();
    process_gone(&fixture.directory.path().join("execution.pid"));
}

#[tokio::test]
async fn dropped_close_waits_for_execution_reap_before_shared_owner_and_lease() {
    let fixture = execution_fixture("normal");
    let (daemon, ipc) = fixture.start().await;
    let client = execution(&fixture, &daemon, ipc.platform_client());
    let (_, id) = conversation(&fixture, &daemon, &ipc).await;
    create_task(&client, "create", &id).await;
    let root = fixture.directory.path();
    write_private(&root.join("hold-exit"), b"");
    let mut close = Box::pin(daemon.close());
    assert!(futures::poll!(close.as_mut()).is_pending());
    drop(close);
    marker(&root.join("execution-exiting")).await;
    let mut completion = Box::pin(daemon.wait_stopped());
    assert!(futures::poll!(completion.as_mut()).is_pending());
    // Execution cleanup still borrows a usable platform Owner and its lock.
    let local =
        Conversations::new(daemon.platform_client(), fixture.config.workspace.clone()).unwrap();
    assert_eq!(local.conversation(&id).await.unwrap().item_id, id);
    assert!(Daemon::open(fixture.config.clone()).await.is_err());
    write_private(&root.join("release-exit"), b"");
    tokio::time::timeout(WAIT, completion)
        .await
        .unwrap()
        .unwrap();
    process_gone(&root.join("execution.pid"));
    assert!(!fixture.config.socket.exists());
    daemon.close().await.unwrap();
    assert!(local.conversation(&id).await.is_err());
    ipc.close().await.unwrap();
    let reopened = Daemon::open(fixture.config.clone()).await.unwrap();
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn rejected_thread_read_or_resume_isolated_to_its_conversation() {
    for mode in ["reject-read", "reject-resume"] {
        let fixture = execution_fixture(mode);
        let (daemon, ipc) = fixture.start().await;
        let client = execution(&fixture, &daemon, ipc.platform_client());
        let (_, id) = conversation(&fixture, &daemon, &ipc).await;
        let original = create_task(&client, "create", &id).await;
        ipc.close().await.unwrap();
        daemon.close().await.unwrap();

        let daemon = Daemon::open(fixture.config.clone()).await.unwrap();
        let ipc = fixture.connect(&daemon).await;
        let client = execution(&fixture, &daemon, ipc.platform_client());
        let conversations =
            Conversations::new(ipc.platform_client(), fixture.config.workspace.clone()).unwrap();
        let error = client.reconcile(id.clone()).await.unwrap_err();
        assert_eq!(error.code, ErrorCode::FailedPrecondition);
        assert!(
            !error
                .message
                .as_deref()
                .is_some_and(|text| text.contains("synthetic refusal"))
        );
        assert_eq!(client.query("create".into()).await.unwrap(), Some(original));

        // An old generation also forces read/resume before a new Send can start.
        send(&conversations, &client, &id, "quick").await;
        let failed = status(&client, "send", CommandStatus::Failed).await;
        assert_eq!(failed.failure, Some(CommandFailure::Rejected));
        assert!(failed.turn_id.is_none());
        let sibling = conversations
            .create_conversation(
                "sibling",
                "Still available".into(),
                conversations.conversation(&id).await.unwrap().project_id,
                daemon.address().node_id,
            )
            .await
            .unwrap()
            .conversation;
        create_task(&client, "create-sibling", &sibling.item_id).await;
        client.reconcile(sibling.item_id).await.unwrap();

        write_private(&fixture.directory.path().join("allow-reconcile"), b"");
        client.reconcile(id).await.unwrap();
        assert_eq!(client.query("send".into()).await.unwrap(), Some(failed));
        assert_eq!(calls(&fixture, "turn/start"), 0);
        ipc.close().await.unwrap();
        daemon.close().await.unwrap();
        process_gone(&fixture.directory.path().join("execution.pid"));
    }
}

#[tokio::test]
async fn rejected_resume_of_running_turn_can_retry_in_the_same_daemon() {
    let fixture = execution_fixture("reject-resume");
    let (daemon, ipc) = fixture.start().await;
    let client = execution(&fixture, &daemon, ipc.platform_client());
    let (conversations, id) = conversation(&fixture, &daemon, &ipc).await;
    create_task(&client, "create", &id).await;
    send(&conversations, &client, &id, "hold").await;
    let original = status(&client, "send", CommandStatus::Running).await;
    ipc.close().await.unwrap();
    daemon.close().await.unwrap();

    let daemon = Daemon::open(fixture.config.clone()).await.unwrap();
    let ipc = fixture.connect(&daemon).await;
    let client = execution(&fixture, &daemon, ipc.platform_client());
    let unknown = status(&client, "send", CommandStatus::OutcomeUnknown).await;
    let generation = client.observation().await.unwrap().generation;
    assert_ne!(original.generation, Some(generation));
    let interrupt = |command| {
        envelope(
            &client,
            command,
            &id,
            Command::Interrupt {
                target: aster_codex::TurnTarget {
                    generation,
                    thread_id: original.thread_id.clone().unwrap(),
                    turn_id: original.turn_id.clone().unwrap(),
                },
            },
        )
    };
    let refusal = client.reconcile(id.clone()).await.unwrap_err();
    assert_eq!(refusal.code, ErrorCode::FailedPrecondition);
    let rejected = client.query("send".into()).await.unwrap().unwrap();
    assert!(rejected.revision > unknown.revision && !rejected.publication_pending);
    assert_eq!(rejected.status, CommandStatus::OutcomeUnknown);
    assert_eq!(rejected.failure, unknown.failure);
    assert_eq!(rejected.generation, original.generation);
    assert_eq!(rejected.turn_id, original.turn_id);
    let stale = client.accept(interrupt("before-resume")).await.unwrap();
    assert_eq!(stale.failure, Some(CommandFailure::StaleControl));

    write_private(&fixture.directory.path().join("allow-reconcile"), b"");
    client.reconcile(id.clone()).await.unwrap();
    let resumed = client.query("send".into()).await.unwrap().unwrap();
    assert_eq!(resumed.status, CommandStatus::Running);
    assert_eq!(resumed.generation, Some(generation));
    assert_eq!(resumed.turn_id, original.turn_id);
    assert!(resumed.failure.is_none());
    client.accept(interrupt("after-resume")).await.unwrap();
    status(&client, "send", CommandStatus::Cancelled).await;
    assert_eq!(calls(&fixture, "turn/start"), 1);
    ipc.close().await.unwrap();
    daemon.close().await.unwrap();
}

#[tokio::test]
async fn wrong_thread_during_reconciliation_still_stops_the_daemon() {
    let fixture = execution_fixture("wrong-thread");
    let (daemon, ipc) = fixture.start().await;
    let client = execution(&fixture, &daemon, ipc.platform_client());
    let (_, id) = conversation(&fixture, &daemon, &ipc).await;
    create_task(&client, "create", &id).await;
    assert!(client.reconcile(id).await.is_err());
    tokio::time::timeout(WAIT, daemon.wait_stopped())
        .await
        .unwrap()
        .unwrap_err();
    process_gone(&fixture.directory.path().join("execution.pid"));
    assert!(!fixture.config.socket.exists());
    ipc.close().await.unwrap();
}

#[tokio::test]
async fn execution_failure_stops_host_and_reopen_keeps_unknown_without_resend() {
    let fixture = execution_fixture("reject-read");
    let (daemon, ipc) = fixture.start().await;
    let client = execution(&fixture, &daemon, ipc.platform_client());
    let (conversations, id) = conversation(&fixture, &daemon, &ipc).await;
    create_task(&client, "create", &id).await;
    send(&conversations, &client, &id, "crash-unknown").await;
    let error = tokio::time::timeout(WAIT, daemon.wait_stopped())
        .await
        .unwrap()
        .unwrap_err();
    for _ in 0..2 {
        let repeated = daemon.close().await.unwrap_err();
        assert_eq!(repeated.code, error.code);
        assert_eq!(repeated.message, error.message);
    }
    process_gone(&fixture.directory.path().join("execution.pid"));
    assert!(!fixture.config.socket.exists());
    ipc.close().await.unwrap();
    let reopened = Daemon::open(fixture.config.clone()).await.unwrap();
    let next = fixture.connect(&reopened).await;
    let next_execution = execution(&fixture, &reopened, next.platform_client());
    let unknown = status(&next_execution, "send", CommandStatus::OutcomeUnknown).await;
    let refused = next_execution.reconcile(id).await.unwrap_err();
    assert_eq!(refused.code, ErrorCode::FailedPrecondition);
    assert_eq!(
        next_execution.query("send".into()).await.unwrap(),
        Some(unknown)
    );
    assert_eq!(calls(&fixture, "turn/start"), 1);
    next.close().await.unwrap();
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn late_remote_input_is_selected_and_fetched_by_existing_authenticated_body_sync() {
    let fixture = execution_fixture("normal");
    let (daemon, ipc) = fixture.start().await;
    let project = ipc
        .register_project(
            "project".into(),
            "Execution project".into(),
            fixture.root.to_str().unwrap().into(),
        )
        .await
        .unwrap();
    let mut source = Fixture::new();
    let certificate = tls(&mut source);
    let (source_daemon, source_ipc) = source.start().await;
    let remote = Conversations::new(
        source_ipc.platform_client(),
        fixture.config.workspace.clone(),
    )
    .unwrap();
    let conversation = remote
        .create_conversation(
            "late-conversation",
            "Late input".into(),
            project.project_id,
            daemon.address().node_id,
        )
        .await
        .unwrap()
        .conversation;
    let input = remote
        .submit_input("late-input", &conversation.item_id, None, "quick".into())
        .await
        .unwrap();
    let key = input.turn.snapshot.record.key.clone();
    let unrelated = remote
        .submit_input(
            "unrelated-input",
            &conversation.item_id,
            None,
            "unrequested".into(),
        )
        .await
        .unwrap()
        .turn
        .snapshot
        .record
        .key;
    let reference = InputReference {
        item_id: key.item_id.clone(),
        version: input.turn.snapshot.state.applied_version.clone(),
        text_digest: input.text_digest,
    };
    // Only organization is admitted initially. There is no manual body import.
    replication::sync_organization(
        &source_ipc.platform_client(),
        &ipc.platform_client(),
        remote.space(),
    )
    .await;
    assert!(
        !ipc.platform_client()
            .item_body_get(key.clone())
            .await
            .unwrap()
            .state
            .selected
    );
    let client = execution(&fixture, &daemon, ipc.platform_client());
    create_task(&client, "create", &conversation.item_id).await;
    client
        .accept(envelope(
            &client,
            "send",
            &conversation.item_id,
            Command::Send {
                input: reference.clone(),
                document_ids: vec![],
            },
        ))
        .await
        .unwrap();
    status(&client, "send", CommandStatus::WaitingForInput).await;
    assert_eq!(calls(&fixture, "turn/start"), 0);
    assert!(
        ipc.platform_client()
            .item_body_get(key.clone())
            .await
            .unwrap()
            .state
            .selected
    );
    daemon
        .platform_client()
        .item_pair(items_pb::PairRequest {
            pairing_id: "late-input".into(),
            scope: Some(items_pb::ItemSpaceKey {
                app_id: "aster".into(),
                workspace_id: fixture.config.workspace.clone(),
                ..Default::default()
            })
            .into(),
            base_url: format!("https://{}", source_daemon.address().lan.unwrap()),
            trusted_cert_pem: certificate,
            bearer_token: TOKEN.into(),
            enabled: true,
            ..Default::default()
        })
        .await
        .unwrap();
    status(&client, "send", CommandStatus::Completed).await;
    assert_eq!(calls(&fixture, "turn/start"), 1);
    assert_eq!(
        ipc.platform_client()
            .item_body_get(key)
            .await
            .unwrap()
            .state
            .applied_version,
        input.turn.snapshot.state.applied_version
    );
    assert!(
        !ipc.platform_client()
            .item_body_get(unrelated)
            .await
            .unwrap()
            .state
            .selected
    );
    for id in ["stale-version", "wrong-digest"] {
        let mut wrong = reference.clone();
        if id == "stale-version" {
            assert!(!wrong.version.is_empty());
            wrong.version.clear();
        } else {
            wrong.text_digest = "0".repeat(64);
        }
        client
            .accept(envelope(
                &client,
                id,
                &conversation.item_id,
                Command::Send {
                    input: wrong,
                    document_ids: vec![],
                },
            ))
            .await
            .unwrap();
        let rejected = status(&client, id, CommandStatus::Failed).await;
        assert_eq!(rejected.failure, Some(CommandFailure::InvalidInput));
    }
    assert_eq!(calls(&fixture, "turn/start"), 1);
    ipc.close().await.unwrap();
    daemon.close().await.unwrap();
    source_ipc.close().await.unwrap();
    source_daemon.close().await.unwrap();
}
