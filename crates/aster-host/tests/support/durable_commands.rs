use super::*;
use aster_client::{
    durable::DaemonCommands,
    outgoing::{DeliveryState, OutboxEntry, OutgoingStore, PayloadAvailability, Preparation},
};
use std::os::unix::fs::PermissionsExt;
use weft_core::{relay::RelayTarget, service::Owner};

async fn durable_entry(
    client: &DaemonCommands,
    id: &str,
    check: impl Fn(&OutboxEntry) -> bool,
) -> OutboxEntry {
    tokio::time::timeout(WAIT, async {
        let mut watch = client.watch();
        while let Some(snapshot) = watch.next().await {
            let snapshot = snapshot.unwrap();
            assert!(snapshot.failure.is_none(), "{:?}", snapshot.failure);
            if let Some(entry) = client.query(id.into()).await.unwrap()
                && check(&entry)
            {
                return entry;
            }
            assert!(!snapshot.closed);
        }
        panic!("durable runtime closed before expected fact");
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn unix_durable_preparation_recovers_committed_user_item_and_never_replays_unknown() {
    let fixture = execution_fixture("normal");
    let (daemon, ipc) = fixture.start().await;
    let target = RelayTarget {
        app_id: "aster".into(),
        workspace_id: fixture.config.workspace.clone(),
        node_id: daemon.address().node_id,
    };
    let project = ipc
        .register_project(
            "durable-project".into(),
            "Durable project".into(),
            fixture.root.to_str().unwrap().into(),
        )
        .await
        .unwrap();
    let commands = DaemonCommands::open(ipc.clone()).await.unwrap();
    let first = commands
        .prepare(
            "durable-create".into(),
            Preparation::CreateTask {
                title: "Recovery".into(),
                project_id: project.project_id,
                model: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(first.payload, PayloadAvailability::Preparing);
    let created = durable_entry(&commands, "durable-create", |v| {
        v.owner
            .as_ref()
            .is_some_and(|r| r.status == CommandStatus::Completed)
    })
    .await;
    let conversation = created.conversation_id.unwrap();
    ipc.close().await.unwrap();
    daemon.close().await.unwrap();

    let mut child = tokio::process::Command::new(std::env::current_exe().unwrap());
    child
        .args([
            "--ignored",
            "--exact",
            "durable_commands::durable_preparation_crash_child",
            "--nocapture",
        ])
        .env("ASTER_DURABLE_CRASH_ROOT", fixture.directory.path())
        .env("ASTER_DURABLE_CRASH_WORKSPACE", &target.workspace_id)
        .env("ASTER_DURABLE_CRASH_CONVERSATION", &conversation)
        .kill_on_drop(true);
    let status = tokio::time::timeout(WAIT, child.status())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(status.code(), Some(73));
    let checkpoint: serde_json::Value = serde_json::from_slice(
        &fs::read(fixture.directory.path().join("checkpoint.json")).unwrap(),
    )
    .unwrap();
    let original_item = checkpoint["item"].as_str().unwrap();
    let unknown_identity = weft_core::relay::RelayCommand {
        target: target.clone(),
        command_id: "unknown-send".into(),
        digest: serde_json::from_value(checkpoint["digest"].clone()).unwrap(),
    };
    let preparation = Preparation::Send {
        conversation_id: conversation.clone(),
        cause_item_id: None,
        text: "quick".into(),
        document_ids: vec![],
    };

    let daemon = Daemon::open(fixture.config.clone()).await.unwrap();
    assert_eq!(daemon.address().node_id, target.node_id);
    let ipc = fixture.connect(&daemon).await;
    let commands = DaemonCommands::open(ipc.clone()).await.unwrap();
    let sent = durable_entry(&commands, "checkpoint-send", |v| {
        v.owner
            .as_ref()
            .is_some_and(|r| r.status == CommandStatus::Completed)
    })
    .await;
    let replay = commands
        .prepare("checkpoint-send".into(), preparation)
        .await
        .unwrap();
    assert_eq!(replay.identity(), sent.identity());
    assert_eq!(
        replay.owner.as_ref().unwrap().accepted_sequence,
        sent.owner.as_ref().unwrap().accepted_sequence
    );
    let core = Conversations::new(ipc.platform_client(), target.workspace_id.clone()).unwrap();
    let rows = core.turns(&conversation, String::new(), 64).await.unwrap();
    let users: Vec<_> = rows
        .entries
        .iter()
        .filter(|r| r.record.role == TurnRole::User)
        .collect();
    assert_eq!(
        users.len(),
        2,
        "one original input per intent, including the unsent unknown"
    );
    assert_eq!(
        users
            .iter()
            .filter(|r| r.record.key.item_id == original_item)
            .count(),
        1
    );
    let unknown = commands
        .query("unknown-send".into())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(unknown.identity(), Some(unknown_identity));
    assert_eq!(unknown.delivery, DeliveryState::Uncertain);
    assert!(unknown.owner.is_none());
    assert_eq!(
        calls(&fixture, "turn/start"),
        1,
        "only the recoverable unattempted send executes"
    );
    ipc.close().await.unwrap();
    daemon.close().await.unwrap();
}

#[tokio::test]
async fn unix_durable_api_rejects_forwarding_wrong_identity_and_lan_and_drains_views() {
    let mut fixture = execution_fixture("normal");
    let certificate = tls(&mut fixture);
    let (daemon, ipc) = fixture.start().await;
    let commands = DaemonCommands::open(ipc.clone()).await.unwrap();
    let target = commands.target();
    let scope = aster_client::execution::wire::scope(&target).unwrap();
    use aster_client::proto::aster::execution::v1 as pb;
    for (header, value) in [
        ("x-weft-remote", "https://example.invalid"),
        ("x-weft-pair", "private"),
    ] {
        let (transport, config) = ipc.platform_client().connection().unwrap();
        let rpc =
            pb::DurableCommandsClient::new(transport, config.with_default_header(header, value));
        assert_eq!(
            rpc.describe(scope.clone()).await.unwrap_err().code,
            ErrorCode::PermissionDenied
        );
    }
    let (transport, config) = ipc.platform_client().connection().unwrap();
    let rpc = pb::DurableCommandsClient::new(transport, config);
    for wrong in [
        pb::Scope {
            node: "another-node".into(),
            ..scope.clone()
        },
        pb::Scope {
            workspace: "another-workspace".into(),
            ..scope.clone()
        },
    ] {
        assert_eq!(
            rpc.describe(wrong).await.unwrap_err().code,
            ErrorCode::PermissionDenied
        );
    }
    let lan = Client::peer(
        &format!("https://{}", daemon.address().lan.unwrap()),
        &certificate,
        TOKEN,
    )
    .unwrap();
    let (transport, config) = lan.connection().unwrap();
    assert!(
        pb::DurableCommandsClient::new(transport, config)
            .describe(scope)
            .await
            .is_err()
    );
    assert_eq!(
        fs::metadata(&fixture.config.socket)
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
    assert_eq!(
        fs::metadata(fixture.config.socket.parent().unwrap())
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o700
    );

    let view = aster_ui::DaemonActions::open(ipc.clone()).await.unwrap();
    assert!(
        view.snapshot().route.is_none(),
        "Unix does not invent a LAN route"
    );
    let mut closed_view = view.watch();
    closed_view.next().await.unwrap().unwrap();
    view.close().await.unwrap();
    assert!(closed_view.next().await.unwrap().unwrap().closed);
    assert!(closed_view.next().await.is_none());
    assert!(
        commands.query("absent".into()).await.unwrap().is_none(),
        "view close leaves daemon alive"
    );
    let mut watch = commands.watch();
    watch.next().await.unwrap().unwrap();
    let close = daemon.close();
    let observe = async {
        while let Some(value) = watch.next().await {
            if value.unwrap().closed {
                return;
            }
        }
        panic!("daemon must publish durable close before shutting its Unix listener");
    };
    tokio::time::timeout(WAIT, async {
        let (closed, ()) = tokio::join!(close, observe);
        closed.unwrap();
    })
    .await
    .unwrap();
    ipc.close().await.unwrap();
    lan.close().await;
}

#[tokio::test]
#[ignore = "invoked only by the isolated parent recovery contract"]
async fn durable_preparation_crash_child() {
    let root = std::path::PathBuf::from(
        std::env::var_os("ASTER_DURABLE_CRASH_ROOT").expect("isolated crash fixture"),
    );
    let workspace = std::env::var("ASTER_DURABLE_CRASH_WORKSPACE").unwrap();
    let conversation = std::env::var("ASTER_DURABLE_CRASH_CONVERSATION").unwrap();
    // Persist the exact crash checkpoint: intent and User Item committed, but
    // finish_prepare did not run. No test-only queue or mutation hook is used.
    let owner = Owner::open(&format!("sqlite:{}", root.join("node.db").display()))
        .await
        .unwrap();
    let target = RelayTarget {
        app_id: "aster".into(),
        workspace_id: workspace,
        node_id: owner.identity().into(),
    };
    let store = OutgoingStore::open(owner.clone(), target.workspace_id.clone())
        .await
        .unwrap();
    let local = Client::direct(owner.clone());
    let core = Conversations::new(local.clone(), target.workspace_id.clone()).unwrap();
    let preparation = Preparation::Send {
        conversation_id: conversation.clone(),
        cause_item_id: None,
        text: "quick".into(),
        document_ids: vec![],
    };
    store
        .begin_prepare(
            "checkpoint-send".into(),
            target.clone(),
            preparation.clone(),
        )
        .await
        .unwrap();
    let input = core
        .submit_input("checkpoint-send", &conversation, None, "quick".into())
        .await
        .unwrap();
    let original_item = input.turn.snapshot.record.key.item_id;
    assert_eq!(
        store
            .query("checkpoint-send")
            .await
            .unwrap()
            .unwrap()
            .payload,
        PayloadAvailability::Preparing
    );

    // A committed attempt with a lost result is a separate checkpoint. Even a
    // negative owner query after restart must not turn it into an unsent command.
    let unknown = Preparation::Send {
        conversation_id: conversation.clone(),
        cause_item_id: None,
        text: "must never execute".into(),
        document_ids: vec![],
    };
    store
        .begin_prepare("unknown-send".into(), target.clone(), unknown)
        .await
        .unwrap();
    let input = core
        .submit_input(
            "unknown-send",
            &conversation,
            None,
            "must never execute".into(),
        )
        .await
        .unwrap();
    let unknown_envelope = CommandEnvelope::new(
        target.workspace_id.clone(),
        target.node_id.clone(),
        "unknown-send".into(),
        CommandPayload {
            conversation_id: conversation.clone(),
            command: Command::Send {
                input: InputReference {
                    item_id: input.turn.snapshot.record.key.item_id,
                    version: input.turn.snapshot.state.applied_version,
                    text_digest: input.text_digest,
                },
                document_ids: vec![],
            },
        },
    )
    .unwrap();
    let unknown_identity = unknown_envelope.identity.clone();
    store.finish_prepare(unknown_envelope).await.unwrap();
    store.mark_attempt(unknown_identity.clone()).await.unwrap();
    fs::write(
        root.join("checkpoint.json"),
        serde_json::to_vec(&serde_json::json!({
            "item": original_item, "digest": unknown_identity.digest,
        }))
        .unwrap(),
    )
    .unwrap();
    // Abrupt exit after real SQLite acknowledgements. No Codex process exists
    // in this child, and no Owner/Client close or destructor runs here.
    std::process::exit(73);
}
