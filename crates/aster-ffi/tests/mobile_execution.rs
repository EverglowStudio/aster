//! TLS daemon -> real RouteSession -> typed FFI. Only Codex uses the existing protocol fixture.
#![cfg(feature = "native-services")]
#![cfg(all(unix, not(target_os = "ios"), not(target_arch = "wasm32")))]

use aster_client::{DaemonClient, execution::ExecutionClient};
use aster_ffi::*;
use aster_host::{
    Daemon, DaemonConfig, EndpointConfig, ExecutionConfig, LoggingConfig, NetworkAccess,
};
use futures::StreamExt;
use std::{fs, os::unix::fs::PermissionsExt, path::Path, time::Duration};

#[path = "support/daemon_commands.rs"]
mod daemon_commands;

const WORKSPACE: &str = "s16-mobile-live";
const TOKEN: &str = "s16-ffi-tls-contract-01234567890123456789";
const WAIT: Duration = Duration::from_secs(30);

fn private(path: &Path, value: impl AsRef<[u8]>) {
    fs::write(path, value).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
}

fn configuration(root: &Path) -> (DaemonConfig, String) {
    let root = root.canonicalize().unwrap();
    fs::create_dir(root.join("codex-home")).unwrap();
    fs::create_dir(root.join("project")).unwrap();
    let executable = root.join("execution.py");
    private(
        &executable,
        include_str!("../../aster-runtime/tests/fixtures/execution_server.py"),
    );
    fs::set_permissions(&executable, fs::Permissions::from_mode(0o700)).unwrap();
    let rcgen::CertifiedKey { cert, signing_key } =
        rcgen::generate_simple_self_signed(vec!["localhost".into(), "127.0.0.1".into()]).unwrap();
    private(&root.join("certificate"), cert.pem());
    private(&root.join("key"), signing_key.serialize_pem());
    private(&root.join("token"), TOKEN);
    (
        DaemonConfig {
            workspace: WORKSPACE.into(),
            database: root.join("owner.db"),
            socket: root.join("owner.sock"),
            cloud: None,
            lan: Some(EndpointConfig {
                listen: "127.0.0.1:0".parse().unwrap(),
                access: NetworkAccess::Tls {
                    certificate_file: root.join("certificate"),
                    private_key_file: root.join("key"),
                    token_file: root.join("token"),
                },
            }),
            execution: Some(ExecutionConfig {
                executable,
                codex_home: root.join("codex-home"),
                cwd: root.clone(),
                config_overrides: vec![],
                request_timeout_ms: 5_000,
                shutdown_timeout_ms: 3_000,
            }),
            logging: LoggingConfig {
                directory: root.join("logs"),
                filter: "info".into(),
            },
        },
        cert.pem(),
    )
}

async fn completed(actions: &AsterDurableConversationActions, id: &str) -> ChatReceipt {
    tokio::time::timeout(WAIT, async {
        let mut states = actions.watch();
        while let Some(state) = states.next().await {
            assert!(state.unwrap().failure.is_none());
            if let Some(receipt) = actions
                .query(id.into())
                .await
                .unwrap()
                .and_then(|v| v.owner)
            {
                if matches!(receipt.status, ChatCommandStatus::Completed) {
                    return receipt;
                }
                assert!(!matches!(
                    receipt.status,
                    ChatCommandStatus::Failed | ChatCommandStatus::OutcomeUnknown
                ));
            }
        }
        panic!("owner observation ended before completion");
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn tls_live_tokens_are_complete_and_revoked_while_offline_queue_stays_available() {
    let host = tempfile::Builder::new()
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir()
        .unwrap();
    let (config, certificate) = configuration(host.path());
    Daemon::initialize(&config).await.unwrap();
    let daemon = Daemon::open(config.clone()).await.unwrap();
    let address = daemon.address();
    let socket = address.socket.to_str().unwrap().to_owned();
    let ipc = DaemonClient::connect_ipc(&socket, WORKSPACE.into())
        .await
        .unwrap();
    let project = ipc
        .register_project(
            "project".into(),
            "Project".into(),
            host.path()
                .join("project")
                .canonicalize()
                .unwrap()
                .to_str()
                .unwrap()
                .into(),
        )
        .await
        .unwrap();
    let execution = ExecutionClient::connect(
        ipc.platform_client(),
        WORKSPACE.into(),
        address.node_id.clone(),
    )
    .unwrap();

    let mobile = tempfile::tempdir().unwrap();
    let connection = mobile.path().join("connection.json");
    private(&connection, serde_json::to_vec(&serde_json::json!({
        "workspace_id": WORKSPACE,
        "lan": {"node_id": address.node_id, "origin": format!("https://{}", address.lan.unwrap()),
            "trusted_cert_pem": certificate, "bearer_token": TOKEN},
        "cloud": null,
    })).unwrap());
    let library = AsterLibrary::open_mobile(
        format!(
            "sqlite://{}?mode=rwc",
            mobile.path().join("mobile.db").display()
        ),
        WORKSPACE.into(),
        connection.to_str().unwrap().into(),
    )
    .await
    .unwrap();
    let conversations = library.conversations().unwrap();
    let actions = conversations.durable_commands().await.unwrap();
    let mut states = actions.watch();
    let connected = tokio::time::timeout(WAIT, async {
        loop {
            let state = states.next().await.unwrap().unwrap();
            assert!(state.failure.is_none());
            if state.live.is_some() {
                return state;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(connected.route.target_node_id, address.node_id);
    assert_eq!(
        connected.route.connected_node_id.as_ref(),
        Some(&address.node_id)
    );
    assert_eq!(connected.route.route, Some(LibraryRoute::Lan));
    assert!(connected.route.service_generation.is_some());
    assert_eq!(
        connected.live.as_ref().unwrap().route_generation,
        connected.route.generation
    );

    // The mobile view observes commands admitted through the actual Unix durable API.
    let unix =
        AsterConversations::connect_daemon(socket, WORKSPACE.into(), address.node_id.clone())
            .await
            .unwrap();
    let unix_actions = unix.durable_commands().await.unwrap();
    let _create = unix_actions
        .clone()
        .create_task(
            "create".into(),
            "Conversation".into(),
            project.project_id.clone(),
            None,
        )
        .await
        .unwrap();
    let created = completed(&unix_actions, "create").await;
    let conversation = created.conversation_id.unwrap();
    let _question = unix_actions
        .clone()
        .send(
            "question".into(),
            conversation.clone(),
            None,
            "question".into(),
            vec![],
        )
        .await
        .unwrap();
    let observed = tokio::time::timeout(WAIT, async {
        loop {
            let state = states.next().await.unwrap().unwrap();
            assert!(state.failure.is_none());
            if state
                .live
                .as_ref()
                .is_some_and(|live| !live.observation.requests.is_empty())
            {
                return state;
            }
        }
    })
    .await
    .unwrap();
    let live = observed.live.unwrap();
    let owner = execution.observation().await.unwrap();
    assert_eq!(live.route_generation, observed.route.generation);
    assert_eq!(
        live.observation.incarnation_revision,
        owner.incarnation_revision
    );
    assert_eq!(live.observation.generation, owner.generation.to_string());
    assert!(live.observation.state.revision > 0);
    assert!(!live.observation.state.closed);
    assert!(live.observation.state.failure.is_none());
    assert_eq!(live.observation.requests.len(), owner.requests.len());
    let actual = &live.observation.requests[0];
    let expected: ChatPendingRequest = owner.requests[0].clone().into();
    assert_eq!(actual.conversation_id, conversation);
    assert_eq!(actual.token.generation, expected.token.generation);
    assert_eq!(actual.token.thread_id, expected.token.thread_id);
    assert_eq!(actual.token.turn_id, expected.token.turn_id);
    assert_eq!(actual.token.item_id, expected.token.item_id);
    assert_eq!(actual.token.ordinal, expected.token.ordinal);
    match (&actual.token.request_id, &expected.token.request_id) {
        (ChatRequestId::String { value: actual }, ChatRequestId::String { value: expected }) => {
            assert_eq!(actual, expected)
        }
        (ChatRequestId::Integer { value: actual }, ChatRequestId::Integer { value: expected }) => {
            assert_eq!(actual, expected)
        }
        _ => panic!("request identity kind changed across FFI"),
    }
    assert_eq!(actual.responding, expected.responding);
    match &actual.content {
        ChatRequestContent::UserInput { questions, .. } => {
            assert_eq!(questions.len(), 1);
            assert_eq!(questions[0].id, "choice");
            assert!(questions[0].is_secret);
        }
        _ => panic!("the real protocol fixture question lost its typed content"),
    }

    let sibling = conversations.durable_commands().await.unwrap();
    let panel = sibling.panel(address.node_id.clone()).unwrap();
    panel.select(Some(conversation.clone()));
    assert!(panel.can_answer(conversation.clone(), actual.token.clone()));
    let response = || {
        vec![ChatAnswer {
            question_id: "choice".into(),
            answers: vec!["synthetic input".into()],
        }]
    };
    let mut stale = actual.token.clone();
    stale.ordinal += 1;
    assert!(!panel.can_answer(conversation.clone(), stale.clone()));
    assert!(
        !panel
            .respond_input(conversation.clone(), stale, response())
            .unwrap()
    );
    panel.select(Some("other".into()));
    assert!(!panel.can_answer(conversation.clone(), actual.token.clone()));
    assert!(
        !panel
            .respond_input(conversation.clone(), actual.token.clone(), response())
            .unwrap()
    );
    panel.select(Some(conversation.clone()));
    assert!(sibling.page(0, 64).await.unwrap().entries.is_empty());
    actions.close().await.unwrap();
    assert!(actions.snapshot().closed && actions.snapshot().live.is_none());
    assert!(sibling.snapshot().live.is_some());
    drop(states);
    let mut states = sibling.watch();
    assert!(states.next().await.unwrap().unwrap().live.is_some());
    unix.close().await.unwrap();
    ipc.close().await.unwrap();
    tokio::time::timeout(WAIT, daemon.close())
        .await
        .unwrap()
        .unwrap();
    let disconnected = tokio::time::timeout(WAIT, async {
        loop {
            let state = states.next().await.unwrap().unwrap();
            if state.live.is_none() {
                return state;
            }
        }
    })
    .await
    .unwrap();
    assert!(!disconnected.closed);
    assert!(disconnected.failure.is_none());
    assert!(sibling.snapshot().live.is_none());
    // Admission synchronously checks the real route, even if the UI observer
    // has not seen the disconnect yet.
    assert!(
        !panel
            .respond_input(conversation.clone(), actual.token.clone(), response())
            .unwrap()
    );
    assert!(!panel.can_answer(conversation, actual.token.clone()));
    assert!(panel.current().can_prepare);
    assert!(sibling.page(0, 64).await.unwrap().entries.is_empty());
    let queued = sibling
        .create_task(
            "after-loss".into(),
            "Offline task".into(),
            project.project_id,
            None,
        )
        .await
        .unwrap();
    assert_eq!(queued.execution_node_id, address.node_id);
    assert_eq!(queued.payload, ChatPayloadAvailability::Preparing);
    assert!(queued.digest.is_none() && queued.conversation_id.is_none());
    assert!(queued.owner.is_none() && queued.relay.is_none() && queued.withdrawal.is_none());
    tokio::time::timeout(WAIT, library.close())
        .await
        .unwrap()
        .unwrap();
}
