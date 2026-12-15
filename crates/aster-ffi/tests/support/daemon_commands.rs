use super::*;

async fn owner_receipt(
    actions: &AsterDurableConversationActions,
    id: &str,
    expected: ChatCommandStatus,
) -> ChatReceipt {
    tokio::time::timeout(WAIT, async {
        let mut states = actions.watch();
        while let Some(state) = states.next().await {
            let state = state.unwrap();
            assert!(state.failure.is_none());
            let mut after = 0;
            loop {
                let page = actions.receipts(after, 1).await.unwrap();
                assert!(page.entries.len() <= 1);
                if let Some(receipt) = page.entries.into_iter().find(|v| v.command_id == id)
                    && std::mem::discriminant(&receipt.status) == std::mem::discriminant(&expected)
                {
                    if matches!(expected, ChatCommandStatus::Running)
                        && state.live.as_ref().is_none_or(|live| {
                            Some(&live.observation.generation) != receipt.generation.as_ref()
                        })
                    {
                        break;
                    }
                    return receipt;
                }
                if !page.has_more {
                    break;
                }
                assert!(page.through > after);
                after = page.through;
            }
            assert!(!state.closed);
        }
        panic!("owner observation ended before receipt");
    })
    .await
    .unwrap()
}

fn protocol_calls(root: &Path, method: &str) -> Vec<serde_json::Value> {
    fs::read_to_string(root.join("calls.jsonl"))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
        .filter(|value| value["method"] == method)
        .collect()
}

#[tokio::test]
async fn mobile_running_without_daemon_outbox_is_controlled_by_unix_owner_receipt() {
    let host = tempfile::tempdir().unwrap();
    fs::set_permissions(host.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let (config, certificate) = configuration(host.path());
    Daemon::initialize(&config).await.unwrap();
    let daemon = Daemon::open(config.clone()).await.unwrap();
    let address = daemon.address();
    let socket = config.socket.to_str().unwrap().to_owned();
    let ipc = DaemonClient::connect_ipc(&socket, WORKSPACE.into())
        .await
        .unwrap();
    let project = ipc
        .register_project(
            "remote-project".into(),
            "Remote".into(),
            host.path().join("project").to_str().unwrap().into(),
        )
        .await
        .unwrap();
    let mobile = tempfile::tempdir().unwrap();
    let connection = mobile.path().join("connection.json");
    private(&connection, serde_json::to_vec(&serde_json::json!({
        "workspace_id": WORKSPACE,
        "lan": {"node_id": address.node_id, "origin": format!("https://{}", address.lan.unwrap()),
            "trusted_cert_pem": certificate, "bearer_token": TOKEN},
        "cloud": null,
    })).unwrap());
    let phone = AsterLibrary::open_mobile(
        format!(
            "sqlite://{}?mode=rwc",
            mobile.path().join("mobile.db").display()
        ),
        WORKSPACE.into(),
        connection.to_str().unwrap().into(),
    )
    .await
    .unwrap();
    let mobile_view = phone.conversations().unwrap();
    let mobile_actions = mobile_view.durable_commands().await.unwrap();
    mobile_actions
        .create_task(
            "remote-create".into(),
            "Remote task".into(),
            project.project_id,
            None,
        )
        .await
        .unwrap();
    let conversation = completed(&mobile_actions, "remote-create")
        .await
        .conversation_id
        .unwrap();
    mobile_actions
        .send(
            "remote-running".into(),
            conversation.clone(),
            None,
            "hold".into(),
            vec![],
        )
        .await
        .unwrap();

    let control = AsterDaemonControl::connect(socket, WORKSPACE.into())
        .await
        .unwrap();
    let library = control.library();
    let view = library.conversations().unwrap();
    let actions = view.durable_commands().await.unwrap();
    let running = owner_receipt(&actions, "remote-running", ChatCommandStatus::Running).await;
    assert!(actions.page(0, 64).await.unwrap().entries.is_empty());
    assert!(
        actions
            .query("remote-running".into())
            .await
            .unwrap()
            .is_none()
    );
    let target = ChatTurnTarget {
        generation: running.generation.clone().unwrap(),
        thread_id: running.thread_id.clone().unwrap(),
        turn_id: running.turn_id.clone().unwrap(),
    };
    assert_eq!(
        actions.snapshot().live.unwrap().observation.generation,
        target.generation
    );
    let panel = actions.panel(daemon.address().node_id).unwrap();
    panel.select(Some(conversation.clone()));
    let mut updates = panel.states();
    tokio::time::timeout(WAIT, async {
        loop {
            let view = updates.next().await.unwrap().unwrap();
            if view
                .owner_only
                .iter()
                .any(|row| row.command_id == "remote-running" && row.control_target.is_some())
            {
                assert!(view.outbox.is_empty());
                break;
            }
        }
    })
    .await
    .unwrap();
    assert!(panel.can_control(target.clone()));
    let mut other_turn = target.clone();
    other_turn.turn_id.push_str("-retired");
    assert!(!panel.can_control(other_turn.clone()));
    assert!(!panel.interrupt(conversation.clone(), other_turn).unwrap());
    assert!(!panel.interrupt("other".into(), target.clone()).unwrap());
    actions
        .steer(
            "unix-steer".into(),
            conversation.clone(),
            None,
            "supplement".into(),
            target.clone(),
        )
        .await
        .unwrap();
    let steered = completed(&actions, "unix-steer").await;
    assert_eq!(steered.generation.as_ref(), Some(&target.generation));
    assert_eq!(steered.thread_id.as_ref(), Some(&target.thread_id));
    assert_eq!(steered.turn_id.as_ref(), Some(&target.turn_id));
    actions
        .interrupt("unix-stop".into(), conversation, target.clone())
        .await
        .unwrap();
    completed(&actions, "unix-stop").await;
    let cancelled = owner_receipt(&actions, "remote-running", ChatCommandStatus::Cancelled).await;
    panel.refresh().unwrap();
    tokio::time::timeout(WAIT, async {
        loop {
            let view = updates.next().await.unwrap().unwrap();
            if !view.refreshing
                && view.owner_only.iter().any(|row| {
                    row.command_id == "remote-running"
                        && matches!(row.status, ChatCommandStatus::Cancelled)
                })
            {
                break;
            }
        }
    })
    .await
    .unwrap();
    assert!(!panel.can_control(target.clone()));
    assert_eq!(cancelled.generation, Some(target.generation));
    assert_eq!(cancelled.thread_id, Some(target.thread_id.clone()));
    assert_eq!(cancelled.turn_id, Some(target.turn_id));
    assert_eq!(cancelled.accepted_sequence, running.accepted_sequence);
    assert!(
        actions
            .query("remote-running".into())
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(protocol_calls(host.path(), "turn/start").len(), 1);
    for method in ["turn/steer", "turn/interrupt"] {
        let calls = protocol_calls(host.path(), method);
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0]["thread"], target.thread_id);
    }
    view.close().await.unwrap();
    assert!(actions.receipts(0, 1).await.is_err());
    assert!(
        actions
            .reconcile(running.conversation_id.unwrap())
            .await
            .is_err()
    );
    let reopened = library.conversations().unwrap();
    let reopened_actions = reopened.durable_commands().await.unwrap();
    owner_receipt(
        &reopened_actions,
        "remote-running",
        ChatCommandStatus::Cancelled,
    )
    .await;
    assert!(
        reopened_actions
            .query("remote-running".into())
            .await
            .unwrap()
            .is_none()
    );
    library.close().await.unwrap();
    phone.close().await.unwrap();
    ipc.close().await.unwrap();
    daemon.close().await.unwrap();
}

#[tokio::test]
async fn unix_durable_explicit_reconcile_reads_original_thread_without_restarting_turn() {
    for text in ["crash-known", "crash-unknown"] {
        let root = tempfile::tempdir().unwrap();
        fs::set_permissions(root.path(), fs::Permissions::from_mode(0o700)).unwrap();
        let (mut config, _) = configuration(root.path());
        config.lan = None;
        Daemon::initialize(&config).await.unwrap();
        let daemon = Daemon::open(config.clone()).await.unwrap();
        let socket = config.socket.to_str().unwrap().to_owned();
        let ipc = DaemonClient::connect_ipc(&socket, WORKSPACE.into())
            .await
            .unwrap();
        let project = ipc
            .register_project(
                "reconcile-project".into(),
                "Recovery".into(),
                root.path().join("project").to_str().unwrap().into(),
            )
            .await
            .unwrap();
        let control = AsterDaemonControl::connect(socket.clone(), WORKSPACE.into())
            .await
            .unwrap();
        let library = control.library();
        let view = library.conversations().unwrap();
        let actions = view.durable_commands().await.unwrap();
        actions
            .create_task("create".into(), "Recovery".into(), project.project_id, None)
            .await
            .unwrap();
        let conversation = completed(&actions, "create").await.conversation_id.unwrap();
        actions
            .send(
                "crashed-send".into(),
                conversation.clone(),
                None,
                text.into(),
                vec![],
            )
            .await
            .unwrap();
        assert!(
            tokio::time::timeout(WAIT, daemon.wait_stopped())
                .await
                .unwrap()
                .is_err()
        );
        library.close().await.unwrap();
        ipc.close().await.unwrap();
        assert!(
            daemon.close().await.is_err(),
            "retain the actual protocol process failure"
        );
        drop(daemon);

        let daemon = Daemon::open(config).await.unwrap();
        let control = AsterDaemonControl::connect(socket, WORKSPACE.into())
            .await
            .unwrap();
        let library = control.library();
        let view = library.conversations().unwrap();
        let actions = view.durable_commands().await.unwrap();
        let before =
            owner_receipt(&actions, "crashed-send", ChatCommandStatus::OutcomeUnknown).await;
        assert_eq!(before.turn_id.is_some(), text == "crash-known");
        let panel = actions.panel(daemon.address().node_id).unwrap();
        panel.select(Some(conversation.clone()));
        panel.refresh().unwrap();
        let mut updates = panel.states();
        tokio::time::timeout(WAIT, async {
            loop {
                let view = updates.next().await.unwrap().unwrap();
                if !view.refreshing
                    && view
                        .owner_receipts
                        .iter()
                        .any(|r| r.command_id == "crashed-send" && r.needs_reconciliation)
                {
                    assert!(
                        !view
                            .owner_only
                            .iter()
                            .any(|r| r.command_id == "crashed-send")
                    );
                    assert_eq!(
                        view.outbox
                            .iter()
                            .filter(|r| r.command_id == "crashed-send"
                                && r.owner.as_ref().is_some_and(|r| r.needs_reconciliation))
                            .count(),
                        1
                    );
                    break;
                }
            }
        })
        .await
        .unwrap();
        assert!(!panel.reconcile("unrelated".into()).unwrap());
        actions.refresh().unwrap();
        let refreshed =
            owner_receipt(&actions, "crashed-send", ChatCommandStatus::OutcomeUnknown).await;
        assert_eq!(refreshed.accepted_sequence, before.accepted_sequence);
        assert!(protocol_calls(root.path(), "thread/read").is_empty());
        assert!(protocol_calls(root.path(), "thread/resume").is_empty());
        actions.reconcile(conversation).await.unwrap();
        let expected = if text == "crash-known" {
            ChatCommandStatus::Completed
        } else {
            ChatCommandStatus::OutcomeUnknown
        };
        let after = owner_receipt(&actions, "crashed-send", expected).await;
        assert_eq!(after.accepted_sequence, before.accepted_sequence);
        assert_eq!(after.thread_id, before.thread_id);
        assert_eq!(after.turn_id, before.turn_id);
        assert_eq!(protocol_calls(root.path(), "turn/start").len(), 1);
        for method in ["thread/read", "thread/resume"] {
            let calls = protocol_calls(root.path(), method);
            assert_eq!(calls.len(), 1);
            assert_eq!(calls[0]["thread"].as_str(), before.thread_id.as_deref());
        }
        if text == "crash-known" {
            completed(&actions, "crashed-send").await;
        }
        library.close().await.unwrap();
        daemon.close().await.unwrap();
    }
}

#[tokio::test]
async fn daemon_library_uses_durable_actions_without_replica_and_survives_view_close() {
    let directory = tempfile::tempdir().unwrap();
    fs::set_permissions(directory.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let (mut config, _) = configuration(directory.path());
    config.lan = None;
    Daemon::initialize(&config).await.unwrap();
    let daemon = Daemon::open(config.clone()).await.unwrap();
    let socket = config.socket.to_str().unwrap().to_owned();
    let ipc = DaemonClient::connect_ipc(&socket, WORKSPACE.into())
        .await
        .unwrap();
    let project = ipc
        .register_project(
            "ffi-durable-project".into(),
            "FFI durable".into(),
            directory.path().join("project").to_str().unwrap().into(),
        )
        .await
        .unwrap();
    let control = AsterDaemonControl::connect(socket, WORKSPACE.into())
        .await
        .unwrap();
    let library = control.library();
    let view = library.conversations().unwrap();
    assert!(
        view.commands(daemon.address().node_id).await.is_err(),
        "the product exposes only durable preparation"
    );
    let actions = view.durable_commands().await.unwrap();
    assert_eq!(actions.snapshot().route.route, Some(LibraryRoute::Daemon));
    assert_eq!(actions.snapshot().route.candidates, 0);
    actions
        .create_task(
            "ffi-durable-create".into(),
            "FFI task".into(),
            project.project_id,
            None,
        )
        .await
        .unwrap();
    let created = completed(&actions, "ffi-durable-create").await;
    let conversation = created.conversation_id.unwrap();
    actions
        .send(
            "ffi-durable-send".into(),
            conversation,
            None,
            "quick".into(),
            vec![],
        )
        .await
        .unwrap();
    // Closing both the view and its original observation cannot strand a
    // preparation already admitted by the daemon's durable store.
    view.close().await.unwrap();
    assert!(actions.snapshot().closed);
    let reopened = library.conversations().unwrap();
    let actions = reopened.durable_commands().await.unwrap();
    let sent = completed(&actions, "ffi-durable-send").await;
    assert_eq!(sent.command_id, "ffi-durable-send");
    let mut watch = actions.watch();
    watch.next().await.unwrap().unwrap();
    reopened.close().await.unwrap();
    assert!(watch.next().await.unwrap().unwrap().closed);
    assert!(watch.next().await.is_none());
    library.close().await.unwrap();
    ipc.describe().await.unwrap();
    ipc.close().await.unwrap();
    daemon.close().await.unwrap();
    assert!(!directory.path().join("mobile.db").exists());
}
