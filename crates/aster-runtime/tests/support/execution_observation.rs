use super::*;
use aster_client::execution::{ExecutionClient, ReceiptCursor};

#[tokio::test]
async fn receipt_changes_include_later_states_and_every_equal_revision_recovery_row() {
    let fixture = Fixture::new("normal").await;
    let execution = fixture.open().await;
    let handle = execution.handle();
    for (name, id) in [("first", "A-held"), ("second", "a-held")] {
        let conversation = fixture.conversation(name).await;
        fixture
            .task(&handle, &conversation.item_id, &format!("create-{name}"))
            .await;
        fixture
            .send(&handle, &conversation.item_id, id, "hold")
            .await;
        wait_status(&handle, id, CommandStatus::Running).await;
    }
    let before = handle.receipt_changes(None, 64).await.unwrap();
    let incarnation = handle.observation().await.unwrap().incarnation_revision;
    assert!(execution.close().await.unwrap().adapter.reaped);
    let recovered = handle.receipt_changes(before.through, 64).await.unwrap();
    assert_eq!(recovered.entries.len(), 2);
    assert!(
        recovered
            .entries
            .iter()
            .all(|row| row.status == CommandStatus::OutcomeUnknown)
    );
    assert_eq!(recovered.entries[0].revision, recovered.entries[1].revision);
    assert_eq!(recovered.entries[0].command_id, "A-held");
    let first = handle
        .receipt_changes(
            Some(ReceiptCursor {
                revision: recovered.entries[0].revision - 1,
                command_id: "z".into(),
            }),
            1,
        )
        .await
        .unwrap();
    assert!(first.has_more);
    let second = handle.receipt_changes(first.through, 1).await.unwrap();
    assert_eq!(second.entries[0].command_id, "a-held");
    assert!(!second.has_more);
    let final_state = handle.observation().await.unwrap();
    assert!(final_state.state.closed);
    assert!(final_state.requests.is_empty());
    assert_eq!(final_state.incarnation_revision, incarnation);
    let restarted = fixture.open().await;
    let current = restarted.handle().observation().await.unwrap();
    assert!(current.incarnation_revision > final_state.incarnation_revision);
    assert_ne!(current.generation, final_state.generation);
    assert_eq!(
        fixture.count("turn/start"),
        2,
        "recovery must not resend external work"
    );
    assert!(restarted.close().await.unwrap().adapter.reaped);
    fixture.owner.close().await.unwrap();
}

#[tokio::test]
async fn actual_connect_observation_includes_responding_and_terminal_after_reap() {
    use aster_runtime::execution_service::ExecutionService;
    let fixture = Fixture::new("normal").await;
    let execution = Arc::new(fixture.open().await);
    let handle = execution.handle();
    let conversation = fixture.conversation("approval").await;
    fixture.task(&handle, &conversation.item_id, "create").await;
    fixture
        .send(&handle, &conversation.item_id, "approval", "approval")
        .await;
    let token = wait_requests(&handle, 1).await.remove(0).token;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let stop = weft_core::CancellationToken::new();
    let access =
        weft_core::lan::AccessConfig::new("observation-contract-01234567890123456789").unwrap();
    let router = ExecutionService::new(handle.clone()).register(weft_core::rpc::router(
        weft_core::rpc::Handler::Owner {
            owner: fixture.owner.clone(),
            allow_proxy: false,
        },
    ));
    let serving = tokio::spawn(weft_core::lan::serve_ssh_loopback_service(
        listener,
        weft_core::rpc::configured_service(router),
        stop.clone(),
        access,
    ));
    let platform = Client::authenticated_loopback(
        &format!("http://{address}"),
        "observation-contract-01234567890123456789",
    )
    .unwrap();
    let client = ExecutionClient::connect(
        platform.clone(),
        WORKSPACE.into(),
        fixture.owner.identity().into(),
    )
    .unwrap();
    client
        .accept(fixture.envelope(
            "answer",
            &conversation.item_id,
            Command::RespondApproval {
                token: token.clone(),
                response: ApprovalResponse::Command(CommandDecision::Accept),
            },
        ))
        .await
        .unwrap();
    wait_status(&handle, "answer", CommandStatus::AwaitingResolution).await;
    let live = client.observation().await.unwrap();
    assert_eq!(live.requests.len(), 1);
    assert_eq!(live.requests[0].token, token);
    assert!(live.requests[0].responding);
    let mut observer = Box::pin(execution.close());
    let _ = futures::poll!(observer.as_mut());
    drop(observer);
    let report = execution.wait_closed().await.unwrap();
    assert!(report.adapter.reaped);
    let terminal = client.observation().await.unwrap();
    assert!(terminal.state.closed);
    assert!(terminal.requests.is_empty());
    assert_eq!(terminal.generation, live.generation);
    assert_eq!(terminal.incarnation_revision, live.incarnation_revision);
    assert!(terminal.state.revision >= live.state.revision);
    let changes = client.receipt_changes(None, 1).await.unwrap();
    assert_eq!(changes.entries.len(), 1);
    assert!(changes.has_more);
    assert_eq!(
        client
            .receipt_changes(
                Some(ReceiptCursor {
                    revision: 0,
                    command_id: "bad".into()
                }),
                1
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );
    assert_eq!(
        client.receipt_changes(None, 65).await.unwrap_err().code,
        ErrorCode::InvalidArgument
    );
    let wrong_scope = ExecutionClient::connect(
        platform.clone(),
        "other-workspace".into(),
        fixture.owner.identity().into(),
    )
    .unwrap();
    assert_eq!(
        wrong_scope.receipt_changes(None, 1).await.unwrap_err().code,
        ErrorCode::PermissionDenied
    );
    platform.close().await;
    stop.cancel();
    serving.await.unwrap().unwrap();
    fixture.owner.close().await.unwrap();
}
