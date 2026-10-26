//! Content rejection runs through actual stdio, body publication and SQLite.
use super::*;
use futures::StreamExt;

async fn failed_body(fixture: &Fixture, conversation: &str, reason: &str) -> TurnSnapshot {
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let turns = fixture
                .conversations
                .turns(conversation, String::new(), 16)
                .await
                .unwrap();
            if let Some(turn) = turns
                .entries
                .iter()
                .find(|turn| turn.record.role == TurnRole::Assistant)
            {
                let snapshot = fixture
                    .conversations
                    .read_turn(&turn.record.key.item_id)
                    .await
                    .unwrap();
                if let TurnContent::Ready(body) = &snapshot.content
                    && body.status == TurnStatus::Failed
                {
                    assert_eq!(body.error.as_deref(), Some(reason));
                    assert!(body.entries.iter().all(|entry| entry.status.is_terminal()));
                    return snapshot;
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}

async fn document_still_works(owner: &Arc<Owner>, id: &str) {
    let client = Client::direct(owner.clone());
    let document = aster_core::create_document(
        client.clone(),
        WORKSPACE.into(),
        id.into(),
        "Still usable".into(),
    )
    .await
    .unwrap();
    let session = aster_core::ItemDocumentSession::open_selected(
        client.clone(),
        WORKSPACE.into(),
        document.key.item_id.clone(),
    )
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        let mut states = Box::pin(session.states());
        loop {
            let state = states.next().await.unwrap();
            if state.phase == aster_core::UiPhase::Ready
                && state
                    .body
                    .as_ref()
                    .is_some_and(|body| body.state.availability == ItemBodyAvailability::Ready)
            {
                break;
            }
        }
    })
    .await
    .unwrap();
    session
        .save_body(format!("{id}-write"), "document after rejected turn".into())
        .await
        .unwrap();
    let saved = client.item_body_get(document.key).await.unwrap();
    assert_eq!(saved.text.as_deref(), Some("document after rejected turn"));
    session.close().await.unwrap();
    assert!(client.close().await);
}

#[tokio::test]
async fn rejected_output_is_terminal_without_stopping_other_conversations_or_documents() {
    for (input, reason) in [
        ("oversized-output", "ResourceExhausted"),
        ("invalid-output", "InvalidArgument"),
    ] {
        let mut fixture = Fixture::new("normal").await;
        let execution = fixture.open().await;
        let handle = execution.handle();
        let failed = fixture.conversation("failed").await;
        let healthy = fixture.conversation("healthy").await;
        fixture
            .task(&handle, &failed.item_id, "create-failed")
            .await;
        fixture
            .task(&handle, &healthy.item_id, "create-healthy")
            .await;
        let original = fixture
            .send(&handle, &failed.item_id, "rejected", input)
            .await;
        let terminal = wait_status(&handle, "rejected", CommandStatus::Failed).await;
        assert_eq!(terminal.failure, Some(CommandFailure::Publication));
        assert!(!terminal.publication_pending);
        let body = failed_body(&fixture, &failed.item_id, reason).await;
        assert_eq!(fixture.count("turn/interrupt"), 1);
        assert_eq!(handle.accept(original.clone()).await.unwrap(), terminal);
        fixture
            .send(&handle, &healthy.item_id, "healthy-send", "normal")
            .await;
        wait_status(&handle, "healthy-send", CommandStatus::Completed).await;
        fixture
            .send(&handle, &failed.item_id, "next-send", "normal")
            .await;
        wait_status(&handle, "next-send", CommandStatus::Completed).await;
        document_still_works(&fixture.owner, "document").await;
        assert!(handle.changes().borrow().failure.is_none());
        let closed = execution.close().await.unwrap();
        assert!(
            closed.failure.is_none() && closed.recovery_failure.is_none() && closed.adapter.reaped
        );
        fixture.owner.close().await.unwrap();
        let url = format!("sqlite:{}", fixture.temp.path().join("weft.db").display());
        fixture.owner = Owner::open_existing(&url).await.unwrap();
        fixture.conversations =
            Conversations::for_owner(fixture.owner.clone(), WORKSPACE.into()).unwrap();
        let reopened = fixture.open().await;
        assert_eq!(reopened.handle().accept(original).await.unwrap(), terminal);
        assert_eq!(
            fixture
                .conversations
                .read_turn(&body.record.key.item_id)
                .await
                .unwrap(),
            body
        );
        document_still_works(&fixture.owner, "document-reopened").await;
        assert_eq!(fixture.count("turn/start"), 3);
        assert_eq!(fixture.count("turn/interrupt"), 1);
        let closed = reopened.close().await.unwrap();
        assert!(
            closed.failure.is_none() && closed.recovery_failure.is_none() && closed.adapter.reaped
        );
        fixture.owner.close().await.unwrap();
    }
}

#[tokio::test]
async fn publication_failure_keeps_unfinished_external_work_unknown_after_reopen() {
    let mut fixture = Fixture::new("publication-no-terminal").await;
    let execution = fixture.open().await;
    let handle = execution.handle();
    let failed = fixture.conversation("unknown").await;
    fixture.task(&handle, &failed.item_id, "create").await;
    let original = fixture
        .send(&handle, &failed.item_id, "send", "invalid-output")
        .await;
    let body = failed_body(&fixture, &failed.item_id, "InvalidArgument").await;
    let unknown = wait_status(&handle, "send", CommandStatus::OutcomeUnknown).await;
    assert_eq!(unknown.failure, Some(CommandFailure::Publication));
    let sibling = fixture.conversation("sibling").await;
    fixture
        .task(&handle, &sibling.item_id, "create-sibling")
        .await;
    fixture
        .send(&handle, &sibling.item_id, "sibling-send", "normal")
        .await;
    wait_status(&handle, "sibling-send", CommandStatus::Completed).await;
    let closed = execution.close().await.unwrap();
    assert!(closed.failure.is_none() && closed.recovery_failure.is_none() && closed.adapter.reaped);
    fixture.owner.close().await.unwrap();
    let url = format!("sqlite:{}", fixture.temp.path().join("weft.db").display());
    fixture.owner = Owner::open_existing(&url).await.unwrap();
    fixture.conversations =
        Conversations::for_owner(fixture.owner.clone(), WORKSPACE.into()).unwrap();
    let reopened = fixture.open().await;
    reopened
        .handle()
        .reconcile(failed.item_id.clone())
        .await
        .unwrap();
    let restored = reopened.handle().accept(original).await.unwrap();
    assert_eq!(restored.status, CommandStatus::OutcomeUnknown);
    assert_eq!(restored.failure, Some(CommandFailure::Publication));
    assert_eq!(
        fixture
            .conversations
            .read_turn(&body.record.key.item_id)
            .await
            .unwrap(),
        body
    );
    assert_eq!(fixture.count("turn/start"), 2);
    assert_eq!(fixture.count("turn/interrupt"), 1);
    let closed = reopened.close().await.unwrap();
    assert!(closed.failure.is_none() && closed.recovery_failure.is_none() && closed.adapter.reaped);
    fixture.owner.close().await.unwrap();
}
