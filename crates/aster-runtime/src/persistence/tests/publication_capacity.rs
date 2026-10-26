//! Failure publication retains enough space for every persisted seal cursor.
use super::*;
use aster_core::publisher::ProjectRepository;
use weft_core::{client::Client, items::MAX_ITEM_BODY_BYTES};

fn text_bytes(value: &ItemBodyValue) -> usize {
    match value {
        ItemBodyValue::Text(text) => text.len(),
        ItemBodyValue::Map(values) => values.values().map(text_bytes).sum(),
        ItemBodyValue::List(values) => values.iter().map(text_bytes).sum(),
        _ => 0,
    }
}

async fn commit(fixture: &Fixture, event: &SourceEvent) {
    fixture
        .repository
        .stage_event(&fixture.session, event, None)
        .await
        .unwrap();
    fixture
        .conversations
        .publish_events(&fixture.record.key.item_id, std::slice::from_ref(event))
        .await
        .unwrap();
    let intents = fixture.repository.publications().await.unwrap();
    assert_eq!(intents.len(), 1);
    fixture.repository.published(&intents[0].id).await.unwrap();
}

async fn completed(handle: &crate::execution::ExecutionHandle, command_id: &str) {
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if let Some(receipt) = handle.query(command_id).await.unwrap()
                && receipt.status == CommandStatus::Completed
            {
                return;
            }
            let state = handle.changes().borrow().clone();
            assert!(!state.closed && state.failure.is_none(), "{state:?}");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
}

async fn recover_failure_seal(after_first_seal: bool) {
    let temp = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", temp.path().join("seal.db").display());
    let fixture = Fixture::new(&url).await;
    let client = Client::direct(fixture.owner.clone());
    let entries = SourceEvent {
        event_id: "many-running".into(),
        source: fixture.record.source.clone().unwrap(),
        sequence: 2,
        changes: (1..320)
            .map(|index| TurnChange::UpsertEntry {
                entry: Entry {
                    entry_id: format!("extra-{index}"),
                    source_item_id: None,
                    role: EntryRole::Assistant,
                    tool_call_id: None,
                    status: TurnStatus::Running,
                    blocks: vec![Block {
                        block_id: "text".into(),
                        content: BlockContent::Text {
                            text: String::new(),
                        },
                    }],
                },
            })
            .collect(),
    };
    commit(&fixture, &entries).await;
    let before = client
        .item_body_get(fixture.record.key.clone())
        .await
        .unwrap();
    let used = text_bytes(before.structured.as_ref().unwrap());
    let mut fill = fixture.events(1).await.pop().unwrap();
    let TurnChange::AppendText { text, .. } = &mut fill.changes[0] else {
        panic!("append");
    };
    // The new receipt adds a 64-byte digest. The old final-only reservation
    // admitted this exact full body because sealing 320 entries hid the cursor.
    *text = "x".repeat(MAX_ITEM_BODY_BYTES - used - 64);
    assert!(matches!(
        fixture
            .conversations
            .publish_events(&fixture.record.key.item_id, std::slice::from_ref(&fill))
            .await,
        Err(ConversationError::Capacity)
    ));
    assert_eq!(
        client
            .item_body_get(fixture.record.key.clone())
            .await
            .unwrap(),
        before
    );
    let TurnChange::AppendText { text, .. } = &mut fill.changes[0] else {
        panic!("append");
    };
    // Reserve the longest valid event ID and digest on the unsealed body.
    text.truncate(text.len() - 192);
    commit(&fixture, &fill).await;
    let accepted = fixture
        .conversations
        .read_turn(&fixture.record.key.item_id)
        .await
        .unwrap();
    let TurnContent::Ready(current) = &accepted.content else {
        panic!("ready");
    };
    assert_eq!(current.entries.len(), 320);
    assert!(
        current
            .entries
            .iter()
            .all(|entry| entry.status == TurnStatus::Running)
    );
    let filled = client
        .item_body_get(fixture.record.key.clone())
        .await
        .unwrap();
    assert_eq!(
        text_bytes(filled.structured.as_ref().unwrap()),
        MAX_ITEM_BODY_BYTES - 192
    );
    let mut rejected = fixture.events(1).await.pop().unwrap();
    rejected.event_id.push_str(":rejected");
    let TurnChange::AppendText { text, .. } = &mut rejected.changes[0] else {
        panic!("append");
    };
    *text = "x".repeat(128);
    fixture
        .repository
        .stage_event(&fixture.session, &rejected, None)
        .await
        .unwrap();
    let failure = SourceEvent {
        event_id: format!("aster.failure:{}", current.next_sequence),
        source: fixture.record.source.clone().unwrap(),
        sequence: current.next_sequence,
        changes: vec![TurnChange::Finish {
            status: TurnStatus::Failed,
            error: Some("ResourceExhausted".into()),
        }],
    };
    let partial = if after_first_seal {
        fixture
            .repository
            .fail_publication(&fixture.session, &failure, false)
            .await
            .unwrap();
        let plan = prepare_events(
            &fixture.record,
            &filled,
            fixture.owner.identity(),
            std::slice::from_ref(&failure),
        )
        .unwrap();
        assert!(plan.has_more && plan.applied_events == 0);
        let result = client
            .item_body_mutate(plan.request.unwrap())
            .await
            .unwrap();
        assert!(result.receipt.applied && result.receipt.durable);
        let Some(ItemBodyValue::Map(root)) = &result.snapshot.structured else {
            panic!("body");
        };
        let ItemBodyValue::Map(cursor) = &root["pending_event"] else {
            panic!("persisted seal cursor");
        };
        assert_eq!(
            cursor["next_entry"],
            ItemBodyValue::Integer(MAX_PUBLICATION_STEPS as i64)
        );
        assert!(matches!(
            fixture
                .conversations
                .read_turn(&fixture.record.key.item_id)
                .await
                .unwrap()
                .content,
            TurnContent::Preparing
        ));
        Some(result.snapshot)
    } else {
        None
    };
    assert!(client.close().await);
    fixture.owner.close().await.unwrap();

    let owner = Owner::open_existing(&url).await.unwrap();
    let repository = Repository::open(owner.clone(), "test".into())
        .await
        .unwrap();
    let conversations = Conversations::for_owner(owner.clone(), "test".into()).unwrap();
    if let Some(partial) = partial {
        assert_eq!(
            owner
                .item_body_get(fixture.record.key.clone())
                .await
                .unwrap()
                .structured,
            partial.structured
        );
    }
    let executable = temp.path().join("codex-fixture");
    std::fs::write(
        &executable,
        include_str!("../../../tests/fixtures/execution_server.py"),
    )
    .unwrap();
    std::fs::set_permissions(&executable, std::fs::Permissions::from_mode(0o700)).unwrap();
    let mut options = Options::new(temp.path().canonicalize().unwrap());
    options.executable = executable;
    let execution = ExecutionOwner::open(owner.clone(), "test".into(), options)
        .await
        .unwrap();
    let handle = execution.handle();
    tokio::time::timeout(Duration::from_secs(60), async {
        while !repository.publications().await.unwrap().is_empty() {
            let state = handle.changes().borrow().clone();
            assert!(!state.closed && state.failure.is_none(), "{state:?}");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let after = conversations
        .read_turn(&fixture.record.key.item_id)
        .await
        .unwrap();
    let TurnContent::Ready(body) = &after.content else {
        panic!("ready");
    };
    assert_eq!(body.status, TurnStatus::Failed);
    assert_eq!(body.error.as_deref(), Some("ResourceExhausted"));
    assert_eq!(body.next_sequence, current.next_sequence + 1);
    assert_eq!(body.entries.len(), current.entries.len());
    for (entry, original) in body.entries.iter().zip(&current.entries) {
        assert_eq!(entry.status, TurnStatus::Failed);
        assert_eq!(entry.blocks, original.blocks);
    }
    let repeated = conversations
        .publish_events(&fixture.record.key.item_id, std::slice::from_ref(&failure))
        .await
        .unwrap();
    assert_eq!(repeated.publication, Publication::AlreadyApplied);
    assert_eq!(repeated.snapshot, after);
    let receipt = handle.query("send").await.unwrap().unwrap();
    assert_eq!(receipt.status, CommandStatus::OutcomeUnknown);
    assert_eq!(receipt.failure, Some(CommandFailure::Publication));
    assert!(!receipt.publication_pending);

    // The recovered failure must not prevent another conversation from executing.
    let root = temp.path().join("project");
    std::fs::create_dir(&root).unwrap();
    let project = ProjectRepository::open(owner.clone(), "test".into())
        .await
        .unwrap()
        .create_project(root, "Healthy".into())
        .await
        .unwrap();
    let healthy = conversations
        .create_conversation(
            "healthy",
            "Healthy".into(),
            project.project_id,
            owner.identity().into(),
        )
        .await
        .unwrap()
        .conversation;
    handle
        .accept(create(&repository, "healthy-create", &healthy.item_id))
        .await
        .unwrap();
    completed(&handle, "healthy-create").await;
    let input = conversations
        .submit_input("healthy-input", &healthy.item_id, None, "normal".into())
        .await
        .unwrap();
    let envelope = CommandEnvelope::new(
        "test".into(),
        owner.identity().into(),
        "healthy-send".into(),
        CommandPayload {
            conversation_id: healthy.item_id,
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
    handle.accept(envelope).await.unwrap();
    completed(&handle, "healthy-send").await;
    let report = execution.close().await.unwrap();
    assert!(report.failure.is_none() && report.recovery_failure.is_none() && report.adapter.reaped);
    let calls = std::fs::read_to_string(temp.path().join("calls.jsonl")).unwrap();
    let methods: Vec<_> = calls
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
        .collect();
    for method in ["thread/start", "turn/start"] {
        assert_eq!(
            methods
                .iter()
                .filter(|call| call["method"] == method)
                .count(),
            1
        );
    }
    assert!(
        !methods
            .iter()
            .any(|call| call["method"] == "turn/interrupt")
    );
    owner.close().await.unwrap();
}

#[tokio::test]
async fn segmented_failure_reserve_reopens_and_keeps_other_conversations_runnable() {
    for after_first_seal in [false, true] {
        tokio::time::timeout(
            Duration::from_secs(90),
            Box::pin(recover_failure_seal(after_first_seal)),
        )
        .await
        .unwrap();
    }
}
