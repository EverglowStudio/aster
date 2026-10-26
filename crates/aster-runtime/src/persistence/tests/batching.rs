//! The real SQL outbox retains every original event across both commit windows.

use super::*;
use crate::codex_events::normalize_event;
use crate::execution::ExecutionOwner;
use aster_codex::{Event, Options, protocol::Notification};
use std::{os::unix::fs::PermissionsExt, time::Duration};

#[path = "publication_capacity.rs"]
mod publication_capacity;

struct Fixture {
    owner: Arc<Owner>,
    repository: Repository,
    conversations: Conversations,
    record: TurnRecord,
    session: session::Model,
}

impl Fixture {
    async fn new(url: &str) -> Self {
        let owner = Owner::open(url).await.unwrap();
        let repository = Repository::open(owner.clone(), "test".into())
            .await
            .unwrap();
        let conversations = Conversations::for_owner(owner.clone(), "test".into()).unwrap();
        let conversation = conversations
            .create_conversation(
                "batch",
                "Batch".into(),
                "project".into(),
                owner.identity().into(),
            )
            .await
            .unwrap()
            .conversation;
        let input = conversations
            .submit_input("input", &conversation.item_id, None, "synthetic".into())
            .await
            .unwrap();
        repository
            .accept(create(&repository, "create", &conversation.item_id), None)
            .await
            .unwrap();
        repository
            .claim(&queued(&repository, "create").await, generation())
            .await
            .unwrap();
        repository
            .link_thread(
                &conversation.item_id,
                "create",
                "thread".into(),
                generation(),
            )
            .await
            .unwrap();
        let send = CommandEnvelope::new(
            "test".into(),
            owner.identity().into(),
            "send".into(),
            CommandPayload {
                conversation_id: conversation.item_id.clone(),
                command: Command::Send {
                    input: InputReference {
                        item_id: input.turn.snapshot.record.key.item_id.clone(),
                        version: input.turn.snapshot.state.applied_version,
                        text_digest: input.text_digest,
                    },
                    document_ids: vec![],
                },
            },
        )
        .unwrap();
        repository.accept(send, None).await.unwrap();
        repository
            .claim(&queued(&repository, "send").await, generation())
            .await
            .unwrap();
        repository
            .bind_turn(&conversation.item_id, "turn".into(), generation())
            .await
            .unwrap();
        let record = conversations
            .begin_assistant(
                &conversation.item_id,
                input.turn.snapshot.record.key.item_id,
                SourceTurn {
                    thread_id: "thread".into(),
                    turn_id: "turn".into(),
                },
            )
            .await
            .unwrap()
            .snapshot
            .record;
        repository
            .assistant(&conversation.item_id, record.key.item_id.clone())
            .await
            .unwrap();
        let session = repository
            .session(&conversation.item_id)
            .await
            .unwrap()
            .unwrap();
        let snapshot = conversations.read_turn(&record.key.item_id).await.unwrap();
        let TurnContent::Ready(current) = snapshot.content else {
            panic!("ready")
        };
        let event = normalize_event(&record, &current, current.next_sequence, &Event::Notification {
            generation: generation(), sequence: 1,
            notification: Notification::ItemStarted(serde_json::from_value(serde_json::json!({
                "threadId":"thread", "turnId":"turn", "item":{"id":"answer","type":"agentMessage","text":""}
            })).unwrap()),
        }).unwrap().unwrap();
        repository
            .stage_event(&session, &event, None)
            .await
            .unwrap();
        conversations
            .publish_events(&record.key.item_id, &[event])
            .await
            .unwrap();
        let intent = repository.publications().await.unwrap().pop().unwrap();
        repository.published(&intent.id).await.unwrap();
        let session = repository
            .session(&conversation.item_id)
            .await
            .unwrap()
            .unwrap();
        Self {
            owner,
            repository,
            conversations,
            record,
            session,
        }
    }

    async fn events(&self, count: u64) -> Vec<SourceEvent> {
        let snapshot = self
            .conversations
            .read_turn(&self.record.key.item_id)
            .await
            .unwrap();
        let TurnContent::Ready(current) = snapshot.content else {
            panic!("ready")
        };
        (0..count).map(|index| normalize_event(&self.record, &current, current.next_sequence + index, &Event::Notification {
            generation: generation(), sequence: 100 + index,
            notification: Notification::AgentMessageDelta(serde_json::from_value(serde_json::json!({
                "threadId":"thread", "turnId":"turn", "itemId":"answer", "delta":format!("{index:03};")
            })).unwrap()),
        }).unwrap().unwrap()).collect()
    }

    async fn scope(&self) -> scope::Model {
        let id = self.repository.scope.clone();
        self.owner
            .storage(move |store| {
                Box::pin(async move {
                    Ok(scope::Entity::find_by_id(id)
                        .one(store.connection())
                        .await
                        .unwrap()
                        .unwrap())
                })
            })
            .await
            .unwrap()
    }
}

#[tokio::test]
async fn append_stage_rolls_back_sequence_identity_and_quotas_together() {
    let fixture = Fixture::new("sqlite::memory:").await;
    let staged = fixture.events(MAX_PUBLICATIONS - 1).await;
    for batch in staged.chunks(MAX_EVENT_BATCH) {
        fixture
            .repository
            .stage_events(&fixture.session, batch, None)
            .await
            .unwrap();
    }
    let mut suffix = fixture.events(2).await;
    for event in &mut suffix {
        event.sequence += MAX_PUBLICATIONS - 1;
        event.event_id.push_str(":suffix");
    }
    let before = fixture.scope().await;
    assert_eq!(before.event_count, MAX_PUBLICATIONS as i64 - 1);
    let command = fixture.repository.get("send").await.unwrap().unwrap();
    let session = fixture
        .repository
        .session(&fixture.session.conversation_id)
        .await
        .unwrap()
        .unwrap();
    // The first suffix row fits, the second does not. Real existing outbox
    // rows, sequence advancement, command revision and byte/count accounting
    // must all survive this failed transaction unchanged.
    assert_eq!(
        fixture
            .repository
            .stage_events(&fixture.session, &suffix, None)
            .await
            .unwrap_err()
            .code,
        ErrorCode::ResourceExhausted
    );
    assert_eq!(fixture.scope().await, before);
    assert_eq!(
        fixture.repository.get("send").await.unwrap().unwrap(),
        command
    );
    assert_eq!(
        fixture
            .repository
            .session(&fixture.session.conversation_id)
            .await
            .unwrap()
            .unwrap(),
        session
    );
    let id = fixture.repository.scope.clone();
    fixture
        .owner
        .storage(move |store| {
            Box::pin(async move {
                assert_eq!(
                    outbox::Entity::find()
                        .filter(outbox::Column::Scope.eq(id))
                        .count(store.connection())
                        .await
                        .unwrap(),
                    MAX_PUBLICATIONS - 1
                );
                Ok(())
            })
        })
        .await
        .unwrap();
    fixture.owner.close().await.unwrap();
}

#[tokio::test]
async fn append_stage_rejects_boundaries_and_budgets_without_changing_original_identities() {
    let fixture = Fixture::new("sqlite::memory:").await;
    let events = fixture.events(2).await;
    let too_many = fixture.events(MAX_EVENT_BATCH as u64 + 1).await;
    assert_eq!(
        fixture
            .repository
            .stage_events(&fixture.session, &too_many, None)
            .await
            .unwrap_err()
            .code,
        ErrorCode::ResourceExhausted
    );
    let mut too_large = events.clone();
    for event in &mut too_large {
        let TurnChange::AppendText { text, .. } = &mut event.changes[0] else {
            unreachable!()
        };
        *text = "x".repeat(weft_core::items::MAX_ITEM_BODY_PROJECTION_BYTES / 2);
    }
    assert_eq!(
        fixture
            .repository
            .stage_events(&fixture.session, &too_large, None)
            .await
            .unwrap_err()
            .code,
        ErrorCode::ResourceExhausted
    );
    assert!(fixture.repository.publications().await.unwrap().is_empty());
    assert_eq!(
        fixture
            .repository
            .session(&fixture.session.conversation_id)
            .await
            .unwrap()
            .unwrap(),
        fixture.session
    );
    for changed in [
        {
            let mut value = events.clone();
            value[1].sequence += 1;
            value
        },
        {
            let mut value = events.clone();
            value[1].source.turn_id = "other".into();
            value
        },
        {
            let mut value = events.clone();
            value[1].changes = vec![TurnChange::Finish {
                status: TurnStatus::Interrupted,
                error: None,
            }];
            value
        },
    ] {
        assert_eq!(
            fixture
                .repository
                .stage_events(&fixture.session, &changed, None)
                .await
                .unwrap_err()
                .code,
            ErrorCode::Aborted
        );
        assert!(fixture.repository.publications().await.unwrap().is_empty());
    }
    fixture
        .repository
        .stage_events(&fixture.session, &events, None)
        .await
        .unwrap();
    let staged = fixture.scope().await;
    fixture
        .repository
        .stage_events(&fixture.session, &events, None)
        .await
        .unwrap();
    assert_eq!(fixture.scope().await, staged);
    let mut changed = events.clone();
    let TurnChange::AppendText { text, .. } = &mut changed[1].changes[0] else {
        unreachable!()
    };
    text.push('x');
    assert_eq!(
        fixture
            .repository
            .stage_events(&fixture.session, &changed, None)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Aborted
    );
    assert_eq!(fixture.scope().await, staged);
    assert_eq!(fixture.repository.publications().await.unwrap().len(), 2);
    fixture.owner.close().await.unwrap();
}

#[tokio::test]
async fn append_batch_reopens_both_commit_windows_with_original_event_receipts() {
    let temp = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", temp.path().join("batch.db").display());
    let fixture = Fixture::new(&url).await;
    let events = fixture.events(MAX_EVENT_BATCH as u64).await;
    let before = fixture
        .conversations
        .read_turn(&fixture.record.key.item_id)
        .await
        .unwrap();
    let original = receipt(&fixture.repository.get("send").await.unwrap().unwrap()).unwrap();
    fixture
        .repository
        .stage_events(&fixture.session, &events, None)
        .await
        .unwrap();
    let saved = fixture.repository.publications().await.unwrap();
    assert_eq!(saved.len(), MAX_EVENT_BATCH);
    assert_eq!(
        saved
            .iter()
            .map(|row| decode::<SourceEvent>(&row.event).unwrap())
            .collect::<Vec<_>>(),
        events
    );
    assert!(saved.iter().all(|row| row.terminal_status.is_none()));
    fixture.owner.close().await.unwrap();

    let owner = Owner::open(&url).await.unwrap();
    let repository = Repository::open(owner.clone(), "test".into())
        .await
        .unwrap();
    repository.recover().await.unwrap();
    let conversations = Conversations::for_owner(owner.clone(), "test".into()).unwrap();
    assert_eq!(
        conversations
            .read_turn(&fixture.record.key.item_id)
            .await
            .unwrap(),
        before
    );
    let replay = repository.publications().await.unwrap();
    assert_eq!(replay, saved);
    let decoded = replay
        .iter()
        .map(|row| decode::<SourceEvent>(&row.event).unwrap())
        .collect::<Vec<_>>();
    let published = conversations
        .publish_events(&fixture.record.key.item_id, &decoded)
        .await
        .unwrap();
    let TurnContent::Ready(body) = &published.snapshot.content else {
        panic!("ready")
    };
    assert_eq!(body.next_sequence, 34);
    assert_eq!(
        body.entries[0].blocks[0].content,
        BlockContent::Text {
            text: (0..32).map(|index| format!("{index:03};")).collect()
        }
    );
    // Lose the outbox ACK after a real body commit. Reopen must use exactly the
    // saved batch, including all 32 separate event digests and sequence receipts.
    owner.close().await.unwrap();
    let owner = Owner::open(&url).await.unwrap();
    let repository = Repository::open(owner.clone(), "test".into())
        .await
        .unwrap();
    let conversations = Conversations::for_owner(owner.clone(), "test".into()).unwrap();
    assert_eq!(repository.publications().await.unwrap(), saved);
    let duplicate = conversations
        .publish_events(&fixture.record.key.item_id, &events)
        .await
        .unwrap();
    assert_eq!(duplicate.publication, Publication::AlreadyApplied);
    assert_eq!(duplicate.snapshot, published.snapshot);
    let mut changed = events.clone();
    let TurnChange::AppendText { text, .. } = &mut changed[31].changes[0] else {
        unreachable!()
    };
    text.push('x');
    assert!(matches!(
        conversations
            .publish_events(&fixture.record.key.item_id, &changed)
            .await
            .unwrap_err(),
        ConversationError::Conflict
    ));
    let ids: Vec<_> = saved.iter().map(|row| row.id.clone()).collect();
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
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if repository.publications().await.unwrap().is_empty() {
                break;
            }
            assert!(!execution.handle().changes().borrow().closed);
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        conversations
            .read_turn(&fixture.record.key.item_id)
            .await
            .unwrap(),
        published.snapshot
    );
    let done = receipt(&repository.get("send").await.unwrap().unwrap()).unwrap();
    assert_eq!(done.command_id, original.command_id);
    assert_eq!(done.digest, original.digest);
    assert_eq!(done.accepted_sequence, original.accepted_sequence);
    assert_eq!(done.status, CommandStatus::OutcomeUnknown);
    assert!(!done.publication_pending);
    let revision = repository.revision().await.unwrap();
    repository.published_events(&ids).await.unwrap();
    assert_eq!(repository.revision().await.unwrap(), revision);
    assert!(repository.publications().await.unwrap().is_empty());
    let id = repository.scope.clone();
    owner
        .storage(move |store| {
            Box::pin(async move {
                let scope = scope::Entity::find_by_id(id)
                    .one(store.connection())
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!((scope.event_count, scope.event_bytes), (0, 0));
                Ok(())
            })
        })
        .await
        .unwrap();
    let close = execution.close().await.unwrap();
    assert!(close.failure.is_none() && close.recovery_failure.is_none() && close.adapter.reaped);
    let calls = std::fs::read_to_string(temp.path().join("calls.jsonl")).unwrap();
    for line in calls.lines() {
        let call: serde_json::Value = serde_json::from_str(line).unwrap();
        assert!(matches!(
            call["method"].as_str(),
            Some("initialize" | "initialized")
        ));
    }
    owner.close().await.unwrap();
}

struct SegmentRecovery {
    temp: tempfile::TempDir,
    url: String,
    record: TurnRecord,
    events: Vec<SourceEvent>,
    saved: Vec<outbox::Model>,
    before: TurnSnapshot,
    published: Option<TurnSnapshot>,
    original: CommandReceipt,
}

async fn stage_segment_boundary(publish: bool) -> SegmentRecovery {
    let temp = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", temp.path().join("segments.db").display());
    let fixture = Fixture::new(&url).await;
    // Normalize one finite synthetic source sequence. Every prefix event also
    // crosses the real outbox stage/body/ACK transactions; no receipt is seeded.
    let events = fixture.events(4101).await;
    for batch in events[..4069].chunks(MAX_EVENT_BATCH) {
        fixture
            .repository
            .stage_events(&fixture.session, batch, None)
            .await
            .unwrap();
        fixture
            .conversations
            .publish_events(&fixture.record.key.item_id, batch)
            .await
            .unwrap();
        let ids: Vec<_> = fixture
            .repository
            .publications()
            .await
            .unwrap()
            .iter()
            .map(|row| row.id.clone())
            .collect();
        fixture.repository.published_events(&ids).await.unwrap();
    }
    let before = fixture
        .conversations
        .read_turn(&fixture.record.key.item_id)
        .await
        .unwrap();
    assert!(matches!(&before.content, TurnContent::Ready(body) if body.next_sequence == 4071));
    let original = receipt(&fixture.repository.get("send").await.unwrap().unwrap()).unwrap();
    let suffix = events[4069..].to_vec();
    assert_eq!(
        (suffix.len(), suffix[0].sequence, suffix[31].sequence),
        (32, 4071, 4102)
    );
    fixture
        .repository
        .stage_events(&fixture.session, &suffix, None)
        .await
        .unwrap();
    let saved = fixture.repository.publications().await.unwrap();
    assert_eq!(saved.len(), 32);
    assert_eq!(
        saved
            .iter()
            .map(|row| decode::<SourceEvent>(&row.event).unwrap())
            .collect::<Vec<_>>(),
        suffix
    );
    let published = if publish {
        let result = fixture
            .conversations
            .publish_events(&fixture.record.key.item_id, &suffix)
            .await
            .unwrap();
        assert!(
            matches!(&result.snapshot.content, TurnContent::Ready(body) if body.next_sequence == 4103)
        );
        Some(result.snapshot)
    } else {
        None
    };
    // Close the actual SQLite owner without ACKing the staged rows. These two
    // tests independently retain either stage-only or committed-body state.
    fixture.owner.close().await.unwrap();
    SegmentRecovery {
        temp,
        url,
        record: fixture.record,
        events: suffix,
        saved,
        before,
        published,
        original,
    }
}

async fn recover_segment_boundary(publish: bool) {
    let input = Box::pin(stage_segment_boundary(publish)).await;
    let owner = Owner::open(&input.url).await.unwrap();
    let repository = Repository::open(owner.clone(), "test".into())
        .await
        .unwrap();
    let conversations = Conversations::for_owner(owner.clone(), "test".into()).unwrap();
    assert_eq!(repository.publications().await.unwrap(), input.saved);
    let before_recovery = conversations
        .read_turn(&input.record.key.item_id)
        .await
        .unwrap();
    assert_eq!(
        &before_recovery,
        input.published.as_ref().unwrap_or(&input.before)
    );
    let executable = input.temp.path().join("codex-fixture");
    std::fs::write(
        &executable,
        include_str!("../../../tests/fixtures/execution_server.py"),
    )
    .unwrap();
    std::fs::set_permissions(&executable, std::fs::Permissions::from_mode(0o700)).unwrap();
    let mut options = Options::new(input.temp.path().canonicalize().unwrap());
    options.executable = executable;
    let execution = ExecutionOwner::open(owner.clone(), "test".into(), options)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(15), async {
        while !repository.publications().await.unwrap().is_empty() {
            assert!(!execution.handle().changes().borrow().closed);
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let after = conversations
        .read_turn(&input.record.key.item_id)
        .await
        .unwrap();
    let TurnContent::Ready(body) = &after.content else {
        panic!("ready")
    };
    assert_eq!(body.next_sequence, 4103);
    assert_eq!(
        body.entries[0].blocks[0].content,
        BlockContent::Text {
            text: (0..4101).map(|index| format!("{index:03};")).collect(),
        }
    );
    if let Some(published) = input.published {
        assert_eq!(after, published);
    }
    let repeated = conversations
        .publish_events(&input.record.key.item_id, &input.events)
        .await
        .unwrap();
    assert_eq!(repeated.publication, Publication::AlreadyApplied);
    assert_eq!(repeated.snapshot, after);
    let done = execution.handle().query("send").await.unwrap().unwrap();
    assert_eq!(done.command_id, input.original.command_id);
    assert_eq!(done.digest, input.original.digest);
    assert_eq!(done.accepted_sequence, input.original.accepted_sequence);
    assert_eq!(done.status, CommandStatus::OutcomeUnknown);
    assert!(!done.publication_pending);
    let revision = repository.revision().await.unwrap();
    let ids: Vec<_> = input.saved.iter().map(|row| row.id.clone()).collect();
    repository.published_events(&ids).await.unwrap();
    assert_eq!(repository.revision().await.unwrap(), revision);
    let scope_id = repository.scope.clone();
    owner
        .storage(move |store| {
            Box::pin(async move {
                let scope = scope::Entity::find_by_id(scope_id)
                    .one(store.connection())
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!((scope.event_count, scope.event_bytes), (0, 0));
                Ok(())
            })
        })
        .await
        .unwrap();
    let close = execution.close().await.unwrap();
    assert!(close.failure.is_none() && close.recovery_failure.is_none());
    assert!(
        close.adapter.failure.is_none()
            && close.adapter.cleanup_failure.is_none()
            && close.adapter.reaped
    );
    let calls = std::fs::read_to_string(input.temp.path().join("calls.jsonl")).unwrap();
    for line in calls.lines() {
        let call: serde_json::Value = serde_json::from_str(line).unwrap();
        assert!(matches!(
            call["method"].as_str(),
            Some("initialize" | "initialized")
        ));
    }
    owner.close().await.unwrap();
}

#[tokio::test]
async fn receipt_segment_stage_commit_reopens_and_owner_publishes_original_outbox() {
    tokio::time::timeout(
        Duration::from_secs(90),
        Box::pin(recover_segment_boundary(false)),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn receipt_segment_body_commit_reopens_and_owner_only_acks_original_outbox() {
    tokio::time::timeout(
        Duration::from_secs(90),
        Box::pin(recover_segment_boundary(true)),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn rejected_publication_reopens_original_and_failure_commit_windows_without_replay() {
    for boundary in 0..3 {
        let temp = tempfile::tempdir().unwrap();
        let url = format!("sqlite:{}", temp.path().join("rejected.db").display());
        let fixture = Fixture::new(&url).await;
        let mut rejected = fixture.events(1).await.pop().unwrap();
        let TurnChange::AppendText { text, .. } = &mut rejected.changes[0] else {
            panic!("append");
        };
        *text = "x".repeat(weft_core::items::MAX_ITEM_BODY_BYTES);
        fixture
            .repository
            .stage_event(&fixture.session, &rejected, None)
            .await
            .unwrap();
        let before = fixture
            .conversations
            .read_turn(&fixture.record.key.item_id)
            .await
            .unwrap();
        let TurnContent::Ready(current) = &before.content else {
            panic!("ready");
        };
        let failure = SourceEvent {
            event_id: format!("aster.failure:{}", current.next_sequence),
            source: fixture.record.source.clone().unwrap(),
            sequence: current.next_sequence,
            changes: vec![TurnChange::Finish {
                status: TurnStatus::Failed,
                error: Some("ResourceExhausted".into()),
            }],
        };
        if boundary >= 1 {
            fixture
                .repository
                .fail_publication(&fixture.session, &failure, false)
                .await
                .unwrap();
            let intents = fixture.repository.publications().await.unwrap();
            assert_eq!(intents.len(), 1);
            assert_eq!(decode::<SourceEvent>(&intents[0].event).unwrap(), failure);
        }
        if boundary == 2 {
            fixture
                .conversations
                .publish_events(&fixture.record.key.item_id, std::slice::from_ref(&failure))
                .await
                .unwrap();
        }
        fixture.owner.close().await.unwrap();
        let owner = Owner::open_existing(&url).await.unwrap();
        let repository = Repository::open(owner.clone(), "test".into())
            .await
            .unwrap();
        let conversations = Conversations::for_owner(owner.clone(), "test".into()).unwrap();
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
        tokio::time::timeout(Duration::from_secs(15), async {
            while !repository.publications().await.unwrap().is_empty() {
                assert!(!execution.handle().changes().borrow().closed);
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
        assert_eq!(body.entries[0].blocks, current.entries[0].blocks);
        assert_eq!(body.next_sequence, current.next_sequence + 1);
        assert!(matches!(
            conversations
                .publish_events(&fixture.record.key.item_id, &[rejected])
                .await,
            Err(ConversationError::SequenceGap { .. })
        ));
        let fact = execution.handle().query("send").await.unwrap().unwrap();
        assert_eq!(fact.status, CommandStatus::OutcomeUnknown);
        assert_eq!(fact.failure, Some(CommandFailure::Publication));
        assert!(!fact.publication_pending);
        let scope_id = repository.scope.clone();
        owner
            .storage(move |store| {
                Box::pin(async move {
                    let counts = scope::Entity::find_by_id(scope_id)
                        .one(store.connection())
                        .await
                        .unwrap()
                        .unwrap();
                    assert_eq!((counts.event_count, counts.event_bytes), (0, 0));
                    Ok(())
                })
            })
            .await
            .unwrap();
        let report = execution.close().await.unwrap();
        assert!(
            report.failure.is_none() && report.recovery_failure.is_none() && report.adapter.reaped
        );
        let calls = std::fs::read_to_string(temp.path().join("calls.jsonl")).unwrap();
        for line in calls.lines() {
            let call: serde_json::Value = serde_json::from_str(line).unwrap();
            assert!(matches!(
                call["method"].as_str(),
                Some("initialize" | "initialized")
            ));
        }
        owner.close().await.unwrap();
    }
}
