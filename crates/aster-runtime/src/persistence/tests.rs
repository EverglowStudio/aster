use super::*;
use aster_core::conversation::*;
use sea_orm::PaginatorTrait;
use weft_core::{
    ErrorCode,
    items::{ItemBodyValue, MAX_ITEM_BODY_MUTATIONS},
};

#[path = "tests/batching.rs"]
mod batching;

fn generation() -> Generation {
    serde_json::from_str("\"019b76da-a800-720b-9c86-a476795b1888\"").unwrap()
}
fn create(repository: &Repository, id: &str, conversation: &str) -> CommandEnvelope {
    CommandEnvelope::new(
        repository.workspace.clone(),
        repository.node.clone(),
        id.into(),
        CommandPayload {
            conversation_id: conversation.into(),
            command: Command::CreateTask { model: None },
        },
    )
    .unwrap()
}
async fn queued(repository: &Repository, id: &str) -> row::Model {
    repository
        .candidates(0)
        .await
        .unwrap()
        .into_iter()
        .find(|row| row.command_id == id)
        .unwrap()
}

#[tokio::test]
async fn durable_identity_conflicts_tombstones_and_dispatch_cutoff_share_one_sqlite_actor() {
    let temp = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", temp.path().join("owner.db").display());
    let owner = Owner::open(&url).await.unwrap();
    let repository = Repository::open(owner.clone(), "test".into())
        .await
        .unwrap();
    let envelope = create(&repository, "first", "conversation");
    let first = repository.accept(envelope.clone(), None).await.unwrap();
    let via_relay = CommandEnvelope::from_relay(envelope.to_relay().unwrap()).unwrap();
    assert_eq!(repository.accept(via_relay, None).await.unwrap(), first);
    let mut changed = envelope.payload.clone();
    changed.command = Command::CreateTask {
        model: Some("different".into()),
    };
    let changed = CommandEnvelope::new(
        repository.workspace.clone(),
        repository.node.clone(),
        "first".into(),
        changed,
    )
    .unwrap();
    assert_eq!(
        repository.accept(changed, None).await.unwrap_err().code,
        ErrorCode::Aborted
    );
    let ghost = create(&repository, "withdraw-before-envelope", "conversation");
    assert!(matches!(
        repository.withdraw(ghost.identity.clone()).await.unwrap(),
        Withdrawal::Withdrawn(_)
    ));
    assert_eq!(
        repository.accept(ghost, None).await.unwrap().status,
        CommandStatus::Withdrawn
    );
    let row = queued(&repository, "first").await;
    assert!(
        repository
            .claim(&row, generation())
            .await
            .unwrap()
            .is_some()
    );
    assert!(matches!(
        repository.withdraw(envelope.identity).await.unwrap(),
        Withdrawal::TooLate(_)
    ));
    let later = create(&repository, "later", "other");
    repository.accept(later, None).await.unwrap();
    let page = repository.page(0, 2).await.unwrap();
    assert!(page.has_more);
    assert_eq!(page.entries.len(), 2);
    assert_eq!(
        repository.page(page.through, 2).await.unwrap().entries[0].command_id,
        "later"
    );
    owner.close().await.unwrap();
    let owner = Owner::open(&url).await.unwrap();
    let repository = Repository::open(owner.clone(), "test".into())
        .await
        .unwrap();
    repository.recover().await.unwrap();
    assert_eq!(
        receipt(&repository.get("first").await.unwrap().unwrap())
            .unwrap()
            .status,
        CommandStatus::OutcomeUnknown
    );
    assert_eq!(repository.candidates(0).await.unwrap().len(), 1);
    assert_eq!(
        repository.candidates(0).await.unwrap()[0].command_id,
        "later"
    );
    let stored = owner
        .storage(|store| {
            Box::pin(async move {
                row::Entity::find()
                    .filter(row::Column::CommandId.eq("first"))
                    .one(store.connection())
                    .await
                    .map_err(db)
            })
        })
        .await
        .unwrap()
        .unwrap();
    assert!(stored.payload.is_none());
    owner.close().await.unwrap();
}

#[tokio::test]
async fn concurrent_withdraw_and_claim_have_exactly_one_winner() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let repository = Repository::open(owner.clone(), "test".into())
        .await
        .unwrap();
    for index in 0..16 {
        let id = format!("race-{index}");
        let envelope = create(&repository, &id, &id);
        repository.accept(envelope.clone(), None).await.unwrap();
        let row = queued(&repository, &id).await;
        let (claimed, withdrawn) = tokio::join!(
            repository.claim(&row, generation()),
            repository.withdraw(envelope.identity)
        );
        match (claimed.unwrap(), withdrawn.unwrap()) {
            (Some(_), Withdrawal::TooLate(receipt)) => {
                assert_eq!(receipt.status, CommandStatus::Dispatching)
            }
            (None, Withdrawal::Withdrawn(receipt)) => {
                assert_eq!(receipt.status, CommandStatus::Withdrawn)
            }
            _ => panic!("withdraw and dispatch must have exactly one winner"),
        }
    }
    owner.close().await.unwrap();
}

#[tokio::test]
async fn cleared_turn_ownership_survives_reopen_and_cannot_be_acquired_by_the_next_send() {
    let temp = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", temp.path().join("turn-ownership.db").display());
    let owner = Owner::open(&url).await.unwrap();
    let repository = Repository::open(owner.clone(), "test".into())
        .await
        .unwrap();
    repository
        .accept(create(&repository, "create", "conversation"), None)
        .await
        .unwrap();
    repository
        .claim(&queued(&repository, "create").await, generation())
        .await
        .unwrap()
        .unwrap();
    repository
        .link_thread("conversation", "create", "thread".into(), generation())
        .await
        .unwrap();
    for id in ["send-first", "send-second"] {
        let send = CommandEnvelope::new(
            repository.workspace.clone(),
            repository.node.clone(),
            id.into(),
            CommandPayload {
                conversation_id: "conversation".into(),
                command: Command::Send {
                    input: InputReference {
                        item_id: uuid::Uuid::now_v7().to_string(),
                        version: vec![],
                        text_digest: blake3::hash(b"synthetic input").to_hex().to_string(),
                    },
                    document_ids: vec![],
                },
            },
        )
        .unwrap();
        repository.accept(send, None).await.unwrap();
    }
    repository
        .claim(&queued(&repository, "send-first").await, generation())
        .await
        .unwrap()
        .unwrap();
    let bound = repository
        .bind_turn("conversation", "turn-first".into(), generation())
        .await
        .unwrap();
    let target = TurnTarget {
        generation: generation(),
        thread_id: "thread".into(),
        turn_id: "turn-first".into(),
    };
    let control = CommandEnvelope::new(
        repository.workspace.clone(),
        repository.node.clone(),
        "interrupt".into(),
        CommandPayload {
            conversation_id: "conversation".into(),
            command: Command::Interrupt {
                target: target.clone(),
            },
        },
    )
    .unwrap();
    repository.accept(control, Some(target)).await.unwrap();
    // Controls reference their Send's source; they must not prevent an exact
    // repeat of that Send's binding or permit a future Send to acquire it.
    assert_eq!(
        repository
            .bind_turn("conversation", "turn-first".into(), generation())
            .await
            .unwrap(),
        bound
    );
    repository
        .status("interrupt", CommandStatus::Completed, None, false)
        .await
        .unwrap();
    repository
        .status("send-first", CommandStatus::Completed, None, true)
        .await
        .unwrap();
    let first_done = receipt(&repository.get("send-first").await.unwrap().unwrap()).unwrap();
    assert_eq!(first_done.turn_id.as_deref(), Some("turn-first"));
    let cleared = repository.session("conversation").await.unwrap().unwrap();
    assert!(cleared.active_command.is_none());
    assert!(cleared.turn_id.is_none());
    owner.close().await.unwrap();

    let owner = Owner::open(&url).await.unwrap();
    let repository = Repository::open(owner.clone(), "test".into())
        .await
        .unwrap();
    repository.recover().await.unwrap();
    let next_generation = serde_json::from_str("\"019b76da-a800-720b-9c86-a476795b1889\"").unwrap();
    let claimed = repository
        .claim(&queued(&repository, "send-second").await, next_generation)
        .await
        .unwrap()
        .unwrap();
    let before = receipt(&repository.get("send-second").await.unwrap().unwrap()).unwrap();
    let revision = repository.revision().await.unwrap();
    assert!(
        repository
            .try_bind_turn("conversation", "turn-first".into(), next_generation)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        repository
            .bind_turn("conversation", "turn-first".into(), next_generation)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Aborted
    );
    assert_eq!(repository.revision().await.unwrap(), revision);
    assert_eq!(
        repository.session("conversation").await.unwrap().unwrap(),
        claimed
    );
    assert_eq!(
        receipt(&repository.get("send-second").await.unwrap().unwrap()).unwrap(),
        before
    );
    assert_eq!(
        receipt(&repository.get("send-first").await.unwrap().unwrap()).unwrap(),
        first_done
    );
    let second = repository
        .bind_turn("conversation", "turn-second".into(), next_generation)
        .await
        .unwrap();
    assert_eq!(second.active_command.as_deref(), Some("send-second"));
    assert_eq!(second.turn_id.as_deref(), Some("turn-second"));
    owner.close().await.unwrap();
}

#[tokio::test]
async fn durable_source_sequence_and_lost_publication_ack_replay_exact_typed_event() {
    let temp = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", temp.path().join("outbox.db").display());
    let owner = Owner::open(&url).await.unwrap();
    let repository = Repository::open(owner.clone(), "test".into())
        .await
        .unwrap();
    let conversations = Conversations::for_owner(owner.clone(), "test".into()).unwrap();
    let conversation = conversations
        .create_conversation(
            "conversation",
            "Test".into(),
            "project".into(),
            owner.identity().into(),
        )
        .await
        .unwrap()
        .conversation;
    let input = conversations
        .submit_input(
            "input",
            &conversation.item_id,
            None,
            "synthetic user text".into(),
        )
        .await
        .unwrap();
    let create = create(&repository, "create", &conversation.item_id);
    repository.accept(create, None).await.unwrap();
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
    let source = SourceTurn {
        thread_id: "thread".into(),
        turn_id: "turn".into(),
    };
    let assistant = conversations
        .begin_assistant(
            &conversation.item_id,
            input.turn.snapshot.record.key.item_id,
            source.clone(),
        )
        .await
        .unwrap()
        .snapshot
        .record;
    repository
        .assistant(&conversation.item_id, assistant.key.item_id.clone())
        .await
        .unwrap();
    let session = repository
        .session(&conversation.item_id)
        .await
        .unwrap()
        .unwrap();
    let mut changes = (0..64)
        .map(|index| TurnChange::UpsertEntry {
            entry: Entry {
                entry_id: format!("tool-{index}"),
                source_item_id: Some(format!("item-{index}")),
                role: EntryRole::Tool,
                tool_call_id: Some(format!("item-{index}")),
                status: TurnStatus::Running,
                blocks: vec![Block {
                    block_id: "tool".into(),
                    content: BlockContent::Tool {
                        name: "fileChange".into(),
                        status: TurnStatus::Running,
                        input: ItemBodyValue::Null,
                        output: "partial🙂".into(),
                        result: ItemBodyValue::Null,
                    },
                }],
            },
        })
        .collect::<Vec<_>>();
    changes.push(TurnChange::Finish {
        status: TurnStatus::Interrupted,
        error: None,
    });
    let event = SourceEvent {
        event_id: "saved-normalization".into(),
        sequence: 1,
        source,
        changes,
    };
    let mut gap = event.clone();
    gap.sequence = 2;
    assert_eq!(
        repository
            .stage_event(&session, &gap, Some(CommandStatus::Cancelled))
            .await
            .unwrap_err()
            .code,
        ErrorCode::Aborted
    );
    repository
        .stage_event(&session, &event, Some(CommandStatus::Cancelled))
        .await
        .unwrap();
    repository
        .stage_event(&session, &event, Some(CommandStatus::Cancelled))
        .await
        .unwrap();
    assert_eq!(
        repository
            .session(&conversation.item_id)
            .await
            .unwrap()
            .unwrap()
            .next_source_sequence,
        2
    );
    let raw = owner.item_body_get(assistant.key.clone()).await.unwrap();
    let plan = prepare_events(
        &assistant,
        &raw,
        owner.identity(),
        std::slice::from_ref(&event),
    )
    .unwrap();
    assert!(plan.has_more);
    let mutation = plan.request.unwrap();
    assert!(mutation.mutations.len() <= MAX_ITEM_BODY_MUTATIONS);
    owner.item_body_mutate(mutation).await.unwrap();
    assert_eq!(
        conversations
            .read_turn(&assistant.key.item_id)
            .await
            .unwrap()
            .content,
        TurnContent::Preparing
    );
    owner.close().await.unwrap();

    let owner = Owner::open(&url).await.unwrap();
    let repository = Repository::open(owner.clone(), "test".into())
        .await
        .unwrap();
    repository.recover().await.unwrap();
    let conversations = Conversations::for_owner(owner.clone(), "test".into()).unwrap();
    let saved = repository.publications().await.unwrap().pop().unwrap();
    let recovered: SourceEvent = decode(&saved.event).unwrap();
    assert_eq!(recovered, event);
    let finished = conversations
        .publish_events(&assistant.key.item_id, &[recovered])
        .await
        .unwrap();
    let TurnContent::Ready(body) = &finished.snapshot.content else {
        panic!("ready body")
    };
    assert_eq!(body.status, TurnStatus::Interrupted);
    assert_eq!(body.entries.len(), 64);
    assert_eq!(body.next_sequence, 2);
    // Simulate loss of the outbox ACK after the final body transaction commits.
    owner.close().await.unwrap();
    let owner = Owner::open(&url).await.unwrap();
    let repository = Repository::open(owner.clone(), "test".into())
        .await
        .unwrap();
    let conversations = Conversations::for_owner(owner.clone(), "test".into()).unwrap();
    let saved = repository.publications().await.unwrap().pop().unwrap();
    let recovered: SourceEvent = decode(&saved.event).unwrap();
    let duplicate = conversations
        .publish_events(&assistant.key.item_id, &[recovered])
        .await
        .unwrap();
    assert_eq!(duplicate.publication, Publication::AlreadyApplied);
    assert_eq!(duplicate.snapshot, finished.snapshot);
    repository.published(&saved.id).await.unwrap();
    let receipt = receipt(&repository.get("send").await.unwrap().unwrap()).unwrap();
    assert_eq!(receipt.status, CommandStatus::Cancelled);
    assert!(!receipt.publication_pending);
    assert_eq!(repository.active_sessions().await.unwrap(), 0);
    assert!(repository.publications().await.unwrap().is_empty());
    owner.close().await.unwrap();
}

#[tokio::test]
async fn command_and_query_limits_reject_without_allocating_durable_identity() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let repository = Repository::open(owner.clone(), "test".into())
        .await
        .unwrap();
    let too_large = CommandPayload {
        conversation_id: "conversation".into(),
        command: Command::CreateTask {
            model: Some("x".repeat(MAX_COMMAND_BYTES)),
        },
    };
    assert_eq!(
        CommandEnvelope::new(
            "test".into(),
            owner.identity().into(),
            "large".into(),
            too_large
        )
        .unwrap_err()
        .code,
        ErrorCode::ResourceExhausted
    );
    assert_eq!(
        repository.page(0, MAX_PAGE + 1).await.unwrap_err().code,
        ErrorCode::InvalidArgument
    );
    assert!(
        repository
            .page(0, MAX_PAGE)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    let target = CommandEnvelope::new(
        "other".into(),
        owner.identity().into(),
        "wrong".into(),
        CommandPayload {
            conversation_id: "conversation".into(),
            command: Command::CreateTask { model: None },
        },
    )
    .unwrap();
    assert_eq!(
        repository.accept(target, None).await.unwrap_err().code,
        ErrorCode::PermissionDenied
    );
    let total = owner
        .storage(|store| {
            Box::pin(async move {
                row::Entity::find()
                    .count(store.connection())
                    .await
                    .map_err(db)
            })
        })
        .await
        .unwrap();
    assert_eq!(total, 0);
    owner.close().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a dedicated WEFT_TEST_DATABASE_URL and weft-core/postgres"]
async fn postgres_runtime_layout_reopens_and_serializes_command_replays() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").unwrap();
    Owner::migrate(&url).await.unwrap();
    let first = Owner::open(&url).await.unwrap();
    let second = Owner::open(&url).await.unwrap();
    let a = Repository::open(first.clone(), "pg-runtime".into())
        .await
        .unwrap();
    let b = Repository::open(second.clone(), "pg-runtime".into())
        .await
        .unwrap();
    let command = create(&a, "concurrent", "conversation");
    let (one, two) = tokio::join!(a.accept(command.clone(), None), b.accept(command, None));
    assert_eq!(one.unwrap(), two.unwrap());
    assert_eq!(a.page(0, 2).await.unwrap().entries.len(), 1);
    first.close().await.unwrap();
    second.close().await.unwrap();
}
