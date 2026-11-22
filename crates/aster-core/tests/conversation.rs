#![cfg(not(target_arch = "wasm32"))]

#[path = "support/metadata_graph.rs"]
mod metadata_graph;
#[path = "support/receipt_segments.rs"]
mod receipt_segments;
mod support;

use std::{collections::BTreeMap, sync::Arc};
use support::sync_organization as organization;

use aster_core::conversation::*;
use weft_core::{
    client::Client,
    items::{
        GetItem, ImportItemBody, ItemBodyAvailability, ItemBodyImport, ItemBodyKey,
        ItemBodyMutation, ItemBodyPathSegment, ItemBodyValue, ItemContentKind, ItemFilter,
        ItemPredicate, ItemQuery, ItemQueryScope, MAX_ITEM_BODY_MUTATIONS, MutateItemBody,
        PageItemBody, QueryItems,
    },
    service::Owner,
};

struct Fixture {
    owner: Arc<Owner>,
    client: Client,
    repo: Conversations,
    conversation: Conversation,
    input: SubmittedInput,
    assistant: PublishedTurn,
}

impl Fixture {
    async fn open(url: &str) -> Self {
        let owner = Owner::open(url).await.unwrap();
        let client = Client::direct(owner.clone());
        let repo = Conversations::for_owner(owner.clone(), "conversation-test".into()).unwrap();
        let conversation = repo
            .create_conversation(
                "conversation",
                "Conversation".into(),
                "project".into(),
                owner.identity().into(),
            )
            .await
            .unwrap()
            .conversation;
        let input = repo
            .submit_input("input", &conversation.item_id, None, "解释🙂".into())
            .await
            .unwrap();
        let assistant = repo
            .begin_assistant(
                &conversation.item_id,
                input.turn.snapshot.record.key.item_id.clone(),
                source(),
            )
            .await
            .unwrap();
        Self {
            owner,
            client,
            repo,
            conversation,
            input,
            assistant,
        }
    }

    fn key(&self) -> &ItemBodyKey {
        &self.assistant.snapshot.record.key
    }
}

fn source() -> SourceTurn {
    SourceTurn {
        thread_id: "codex-thread".into(),
        turn_id: "codex-turn".into(),
    }
}

fn entry(entry_id: &str, text: &str, status: TurnStatus) -> Entry {
    Entry {
        entry_id: entry_id.into(),
        source_item_id: Some(format!("source-{entry_id}")),
        role: EntryRole::Assistant,
        tool_call_id: None,
        status,
        blocks: vec![Block {
            block_id: "text".into(),
            content: BlockContent::Text { text: text.into() },
        }],
    }
}

fn event(sequence: u64, changes: Vec<TurnChange>) -> SourceEvent {
    SourceEvent {
        event_id: format!("generation-1:{sequence}"),
        sequence,
        source: source(),
        changes,
    }
}

fn upsert(sequence: u64, text: &str, status: TurnStatus) -> SourceEvent {
    event(
        sequence,
        vec![TurnChange::UpsertEntry {
            entry: entry("answer", text, status),
        }],
    )
}

fn delta(sequence: u64, text: &str) -> SourceEvent {
    event(
        sequence,
        vec![TurnChange::AppendText {
            entry_id: "answer".into(),
            block_id: "text".into(),
            text: text.into(),
        }],
    )
}

fn ready(snapshot: &TurnSnapshot) -> &TurnProjection {
    match &snapshot.content {
        TurnContent::Ready(body) => body,
        other => panic!("expected ready projection, got {other:?}"),
    }
}

#[tokio::test]
async fn stored_body_validation_is_not_an_input_rejection() {
    let f = Fixture::open("sqlite::memory:").await;
    let key = f.input.turn.snapshot.record.key.clone();
    let raw = f.client.item_body_get(key.clone()).await.unwrap();
    let corrupted = f
        .client
        .item_body_mutate(MutateItemBody {
            key: key.clone(),
            command_id: "invalid-stored-block".into(),
            expected_version: Some(raw.state.applied_version),
            mutations: vec![ItemBodyMutation::MapSet {
                path: vec![
                    ItemBodyPathSegment::Key("entries".into()),
                    ItemBodyPathSegment::Index(0),
                    ItemBodyPathSegment::Key("blocks".into()),
                    ItemBodyPathSegment::Index(0),
                ],
                key: "block_id".into(),
                value: ItemBodyValue::Text(String::new()),
            }],
        })
        .await
        .unwrap();
    assert!(corrupted.receipt.durable && corrupted.receipt.applied);
    // Both an ordinary read and the original preparation replay retain the
    // storage failure, instead of classifying it as new invalid input.
    for error in [
        f.repo.read_turn(&key.item_id).await.unwrap_err(),
        f.repo
            .submit_input("input", &f.conversation.item_id, None, "解释🙂".into())
            .await
            .unwrap_err(),
    ] {
        let ConversationError::Platform(error) = error else {
            panic!("stored validation failure");
        };
        assert_eq!(error.code, weft_core::ErrorCode::DataLoss);
        assert!(matches!(
            std::error::Error::source(&error)
                .unwrap()
                .downcast_ref::<ConversationError>(),
            Some(ConversationError::Invalid("identifier"))
        ));
    }
    assert_eq!(
        f.client.item_body_get(key).await.unwrap(),
        corrupted.snapshot
    );
    f.owner.close().await.unwrap();
}

fn answer(snapshot: &TurnSnapshot) -> &str {
    match &ready(snapshot).entries[0].blocks[0].content {
        BlockContent::Text { text } => text,
        other => panic!("expected text block, got {other:?}"),
    }
}

async fn body_batches(client: &Client, key: &ItemBodyKey) -> Vec<ItemBodyImport> {
    let mut after = 0;
    let mut result = Vec::new();
    loop {
        let page = client
            .item_body_page(PageItemBody {
                key: key.clone(),
                after,
                limit: 64,
            })
            .await
            .unwrap();
        result.extend(page.entries.into_iter().map(|b| ItemBodyImport {
            key: b.key,
            schema_version: b.schema_version,
            batch_id: b.batch_id,
            bytes: b.bytes,
        }));
        if after == page.through || page.through == page.state.head {
            break;
        }
        after = page.through;
    }
    result
}

async fn import_body(client: &Client, key: &ItemBodyKey, entries: Vec<ItemBodyImport>) {
    let result = client
        .item_body_import_many(ImportItemBody {
            key: key.clone(),
            entries,
        })
        .await
        .unwrap();
    assert!(result.receipts.iter().all(|r| r.applied && r.durable));
}

#[tokio::test]
async fn role_turns_have_canonical_identity_causal_edges_and_metadata_only_pages() {
    let f = Fixture::open("sqlite::memory:").await;
    assert_eq!(
        f.input.turn.snapshot.record.input_digest.as_ref(),
        Some(&f.input.text_digest)
    );
    assert_eq!(
        f.assistant.snapshot.record.cause_item_id.as_ref(),
        Some(&f.input.turn.snapshot.record.key.item_id)
    );
    assert_ne!(f.key().item_id, source().turn_id);
    let first = f
        .repo
        .turns(&f.conversation.item_id, String::new(), 1)
        .await
        .unwrap();
    assert_eq!(first.entries.len(), 1);
    assert_eq!(first.entries[0].record.role, TurnRole::User);
    assert!(first.has_more);
    let second = f
        .repo
        .turns(&f.conversation.item_id, first.through, 1)
        .await
        .unwrap();
    assert_eq!(second.entries[0].record, f.assistant.snapshot.record);
    assert!(!second.has_more);
    let causal = f
        .client
        .item_query(QueryItems {
            space: f.repo.space().clone(),
            query: ItemQuery {
                scope: ItemQueryScope::Children {
                    parent: f.input.turn.snapshot.record.key.item_id.clone(),
                    relation: CAUSES_RELATION.into(),
                },
                predicate: ItemPredicate::Filter {
                    filter: ItemFilter {
                        types: vec![TURN_TYPE.into()],
                        properties: vec![],
                    },
                },
                order: vec![],
            },
            after: String::new(),
            limit: 8,
        })
        .await
        .unwrap();
    assert_eq!(causal.entries.len(), 1);
    assert_eq!(causal.entries[0].item.id, f.key().item_id);
    assert_eq!(causal.entries[0].edge.as_ref().unwrap().name, "Assistant");
    assert_eq!(
        causal.entries[0].edge.as_ref().unwrap().relation,
        CAUSES_RELATION
    );
    let membership = f
        .client
        .item_query(QueryItems {
            space: f.repo.space().clone(),
            query: ItemQuery {
                scope: ItemQueryScope::Children {
                    parent: f.conversation.item_id.clone(),
                    relation: CONTAINS_RELATION.into(),
                },
                predicate: ItemPredicate::Filter {
                    filter: ItemFilter {
                        types: vec![TURN_TYPE.into()],
                        properties: vec![],
                    },
                },
                order: vec![],
            },
            after: String::new(),
            limit: 8,
        })
        .await
        .unwrap();
    assert_eq!(membership.entries.len(), 2);
    for entry in &membership.entries {
        assert_eq!(entry.edge.as_ref().unwrap().name, entry.item.title);
        assert!(matches!(entry.item.title.as_str(), "User" | "Assistant"));
    }

    let retry = f
        .repo
        .submit_input("input", &f.conversation.item_id, None, "解释🙂".into())
        .await
        .unwrap();
    assert_eq!(
        retry.turn.snapshot.record.key,
        f.input.turn.snapshot.record.key
    );
    assert_eq!(
        retry.turn.snapshot.state.applied_version,
        f.input.turn.snapshot.state.applied_version
    );
    assert_eq!(retry.turn.publication, Publication::AlreadyApplied);
    assert!(
        f.repo
            .submit_input("input", &f.conversation.item_id, None, "changed".into())
            .await
            .is_err()
    );
    let retry = f
        .repo
        .begin_assistant(
            &f.conversation.item_id,
            f.input.turn.snapshot.record.key.item_id.clone(),
            source(),
        )
        .await
        .unwrap();
    assert_eq!(retry.snapshot.record.key, *f.key());
    assert_eq!(
        f.client
            .item_state(f.repo.space().clone())
            .await
            .unwrap()
            .item_count,
        7
    );
    let metadata = f
        .client
        .item_get(GetItem {
            space: f.repo.space().clone(),
            item_id: f.key().item_id.clone(),
        })
        .await
        .unwrap();
    assert_eq!(metadata.summary.kind, ItemContentKind::Structured);
    assert_eq!(metadata.summary.types, vec![TURN_TYPE]);
    let conversation = f
        .client
        .item_get(GetItem {
            space: f.repo.space().clone(),
            item_id: f.conversation.item_id.clone(),
        })
        .await
        .unwrap();
    assert_eq!(conversation.summary.kind, ItemContentKind::Metadata);
    assert_eq!(conversation.summary.types, vec![CONVERSATION_TYPE]);
    assert!(conversation.body_ref.is_none());
    assert_eq!(metadata.body_ref.as_deref(), Some(f.key().item_id.as_str()));
    assert!(!metadata.properties.contains_key("entries"));
    assert!(!metadata.properties.contains_key("history"));
    assert!(serde_json::to_vec(&metadata.properties).unwrap().len() < 1024);
    assert!(
        f.repo
            .turns(&f.conversation.item_id, String::new(), MAX_PAGE_SIZE + 1)
            .await
            .is_err()
    );
    f.owner.close().await.unwrap();
}

#[tokio::test]
async fn events_are_ordered_idempotent_and_sealed_with_unicode_text_deltas() {
    let f = Fixture::open("sqlite::memory:").await;
    let first = upsert(1, "你", TurnStatus::Running);
    f.repo
        .publish_events(&f.key().item_id, std::slice::from_ref(&first))
        .await
        .unwrap();
    let raw = f.client.item_body_get(f.key().clone()).await.unwrap();
    let second = delta(2, "🙂");
    let plan = prepare_events(
        &f.assistant.snapshot.record,
        &raw,
        f.owner.identity(),
        std::slice::from_ref(&second),
    )
    .unwrap();
    let request = plan.request.unwrap();
    assert_eq!(
        request.expected_version,
        Some(raw.state.applied_version.clone())
    );
    assert!(request.mutations.iter().any(
        |m| matches!(m, ItemBodyMutation::TextInsert { index: 1, text, path }
        if text == "🙂" && path.last() == Some(&ItemBodyPathSegment::Key("text".into())))
    ));
    assert!(
        !request
            .mutations
            .iter()
            .any(|m| matches!(m, ItemBodyMutation::MapSet { key, .. } if key == "entries"))
    );
    let applied = f.client.item_body_mutate(request.clone()).await.unwrap();
    let direct_retry = f.client.item_body_mutate(request).await.unwrap();
    assert!(direct_retry.receipt.duplicate);
    assert_eq!(direct_retry.receipt.sequence, applied.receipt.sequence);
    let repeated = f
        .repo
        .publish_events(&f.key().item_id, &[first.clone(), second.clone()])
        .await
        .unwrap();
    assert_eq!(answer(&repeated.snapshot), "你🙂");
    assert_eq!(repeated.publication, Publication::AlreadyApplied);
    assert_eq!(repeated.snapshot.state.head, applied.snapshot.state.head);
    assert!(matches!(
        f.repo
            .publish_events(&f.key().item_id, &[delta(4, "gap")])
            .await,
        Err(ConversationError::SequenceGap {
            expected: 3,
            actual: 4
        })
    ));
    let mut conflict = second.clone();
    conflict.changes = delta(2, "different").changes;
    assert!(matches!(
        f.repo.publish_events(&f.key().item_id, &[conflict]).await,
        Err(ConversationError::Conflict)
    ));

    let finish = event(
        3,
        vec![
            TurnChange::UpsertEntry {
                entry: entry("answer", "你🙂!", TurnStatus::Completed),
            },
            TurnChange::Finish {
                status: TurnStatus::Completed,
                error: None,
            },
        ],
    );
    let finished = f
        .repo
        .publish_events(&f.key().item_id, std::slice::from_ref(&finish))
        .await
        .unwrap();
    assert_eq!(answer(&finished.snapshot), "你🙂!");
    assert_eq!(ready(&finished.snapshot).status, TurnStatus::Completed);
    let retry = f
        .repo
        .publish_events(&f.key().item_id, &[first, second, finish])
        .await
        .unwrap();
    assert_eq!(retry.publication, Publication::AlreadyApplied);
    assert_eq!(retry.snapshot.state, finished.snapshot.state);
    assert!(matches!(
        f.repo
            .publish_events(&f.key().item_id, &[delta(4, "late")])
            .await,
        Err(ConversationError::Terminal)
    ));
    assert_eq!(
        f.repo.read_turn(&f.key().item_id).await.unwrap(),
        finished.snapshot
    );
    f.owner.close().await.unwrap();
}

#[tokio::test]
async fn tool_results_and_thoughts_keep_stable_internal_entries_without_more_items() {
    let f = Fixture::open("sqlite::memory:").await;
    let thought = Entry {
        entry_id: "thought".into(),
        source_item_id: Some("reasoning-item".into()),
        role: EntryRole::Assistant,
        tool_call_id: None,
        status: TurnStatus::Completed,
        blocks: vec![Block {
            block_id: "summary:0".into(),
            content: BlockContent::Thought {
                text: "思考".into(),
            },
        }],
    };
    let tool = Entry {
        entry_id: "tool-call".into(),
        source_item_id: Some("command-item".into()),
        role: EntryRole::Assistant,
        tool_call_id: Some("call-1".into()),
        status: TurnStatus::Running,
        blocks: vec![Block {
            block_id: "command".into(),
            content: BlockContent::Tool {
                name: "commandExecution".into(),
                status: TurnStatus::Running,
                input: ItemBodyValue::Map(BTreeMap::from([(
                    "argv".into(),
                    ItemBodyValue::List(vec![ItemBodyValue::Text("echo".into())]),
                )])),
                output: String::new(),
                result: ItemBodyValue::Null,
            },
        }],
    };
    f.repo
        .publish_events(
            &f.key().item_id,
            &[event(
                1,
                vec![
                    TurnChange::UpsertEntry { entry: thought },
                    TurnChange::UpsertEntry {
                        entry: tool.clone(),
                    },
                ],
            )],
        )
        .await
        .unwrap();
    f.repo
        .publish_events(
            &f.key().item_id,
            &[event(
                2,
                vec![TurnChange::AppendText {
                    entry_id: "tool-call".into(),
                    block_id: "command".into(),
                    text: "ok".into(),
                }],
            )],
        )
        .await
        .unwrap();
    let mut completed = tool;
    completed.status = TurnStatus::Completed;
    if let BlockContent::Tool {
        status,
        output,
        result,
        ..
    } = &mut completed.blocks[0].content
    {
        *status = TurnStatus::Completed;
        *output = "ok\n".into();
        *result = ItemBodyValue::Map(BTreeMap::from([(
            "exit_code".into(),
            ItemBodyValue::Integer(0),
        )]));
    }
    let result_entry = Entry {
        entry_id: "tool-result".into(),
        source_item_id: Some("result-item".into()),
        role: EntryRole::Tool,
        tool_call_id: Some("call-1".into()),
        status: TurnStatus::Completed,
        blocks: vec![Block {
            block_id: "result".into(),
            content: BlockContent::Text {
                text: "ok\n".into(),
            },
        }],
    };
    let result = f
        .repo
        .publish_events(
            &f.key().item_id,
            &[event(
                3,
                vec![
                    TurnChange::UpsertEntry {
                        entry: completed.clone(),
                    },
                    TurnChange::UpsertEntry {
                        entry: result_entry.clone(),
                    },
                    TurnChange::Finish {
                        status: TurnStatus::Completed,
                        error: None,
                    },
                ],
            )],
        )
        .await
        .unwrap();
    assert_eq!(ready(&result.snapshot).entries.len(), 3);
    assert_eq!(ready(&result.snapshot).entries[1], completed);
    assert_eq!(ready(&result.snapshot).entries[2], result_entry);
    assert_eq!(
        f.client
            .item_state(f.repo.space().clone())
            .await
            .unwrap()
            .item_count,
        7
    );
    let first = f.repo.entries(&f.key().item_id, None, 2).await.unwrap();
    assert_eq!(first.entries.len(), 2);
    let second = f
        .repo
        .entries(&f.key().item_id, first.next, 2)
        .await
        .unwrap();
    assert_eq!(second.entries, vec![result_entry]);
    assert!(second.next.is_none());
    f.owner.close().await.unwrap();
}

#[tokio::test]
async fn gaps_failed_batches_stale_indexes_wrong_sources_and_wrong_writers_do_not_write() {
    let f = Fixture::open("sqlite::memory:").await;
    let record = &f.assistant.snapshot.record;
    let raw = f.client.item_body_get(f.key().clone()).await.unwrap();
    assert!(matches!(
        prepare_events(
            record,
            &raw,
            "wrong-node",
            &[upsert(1, "a", TurnStatus::Running)]
        ),
        Err(ConversationError::WrongWriter)
    ));
    let mut wrong = upsert(1, "a", TurnStatus::Running);
    wrong.source.turn_id = "other-turn".into();
    assert!(matches!(
        f.repo.publish_events(&f.key().item_id, &[wrong]).await,
        Err(ConversationError::WrongSource)
    ));
    assert!(matches!(
        f.repo
            .publish_events(
                &f.key().item_id,
                &[upsert(1, "a", TurnStatus::Running), delta(3, "b")]
            )
            .await,
        Err(ConversationError::SequenceGap { .. })
    ));
    assert_eq!(f.client.item_body_get(f.key().clone()).await.unwrap(), raw);
    let events = vec![upsert(1, "a", TurnStatus::Running); MAX_EVENT_BATCH + 1];
    assert!(matches!(
        prepare_events(record, &raw, f.owner.identity(), &events),
        Err(ConversationError::Capacity)
    ));
    let left = prepare_events(
        record,
        &raw,
        f.owner.identity(),
        &[upsert(1, "left", TurnStatus::Running)],
    )
    .unwrap()
    .request
    .unwrap();
    let right = prepare_events(
        record,
        &raw,
        f.owner.identity(),
        &[upsert(1, "right", TurnStatus::Running)],
    )
    .unwrap()
    .request
    .unwrap();
    f.client.item_body_mutate(left).await.unwrap();
    assert!(f.client.item_body_mutate(right).await.is_err());
    assert_eq!(
        answer(&f.repo.read_turn(&f.key().item_id).await.unwrap()),
        "left"
    );
    let reader = Conversations::new(f.client.clone(), "conversation-test".into()).unwrap();
    assert!(matches!(
        reader
            .publish_events(&f.key().item_id, &[delta(2, "forged")])
            .await,
        Err(ConversationError::WrongWriter)
    ));
    assert!(matches!(
        f.repo
            .publish_events(
                &f.input.turn.snapshot.record.key.item_id,
                &[delta(1, "edit input")]
            )
            .await,
        Err(ConversationError::Terminal)
    ));
    f.owner.close().await.unwrap();
}

#[tokio::test]
async fn metadata_only_empty_map_and_body_first_replication_are_distinct() {
    let f = Fixture::open("sqlite::memory:").await;
    let peer = Owner::open("sqlite::memory:").await.unwrap();
    let client = Client::direct(peer.clone());
    let reader = Conversations::for_owner(peer.clone(), "conversation-test".into()).unwrap();
    organization(&f.client, &client, f.repo.space()).await;
    let page = reader
        .turns(&f.conversation.item_id, String::new(), 8)
        .await
        .unwrap();
    assert_eq!(page.entries.len(), 2);
    let missing = reader.read_turn(&f.key().item_id).await.unwrap();
    assert_eq!(
        missing.content,
        TurnContent::Unavailable(ItemBodyAvailability::NotLoaded)
    );
    assert!(matches!(
        reader
            .publish_events(&f.key().item_id, &[upsert(1, "bad", TurnStatus::Running)])
            .await,
        Err(ConversationError::WrongWriter)
    ));
    let batches = body_batches(&f.client, f.key()).await;
    assert!(batches.len() >= 2);
    import_body(&client, f.key(), vec![batches[0].clone()]).await;
    assert_eq!(
        reader.read_turn(&f.key().item_id).await.unwrap().content,
        TurnContent::Preparing
    );
    import_body(&client, f.key(), batches.clone()).await;
    assert!(matches!(
        reader.read_turn(&f.key().item_id).await.unwrap().content,
        TurnContent::Ready(_)
    ));

    let body_first = Owner::open("sqlite::memory:").await.unwrap();
    let body_client = Client::direct(body_first.clone());
    import_body(&body_client, f.key(), batches).await;
    let raw = body_client.item_body_get(f.key().clone()).await.unwrap();
    assert!(matches!(
        project_body(&f.assistant.snapshot.record, &raw).unwrap(),
        TurnContent::Ready(_)
    ));
    organization(&f.client, &body_client, f.repo.space()).await;
    let body_reader = Conversations::new(body_client, "conversation-test".into()).unwrap();
    assert_eq!(
        ready(&body_reader.read_turn(&f.key().item_id).await.unwrap()),
        ready(&f.assistant.snapshot)
    );
    body_first.close().await.unwrap();
    peer.close().await.unwrap();
    f.owner.close().await.unwrap();
}

#[tokio::test]
async fn durable_event_receipts_survive_reopen_and_sync() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("conversation.sqlite");
    let url = format!("sqlite://{}?mode=rwc", path.display());
    let f = Fixture::open(&url).await;
    let key = f.key().clone();
    let first = upsert(1, "saved", TurnStatus::Running);
    let original = f
        .repo
        .publish_events(&key.item_id, std::slice::from_ref(&first))
        .await
        .unwrap();
    let identity = f.owner.identity().to_owned();
    f.owner.close().await.unwrap();
    drop(f);
    let owner = Owner::open(&url).await.unwrap();
    assert_eq!(owner.identity(), identity);
    let repo = Conversations::for_owner(owner.clone(), "conversation-test".into()).unwrap();
    let repeated = repo
        .publish_events(&key.item_id, std::slice::from_ref(&first))
        .await
        .unwrap();
    assert_eq!(repeated.publication, Publication::AlreadyApplied);
    assert_eq!(repeated.snapshot, original.snapshot);
    let second = repo
        .publish_events(&key.item_id, &[delta(2, " after reopen")])
        .await
        .unwrap();
    assert_eq!(answer(&second.snapshot), "saved after reopen");

    let peer = Owner::open("sqlite::memory:").await.unwrap();
    let source = Client::direct(owner.clone());
    let target = Client::direct(peer.clone());
    organization(&source, &target, repo.space()).await;
    import_body(&target, &key, body_batches(&source, &key).await).await;
    let raw = target.item_body_get(key.clone()).await.unwrap();
    let plan = prepare_events(
        &second.snapshot.record,
        &raw,
        owner.identity(),
        &[first, delta(2, " after reopen")],
    )
    .unwrap();
    assert_eq!(plan.duplicate_events, 2);
    assert!(plan.request.is_none());
    peer.close().await.unwrap();
    owner.close().await.unwrap();
}

#[tokio::test]
async fn unfinished_success_is_rejected_and_interruption_seals_partial_output() {
    let f = Fixture::open("sqlite::memory:").await;
    f.repo
        .publish_events(
            &f.key().item_id,
            &[upsert(1, "partial", TurnStatus::Running)],
        )
        .await
        .unwrap();
    assert!(matches!(
        f.repo
            .publish_events(
                &f.key().item_id,
                &[event(
                    2,
                    vec![TurnChange::Finish {
                        status: TurnStatus::Completed,
                        error: None
                    }]
                )]
            )
            .await,
        Err(ConversationError::Invalid("unfinished entry"))
    ));
    let result = f
        .repo
        .publish_events(
            &f.key().item_id,
            &[event(
                2,
                vec![TurnChange::Finish {
                    status: TurnStatus::Interrupted,
                    error: None,
                }],
            )],
        )
        .await
        .unwrap();
    assert_eq!(ready(&result.snapshot).status, TurnStatus::Interrupted);
    assert_eq!(
        ready(&result.snapshot).entries[0].status,
        TurnStatus::Interrupted
    );
    assert_eq!(answer(&result.snapshot), "partial");
    f.owner.close().await.unwrap();
}

fn running_tool_observation(role: EntryRole) -> Entry {
    Entry {
        entry_id: format!("observed-{role:?}"),
        source_item_id: Some("source-tool".into()),
        role,
        tool_call_id: Some("source-tool".into()),
        status: TurnStatus::Running,
        blocks: vec![Block {
            block_id: "tool".into(),
            content: BlockContent::Tool {
                name: "commandExecution".into(),
                status: TurnStatus::Running,
                input: ItemBodyValue::Null,
                output: "last observed output".into(),
                result: ItemBodyValue::Null,
            },
        }],
    }
}

#[tokio::test]
async fn completed_turn_retains_running_tool_facts_without_allowing_more_events() {
    let f = Fixture::open("sqlite::memory:").await;
    let entries = vec![
        running_tool_observation(EntryRole::Assistant),
        running_tool_observation(EntryRole::Tool),
        entry("answer", "final answer", TurnStatus::Completed),
    ];
    f.repo
        .publish_events(
            &f.key().item_id,
            &[event(
                1,
                entries
                    .iter()
                    .cloned()
                    .map(|entry| TurnChange::UpsertEntry { entry })
                    .collect(),
            )],
        )
        .await
        .unwrap();
    let terminal = event(
        2,
        vec![TurnChange::Finish {
            status: TurnStatus::Completed,
            error: None,
        }],
    );
    let finished = f
        .repo
        .publish_events(&f.key().item_id, std::slice::from_ref(&terminal))
        .await
        .unwrap();
    let body = ready(&finished.snapshot);
    assert_eq!(body.status, TurnStatus::Completed);
    assert_eq!(body.entries, entries);
    assert_eq!(body.next_sequence, 3);
    assert_eq!(
        f.repo.read_turn(&f.key().item_id).await.unwrap(),
        finished.snapshot
    );
    let duplicate = f
        .repo
        .publish_events(&f.key().item_id, &[terminal])
        .await
        .unwrap();
    assert_eq!(duplicate.publication, Publication::AlreadyApplied);
    assert_eq!(duplicate.snapshot, finished.snapshot);
    assert!(matches!(
        f.repo
            .publish_events(
                &f.key().item_id,
                &[event(
                    3,
                    vec![TurnChange::AppendText {
                        entry_id: entries[1].entry_id.clone(),
                        block_id: "tool".into(),
                        text: "late output".into(),
                    }]
                )]
            )
            .await,
        Err(ConversationError::Terminal)
    ));
    assert_eq!(
        f.repo.read_turn(&f.key().item_id).await.unwrap(),
        finished.snapshot
    );
    // The entry and its tool block still have separate observed states. The
    // existing rule forbidding a terminal entry with a running block remains.
    let mut false_completion = entries[0].clone();
    false_completion.status = TurnStatus::Completed;
    assert!(matches!(
        false_completion.validate(TurnRole::Assistant),
        Err(ConversationError::Invalid("tool state"))
    ));
    let mut invalid = f.client.item_body_get(f.key().clone()).await.unwrap();
    let Some(ItemBodyValue::Map(root)) = &mut invalid.structured else {
        panic!("structured turn")
    };
    let Some(ItemBodyValue::List(entries)) = root.get_mut("entries") else {
        panic!("turn entries")
    };
    let ItemBodyValue::Map(entry) = &mut entries[0] else {
        panic!("tool entry")
    };
    entry.insert("status".into(), ItemBodyValue::Text("completed".into()));
    // Projection validates persisted data, so it retains the domain reason as
    // the source of DataLoss instead of rejecting new caller input.
    let error = project_body(&finished.snapshot.record, &invalid).unwrap_err();
    let ConversationError::Platform(error) = error else {
        panic!("stored tool validation failure: {error:?}");
    };
    assert_eq!(error.code, weft_core::ErrorCode::DataLoss);
    assert!(matches!(
        std::error::Error::source(&error)
            .unwrap()
            .downcast_ref::<ConversationError>(),
        Some(ConversationError::Invalid("tool state"))
    ));
    f.owner.close().await.unwrap();
}

#[tokio::test]
async fn completion_tool_exception_does_not_cover_text_thought_empty_or_mixed_entries() {
    let tool = running_tool_observation(EntryRole::Assistant);
    let mut text = entry("text", "unfinished", TurnStatus::Running);
    text.tool_call_id = Some("claimed-call".into());
    let mut thought = text.clone();
    thought.blocks[0].content = BlockContent::Thought {
        text: "unfinished thought".into(),
    };
    let mut empty = tool.clone();
    empty.blocks.clear();
    let mut mixed = tool.clone();
    mixed.blocks.push(text.blocks[0].clone());
    let mut uncorrelated = text.clone();
    uncorrelated.tool_call_id = None;
    let mut terminal_tool = tool.clone();
    let BlockContent::Tool { status, .. } = &mut terminal_tool.blocks[0].content else {
        panic!("tool block")
    };
    *status = TurnStatus::Completed;
    for entry in [text, thought, empty, mixed, uncorrelated, terminal_tool] {
        let f = Fixture::open("sqlite::memory:").await;
        let prior = f
            .repo
            .publish_events(
                &f.key().item_id,
                &[event(1, vec![TurnChange::UpsertEntry { entry }])],
            )
            .await
            .unwrap();
        assert!(matches!(
            f.repo
                .publish_events(
                    &f.key().item_id,
                    &[event(
                        2,
                        vec![TurnChange::Finish {
                            status: TurnStatus::Completed,
                            error: None,
                        }]
                    )]
                )
                .await,
            Err(ConversationError::Invalid("unfinished entry"))
        ));
        assert_eq!(
            f.repo.read_turn(&f.key().item_id).await.unwrap(),
            prior.snapshot
        );
        let mut invalid = f.client.item_body_get(f.key().clone()).await.unwrap();
        let Some(ItemBodyValue::Map(root)) = &mut invalid.structured else {
            panic!("structured turn")
        };
        root.insert("status".into(), ItemBodyValue::Text("completed".into()));
        assert!(matches!(
            project_body(&prior.snapshot.record, &invalid),
            Err(ConversationError::Schema)
        ));
        f.owner.close().await.unwrap();
    }
    let mut missing_identity = tool;
    missing_identity.tool_call_id = None;
    assert!(matches!(
        missing_identity.validate(TurnRole::Assistant),
        Err(ConversationError::Invalid("tool state"))
    ));
}

#[tokio::test]
async fn entry_cursors_are_versioned_and_unknown_schema_is_never_overwritten() {
    let f = Fixture::open("sqlite::memory:").await;
    f.repo
        .publish_events(
            &f.key().item_id,
            &[event(
                1,
                vec![
                    TurnChange::UpsertEntry {
                        entry: entry("one", "1", TurnStatus::Running),
                    },
                    TurnChange::UpsertEntry {
                        entry: entry("two", "2", TurnStatus::Running),
                    },
                ],
            )],
        )
        .await
        .unwrap();
    let page = f.repo.entries(&f.key().item_id, None, 1).await.unwrap();
    assert_eq!(page.entries.len(), 1);
    f.repo
        .publish_events(
            &f.key().item_id,
            &[event(
                2,
                vec![TurnChange::AppendText {
                    entry_id: "one".into(),
                    block_id: "text".into(),
                    text: "a".into(),
                }],
            )],
        )
        .await
        .unwrap();
    assert!(matches!(
        f.repo.entries(&f.key().item_id, page.next, 1).await,
        Err(ConversationError::StaleCursor)
    ));
    let raw = f.client.item_body_get(f.key().clone()).await.unwrap();
    let changed = f
        .client
        .item_body_mutate(MutateItemBody {
            key: f.key().clone(),
            command_id: "unsupported-schema".into(),
            expected_version: Some(raw.state.applied_version),
            mutations: vec![ItemBodyMutation::MapSet {
                path: vec![],
                key: "schema_version".into(),
                value: ItemBodyValue::Integer(99),
            }],
        })
        .await
        .unwrap();
    assert!(matches!(
        f.repo.read_turn(&f.key().item_id).await,
        Err(ConversationError::Schema)
    ));
    assert!(matches!(
        f.repo
            .publish_events(
                &f.key().item_id,
                &[event(
                    3,
                    vec![TurnChange::Finish {
                        status: TurnStatus::Interrupted,
                        error: None
                    }]
                )]
            )
            .await,
        Err(ConversationError::Schema)
    ));
    assert_eq!(
        f.client.item_body_get(f.key().clone()).await.unwrap(),
        changed.snapshot
    );
    f.owner.close().await.unwrap();
}

#[tokio::test]
async fn tool_list_reconciliation_reclaims_old_tail_before_growing_retained_text() {
    let f = Fixture::open("sqlite::memory:").await;
    let mut original = Entry {
        entry_id: "tool".into(),
        source_item_id: Some("tool-item".into()),
        role: EntryRole::Assistant,
        tool_call_id: Some("call".into()),
        status: TurnStatus::Running,
        blocks: vec![Block {
            block_id: "tool".into(),
            content: BlockContent::Tool {
                name: "tool".into(),
                status: TurnStatus::Running,
                input: ItemBodyValue::List(vec![
                    ItemBodyValue::Text("old".into()),
                    ItemBodyValue::Text("discarded".into()),
                ]),
                output: String::new(),
                result: ItemBodyValue::Null,
            },
        }],
    };
    f.repo
        .publish_events(
            &f.key().item_id,
            &[event(
                1,
                vec![TurnChange::UpsertEntry {
                    entry: original.clone(),
                }],
            )],
        )
        .await
        .unwrap();
    if let BlockContent::Tool { input, .. } = &mut original.blocks[0].content {
        *input = ItemBodyValue::List(vec![ItemBodyValue::Text("larger retained text".into())]);
    }
    let raw = f.client.item_body_get(f.key().clone()).await.unwrap();
    let normalized = event(
        2,
        vec![TurnChange::UpsertEntry {
            entry: original.clone(),
        }],
    );
    let request = prepare_events(
        &f.assistant.snapshot.record,
        &raw,
        f.owner.identity(),
        &[normalized],
    )
    .unwrap()
    .request
    .unwrap();
    let reclaimed = request
        .mutations
        .iter()
        .position(|m| {
            matches!(m,
        ItemBodyMutation::ListDelete { path, index: 1, len: 1 }
        if path.last() == Some(&ItemBodyPathSegment::Key("input".into())))
        })
        .unwrap();
    let growth = request
        .mutations
        .iter()
        .position(|m| {
            matches!(m,
        ItemBodyMutation::TextInsert { text, .. } if text == "larger retained text")
        })
        .unwrap();
    assert!(
        reclaimed < growth,
        "obsolete data must be removed before growth across raw frontiers"
    );
    f.client.item_body_mutate(request).await.unwrap();
    let snapshot = f.repo.read_turn(&f.key().item_id).await.unwrap();
    assert_eq!(ready(&snapshot).entries, vec![original]);
    f.owner.close().await.unwrap();
}

#[tokio::test]
async fn bounded_terminal_publication_resumes_exact_event_after_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        dir.path().join("terminal.sqlite").display()
    );
    let f = Fixture::open(&url).await;
    let entries: Vec<_> = (0..64)
        .map(|index| Entry {
            entry_id: format!("tool-{index}"),
            source_item_id: Some(format!("source-{index}")),
            role: if index % 2 == 0 {
                EntryRole::Assistant
            } else {
                EntryRole::Tool
            },
            tool_call_id: Some(format!("call-{}", index / 2)),
            status: if index == 0 {
                TurnStatus::Completed
            } else {
                TurnStatus::Running
            },
            // A full 128-block entry also has to fit a single bounded seal.
            blocks: (0..if index == 1 { MAX_ENTRY_BLOCKS } else { 1 })
                .map(|block| Block {
                    block_id: format!("block-{block}"),
                    content: BlockContent::Tool {
                        name: "fileChange".into(),
                        status: if index == 0 {
                            TurnStatus::Completed
                        } else {
                            TurnStatus::Running
                        },
                        input: ItemBodyValue::Null,
                        output: format!("partial-{index}-{block}🙂"),
                        result: if index == 0 {
                            ItemBodyValue::Integer(0)
                        } else {
                            ItemBodyValue::Null
                        },
                    },
                })
                .collect(),
        })
        .collect();
    let started = event(
        1,
        entries
            .iter()
            .cloned()
            .map(|entry| TurnChange::UpsertEntry { entry })
            .collect(),
    );
    f.repo
        .publish_events(&f.key().item_id, &[started])
        .await
        .unwrap();
    let key = f.key().clone();
    let record = f.assistant.snapshot.record.clone();
    let raw = f.client.item_body_get(key.clone()).await.unwrap();
    let terminal = event(
        2,
        vec![
            TurnChange::AppendText {
                entry_id: "tool-3".into(),
                block_id: "block-0".into(),
                text: " once".into(),
            },
            TurnChange::Finish {
                status: TurnStatus::Interrupted,
                error: Some("cancelled".into()),
            },
        ],
    );
    let mut invalid = terminal.clone();
    invalid.changes.push(TurnChange::AppendText {
        entry_id: "tool-3".into(),
        block_id: "block-0".into(),
        text: "late".into(),
    });
    assert!(matches!(
        prepare_events(&record, &raw, f.owner.identity(), &[invalid]),
        Err(ConversationError::Terminal)
    ));
    assert_eq!(f.client.item_body_get(key.clone()).await.unwrap(), raw);
    let plan = prepare_events(
        &record,
        &raw,
        f.owner.identity(),
        std::slice::from_ref(&terminal),
    )
    .unwrap();
    assert!(plan.has_more);
    assert_eq!(plan.applied_events, 0);
    let request = plan.request.unwrap();
    assert!(request.mutations.len() <= MAX_ITEM_BODY_MUTATIONS);
    let partial = f.client.item_body_mutate(request.clone()).await.unwrap();
    assert_eq!(
        project_body(&record, &partial.snapshot).unwrap(),
        TurnContent::Preparing
    );
    let ItemBodyValue::Map(fields) = partial.snapshot.structured.as_ref().unwrap() else {
        panic!("root map")
    };
    assert_eq!(fields["next_sequence"], ItemBodyValue::Integer(2));
    let ItemBodyValue::Map(segments) = &fields["event_segments"] else {
        panic!("receipt segments")
    };
    assert_eq!(segments.len(), 1);
    assert!(matches!(&segments["1"], ItemBodyValue::Map(events) if events.len() == 1));
    assert_eq!(
        f.repo
            .entries(&key.item_id, None, 128)
            .await
            .unwrap()
            .entries
            .len(),
        0
    );
    assert!(
        f.repo
            .entries(&key.item_id, None, 128)
            .await
            .unwrap()
            .preparing
    );
    let retry = f.client.item_body_mutate(request).await.unwrap();
    assert!(retry.receipt.duplicate);
    assert_eq!(retry.snapshot, partial.snapshot);
    let mut conflict = terminal.clone();
    conflict.changes[0] = TurnChange::AppendText {
        entry_id: "tool-3".into(),
        block_id: "block-0".into(),
        text: " changed".into(),
    };
    assert!(matches!(
        prepare_events(&record, &partial.snapshot, f.owner.identity(), &[conflict]),
        Err(ConversationError::Conflict)
    ));
    assert!(matches!(
        prepare_events(
            &record,
            &partial.snapshot,
            f.owner.identity(),
            &[event(3, terminal.changes.clone())]
        ),
        Err(ConversationError::Conflict)
    ));
    f.owner.close().await.unwrap();
    drop(f);

    let owner = Owner::open(&url).await.unwrap();
    let client = Client::direct(owner.clone());
    let repo = Conversations::for_owner(owner.clone(), "conversation-test".into()).unwrap();
    let mut commands = 1;
    loop {
        let snapshot = client.item_body_get(key.clone()).await.unwrap();
        let plan = prepare_events(
            &record,
            &snapshot,
            owner.identity(),
            std::slice::from_ref(&terminal),
        )
        .unwrap();
        let request = plan.request.unwrap();
        assert!(request.mutations.len() <= MAX_ITEM_BODY_MUTATIONS);
        let applied = client.item_body_mutate(request).await.unwrap();
        commands += 1;
        if !plan.has_more {
            break;
        }
        assert_eq!(plan.applied_events, 0);
        assert_eq!(
            project_body(&record, &applied.snapshot).unwrap(),
            TurnContent::Preparing
        );
        assert!(
            commands < 10,
            "resumption must make bounded forward progress"
        );
    }
    assert!(commands >= 3);
    let finished = repo.read_turn(&key.item_id).await.unwrap();
    let body = ready(&finished);
    assert_eq!(body.status, TurnStatus::Interrupted);
    assert_eq!(body.error.as_deref(), Some("cancelled"));
    assert_eq!(body.next_sequence, 3);
    assert_eq!(body.entries.len(), 64);
    assert_eq!(body.entries[0], entries[0]);
    for (index, entry) in body.entries.iter().enumerate().skip(1) {
        assert_eq!(entry.status, TurnStatus::Interrupted);
        for (block_index, block) in entry.blocks.iter().enumerate() {
            let BlockContent::Tool { status, output, .. } = &block.content else {
                panic!("tool")
            };
            assert_eq!(*status, TurnStatus::Interrupted);
            let suffix = if index == 3 { " once" } else { "" };
            assert_eq!(output, &format!("partial-{index}-{block_index}🙂{suffix}"));
        }
    }
    let repeated = repo
        .publish_events(&key.item_id, &[terminal])
        .await
        .unwrap();
    assert_eq!(repeated.publication, Publication::AlreadyApplied);
    assert_eq!(repeated.snapshot, finished);
    assert!(matches!(
        repo.publish_events(
            &key.item_id,
            &[event(
                3,
                vec![TurnChange::Finish {
                    status: TurnStatus::Failed,
                    error: None,
                }]
            )]
        )
        .await,
        Err(ConversationError::Terminal)
    ));
    owner.close().await.unwrap();
}

/// Printable, deterministic high-entropy text keeps the real raw command larger
/// than Weft's 2 MiB chunk bound even when its wire encoding compresses strings.
fn large_text() -> String {
    let mut state = 0x716ac0de98b5d329u64;
    (0..3 * 1024 * 1024)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (b'!' + (state % 94) as u8) as char
        })
        .collect()
}

#[tokio::test]
async fn ready_raw_prefixes_remain_preparing_until_the_publication_marker_arrives() {
    let f = Fixture::open("sqlite::memory:").await;
    let text = large_text();
    let input = f
        .repo
        .submit_input("large-input", &f.conversation.item_id, None, text.clone())
        .await
        .unwrap();
    f.repo
        .publish_events(&f.key().item_id, &[upsert(1, &text, TurnStatus::Running)])
        .await
        .unwrap();
    let peer = Owner::open("sqlite::memory:").await.unwrap();
    let client = Client::direct(peer.clone());
    let reader = Conversations::new(client.clone(), "conversation-test".into()).unwrap();
    organization(&f.client, &client, f.repo.space()).await;
    for record in [&input.turn.snapshot.record, &f.assistant.snapshot.record] {
        let batches = body_batches(&f.client, &record.key).await;
        assert!(
            batches.len() >= 3,
            "fixture must exercise real raw splitting"
        );
        let mut saw_prefix = false;
        let mut saw_missing_root = false;
        for batch in &batches {
            import_body(&client, &record.key, vec![batch.clone()]).await;
            let raw = client.item_body_get(record.key.clone()).await.unwrap();
            assert_eq!(raw.state.availability, ItemBodyAvailability::Ready);
            assert_eq!(raw.state.pending, 0);
            let ItemBodyValue::Map(fields) = raw.structured.as_ref().unwrap() else {
                panic!("root map")
            };
            if fields.get("publication_ready") == Some(&ItemBodyValue::Bool(false)) {
                saw_prefix = true;
                saw_missing_root |= fields.len() < 10;
                assert_eq!(project_body(record, &raw).unwrap(), TurnContent::Preparing);
                assert_eq!(
                    reader.read_turn(&record.key.item_id).await.unwrap().content,
                    TurnContent::Preparing
                );
                if record.role == TurnRole::Assistant {
                    assert!(matches!(
                        prepare_events(
                            record,
                            &raw,
                            f.owner.identity(),
                            &[upsert(1, &text, TurnStatus::Running)]
                        ),
                        Err(ConversationError::Preparing)
                    ));
                }
                if fields.len() < 10 {
                    let mut falsely_closed = raw.clone();
                    let Some(ItemBodyValue::Map(fields)) = &mut falsely_closed.structured else {
                        unreachable!()
                    };
                    fields.insert("publication_ready".into(), ItemBodyValue::Bool(true));
                    assert!(matches!(
                        project_body(record, &falsely_closed),
                        Err(ConversationError::Schema)
                    ));
                }
                let mut unsupported = raw.clone();
                let Some(ItemBodyValue::Map(fields)) = &mut unsupported.structured else {
                    unreachable!()
                };
                fields.insert("schema_version".into(), ItemBodyValue::Integer(99));
                assert!(matches!(
                    project_body(record, &unsupported),
                    Err(ConversationError::Schema)
                ));
            }
        }
        assert!(saw_prefix);
        if record.role == TurnRole::User {
            assert!(saw_missing_root);
        }
        let final_snapshot = reader.read_turn(&record.key.item_id).await.unwrap();
        assert_eq!(answer(&final_snapshot), text);
        import_body(&client, &record.key, batches).await;
        assert_eq!(
            reader.read_turn(&record.key.item_id).await.unwrap(),
            final_snapshot
        );
    }
    peer.close().await.unwrap();
    f.owner.close().await.unwrap();
}

#[tokio::test]
async fn writer_schema_reopens_with_the_same_formal_relation_items() {
    use weft_core::items::{RELATION_SCHEMA_TYPE, SCHEMA_DEFINITION_PROPERTY};
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("schema.sqlite").display());
    let mut previous = None;
    for _ in 0..2 {
        let owner = Owner::open(&url).await.unwrap();
        let repo = Conversations::for_owner(owner.clone(), "schema-boot".into()).unwrap();
        repo.install_schema().await.unwrap();
        let result = owner
            .item_query(QueryItems {
                space: repo.space().clone(),
                query: ItemQuery {
                    scope: ItemQueryScope::All,
                    predicate: ItemPredicate::Filter {
                        filter: ItemFilter {
                            types: vec![RELATION_SCHEMA_TYPE.into()],
                            properties: vec![],
                        },
                    },
                    order: vec![],
                },
                after: String::new(),
                limit: 3,
            })
            .await
            .unwrap();
        let mut definitions = BTreeMap::new();
        for entry in result.entries {
            let item = owner
                .item_get(GetItem {
                    space: repo.space().clone(),
                    item_id: entry.item.id.clone(),
                })
                .await
                .unwrap();
            let declaration = &item.properties[SCHEMA_DEFINITION_PROPERTY];
            definitions.insert(
                declaration["name"].as_str().unwrap().to_owned(),
                entry.item.id,
            );
        }
        assert_eq!(
            definitions.keys().map(String::as_str).collect::<Vec<_>>(),
            [CAUSES_RELATION, CONTAINS_RELATION]
        );
        assert!(!result.has_more);
        if let Some(saved) = previous.as_ref() {
            assert_eq!(saved, &definitions);
        }
        previous = Some(definitions);
        owner.close().await.unwrap();
    }
}
