//! Real body publication crosses the former lifetime limit without losing receipts.

use super::*;
use std::time::Duration;
use weft_core::items::{
    ItemBodySnapshot, MAX_ITEM_BODY_BYTES, MAX_ITEM_BODY_NODES, MAX_ITEM_BODY_PROJECTION_BYTES,
};

fn segments(snapshot: &ItemBodySnapshot) -> &BTreeMap<String, ItemBodyValue> {
    let Some(ItemBodyValue::Map(fields)) = &snapshot.structured else {
        panic!("body map")
    };
    assert_eq!(fields["schema_version"], ItemBodyValue::Integer(2));
    let ItemBodyValue::Map(segments) = &fields["event_segments"] else {
        panic!("receipt segments")
    };
    segments
}

fn rows(segment: &ItemBodyValue) -> &BTreeMap<String, ItemBodyValue> {
    let ItemBodyValue::Map(receipts) = segment else {
        panic!("receipt map")
    };
    receipts
}

fn original(sequence: u64) -> SourceEvent {
    let text = format!("{sequence};");
    if sequence == 1 {
        upsert(sequence, &text, TurnStatus::Running)
    } else {
        delta(sequence, &text)
    }
}

async fn publish_prefix(fixture: &Fixture, through: u64) {
    for first in (1..=through).step_by(MAX_EVENT_BATCH) {
        let events: Vec<_> = (first..=(first + MAX_EVENT_BATCH as u64 - 1).min(through))
            .map(original)
            .collect();
        fixture
            .repo
            .publish_events(&fixture.key().item_id, &events)
            .await
            .unwrap();
    }
}

fn assert_receipt(snapshot: &ItemBodySnapshot, event: &SourceEvent) {
    let start = ((event.sequence - 1) / 4096) * 4096 + 1;
    let receipt = &rows(&segments(snapshot)[&start.to_string()])[&event.event_id];
    let fields = rows(receipt);
    assert_eq!(
        fields["sequence"],
        ItemBodyValue::Integer(event.sequence as i64)
    );
    assert_eq!(
        fields["digest"],
        ItemBodyValue::Text(
            blake3::hash(&serde_json::to_vec(event).unwrap())
                .to_hex()
                .to_string()
        )
    );
}

#[tokio::test]
async fn receipt_segments_cross_4070_plus_32_and_replay_after_reopen_and_sync() {
    // This new workload has its own finite observation bound. Existing test and
    // production deadlines are unchanged; this does not invoke a model provider.
    tokio::time::timeout(Duration::from_secs(90), Box::pin(cross_and_reopen()))
        .await
        .unwrap();
}

async fn cross_and_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("receipts.db").display());
    let f = Fixture::open(&url).await;
    publish_prefix(&f, 4070).await;
    let key = f.key().clone();
    let record = f.assistant.snapshot.record.clone();
    let before = f.client.item_body_get(key.clone()).await.unwrap();
    assert_eq!(rows(&segments(&before)["1"]).len(), 4070);
    assert_boundary_mutation_budget(&record, &before, f.owner.identity());
    let crossing: Vec<_> = (4071..=4102).map(original).collect();
    let mut invalid = crossing.clone();
    invalid.last_mut().unwrap().sequence = 4103;
    assert!(matches!(
        f.repo.publish_events(&key.item_id, &invalid).await,
        Err(ConversationError::SequenceGap {
            expected: 4102,
            actual: 4103,
        })
    ));
    // Even a valid prefix crossing into segment 4097 cannot leak from a batch
    // whose final original event is invalid.
    assert_eq!(f.client.item_body_get(key.clone()).await.unwrap(), before);
    let plan = prepare_events(&record, &before, f.owner.identity(), &crossing).unwrap();
    assert_eq!(
        (plan.applied_events, plan.duplicate_events, plan.has_more),
        (32, 0, false)
    );
    let request = plan.request.unwrap();
    // 32 text changes, 32 receipts, one new segment, four publication markers.
    assert_eq!(request.mutations.len(), 69);
    assert!(request.mutations.len() <= MAX_ITEM_BODY_MUTATIONS);
    assert_eq!(
        request
            .mutations
            .iter()
            .filter(|mutation| matches!(mutation,
        ItemBodyMutation::MapSet { path, key, value: ItemBodyValue::Map(fields) }
        if path == &[ItemBodyPathSegment::Key("event_segments".into())]
            && key == "4097" && fields.is_empty()))
            .count(),
        1
    );
    let published = f
        .repo
        .publish_events(&key.item_id, &crossing)
        .await
        .unwrap();
    assert_eq!(ready(&published.snapshot).next_sequence, 4103);
    let raw = f.client.item_body_get(key.clone()).await.unwrap();
    assert_eq!(segments(&raw).len(), 2);
    assert_eq!(rows(&segments(&raw)["1"]).len(), 4096);
    assert_eq!(rows(&segments(&raw)["4097"]).len(), 6);
    for sequence in [1, 4070, 4096, 4097, 4102] {
        assert_receipt(&raw, &original(sequence));
    }
    assert_invalid_segments(&record, &raw);
    let sealed = segments(&raw)["1"].clone();
    f.repo
        .publish_events(&key.item_id, &[original(4103)])
        .await
        .unwrap();
    let terminal = event(
        4104,
        vec![
            TurnChange::CompleteEntry {
                entry_id: "answer".into(),
                status: TurnStatus::Completed,
            },
            TurnChange::Finish {
                status: TurnStatus::Completed,
                error: None,
            },
        ],
    );
    let finished = f
        .repo
        .publish_events(&key.item_id, std::slice::from_ref(&terminal))
        .await
        .unwrap();
    assert_eq!(ready(&finished.snapshot).status, TurnStatus::Completed);
    assert_eq!(
        answer(&finished.snapshot),
        (1..=4103).map(|n| format!("{n};")).collect::<String>()
    );
    assert_eq!(
        segments(&f.client.item_body_get(key.clone()).await.unwrap())["1"],
        sealed
    );
    let identity = f.owner.identity().to_owned();
    f.owner.close().await.unwrap();
    drop(f);

    let owner = Owner::open(&url).await.unwrap();
    assert_eq!(owner.identity(), identity);
    let client = Client::direct(owner.clone());
    let repo = Conversations::for_owner(owner.clone(), "conversation-test".into()).unwrap();
    let mut replay: Vec<_> = [1, 4070, 4096, 4097, 4102, 4103]
        .into_iter()
        .map(original)
        .collect();
    replay.push(terminal);
    let repeated = repo.publish_events(&key.item_id, &replay).await.unwrap();
    assert_eq!(repeated.publication, Publication::AlreadyApplied);
    assert_eq!(repeated.snapshot, finished.snapshot);
    for sequence in [1, 4096, 4097] {
        let mut changed = original(sequence);
        changed.changes = vec![TurnChange::AppendText {
            entry_id: "answer".into(),
            block_id: "text".into(),
            text: "changed".into(),
        }];
        assert!(matches!(
            repo.publish_events(&key.item_id, &[changed]).await,
            Err(ConversationError::Conflict)
        ));
        let mut changed = original(sequence);
        changed.sequence = 4105;
        assert!(matches!(
            repo.publish_events(&key.item_id, &[changed]).await,
            Err(ConversationError::Conflict)
        ));
    }
    assert!(matches!(
        repo.publish_events(&key.item_id, &[original(4105)]).await,
        Err(ConversationError::Terminal)
    ));
    assert_eq!(
        repo.read_turn(&key.item_id).await.unwrap(),
        finished.snapshot
    );

    let peer_url = format!("sqlite:{}", dir.path().join("replica.db").display());
    let peer = Owner::open(&peer_url).await.unwrap();
    let target = Client::direct(peer.clone());
    organization(&client, &target, repo.space()).await;
    for chunk in body_batches(&client, &key).await.chunks(64) {
        import_body(&target, &key, chunk.to_vec()).await;
    }
    let remote = target.item_body_get(key.clone()).await.unwrap();
    assert_eq!(
        segments(&remote),
        segments(&client.item_body_get(key.clone()).await.unwrap())
    );
    let plan = prepare_events(&record, &remote, &identity, &replay).unwrap();
    assert_eq!(plan.duplicate_events, replay.len());
    assert!(plan.request.is_none());
    assert_eq!(
        project_body(&record, &remote).unwrap(),
        finished.snapshot.content
    );
    peer.close().await.unwrap();
    drop(target);
    drop(peer);
    let peer = Owner::open(&peer_url).await.unwrap();
    let copied = Client::direct(peer.clone())
        .item_body_get(key.clone())
        .await
        .unwrap();
    assert_eq!(copied, remote);
    let repeated = prepare_events(&record, &copied, &identity, &replay).unwrap();
    assert_eq!(repeated.duplicate_events, replay.len());
    assert!(repeated.request.is_none());
    for sequence in [1, 4096, 4097] {
        let mut changed = original(sequence);
        changed.sequence = 4105;
        assert!(matches!(
            prepare_events(&record, &copied, &identity, &[changed]),
            Err(ConversationError::Conflict)
        ));
    }
    peer.close().await.unwrap();
    owner.close().await.unwrap();
}

fn assert_boundary_mutation_budget(record: &TurnRecord, snapshot: &ItemBodySnapshot, writer: &str) {
    let TurnContent::Ready(body) = project_body(record, snapshot).unwrap() else {
        panic!("ready")
    };
    let mut expanded = body.entries[0].clone();
    expanded.blocks[0].content = BlockContent::Text { text: "a".into() };
    expanded.blocks.extend((1..128).map(|index| Block {
        block_id: format!("block-{index}"),
        content: BlockContent::Text { text: "a".into() },
    }));
    let mut events = vec![event(
        4071,
        vec![TurnChange::UpsertEntry {
            entry: expanded.clone(),
        }],
    )];
    // No-op source events still require distinct durable receipts.
    events.extend((4072..=4095).map(|sequence| delta(sequence, "")));
    for block in expanded.blocks.iter_mut().take(97) {
        let BlockContent::Text { text } = &mut block.content else {
            unreachable!()
        };
        text.push('b');
    }
    events.push(event(
        4096,
        vec![TurnChange::UpsertEntry {
            entry: expanded.clone(),
        }],
    ));
    for block in expanded.blocks.iter_mut().take(124) {
        let BlockContent::Text { text } = &mut block.content else {
            unreachable!()
        };
        text.push('c');
    }
    events.push(event(
        4097,
        vec![TurnChange::UpsertEntry {
            entry: expanded.clone(),
        }],
    ));
    let exact = prepare_events(record, snapshot, writer, &events).unwrap();
    assert_eq!((exact.applied_events, exact.has_more), (27, false));
    // Includes both creation of segment 4097 and its first receipt, not merely
    // the content operations. One additional content mutation must split.
    assert_eq!(exact.request.unwrap().mutations.len(), 256);
    let BlockContent::Text { text } = &mut expanded.blocks[124].content else {
        unreachable!()
    };
    text.push('c');
    events.last_mut().unwrap().changes = vec![TurnChange::UpsertEntry { entry: expanded }];
    let split = prepare_events(record, snapshot, writer, &events).unwrap();
    assert_eq!((split.applied_events, split.has_more), (26, true));
    let mutations = split.request.unwrap().mutations;
    assert_eq!(mutations.len(), 130);
    assert!(!mutations.iter().any(|mutation| matches!(mutation,
        ItemBodyMutation::MapSet { path, key, .. }
        if path == &[ItemBodyPathSegment::Key("event_segments".into())] && key == "4097")));
}

fn assert_invalid_segments(record: &TurnRecord, snapshot: &ItemBodySnapshot) {
    for defect in 0..5 {
        let mut changed = snapshot.clone();
        let Some(ItemBodyValue::Map(fields)) = &mut changed.structured else {
            unreachable!()
        };
        let ItemBodyValue::Map(segments) = fields.get_mut("event_segments").unwrap() else {
            unreachable!()
        };
        match defect {
            0 => {
                segments.remove("1");
            }
            1 => {
                let first = segments.remove("1").unwrap();
                segments.insert("01".into(), first);
            }
            2 => {
                let ItemBodyValue::Map(first) = segments.get_mut("1").unwrap() else {
                    unreachable!()
                };
                first.remove(&original(1).event_id);
            }
            3 => {
                let ItemBodyValue::Map(last) = segments.get_mut("4097").unwrap() else {
                    unreachable!()
                };
                let value = last.remove(&original(4097).event_id).unwrap();
                last.insert(original(1).event_id, value);
            }
            4 => {
                let ItemBodyValue::Map(last) = segments.get_mut("4097").unwrap() else {
                    unreachable!()
                };
                let ItemBodyValue::Map(receipt) = last.get_mut(&original(4097).event_id).unwrap()
                else {
                    unreachable!()
                };
                receipt.insert("sequence".into(), ItemBodyValue::Integer(4096));
            }
            _ => unreachable!(),
        }
        assert!(matches!(
            project_body(record, &changed),
            Err(ConversationError::Schema)
        ));
    }
}

#[tokio::test]
async fn receipt_body_v2_rejects_v1_without_changing_metadata_v1() {
    tokio::time::timeout(Duration::from_secs(15), async {
        let f = Fixture::open("sqlite::memory:").await;
        for id in [
            &f.conversation.item_id,
            &f.input.turn.snapshot.record.key.item_id,
            &f.key().item_id,
        ] {
            let item = f
                .client
                .item_get(GetItem {
                    space: f.repo.space().clone(),
                    item_id: id.clone(),
                })
                .await
                .unwrap();
            assert_eq!(item.properties["aster"]["schema_version"], 1);
        }
        let raw = f.client.item_body_get(f.key().clone()).await.unwrap();
        assert!(segments(&raw).is_empty());
        // Persist the old shape through the generic platform API. Aster must
        // reject it on actual reads/writes, without migrating it in place.
        let legacy = f
            .client
            .item_body_mutate(MutateItemBody {
                key: f.key().clone(),
                command_id: "legacy-body-fixture".into(),
                expected_version: Some(raw.state.applied_version),
                mutations: vec![
                    ItemBodyMutation::MapSet {
                        path: vec![],
                        key: "schema_version".into(),
                        value: ItemBodyValue::Integer(1),
                    },
                    ItemBodyMutation::MapDelete {
                        path: vec![],
                        key: "event_segments".into(),
                    },
                    ItemBodyMutation::MapSet {
                        path: vec![],
                        key: "events".into(),
                        value: ItemBodyValue::Map(BTreeMap::new()),
                    },
                ],
            })
            .await
            .unwrap()
            .snapshot;
        assert!(matches!(
            project_body(&f.assistant.snapshot.record, &legacy),
            Err(ConversationError::Schema)
        ));
        assert!(matches!(
            prepare_events(
                &f.assistant.snapshot.record,
                &legacy,
                f.owner.identity(),
                &[original(1)]
            ),
            Err(ConversationError::Schema)
        ));
        assert!(matches!(
            f.repo.read_turn(&f.key().item_id).await,
            Err(ConversationError::Schema)
        ));
        assert!(matches!(
            f.repo
                .publish_events(&f.key().item_id, &[original(1)])
                .await,
            Err(ConversationError::Schema)
        ));
        assert_eq!(
            f.repo.turn(&f.key().item_id).await.unwrap(),
            f.assistant.snapshot.record
        );
        assert_eq!(
            f.client.item_body_get(f.key().clone()).await.unwrap(),
            legacy
        );
        f.owner.close().await.unwrap();
    })
    .await
    .unwrap();
}

fn tree_budget(value: &ItemBodyValue) -> (usize, usize) {
    match value {
        ItemBodyValue::Text(text) => (1, text.len()),
        ItemBodyValue::Map(values) => values
            .values()
            .map(tree_budget)
            .fold((1, 0), |(n, b), (x, y)| (n + x, b + y)),
        ItemBodyValue::List(values) => values
            .iter()
            .map(tree_budget)
            .fold((1, 0), |(n, b), (x, y)| (n + x, b + y)),
        _ => (1, 0),
    }
}

enum BodyBudget {
    Text,
    Nodes,
    Projection,
}

async fn budget_rollback(budget: BodyBudget) {
    let f = Fixture::open("sqlite::memory:").await;
    f.repo
        .publish_events(&f.key().item_id, &[original(1)])
        .await
        .unwrap();
    let before = f.client.item_body_get(f.key().clone()).await.unwrap();
    let (existing_nodes, existing_text) = tree_budget(before.structured.as_ref().unwrap());
    let overflow = match budget {
        BodyBudget::Nodes => {
            let entry = Entry {
                entry_id: "tool".into(),
                source_item_id: None,
                role: EntryRole::Tool,
                tool_call_id: Some("call".into()),
                status: TurnStatus::Running,
                blocks: vec![Block {
                    block_id: "tool".into(),
                    content: BlockContent::Tool {
                        name: "synthetic".into(),
                        status: TurnStatus::Running,
                        input: ItemBodyValue::List(vec![
                            ItemBodyValue::Null;
                            MAX_ITEM_BODY_NODES - existing_nodes + 1
                        ]),
                        output: String::new(),
                        result: ItemBodyValue::Null,
                    },
                }],
            };
            // The entry alone fits. The existing whole body makes this exceed its
            // shared node budget, despite every individual value being admissible.
            entry.validate(TurnRole::Assistant).unwrap();
            event(3, vec![TurnChange::UpsertEntry { entry }])
        }
        BodyBudget::Text => delta(3, &"x".repeat(MAX_ITEM_BODY_BYTES - existing_text)),
        BodyBudget::Projection => {
            let encoded = serde_json::to_vec(before.structured.as_ref().unwrap())
                .unwrap()
                .len();
            // This valid non-NUL character expands to six JSON bytes. The input
            // event and aggregate Text fit, but the complete body projection does not.
            let text = "\u{1}".repeat((MAX_ITEM_BODY_PROJECTION_BYTES - encoded) / 6);
            assert!(existing_text + text.len() < MAX_ITEM_BODY_BYTES);
            let event = delta(3, &text);
            assert!(serde_json::to_vec(&event).unwrap().len() < MAX_ITEM_BODY_PROJECTION_BYTES);
            event
        }
    };
    assert!(matches!(
        f.repo
            .publish_events(&f.key().item_id, &[original(2), overflow])
            .await,
        Err(ConversationError::Capacity)
    ));
    assert_eq!(
        f.client.item_body_get(f.key().clone()).await.unwrap(),
        before
    );
    assert_eq!(
        ready(&f.repo.read_turn(&f.key().item_id).await.unwrap()).next_sequence,
        2
    );
    f.owner.close().await.unwrap();
}

#[tokio::test]
async fn whole_body_text_capacity_rejects_the_batch_without_a_prefix() {
    tokio::time::timeout(
        Duration::from_secs(30),
        Box::pin(budget_rollback(BodyBudget::Text)),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn whole_body_node_capacity_rejects_the_batch_without_a_prefix() {
    tokio::time::timeout(
        Duration::from_secs(30),
        Box::pin(budget_rollback(BodyBudget::Nodes)),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn whole_body_projection_capacity_rejects_the_batch_without_a_prefix() {
    tokio::time::timeout(
        Duration::from_secs(30),
        Box::pin(budget_rollback(BodyBudget::Projection)),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn running_body_reserves_a_durable_failure_without_losing_acknowledged_text() {
    let f = Fixture::open("sqlite::memory:").await;
    let first = upsert(
        1,
        &"x".repeat(MAX_ITEM_BODY_BYTES - 4096),
        TurnStatus::Running,
    );
    f.repo
        .publish_events(&f.key().item_id, &[first])
        .await
        .unwrap();
    let before = f.client.item_body_get(f.key().clone()).await.unwrap();
    let (_, used) = tree_budget(before.structured.as_ref().unwrap());
    // The next content plus its own short ID/digest fits; it leaves too little
    // for a bounded failure's receipt and possible multi-command seal cursor.
    let near_full = delta(2, &"x".repeat(MAX_ITEM_BODY_BYTES - used - 192));
    assert!(matches!(
        f.repo.publish_events(&f.key().item_id, &[near_full]).await,
        Err(ConversationError::Capacity)
    ));
    assert_eq!(
        f.client.item_body_get(f.key().clone()).await.unwrap(),
        before
    );
    let failure = SourceEvent {
        event_id: "aster.failure:2".into(),
        source: source(),
        sequence: 2,
        changes: vec![TurnChange::Finish {
            status: TurnStatus::Failed,
            error: Some("ResourceExhausted".into()),
        }],
    };
    f.repo
        .publish_events(&f.key().item_id, std::slice::from_ref(&failure))
        .await
        .unwrap();
    let after = f.repo.read_turn(&f.key().item_id).await.unwrap();
    let body = ready(&after);
    assert_eq!(body.status, TurnStatus::Failed);
    assert_eq!(body.error.as_deref(), Some("ResourceExhausted"));
    assert_eq!(
        body.entries[0].blocks[0].content,
        BlockContent::Text {
            text: "x".repeat(MAX_ITEM_BODY_BYTES - 4096)
        }
    );
    assert_eq!(
        f.repo
            .publish_events(&f.key().item_id, &[failure])
            .await
            .unwrap()
            .snapshot,
        after
    );
    f.owner.close().await.unwrap();
}
