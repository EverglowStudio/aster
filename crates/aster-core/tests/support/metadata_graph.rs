use super::*;
use weft_core::{
    items::{
        ApplyItems, ItemEdge, ItemMutation, ItemOrderTarget, ItemPropertyMutation,
        ItemPropertyPathSegment, ItemPropertyValue, ItemRef, ListItems,
    },
    port::Endpoint,
};

fn link(parent: &str, child: &str, relation: &str) -> ItemMutation {
    ItemMutation::Link {
        temp_id: "relation".into(),
        parent: ItemRef::Id(parent.into()),
        child: ItemRef::Id(child.into()),
        relation: relation.into(),
        types: vec![],
        name: String::new(),
        properties: BTreeMap::new(),
        order: ItemOrderTarget::Start,
    }
}

async fn apply(f: &Fixture, command: &str, mutations: Vec<ItemMutation>) {
    let result = f
        .client
        .item_apply(ApplyItems {
            space: f.repo.space().clone(),
            command_id: command.into(),
            expected_version: None,
            mutations,
        })
        .await
        .unwrap();
    assert!(result.receipt.durable && result.receipt.applied);
}

async fn incoming(f: &Fixture, item_id: &str, relation: &str) -> ItemEdge {
    let page = f
        .client
        .item_query(QueryItems {
            space: f.repo.space().clone(),
            query: ItemQuery {
                scope: ItemQueryScope::Parents {
                    child: item_id.into(),
                    relation: relation.into(),
                },
                predicate: ItemPredicate::default(),
                order: vec![],
            },
            after: String::new(),
            limit: 2,
        })
        .await
        .unwrap();
    assert_eq!(page.entries.len(), 1);
    assert!(!page.has_more);
    page.entries.into_iter().next().unwrap().edge.unwrap()
}

async fn metadata_change(f: &Fixture, item_id: &str, key: &str, value: &str) -> ItemMutation {
    let item = f
        .client
        .item_get(GetItem {
            space: f.repo.space().clone(),
            item_id: item_id.into(),
        })
        .await
        .unwrap();
    let mut metadata = item.properties["aster"].clone();
    metadata[key] = serde_json::Value::String(value.into());
    ItemMutation::EditProperties {
        item: ItemRef::Id(item_id.into()),
        mutations: vec![ItemPropertyMutation::MapSet {
            path: vec![],
            key: "aster".into(),
            value: ItemPropertyValue::Atomic(metadata),
        }],
    }
}

async fn add_unrelated_graph(f: &Fixture) {
    let result = f
        .client
        .item_apply(ApplyItems {
            space: f.repo.space().clone(),
            command_id: "unrelated-metadata".into(),
            expected_version: None,
            mutations: (0..12)
                .map(|i| ItemMutation::Create {
                    temp_id: format!("tag-{i}"),
                    kind: ItemContentKind::Metadata,
                    types: vec!["aster:tag".into()],
                    title: "Tag".into(),
                    properties: BTreeMap::new(),
                    file: None,
                })
                .collect(),
        })
        .await
        .unwrap();
    let tag = &result.created_items["tag-0"];
    // The registered relation rejects a non-turn before it can enter a query page.
    let invalid = f
        .client
        .item_apply(ApplyItems {
            space: f.repo.space().clone(),
            command_id: "non-turn-member".into(),
            expected_version: None,
            mutations: vec![link(&f.conversation.item_id, tag, CONTAINS_RELATION)],
        })
        .await;
    assert!(matches!(invalid, Err(error) if error.code == weft_core::ErrorCode::InvalidArgument));
    for (command, mutation) in [
        (
            "tagged-conversation",
            link(tag, &f.conversation.item_id, "aster:tagged"),
        ),
        (
            "unrelated-turn-link",
            link(&f.conversation.item_id, &f.key().item_id, "aster:mentions"),
        ),
    ] {
        apply(f, command, vec![mutation]).await;
    }
}

async fn assert_filtered_pages(f: &Fixture, client: Client) {
    let reader = Conversations::new(client.clone(), f.repo.space().workspace_id.clone()).unwrap();
    let conversations = reader.conversations(String::new(), 1).await.unwrap();
    assert_eq!(conversations.entries, vec![f.conversation.clone()]);
    assert!(!conversations.has_more);
    let first = reader
        .turns(&f.conversation.item_id, String::new(), 1)
        .await
        .unwrap();
    assert_eq!(first.entries.len(), 1);
    assert_eq!(first.entries[0].record, f.input.turn.snapshot.record);
    assert!(first.has_more);
    let last = reader
        .turns(&f.conversation.item_id, first.through, 1)
        .await
        .unwrap();
    assert_eq!(last.entries.len(), 1);
    assert_eq!(last.entries[0].record, f.assistant.snapshot.record);
    assert!(!last.has_more);
    let directory = client
        .item_children(ListItems {
            space: f.repo.space().clone(),
            item_id: None,
            after: String::new(),
            limit: 64,
        })
        .await
        .unwrap();
    assert!(
        !directory
            .entries
            .iter()
            .any(|entry| entry.item.id == f.conversation.item_id)
    );
}

#[tokio::test]
async fn graph_types_and_relations_filter_before_paging_over_sqlite_and_connect() {
    let f = Fixture::open("sqlite::memory:").await;
    add_unrelated_graph(&f).await;
    // Catalog queries must not decode even a locally available, invalid body.
    f.client
        .item_body_mutate(MutateItemBody {
            key: f.key().clone(),
            command_id: "invalid-body".into(),
            expected_version: None,
            mutations: vec![ItemBodyMutation::MapSet {
                path: vec![],
                key: "schema_version".into(),
                value: ItemBodyValue::Integer(99),
            }],
        })
        .await
        .unwrap();
    assert!(f.repo.read_turn(&f.key().item_id).await.is_err());
    assert_filtered_pages(&f, f.client.clone()).await;

    // The production Connect byte endpoint exercises QueryItems serialization,
    // request routing and the same real SQLite owner as the direct calls above.
    let (caller, mut outgoing) = Endpoint::new(None, 101).unwrap();
    let (server, mut incoming) = Endpoint::new(Some(f.owner.clone()), 101).unwrap();
    let weak_server = Arc::downgrade(&server);
    let requests = tokio::spawn(async move {
        while let Some(bytes) = outgoing.recv().await {
            let Some(server) = weak_server.upgrade() else {
                break;
            };
            server.receive(bytes).unwrap();
        }
    });
    let weak_caller = Arc::downgrade(&caller);
    let responses = tokio::spawn(async move {
        while let Some(bytes) = incoming.recv().await {
            let Some(caller) = weak_caller.upgrade() else {
                break;
            };
            caller.receive(bytes).unwrap();
        }
    });
    let remote = Client::port(caller.clone());
    assert_filtered_pages(&f, remote.clone()).await;
    remote.close().await;
    caller.close().await;
    requests.await.unwrap();
    responses.await.unwrap();
    assert_eq!(caller.active_calls(), 0);
    assert_eq!(server.active_calls(), 0);
    f.owner.close().await.unwrap();
}

#[tokio::test]
async fn turn_reads_reject_missing_duplicate_moved_and_conflicting_relations() {
    for scenario in [
        "missing-membership",
        "duplicate-membership",
        "untyped-membership",
        "moved-membership",
        "missing-cause",
        "duplicate-cause",
        "changed-cause",
        "cross-conversation-cause",
        "metadata-membership",
        "metadata-owner",
    ] {
        let f = Fixture::open("sqlite::memory:").await;
        let item_id = &f.key().item_id;
        let membership = incoming(&f, item_id, CONTAINS_RELATION).await;
        let causal = incoming(&f, item_id, CAUSES_RELATION).await;
        let other = f
            .repo
            .create_conversation(
                "other",
                "Other".into(),
                "project".into(),
                f.owner.identity().into(),
            )
            .await
            .unwrap()
            .conversation;
        let changes = match scenario {
            "missing-membership" => vec![ItemMutation::Unlink {
                edge_id: membership.id,
            }],
            "duplicate-membership" => {
                vec![link(&f.conversation.item_id, item_id, CONTAINS_RELATION)]
            }
            "untyped-membership" => vec![
                ItemMutation::RemoveType {
                    item: ItemRef::Id(other.item_id.clone()),
                    type_id: CONVERSATION_TYPE.into(),
                },
                link(&other.item_id, item_id, CONTAINS_RELATION),
            ],
            "moved-membership" => vec![ItemMutation::MoveEdge {
                edge_id: membership.id,
                parent: ItemRef::Id(other.item_id),
                order: ItemOrderTarget::End,
            }],
            "missing-cause" => vec![ItemMutation::Unlink { edge_id: causal.id }],
            "duplicate-cause" => vec![link(
                &f.input.turn.snapshot.record.key.item_id,
                item_id,
                CAUSES_RELATION,
            )],
            "changed-cause" | "cross-conversation-cause" => {
                let conversation = if scenario == "changed-cause" {
                    &f.conversation.item_id
                } else {
                    &other.item_id
                };
                let alternate = f
                    .repo
                    .submit_input("alternate", conversation, None, "another input".into())
                    .await
                    .unwrap();
                let cause = alternate.turn.snapshot.record.key.item_id;
                let mut changes = vec![ItemMutation::MoveEdge {
                    edge_id: causal.id,
                    parent: ItemRef::Id(cause.clone()),
                    order: ItemOrderTarget::End,
                }];
                if scenario == "cross-conversation-cause" {
                    changes.push(metadata_change(&f, item_id, "cause_item_id", &cause).await);
                }
                changes
            }
            "metadata-membership" => {
                vec![metadata_change(&f, item_id, "conversation_id", &other.item_id).await]
            }
            "metadata-owner" => {
                vec![metadata_change(&f, item_id, "execution_node_id", "another-node").await]
            }
            _ => unreachable!(),
        };
        if scenario == "untyped-membership" {
            let result = f
                .client
                .item_apply(ApplyItems {
                    space: f.repo.space().clone(),
                    command_id: scenario.into(),
                    expected_version: None,
                    mutations: changes,
                })
                .await;
            assert!(
                matches!(result, Err(error) if error.code == weft_core::ErrorCode::InvalidArgument)
            );
            assert!(f.repo.turn(item_id).await.is_ok());
            f.owner.close().await.unwrap();
            continue;
        }
        apply(&f, scenario, changes).await;
        assert!(
            matches!(f.repo.turn(item_id).await, Err(ConversationError::Conflict)),
            "{scenario}"
        );
        assert!(
            matches!(
                f.repo.read_turn(item_id).await,
                Err(ConversationError::Conflict)
            ),
            "{scenario}"
        );
        f.owner.close().await.unwrap();
    }
}

#[tokio::test]
async fn immutable_input_replay_does_not_recreate_missing_membership() {
    let f = Fixture::open("sqlite::memory:").await;
    let input = &f.input.turn.snapshot.record.key.item_id;
    let membership = incoming(&f, input, CONTAINS_RELATION).await;
    apply(
        &f,
        "remove-membership",
        vec![ItemMutation::Unlink {
            edge_id: membership.id,
        }],
    )
    .await;
    assert!(matches!(
        f.repo
            .submit_input("input", &f.conversation.item_id, None, "解释🙂".into())
            .await,
        Err(ConversationError::Conflict)
    ));
    assert_eq!(
        f.client
            .item_state(f.repo.space().clone())
            .await
            .unwrap()
            .item_count,
        7
    );
    f.owner.close().await.unwrap();
}

#[tokio::test]
async fn input_without_a_cause_rejects_an_added_causal_edge() {
    let f = Fixture::open("sqlite::memory:").await;
    let alternate = f
        .repo
        .submit_input(
            "another-input",
            &f.conversation.item_id,
            None,
            "new input".into(),
        )
        .await
        .unwrap();
    let input = &f.input.turn.snapshot.record.key.item_id;
    apply(
        &f,
        "unexpected-cause",
        vec![link(
            &alternate.turn.snapshot.record.key.item_id,
            input,
            CAUSES_RELATION,
        )],
    )
    .await;
    assert!(matches!(
        f.repo.turn(input).await,
        Err(ConversationError::Conflict)
    ));
    f.owner.close().await.unwrap();
}

#[tokio::test]
async fn immutable_metadata_group_cannot_be_edited_as_a_nested_map() {
    let f = Fixture::open("sqlite::memory:").await;
    let before = f.repo.turn(&f.key().item_id).await.unwrap();
    let result = f
        .client
        .item_apply(ApplyItems {
            space: f.repo.space().clone(),
            command_id: "partial-metadata".into(),
            expected_version: None,
            mutations: vec![ItemMutation::EditProperties {
                item: ItemRef::Id(f.key().item_id.clone()),
                mutations: vec![ItemPropertyMutation::MapSet {
                    path: vec![ItemPropertyPathSegment::Key("aster".into())],
                    key: "conversation_id".into(),
                    value: ItemPropertyValue::Json(serde_json::json!("other")),
                }],
            }],
        })
        .await;
    assert!(result.is_err());
    assert_eq!(f.repo.turn(&f.key().item_id).await.unwrap(), before);
    f.owner.close().await.unwrap();
}
