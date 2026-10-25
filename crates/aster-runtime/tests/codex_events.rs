#![cfg(not(target_arch = "wasm32"))]

use aster_codex::{Event, Generation, protocol::Notification};
use aster_core::conversation::*;
use aster_runtime::codex_events::{normalize_event, source_entry_id};
use serde_json::{Value, json};
use weft_core::{
    client::Client,
    items::{ItemBodyValue, MAX_ITEM_BODY_MUTATIONS},
    service::Owner,
};

fn generation() -> Generation {
    serde_json::from_str("\"9a3d6730-97d1-4f66-8a6a-81e04a386310\"").unwrap()
}

fn delivered(sequence: u64, notification: Notification) -> Event {
    Event::Notification {
        generation: generation(),
        sequence,
        notification,
    }
}

fn item_notification(item: Value, complete: bool) -> Notification {
    let item =
        serde_json::from_value(json!({ "threadId": "thread", "turnId": "turn", "item": item }))
            .unwrap();
    if complete {
        Notification::ItemCompleted(item)
    } else {
        Notification::ItemStarted(item)
    }
}

fn turn_notification(items: Vec<Value>, status: &str) -> Notification {
    Notification::TurnCompleted(serde_json::from_value(json!({
        "threadId": "thread", "turn": { "id": "turn", "status": status, "items": items, "error": null }
    })).unwrap())
}

fn projection(snapshot: &TurnSnapshot) -> &TurnProjection {
    match &snapshot.content {
        TurnContent::Ready(body) => body,
        _ => panic!("body must be ready"),
    }
}

async fn start(owner: &std::sync::Arc<Owner>) -> (Conversations, TurnRecord) {
    let repo = Conversations::for_owner(owner.clone(), "codex-normalization".into()).unwrap();
    let conversation = repo
        .create_conversation(
            "conversation",
            "test".into(),
            "project".into(),
            owner.identity().into(),
        )
        .await
        .unwrap()
        .conversation;
    let input = repo
        .submit_input("input", &conversation.item_id, None, "test".into())
        .await
        .unwrap();
    let turn = repo
        .begin_assistant(
            &conversation.item_id,
            input.turn.snapshot.record.key.item_id,
            SourceTurn {
                thread_id: "thread".into(),
                turn_id: "turn".into(),
            },
        )
        .await
        .unwrap();
    (repo, turn.snapshot.record)
}

async fn publish(repo: &Conversations, record: &TurnRecord, event: Event) -> SourceEvent {
    let snapshot = repo.read_turn(&record.key.item_id).await.unwrap();
    let current = projection(&snapshot);
    let normalized = normalize_event(record, current, current.next_sequence, &event)
        .unwrap()
        .unwrap();
    repo.publish_events(&record.key.item_id, std::slice::from_ref(&normalized))
        .await
        .unwrap();
    normalized
}

#[tokio::test]
async fn actual_adapter_types_preserve_reasoning_parts_tool_results_and_final_readback() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let (repo, record) = start(&owner).await;
    let reasoning =
        json!({"id": "reasoning", "type": "reasoning", "summary": ["短"], "content": ["详细"]});
    let command = json!({
        "id": "command", "type": "commandExecution", "status": "inProgress",
        "command": "false", "cwd": "/synthetic", "commandActions": [], "aggregatedOutput": null
    });
    let completed_command = json!({
        "id": "command", "type": "commandExecution", "status": "failed",
        "command": "false", "cwd": "/synthetic", "commandActions": [], "aggregatedOutput": "failed\n", "exitCode": 1
    });
    let answer = json!({"id": "answer", "type": "agentMessage", "text": "结果🙂"});
    let events = vec![
        item_notification(json!({"id": "reasoning", "type": "reasoning"}), false),
        Notification::ReasoningTextDelta(serde_json::from_value(json!({
            "threadId": "thread", "turnId": "turn", "itemId": "reasoning", "contentIndex": 0, "delta": "详"
        })).unwrap()),
        Notification::ReasoningSummaryDelta(serde_json::from_value(json!({
            "threadId": "thread", "turnId": "turn", "itemId": "reasoning", "summaryIndex": 0, "delta": "短"
        })).unwrap()),
        item_notification(reasoning.clone(), true),
        item_notification(command, false),
        Notification::CommandOutputDelta(serde_json::from_value(json!({
            "threadId": "thread", "turnId": "turn", "itemId": "command", "delta": "failed"
        })).unwrap()),
        item_notification(completed_command.clone(), true),
        item_notification(json!({"id": "answer", "type": "agentMessage", "text": ""}), false),
        Notification::AgentMessageDelta(serde_json::from_value(json!({
            "threadId": "thread", "turnId": "turn", "itemId": "answer", "delta": "结果🙂"
        })).unwrap()),
        item_notification(answer.clone(), true),
        turn_notification(vec![reasoning, completed_command, answer], "completed"),
    ];
    let mut normalized = Vec::new();
    for (index, notification) in events.into_iter().enumerate() {
        // Global delivery sequences can have gaps for other turns and approvals.
        let event = delivered(40 + index as u64 * 3, notification);
        let result = publish(&repo, &record, event).await;
        assert_eq!(result.sequence, index as u64 + 1);
        normalized.push(result);
    }
    let snapshot = repo.read_turn(&record.key.item_id).await.unwrap();
    let body = projection(&snapshot);
    assert_eq!(body.status, TurnStatus::Completed);
    assert_eq!(body.entries.len(), 4);
    assert_eq!(body.entries[0].blocks[0].block_id, "text:0");
    assert_eq!(
        body.entries[0].blocks[0].content,
        BlockContent::Thought {
            text: "详细".into()
        }
    );
    assert_eq!(body.entries[0].blocks[1].block_id, "summary:0");
    assert_eq!(body.entries[1].role, EntryRole::Assistant);
    assert_eq!(body.entries[2].role, EntryRole::Tool);
    assert_eq!(body.entries[1].tool_call_id, body.entries[2].tool_call_id);
    assert_eq!(
        body.entries[2].entry_id,
        source_entry_id("command", true).unwrap()
    );
    assert_eq!(body.entries[2].status, TurnStatus::Failed);
    assert!(
        matches!(&body.entries[2].blocks[0].content, BlockContent::Tool { output, .. } if output == "failed\n")
    );
    assert_eq!(
        body.entries[3].blocks[0].content,
        BlockContent::Text {
            text: "结果🙂".into()
        }
    );
    let repeated = repo
        .publish_events(&record.key.item_id, &normalized)
        .await
        .unwrap();
    assert_eq!(repeated.publication, Publication::AlreadyApplied);
    assert_eq!(repeated.snapshot.state, snapshot.state);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn finish_only_completion_preserves_running_tool_observations_across_sql_reopen_and_replay() {
    // Reduced from the real host execution terminal publication: a running command call
    // and result, a completed final assistant entry, then only Finish(Completed).
    // No tool completion or interrupt notification is invented for this trace.
    let temp = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", temp.path().join("terminal.db").display());
    let owner = Owner::open(&url).await.unwrap();
    let (repo, record) = start(&owner).await;
    let tool = json!({
        "id": "observed-command", "type": "commandExecution", "status": "inProgress",
        "command": "sleep 180", "cwd": "/synthetic", "commandActions": [], "aggregatedOutput": null
    });
    publish(&repo, &record, delivered(1, item_notification(tool, false))).await;
    publish(
        &repo,
        &record,
        delivered(
            115,
            item_notification(
                json!({"id": "final-answer", "type": "agentMessage", "text": "S16-STEER-OK"}),
                true,
            ),
        ),
    )
    .await;
    let before = repo.read_turn(&record.key.item_id).await.unwrap();
    let observed = projection(&before).entries.clone();
    assert_eq!(observed.len(), 3);
    assert!(observed[..2].iter().all(|entry| {
        entry.status == TurnStatus::Running
            && entry.tool_call_id.as_deref() == Some("observed-command")
            && matches!(
                &entry.blocks[0].content,
                BlockContent::Tool {
                    status: TurnStatus::Running,
                    result: ItemBodyValue::Null,
                    ..
                }
            )
    }));
    assert_eq!(observed[2].status, TurnStatus::Completed);
    let terminal = normalize_event(
        &record,
        projection(&before),
        3,
        &delivered(119, turn_notification(vec![], "completed")),
    )
    .unwrap()
    .unwrap();
    assert_eq!(
        terminal.changes,
        vec![TurnChange::Finish {
            status: TurnStatus::Completed,
            error: None,
        }]
    );
    let finished = repo
        .publish_events(&record.key.item_id, std::slice::from_ref(&terminal))
        .await
        .unwrap();
    assert_eq!(projection(&finished.snapshot).status, TurnStatus::Completed);
    assert_eq!(projection(&finished.snapshot).entries, observed);
    assert_eq!(projection(&finished.snapshot).next_sequence, 4);
    owner.close().await.unwrap();
    drop(repo);
    drop(owner);

    let owner = Owner::open(&url).await.unwrap();
    let repo = Conversations::for_owner(owner.clone(), "codex-normalization".into()).unwrap();
    assert_eq!(
        repo.read_turn(&record.key.item_id).await.unwrap(),
        finished.snapshot
    );
    let duplicate = repo
        .publish_events(&record.key.item_id, std::slice::from_ref(&terminal))
        .await
        .unwrap();
    assert_eq!(duplicate.publication, Publication::AlreadyApplied);
    assert_eq!(duplicate.snapshot, finished.snapshot);
    let mut late = terminal;
    late.sequence = 4;
    late.event_id = "late-terminal".into();
    assert!(matches!(
        repo.publish_events(&record.key.item_id, &[late]).await,
        Err(ConversationError::Terminal)
    ));
    owner.close().await.unwrap();
}

#[tokio::test]
async fn interruption_keeps_partial_tool_output_and_retry_errors_do_not_finish_turns() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let (repo, record) = start(&owner).await;
    let tool = json!({"id": "patch", "type": "fileChange", "changes": [], "status": "inProgress"});
    publish(
        &repo,
        &record,
        delivered(1, item_notification(tool.clone(), false)),
    )
    .await;
    publish(
        &repo,
        &record,
        delivered(
            2,
            Notification::FileChangeOutputDelta(
                serde_json::from_value(json!({
                    "threadId": "thread", "turnId": "turn", "itemId": "patch", "delta": "partial"
                }))
                .unwrap(),
            ),
        ),
    )
    .await;
    let current = repo.read_turn(&record.key.item_id).await.unwrap();
    let error = delivered(3, Notification::Error(serde_json::from_value(json!({
        "threadId": "thread", "turnId": "turn", "willRetry": true, "error": {"message": "retrying"}
    })).unwrap()));
    assert!(
        normalize_event(&record, projection(&current), 3, &error)
            .unwrap()
            .is_none()
    );
    assert_eq!(projection(&current).status, TurnStatus::Running);
    publish(
        &repo,
        &record,
        delivered(4, turn_notification(vec![tool], "interrupted")),
    )
    .await;
    let snapshot = repo.read_turn(&record.key.item_id).await.unwrap();
    assert_eq!(projection(&snapshot).status, TurnStatus::Interrupted);
    assert!(
        projection(&snapshot)
            .entries
            .iter()
            .all(|e| e.status == TurnStatus::Interrupted)
    );
    assert!(
        matches!(&projection(&snapshot).entries[1].blocks[0].content, BlockContent::Tool { output, .. } if output == "partial")
    );
    owner.close().await.unwrap();
}

#[tokio::test]
async fn structured_tool_arguments_keep_numbers_and_object_tags_distinct() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let (repo, record) = start(&owner).await;
    let tool = json!({
        "id": "mcp", "type": "mcpToolCall", "server": "synthetic", "tool": "calculate", "status": "inProgress",
        "arguments": {"fraction": 1.25, "literal": {"number": "1.25"}}
    });
    publish(&repo, &record, delivered(1, item_notification(tool, false))).await;
    let snapshot = repo.read_turn(&record.key.item_id).await.unwrap();
    let BlockContent::Tool {
        input: ItemBodyValue::Map(root),
        ..
    } = &projection(&snapshot).entries[0].blocks[0].content
    else {
        panic!("tool map")
    };
    let ItemBodyValue::Map(fields) = &root["object"] else {
        panic!("source fields")
    };
    let ItemBodyValue::Map(arguments) = &fields["arguments"] else {
        panic!("arguments")
    };
    let ItemBodyValue::Map(arguments) = &arguments["object"] else {
        panic!("argument fields")
    };
    assert_ne!(arguments["fraction"], arguments["literal"]);
    assert!(
        matches!(&arguments["fraction"], ItemBodyValue::Map(number) if number["number"] == ItemBodyValue::Text("1.25".into()))
    );
    owner.close().await.unwrap();
}

#[tokio::test]
async fn actual_turn_plan_updates_preserve_steps_statuses_and_separate_streamed_prose() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let (repo, record) = start(&owner).await;
    let plan = |explanation, first, second| Notification::Other {
        method: "turn/plan/updated".into(),
        params: json!({"threadId": "thread", "turnId": "turn", "explanation": explanation,
            "plan": [{"step": "Inspect🙂", "status": first}, {"step": "Verify", "status": second}]}),
    };
    let first = publish(
        &repo,
        &record,
        delivered(1, plan(Some("Starting"), "inProgress", "pending")),
    )
    .await;
    let snapshot = repo.read_turn(&record.key.item_id).await.unwrap();
    let identity = projection(&snapshot).entries[0].entry_id.clone();
    assert_eq!(projection(&snapshot).entries[0].source_item_id, None);
    let second = publish(
        &repo,
        &record,
        delivered(2, plan(None, "completed", "inProgress")),
    )
    .await;
    let snapshot = repo.read_turn(&record.key.item_id).await.unwrap();
    assert_eq!(projection(&snapshot).entries.len(), 1);
    assert_eq!(projection(&snapshot).entries[0].entry_id, identity);
    let expected = BlockContent::PlanSteps {
        explanation: None,
        steps: vec![
            PlanStep {
                step: "Inspect🙂".into(),
                status: PlanStepStatus::Completed,
            },
            PlanStep {
                step: "Verify".into(),
                status: PlanStepStatus::InProgress,
            },
        ],
    };
    assert_eq!(projection(&snapshot).entries[0].blocks[0].content, expected);
    let retry = repo
        .publish_events(&record.key.item_id, &[first, second])
        .await
        .unwrap();
    assert_eq!(retry.publication, Publication::AlreadyApplied);
    assert_eq!(retry.snapshot.state, snapshot.state);
    let bad = delivered(3, plan(None, "completed", "invented"));
    assert!(matches!(
        normalize_event(&record, projection(&snapshot), 3, &bad),
        Err(ConversationError::Invalid("plan step status"))
    ));
    let wrong = delivered(
        3,
        Notification::Other {
            method: "turn/plan/updated".into(),
            params: json!({"threadId": "other", "turnId": "turn", "explanation": null, "plan": []}),
        },
    );
    assert!(matches!(
        normalize_event(&record, projection(&snapshot), 3, &wrong),
        Err(ConversationError::WrongSource)
    ));
    publish(
        &repo,
        &record,
        delivered(
            3,
            Notification::PlanDelta(
                serde_json::from_value(json!({
                    "threadId": "thread", "turnId": "turn", "itemId": "prose", "delta": "Plan prose"
                }))
                .unwrap(),
            ),
        ),
    )
    .await;
    publish(
        &repo,
        &record,
        delivered(
            4,
            turn_notification(
                vec![json!({
                    "id": "prose", "type": "plan", "text": "Plan prose"
                })],
                "completed",
            ),
        ),
    )
    .await;
    let snapshot = repo.read_turn(&record.key.item_id).await.unwrap();
    assert_eq!(projection(&snapshot).status, TurnStatus::Completed);
    assert_eq!(projection(&snapshot).entries.len(), 2);
    assert_eq!(projection(&snapshot).entries[0].blocks[0].content, expected);
    assert_eq!(
        projection(&snapshot).entries[1].blocks[0].content,
        BlockContent::Plan {
            text: "Plan prose".into()
        }
    );
    let raw = Client::direct(owner.clone())
        .item_body_get(record.key.clone())
        .await
        .unwrap();
    let ItemBodyValue::Map(root) = raw.structured.unwrap() else {
        panic!("root map")
    };
    let ItemBodyValue::List(entries) = &root["entries"] else {
        panic!("entry list")
    };
    let ItemBodyValue::Map(entry) = &entries[0] else {
        panic!("entry map")
    };
    let ItemBodyValue::List(blocks) = &entry["blocks"] else {
        panic!("block list")
    };
    let ItemBodyValue::Map(block) = &blocks[0] else {
        panic!("block map")
    };
    assert!(matches!(&block["steps"], ItemBodyValue::List(steps) if steps.len() == 2));
    owner.close().await.unwrap();
}

#[tokio::test]
async fn thirty_two_actual_file_changes_cancel_all_sixty_four_entries_with_bounded_replay() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let client = Client::direct(owner.clone());
    let (repo, record) = start(&owner).await;
    let tools: Vec<_> = (0..32).map(|index| json!({
        "id": format!("patch-{index}"), "type": "fileChange", "changes": [], "status": "inProgress"
    })).collect();
    for (index, tool) in tools.iter().enumerate() {
        publish(
            &repo,
            &record,
            delivered(index as u64 + 1, item_notification(tool.clone(), false)),
        )
        .await;
    }
    publish(&repo, &record, delivered(33, Notification::FileChangeOutputDelta(serde_json::from_value(json!({
        "threadId": "thread", "turnId": "turn", "itemId": "patch-0", "delta": "partial🙂"
    })).unwrap()))).await;
    let snapshot = repo.read_turn(&record.key.item_id).await.unwrap();
    assert_eq!(projection(&snapshot).entries.len(), 64);
    let terminal = normalize_event(
        &record,
        projection(&snapshot),
        34,
        &delivered(34, turn_notification(tools, "interrupted")),
    )
    .unwrap()
    .unwrap();
    let raw = client.item_body_get(record.key.clone()).await.unwrap();
    let plan = prepare_events(
        &record,
        &raw,
        owner.identity(),
        std::slice::from_ref(&terminal),
    )
    .unwrap();
    assert!(plan.has_more);
    assert_eq!(plan.applied_events, 0);
    let command = plan.request.unwrap();
    assert!(command.mutations.len() <= MAX_ITEM_BODY_MUTATIONS);
    let partial = client.item_body_mutate(command.clone()).await.unwrap();
    assert_eq!(
        project_body(&record, &partial.snapshot).unwrap(),
        TurnContent::Preparing
    );
    let retry = client.item_body_mutate(command).await.unwrap();
    assert!(retry.receipt.duplicate);
    assert_eq!(retry.snapshot, partial.snapshot);
    // Replay the durably normalized event, not a new normalization of the raw
    // cancellation against an intermediate projection.
    let finished = repo
        .publish_events(&record.key.item_id, std::slice::from_ref(&terminal))
        .await
        .unwrap();
    let body = projection(&finished.snapshot);
    assert_eq!(body.next_sequence, 35);
    assert_eq!(body.status, TurnStatus::Interrupted);
    assert_eq!(body.entries.len(), 64);
    assert!(
        body.entries
            .iter()
            .all(|e| e.status == TurnStatus::Interrupted)
    );
    assert!(
        body.entries
            .iter()
            .flat_map(|e| &e.blocks)
            .all(|b| matches!(
                b.content,
                BlockContent::Tool {
                    status: TurnStatus::Interrupted,
                    ..
                }
            ))
    );
    assert!(
        matches!(&body.entries[1].blocks[0].content, BlockContent::Tool { output, .. } if output == "partial🙂")
    );
    let repeated = repo
        .publish_events(&record.key.item_id, &[terminal])
        .await
        .unwrap();
    assert_eq!(repeated.publication, Publication::AlreadyApplied);
    assert_eq!(repeated.snapshot, finished.snapshot);
    owner.close().await.unwrap();
}
