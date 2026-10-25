//! Native conversion of the installed adapter's events into publication events.
//!
//! The execution owner persists the returned event before publication. Its
//! per-record sequence is independent of the adapter's generation-wide sequence.
//! Requests, retry diagnostics, and process failure remain execution-owner facts;
//! only turn/completed fixes a transcript's terminal state. This module is the
//! `aster-runtime` composition boundary; the cross-platform core knows only SourceEvent.

use aster_codex::{
    Event,
    protocol::{
        Fields, Notification, TextDelta, ThreadItem, ThreadItemKind, TurnStatus as CodexStatus,
    },
};
use aster_core::conversation::*;
use serde_json::Value as Json;
use weft_core::items::{ItemBodyValue as Value, ItemError};

const TURN_PLAN_ENTRY: &str = "codex.turn.plan";

/// Normalize the real `aster-codex` event type. `record_sequence` is durably assigned by
/// `aster-runtime`; never pass the adapter's global delivery sequence as the record sequence.
/// Replaying the same generation/delivery pair must reuse the original result.
/// Persist the returned typed SourceEvent with its sequence before publishing it
/// through Conversations::publish_events. After a crash or ambiguous write, load
/// that durable event and replay it; do not normalize the old adapter event again
/// against a newer projection. This function performs no persistence or dispatch.
pub fn normalize_event(
    record: &TurnRecord,
    current: &TurnProjection,
    record_sequence: u64,
    event: &Event,
) -> ConversationResult<Option<SourceEvent>> {
    if record.role != TurnRole::Assistant {
        return Err(ConversationError::Invalid("assistant source"));
    }
    let Event::Notification { notification, .. } = event else {
        return Ok(None);
    };
    let (source, changes) = match notification {
        Notification::ItemStarted(item) | Notification::ItemCompleted(item) => {
            let complete = matches!(notification, Notification::ItemCompleted(_));
            (
                SourceTurn {
                    thread_id: item.thread_id.clone(),
                    turn_id: item.turn_id.clone(),
                },
                item_changes(&item.item, complete, current)?,
            )
        }
        Notification::AgentMessageDelta(delta) => {
            text_delta(delta, TextKind::Text, "text".into(), current)?
        }
        Notification::ReasoningTextDelta(delta) => text_delta(
            delta,
            TextKind::Thought,
            indexed(delta, "contentIndex", "text")?,
            current,
        )?,
        Notification::ReasoningSummaryDelta(delta) => text_delta(
            delta,
            TextKind::Thought,
            indexed(delta, "summaryIndex", "summary")?,
            current,
        )?,
        Notification::PlanDelta(delta) => {
            text_delta(delta, TextKind::Plan, "plan".into(), current)?
        }
        Notification::Other { method, params } if method == "turn/plan/updated" => {
            turn_plan(params)?
        }
        Notification::CommandOutputDelta(delta) | Notification::FileChangeOutputDelta(delta) => {
            let entry_id = source_entry_id(&delta.context.item_id, true)?;
            if !current.entries.iter().any(|e| e.entry_id == entry_id) {
                return Err(ConversationError::Invalid(
                    "tool output before tool identity",
                ));
            }
            (
                delta_source(delta),
                vec![TurnChange::AppendText {
                    entry_id,
                    block_id: "tool".into(),
                    text: delta.delta.clone(),
                }],
            )
        }
        Notification::TurnCompleted(turn) => {
            let mut changes = Vec::new();
            for item in &turn.turn.items {
                changes.extend(item_changes(
                    item,
                    turn.turn.status == CodexStatus::Completed,
                    current,
                )?);
            }
            let status = match turn.turn.status {
                CodexStatus::Completed => TurnStatus::Completed,
                CodexStatus::Interrupted => TurnStatus::Interrupted,
                CodexStatus::Failed => TurnStatus::Failed,
                CodexStatus::InProgress => {
                    return Err(ConversationError::Invalid("in-progress turn completion"));
                }
            };
            // The turn-level plan has no item/completed notification. Seal its
            // display lifecycle without changing any of the source step states.
            if status == TurnStatus::Completed
                && current
                    .entries
                    .iter()
                    .any(|entry| entry.entry_id == TURN_PLAN_ENTRY && !entry.status.is_terminal())
            {
                changes.push(TurnChange::CompleteEntry {
                    entry_id: TURN_PLAN_ENTRY.into(),
                    status: TurnStatus::Completed,
                });
            }
            changes.push(TurnChange::Finish {
                status,
                error: turn.turn.error.as_ref().map(|e| e.message.clone()),
            });
            (
                SourceTurn {
                    thread_id: turn.thread_id.clone(),
                    turn_id: turn.turn.id.clone(),
                },
                changes,
            )
        }
        Notification::ThreadStarted(_)
        | Notification::TurnStarted(_)
        | Notification::Error(_)
        | Notification::ServerRequestResolved(_)
        | Notification::Other { .. } => return Ok(None),
    };
    if record.source.as_ref() != Some(&source) {
        return Err(ConversationError::WrongSource);
    }
    if changes.is_empty() {
        return Ok(None);
    }
    if event.sequence() == 0 || record_sequence == 0 {
        return Err(ConversationError::Invalid("event sequence"));
    }
    Ok(Some(SourceEvent {
        event_id: format!("codex:{}:{}", event.generation(), event.sequence()),
        sequence: record_sequence,
        source,
        changes,
    }))
}

fn turn_plan(params: &Json) -> ConversationResult<(SourceTurn, Vec<TurnChange>)> {
    let string = |field| {
        params
            .get(field)
            .and_then(Json::as_str)
            .ok_or(ConversationError::Invalid("turn plan"))
    };
    let source = SourceTurn {
        thread_id: string("threadId")?.into(),
        turn_id: string("turnId")?.into(),
    };
    let explanation = match params.get("explanation") {
        Some(Json::String(text)) => Some(text.clone()),
        Some(Json::Null) | None => None,
        _ => return Err(ConversationError::Invalid("plan explanation")),
    };
    let plan = params
        .get("plan")
        .and_then(Json::as_array)
        .ok_or(ConversationError::Invalid("plan steps"))?;
    if plan.len() > MAX_ENTRY_BLOCKS {
        return Err(ConversationError::Capacity);
    }
    let steps = plan
        .iter()
        .map(|step| {
            let text = step
                .get("step")
                .and_then(Json::as_str)
                .ok_or(ConversationError::Invalid("plan step"))?;
            let status = match step.get("status").and_then(Json::as_str) {
                Some("pending") => PlanStepStatus::Pending,
                Some("inProgress") => PlanStepStatus::InProgress,
                Some("completed") => PlanStepStatus::Completed,
                _ => return Err(ConversationError::Invalid("plan step status")),
            };
            Ok(PlanStep {
                step: text.into(),
                status,
            })
        })
        .collect::<ConversationResult<Vec<_>>>()?;
    let entry = Entry {
        entry_id: TURN_PLAN_ENTRY.into(),
        source_item_id: None,
        role: EntryRole::Assistant,
        tool_call_id: None,
        status: TurnStatus::Running,
        blocks: vec![Block {
            block_id: "steps".into(),
            content: BlockContent::PlanSteps { explanation, steps },
        }],
    };
    validate_normalized(&entry)?;
    Ok((source, vec![TurnChange::UpsertEntry { entry }]))
}

/// Internal entry identities remain stable across process generations/readback.
/// Tool call and result entries share the actual source item ID for correlation.
pub fn source_entry_id(source_item_id: &str, tool_result: bool) -> ConversationResult<String> {
    id(source_item_id)?;
    // The source ID is bounded above before serialization. Keep this exact tuple
    // encoding so moving the native adapter boundary cannot change entry IDs.
    let bytes = serde_json::to_vec(&(source_item_id, tool_result))
        .map_err(|_| ConversationError::Schema)?;
    Ok(format!("codex.{}", blake3::hash(&bytes).to_hex()))
}

fn id(value: &str) -> ConversationResult<()> {
    if value.is_empty() || value.len() > 128 || value.contains('\0') {
        Err(ConversationError::Invalid("identifier"))
    } else {
        Ok(())
    }
}

enum TextKind {
    Text,
    Thought,
    Plan,
}

fn text_content(kind: &TextKind, text: String) -> BlockContent {
    match kind {
        TextKind::Text => BlockContent::Text { text },
        TextKind::Thought => BlockContent::Thought { text },
        TextKind::Plan => BlockContent::Plan { text },
    }
}

fn delta_source(delta: &TextDelta) -> SourceTurn {
    SourceTurn {
        thread_id: delta.context.thread_id.clone(),
        turn_id: delta.context.turn_id.clone(),
    }
}

fn indexed(delta: &TextDelta, field: &str, prefix: &str) -> ConversationResult<String> {
    let index = delta
        .fields
        .get(field)
        .and_then(Json::as_u64)
        .ok_or(ConversationError::Invalid("reasoning part index"))?;
    if index >= MAX_ENTRY_BLOCKS as u64 {
        return Err(ConversationError::Capacity);
    }
    Ok(format!("{prefix}:{index}"))
}

fn text_delta(
    delta: &TextDelta,
    kind: TextKind,
    block_id: String,
    current: &TurnProjection,
) -> ConversationResult<(SourceTurn, Vec<TurnChange>)> {
    let entry_id = source_entry_id(&delta.context.item_id, false)?;
    let block = Block {
        block_id: block_id.clone(),
        content: text_content(&kind, String::new()),
    };
    let mut changes = Vec::new();
    if let Some(entry) = current.entries.iter().find(|e| e.entry_id == entry_id) {
        if !entry.blocks.iter().any(|b| b.block_id == block_id) {
            changes.push(TurnChange::AppendBlock {
                entry_id: entry_id.clone(),
                block,
            });
        }
    } else {
        changes.push(TurnChange::UpsertEntry {
            entry: Entry {
                entry_id: entry_id.clone(),
                source_item_id: Some(delta.context.item_id.clone()),
                role: EntryRole::Assistant,
                tool_call_id: None,
                status: TurnStatus::Running,
                blocks: vec![block],
            },
        });
    }
    changes.push(TurnChange::AppendText {
        entry_id,
        block_id,
        text: delta.delta.clone(),
    });
    Ok((delta_source(delta), changes))
}

fn item_changes(
    item: &ThreadItem,
    complete: bool,
    current: &TurnProjection,
) -> ConversationResult<Vec<TurnChange>> {
    id(&item.id)?;
    let blocks = match &item.kind {
        // The submitted input already has its own immutable role record.
        ThreadItemKind::UserMessage => return Ok(vec![]),
        ThreadItemKind::AgentMessage => vec![Block {
            block_id: "text".into(),
            content: BlockContent::Text {
                text: text(&item.fields, "text")?.into(),
            },
        }],
        ThreadItemKind::Plan => vec![Block {
            block_id: "plan".into(),
            content: BlockContent::Plan {
                text: text(&item.fields, "text")?.into(),
            },
        }],
        ThreadItemKind::Reasoning => {
            let mut blocks = Vec::new();
            for (field, prefix) in [("summary", "summary"), ("content", "text")] {
                let parts = match item.fields.get(field) {
                    None => continue,
                    Some(Json::Array(parts)) => parts,
                    _ => return Err(ConversationError::Invalid("reasoning parts")),
                };
                for (index, part) in parts.iter().enumerate() {
                    let text = part
                        .as_str()
                        .ok_or(ConversationError::Invalid("reasoning text"))?;
                    blocks.push(Block {
                        block_id: format!("{prefix}:{index}"),
                        content: BlockContent::Thought { text: text.into() },
                    });
                }
            }
            blocks
        }
        _ => return tool_changes(item, complete, current),
    };
    let entry_id = source_entry_id(&item.id, false)?;
    let prior_status = current
        .entries
        .iter()
        .find(|e| e.entry_id == entry_id)
        .filter(|e| e.status.is_terminal())
        .map(|e| e.status);
    let mut entry = Entry {
        entry_id,
        source_item_id: Some(item.id.clone()),
        role: EntryRole::Assistant,
        tool_call_id: None,
        status: if let Some(status) = prior_status {
            status
        } else if complete {
            TurnStatus::Completed
        } else {
            TurnStatus::Running
        },
        blocks,
    };
    stabilize_blocks(&mut entry, current);
    validate_normalized(&entry)?;
    Ok(vec![TurnChange::UpsertEntry { entry }])
}

fn tool_changes(
    item: &ThreadItem,
    complete: bool,
    current: &TurnProjection,
) -> ConversationResult<Vec<TurnChange>> {
    let kind = serde_json::to_value(&item.kind).map_err(|_| ConversationError::Schema)?;
    let name = kind.as_str().ok_or(ConversationError::Schema)?.to_owned();
    let has_typed_status = matches!(
        &item.kind,
        ThreadItemKind::CommandExecution
            | ThreadItemKind::FileChange
            | ThreadItemKind::McpToolCall
            | ThreadItemKind::DynamicToolCall
            | ThreadItemKind::CollabAgentToolCall
    );
    if has_typed_status && item.fields.get("status").and_then(Json::as_str).is_none() {
        return Err(ConversationError::Invalid("tool status"));
    }
    let status = match item.fields.get("status").and_then(Json::as_str) {
        Some("inProgress") => {
            if complete {
                return Err(ConversationError::Invalid("unfinished tool snapshot"));
            } else {
                TurnStatus::Running
            }
        }
        Some("completed") => TurnStatus::Completed,
        Some("failed" | "declined") => TurnStatus::Failed,
        Some("interrupted") => TurnStatus::Interrupted,
        Some(_) if has_typed_status => return Err(ConversationError::Invalid("tool status")),
        // Some display-only protocol items have an open status string. Preserve
        // it in the structured result; completion here is their item lifecycle.
        Some(_) => {
            if complete {
                TurnStatus::Completed
            } else {
                TurnStatus::Running
            }
        }
        None => {
            if complete {
                TurnStatus::Completed
            } else {
                TurnStatus::Running
            }
        }
    };
    let call_id = source_entry_id(&item.id, false)?;
    let result_id = source_entry_id(&item.id, true)?;
    let prior_call = current.entries.iter().find(|e| e.entry_id == call_id);
    let prior_result = current.entries.iter().find(|e| e.entry_id == result_id);
    // Keep parameters in the call and output/result in a separate logical entry.
    let input = if let Some(Block {
        content: BlockContent::Tool { input, .. },
        ..
    }) = prior_call.and_then(|e| e.blocks.first())
    {
        input.clone()
    } else {
        fields_tree(
            &item.fields,
            &[
                "status",
                "aggregatedOutput",
                "result",
                "error",
                "exitCode",
                "durationMs",
            ],
        )?
    };
    let output = match item.fields.get("aggregatedOutput") {
        Some(Json::String(text)) => text.clone(),
        None | Some(Json::Null) => prior_result
            .and_then(|e| e.blocks.first())
            .and_then(|b| match &b.content {
                BlockContent::Tool { output, .. } => Some(output.clone()),
                _ => None,
            })
            .unwrap_or_default(),
        _ => return Err(ConversationError::Invalid("tool output")),
    };
    let result = if status.is_terminal() {
        fields_tree(&item.fields, &["aggregatedOutput"])?
    } else {
        Value::Null
    };
    let call = Entry {
        entry_id: call_id,
        source_item_id: Some(item.id.clone()),
        role: EntryRole::Assistant,
        tool_call_id: Some(item.id.clone()),
        status,
        blocks: vec![Block {
            block_id: "tool".into(),
            content: BlockContent::Tool {
                name: name.clone(),
                status,
                input,
                output: String::new(),
                result: Value::Null,
            },
        }],
    };
    let result = Entry {
        entry_id: result_id,
        source_item_id: Some(item.id.clone()),
        role: EntryRole::Tool,
        tool_call_id: Some(item.id.clone()),
        status,
        blocks: vec![Block {
            block_id: "tool".into(),
            content: BlockContent::Tool {
                name,
                status,
                input: Value::Null,
                output,
                result,
            },
        }],
    };
    validate_normalized(&call)?;
    validate_normalized(&result)?;
    Ok(vec![
        TurnChange::UpsertEntry { entry: call },
        TurnChange::UpsertEntry { entry: result },
    ])
}

fn stabilize_blocks(entry: &mut Entry, current: &TurnProjection) {
    let Some(previous) = current
        .entries
        .iter()
        .find(|e| e.entry_id == entry.entry_id)
    else {
        return;
    };
    let mut incoming = std::mem::take(&mut entry.blocks);
    for old in &previous.blocks {
        if let Some(index) = incoming.iter().position(|b| b.block_id == old.block_id) {
            entry.blocks.push(incoming.remove(index));
        } else {
            entry.blocks.push(old.clone());
        }
    }
    entry.blocks.extend(incoming);
}

fn text<'a>(fields: &'a Fields, key: &str) -> ConversationResult<&'a str> {
    fields
        .get(key)
        .and_then(Json::as_str)
        .ok_or(ConversationError::Invalid("source text"))
}

fn validate_normalized(entry: &Entry) -> ConversationResult<()> {
    entry.validate(TurnRole::Assistant)
}

fn fields_tree(fields: &Fields, excluded: &[&str]) -> ConversationResult<Value> {
    let object = Json::Object(
        fields
            .iter()
            .filter(|(key, _)| !excluded.contains(&key.as_str()))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect(),
    );
    let value = json_tree(&object);
    value.validate().map_err(|error| match error {
        ItemError::Capacity => ConversationError::Capacity,
        ItemError::InvalidMutation => ConversationError::Invalid("structured content"),
        _ => ConversationError::Schema,
    })?;
    Ok(value)
}

/// Objects have an explicit wrapper, leaving non-integer numbers lossless and
/// unambiguous without inventing an unsupported Weft floating-point primitive.
/// All strings, keys, objects, and arrays still become real CRDT containers.
fn json_tree(value: &Json) -> Value {
    match value {
        Json::Null => Value::Null,
        Json::Bool(value) => Value::Bool(*value),
        Json::Number(value) => value.as_i64().map_or_else(
            || Value::Map([("number".into(), Value::Text(value.to_string()))].into()),
            Value::Integer,
        ),
        Json::String(value) => Value::Text(value.clone()),
        Json::Array(values) => Value::List(values.iter().map(json_tree).collect()),
        Json::Object(fields) => Value::Map(
            [(
                "object".into(),
                Value::Map(
                    fields
                        .iter()
                        .map(|(k, v)| (k.clone(), json_tree(v)))
                        .collect(),
                ),
            )]
            .into(),
        ),
    }
}
