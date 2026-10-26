use weft_core::items::{
    ItemBodyMutation as Mutation, ItemBodyPath as Path, ItemBodyPathSegment as Segment,
    ItemBodySnapshot, ItemBodyValue as Value, MAX_ITEM_BODY_MUTATIONS, MutateItemBody,
};

use super::{schema::*, *};

#[derive(Clone, Debug)]
pub struct PreparedEvents {
    /// Submit this exact command, including its expected frontier, on retry.
    /// Alternatively reload and reduce the same durable SourceEvents again.
    pub request: Option<MutateItemBody>,
    /// Events completed by this command, excluding a partially published event.
    pub applied_events: usize,
    pub duplicate_events: usize,
    /// After acknowledging this command, reload and replay the same event batch.
    /// Its durable body cursor skips already applied changes and entry seals.
    pub has_more: bool,
}

/// Prepare one bounded publication command without retaining a queue. The whole
/// remaining batch is validated before preparing its first write. Large events
/// retain a digest and change cursor in the body; only their final command commits
/// the event receipt and advances the sequence. Readers see Preparing meanwhile.
/// The caller must durably retain SourceEvents until has_more is false.
pub fn prepare_events(
    record: &TurnRecord,
    snapshot: &ItemBodySnapshot,
    writer_node_id: &str,
    events: &[SourceEvent],
) -> ConversationResult<PreparedEvents> {
    if writer_node_id != record.execution_node_id {
        return Err(ConversationError::WrongWriter);
    }
    if record.role != TurnRole::Assistant {
        return Err(ConversationError::Terminal);
    }
    if events.is_empty() || events.len() > MAX_EVENT_BATCH {
        return Err(ConversationError::Capacity);
    }
    let mut body = decode_body(record, snapshot)?.ok_or(ConversationError::Preparing)?;
    // Do not publish a valid prefix of a semantically invalid batch. This pass
    // retains no mutations and checks the final bounded tree before any I/O.
    let mut final_body = body.clone();
    reduce_events(record, &mut final_body, events, false)?;
    final_body
        .encode(record)
        .validate()
        .map_err(structure_error)?;
    if !final_body.projection.status.is_terminal() {
        validate_failure_reserve(record, &mut final_body)?;
    }
    let mut plan = reduce_events(record, &mut body, events, true)?;
    if plan.mutations.is_empty() && !plan.has_more {
        return Ok(PreparedEvents {
            request: None,
            applied_events: plan.applied,
            duplicate_events: plan.duplicates,
            has_more: false,
        });
    }
    // The opening marker precedes any content operations, and the closing marker
    // follows the cursor. Raw replication may split anywhere between them.
    plan.mutations
        .insert(0, root_set("publication_ready", Value::Bool(false)));
    plan.mutations.push(root_set(
        "pending_event",
        encode_pending(&body.pending_event),
    ));
    plan.mutations.push(root_set(
        "next_sequence",
        Value::Integer(body.projection.next_sequence as i64),
    ));
    plan.mutations
        .push(root_set("publication_ready", Value::Bool(true)));
    body.encode(record).validate().map_err(structure_error)?;
    Mutation::validate_batch(&plan.mutations).map_err(structure_error)?;
    let command_id = format!(
        "aster.events.{}",
        digest(&(
            record.key.clone(),
            &snapshot.state.applied_version,
            &plan.mutations
        ))?
    );
    Ok(PreparedEvents {
        request: Some(MutateItemBody {
            key: record.key.clone(),
            command_id,
            expected_version: Some(snapshot.state.applied_version.clone()),
            mutations: plan.mutations,
        }),
        applied_events: plan.applied,
        duplicate_events: plan.duplicates,
        has_more: plan.has_more,
    })
}

/// A running body must still fit one bounded failure receipt and diagnostic.
/// Reserve against the same tree/text limits instead of raising those limits
/// or deleting already acknowledged content when the next event is rejected.
fn validate_failure_reserve(record: &TurnRecord, body: &mut Body) -> ConversationResult<()> {
    let mut suffix = body.projection.next_sequence;
    let event_id = loop {
        let id = format!("failure-reserve:{suffix:0112}");
        if !body.events.contains_key(&id) {
            break id;
        }
        suffix = suffix.checked_add(1).ok_or(ConversationError::Capacity)?;
    };
    let event = SourceEvent {
        event_id,
        source: record
            .source
            .clone()
            .ok_or(ConversationError::WrongSource)?,
        sequence: body.projection.next_sequence,
        changes: vec![TurnChange::Finish {
            status: TurnStatus::Failed,
            error: Some("x".repeat(64)),
        }],
    };
    body.pending_event = Some(PendingEvent {
        event_id: event.event_id.clone(),
        receipt: EventReceipt {
            sequence: event.sequence,
            digest: digest(&event)?,
        },
        next_change: 0,
        next_entry: body.projection.entries.len(),
    });
    // The cursor is persisted while entries are still being sealed. Failed
    // statuses are shorter than Running, so the unsealed body plus this cursor
    // bounds every intermediate command, including a seal split by mutations.
    // Use the largest entry index to bound its serialized cursor size as well.
    body.encode(record).validate().map_err(structure_error)?;
    body.pending_event = None;
    reduce_events(record, body, &[event], false)?;
    // The final command drops the cursor and adds the receipt and diagnostic.
    body.encode(record).validate().map_err(structure_error)
}

#[derive(Default)]
struct Reduction {
    mutations: Vec<Mutation>,
    applied: usize,
    duplicates: usize,
    has_more: bool,
}

fn root_set(name: &str, value: Value) -> Mutation {
    Mutation::MapSet {
        path: vec![],
        key: name.into(),
        value,
    }
}

fn reduce_events(
    record: &TurnRecord,
    body: &mut Body,
    events: &[SourceEvent],
    bounded: bool,
) -> ConversationResult<Reduction> {
    // Publication markers and cursors consume four operations. Each event also
    // reserves its receipt and, at a segment boundary, one segment creation.
    const PUBLICATION_OPERATIONS: usize = 4;
    let mut result = Reduction::default();
    let mut steps = 0;
    for event in events {
        id(&event.event_id)?;
        if record.source.as_ref() != Some(&event.source) {
            return Err(ConversationError::WrongSource);
        }
        if event.changes.is_empty() || event.changes.len() > MAX_EVENT_CHANGES {
            return Err(ConversationError::Capacity);
        }
        let receipt = EventReceipt {
            sequence: event.sequence,
            digest: digest(event)?,
        };
        if let Some(previous) = body.events.get(&event.event_id) {
            if previous != &receipt {
                return Err(ConversationError::Conflict);
            }
            result.duplicates += 1;
            continue;
        }
        if let Some(pending) = &body.pending_event
            && (pending.event_id != event.event_id || pending.receipt != receipt)
        {
            return Err(ConversationError::Conflict);
        }
        if event.sequence != body.projection.next_sequence {
            return Err(ConversationError::SequenceGap {
                expected: body.projection.next_sequence,
                actual: event.sequence,
            });
        }
        if body.projection.status.is_terminal() {
            return Err(ConversationError::Terminal);
        }
        let segment_start = receipt_segment_start(event.sequence);
        let new_segment = event.sequence == segment_start;
        let receipt_operations = 1 + usize::from(new_segment);
        let content_limit = MAX_ITEM_BODY_MUTATIONS - PUBLICATION_OPERATIONS - receipt_operations;
        let mut cursor = body.pending_event.clone().unwrap_or(PendingEvent {
            event_id: event.event_id.clone(),
            receipt: receipt.clone(),
            next_change: 0,
            next_entry: 0,
        });
        if cursor.next_change > event.changes.len() {
            return Err(ConversationError::Schema);
        }
        while cursor.next_change < event.changes.len() {
            let mut candidate = body.projection.clone();
            let mut next = cursor.clone();
            let mut group = Vec::new();
            reduce_step(
                record,
                &mut candidate,
                &event.changes[cursor.next_change],
                &mut next,
                &mut group,
            )?;
            if group.len() > content_limit {
                return Err(ConversationError::Capacity);
            }
            if bounded
                && (steps >= MAX_PUBLICATION_STEPS
                    || result.mutations.len() + group.len() > content_limit)
            {
                body.pending_event = Some(cursor);
                result.has_more = true;
                return Ok(result);
            }
            body.projection = candidate;
            cursor = next;
            steps += 1;
            if bounded {
                result.mutations.extend(group);
            }
        }
        if bounded {
            if result.mutations.len() > content_limit {
                body.pending_event = Some(cursor);
                result.has_more = true;
                return Ok(result);
            }
            if new_segment {
                result.mutations.push(Mutation::MapSet {
                    path: vec![key("event_segments")],
                    key: segment_start.to_string(),
                    value: Value::Map(Default::default()),
                });
            }
            result.mutations.push(Mutation::MapSet {
                path: vec![key("event_segments"), key(&segment_start.to_string())],
                key: event.event_id.clone(),
                value: encode_receipt(&receipt),
            });
        }
        body.events.insert(event.event_id.clone(), receipt);
        body.projection.next_sequence += 1;
        body.pending_event = None;
        result.applied += 1;
    }
    Ok(result)
}

fn reduce_step(
    record: &TurnRecord,
    projection: &mut TurnProjection,
    change: &TurnChange,
    cursor: &mut PendingEvent,
    mutations: &mut Vec<Mutation>,
) -> ConversationResult<()> {
    if projection.status.is_terminal() {
        return Err(ConversationError::Terminal);
    }
    if let TurnChange::Finish { status, .. } = change {
        if !status.is_terminal() {
            return Err(ConversationError::Invalid("turn terminal status"));
        }
        if *status == TurnStatus::Completed
            && projection
                .entries
                .iter()
                .any(|entry| !status.permits_entry_observation(entry))
        {
            return Err(ConversationError::Invalid("unfinished entry"));
        }
        if *status != TurnStatus::Completed
            && let Some(index) = (cursor.next_entry..projection.entries.len())
                .find(|&i| !projection.entries[i].status.is_terminal())
        {
            let entry = &mut projection.entries[index];
            // Status is an enum field, not user text. Replacing only these scalar
            // fields bounds one seal by MAX_ENTRY_BLOCKS + 1, preserving every
            // content container and previously completed tool result.
            for (block_index, block) in entry.blocks.iter_mut().enumerate() {
                if let BlockContent::Tool {
                    status: tool_status,
                    ..
                } = &mut block.content
                    && !tool_status.is_terminal()
                {
                    let mut path = entry_path(index);
                    path.extend([key("blocks"), Segment::Index(block_index as u32)]);
                    mutations.push(Mutation::MapSet {
                        path,
                        key: "status".into(),
                        value: Value::Text(status_name(*status).into()),
                    });
                    *tool_status = *status;
                }
            }
            mutations.push(Mutation::MapSet {
                path: entry_path(index),
                key: "status".into(),
                value: Value::Text(status_name(*status).into()),
            });
            entry.status = *status;
            cursor.next_entry = index + 1;
            return Ok(());
        }
    } else if cursor.next_entry != 0 {
        return Err(ConversationError::Schema);
    }
    reduce_change(record, projection, change, mutations)?;
    cursor.next_change += 1;
    cursor.next_entry = 0;
    Ok(())
}

fn key(value: &str) -> Segment {
    Segment::Key(value.into())
}
fn entry_path(index: usize) -> Path {
    vec![key("entries"), Segment::Index(index as u32)]
}

fn locate(projection: &TurnProjection, entry_id: &str) -> ConversationResult<usize> {
    projection
        .entries
        .iter()
        .position(|e| e.entry_id == entry_id)
        .ok_or(ConversationError::Invalid("unknown entry"))
}

fn reduce_change(
    record: &TurnRecord,
    projection: &mut TurnProjection,
    change: &TurnChange,
    mutations: &mut Vec<Mutation>,
) -> ConversationResult<()> {
    match change {
        TurnChange::UpsertEntry { entry } => {
            validate_entry(entry, record.role)?;
            if let Some(index) = projection
                .entries
                .iter()
                .position(|e| e.entry_id == entry.entry_id)
            {
                update_entry(&projection.entries[index], entry, index, mutations)?;
                projection.entries[index] = entry.clone();
            } else {
                if projection.entries.len() >= MAX_TURN_ENTRIES {
                    return Err(ConversationError::Capacity);
                }
                mutations.push(Mutation::ListInsert {
                    path: vec![key("entries")],
                    index: projection.entries.len() as u32,
                    values: vec![encode_entry(entry)],
                });
                projection.entries.push(entry.clone());
            }
        }
        TurnChange::AppendBlock { entry_id, block } => {
            let index = locate(projection, entry_id)?;
            let old = &projection.entries[index];
            let mut new = old.clone();
            new.blocks.push(block.clone());
            validate_entry(&new, record.role)?;
            update_entry(old, &new, index, mutations)?;
            projection.entries[index] = new;
        }
        TurnChange::AppendText {
            entry_id,
            block_id,
            text,
        } => {
            if text.len() > weft_core::items::MAX_ITEM_BODY_BYTES {
                return Err(ConversationError::Capacity);
            }
            if text.contains('\0') {
                return Err(ConversationError::Invalid("text"));
            }
            let index = locate(projection, entry_id)?;
            let entry = &mut projection.entries[index];
            if entry.status.is_terminal() {
                return Err(ConversationError::Terminal);
            }
            let block_index = entry
                .blocks
                .iter()
                .position(|b| &b.block_id == block_id)
                .ok_or(ConversationError::Invalid("unknown block"))?;
            let (current, field) = match &mut entry.blocks[block_index].content {
                BlockContent::Text { text }
                | BlockContent::Thought { text }
                | BlockContent::Plan { text } => (text, "text"),
                BlockContent::Tool { status, output, .. } if !status.is_terminal() => {
                    (output, "output")
                }
                BlockContent::Tool { .. } => return Err(ConversationError::Terminal),
                BlockContent::DocumentRef { .. } | BlockContent::PlanSteps { .. } => {
                    return Err(ConversationError::Invalid("text block"));
                }
            };
            if !text.is_empty() {
                if text.len() > weft_core::items::MAX_ITEM_BODY_BYTES.saturating_sub(current.len())
                {
                    return Err(ConversationError::Capacity);
                }
                let mut path = entry_path(index);
                path.extend([
                    key("blocks"),
                    Segment::Index(block_index as u32),
                    key(field),
                ]);
                mutations.push(Mutation::TextInsert {
                    path,
                    index: current.chars().count() as u32,
                    text: text.clone(),
                });
                current.push_str(text);
            }
        }
        TurnChange::CompleteEntry { entry_id, status } => {
            if !status.is_terminal() {
                return Err(ConversationError::Invalid("entry terminal status"));
            }
            let index = locate(projection, entry_id)?;
            let old = &projection.entries[index];
            let new = seal_entry(old, *status);
            update_entry(old, &new, index, mutations)?;
            projection.entries[index] = new;
        }
        TurnChange::Finish { status, error } => {
            if !status.is_terminal() {
                return Err(ConversationError::Invalid("turn terminal status"));
            }
            // Failed/interrupted turns were sealed in bounded commands. A
            // completed turn preserves only the identified running tool facts.
            if projection
                .entries
                .iter()
                .any(|entry| !status.permits_entry_observation(entry))
            {
                return Err(ConversationError::Invalid("unfinished entry"));
            }
            mutations.push(Mutation::MapSet {
                path: vec![],
                key: "status".into(),
                value: Value::Text(status_name(*status).into()),
            });
            if let Some(error) = error {
                mutations.push(Mutation::MapSet {
                    path: vec![],
                    key: "error".into(),
                    value: Value::Text(error.clone()),
                });
            }
            projection.status = *status;
            projection.error = error.clone();
        }
    }
    if mutations.len() > MAX_ITEM_BODY_MUTATIONS {
        return Err(ConversationError::Capacity);
    }
    Ok(())
}

fn seal_entry(old: &Entry, status: TurnStatus) -> Entry {
    let mut new = old.clone();
    new.status = status;
    for block in &mut new.blocks {
        if let BlockContent::Tool {
            status: tool_status,
            ..
        } = &mut block.content
            && !tool_status.is_terminal()
        {
            *tool_status = status;
        }
    }
    new
}

fn update_entry(
    old: &Entry,
    new: &Entry,
    index: usize,
    mutations: &mut Vec<Mutation>,
) -> ConversationResult<()> {
    if old == new {
        return Ok(());
    }
    if old.status.is_terminal() {
        return Err(ConversationError::Terminal);
    }
    if old.entry_id != new.entry_id
        || old.source_item_id != new.source_item_id
        || old.role != new.role
        || old.tool_call_id != new.tool_call_id
        || new.blocks.len() < old.blocks.len()
    {
        return Err(ConversationError::Conflict);
    }
    for (old, new) in old.blocks.iter().zip(&new.blocks) {
        if old.block_id != new.block_id
            || std::mem::discriminant(&old.content) != std::mem::discriminant(&new.content)
        {
            return Err(ConversationError::Conflict);
        }
        match (&old.content, &new.content) {
            (
                BlockContent::Tool { name, status, .. },
                BlockContent::Tool {
                    name: next_name, ..
                },
            ) => {
                if name != next_name {
                    return Err(ConversationError::Conflict);
                }
                if status.is_terminal() && old != new {
                    return Err(ConversationError::Terminal);
                }
            }
            (BlockContent::DocumentRef { .. }, _) if old != new => {
                return Err(ConversationError::Conflict);
            }
            _ => {}
        }
    }
    diff_value(
        &encode_entry(old),
        &encode_entry(new),
        &entry_path(index),
        mutations,
    );
    Ok(())
}

/// Preserve existing container identities, including tool argument/result trees.
fn diff_value(old: &Value, new: &Value, path: &Path, out: &mut Vec<Mutation>) {
    if old == new {
        return;
    }
    match (old, new) {
        (Value::Text(old), Value::Text(new)) => diff_text(old, new, path, out),
        (Value::Map(old), Value::Map(new)) => {
            for name in old.keys().filter(|name| !new.contains_key(*name)) {
                out.push(Mutation::MapDelete {
                    path: path.clone(),
                    key: name.clone(),
                });
            }
            for (name, new) in new {
                let mut child = path.clone();
                child.push(Segment::Key(name.clone()));
                if let Some(old) = old.get(name) {
                    diff_value(old, new, &child, out);
                } else {
                    out.push(Mutation::MapSet {
                        path: path.clone(),
                        key: name.clone(),
                        value: new.clone(),
                    });
                }
            }
        }
        (Value::List(old), Value::List(new)) => {
            // Reclaim the discarded suffix before growing retained values. The
            // prefix indexes stay valid and split raw frontiers avoid retaining
            // both obsolete tail data and its enlarged replacement at once.
            if new.len() < old.len() {
                out.push(Mutation::ListDelete {
                    path: path.clone(),
                    index: new.len() as u32,
                    len: (old.len() - new.len()) as u32,
                });
            }
            for (index, (old, new)) in old.iter().zip(new).enumerate() {
                let mut child = path.clone();
                child.push(Segment::Index(index as u32));
                diff_value(old, new, &child, out);
            }
            if new.len() > old.len() {
                out.push(Mutation::ListInsert {
                    path: path.clone(),
                    index: old.len() as u32,
                    values: new[old.len()..].to_vec(),
                });
            }
        }
        _ => {
            let (last, parent) = path.split_last().expect("entry field always has a path");
            match last {
                Segment::Key(name) => out.push(Mutation::MapSet {
                    path: parent.to_vec(),
                    key: name.clone(),
                    value: new.clone(),
                }),
                Segment::Index(index) => {
                    out.push(Mutation::ListDelete {
                        path: parent.to_vec(),
                        index: *index,
                        len: 1,
                    });
                    out.push(Mutation::ListInsert {
                        path: parent.to_vec(),
                        index: *index,
                        values: vec![new.clone()],
                    });
                }
            }
        }
    }
}

fn diff_text(old: &str, new: &str, path: &Path, out: &mut Vec<Mutation>) {
    let prefix = old
        .chars()
        .zip(new.chars())
        .take_while(|(a, b)| a == b)
        .count();
    let old_count = old.chars().count();
    let new_count = new.chars().count();
    let suffix = old
        .chars()
        .rev()
        .zip(new.chars().rev())
        .take((old_count - prefix).min(new_count - prefix))
        .take_while(|(a, b)| a == b)
        .count();
    let removed = old_count - prefix - suffix;
    if removed > 0 {
        out.push(Mutation::TextDelete {
            path: path.clone(),
            index: prefix as u32,
            len: removed as u32,
        });
    }
    let inserted: String = new
        .chars()
        .skip(prefix)
        .take(new_count - prefix - suffix)
        .collect();
    if !inserted.is_empty() {
        out.push(Mutation::TextInsert {
            path: path.clone(),
            index: prefix as u32,
            text: inserted,
        });
    }
}
