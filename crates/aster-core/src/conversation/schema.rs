use std::collections::{BTreeMap, BTreeSet};

use weft_core::items::{ItemBodyAvailability, ItemBodySnapshot, ItemBodyValue as Value};

use super::*;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct EventReceipt {
    pub sequence: u64,
    pub digest: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct PendingEvent {
    pub event_id: String,
    pub receipt: EventReceipt,
    pub next_change: usize,
    pub next_entry: usize,
}

#[derive(Clone, Debug)]
pub(super) struct Body {
    pub initial_digest: String,
    pub projection: TurnProjection,
    pub events: BTreeMap<String, EventReceipt>,
    pub pending_event: Option<PendingEvent>,
}

pub(super) fn map(fields: impl IntoIterator<Item = (impl Into<String>, Value)>) -> Value {
    Value::Map(fields.into_iter().map(|(k, v)| (k.into(), v)).collect())
}

fn optional(value: &Option<String>) -> Value {
    value
        .as_ref()
        .map_or(Value::Null, |s| Value::Text(s.clone()))
}

pub(super) fn status_name(status: TurnStatus) -> &'static str {
    match status {
        TurnStatus::Running => "running",
        TurnStatus::Completed => "completed",
        TurnStatus::Interrupted => "interrupted",
        TurnStatus::Failed => "failed",
    }
}

pub(super) fn encode_block(block: &Block) -> Value {
    let mut fields = BTreeMap::from([("block_id".into(), Value::Text(block.block_id.clone()))]);
    let kind = match &block.content {
        BlockContent::Text { text }
        | BlockContent::Thought { text }
        | BlockContent::Plan { text } => {
            fields.insert("text".into(), Value::Text(text.clone()));
            match &block.content {
                BlockContent::Text { .. } => "text",
                BlockContent::Thought { .. } => "thought",
                _ => "plan",
            }
        }
        BlockContent::Tool {
            name,
            status,
            input,
            output,
            result,
        } => {
            fields.insert("name".into(), Value::Text(name.clone()));
            fields.insert("status".into(), Value::Text(status_name(*status).into()));
            fields.insert("input".into(), input.clone());
            fields.insert("output".into(), Value::Text(output.clone()));
            fields.insert("result".into(), result.clone());
            "tool"
        }
        BlockContent::PlanSteps { explanation, steps } => {
            fields.insert("explanation".into(), optional(explanation));
            fields.insert(
                "steps".into(),
                Value::List(
                    steps
                        .iter()
                        .map(|step| {
                            map([
                                ("step", Value::Text(step.step.clone())),
                                (
                                    "status",
                                    Value::Text(
                                        match step.status {
                                            PlanStepStatus::Pending => "pending",
                                            PlanStepStatus::InProgress => "in_progress",
                                            PlanStepStatus::Completed => "completed",
                                        }
                                        .into(),
                                    ),
                                ),
                            ])
                        })
                        .collect(),
                ),
            );
            "plan_steps"
        }
        BlockContent::DocumentRef { item_id } => {
            fields.insert("item_id".into(), Value::Text(item_id.clone()));
            "document_ref"
        }
    };
    fields.insert("kind".into(), Value::Text(kind.into()));
    Value::Map(fields)
}

pub(super) fn encode_entry(entry: &Entry) -> Value {
    map([
        ("entry_id", Value::Text(entry.entry_id.clone())),
        ("source_item_id", optional(&entry.source_item_id)),
        (
            "role",
            Value::Text(
                match entry.role {
                    EntryRole::User => "user",
                    EntryRole::Assistant => "assistant",
                    EntryRole::Tool => "tool",
                }
                .into(),
            ),
        ),
        ("tool_call_id", optional(&entry.tool_call_id)),
        ("status", Value::Text(status_name(entry.status).into())),
        (
            "blocks",
            Value::List(entry.blocks.iter().map(encode_block).collect()),
        ),
    ])
}

pub(super) fn encode_receipt(receipt: &EventReceipt) -> Value {
    map([
        ("sequence", Value::Integer(receipt.sequence as i64)),
        ("digest", Value::Text(receipt.digest.clone())),
    ])
}

/// Receipts have nonzero sequences, checked before decoding or reducing them.
pub(super) fn receipt_segment_start(sequence: u64) -> u64 {
    ((sequence - 1) / MAX_RECEIPT_SEGMENT_EVENTS as u64) * MAX_RECEIPT_SEGMENT_EVENTS as u64 + 1
}

fn encode_segments(events: &BTreeMap<String, EventReceipt>) -> Value {
    let mut segments = BTreeMap::<String, BTreeMap<String, Value>>::new();
    for (id, receipt) in events {
        segments
            .entry(receipt_segment_start(receipt.sequence).to_string())
            .or_default()
            .insert(id.clone(), encode_receipt(receipt));
    }
    Value::Map(
        segments
            .into_iter()
            .map(|(start, receipts)| (start, Value::Map(receipts)))
            .collect(),
    )
}

pub(super) fn encode_pending(pending: &Option<PendingEvent>) -> Value {
    pending.as_ref().map_or(Value::Null, |pending| {
        map([
            ("event_id", Value::Text(pending.event_id.clone())),
            ("sequence", Value::Integer(pending.receipt.sequence as i64)),
            ("digest", Value::Text(pending.receipt.digest.clone())),
            ("next_change", Value::Integer(pending.next_change as i64)),
            ("next_entry", Value::Integer(pending.next_entry as i64)),
        ])
    })
}

impl Body {
    pub(super) fn encode(&self, record: &TurnRecord) -> Value {
        map([
            ("publication_ready", Value::Bool(true)),
            ("pending_event", encode_pending(&self.pending_event)),
            (
                "schema_version",
                Value::Integer(CONVERSATION_BODY_SCHEMA_VERSION.into()),
            ),
            (
                "record_digest",
                Value::Text(digest(record).expect("record contains serializable fields")),
            ),
            ("initial_digest", Value::Text(self.initial_digest.clone())),
            (
                "status",
                Value::Text(status_name(self.projection.status).into()),
            ),
            ("error", optional(&self.projection.error)),
            (
                "next_sequence",
                Value::Integer(self.projection.next_sequence as i64),
            ),
            (
                "entries",
                Value::List(self.projection.entries.iter().map(encode_entry).collect()),
            ),
            ("event_segments", encode_segments(&self.events)),
        ])
    }
}

struct Fields<'a>(&'a BTreeMap<String, Value>);
impl<'a> Fields<'a> {
    fn new(value: &'a Value, count: usize) -> ConversationResult<Self> {
        match value {
            Value::Map(fields) if fields.len() == count => Ok(Self(fields)),
            _ => Err(ConversationError::Schema),
        }
    }
    fn get(&self, key: &str) -> ConversationResult<&'a Value> {
        self.0.get(key).ok_or(ConversationError::Schema)
    }
    fn text(&self, key: &str) -> ConversationResult<&'a str> {
        match self.get(key)? {
            Value::Text(value) => Ok(value),
            _ => Err(ConversationError::Schema),
        }
    }
    fn optional(&self, key: &str) -> ConversationResult<Option<String>> {
        match self.get(key)? {
            Value::Null => Ok(None),
            Value::Text(value) => Ok(Some(value.clone())),
            _ => Err(ConversationError::Schema),
        }
    }
    fn integer(&self, key: &str) -> ConversationResult<u64> {
        match self.get(key)? {
            Value::Integer(value) if *value >= 0 => Ok(*value as u64),
            _ => Err(ConversationError::Schema),
        }
    }
    fn list(&self, key: &str) -> ConversationResult<&'a [Value]> {
        match self.get(key)? {
            Value::List(value) => Ok(value),
            _ => Err(ConversationError::Schema),
        }
    }
}

fn status(value: &str) -> ConversationResult<TurnStatus> {
    match value {
        "running" => Ok(TurnStatus::Running),
        "completed" => Ok(TurnStatus::Completed),
        "interrupted" => Ok(TurnStatus::Interrupted),
        "failed" => Ok(TurnStatus::Failed),
        _ => Err(ConversationError::Schema),
    }
}

fn decode_block(value: &Value) -> ConversationResult<Block> {
    let Value::Map(fields) = value else {
        return Err(ConversationError::Schema);
    };
    let fields = Fields(fields);
    let kind = fields.text("kind")?;
    let content = match kind {
        "text" | "thought" | "plan" if fields.0.len() == 3 => {
            let text = fields.text("text")?.into();
            match kind {
                "text" => BlockContent::Text { text },
                "thought" => BlockContent::Thought { text },
                _ => BlockContent::Plan { text },
            }
        }
        "tool" if fields.0.len() == 7 => BlockContent::Tool {
            name: fields.text("name")?.into(),
            status: status(fields.text("status")?)?,
            input: fields.get("input")?.clone(),
            output: fields.text("output")?.into(),
            result: fields.get("result")?.clone(),
        },
        "plan_steps" if fields.0.len() == 4 => BlockContent::PlanSteps {
            explanation: fields.optional("explanation")?,
            steps: fields
                .list("steps")?
                .iter()
                .map(|value| {
                    let fields = Fields::new(value, 2)?;
                    Ok(PlanStep {
                        step: fields.text("step")?.into(),
                        status: match fields.text("status")? {
                            "pending" => PlanStepStatus::Pending,
                            "in_progress" => PlanStepStatus::InProgress,
                            "completed" => PlanStepStatus::Completed,
                            _ => return Err(ConversationError::Schema),
                        },
                    })
                })
                .collect::<ConversationResult<_>>()?,
        },
        "document_ref" if fields.0.len() == 3 => BlockContent::DocumentRef {
            item_id: fields.text("item_id")?.into(),
        },
        _ => return Err(ConversationError::Schema),
    };
    Ok(Block {
        block_id: fields.text("block_id")?.into(),
        content,
    })
}

fn decode_entry(value: &Value) -> ConversationResult<Entry> {
    let fields = Fields::new(value, 6)?;
    Ok(Entry {
        entry_id: fields.text("entry_id")?.into(),
        source_item_id: fields.optional("source_item_id")?,
        role: match fields.text("role")? {
            "user" => EntryRole::User,
            "assistant" => EntryRole::Assistant,
            "tool" => EntryRole::Tool,
            _ => return Err(ConversationError::Schema),
        },
        tool_call_id: fields.optional("tool_call_id")?,
        status: status(fields.text("status")?)?,
        blocks: fields
            .list("blocks")?
            .iter()
            .map(decode_block)
            .collect::<ConversationResult<_>>()?,
    })
}

pub(super) fn validate_entry(entry: &Entry, role: TurnRole) -> ConversationResult<()> {
    id(&entry.entry_id)?;
    if let Some(value) = &entry.source_item_id {
        id(value)?;
    }
    if let Some(value) = &entry.tool_call_id {
        id(value)?;
    }
    if (role == TurnRole::User) != (entry.role == EntryRole::User)
        || (entry.role == EntryRole::Tool && entry.tool_call_id.is_none())
    {
        return Err(ConversationError::Invalid("entry role"));
    }
    if entry.blocks.len() > MAX_ENTRY_BLOCKS {
        return Err(ConversationError::Capacity);
    }
    let mut ids = BTreeSet::new();
    for block in &entry.blocks {
        id(&block.block_id)?;
        if !ids.insert(&block.block_id) {
            return Err(ConversationError::Conflict);
        }
        match &block.content {
            BlockContent::Tool { name, status, .. } => {
                id(name)?;
                if entry.tool_call_id.is_none()
                    || (entry.status.is_terminal() && !status.is_terminal())
                {
                    return Err(ConversationError::Invalid("tool state"));
                }
            }
            BlockContent::DocumentRef { item_id } => id(item_id)?,
            BlockContent::PlanSteps { steps, .. } if steps.len() > MAX_ENTRY_BLOCKS => {
                return Err(ConversationError::Capacity);
            }
            _ => {}
        }
    }
    encode_entry(entry).validate().map_err(structure_error)
}

pub(super) fn decode_body(
    record: &TurnRecord,
    snapshot: &ItemBodySnapshot,
) -> ConversationResult<Option<Body>> {
    decode_stored_body(record, snapshot).map_err(stored_validation)
}

fn decode_stored_body(
    record: &TurnRecord,
    snapshot: &ItemBodySnapshot,
) -> ConversationResult<Option<Body>> {
    if snapshot.state.key != record.key || record.key.space.app_id != "aster" {
        return Err(ConversationError::Conflict);
    }
    if snapshot.state.availability != ItemBodyAvailability::Ready {
        if snapshot.text.is_some() || snapshot.structured.is_some() {
            return Err(ConversationError::Schema);
        }
        return Err(ConversationError::NotReady(snapshot.state.availability));
    }
    if snapshot.text.is_some() {
        return Err(ConversationError::Schema);
    }
    let tree = snapshot
        .structured
        .as_ref()
        .ok_or(ConversationError::Schema)?;
    if !publication_ready(tree)? {
        return Ok(None);
    }
    // The entire decoded tree shares one budget. Segments are a storage layout,
    // not independently loaded pages or separately granted capacity.
    tree.validate().map_err(structure_error)?;
    let fields = Fields::new(tree, 10)?;
    if fields.integer("schema_version")? != u64::from(CONVERSATION_BODY_SCHEMA_VERSION)
        || fields.text("record_digest")? != digest(record)?
    {
        return Err(ConversationError::Schema);
    }
    let next_sequence = fields.integer("next_sequence")?;
    let Value::Map(segments) = fields.get("event_segments")? else {
        return Err(ConversationError::Schema);
    };
    let event_count = next_sequence
        .checked_sub(1)
        .ok_or(ConversationError::Schema)?;
    if segments.len() as u64 != event_count.div_ceil(MAX_RECEIPT_SEGMENT_EVENTS as u64) {
        return Err(ConversationError::Schema);
    }
    let mut events = BTreeMap::new();
    let mut sequences = BTreeSet::new();
    for (segment, value) in segments {
        let start: u64 = segment.parse().map_err(|_| ConversationError::Schema)?;
        if start == 0
            || start >= next_sequence
            || start != receipt_segment_start(start)
            || *segment != start.to_string()
        {
            return Err(ConversationError::Schema);
        }
        let Value::Map(receipts) = value else {
            return Err(ConversationError::Schema);
        };
        // Every earlier segment is full; only the final segment may be partial.
        let expected = (next_sequence - start).min(MAX_RECEIPT_SEGMENT_EVENTS as u64);
        if receipts.len() as u64 != expected {
            return Err(ConversationError::Schema);
        }
        for (event_id, value) in receipts {
            id(event_id)?;
            let fields = Fields::new(value, 2)?;
            let sequence = fields.integer("sequence")?;
            let digest = fields.text("digest")?.to_owned();
            if sequence < start
                || sequence >= start + expected
                || !sequences.insert(sequence)
                || !is_digest(&digest)
                || events
                    .insert(event_id.clone(), EventReceipt { sequence, digest })
                    .is_some()
            {
                return Err(ConversationError::Schema);
            }
        }
    }
    if events.len() as u64 != event_count {
        return Err(ConversationError::Schema);
    }
    let entries = fields.list("entries")?;
    if entries.len() > MAX_TURN_ENTRIES {
        return Err(ConversationError::Capacity);
    }
    let entries = entries
        .iter()
        .map(decode_entry)
        .collect::<ConversationResult<Vec<_>>>()?;
    let mut ids = BTreeSet::new();
    for entry in &entries {
        validate_entry(entry, record.role)?;
        if !ids.insert(&entry.entry_id) {
            return Err(ConversationError::Schema);
        }
    }
    let initial_digest = fields.text("initial_digest")?.to_owned();
    let status = status(fields.text("status")?)?;
    let pending_event = match fields.get("pending_event")? {
        Value::Null => None,
        value => {
            let pending = Fields::new(value, 5)?;
            let event_id = pending.text("event_id")?.to_owned();
            id(&event_id)?;
            let receipt = EventReceipt {
                sequence: pending.integer("sequence")?,
                digest: pending.text("digest")?.into(),
            };
            let next_change = pending.integer("next_change")?;
            let next_entry = pending.integer("next_entry")?;
            if receipt.sequence != next_sequence
                || !is_digest(&receipt.digest)
                || events.contains_key(&event_id)
                || status.is_terminal()
                || record.role != TurnRole::Assistant
                || next_change > MAX_EVENT_CHANGES as u64
                || next_entry > entries.len() as u64
            {
                return Err(ConversationError::Schema);
            }
            Some(PendingEvent {
                event_id,
                receipt,
                next_change: next_change as usize,
                next_entry: next_entry as usize,
            })
        }
    };
    if !is_digest(&initial_digest)
        || (status.is_terminal()
            && entries
                .iter()
                .any(|entry| !status.permits_entry_observation(entry)))
        || (record.role == TurnRole::User
            && (status != TurnStatus::Completed || !events.is_empty()))
    {
        return Err(ConversationError::Schema);
    }
    if record.role == TurnRole::User {
        // The initial submission remains tied to the organization intent even if
        // its body arrived later. A changed projection cannot become new input.
        if initial_digest != digest(&(record, &entries, status))?
            || entries.len() != 1
            || entries[0].blocks.len() != 1
        {
            return Err(ConversationError::Schema);
        }
        let BlockContent::Text { text } = &entries[0].blocks[0].content else {
            return Err(ConversationError::Schema);
        };
        if record.input_digest.as_deref() != Some(blake3::hash(text.as_bytes()).to_hex().as_str()) {
            return Err(ConversationError::Schema);
        }
    }
    Ok(Some(Body {
        initial_digest,
        projection: TurnProjection {
            status,
            error: fields.optional("error")?,
            entries,
            next_sequence,
        },
        events,
        pending_event,
    }))
}

/// An application publication has explicit opening/closing markers. Loro can
/// apply a dependency-complete raw prefix before the closing marker arrives;
/// pending == 0 is not evidence that the application tree is complete.
fn publication_ready(tree: &Value) -> ConversationResult<bool> {
    let Value::Map(fields) = tree else {
        return Err(ConversationError::Schema);
    };
    if fields.is_empty() {
        return Ok(false);
    }
    for (key, value) in fields {
        let valid = match (key.as_str(), value) {
            ("publication_ready", Value::Bool(_))
            | ("record_digest" | "initial_digest" | "status", Value::Text(_))
            | ("error", Value::Text(_) | Value::Null)
            | ("entries", Value::List(_))
            | ("event_segments", Value::Map(_))
            | ("pending_event", Value::Map(_) | Value::Null) => true,
            ("schema_version", Value::Integer(version)) => {
                *version == i64::from(CONVERSATION_BODY_SCHEMA_VERSION)
            }
            ("next_sequence", Value::Integer(sequence)) => *sequence > 0,
            _ => false,
        };
        if !valid {
            return Err(ConversationError::Schema);
        }
    }
    match fields.get("publication_ready") {
        Some(Value::Bool(ready)) => Ok(*ready),
        _ => Err(ConversationError::Schema),
    }
}

pub(super) fn is_digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// Project one bounded independent body, never the conversation history.
pub fn project_body(
    record: &TurnRecord,
    snapshot: &ItemBodySnapshot,
) -> ConversationResult<TurnContent> {
    match decode_body(record, snapshot) {
        Ok(Some(body)) if body.pending_event.is_none() => Ok(TurnContent::Ready(body.projection)),
        Ok(Some(_)) => Ok(TurnContent::Preparing),
        Ok(None) => Ok(TurnContent::Preparing),
        Err(ConversationError::NotReady(availability)) => {
            Ok(TurnContent::Unavailable(availability))
        }
        Err(error) => Err(error),
    }
}
