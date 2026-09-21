use super::*;
use aster_core::conversation::*;
use serde::Deserialize;
use std::io::{BufRead, BufWriter, Read};
use weft_core::items::{ItemBatchReceipt, ItemBodyState, ItemBodyValue};

pub(super) const APPEND_TEXT: &str = "\nS17 incremental append: 多字节🙂\n";
const LINE_LIMIT: usize = 32 * 1024;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct InputTurn {
    pub input_id: String,
    pub role: TurnRole,
    pub predecessor: Option<String>,
    pub entries: Vec<InputEntry>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct InputEntry {
    entry_id: String,
    kind: String,
    text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    tool_call_id: Option<String>,
}

impl InputTurn {
    pub fn validate(&self, index: usize) -> Result<()> {
        let assistant = !index.is_multiple_of(2);
        require(
            self.input_id == format!("turn-{index:08}"),
            "input turn ID/order mismatch",
        )?;
        require(
            self.role
                == if assistant {
                    TurnRole::Assistant
                } else {
                    TurnRole::User
                },
            "input role/order mismatch",
        )?;
        require(
            self.predecessor == index.checked_sub(1).map(|i| format!("turn-{i:08}")),
            "input predecessor mismatch",
        )?;
        require(
            self.entries.len() == if assistant { 2 } else { 1 },
            "unexpected fixture entry cardinality",
        )?;
        let text = &self.entries[0];
        require(
            text.entry_id == format!("entry-{index}-text")
                && text.kind == "text"
                && text.tool_call_id.is_none()
                && text.text.len() == 2048,
            "invalid fixture text entry",
        )?;
        if assistant {
            let tool = &self.entries[1];
            require(
                tool.entry_id == format!("entry-{index}-tool")
                    && tool.kind == "tool_result"
                    && tool.tool_call_id.as_deref() == Some(format!("tool-{index}").as_str())
                    && !tool.text.is_empty(),
                "invalid fixture tool entry",
            )?;
        }
        Ok(())
    }
    pub fn text(&self) -> &str {
        &self.entries[0].text
    }
    pub fn source(&self) -> SourceTurn {
        SourceTurn {
            thread_id: "s17-synthetic-thread".into(),
            turn_id: self.input_id.clone(),
        }
    }
    pub fn expected_entries(&self, appended: bool) -> Vec<Entry> {
        if self.role == TurnRole::User {
            return vec![Entry {
                entry_id: "input".into(),
                source_item_id: None,
                role: EntryRole::User,
                tool_call_id: None,
                status: TurnStatus::Completed,
                blocks: vec![Block {
                    block_id: "text".into(),
                    content: BlockContent::Text {
                        text: self.text().into(),
                    },
                }],
            }];
        }
        let text = &self.entries[0];
        let mut split = text.text.len() / 2;
        while !text.text.is_char_boundary(split) {
            split -= 1;
        }
        let tool = &self.entries[1];
        vec![
            Entry {
                entry_id: text.entry_id.clone(),
                source_item_id: Some(text.entry_id.clone()),
                role: EntryRole::Assistant,
                tool_call_id: None,
                status: TurnStatus::Running,
                blocks: vec![
                    Block {
                        block_id: "text-0".into(),
                        content: BlockContent::Text {
                            text: text.text[..split].into(),
                        },
                    },
                    Block {
                        block_id: "text-1".into(),
                        content: BlockContent::Text {
                            text: format!(
                                "{}{}",
                                &text.text[split..],
                                if appended { APPEND_TEXT } else { "" }
                            ),
                        },
                    },
                ],
            },
            Entry {
                entry_id: tool.entry_id.clone(),
                source_item_id: Some(tool.entry_id.clone()),
                role: EntryRole::Tool,
                tool_call_id: tool.tool_call_id.clone(),
                status: TurnStatus::Running,
                blocks: vec![Block {
                    block_id: "tool-output".into(),
                    content: BlockContent::Tool {
                        name: "synthetic_fixture_tool".into(),
                        status: TurnStatus::Running,
                        input: ItemBodyValue::Null,
                        output: tool.text.clone(),
                        result: ItemBodyValue::Null,
                    },
                }],
            },
        ]
    }
    pub fn event(&self) -> Option<SourceEvent> {
        (self.role == TurnRole::Assistant).then(|| SourceEvent {
            event_id: format!("s17-initial-{}", self.input_id),
            sequence: 1,
            source: self.source(),
            changes: self
                .expected_entries(false)
                .into_iter()
                .map(|entry| TurnChange::UpsertEntry { entry })
                .collect(),
        })
    }
    pub fn append_event(&self) -> SourceEvent {
        SourceEvent {
            event_id: format!("s17-append-{}", self.input_id),
            sequence: 2,
            source: self.source(),
            changes: vec![TurnChange::AppendText {
                entry_id: self.entries[0].entry_id.clone(),
                block_id: "text-1".into(),
                text: APPEND_TEXT.into(),
            }],
        }
    }
    pub fn check_projection(&self, projection: &TurnProjection, appended: bool) -> Result<()> {
        require(
            projection.entries == self.expected_entries(appended),
            "complete typed content or stable entry/block ID mismatch",
        )?;
        require(projection.error.is_none(), "unexpected turn error")?;
        require(
            projection.status
                == if self.role == TurnRole::User {
                    TurnStatus::Completed
                } else {
                    TurnStatus::Running
                },
            "unexpected turn completion",
        )?;
        require(
            projection.next_sequence
                == if self.role == TurnRole::User {
                    1
                } else if appended {
                    3
                } else {
                    2
                },
            "event sequence mismatch",
        )
    }
}

pub(super) fn line(reader: &mut impl BufRead) -> Result<Option<Vec<u8>>> {
    let mut bytes = Vec::new();
    reader
        .take((LINE_LIMIT + 1) as u64)
        .read_until(b'\n', &mut bytes)?;
    if bytes.is_empty() {
        return Ok(None);
    }
    require(
        bytes.len() <= LINE_LIMIT && bytes.last() == Some(&b'\n'),
        "oversized or incomplete NDJSON line",
    )?;
    Ok(Some(bytes))
}

pub(super) fn next<T: DeserializeOwned>(reader: &mut impl BufRead) -> Result<Option<T>> {
    line(reader)?
        .map(|bytes| {
            serde_json::from_slice(&bytes)
                .map_err(|_| std::io::Error::other("invalid driver NDJSON record").into())
        })
        .transpose()
}

pub(super) fn append_json(writer: &mut impl Write, value: &impl Serialize) -> Result<()> {
    serde_json::to_writer(&mut *writer, value)?;
    writer.write_all(b"\n")?;
    Ok(())
}

pub(super) fn output(path: &Path) -> Result<BufWriter<File>> {
    Ok(BufWriter::new(
        OpenOptions::new().write(true).create_new(true).open(path)?,
    ))
}

pub(super) fn sync(writer: &mut BufWriter<File>) -> Result<()> {
    writer.flush()?;
    writer.get_ref().sync_all()?;
    Ok(())
}

#[derive(Serialize, Deserialize)]
pub(super) struct Fingerprint {
    pub bytes: u64,
    pub blake3: String,
}

pub(super) fn fingerprint(path: &Path) -> Result<Fingerprint> {
    let mut file = File::open(path)?;
    let mut hash = blake3::Hasher::new();
    let mut bytes = 0;
    let mut buffer = [0u8; 16 * 1024];
    loop {
        let n = file.read(&mut buffer)?;
        if n == 0 {
            break;
        }
        hash.update(&buffer[..n]);
        bytes += n as u64;
    }
    Ok(Fingerprint {
        bytes,
        blake3: hash.finalize().to_hex().to_string(),
    })
}

#[derive(Serialize, Deserialize)]
pub(super) struct PublicInfo {
    pub schema_version: u32,
    pub turns: usize,
    pub workspace_id: String,
    pub project_id: String,
    pub conversation_id: String,
    pub node_id: String,
    pub database_file: String,
    pub owner_closed: bool,
    pub sample_item_ids: Vec<String>,
}

#[derive(Serialize, Deserialize)]
pub(super) struct SavedTurn {
    pub input_id: String,
    pub record: TurnRecord,
    pub state: ItemBodyState,
    pub receipt: ItemBatchReceipt,
}

#[derive(Serialize, Deserialize)]
pub(super) struct FrozenInput {
    pub manifest: Fingerprint,
    pub source_turns: Fingerprint,
    pub input_prefix: Fingerprint,
    pub events: Fingerprint,
    pub append: Fingerprint,
    pub records: Option<Fingerprint>,
    pub source_count: usize,
    pub selected_count: usize,
    pub text_bytes: usize,
}

/// Freeze complete prefix bytes and typed events before any database publication.
pub(super) fn freeze(args: &Args) -> Result<FrozenInput> {
    let manifest: Value = read_json(&args.input.join("manifest.json"))?;
    require(
        manifest["schema"] == 1
            && manifest["kind"] == "aster"
            && manifest["counts"]["turn_records"] == 10_000,
        "unexpected fixture manifest",
    )?;
    let expected_bytes = manifest["files"]
        .as_array()
        .and_then(|v| v.iter().find(|f| f["path"] == "turns.ndjson"))
        .and_then(|v| v["bytes"].as_u64())
        .ok_or("turns.ndjson missing from manifest")?;
    let mut source = BufReader::new(File::open(args.input.join("turns.ndjson"))?);
    let mut prefix = output(&args.output.join("inputs.ndjson"))?;
    let mut events = output(&args.output.join("events.ndjson"))?;
    let mut count = 0;
    let mut text_bytes = 0;
    let mut hash = blake3::Hasher::new();
    let mut bytes = 0;
    while let Some(raw) = line(&mut source)? {
        let turn: InputTurn = serde_json::from_slice(&raw)
            .map_err(|_| std::io::Error::other("invalid fixture turn"))?;
        turn.validate(count)?;
        hash.update(&raw);
        bytes += raw.len() as u64;
        if count < args.turns {
            prefix.write_all(&raw)?;
            append_json(&mut events, &turn.event())?;
            text_bytes += turn.entries.iter().map(|v| v.text.len()).sum::<usize>();
            if count + 1 == args.turns {
                write_json(&args.output.join("append-event.json"), &turn.append_event())?;
            }
        }
        count += 1;
    }
    require(
        count == 10_000 && bytes == expected_bytes,
        "incomplete source fixture",
    )?;
    sync(&mut prefix)?;
    sync(&mut events)?;
    Ok(FrozenInput {
        manifest: fingerprint(&args.input.join("manifest.json"))?,
        source_turns: Fingerprint {
            bytes,
            blake3: hash.finalize().to_hex().to_string(),
        },
        input_prefix: fingerprint(&args.output.join("inputs.ndjson"))?,
        events: fingerprint(&args.output.join("events.ndjson"))?,
        append: fingerprint(&args.output.join("append-event.json"))?,
        records: None,
        source_count: count,
        selected_count: args.turns,
        text_bytes,
    })
}

pub(super) fn receipt(publication: &Publication) -> Result<ItemBatchReceipt> {
    let Publication::Applied(receipt) = publication else {
        return Err("expected fresh durable publication receipt".into());
    };
    require(
        receipt.applied
            && receipt.durable
            && !receipt.duplicate
            && !receipt.batch_id.is_empty()
            && receipt.sequence > 0,
        "invalid durable publication receipt",
    )?;
    Ok(receipt.clone())
}

pub(super) fn ready(snapshot: &TurnSnapshot) -> Result<&TurnProjection> {
    let TurnContent::Ready(projection) = &snapshot.content else {
        return Err("turn body did not reach Ready".into());
    };
    Ok(projection)
}
