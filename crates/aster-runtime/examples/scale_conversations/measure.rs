use super::{input::*, *};
use aster_core::conversation::*;
use aster_ui::{BodyContent, TurnViewState, UiPhase};
use futures::StreamExt;
use std::{collections::BTreeSet, time::Duration};
use weft_core::items::{ItemBodyAvailability, ItemBodyState, PageItemBody};

const WAIT: Duration = Duration::from_secs(30);

pub(super) fn load_records(root: &Path, count: usize) -> Result<Vec<SavedTurn>> {
    let mut file = BufReader::new(File::open(root.join("records.ndjson"))?);
    let mut records = Vec::with_capacity(count);
    let mut ids = BTreeSet::new();
    for index in 0..count {
        let record: SavedTurn = next(&mut file)?.ok_or("missing saved turn")?;
        require(
            record.input_id == format!("turn-{index:08}"),
            "saved turn order mismatch",
        )?;
        require(
            uuid::Uuid::parse_str(&record.record.key.item_id).is_ok()
                && ids.insert(record.record.key.item_id.clone()),
            "invalid or duplicate stored Item ID",
        )?;
        require(
            record.state.key == record.record.key
                && record.state.availability == ItemBodyAvailability::Ready
                && record.state.pending == 0,
            "saved body state is not complete",
        )?;
        require(
            record.receipt.applied
                && record.receipt.durable
                && !record.receipt.duplicate
                && record.receipt.sequence == record.state.head
                && !record.receipt.batch_id.is_empty(),
            "saved receipt/state mismatch",
        )?;
        records.push(record);
    }
    require(next::<SavedTurn>(&mut file)?.is_none(), "extra saved turn")?;
    Ok(records)
}

struct Prepared {
    info: PublicInfo,
    records: Vec<SavedTurn>,
    samples: Vec<(usize, InputTurn)>,
    append: SourceEvent,
}

fn check_fingerprint(path: &Path, expected: &Fingerprint) -> Result<()> {
    let actual = fingerprint(path)?;
    require(
        actual.bytes == expected.bytes && actual.blake3 == expected.blake3,
        "frozen file bytes/digest changed",
    )
}

fn load(args: &Args) -> Result<Prepared> {
    let info: PublicInfo = read_json(&args.input.join("info.json"))?;
    require(
        info.schema_version == 1
            && info.turns == args.turns
            && info.workspace_id == WORKSPACE
            && info.database_file == "owner.sqlite"
            && info.owner_closed,
        "not a closed prepared library with the requested count",
    )?;
    let proof: FrozenInput = read_json(&args.input.join("input-proof.json"))?;
    require(
        proof.source_count == 10_000 && proof.selected_count == args.turns,
        "frozen count mismatch",
    )?;
    for (name, expected) in [
        ("inputs.ndjson", &proof.input_prefix),
        ("events.ndjson", &proof.events),
        ("append-event.json", &proof.append),
        (
            "records.ndjson",
            proof.records.as_ref().ok_or("missing records proof")?,
        ),
    ] {
        check_fingerprint(&args.input.join(name), expected)?;
    }
    let records = load_records(&args.input, args.turns)?;
    let mut inputs = BufReader::new(File::open(args.input.join("inputs.ndjson"))?);
    let mut events = BufReader::new(File::open(args.input.join("events.ndjson"))?);
    let mut samples = vec![];
    for (index, saved) in records.iter().enumerate() {
        let input: InputTurn = next(&mut inputs)?.ok_or("missing frozen input")?;
        input.validate(index)?;
        let event: Option<SourceEvent> = next(&mut events)?.ok_or("missing source event")?;
        require(event == input.event(), "source event/input mismatch")?;
        require(
            saved.record.role == input.role
                && saved.record.conversation_id == info.conversation_id
                && saved.record.execution_node_id == info.node_id
                && saved.record.key.space.workspace_id == WORKSPACE
                && saved.record.key.space.app_id == "aster",
            "saved record identity mismatch",
        )?;
        require(
            saved.record.cause_item_id
                == index
                    .checked_sub(1)
                    .map(|i| records[i].record.key.item_id.clone()),
            "saved causal chain mismatch",
        )?;
        if index < 2 || index + 2 >= args.turns {
            samples.push((index, input));
        }
    }
    require(
        next::<InputTurn>(&mut inputs)?.is_none()
            && next::<Option<SourceEvent>>(&mut events)?.is_none(),
        "extra frozen input",
    )?;
    require(
        info.sample_item_ids
            == samples
                .iter()
                .map(|(i, _)| records[*i].record.key.item_id.clone())
                .collect::<Vec<_>>(),
        "public sample IDs mismatch",
    )?;
    let append: SourceEvent = read_json(&args.input.join("append-event.json"))?;
    require(
        append
            == samples
                .last()
                .ok_or("missing append sample")?
                .1
                .append_event(),
        "durable append event mismatch",
    )?;
    Ok(Prepared {
        info,
        records,
        samples,
        append,
    })
}

pub(super) async fn catalog(
    owned: &mut Owned,
    info: &PublicInfo,
    records: &[SavedTurn],
    appended: Option<&ItemBodyState>,
    report: &mut Report,
    label: &str,
) -> Result<()> {
    let ui = owned.view()?;
    let start = Instant::now();
    let mut after = String::new();
    let mut index = 0;
    let mut pages = 0;
    let mut edges = BTreeSet::new();
    loop {
        let page = ui
            .turns(info.conversation_id.clone(), after.clone(), DIRECTORY_PAGE)
            .await
            .map_err(ui_error)?;
        require(
            page.entries.len() <= DIRECTORY_PAGE as usize,
            "directory page exceeded public limit",
        )?;
        for row in page.entries {
            let saved = records.get(index).ok_or("unexpected extra role turn")?;
            require(
                row.summary.record == saved.record && edges.insert(row.summary.edge_id),
                "directory identity/order/edge mismatch",
            )?;
            let state = if index + 1 == records.len() {
                appended.unwrap_or(&saved.state)
            } else {
                &saved.state
            };
            require(
                row.body == *state,
                "unrelated body changed or prepared library was already measured",
            )?;
            index += 1;
        }
        pages += 1;
        match page.next_cursor {
            Some(next) => {
                require(
                    next != after && pages <= records.len() + 1,
                    "directory cursor made no progress",
                )?;
                after = next;
            }
            None => break,
        }
    }
    require(index == info.turns, "role turn count mismatch")?;
    report.stage(label, start, json!({"rows": index, "pages": pages, "page_limit": DIRECTORY_PAGE,
        "body_access": "headers_only", "all_item_ids_causal_records_and_body_headers_verified": true}));
    Ok(())
}

async fn wait_page(reader: &TurnReader, head: u64) -> Result<TurnViewState> {
    tokio::time::timeout(WAIT, async {
        let mut stream = reader.states();
        while let Some(state) = stream.next().await {
            if let Some(error) = &state.error {
                return Err(ui_error(error.clone()));
            }
            if state.phase == UiPhase::Closed {
                return Err("reader closed before expected body".into());
            }
            if state.phase == UiPhase::Ready
                && state.body.as_ref().is_some_and(|b| b.head >= head)
                && matches!(state.content, BodyContent::Page { .. })
            {
                return Ok(state);
            }
        }
        Err("reader ended before expected body".into())
    })
    .await
    .map_err(|_| std::io::Error::other("typed reader timed out"))?
}

fn check_page(
    state: &TurnViewState,
    saved: &SavedTurn,
    expected: &[Entry],
    offset: usize,
    appended: bool,
) -> Result<Option<EntryCursor>> {
    require(
        state.record == saved.record && state.phase == UiPhase::Ready && state.error.is_none(),
        "reader identity/phase mismatch",
    )?;
    let body = state.body.as_ref().ok_or("reader body header missing")?;
    require(
        body.availability == ItemBodyAvailability::Ready && body.pending == 0,
        "reader body is not complete",
    )?;
    if !appended {
        require(
            body == &saved.state,
            "reader changed the prepared body state",
        )?;
    }
    let BodyContent::Page {
        status,
        error,
        entries,
        next,
    } = &state.content
    else {
        return Err("reader did not expose a typed page".into());
    };
    require(
        *status
            == if saved.record.role == TurnRole::User {
                TurnStatus::Completed
            } else {
                TurnStatus::Running
            }
            && error.is_none(),
        "reader fabricated completion or error",
    )?;
    require(
        offset < expected.len() && entries.len() == 1 && entries[0] == expected[offset],
        "reader content or stable block/entry IDs differ from complete input",
    )?;
    require(
        next.is_some() == (offset + 1 < expected.len()),
        "reader pagination cardinality mismatch",
    )?;
    if let Some(cursor) = next {
        require(
            cursor.key == saved.record.key
                && cursor.version == body.applied_version
                && cursor.next_index as usize == offset + 1,
            "invalid typed entry cursor",
        )?;
    }
    Ok(next.clone())
}

async fn read_sample(
    owned: &mut Owned,
    saved: &SavedTurn,
    input: &InputTurn,
    appended: bool,
    head: u64,
    report: &mut Report,
    label: &str,
) -> Result<()> {
    let start = Instant::now();
    let reader = owned.reader(&saved.record.key.item_id).await?;
    let state = wait_page(&reader, head).await?;
    report.stage(
        &format!("{label}_first"),
        start,
        json!({"body_window": 1, "entry_page_limit": ENTRY_PAGE, "input_id": input.input_id}),
    );
    let expected = input.expected_entries(appended);
    let mut cursor = check_page(&state, saved, &expected, 0, appended)?;
    let mut offset = 1;
    while let Some(next) = cursor {
        let start = Instant::now();
        let state = reader
            .page(Some(next), ENTRY_PAGE)
            .await
            .map_err(ui_error)?;
        report.stage(
            &format!("{label}_page"),
            start,
            json!({"entry_index": offset, "entry_page_limit": ENTRY_PAGE}),
        );
        cursor = check_page(&state, saved, &expected, offset, appended)?;
        offset += 1;
    }
    require(offset == expected.len(), "incomplete selected turn body")?;
    owned.close_reader().await?;
    require(
        reader.current().phase == UiPhase::Closed,
        "reader did not close",
    )?;
    Ok(())
}

async fn directory_first(
    owned: &mut Owned,
    info: &PublicInfo,
    records: &[SavedTurn],
    report: &mut Report,
    label: &str,
) -> Result<Option<String>> {
    let ui = owned.view()?;
    let start = Instant::now();
    let page = ui
        .turns(info.conversation_id.clone(), String::new(), DIRECTORY_PAGE)
        .await
        .map_err(ui_error)?;
    report.stage(label, start, json!({"rows": page.entries.len(), "page_limit": DIRECTORY_PAGE, "body_access": "headers_only"}));
    require(
        page.entries.len() == records.len().min(DIRECTORY_PAGE as usize),
        "first directory page count mismatch",
    )?;
    for (row, saved) in page.entries.iter().zip(records) {
        require(
            row.summary.record == saved.record && row.body == saved.state,
            "first directory page mismatch",
        )?;
    }
    require(
        page.next_cursor.is_some() == (records.len() > DIRECTORY_PAGE as usize),
        "directory continuation mismatch",
    )?;
    Ok(page.next_cursor)
}

pub(super) async fn run(args: &Args, report: &mut Report) -> Result<()> {
    let start = Instant::now();
    let prepared = load(args)?;
    report.stage("verify_prepared_input", start, json!({"records": prepared.records.len(), "body_inputs_retained": prepared.samples.len(), "scope": "metadata, frozen journal and prefix validation before SQLite open"}));
    let start = Instant::now();
    let mut owned = Owned::open(&args.input, true).await?;
    report.stage(
        "process_cold_owner_open",
        start,
        json!({"open": "Owner::open_existing", "os_cache_cold": false}),
    );
    let result = Box::pin(measure_open(&mut owned, args, &prepared, report)).await;
    let appended = owned.finish(result, report, "measure_close").await?;

    let start = Instant::now();
    let mut restored = Owned::open(&args.input, true).await?;
    report.stage(
        "recovery_owner_open",
        start,
        json!({"same_database": true, "open": "Owner::open_existing"}),
    );
    let result = Box::pin(recover(&mut restored, &prepared, &appended, report)).await;
    restored.finish(result, report, "recovery_close").await?;

    for iteration in 0..LIFECYCLES {
        let start = Instant::now();
        let mut cycle = Owned::open(&args.input, true).await?;
        let open_ns = start.elapsed().as_nanos() as u64;
        let result = Box::pin(lifecycle(&mut cycle, &prepared, &appended)).await;
        let observed = cycle.finish(result, report, "lifecycle_close").await?;
        report.stage("lifecycle", start, json!({"iteration": iteration + 1, "open_ns": open_ns, "during_watch": observed,
            "owner_after_close": resources(&cycle.owner.stats), "client_after_close": resources(&cycle.client.stats), "open": "Owner::open_existing"}));
    }
    report.checks.extend([
        "exact_role_turn_count_and_all_stable_ids",
        "bounded_typed_directory_and_entry_pages",
        "full_selected_body_content",
        "durable_append_receipt_and_raw_batches",
        "unchanged_other_body_headers",
        "original_database_recovered",
        "original_event_and_append_replay_idempotent",
        "page_limit_stale_cursor_conflict_and_sequence_gap_rejected",
        "20_open_read_watch_close_cycles",
    ]);
    report.stage(
        "closed_library",
        Instant::now(),
        json!({"sql_files": sql_files(&args.input)?, "owner_closed": true}),
    );
    Ok(())
}

async fn measure_open(
    owned: &mut Owned,
    args: &Args,
    prepared: &Prepared,
    report: &mut Report,
) -> Result<ItemBodyState> {
    let Prepared {
        info,
        records,
        samples,
        ..
    } = prepared;
    require(
        owned.owner.identity() == info.node_id,
        "strict reopen changed the node identity",
    )?;
    // These are the first catalog/body reads after reopening this Owner in this process.
    let cursor =
        directory_first(owned, info, records, report, "process_cold_directory_first").await?;
    let (index, input) = &samples[1];
    read_sample(
        owned,
        &records[*index],
        input,
        false,
        records[*index].state.head,
        report,
        "process_cold_body",
    )
    .await?;
    directory_first(owned, info, records, report, "warm_directory_first").await?;
    read_sample(
        owned,
        &records[*index],
        input,
        false,
        records[*index].state.head,
        report,
        "warm_body",
    )
    .await?;
    if let Some(cursor) = cursor {
        let start = Instant::now();
        let page = owned
            .view()?
            .turns(info.conversation_id.clone(), cursor, DIRECTORY_PAGE)
            .await
            .map_err(ui_error)?;
        report.stage(
            "warm_directory_page",
            start,
            json!({"rows": page.entries.len(), "page_limit": DIRECTORY_PAGE}),
        );
        let end = records.len().min(2 * DIRECTORY_PAGE as usize);
        require(
            page.entries.len() == end - DIRECTORY_PAGE as usize,
            "second directory page count mismatch",
        )?;
        for (row, saved) in page
            .entries
            .iter()
            .zip(&records[DIRECTORY_PAGE as usize..end])
        {
            require(
                row.summary.record == saved.record && row.body == saved.state,
                "second directory page mismatch",
            )?;
        }
    }
    catalog(
        owned,
        info,
        records,
        None,
        report,
        "verify_baseline_catalog",
    )
    .await?;
    // Verify the actual project association without constructing or repairing repositories.
    let repo = Conversations::for_owner(owned.owner.clone(), WORKSPACE.into())?;
    let conversation = repo.conversation(&info.conversation_id).await?;
    require(
        conversation.project_id == info.project_id
            && conversation.execution_node_id == info.node_id,
        "reopened project/node association mismatch",
    )?;
    require(
        matches!(owned.view()?.turns(info.conversation_id.clone(), String::new(), aster_ui::MAX_PAGE + 1).await, Err(error) if error.code == "InvalidArgument"),
        "directory accepted an out-of-budget page",
    )?;
    append(owned, args, prepared, report).await
}

fn sql_delta(before: &Value, after: &Value) -> Value {
    let mut delta = serde_json::Map::new();
    for name in ["owner.sqlite", "owner.sqlite-wal", "owner.sqlite-shm"] {
        let value = before[name]["bytes"]
            .as_u64()
            .zip(after[name]["bytes"].as_u64())
            .map(|(a, b)| json!(b as i128 - a as i128))
            .unwrap_or(Value::Null);
        delta.insert(name.into(), value);
    }
    Value::Object(delta)
}

async fn append(
    owned: &mut Owned,
    args: &Args,
    prepared: &Prepared,
    report: &mut Report,
) -> Result<ItemBodyState> {
    let (index, input) = prepared.samples.last().ok_or("missing append sample")?;
    let saved = &prepared.records[*index];
    let reader = owned.reader(&saved.record.key.item_id).await?;
    let old = wait_page(&reader, saved.state.head).await?;
    let stale = check_page(&old, saved, &input.expected_entries(false), 0, false)?
        .ok_or("missing entry cursor for stale check")?;
    let repo = Conversations::for_owner(owned.owner.clone(), WORKSPACE.into())?;
    let before_files = sql_files(&args.input)?;
    let start = Instant::now();
    let published = Box::pin(repo.publish_events(
        &saved.record.key.item_id,
        std::slice::from_ref(&prepared.append),
    ))
    .await?;
    let append_ns = start.elapsed().as_nanos() as u64;
    let durable = receipt(&published.publication)?;
    input.check_projection(ready(&published.snapshot)?, true)?;
    let after = published.snapshot.state;
    require(
        after.head > saved.state.head
            && after.applied_version != saved.state.applied_version
            && durable.sequence == after.head,
        "append did not advance the durable body version",
    )?;
    let state = wait_page(&reader, after.head).await?;
    let observation_ns = start.elapsed().as_nanos() as u64;
    check_page(&state, saved, &input.expected_entries(true), 0, true)?;
    require(
        state.body.as_ref() == Some(&after),
        "watch did not observe the durable append version",
    )?;
    report.stage("single_turn_append", start, json!({"publish_elapsed_ns": append_ns, "publish_to_observed_elapsed_ns": observation_ns,
        "text_utf8_bytes": APPEND_TEXT.len(), "typed_source_event_json_bytes": serde_json::to_vec(&prepared.append)?.len(),
        "receipt": durable, "body_window": 1}));
    let after_files = sql_files(&args.input)?;
    require(
        matches!(reader.page(Some(stale), ENTRY_PAGE).await, Err(e) if e.code == "StaleCursor"),
        "stale body cursor was accepted",
    )?;
    let state = reader
        .page_after_entry(input.expected_entries(true)[0].entry_id.clone(), ENTRY_PAGE)
        .await
        .map_err(ui_error)?;
    check_page(&state, saved, &input.expected_entries(true), 1, true)?;

    let start = Instant::now();
    let mut through = saved.state.head;
    let mut bytes = 0;
    let mut batches = 0;
    let mut last_batch = None;
    while through < after.head {
        let page = owned
            .client
            .item_body_page(PageItemBody {
                key: saved.record.key.clone(),
                after: through,
                limit: 32,
            })
            .await?;
        require(
            page.entries.len() <= 32 && page.through > through && page.state == after,
            "invalid append raw body page",
        )?;
        for batch in page.entries {
            require(
                batch.key == saved.record.key
                    && batch.sequence == through + 1
                    && !batch.bytes.is_empty(),
                "append raw batch continuity mismatch",
            )?;
            through = batch.sequence;
            bytes += batch.bytes.len();
            batches += 1;
            last_batch = Some(batch.batch_id);
        }
        require(through == page.through, "append raw page cursor mismatch")?;
    }
    require(
        through == after.head && last_batch.as_deref() == Some(durable.batch_id.as_str()),
        "append receipt does not match persisted raw batch",
    )?;
    report.stage("append_storage_observations", start, json!({"loro_update_bytes": bytes, "raw_batches": batches,
        "scope": "actual item_body_page batches after the previous body head; not network bytes or memory",
        "sql_files_before": before_files, "sql_files_after": after_files, "sql_file_length_delta": sql_delta(&before_files, &after_files),
        "sql_scope": "filesystem logical lengths; WAL reuse/checkpoint means this is not write I/O volume"}));
    owned.close_reader().await?;
    catalog(
        owned,
        &prepared.info,
        &prepared.records,
        Some(&after),
        report,
        "verify_only_target_body_changed",
    )
    .await?;
    Ok(after)
}

async fn recover(
    owned: &mut Owned,
    prepared: &Prepared,
    appended: &ItemBodyState,
    report: &mut Report,
) -> Result<()> {
    require(
        owned.owner.identity() == prepared.info.node_id,
        "recovery changed node identity",
    )?;
    catalog(
        owned,
        &prepared.info,
        &prepared.records,
        Some(appended),
        report,
        "recovery_catalog",
    )
    .await?;
    for (index, input) in &prepared.samples {
        let changed = *index + 1 == prepared.info.turns;
        let head = if changed {
            appended.head
        } else {
            prepared.records[*index].state.head
        };
        read_sample(
            owned,
            &prepared.records[*index],
            input,
            changed,
            head,
            report,
            "recovery_body",
        )
        .await?;
    }
    let repo = Conversations::for_owner(owned.owner.clone(), WORKSPACE.into())?;
    let (index, input) = prepared.samples.last().ok_or("missing append sample")?;
    let key = &prepared.records[*index].record.key;
    let start = Instant::now();
    for event in [
        input.event().ok_or("missing original event")?,
        prepared.append.clone(),
    ] {
        let replay = Box::pin(repo.publish_events(&key.item_id, &[event])).await?;
        require(
            replay.publication == Publication::AlreadyApplied && replay.snapshot.state == *appended,
            "event receipt replay changed the original body/version",
        )?;
        input.check_projection(ready(&replay.snapshot)?, true)?;
    }
    let mut changed = prepared.append.clone();
    changed.changes = vec![TurnChange::AppendText {
        entry_id: input.expected_entries(true)[0].entry_id.clone(),
        block_id: "text-1".into(),
        text: "different synthetic replay".into(),
    }];
    require(
        matches!(
            Box::pin(repo.publish_events(&key.item_id, &[changed])).await,
            Err(ConversationError::Conflict)
        ),
        "changed event replay was not rejected",
    )?;
    let mut gap = prepared.append.clone();
    gap.event_id = "s17-deliberate-sequence-gap".into();
    gap.sequence = 4;
    require(
        matches!(
            Box::pin(repo.publish_events(&key.item_id, &[gap])).await,
            Err(ConversationError::SequenceGap {
                expected: 3,
                actual: 4
            })
        ),
        "event sequence gap was not rejected",
    )?;
    let unchanged = Box::pin(repo.read_turn(&key.item_id)).await?;
    require(
        unchanged.state == *appended,
        "rejected event changed the body",
    )?;
    input.check_projection(ready(&unchanged)?, true)?;
    let first = &prepared.samples[0].1;
    let replay = Box::pin(repo.submit_input(
        &first.input_id,
        &prepared.info.conversation_id,
        None,
        first.text().into(),
    ))
    .await?;
    require(
        replay.turn.publication == Publication::AlreadyApplied
            && replay.turn.snapshot.record == prepared.records[0].record
            && replay.turn.snapshot.state == prepared.records[0].state,
        "input replay changed stable ID/version",
    )?;
    first.check_projection(ready(&replay.turn.snapshot)?, false)?;
    report.stage("recovery_receipt_replay", start, json!({"source_events_replayed": 2, "user_commands_replayed": 1, "outcome": "AlreadyApplied"}));
    Ok(())
}

async fn lifecycle(
    owned: &mut Owned,
    prepared: &Prepared,
    appended: &ItemBodyState,
) -> Result<Value> {
    require(
        owned.owner.identity() == prepared.info.node_id,
        "lifecycle changed node identity",
    )?;
    let ui = owned.view()?;
    let mut changes = ui.changes();
    tokio::time::timeout(WAIT, changes.next())
        .await
        .map_err(|_| "catalog watch timed out")?
        .ok_or("catalog watch ended")?
        .map_err(ui_error)?;
    let page = ui
        .turns(
            prepared.info.conversation_id.clone(),
            String::new(),
            DIRECTORY_PAGE,
        )
        .await
        .map_err(ui_error)?;
    require(
        page.entries.len() == prepared.info.turns.min(DIRECTORY_PAGE as usize),
        "lifecycle directory page count mismatch",
    )?;
    let (index, input) = prepared.samples.last().ok_or("missing lifecycle sample")?;
    let saved = &prepared.records[*index];
    let reader = owned.reader(&saved.record.key.item_id).await?;
    let state = wait_page(&reader, appended.head).await?;
    check_page(&state, saved, &input.expected_entries(true), 0, true)?;
    require(
        state.body.as_ref() == Some(appended),
        "lifecycle read a different version",
    )?;
    let observed =
        json!({"owner": resources(&owned.owner.stats), "client": resources(&owned.client.stats)});
    let mut states = reader.states();
    owned.close_view().await?;
    require(
        reader.current().phase == UiPhase::Closed,
        "lifecycle reader not closed",
    )?;
    let closed = tokio::time::timeout(WAIT, states.next())
        .await?
        .ok_or("missing final Closed reader state")?;
    require(
        closed.phase == UiPhase::Closed
            && tokio::time::timeout(WAIT, states.next()).await?.is_none(),
        "reader stream did not drain",
    )?;
    require(
        tokio::time::timeout(WAIT, changes.next()).await?.is_none(),
        "catalog watch did not drain",
    )?;
    require(
        drained(&owned.owner.stats) && drained(&owned.client.stats),
        "lifecycle active resources remained after UI close",
    )?;
    Ok(observed)
}
