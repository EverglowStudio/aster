use super::{input::*, *};
use aster_core::{conversation::*, publisher::ProjectRepository};
use std::collections::BTreeSet;

pub(super) async fn run(args: &Args, report: &mut Report) -> Result<()> {
    let start = Instant::now();
    let mut frozen = freeze(args)?;
    report.stage("freeze_input", start, json!({"source_turns": frozen.source_count, "selected_turns": frozen.selected_count,
        "text_utf8_bytes": frozen.text_bytes, "source": frozen.source_turns,
        "scope": "full fixture validation and durable prefix/event journal; excludes database creation"}));
    private_dir(&args.output.join("synthetic-project"))?;
    let start = Instant::now();
    let mut owned = Owned::open(&args.output, false).await?;
    report.stage("create_owner", start, json!({"open": "new_output_only"}));
    let result = Box::pin(populate(args, &mut owned, report)).await;
    let mut info = owned.finish(result, report, "prepare_close").await?;
    info.owner_closed = true;
    frozen.records = Some(fingerprint(&args.output.join("records.ndjson"))?);
    write_json(&args.output.join("input-proof.json"), &frozen)?;
    write_json(&args.output.join("info.json"), &info)?;
    report.stage(
        "closed_library",
        Instant::now(),
        json!({"sql_files": sql_files(&args.output)?, "owner_closed": true}),
    );
    report.checks.extend([
        "complete_input_validated",
        "exact_role_turn_count",
        "all_created_bodies_match_input",
        "all_publication_receipts_durable",
        "stable_item_entry_block_ids",
        "owner_closed_before_public_info",
    ]);
    Ok(())
}

async fn populate(args: &Args, owned: &mut Owned, report: &mut Report) -> Result<PublicInfo> {
    let start = Instant::now();
    let projects = Box::pin(ProjectRepository::open(
        owned.owner.clone(),
        WORKSPACE.into(),
    ))
    .await?;
    let project = Box::pin(projects.create_project(
        args.output.join("synthetic-project"),
        "scale synthetic project".into(),
    ))
    .await?;
    let repo = Conversations::for_owner(owned.owner.clone(), WORKSPACE.into())?;
    let created = Box::pin(repo.create_conversation(
        "s17-conversation",
        TITLE.into(),
        project.project_id.clone(),
        owned.owner.identity().into(),
    ))
    .await?;
    require(
        created.receipt.durable && created.receipt.applied && !created.receipt.duplicate,
        "conversation creation receipt was not fresh/durable",
    )?;
    let conversation = created.conversation;
    require(
        conversation.project_id == project.project_id
            && conversation.execution_node_id == owned.owner.identity(),
        "project/node association mismatch",
    )?;
    report.stage(
        "create_project_conversation",
        start,
        json!({"receipt": created.receipt}),
    );

    let mut inputs = BufReader::new(File::open(args.output.join("inputs.ndjson"))?);
    let mut events = BufReader::new(File::open(args.output.join("events.ndjson"))?);
    let mut records = output(&args.output.join("records.ndjson"))?;
    let mut prior = None;
    let mut ids = BTreeSet::new();
    let mut sample_item_ids = vec![];
    let mut begin_receipts = 0;
    let mut publication_receipts = 0;
    let start = Instant::now();
    for index in 0..args.turns {
        let input: InputTurn = next(&mut inputs)?.ok_or("missing frozen input")?;
        input.validate(index)?;
        let event: Option<SourceEvent> =
            next(&mut events)?.ok_or("missing durable source event record")?;
        require(
            event == input.event(),
            "durable source event/input mismatch",
        )?;
        let published = if input.role == TurnRole::User {
            let submitted = Box::pin(repo.submit_input(
                &input.input_id,
                &conversation.item_id,
                prior.clone(),
                input.text().into(),
            ))
            .await?;
            require(
                submitted.text_digest == blake3::hash(input.text().as_bytes()).to_hex().as_str(),
                "submitted UTF-8 digest mismatch",
            )?;
            submitted.turn
        } else {
            let initial = Box::pin(repo.begin_assistant(
                &conversation.item_id,
                prior.clone().ok_or("missing causal input")?,
                input.source(),
            ))
            .await?;
            receipt(&initial.publication)?;
            begin_receipts += 1;
            Box::pin(repo.publish_events(
                &initial.snapshot.record.key.item_id,
                &[event.ok_or("assistant event is missing")?],
            ))
            .await?
        };
        let durable = receipt(&published.publication)?;
        publication_receipts += 1;
        let snapshot = published.snapshot;
        input.check_projection(ready(&snapshot)?, false)?;
        require(
            snapshot.record.role == input.role
                && snapshot.record.cause_item_id == prior
                && snapshot.record.conversation_id == conversation.item_id,
            "role/causal metadata mismatch",
        )?;
        require(
            snapshot.record.execution_node_id == owned.owner.identity()
                && snapshot.record.source
                    == (input.role == TurnRole::Assistant).then(|| input.source()),
            "source/owner identity mismatch",
        )?;
        require(
            snapshot.state.pending == 0
                && snapshot.state.key == snapshot.record.key
                && snapshot.state.head == durable.sequence,
            "body receipt/state mismatch",
        )?;
        require(
            ids.insert(snapshot.record.key.item_id.clone()),
            "duplicate role turn Item ID",
        )?;
        if index < 2 || index + 2 >= args.turns {
            sample_item_ids.push(snapshot.record.key.item_id.clone());
        }
        prior = Some(snapshot.record.key.item_id.clone());
        append_json(
            &mut records,
            &SavedTurn {
                input_id: input.input_id,
                record: snapshot.record,
                state: snapshot.state,
                receipt: durable,
            },
        )?;
    }
    require(
        next::<InputTurn>(&mut inputs)?.is_none()
            && next::<Option<SourceEvent>>(&mut events)?.is_none(),
        "extra frozen records",
    )?;
    sync(&mut records)?;
    report.stage("create_turns", start, json!({"role_turns": args.turns, "user_turns": args.turns / 2, "assistant_turns": args.turns / 2,
        "assistant_initialization_receipts": begin_receipts, "final_publication_receipts": publication_receipts,
        "scope": "sequential public creation, publication, complete returned-body assertions and durable ID/receipt journal",
        "sql_files": sql_files(&args.output)?}));

    let info = PublicInfo {
        schema_version: 1,
        turns: args.turns,
        workspace_id: WORKSPACE.into(),
        project_id: project.project_id,
        conversation_id: conversation.item_id,
        node_id: owned.owner.identity().into(),
        database_file: "owner.sqlite".into(),
        owner_closed: false,
        sample_item_ids,
    };
    let saved = super::measure::load_records(&args.output, args.turns)?;
    super::measure::catalog(owned, &info, &saved, None, report, "created_catalog").await?;
    Ok(info)
}
