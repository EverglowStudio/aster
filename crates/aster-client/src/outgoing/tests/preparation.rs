use super::*;
use aster_core::conversation::Conversations;
use weft_core::items::{ItemBodyMutation, ItemBodyValue, MutateItemBody};
use weft_storage::sea_orm::EntityTrait;

#[tokio::test]
async fn real_preparation_reopens_with_same_id_body_frontier_and_sealed_envelope() {
    let temp = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", temp.path().join("preparation.db").display());
    let (owner, outgoing) = open(&url).await;
    let node = owner.identity().to_owned();
    let conversations = Conversations::for_owner(owner.clone(), WORKSPACE.into()).unwrap();
    let reserved = outgoing
        .begin_prepare("create".into(), target(&node), preparation())
        .await
        .unwrap();
    assert_eq!(reserved.payload, PayloadAvailability::Preparing);
    assert!(reserved.digest.is_none() && reserved.owner.is_none() && reserved.relay.is_none());
    assert!(
        conversations
            .conversations(String::new(), 8)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    let conversation = conversations
        .create_conversation(
            "create",
            "Local task".into(),
            "project".into(),
            node.clone(),
        )
        .await
        .unwrap()
        .conversation;
    let created = CommandEnvelope::new(
        WORKSPACE.into(),
        node.clone(),
        "create".into(),
        CommandPayload {
            conversation_id: conversation.item_id.clone(),
            command: Command::CreateTask { model: None },
        },
    )
    .unwrap();
    outgoing.finish_prepare(created.clone()).await.unwrap();
    let text = "body larger than a command: ".to_owned() + &"x".repeat(MAX_COMMAND_BYTES + 1);
    outgoing
        .begin_prepare(
            "send".into(),
            target(&node),
            Preparation::Send {
                conversation_id: conversation.item_id.clone(),
                cause_item_id: None,
                text: text.clone(),
                document_ids: vec![],
            },
        )
        .await
        .unwrap();
    let original = conversations
        .submit_input("send", &conversation.item_id, None, text)
        .await
        .unwrap();
    let original_key = original.turn.snapshot.record.key.clone();
    let original_version = original.turn.snapshot.state.applied_version.clone();
    assert!(!original_version.is_empty());
    // Crash boundary: body committed, no outgoing envelope has been sealed.
    assert_eq!(
        outgoing.query("send").await.unwrap().unwrap().payload,
        PayloadAvailability::Preparing
    );
    owner.close().await.unwrap();
    let owner = Owner::open_existing(&url).await.unwrap();
    let outgoing = OutgoingStore::open(owner.clone(), WORKSPACE.into())
        .await
        .unwrap();
    let conversations = Conversations::for_owner(owner.clone(), WORKSPACE.into()).unwrap();
    let OutboxLoad::Preparing(Preparation::Send {
        conversation_id,
        cause_item_id,
        text,
        document_ids,
    }) = outgoing.load("send").await.unwrap()
    else {
        panic!("exact preparation must survive");
    };
    let replay = conversations
        .submit_input("send", &conversation_id, cause_item_id, text)
        .await
        .unwrap();
    assert_eq!(replay.turn.snapshot.record.key, original_key);
    assert_eq!(replay.turn.snapshot.state.applied_version, original_version);
    let send = CommandEnvelope::new(
        WORKSPACE.into(),
        node,
        "send".into(),
        CommandPayload {
            conversation_id,
            command: Command::Send {
                input: InputReference {
                    item_id: original_key.item_id.clone(),
                    version: replay.turn.snapshot.state.applied_version,
                    text_digest: replay.text_digest,
                },
                document_ids,
            },
        },
    )
    .unwrap();
    let canonical = send.to_relay().unwrap();
    assert!(canonical.payload.len() < MAX_COMMAND_BYTES);
    let state = outgoing.finish_prepare(send.clone()).await.unwrap();
    assert_eq!(state.payload, PayloadAvailability::Retained);
    assert_eq!(
        outgoing
            .finish_prepare(send.clone())
            .await
            .unwrap()
            .revision,
        state.revision
    );
    // Independent body edits cannot change a previously sealed outgoing frontier.
    owner
        .item_body_mutate(MutateItemBody {
            key: original_key,
            command_id: "external-edit".into(),
            expected_version: None,
            mutations: vec![ItemBodyMutation::MapSet {
                path: vec![],
                key: "external".into(),
                value: ItemBodyValue::Text("new snapshot".into()),
            }],
        })
        .await
        .unwrap();
    outgoing.mark_attempt(send.identity.clone()).await.unwrap();
    owner.close().await.unwrap();
    let owner = Owner::open_existing(&url).await.unwrap();
    let outgoing = OutgoingStore::open(owner.clone(), WORKSPACE.into())
        .await
        .unwrap();
    assert_eq!(
        outgoing.query("send").await.unwrap().unwrap().delivery,
        DeliveryState::Uncertain
    );
    let OutboxLoad::Prepared(stored) = outgoing.load("send").await.unwrap() else {
        panic!("sealed command missing");
    };
    assert_eq!(stored.to_relay().unwrap(), canonical);
    let mut changed = send.payload.clone();
    let Command::Send { input, .. } = &mut changed.command else {
        unreachable!()
    };
    input.version.clear();
    let changed = CommandEnvelope::new(
        WORKSPACE.into(),
        send.identity.target.node_id,
        "send".into(),
        changed,
    )
    .unwrap();
    assert_eq!(
        outgoing.finish_prepare(changed).await.unwrap_err().code,
        ErrorCode::Aborted
    );
    owner.close().await.unwrap();
}

#[tokio::test]
async fn fixed_preparation_parameters_target_and_digest_cannot_be_rebound() {
    let (owner, outgoing) = open("sqlite::memory:").await;
    let original = outgoing
        .begin_prepare("id".into(), target("execution-node"), preparation())
        .await
        .unwrap();
    assert_eq!(
        outgoing
            .begin_prepare("id".into(), target("execution-node"), preparation())
            .await
            .unwrap()
            .sequence,
        original.sequence
    );
    for changed in [
        Preparation::CreateTask {
            title: "changed".into(),
            project_id: "project".into(),
            model: None,
        },
        Preparation::CreateTask {
            title: "Local task".into(),
            project_id: "other".into(),
            model: None,
        },
        Preparation::CreateTask {
            title: "Local task".into(),
            project_id: "project".into(),
            model: Some("model".into()),
        },
    ] {
        assert_eq!(
            outgoing
                .begin_prepare("id".into(), target("execution-node"), changed)
                .await
                .unwrap_err()
                .code,
            ErrorCode::Aborted
        );
    }
    assert_eq!(
        outgoing
            .begin_prepare("id".into(), target("other-node"), preparation())
            .await
            .unwrap_err()
            .code,
        ErrorCode::Aborted
    );
    let send = Preparation::Send {
        conversation_id: "conversation".into(),
        cause_item_id: None,
        text: "original".into(),
        document_ids: vec!["document".into()],
    };
    outgoing
        .begin_prepare("send".into(), target("execution-node"), send.clone())
        .await
        .unwrap();
    for (field, value) in [
        ("text", serde_json::json!("changed")),
        ("cause_item_id", serde_json::json!("cause")),
        ("document_ids", serde_json::json!(["other"])),
        ("conversation_id", serde_json::json!("other")),
    ] {
        let mut changed = serde_json::to_value(&send).unwrap();
        changed["Send"][field] = value;
        assert_eq!(
            outgoing
                .begin_prepare(
                    "send".into(),
                    target("execution-node"),
                    serde_json::from_value(changed).unwrap()
                )
                .await
                .unwrap_err()
                .code,
            ErrorCode::Aborted
        );
    }
    let input = InputReference {
        item_id: "input".into(),
        version: vec![],
        text_digest: blake3::hash(b"original").to_hex().to_string(),
    };
    let wrong = envelope(
        "send",
        Command::Send {
            input: input.clone(),
            document_ids: vec![],
        },
    );
    assert_eq!(
        outgoing.finish_prepare(wrong).await.unwrap_err().code,
        ErrorCode::Aborted
    );
    let mut wrong_digest = input.clone();
    wrong_digest.text_digest = blake3::hash(b"changed").to_hex().to_string();
    assert_eq!(
        outgoing
            .finish_prepare(envelope(
                "send",
                Command::Send {
                    input: wrong_digest,
                    document_ids: vec!["document".into()],
                }
            ))
            .await
            .unwrap_err()
            .code,
        ErrorCode::Aborted
    );
    let steer = Preparation::Steer {
        conversation_id: "conversation".into(),
        cause_item_id: None,
        text: "original".into(),
        target: turn(),
    };
    outgoing
        .begin_prepare("steer".into(), target("execution-node"), steer)
        .await
        .unwrap();
    let mut other_turn = turn();
    other_turn.turn_id = "other-turn".into();
    let changed = envelope(
        "steer",
        Command::Steer {
            input: input.clone(),
            target: other_turn,
        },
    );
    assert_eq!(
        outgoing.finish_prepare(changed).await.unwrap_err().code,
        ErrorCode::Aborted
    );
    let original = envelope(
        "steer",
        Command::Steer {
            input,
            target: turn(),
        },
    );
    outgoing.finish_prepare(original.clone()).await.unwrap();
    let OutboxLoad::Prepared(stored) = outgoing.load("steer").await.unwrap() else {
        panic!("steer missing");
    };
    assert_eq!(stored.to_relay().unwrap(), original.to_relay().unwrap());
    owner.close().await.unwrap();
}

#[tokio::test]
async fn prepared_and_before_envelope_withdrawals_never_resurrect() {
    let temp = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", temp.path().join("withdraw.db").display());
    let (owner, outgoing) = open(&url).await;
    assert_eq!(
        outgoing.request_withdraw("unknown").await.unwrap_err().code,
        ErrorCode::NotFound
    );
    outgoing
        .begin_prepare("preparing".into(), target("execution-node"), preparation())
        .await
        .unwrap();
    let withdrawn = outgoing.request_withdraw("preparing").await.unwrap();
    assert!(withdrawn.withdraw_requested && withdrawn.digest.is_none());
    assert_eq!(withdrawn.payload, PayloadAvailability::Released);
    assert!(
        outgoing
            .begin_prepare("preparing".into(), target("execution-node"), preparation())
            .await
            .unwrap()
            .withdraw_requested
    );
    assert_eq!(
        outgoing
            .finish_prepare(create("preparing"))
            .await
            .unwrap_err()
            .code,
        ErrorCode::FailedPrecondition
    );
    let ghost = create("ghost");
    outgoing
        .request_withdraw_identity(ghost.identity.clone())
        .await
        .unwrap();
    let late = outgoing.enqueue(ghost.clone()).await.unwrap();
    assert!(late.withdraw_requested && late.owner.is_none() && late.relay.is_none());
    assert_eq!(
        outgoing
            .mark_attempt(ghost.identity.clone())
            .await
            .unwrap_err()
            .code,
        ErrorCode::FailedPrecondition
    );
    outgoing
        .begin_prepare("binding".into(), target("execution-node"), preparation())
        .await
        .unwrap();
    let binding = create("binding");
    outgoing
        .request_withdraw_identity(binding.identity.clone())
        .await
        .unwrap();
    assert!(
        outgoing
            .finish_prepare(binding.clone())
            .await
            .unwrap()
            .withdraw_requested
    );
    let mut changed = binding.payload;
    changed.command = Command::CreateTask {
        model: Some("different".into()),
    };
    let changed = CommandEnvelope::new(
        WORKSPACE.into(),
        "execution-node".into(),
        "binding".into(),
        changed,
    )
    .unwrap();
    assert_eq!(
        outgoing.finish_prepare(changed).await.unwrap_err().code,
        ErrorCode::Aborted
    );
    owner.close().await.unwrap();
    let owner = Owner::open_existing(&url).await.unwrap();
    let outgoing = OutgoingStore::open(owner.clone(), WORKSPACE.into())
        .await
        .unwrap();
    for id in ["preparing", "ghost", "binding"] {
        assert!(matches!(
            outgoing.load(id).await.unwrap(),
            OutboxLoad::WithdrawalRequested
        ));
    }
    assert_eq!(
        outgoing.query("ghost").await.unwrap().unwrap().identity(),
        Some(ghost.identity)
    );
    owner.close().await.unwrap();
}

#[tokio::test]
async fn preparation_failure_releases_budget_and_cannot_override_withdrawal_or_success() {
    let temp = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", temp.path().join("failed.db").display());
    let (owner, outgoing) = open(&url).await;
    for id in ["failed", "withdrawn", "success"] {
        outgoing
            .begin_prepare(id.into(), target("execution-node"), preparation())
            .await
            .unwrap();
    }
    let failed = outgoing
        .fail_prepare("failed", ErrorCode::ResourceExhausted)
        .await
        .unwrap();
    assert_eq!(failed.delivery, DeliveryState::Failed);
    assert_eq!(failed.payload, PayloadAvailability::Released);
    assert!(failed.digest.is_none());
    assert_eq!(
        outgoing
            .fail_prepare("failed", ErrorCode::InvalidArgument)
            .await
            .unwrap()
            .revision,
        failed.revision
    );
    assert_eq!(
        outgoing
            .finish_prepare(create("failed"))
            .await
            .unwrap_err()
            .code,
        ErrorCode::Aborted
    );
    let withdrawn = outgoing.request_withdraw("withdrawn").await.unwrap();
    assert_eq!(
        outgoing
            .fail_prepare("withdrawn", ErrorCode::InvalidArgument)
            .await
            .unwrap()
            .revision,
        withdrawn.revision
    );
    outgoing.finish_prepare(create("success")).await.unwrap();
    assert_eq!(
        outgoing
            .fail_prepare("success", ErrorCode::InvalidArgument)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Aborted
    );
    assert_eq!(
        outgoing
            .fail_prepare("success", ErrorCode::Unavailable)
            .await
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );
    outgoing.request_withdraw("success").await.unwrap();
    let meta = owner
        .storage(|store| {
            Box::pin(async move {
                Ok(super::super::entities::metadata::Entity::find_by_id(1)
                    .one(store.connection())
                    .await
                    .unwrap()
                    .unwrap())
            })
        })
        .await
        .unwrap();
    assert_eq!(meta.preparation_bytes, 0);
    assert_eq!(meta.payload_bytes, 0);
    owner.close().await.unwrap();
    let owner = Owner::open_existing(&url).await.unwrap();
    let outgoing = OutgoingStore::open(owner.clone(), WORKSPACE.into())
        .await
        .unwrap();
    let restored = outgoing.query("failed").await.unwrap().unwrap();
    assert_eq!(restored.revision, failed.revision);
    assert_eq!(restored.error.unwrap().code, ErrorCode::ResourceExhausted);
    assert!(
        !outgoing
            .pending_page(0, 64)
            .await
            .unwrap()
            .entries
            .iter()
            .any(|entry| entry.command_id == "failed")
    );
    owner.close().await.unwrap();
}
