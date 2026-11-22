use super::*;
use aster_client::{execution::command::Command, outgoing::Preparation};
use aster_codex_protocol::{Answer, Answers, Generation, RequestId, ServerRequestToken};

#[tokio::test]
async fn offline_preparation_reopens_the_original_envelope_and_body_reference() {
    let mac = Mac::new().await;
    let directory = tempfile::tempdir().unwrap();
    let mobile = Mobile::open(directory.path(), &mac).await;
    assert!(mobile.route.current().is_none());
    let queued = mobile
        .actions
        .create_task(
            "offline-create".into(),
            "Offline".into(),
            mac.project.clone(),
            None,
        )
        .await
        .unwrap();
    assert_eq!(queued.payload, PayloadAvailability::Preparing);
    assert!(queued.digest.is_none() && queued.conversation_id.is_none() && queued.owner.is_none());
    let create = prepared(&mobile, "offline-create").await;
    mobile
        .actions
        .send(
            "offline-send".into(),
            create.payload.conversation_id.clone(),
            None,
            "Original offline question".into(),
            vec![],
        )
        .await
        .unwrap();
    let original = prepared(&mobile, "offline-send").await;
    let original_bytes = original.to_relay().unwrap();
    let Command::Send { input, .. } = &original.payload.command else {
        panic!("send envelope");
    };
    assert!(!input.version.is_empty());
    mobile.close().await;

    let reopened = Mobile::open(directory.path(), &mac).await;
    let restored = prepared(&reopened, "offline-send").await;
    assert_eq!(restored.to_relay().unwrap(), original_bytes);
    let rows = reopened
        .runtime
        .inner
        .conversations
        .turns(&create.payload.conversation_id, String::new(), 64)
        .await
        .unwrap();
    assert_eq!(
        rows.entries.len(),
        1,
        "recovery must not create another input"
    );
    assert_eq!(rows.entries[0].record.key.item_id, input.item_id);
    assert_eq!(mac.count("thread/start"), 0);
    assert_eq!(mac.count("turn/start"), 0);
    reopened.close().await;
    mac.close().await;
}

#[tokio::test]
async fn an_offline_answer_has_identity_but_no_sqlite_payload_or_replay_on_reopen() {
    let mac = Mac::new().await;
    let directory = tempfile::tempdir().unwrap();
    let mobile = Mobile::open(directory.path(), &mac).await;
    let marker = "private-answer-never-in-mobile-sqlite-4719";
    let token = ServerRequestToken {
        generation: serde_json::from_str::<Generation>("\"019b76da-a800-7094-9f11-8d969a5f9142\"")
            .unwrap(),
        request_id: RequestId::String("request".into()),
        thread_id: "thread".into(),
        turn_id: "turn".into(),
        item_id: "item".into(),
        ordinal: 1,
    };
    let answers: Answers = [(
        "choice".into(),
        Answer {
            answers: vec![marker.into()],
        },
    )]
    .into();
    let queued = mobile
        .actions
        .respond_input(
            "offline-answer".into(),
            "conversation".into(),
            token,
            answers,
        )
        .await
        .unwrap();
    assert_eq!(queued.payload, PayloadAvailability::NotRetained);
    assert!(queued.identity().is_some());
    assert!(matches!(
        mobile
            .runtime
            .inner
            .store
            .load("offline-answer")
            .await
            .unwrap(),
        OutboxLoad::PayloadUnavailable
    ));
    assert!(mobile.runtime.inner.responses.lock().unwrap().is_empty());
    assert_private_sqlite_has_no(directory.path(), marker);
    mobile.close().await;
    assert_private_sqlite_has_no(directory.path(), marker);
    let reopened = Mobile::open(directory.path(), &mac).await;
    assert_eq!(
        reopened
            .actions
            .query("offline-answer".into())
            .await
            .unwrap()
            .unwrap()
            .identity(),
        queued.identity()
    );
    assert!(matches!(
        reopened
            .runtime
            .inner
            .store
            .load("offline-answer")
            .await
            .unwrap(),
        OutboxLoad::PayloadUnavailable
    ));
    let withdrawn = reopened
        .actions
        .withdraw("offline-answer".into())
        .await
        .unwrap();
    assert!(
        withdrawn.withdraw_requested && withdrawn.withdrawal.is_none() && withdrawn.owner.is_none()
    );
    reopened.close().await;
    mac.close().await;
}

#[tokio::test]
async fn withdrawal_between_core_preparation_and_late_finish_never_resurrects_payload() {
    let mac = Mac::new().await;
    let directory = tempfile::tempdir().unwrap();
    let mobile = Mobile::open(directory.path(), &mac).await;
    // Pause the runtime first, then use its same real core/store facades to
    // establish the crash/withdraw/late-finish ordering without a fake backend.
    mobile.runtime.close().await.unwrap();
    let store = OutgoingStore::open(mobile.owner.clone(), WORKSPACE.into())
        .await
        .unwrap();
    let preparation = Preparation::CreateTask {
        title: "Withdraw during preparation".into(),
        project_id: mac.project.clone(),
        model: None,
    };
    store
        .begin_prepare(
            "withdraw-preparing".into(),
            mobile.runtime.target(),
            preparation.clone(),
        )
        .await
        .unwrap();
    let core = aster_core::conversation::Conversations::new(
        Client::direct(mobile.owner.clone()),
        WORKSPACE.into(),
    )
    .unwrap();
    core.create_conversation(
        "withdraw-preparing",
        "Withdraw during preparation".into(),
        mac.project.clone(),
        mac.owner.identity().into(),
    )
    .await
    .unwrap();
    let intent = store.request_withdraw("withdraw-preparing").await.unwrap();
    assert!(intent.digest.is_none() && intent.withdrawal.is_none());
    let runtime = CommandRuntime::open(
        mobile.owner.clone(),
        mobile.route.clone(),
        mobile.runtime.target(),
    )
    .await
    .unwrap();
    prepare::finish(&runtime.inner, "withdraw-preparing".into(), preparation)
        .await
        .unwrap();
    let final_entry = store.query("withdraw-preparing").await.unwrap().unwrap();
    assert!(final_entry.withdraw_requested && final_entry.digest.is_none());
    assert_eq!(final_entry.payload, PayloadAvailability::Released);
    assert!(final_entry.owner.is_none() && final_entry.relay.is_none());
    assert!(matches!(
        store.load("withdraw-preparing").await.unwrap(),
        OutboxLoad::WithdrawalRequested
    ));
    assert_eq!(mac.count("thread/start"), 0);
    runtime.close().await.unwrap();
    mobile.close().await;
    mac.close().await;
}

#[tokio::test]
async fn a_fixed_target_cannot_read_or_withdraw_another_targets_local_command() {
    let mac = Mac::new().await;
    let directory = tempfile::tempdir().unwrap();
    let mobile = Mobile::open(directory.path(), &mac).await;
    let envelope = aster_client::execution::command::CommandEnvelope::new(
        WORKSPACE.into(),
        "other-execution-node".into(),
        "other-target".into(),
        aster_client::execution::command::CommandPayload {
            conversation_id: "other-conversation".into(),
            command: Command::CreateTask { model: None },
        },
    )
    .unwrap();
    let original = mobile.runtime.inner.store.enqueue(envelope).await.unwrap();
    assert_eq!(
        mobile
            .actions
            .query("other-target".into())
            .await
            .unwrap_err()
            .code,
        "PermissionDenied"
    );
    assert_eq!(
        mobile
            .actions
            .withdraw("other-target".into())
            .await
            .unwrap_err()
            .code,
        "PermissionDenied"
    );
    let unchanged = mobile
        .runtime
        .inner
        .store
        .query("other-target")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(unchanged.revision, original.revision);
    assert!(!unchanged.withdraw_requested);
    let page = mobile.actions.page(0, 1).await.unwrap();
    assert!(page.entries.is_empty());
    assert_eq!(page.through, original.sequence);
    mobile.close().await;
    mac.close().await;
}

#[tokio::test]
async fn rejected_preparations_settle_and_allow_later_commands_across_reopen() {
    let mac = Mac::new().await;
    let directory = tempfile::tempdir().unwrap();
    let mobile = Mobile::open(directory.path(), &mac).await;
    mobile
        .actions
        .create_task("task".into(), "Local".into(), mac.project.clone(), None)
        .await
        .unwrap();
    let task = prepared(&mobile, "task").await;
    let conversation = task.payload.conversation_id;
    // These fit the outgoing preparation budget but fail the real core's
    // structured content validation, including aggregate metadata overhead.
    for (id, text, code) in [
        (
            "invalid",
            "bad\0input".into(),
            weft_core::ErrorCode::InvalidArgument,
        ),
        (
            "capacity",
            "x".repeat(weft_core::items::MAX_ITEM_BODY_BYTES),
            weft_core::ErrorCode::ResourceExhausted,
        ),
    ] {
        mobile
            .actions
            .send(id.into(), conversation.clone(), None, text, vec![])
            .await
            .unwrap();
        let failed = entry(&mobile.actions, id, |entry| {
            entry.delivery == DeliveryState::Failed
        })
        .await;
        assert_eq!(failed.error.as_ref().unwrap().code, code);
        assert_eq!(failed.payload, PayloadAvailability::Released);
        assert!(failed.identity().is_none() && failed.owner.is_none() && failed.relay.is_none());
    }
    mobile
        .actions
        .send(
            "missing".into(),
            "019b76da-a800-76f3-9d1c-caf402329317".into(),
            None,
            "question".into(),
            vec![],
        )
        .await
        .unwrap();
    let missing = entry(&mobile.actions, "missing", |entry| {
        entry.delivery == DeliveryState::Failed
    })
    .await;
    assert_eq!(missing.error.unwrap().code, weft_core::ErrorCode::NotFound);
    mobile
        .actions
        .send(
            "healthy".into(),
            conversation.clone(),
            None,
            "original".into(),
            vec![],
        )
        .await
        .unwrap();
    let healthy = prepared(&mobile, "healthy").await.to_relay().unwrap();
    assert!(!mobile.runtime.snapshot().closed && mobile.runtime.snapshot().failure.is_none());
    let withdrawn = mobile.actions.withdraw("invalid".into()).await.unwrap();
    assert!(withdrawn.withdraw_requested && withdrawn.withdrawal.is_none());
    assert_eq!(withdrawn.delivery, DeliveryState::Failed);
    mobile.close().await;

    let reopened = Mobile::open(directory.path(), &mac).await;
    assert_eq!(
        prepared(&reopened, "healthy").await.to_relay().unwrap(),
        healthy
    );
    for id in ["invalid", "capacity", "missing"] {
        let failed = reopened.actions.query(id.into()).await.unwrap().unwrap();
        assert_eq!(failed.delivery, DeliveryState::Failed);
        assert_eq!(failed.payload, PayloadAvailability::Released);
        assert!(
            !reopened
                .runtime
                .inner
                .store
                .pending_page(0, 64)
                .await
                .unwrap()
                .entries
                .iter()
                .any(|entry| entry.command_id == id)
        );
    }
    // Exact re-admission cannot revive the released preparation.
    let replay = reopened
        .actions
        .send(
            "capacity".into(),
            conversation.clone(),
            None,
            "x".repeat(weft_core::items::MAX_ITEM_BODY_BYTES),
            vec![],
        )
        .await
        .unwrap();
    assert_eq!(replay.delivery, DeliveryState::Failed);
    reopened
        .actions
        .send(
            "after-reopen".into(),
            conversation,
            None,
            "still usable".into(),
            vec![],
        )
        .await
        .unwrap();
    prepared(&reopened, "after-reopen").await;
    assert_eq!(mac.count("turn/start"), 0);
    reopened.close().await;
    mac.close().await;
}
