use super::super::{
    entities::{content, metadata, record},
    repository::{key, save},
};
use super::*;
use tokio::sync::oneshot;
use weft_storage::sea_orm::{
    ActiveModelTrait, ConnectionTrait, EntityTrait, IntoActiveModel, Set,
    sea_query::{Alias, Index},
};

#[tokio::test]
async fn explicit_initialization_rejects_missing_old_and_partial_layouts_without_repair() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    assert_eq!(
        OutgoingStore::open(owner.clone(), WORKSPACE.into())
            .await
            .err()
            .unwrap()
            .code,
        ErrorCode::FailedPrecondition
    );
    OutgoingStore::initialize(owner.clone()).await.unwrap();
    OutgoingStore::initialize(owner.clone()).await.unwrap();
    owner
        .storage_write(|store| {
            Box::pin(async move {
                let mut meta = metadata::Entity::find_by_id(1)
                    .one(store.connection())
                    .await
                    .map_err(database)?
                    .unwrap()
                    .into_active_model();
                meta.version = Set(0);
                meta.update(store.connection()).await.map_err(database)?;
                Ok(())
            })
        })
        .await
        .unwrap();
    assert_eq!(
        OutgoingStore::open(owner.clone(), WORKSPACE.into())
            .await
            .err()
            .unwrap()
            .code,
        ErrorCode::FailedPrecondition
    );
    assert_eq!(
        OutgoingStore::initialize(owner.clone())
            .await
            .unwrap_err()
            .code,
        ErrorCode::FailedPrecondition
    );
    owner
        .storage(|store| {
            Box::pin(async move {
                assert_eq!(
                    metadata::Entity::find_by_id(1)
                        .one(store.connection())
                        .await
                        .map_err(database)?
                        .unwrap()
                        .version,
                    0
                );
                Ok(())
            })
        })
        .await
        .unwrap();
    owner.close().await.unwrap();

    let (owner, _) = open("sqlite::memory:").await;
    owner
        .storage_write(|store| {
            Box::pin(async move {
                store
                    .connection()
                    .execute(
                        Index::drop()
                            .name("aster_outgoing_page")
                            .table(Alias::new("aster_outgoing_record")),
                    )
                    .await
                    .map_err(database)?;
                Ok(())
            })
        })
        .await
        .unwrap();
    assert_eq!(
        OutgoingStore::open(owner.clone(), WORKSPACE.into())
            .await
            .err()
            .unwrap()
            .code,
        ErrorCode::FailedPrecondition
    );
    assert_eq!(
        OutgoingStore::initialize(owner.clone())
            .await
            .unwrap_err()
            .code,
        ErrorCode::FailedPrecondition
    );
    // If initialize repaired the missing index, this second open would succeed.
    assert!(
        OutgoingStore::open(owner.clone(), WORKSPACE.into())
            .await
            .is_err()
    );
    owner.close().await.unwrap();
}

#[tokio::test]
async fn same_identity_is_serialized_across_two_real_sqlite_owners() {
    let temp = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", temp.path().join("writers.db").display());
    let (first, one) = open(&url).await;
    let second = Owner::open_existing(&url).await.unwrap();
    let two = OutgoingStore::open(second.clone(), WORKSPACE.into())
        .await
        .unwrap();
    let (a, b) = tokio::join!(
        one.begin_prepare("same".into(), target("execution-node"), preparation()),
        two.begin_prepare("same".into(), target("execution-node"), preparation()),
    );
    let (a, b) = (a.unwrap(), b.unwrap());
    assert_eq!((a.sequence, a.revision), (b.sequence, b.revision));
    assert_eq!(one.page(0, 8).await.unwrap().entries.len(), 1);
    let mut other = create("queued");
    one.enqueue(other.clone()).await.unwrap();
    other = CommandEnvelope::new(
        WORKSPACE.into(),
        "another-target".into(),
        "queued".into(),
        other.payload,
    )
    .unwrap();
    assert_eq!(
        two.enqueue(other).await.unwrap_err().code,
        ErrorCode::Aborted
    );
    second.close().await.unwrap();
    first.close().await.unwrap();
}

#[tokio::test]
async fn dropped_queued_observer_skips_write_but_started_transaction_survives_close() {
    let temp = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", temp.path().join("owned.db").display());
    let (owner, outgoing) = open(&url).await;
    let (entered, waiting) = oneshot::channel();
    let (release, resume) = oneshot::channel();
    let blocking_owner = owner.clone();
    let blocker = tokio::spawn(async move {
        blocking_owner
            .storage(move |_| {
                Box::pin(async move {
                    entered.send(()).unwrap();
                    resume.await.unwrap();
                    Ok(())
                })
            })
            .await
    });
    tokio::time::timeout(WAIT, waiting).await.unwrap().unwrap();
    let mut skipped =
        Box::pin(outgoing.begin_prepare("skipped".into(), target("execution-node"), preparation()));
    assert!(futures::poll!(&mut skipped).is_pending());
    drop(skipped);
    release.send(()).unwrap();
    tokio::time::timeout(WAIT, blocker)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(outgoing.query("skipped").await.unwrap().is_none());

    let original = create("started");
    let before = outgoing.enqueue(original.clone()).await.unwrap();
    let (entered, waiting) = oneshot::channel();
    let (release, resume) = oneshot::channel();
    let writer = outgoing.clone();
    let id = key(WORKSPACE, "started");
    let mut write = Box::pin(async move {
        writer
            .write(move |tx, meta| {
                Box::pin(async move {
                    let mut row = record::Entity::find_by_id(id)
                        .one(tx)
                        .await
                        .map_err(database)?
                        .unwrap();
                    row.delivery = super::super::repository::json(&DeliveryState::Attempted)?;
                    let state = save(tx, meta, row).await?;
                    entered.send(()).unwrap();
                    resume.await.unwrap();
                    Ok(state)
                })
            })
            .await
    });
    assert!(futures::poll!(&mut write).is_pending());
    tokio::time::timeout(WAIT, waiting).await.unwrap().unwrap();
    drop(write);
    let closing_owner = owner.clone();
    let mut closing = tokio::spawn(async move { closing_owner.close().await });
    tokio::time::timeout(WAIT, owner.lifetime().cancelled())
        .await
        .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(25), &mut closing)
            .await
            .is_err()
    );
    release.send(()).unwrap();
    tokio::time::timeout(WAIT, closing)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let owner = Owner::open_existing(&url).await.unwrap();
    let outgoing = OutgoingStore::open(owner.clone(), WORKSPACE.into())
        .await
        .unwrap();
    let state = outgoing.query("started").await.unwrap().unwrap();
    assert_eq!(state.delivery, DeliveryState::Uncertain);
    assert!(state.revision > before.revision);
    assert_eq!(state.identity(), Some(original.identity));
    assert!(outgoing.query("skipped").await.unwrap().is_none());
    owner.close().await.unwrap();
}

#[tokio::test]
async fn final_metadata_sql_failure_rolls_back_facts_payload_release_and_counters() {
    let temp = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", temp.path().join("rollback.db").display());
    let (owner, outgoing) = open(&url).await;
    let original = create("rollback");
    let before = outgoing.enqueue(original.clone()).await.unwrap();
    let id = key(WORKSPACE, "rollback");
    let failure = outgoing
        .write(move |tx, meta| {
            Box::pin(async move {
                let mut row = record::Entity::find_by_id(id)
                    .one(tx)
                    .await
                    .map_err(database)?
                    .unwrap();
                row.withdrawal_requested = true;
                super::super::repository::release(tx, meta, &mut row).await?;
                let state = save(tx, meta, row).await?;
                // Force the actual final metadata UPDATE to target a missing primary
                // key. SeaORM returns RecordNotUpdated after the earlier SQL succeeded.
                meta.id = 2;
                Ok(state)
            })
        })
        .await
        .unwrap_err();
    assert_eq!(failure.code, ErrorCode::Unavailable);
    assert_eq!(
        outgoing.query("rollback").await.unwrap().unwrap().revision,
        before.revision
    );
    owner.close().await.unwrap();
    let owner = Owner::open_existing(&url).await.unwrap();
    let outgoing = OutgoingStore::open(owner.clone(), WORKSPACE.into())
        .await
        .unwrap();
    let state = outgoing.query("rollback").await.unwrap().unwrap();
    assert!(!state.withdraw_requested);
    assert_eq!(
        (state.sequence, state.revision),
        (before.sequence, before.revision)
    );
    let OutboxLoad::Prepared(restored) = outgoing.load("rollback").await.unwrap() else {
        panic!("payload release escaped rollback");
    };
    assert_eq!(restored.to_relay().unwrap(), original.to_relay().unwrap());
    let bytes = original.to_relay().unwrap().payload.len() as i64;
    owner
        .storage(move |store| {
            Box::pin(async move {
                let meta = metadata::Entity::find_by_id(1)
                    .one(store.connection())
                    .await
                    .map_err(database)?
                    .unwrap();
                assert_eq!(
                    (
                        meta.command_count,
                        meta.preparation_bytes,
                        meta.payload_bytes
                    ),
                    (1, 0, bytes)
                );
                Ok(())
            })
        })
        .await
        .unwrap();
    owner.close().await.unwrap();
}

#[tokio::test]
async fn preparation_size_and_aggregate_budget_are_independent_of_command_envelopes() {
    let (owner, outgoing) = open("sqlite::memory:").await;
    let prepare = |text: String| Preparation::Send {
        conversation_id: "conversation".into(),
        cause_item_id: None,
        text,
        document_ids: vec![],
    };
    assert_eq!(
        outgoing
            .begin_prepare(
                "oversize".into(),
                target("execution-node"),
                prepare("x".repeat(MAX_PREPARATION_TEXT_BYTES + 1))
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::ResourceExhausted
    );
    let mut accepted = 0;
    for number in 0..17 {
        let result = outgoing
            .begin_prepare(
                format!("large-{number}"),
                target("execution-node"),
                prepare("x".repeat(MAX_PREPARATION_TEXT_BYTES)),
            )
            .await;
        match result {
            Ok(_) => accepted += 1,
            Err(error) => {
                assert_eq!(error.code, ErrorCode::ResourceExhausted);
                break;
            }
        }
    }
    assert!((2..17).contains(&accepted));
    assert_eq!(
        outgoing.page(0, MAX_PAGE).await.unwrap().entries.len(),
        accepted
    );
    outgoing.enqueue(create("small-envelope")).await.unwrap();
    outgoing.request_withdraw("large-0").await.unwrap();
    outgoing
        .begin_prepare(
            "replacement".into(),
            target("execution-node"),
            prepare("x".repeat(MAX_PREPARATION_TEXT_BYTES)),
        )
        .await
        .unwrap();
    owner
        .storage(|store| {
            Box::pin(async move {
                let meta = metadata::Entity::find_by_id(1)
                    .one(store.connection())
                    .await
                    .map_err(database)?
                    .unwrap();
                let contents = content::Entity::find()
                    .all(store.connection())
                    .await
                    .map_err(database)?;
                assert_eq!(
                    meta.preparation_bytes,
                    contents
                        .iter()
                        .map(|row| row.preparation.as_ref().map_or(0, String::len) as i64)
                        .sum::<i64>()
                );
                assert_eq!(
                    meta.payload_bytes,
                    contents
                        .iter()
                        .map(|row| row.payload.as_ref().map_or(0, Vec::len) as i64)
                        .sum::<i64>()
                );
                assert!(
                    meta.preparation_bytes <= MAX_PREPARATION_BYTES as i64
                        && meta.payload_bytes > 0
                );
                Ok(())
            })
        })
        .await
        .unwrap();
    owner.close().await.unwrap();
}

#[tokio::test]
async fn command_byte_and_identity_counter_boundaries_fail_without_partial_admission() {
    let (owner, outgoing) = open("sqlite::memory:").await;
    let original = create("original");
    let original_state = outgoing.enqueue(original.clone()).await.unwrap();
    let mut oversized = create("oversized");
    oversized.payload.command = Command::CreateTask {
        model: Some("x".repeat(MAX_COMMAND_BYTES)),
    };
    assert_eq!(
        outgoing.enqueue(oversized).await.unwrap_err().code,
        ErrorCode::ResourceExhausted
    );
    assert!(outgoing.query("oversized").await.unwrap().is_none());
    // Place the real durable counters at their boundary. This is a bounded
    // admission test, not a claim of executing a 100k-command scale workload.
    owner
        .storage_write(|store| {
            Box::pin(async move {
                let mut meta = metadata::Entity::find_by_id(1)
                    .one(store.connection())
                    .await
                    .map_err(database)?
                    .unwrap()
                    .into_active_model();
                meta.payload_bytes = Set(MAX_PENDING_COMMAND_BYTES as i64);
                meta.update(store.connection()).await.map_err(database)?;
                Ok(())
            })
        })
        .await
        .unwrap();
    assert_eq!(
        outgoing
            .enqueue(create("payload-full"))
            .await
            .unwrap_err()
            .code,
        ErrorCode::ResourceExhausted
    );
    assert!(outgoing.query("payload-full").await.unwrap().is_none());
    assert_eq!(
        outgoing.enqueue(original.clone()).await.unwrap().revision,
        original_state.revision
    );
    // A prepare uses the separate preparation budget even when payload is full.
    outgoing
        .begin_prepare("separate".into(), target("execution-node"), preparation())
        .await
        .unwrap();
    owner
        .storage_write(|store| {
            Box::pin(async move {
                let mut meta = metadata::Entity::find_by_id(1)
                    .one(store.connection())
                    .await
                    .map_err(database)?
                    .unwrap()
                    .into_active_model();
                meta.command_count = Set(MAX_COMMANDS as i64);
                meta.next_sequence = Set(MAX_COMMANDS as i64 + 1);
                meta.revision = Set(MAX_COMMANDS as i64);
                meta.update(store.connection()).await.map_err(database)?;
                Ok(())
            })
        })
        .await
        .unwrap();
    assert_eq!(
        outgoing
            .begin_prepare("count-full".into(), target("execution-node"), preparation())
            .await
            .unwrap_err()
            .code,
        ErrorCode::ResourceExhausted
    );
    assert_eq!(
        outgoing
            .request_withdraw_identity(create("ghost-full").identity)
            .await
            .unwrap_err()
            .code,
        ErrorCode::ResourceExhausted
    );
    assert!(outgoing.query("count-full").await.unwrap().is_none());
    assert!(outgoing.query("ghost-full").await.unwrap().is_none());
    assert_eq!(
        outgoing.enqueue(original).await.unwrap().revision,
        original_state.revision
    );
    owner.close().await.unwrap();
}
