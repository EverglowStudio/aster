use super::*;
use std::{
    sync::atomic::{AtomicBool, Ordering},
    task::Poll,
};
use tokio::sync::Notify;

#[tokio::test]
async fn view_close_emits_a_terminal_fence_and_preserves_other_views_and_local_queuing() {
    let mac = Mac::new().await;
    let directory = tempfile::tempdir().unwrap();
    let mobile = Mobile::open(directory.path(), &mac).await;
    let sibling = crate::ConversationActions::borrow_runtime(mobile.runtime.clone()).unwrap();
    let mut observed = mobile.actions.watch();
    assert!(!observed.next().await.unwrap().unwrap().closed);
    mobile.actions.close().await.unwrap();
    let final_state = observed.next().await.unwrap().unwrap();
    assert!(final_state.closed && final_state.live.is_none());
    assert!(observed.next().await.is_none());
    assert!(mobile.actions.snapshot().closed && mobile.actions.snapshot().live.is_none());
    let mut late = mobile.actions.watch();
    assert!(late.next().await.unwrap().unwrap().closed);
    assert!(late.next().await.is_none());
    assert!(!sibling.snapshot().closed);
    sibling
        .create_task(
            "sibling".into(),
            "Still queued".into(),
            mac.project.clone(),
            None,
        )
        .await
        .unwrap();
    entry(&sibling, "sibling", |v| {
        v.payload == PayloadAvailability::Retained
    })
    .await;
    sibling.close().await.unwrap();
    mobile.close().await;
    mac.close().await;
}

#[tokio::test]
async fn dropped_mutation_and_close_observers_leave_an_owned_storage_drain() {
    let mac = Mac::new().await;
    let directory = tempfile::tempdir().unwrap();
    let mobile = Mobile::open(directory.path(), &mac).await;
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let gate_entered = entered.clone();
    let gate_release = release.clone();
    let owner = mobile.owner.clone();
    let blocker = tokio::spawn(async move {
        owner
            .storage(move |_| {
                Box::pin(async move {
                    gate_entered.notify_one();
                    gate_release.notified().await;
                    Ok(())
                })
            })
            .await
            .unwrap();
    });
    tokio::time::timeout(WAIT, entered.notified())
        .await
        .unwrap();
    let mut mutation = Box::pin(mobile.actions.create_task(
        "dropped-ui".into(),
        "Owned".into(),
        mac.project.clone(),
        None,
    ));
    assert!(matches!(futures::poll!(&mut mutation), Poll::Pending));
    drop(mutation);
    let mut close = Box::pin(mobile.runtime.close());
    assert!(matches!(futures::poll!(&mut close), Poll::Pending));
    drop(close);
    assert!(
        !mobile.runtime.snapshot().closed,
        "close must wait for the held SQL operation"
    );
    let finished = Arc::new(AtomicBool::new(false));
    let flag = finished.clone();
    let runtime = mobile.runtime.clone();
    let second = tokio::spawn(async move {
        runtime.close().await.unwrap();
        flag.store(true, Ordering::Release);
    });
    tokio::task::yield_now().await;
    assert!(!finished.load(Ordering::Acquire));
    release.notify_one();
    tokio::time::timeout(WAIT, blocker).await.unwrap().unwrap();
    tokio::time::timeout(WAIT, second).await.unwrap().unwrap();
    let store = OutgoingStore::open(mobile.owner.clone(), WORKSPACE.into())
        .await
        .unwrap();
    assert!(store.query("dropped-ui").await.unwrap().is_some());
    assert!(mobile.runtime.snapshot().closed);
    assert!(
        !mobile.owner.lifetime().is_cancelled(),
        "borrowed Owner must remain open after drain"
    );
    assert_ne!(
        mobile.route.status().phase,
        weft_core::peer::RoutePhase::Closed
    );
    mobile.close().await;
    mac.close().await;
}

#[tokio::test]
async fn an_actual_owner_failure_remains_the_first_close_error() {
    let mac = Mac::new().await;
    let directory = tempfile::tempdir().unwrap();
    let mobile = Mobile::open(directory.path(), &mac).await;
    // Deliberately violate the documented library order to exercise a real
    // upstream closure, rather than injecting a made-up execution outcome.
    mobile.owner.close().await.unwrap();
    tokio::time::timeout(WAIT, async {
        let mut states = mobile.actions.watch();
        while let Some(state) = states.next().await {
            if state.unwrap().failure.is_some() {
                return;
            }
        }
        panic!("upstream close did not reach the runtime");
    })
    .await
    .unwrap();
    let first = mobile.runtime.close().await.unwrap_err();
    assert_eq!(mobile.runtime.close().await.unwrap_err(), first);
    assert_eq!(mobile.runtime.snapshot().failure, Some(first));
    mobile.route.close().await.unwrap();
    mac.close().await;
}

#[tokio::test]
async fn stored_metadata_validation_stops_preparation_and_preserves_the_cause() {
    use aster_client::execution::command::Command;
    use aster_core::conversation::ConversationError;
    use weft_core::items::{ApplyItems, GetItem, ItemMutation, ItemRef};

    let mac = Mac::new().await;
    for corrupt_cause in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let mobile = Mobile::open(directory.path(), &mac).await;
        mobile
            .actions
            .create_task("create".into(), "Local".into(), mac.project.clone(), None)
            .await
            .unwrap();
        let conversation = prepared(&mobile, "create").await.payload.conversation_id;
        let (item_id, field, cause_item_id) = if corrupt_cause {
            mobile
                .actions
                .send(
                    "seed".into(),
                    conversation.clone(),
                    None,
                    "seed".into(),
                    vec![],
                )
                .await
                .unwrap();
            let Command::Send { input, .. } = prepared(&mobile, "seed").await.payload.command
            else {
                panic!("send");
            };
            (
                input.item_id.clone(),
                "execution_node_id",
                Some(input.item_id),
            )
        } else {
            (conversation.clone(), "project_id", None)
        };
        let client = Client::direct(mobile.owner.clone());
        let core = &mobile.runtime.inner.conversations;
        let item = client
            .item_get(GetItem {
                space: core.space().clone(),
                item_id: item_id.clone(),
            })
            .await
            .unwrap();
        let mut metadata = item.properties["aster"].clone();
        metadata[field] = serde_json::Value::String(String::new());
        let corrupted = client
            .item_apply(ApplyItems {
                space: core.space().clone(),
                command_id: "corrupt-metadata".into(),
                expected_version: None,
                mutations: vec![ItemMutation::SetProperty {
                    item: ItemRef::Id(item_id.clone()),
                    key: "aster".into(),
                    value: Some(metadata),
                }],
            })
            .await
            .unwrap();
        assert!(corrupted.receipt.applied && corrupted.receipt.durable);
        let error = if corrupt_cause {
            core.turn(&item_id).await.map(|_| ())
        } else {
            core.conversation(&item_id).await.map(|_| ())
        }
        .unwrap_err();
        let ConversationError::Platform(error) = error else {
            panic!("stored metadata validation must retain a storage failure");
        };
        assert_eq!(error.code, weft_core::ErrorCode::DataLoss);
        assert!(matches!(
            std::error::Error::source(&error)
                .unwrap()
                .downcast_ref::<ConversationError>(),
            Some(ConversationError::Invalid("identifier"))
        ));
        let expected = UiError::write(error);
        mobile
            .actions
            .send(
                "send".into(),
                conversation,
                cause_item_id,
                "valid input".into(),
                vec![],
            )
            .await
            .unwrap();
        tokio::time::timeout(WAIT, async {
            let mut states = mobile.actions.watch();
            while let Some(state) = states.next().await {
                if let Some(failure) = state.unwrap().failure {
                    assert_eq!(failure, expected);
                    return;
                }
            }
            panic!("stored metadata failure did not reach supervision");
        })
        .await
        .unwrap();
        assert_eq!(mobile.runtime.close().await.unwrap_err(), expected);
        assert_eq!(mobile.runtime.close().await.unwrap_err(), expected);
        assert!(mobile.runtime.snapshot().closed);
        assert_eq!(mobile.runtime.snapshot().failure, Some(expected.clone()));
        let retained = mobile
            .runtime
            .inner
            .store
            .query("send")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(retained.delivery, DeliveryState::Pending);
        assert_eq!(retained.payload, PayloadAvailability::Preparing);
        assert!(retained.error.is_none() && retained.digest.is_none());
        assert!(!mobile.owner.lifetime().is_cancelled());
        assert_ne!(
            mobile.route.status().phase,
            weft_core::peer::RoutePhase::Closed
        );
        mobile.actions.close().await.unwrap();
        assert!(client.close().await);
        mobile.route.close().await.unwrap();
        mobile.owner.close().await.unwrap();

        // Reopen preserves the original preparation and the same corruption.
        // It must neither discard the intent nor manufacture an input rejection.
        let reopened = Mobile::open(directory.path(), &mac).await;
        tokio::time::timeout(WAIT, async {
            let mut states = reopened.actions.watch();
            while let Some(state) = states.next().await {
                if let Some(failure) = state.unwrap().failure {
                    assert_eq!(failure, expected);
                    return;
                }
            }
            panic!("reopened corruption did not reach supervision");
        })
        .await
        .unwrap();
        assert_eq!(reopened.runtime.close().await.unwrap_err(), expected);
        let recovered = reopened
            .runtime
            .inner
            .store
            .query("send")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(recovered.command_id, retained.command_id);
        assert_eq!(recovered.revision, retained.revision);
        assert_eq!(recovered.delivery, retained.delivery);
        assert_eq!(recovered.payload, retained.payload);
        assert!(recovered.error.is_none() && recovered.digest.is_none());
        assert!(matches!(
            reopened.runtime.inner.store.load("send").await.unwrap(),
            OutboxLoad::Preparing(_)
        ));
        reopened.actions.close().await.unwrap();
        reopened.route.close().await.unwrap();
        reopened.owner.close().await.unwrap();
    }
    assert_eq!(mac.count("turn/start"), 0);
    mac.close().await;
}
