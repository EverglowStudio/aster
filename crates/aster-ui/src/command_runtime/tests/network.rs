use super::*;
use aster_client::execution::{command::Command, is_input_not_ready};
use aster_codex_protocol::{Answer, Answers};
use weft_core::peer::RouteKind;

async fn task(mac: &mut Mac, mobile: &Mobile, id: &str) -> String {
    mobile
        .actions
        .create_task(
            id.into(),
            "Connected task".into(),
            mac.project.clone(),
            None,
        )
        .await
        .unwrap();
    let create = prepared(mobile, id).await;
    mobile.organization_to(&mac.owner).await;
    mac.serve().await;
    route(&mobile.route, RouteKind::Lan).await;
    status(&mobile.actions, id, CommandStatus::Completed).await;
    create.payload.conversation_id
}

#[tokio::test]
async fn real_input_not_ready_preserves_the_original_envelope_until_body_sync() {
    let mut mac = Mac::new().await;
    let directory = tempfile::tempdir().unwrap();
    let mobile = Mobile::open(directory.path(), &mac).await;
    let conversation = task(&mut mac, &mobile, "wait-create").await;
    mobile
        .actions
        .send(
            "hold-input".into(),
            conversation.clone(),
            None,
            "hold-before-steer".into(),
            vec![],
        )
        .await
        .unwrap();
    entry(&mobile.actions, "hold-input", |entry| {
        entry.digest.is_some()
    })
    .await;
    mobile.organization_to(&mac.owner).await;
    let inputs = mobile
        .runtime
        .inner
        .conversations
        .turns(&conversation, String::new(), 64)
        .await
        .unwrap();
    assert_eq!(inputs.entries.len(), 1);
    mobile
        .body_to(&mac.owner, &inputs.entries[0].record.key.item_id)
        .await;
    let running = status(&mobile.actions, "hold-input", CommandStatus::Running)
        .await
        .owner
        .unwrap();
    let target = aster_codex_protocol::TurnTarget {
        generation: running.generation.unwrap(),
        thread_id: running.thread_id.unwrap(),
        turn_id: running.turn_id.unwrap(),
    };
    mobile
        .actions
        .steer(
            "wait-input".into(),
            conversation,
            None,
            "continuation".into(),
            target,
        )
        .await
        .unwrap();
    let original = prepared(&mobile, "wait-input").await;
    mobile.organization_to(&mac.owner).await;
    let waiting = entry(&mobile.actions, "wait-input", |v| {
        v.delivery == DeliveryState::InputNotReady
    })
    .await;
    assert!(waiting.error.as_ref().is_some_and(is_input_not_ready));
    assert!(waiting.owner.is_none() && waiting.relay.is_none());
    assert!(
        mac.execution
            .handle()
            .query("wait-input")
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(mac.count("turn/start"), 1);
    assert_eq!(mac.count("turn/steer"), 0);
    let stored = prepared(&mobile, "wait-input").await;
    assert_eq!(stored.to_relay().unwrap(), original.to_relay().unwrap());
    let Command::Steer { input, .. } = &original.payload.command else {
        panic!("steer command");
    };
    mobile.body_to(&mac.owner, &input.item_id).await;
    mobile.actions.refresh().unwrap();
    let completed = status(&mobile.actions, "wait-input", CommandStatus::Completed).await;
    assert_eq!(completed.identity(), Some(original.identity.clone()));
    assert_eq!(completed.owner.unwrap().digest, original.identity.digest);
    assert_eq!(mac.count("turn/start"), 1);
    assert_eq!(mac.count("turn/steer"), 1);
    mobile.close().await;
    mac.close().await;
}

#[tokio::test]
async fn uncertain_after_restart_and_an_empty_real_owner_query_never_authorize_dispatch() {
    let mut mac = Mac::new().await;
    let directory = tempfile::tempdir().unwrap();
    let mobile = Mobile::open(directory.path(), &mac).await;
    mobile
        .actions
        .create_task(
            "uncertain-create".into(),
            "Unknown delivery".into(),
            mac.project.clone(),
            None,
        )
        .await
        .unwrap();
    let original = prepared(&mobile, "uncertain-create").await;
    mobile
        .runtime
        .inner
        .store
        .mark_attempt(original.identity.clone())
        .await
        .unwrap();
    mobile.organization_to(&mac.owner).await;
    mobile.close().await;
    let reopened = Mobile::open(directory.path(), &mac).await;
    assert_eq!(
        reopened
            .actions
            .query("uncertain-create".into())
            .await
            .unwrap()
            .unwrap()
            .delivery,
        DeliveryState::Uncertain
    );
    mac.serve().await;
    let lease = connection::Lease::Routed(route(&reopened.route, RouteKind::Lan).await);
    live(&reopened.actions).await;
    // Exercise the production query/decision path to completion, without a
    // timing-only assertion that the background worker happened to run.
    delivery::drive(&reopened.runtime.inner, &lease, "uncertain-create")
        .await
        .unwrap();
    assert!(
        mac.execution
            .handle()
            .query("uncertain-create")
            .await
            .unwrap()
            .is_none()
    );
    let final_entry = reopened
        .actions
        .query("uncertain-create".into())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(final_entry.delivery, DeliveryState::Uncertain);
    assert_eq!(final_entry.identity(), Some(original.identity));
    assert!(final_entry.owner.is_none() && final_entry.relay.is_none());
    assert_eq!(mac.count("thread/start"), 0);
    reopened.close().await;
    mac.close().await;
}

#[tokio::test]
async fn immediate_response_uses_the_real_live_token_but_never_persists_the_answer() {
    let mut mac = Mac::new().await;
    let directory = tempfile::tempdir().unwrap();
    let mobile = Mobile::open(directory.path(), &mac).await;
    let conversation = task(&mut mac, &mobile, "question-create").await;
    mobile
        .actions
        .send(
            "question".into(),
            conversation.clone(),
            None,
            "question".into(),
            vec![],
        )
        .await
        .unwrap();
    entry(&mobile.actions, "question", |entry| entry.digest.is_some()).await;
    mobile.organization_to(&mac.owner).await;
    let inputs = mobile
        .runtime
        .inner
        .conversations
        .turns(&conversation, String::new(), 64)
        .await
        .unwrap();
    assert_eq!(inputs.entries.len(), 1);
    mobile
        .body_to(&mac.owner, &inputs.entries[0].record.key.item_id)
        .await;
    let request = tokio::time::timeout(WAIT, async {
        let mut stream = mobile.actions.watch();
        while let Some(state) = stream.next().await {
            if let Some(live) = state.unwrap().live
                && let Some(request) = live.observation.requests.into_iter().next()
            {
                return request;
            }
        }
        panic!("real owner request was not observed");
    })
    .await
    .unwrap();
    let marker = "immediate-private-answer-592947";
    let answers: Answers = [(
        "choice".into(),
        Answer {
            answers: vec![marker.into()],
        },
    )]
    .into();
    let response = mobile
        .actions
        .respond_input("answer".into(), conversation, request.token, answers)
        .await
        .unwrap();
    assert_eq!(response.payload, PayloadAvailability::NotRetained);
    assert_private_sqlite_has_no(directory.path(), marker);
    status(&mobile.actions, "answer", CommandStatus::AwaitingResolution).await;
    std::fs::write(mac.directory.path().join("resolve-requests"), b"").unwrap();
    let completed = status(&mobile.actions, "answer", CommandStatus::Completed).await;
    assert_eq!(completed.identity(), response.identity());
    assert!(matches!(
        mobile.runtime.inner.store.load("answer").await.unwrap(),
        OutboxLoad::PayloadUnavailable
    ));
    status(&mobile.actions, "question", CommandStatus::Completed).await;
    assert_private_sqlite_has_no(directory.path(), marker);
    mobile.close().await;
    assert_private_sqlite_has_no(directory.path(), marker);
    mac.close().await;
}

#[tokio::test]
async fn retired_verified_lease_fences_live_immediately_while_local_preparation_continues() {
    let mut mac = Mac::new().await;
    let directory = tempfile::tempdir().unwrap();
    let mobile = Mobile::open(directory.path(), &mac).await;
    task(&mut mac, &mobile, "live-create").await;
    let before = live(&mobile.actions).await;
    let lease = mobile.route.current().unwrap();
    assert_eq!(before.route_generation, lease.generation);
    mac.stop_listener().await;
    lease.client().close().await;
    mobile
        .route
        .report_failure(lease.generation, weft_core::peer::RouteError::Unavailable)
        .unwrap();
    // Read fencing does not depend on either observer task receiving a wake.
    assert!(mobile.actions.snapshot().live.is_none());
    assert!(!mobile.actions.snapshot().closed);
    mobile
        .actions
        .create_task(
            "after-retirement".into(),
            "Local queue remains available".into(),
            mac.project.clone(),
            None,
        )
        .await
        .unwrap();
    entry(&mobile.actions, "after-retirement", |v| v.digest.is_some()).await;
    mobile.close().await;
    mac.close().await;
}
