#![cfg(not(target_arch = "wasm32"))]

use aster_ffi::{
    AsterDocumentSession, AsterError, AsterLocalStore, DocumentBodyAvailability, DocumentPhase,
    DocumentSaveOutcome, DocumentState,
};
use futures::{Stream, StreamExt};
use std::time::Duration;

async fn until(
    stream: &mut (impl Stream<Item = Result<DocumentState, AsterError>> + Unpin),
    predicate: impl Fn(&DocumentState) -> bool,
) -> DocumentState {
    tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(state) = stream.next().await {
            let state = state.unwrap();
            if predicate(&state) {
                return state;
            }
        }
        panic!("document stream ended before the expected state");
    })
    .await
    .expect("document state timed out")
}

async fn ready(session: &AsterDocumentSession) -> DocumentState {
    until(&mut session.states(), |state| {
        state.phase == DocumentPhase::Ready
            && state
                .body
                .as_ref()
                .is_some_and(|body| body.availability == DocumentBodyAvailability::Ready)
    })
    .await
}

#[tokio::test]
async fn ffi_surface_preserves_identity_versions_receipts_and_sqlite_reopen() {
    let directory = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("aster.sqlite").display()
    );
    let store = AsterLocalStore::open(url.clone(), "aster-local".into())
        .await
        .unwrap();
    let created = store
        .create_document("create".into(), "Original".into())
        .await
        .unwrap();
    assert!(created.receipt.durable && created.receipt.applied && !created.receipt.duplicate);
    assert_eq!(created.identity.workspace_id, "aster-local");
    let session = store
        .open_document(created.identity.item_id.clone())
        .await
        .unwrap();
    let initial = ready(&session).await;
    assert_eq!(initial.identity, created.identity);
    assert_eq!(
        initial.metadata.as_ref().unwrap().body_ref.as_deref(),
        Some(created.identity.item_id.as_str())
    );
    assert_eq!(initial.body.as_ref().unwrap().text.as_deref(), Some(""));
    assert!(initial.body.as_ref().unwrap().selected);

    let observer = store
        .open_document(created.identity.item_id.clone())
        .await
        .unwrap();
    let mut updates = observer.states();
    let before = until(&mut updates, |state| {
        state.phase == DocumentPhase::Ready
            && state
                .body
                .as_ref()
                .is_some_and(|body| body.text.as_deref() == Some(""))
    })
    .await;
    let body_version = initial.body.unwrap().version;
    let title_version = initial.metadata.unwrap().version;
    let receipt = session
        .save_body(
            "body".into(),
            body_version.clone(),
            "Hello, 世界 🌱\nPersistent body".into(),
        )
        .await
        .unwrap();
    assert!(receipt.durable && receipt.applied);
    let after_body = until(&mut session.states(), |state| {
        state.body_save.outcome == DocumentSaveOutcome::Acknowledged
    })
    .await;
    let observed = until(&mut updates, |state| {
        state
            .body
            .as_ref()
            .is_some_and(|body| body.text.as_deref() == Some("Hello, 世界 🌱\nPersistent body"))
    })
    .await;
    assert_eq!(observed.identity, created.identity);
    assert!(observed.sequence > before.sequence);
    assert_eq!(
        observed.body.unwrap().version,
        after_body.body.as_ref().unwrap().version
    );
    assert_eq!(observed.body_save.outcome, DocumentSaveOutcome::Idle);
    assert!(observed.body_save.receipt.is_none());
    observer.close().await.unwrap();
    until(&mut updates, |state| state.phase == DocumentPhase::Closed).await;
    assert!(updates.next().await.is_none());
    assert_eq!(after_body.body_save.command_id, "body");
    assert_eq!(
        after_body.body_save.expected_version,
        Some(body_version.clone())
    );
    assert_eq!(after_body.body_save.receipt.as_ref(), Some(&receipt));
    assert_eq!(after_body.metadata.as_ref().unwrap().version, title_version);
    let retry = session
        .save_body(
            "body".into(),
            body_version.clone(),
            "Hello, 世界 🌱\nPersistent body".into(),
        )
        .await
        .unwrap();
    assert!(retry.duplicate);
    assert_eq!(retry.batch_id, receipt.batch_id);

    let conflict = session
        .save_body("stale".into(), body_version, "Must not replace".into())
        .await
        .unwrap_err();
    assert!(matches!(conflict, AsterError::Failure { code, .. } if code == "Conflict"));
    session
        .save_title("title".into(), title_version, "Saved title".into())
        .await
        .unwrap();
    let saved = until(&mut session.states(), |state| {
        state.title_save.outcome == DocumentSaveOutcome::Acknowledged
    })
    .await;
    assert_eq!(
        saved.body.as_ref().unwrap().version,
        after_body.body.as_ref().unwrap().version
    );
    assert_eq!(saved.body_save.outcome, DocumentSaveOutcome::Conflict);
    session.close().await.unwrap();
    store.close().await.unwrap();
    store.close().await.unwrap();

    let reopened = AsterLocalStore::open(url.clone(), "aster-local".into())
        .await
        .unwrap();
    let original = reopened
        .create_document("create".into(), "Original".into())
        .await
        .unwrap();
    assert!(original.receipt.applied && original.receipt.durable && original.receipt.duplicate);
    assert_eq!(original.receipt.batch_id, created.receipt.batch_id);
    assert_eq!(original.receipt.sequence, created.receipt.sequence);
    assert_eq!(original.identity, created.identity);
    let session = reopened
        .open_document(original.identity.item_id)
        .await
        .unwrap();
    let recovered = ready(&session).await;
    assert_eq!(recovered.metadata.unwrap().title, "Saved title");
    assert_eq!(
        recovered.body.unwrap().text.as_deref(),
        Some("Hello, 世界 🌱\nPersistent body")
    );
    session.close().await.unwrap();
    reopened.close().await.unwrap();

    let isolated = AsterLocalStore::open(url, "other-workspace".into())
        .await
        .unwrap();
    assert!(
        isolated
            .open_document(created.identity.item_id)
            .await
            .is_err()
    );
    let other = isolated
        .create_document("create".into(), "Original".into())
        .await
        .unwrap();
    let session = isolated
        .open_document(other.identity.item_id)
        .await
        .unwrap();
    assert_eq!(
        ready(&session).await.body.unwrap().text.as_deref(),
        Some("")
    );
    session.close().await.unwrap();
    isolated.close().await.unwrap();
}

#[tokio::test]
async fn independent_readers_finish_on_session_and_store_close() {
    let store = AsterLocalStore::open("sqlite::memory:".into(), "aster-local".into())
        .await
        .unwrap();
    let created = store
        .create_document("create".into(), "Document".into())
        .await
        .unwrap();
    let session = store
        .open_document(created.identity.item_id.clone())
        .await
        .unwrap();
    let mut first = session.states();
    let mut second = session.states();
    until(&mut first, |state| state.phase == DocumentPhase::Ready).await;
    until(&mut second, |state| state.phase == DocumentPhase::Ready).await;
    drop(first);
    session.close().await.unwrap();
    until(&mut second, |state| state.phase == DocumentPhase::Closed).await;
    assert!(second.next().await.is_none());
    session.close().await.unwrap();
    // A document close leaves its parent store usable.
    let session = store
        .open_document(created.identity.item_id.clone())
        .await
        .unwrap();
    ready(&session).await;
    let mut surviving_reader = session.states();
    drop(session);
    until(&mut surviving_reader, |state| {
        state.phase == DocumentPhase::Closed
    })
    .await;
    assert!(surviving_reader.next().await.is_none());

    let session = store.open_document(created.identity.item_id).await.unwrap();
    ready(&session).await;
    store.close().await.unwrap();
    until(&mut session.states(), |state| {
        state.phase == DocumentPhase::Closed
    })
    .await;
    session.close().await.unwrap();
}

#[tokio::test]
async fn cancelling_the_first_close_waiter_or_dropping_the_store_stops_its_sessions() {
    for cancel_waiter in [true, false] {
        let directory = tempfile::tempdir().unwrap();
        let url = format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("local.db").display()
        );
        let store = AsterLocalStore::open(url, "local".into()).await.unwrap();
        let created = store
            .create_document("new".into(), "Notes".into())
            .await
            .unwrap();
        let session = store
            .open_document(created.identity.item_id.clone())
            .await
            .unwrap();
        ready(&session).await;
        let mut states = session.states();
        if cancel_waiter {
            let mut pending = Box::pin(store.close());
            assert!(futures::poll!(&mut pending).is_pending());
            drop(pending);
            assert!(
                matches!(store.open_document(created.identity.item_id).await,
                Err(AsterError::Failure { code, .. }) if code == "Closed")
            );
            until(&mut states, |state| state.phase == DocumentPhase::Closed).await;
            store.close().await.unwrap();
        } else {
            drop(store);
            until(&mut states, |state| state.phase == DocumentPhase::Closed).await;
        }
        assert!(states.next().await.is_none());
        session.close().await.unwrap();
    }
}
