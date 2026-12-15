//! Real SQLite, RouteSession and typed FFI contracts, with both peers disconnected.
#![cfg(feature = "native-services")]
#![cfg(not(target_arch = "wasm32"))]

use aster_ffi::{
    AsterDurableConversationActions, AsterError, AsterLibrary, ChatOutboxDelivery, ChatOutboxEntry,
    ChatPayloadAvailability,
};
use futures::StreamExt;
use std::{path::Path, time::Duration};

const WAIT: Duration = Duration::from_secs(15);
const WORKSPACE: &str = "s16-mobile-ffi";

fn configuration(root: &Path) -> String {
    let path = root.join("connection.json");
    std::fs::write(
        &path,
        serde_json::to_vec(&serde_json::json!({
            "workspace_id": WORKSPACE,
            "lan": {"node_id": "offline-mac", "origin": "http://127.0.0.1:9",
                "trusted_cert_pem": "", "bearer_token": "a".repeat(32), "ssh_loopback": true},
            "cloud": {"node_id": "offline-cloud", "origin": "http://127.0.0.1:9",
                "trusted_cert_pem": "", "bearer_token": "b".repeat(32), "ssh_loopback": true},
        }))
        .unwrap(),
    )
    .unwrap();
    path.to_str().unwrap().into()
}

async fn prepared(actions: &AsterDurableConversationActions, id: &str) -> ChatOutboxEntry {
    tokio::time::timeout(WAIT, async {
        let mut states = actions.watch();
        while let Some(state) = states.next().await {
            let state = state.unwrap();
            assert!(state.failure.is_none() && !state.closed);
            let entry = actions.query(id.into()).await.unwrap().unwrap();
            if entry.payload == ChatPayloadAvailability::Retained {
                return entry;
            }
        }
        panic!("command observation ended before local preparation finished");
    })
    .await
    .expect("local preparation did not finish")
}

fn assert_closed<T>(result: Result<T, AsterError>) {
    let Err(AsterError::Failure { code, error_id, .. }) = result else {
        panic!("the closed view accepted a new operation");
    };
    assert_eq!(code, "Closed");
    assert_eq!(error_id.len(), 36);
}

fn assert_local(entry: &ChatOutboxEntry) {
    assert_eq!(entry.workspace_id, WORKSPACE);
    assert_eq!(entry.execution_node_id, "offline-mac");
    assert_eq!(entry.delivery, ChatOutboxDelivery::Pending);
    assert!(entry.owner.is_none());
    assert!(entry.relay.is_none());
    assert!(entry.withdrawal.is_none());
}

#[tokio::test]
async fn offline_preparing_is_durable_and_reopens_without_inventing_remote_receipts() {
    let root = tempfile::tempdir().unwrap();
    let database = format!(
        "sqlite://{}?mode=rwc",
        root.path().join("mobile.db").display()
    );
    let config = configuration(root.path());
    let library = AsterLibrary::open_mobile(database.clone(), WORKSPACE.into(), config.clone())
        .await
        .unwrap();
    let conversations = library.conversations().unwrap();
    let actions = conversations.durable_commands().await.unwrap();
    assert!(actions.snapshot().live.is_none());
    assert_eq!(actions.snapshot().route.target_node_id, "offline-mac");
    assert!(matches!(conversations.commands("offline-mac".into()).await,
        Err(AsterError::Failure { code, .. }) if code == "FailedPrecondition"));

    let preparing = actions
        .create_task(
            "create-offline".into(),
            "Offline".into(),
            "project".into(),
            None,
        )
        .await
        .unwrap();
    assert_eq!(preparing.payload, ChatPayloadAvailability::Preparing);
    assert!(preparing.digest.is_none());
    assert!(preparing.conversation_id.is_none());
    assert!(preparing.sequence > 0);
    assert_local(&preparing);
    let original = prepared(&actions, "create-offline").await;
    assert!(original.digest.is_some());
    assert!(original.conversation_id.is_some());
    assert_local(&original);
    let duplicate = actions
        .create_task(
            "create-offline".into(),
            "Offline".into(),
            "project".into(),
            None,
        )
        .await
        .unwrap();
    assert_eq!(duplicate.digest, original.digest);
    assert_eq!(duplicate.sequence, original.sequence);
    assert!(
        actions
            .create_task(
                "create-offline".into(),
                "Changed".into(),
                "project".into(),
                None
            )
            .await
            .is_err()
    );

    let input = actions
        .send(
            "send-offline".into(),
            original.conversation_id.clone().unwrap(),
            None,
            "Durable local input".into(),
            vec![],
        )
        .await
        .unwrap();
    assert_eq!(input.payload, ChatPayloadAvailability::Preparing);
    assert_eq!(input.conversation_id, original.conversation_id);
    assert!(input.digest.is_none());
    assert_local(&input);
    let input = prepared(&actions, "send-offline").await;
    let page = actions.page(0, 1).await.unwrap();
    assert_eq!(page.entries.len(), 1);
    assert_eq!(page.through, original.sequence);
    assert!(page.has_more);
    let page = actions.page(page.through, 1).await.unwrap();
    assert_eq!(page.entries[0].command_id, "send-offline");
    assert_eq!(page.through, input.sequence);
    assert!(!page.has_more);

    let withdrawn = actions.withdraw("send-offline".into()).await.unwrap();
    assert!(withdrawn.withdraw_requested);
    assert!(withdrawn.withdrawal.is_none());
    assert!(withdrawn.owner.is_none());
    assert!(withdrawn.relay.is_none());
    library.close().await.unwrap();
    library.close().await.unwrap();
    assert!(actions.snapshot().closed);
    assert!(actions.snapshot().live.is_none());
    assert_closed(library.conversations());
    assert_closed(actions.refresh());

    let reopened = AsterLibrary::open_mobile(database, WORKSPACE.into(), config)
        .await
        .unwrap();
    let view = reopened.conversations().unwrap();
    let actions = view.durable_commands().await.unwrap();
    let recovered = actions
        .query("create-offline".into())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(recovered.digest, original.digest);
    assert_eq!(recovered.conversation_id, original.conversation_id);
    assert_eq!(recovered.sequence, original.sequence);
    assert_local(&recovered);
    let recovered = actions.query("send-offline".into()).await.unwrap().unwrap();
    assert_eq!(recovered.digest, input.digest);
    assert!(recovered.withdraw_requested);
    assert!(recovered.withdrawal.is_none());
    assert!(recovered.owner.is_none());
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn borrowed_actions_and_conversation_views_close_only_their_observations() {
    let root = tempfile::tempdir().unwrap();
    let library = AsterLibrary::open_mobile(
        format!(
            "sqlite://{}?mode=rwc",
            root.path().join("mobile.db").display()
        ),
        WORKSPACE.into(),
        configuration(root.path()),
    )
    .await
    .unwrap();
    let first = library.conversations().unwrap();
    let sibling = library.conversations().unwrap();
    let actions = first.durable_commands().await.unwrap();
    let other = sibling.durable_commands().await.unwrap();
    let mut states = actions.watch();
    assert!(!states.next().await.unwrap().unwrap().closed);
    let (a, b) = tokio::join!(actions.close(), actions.close());
    a.unwrap();
    b.unwrap();
    assert_closed(actions.panel("offline-mac".into()));
    let closed = states.next().await.unwrap().unwrap();
    assert!(closed.closed && closed.live.is_none());
    assert!(states.next().await.is_none());
    let mut after_close = actions.watch();
    assert!(after_close.next().await.unwrap().unwrap().closed);
    assert!(after_close.next().await.is_none());
    assert_closed(
        actions
            .create_task("rejected".into(), "Closed".into(), "project".into(), None)
            .await,
    );
    assert!(other.query("rejected".into()).await.unwrap().is_none());

    let borrowed = first.durable_commands().await.unwrap();
    let mut view_states = borrowed.watch();
    assert!(!view_states.next().await.unwrap().unwrap().closed);
    first.close().await.unwrap();
    assert!(view_states.next().await.unwrap().unwrap().closed);
    assert!(view_states.next().await.is_none());
    assert_closed(borrowed.refresh());
    assert_closed(first.page(String::new(), 1).await);
    first.close().await.unwrap();
    assert!(!other.snapshot().closed);
    let persisted = other
        .create_task(
            "sibling".into(),
            "Still open".into(),
            "project".into(),
            None,
        )
        .await
        .unwrap();
    assert_local(&persisted);
    let mut dropped = other.watch();
    assert!(!dropped.next().await.unwrap().unwrap().closed);
    drop(other);
    assert!(dropped.next().await.unwrap().unwrap().closed);
    assert!(dropped.next().await.is_none());
    let surviving = sibling.durable_commands().await.unwrap();
    assert!(surviving.query("sibling".into()).await.unwrap().is_some());
    assert!(!surviving.snapshot().closed);
    library.close().await.unwrap();
}

#[tokio::test]
async fn panel_owns_admission_and_window_while_the_library_retains_accepted_work() {
    use aster_ffi::{ChatTurnTarget, LibraryProject};
    let root = tempfile::tempdir().unwrap();
    let database = format!(
        "sqlite://{}?mode=rwc",
        root.path().join("panel.db").display()
    );
    let config = configuration(root.path());
    let library = AsterLibrary::open_mobile(database.clone(), WORKSPACE.into(), config.clone())
        .await
        .unwrap();
    let view = library.conversations().unwrap();
    let actions = view.durable_commands().await.unwrap();
    assert!(actions.panel("foreign".into()).is_err());
    let panel = actions.panel("offline-mac".into()).unwrap();
    assert!(panel.can_bind("offline-mac".into()));
    assert!(!panel.can_bind("foreign".into()));
    assert!(std::sync::Arc::ptr_eq(
        &panel,
        &actions.panel("offline-mac".into()).unwrap()
    ));
    assert!(matches!(
        actions.panel("foreign".into()),
        Err(aster_ffi::AsterError::Failure { code, .. }) if code == "PermissionDenied"
    ));
    assert!(!panel.current().has_owner_page);
    let mut states = panel.states();
    let project = LibraryProject {
        execution_node_id: "offline-mac".into(),
        project_id: "test".into(),
        title: "Test".into(),
        item_id: "project".into(),
    };
    assert!(panel.current().can_prepare);
    let target = ChatTurnTarget {
        generation: "019b76da-a800-70f5-b938-05b58fc0f72c".into(),
        thread_id: "retired".into(),
        turn_id: "retired".into(),
    };
    assert!(!panel.interrupt("unavailable".into(), target).unwrap());
    assert!(
        panel
            .create_task(project.clone(), "Test".into(), None)
            .unwrap()
    );
    assert!(
        !panel
            .create_task(project.clone(), "Duplicate".into(), None)
            .unwrap()
    );
    let row = tokio::time::timeout(WAIT, async {
        while let Some(Ok(value)) = states.next().await {
            if !value.busy
                && let Some(row) = value.outbox.first().filter(|v| v.digest.is_some())
            {
                assert_eq!(value.outbox.len(), 1);
                return row.clone();
            }
        }
        panic!("the command panel ended before preparation");
    })
    .await
    .unwrap();
    let window = view.window().unwrap();
    let mut visible = window.states();
    window.select(row.conversation_id.clone());
    let chat = tokio::time::timeout(WAIT, async {
        while let Some(Ok(value)) = visible.next().await {
            if let Some(chat) = value.selected {
                return chat;
            }
        }
        panic!("the selected conversation never appeared");
    })
    .await
    .unwrap();
    assert!(
        !panel
            .send(chat.clone(), "unbound input".into(), None, "unbound".into())
            .unwrap()
    );
    panel.select(Some("retired".into()));
    assert!(
        !panel
            .send(chat.clone(), "stale input".into(), None, "old".into())
            .unwrap()
    );
    panel.select(Some(chat.item_id.clone()));
    assert!(
        panel
            .send(chat.clone(), "accepted input".into(), None, "draft".into())
            .unwrap()
    );
    drop(actions);
    view.close().await.unwrap();
    assert!(panel.current().closed);
    assert!(states.next().await.unwrap().unwrap().closed);
    assert!(states.next().await.is_none());
    assert!(visible.next().await.unwrap().unwrap().closed);
    assert!(visible.next().await.is_none());
    assert_closed(panel.create_task(project, "closed".into(), None));
    assert!(!panel.can_bind("offline-mac".into()));
    assert!(panel.current().outbox.is_empty());
    let sibling = library.conversations().unwrap();
    let durable = sibling.durable_commands().await.unwrap();
    let page = durable.page(0, 64).await.unwrap();
    assert_eq!(page.entries.len(), 2);
    assert_eq!(page.entries[0].command_id, row.command_id);
    let sent = prepared(&durable, &page.entries[1].command_id).await;
    assert_eq!(sent.conversation_id, row.conversation_id);
    sibling.close().await.unwrap();
    library.close().await.unwrap();
    let library = AsterLibrary::open_mobile(database, WORKSPACE.into(), config)
        .await
        .unwrap();
    let view = library.conversations().unwrap();
    let actions = view.durable_commands().await.unwrap();
    let restored = actions
        .query(sent.command_id.clone())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(restored.digest, sent.digest);
    assert_eq!(
        view.turns(chat.item_id, String::new(), 64)
            .await
            .unwrap()
            .entries
            .len(),
        1
    );
    view.close().await.unwrap();
    library.close().await.unwrap();
}

#[tokio::test]
async fn panel_reopens_with_the_original_unconfirmed_command_until_explicitly_resolved() {
    use aster_ffi::{AsterCommandPanel, LibraryProject};

    async fn unconfirmed(panel: &AsterCommandPanel) -> String {
        tokio::time::timeout(WAIT, async {
            let mut states = panel.states();
            while let Some(Ok(state)) = states.next().await {
                if !state.busy
                    && let Some(id) = state.unconfirmed
                {
                    assert!(!state.can_prepare);
                    return id;
                }
            }
            panic!("panel ended without the original identity");
        })
        .await
        .unwrap()
    }

    let root = tempfile::tempdir().unwrap();
    let library = AsterLibrary::open_mobile(
        format!(
            "sqlite://{}?mode=rwc",
            root.path().join("panel.db").display()
        ),
        WORKSPACE.into(),
        configuration(root.path()),
    )
    .await
    .unwrap();
    let view = library.conversations().unwrap();
    let actions = view.durable_commands().await.unwrap();
    let panel = actions.panel("offline-mac".into()).unwrap();
    let sibling = library.conversations().unwrap();
    let sibling_actions = sibling.durable_commands().await.unwrap();
    let other = sibling_actions.panel("offline-mac".into()).unwrap();
    assert!(other.current().can_prepare);
    let mut project = LibraryProject {
        execution_node_id: "offline-mac".into(),
        project_id: String::new(),
        title: "Invalid".into(),
        item_id: "project".into(),
    };
    assert!(
        panel
            .create_task(project.clone(), "Invalid".into(), None)
            .unwrap()
    );
    let original = unconfirmed(&panel).await;
    assert_eq!(unconfirmed(&other).await, original);
    actions.close().await.unwrap();
    assert!(panel.current().closed);
    assert!(panel.current().unconfirmed.is_none());

    let reopened = view.durable_commands().await.unwrap();
    assert!(matches!(
        reopened.panel("other-node".into()),
        Err(AsterError::Failure { code, .. }) if code == "PermissionDenied"
    ));
    let panel = reopened.panel("offline-mac".into()).unwrap();
    assert_eq!(panel.current().unconfirmed.as_ref(), Some(&original));
    assert!(!panel.current().can_prepare);
    project.project_id = "valid".into();
    assert!(
        !panel
            .create_task(project, "Replacement".into(), None)
            .unwrap()
    );
    assert!(!panel.check_original("different".into()).unwrap());
    assert!(panel.check_original(original.clone()).unwrap());
    assert_eq!(unconfirmed(&panel).await, original);
    assert!(reopened.page(0, 64).await.unwrap().entries.is_empty());
    view.close().await.unwrap();
    let new_view = library.conversations().unwrap();
    let actions = new_view.durable_commands().await.unwrap();
    let panel = actions.panel("offline-mac".into()).unwrap();
    assert_eq!(panel.current().unconfirmed, Some(original));
    panel.dismiss_notice();
    actions.close().await.unwrap();
    tokio::time::timeout(WAIT, async {
        let mut states = other.states();
        while !states.next().await.unwrap().unwrap().can_prepare {}
    })
    .await
    .unwrap();
    let next = new_view.durable_commands().await.unwrap();
    assert!(
        next.panel("offline-mac".into())
            .unwrap()
            .current()
            .can_prepare
    );
    library.close().await.unwrap();
}
