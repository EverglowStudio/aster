#![cfg(not(target_arch = "wasm32"))]
#[path = "support/entry_navigation.rs"]
mod entry_navigation;
#[path = "../../aster-core/tests/support/mod.rs"]
mod support;
use aster_core::conversation::*;
use aster_ui::{BodyContent, ConversationUi, UiPhase};
use futures::StreamExt;
use std::{sync::Arc, time::Duration};
use weft_core::{client::Client, items::*, service::Owner};

const WORKSPACE: &str = "conversation-ui";
const WAIT: Duration = Duration::from_secs(12);
async fn owner(temp: &tempfile::TempDir, name: &str) -> Arc<Owner> {
    Owner::open(&format!("sqlite:{}", temp.path().join(name).display()))
        .await
        .unwrap()
}
async fn next(
    reader: &aster_ui::TurnReader,
    predicate: impl Fn(&aster_ui::TurnViewState) -> bool,
) -> aster_ui::TurnViewState {
    tokio::time::timeout(WAIT, async {
        let mut stream = reader.states();
        while let Some(state) = stream.next().await {
            if predicate(&state) {
                return state;
            }
        }
        panic!("turn observation ended before the expected fact")
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn small_pages_filter_business_types_before_pagination_and_do_not_decode_bodies() {
    let temp = tempfile::tempdir().unwrap();
    let owner = owner(&temp, "pages.db").await;
    let client = Client::direct(owner.clone());
    let repo = Conversations::for_owner(owner.clone(), WORKSPACE.into()).unwrap();
    client
        .item_apply(ApplyItems {
            space: repo.space().clone(),
            command_id: "other-roots".into(),
            expected_version: None,
            mutations: (0..3)
                .map(|i| ItemMutation::Create {
                    temp_id: format!("other-{i}"),
                    kind: ItemContentKind::Metadata,
                    types: vec!["aster:project".into()],
                    title: format!("Other {i}"),
                    properties: Default::default(),
                    file: None,
                })
                .collect(),
        })
        .await
        .unwrap();
    let conversation = repo
        .create_conversation(
            "conversation",
            "Conversation".into(),
            "project".into(),
            owner.identity().into(),
        )
        .await
        .unwrap()
        .conversation;
    let input = repo
        .submit_input("user", &conversation.item_id, None, "hello".into())
        .await
        .unwrap();
    client
        .item_body_mutate(MutateItemBody {
            key: input.turn.snapshot.record.key.clone(),
            command_id: "unsupported-body".into(),
            expected_version: None,
            mutations: vec![ItemBodyMutation::MapSet {
                path: vec![],
                key: "unsupported-ui-proof".into(),
                value: ItemBodyValue::Bool(true),
            }],
        })
        .await
        .unwrap();
    assert!(
        repo.read_turn(&input.turn.snapshot.record.key.item_id)
            .await
            .is_err()
    );
    let ui = ConversationUi::new(client.clone(), WORKSPACE.into()).unwrap();
    let mut after = String::new();
    let mut found = vec![];
    let mut empty_continuations = 0;
    loop {
        let page = ui.conversations(after, 1).await.unwrap();
        if page.entries.is_empty() && page.next_cursor.is_some() {
            empty_continuations += 1;
        }
        found.extend(page.entries.into_iter().map(|v| v.item_id));
        match page.next_cursor {
            Some(next) => after = next,
            None => break,
        }
    }
    assert_eq!(found, vec![conversation.item_id.clone()]);
    assert_eq!(empty_continuations, 0);
    let page = ui
        .turns(conversation.item_id, String::new(), 1)
        .await
        .unwrap();
    assert_eq!(page.entries.len(), 1);
    assert_eq!(
        page.entries[0].summary.record.key,
        input.turn.snapshot.record.key
    );
    assert_eq!(
        page.entries[0].body.availability,
        ItemBodyAvailability::Ready
    );
    assert_eq!(
        ui.conversations(String::new(), 65).await.unwrap_err().code,
        "InvalidArgument"
    );
    ui.close().await.unwrap();
    assert!(
        client
            .item_get(GetItem {
                space: repo.space().clone(),
                item_id: input.turn.snapshot.record.key.item_id
            })
            .await
            .is_ok()
    );
    client.close().await;
    owner.close().await.unwrap();
}

#[tokio::test]
async fn late_input_body_and_ready_raw_prefix_stay_unavailable_or_preparing_in_the_view() {
    let temp = tempfile::tempdir().unwrap();
    let source = owner(&temp, "source.db").await;
    let destination = owner(&temp, "reader.db").await;
    let repo = Conversations::for_owner(source.clone(), WORKSPACE.into()).unwrap();
    let conversation = repo
        .create_conversation(
            "late",
            "Late body".into(),
            "project".into(),
            source.identity().into(),
        )
        .await
        .unwrap()
        .conversation;
    let text = "a".repeat(3 * 1024 * 1024);
    let input = repo
        .submit_input("large", &conversation.item_id, None, text.clone())
        .await
        .unwrap();
    support::sync_organization(
        &Client::direct(source.clone()),
        &Client::direct(destination.clone()),
        repo.space(),
    )
    .await;
    let client = Client::direct(destination.clone());
    let ui = ConversationUi::new(client.clone(), WORKSPACE.into()).unwrap();
    let rows = ui
        .turns(conversation.item_id.clone(), String::new(), 1)
        .await
        .unwrap();
    assert_eq!(
        rows.entries[0].body.availability,
        ItemBodyAvailability::NotLoaded
    );
    let reader = ui
        .open_turn(input.turn.snapshot.record.key.item_id.clone(), false, 1)
        .await
        .unwrap();
    eprintln!("late body: waiting for NotLoaded before local selection");
    next(&reader, |v| {
        matches!(
            v.content,
            BodyContent::Unavailable(ItemBodyAvailability::NotLoaded)
        )
    })
    .await;
    entry_navigation::assert_anchor_error(&reader, "unavailable-anchor", "Unavailable").await;
    reader.close().await.unwrap();
    entry_navigation::assert_anchor_error(&reader, "unavailable-anchor", "Closed").await;

    // Selection creates an uninitialized Store row before the new reader starts.
    let reader = ui
        .open_turn(input.turn.snapshot.record.key.item_id.clone(), true, 1)
        .await
        .unwrap();
    let selected = client
        .item_body_get(input.turn.snapshot.record.key.clone())
        .await
        .unwrap();
    assert_eq!(
        selected.state.availability,
        ItemBodyAvailability::AwaitingInitialization
    );
    assert!(selected.state.selected);
    assert!(selected.text.is_none() && selected.structured.is_none());
    eprintln!("late body: waiting for AwaitingInitialization after local selection");
    let awaiting = next(&reader, |v| {
        matches!(
            v.content,
            BodyContent::Unavailable(ItemBodyAvailability::AwaitingInitialization)
        )
    })
    .await;
    assert_eq!(awaiting.body.as_ref(), Some(&selected.state));
    entry_navigation::assert_anchor_error(&reader, "unavailable-anchor", "Unavailable").await;
    let page = source
        .item_body_page(PageItemBody {
            key: input.turn.snapshot.record.key.clone(),
            after: 0,
            limit: 32,
        })
        .await
        .unwrap();
    assert!(page.entries.len() > 1);
    for (index, entry) in page.entries.into_iter().enumerate() {
        destination
            .item_body_import_many(ImportItemBody {
                key: entry.key.clone(),
                entries: vec![ItemBodyImport {
                    key: entry.key,
                    schema_version: entry.schema_version,
                    batch_id: entry.batch_id,
                    bytes: entry.bytes,
                }],
            })
            .await
            .unwrap();
        if index == 0 {
            eprintln!("late body: waiting for Preparing after the first raw batch");
            let state = next(&reader, |v| v.content == BodyContent::Preparing).await;
            entry_navigation::assert_anchor_error(
                &reader,
                "preparing-anchor",
                "FailedPrecondition",
            )
            .await;
            assert_eq!(
                state.body.unwrap().availability,
                ItemBodyAvailability::Ready
            );
        }
    }
    eprintln!("late body: waiting for Completed after importing the raw page");
    let ready = next(&reader, |v| {
        matches!(
            &v.content,
            BodyContent::Page {
                status: TurnStatus::Completed,
                ..
            }
        )
    })
    .await;
    let BodyContent::Page { entries, .. } = ready.content else {
        unreachable!()
    };
    assert_eq!(entries[0].blocks[0].content, BlockContent::Text { text });
    reader.close().await.unwrap();
    assert!(
        client
            .item_body_state(input.turn.snapshot.record.key.clone())
            .await
            .unwrap()
            .selected
    );
    ui.close().await.unwrap();
    client.close().await;
    destination.close().await.unwrap();
    source.close().await.unwrap();
}

#[tokio::test]
async fn versioned_entry_pages_share_observation_and_release_all_active_leases_on_close() {
    let temp = tempfile::tempdir().unwrap();
    let owner = owner(&temp, "streams.db").await;
    let client = Client::direct(owner.clone());
    let repo = Conversations::for_owner(owner.clone(), WORKSPACE.into()).unwrap();
    let conversation = repo
        .create_conversation(
            "conversation",
            "Stream".into(),
            "project".into(),
            owner.identity().into(),
        )
        .await
        .unwrap()
        .conversation;
    let input = repo
        .submit_input("input", &conversation.item_id, None, "question".into())
        .await
        .unwrap();
    let source = SourceTurn {
        thread_id: "thread".into(),
        turn_id: "turn".into(),
    };
    let assistant = repo
        .begin_assistant(
            &conversation.item_id,
            input.turn.snapshot.record.key.item_id,
            source.clone(),
        )
        .await
        .unwrap();
    let entry = |i| Entry {
        entry_id: format!("entry-{i}"),
        source_item_id: None,
        role: EntryRole::Assistant,
        tool_call_id: None,
        status: TurnStatus::Running,
        blocks: vec![Block {
            block_id: format!("text-{i}"),
            content: BlockContent::Text {
                text: format!("chunk-{i}"),
            },
        }],
    };
    repo.publish_events(
        &assistant.snapshot.record.key.item_id,
        &[SourceEvent {
            event_id: "first".into(),
            sequence: 1,
            source: source.clone(),
            changes: (0..3)
                .map(|i| TurnChange::UpsertEntry { entry: entry(i) })
                .collect(),
        }],
    )
    .await
    .unwrap();
    let ui = ConversationUi::new(client.clone(), WORKSPACE.into()).unwrap();
    let reader = ui
        .open_turn(assistant.snapshot.record.key.item_id.clone(), false, 1)
        .await
        .unwrap();
    let mut first = reader.states();
    let mut second = reader.states();
    let state = next(&reader, |v| matches!(v.content, BodyContent::Page { .. })).await;
    let BodyContent::Page {
        entries,
        next: Some(cursor),
        ..
    } = state.content
    else {
        panic!("missing first page")
    };
    assert_eq!(entries[0].entry_id, "entry-0");
    assert!(ui.metrics.drain().events.is_empty());
    ui.metrics.set_enabled(true);
    let page = reader.page(Some(cursor.clone()), 1).await.unwrap();
    let BodyContent::Page { entries, .. } = page.content else {
        unreachable!()
    };
    assert_eq!(entries[0].entry_id, "entry-1");
    repo.publish_events(
        &assistant.snapshot.record.key.item_id,
        &[SourceEvent {
            event_id: "delta".into(),
            sequence: 2,
            source,
            changes: vec![TurnChange::AppendText {
                entry_id: "entry-1".into(),
                block_id: "text-1".into(),
                text: "🙂".into(),
            }],
        }],
    )
    .await
    .unwrap();
    next(&reader, |v| matches!(&v.content, BodyContent::Page { entries, .. } if entries[0].blocks[0].content == BlockContent::Text { text: "chunk-1🙂".into() })).await;
    assert_eq!(
        reader.page(Some(cursor), 1).await.unwrap_err().code,
        "StaleCursor"
    );
    assert_eq!(reader.current().record.key, assistant.snapshot.record.key);
    assert_eq!(
        first.next().await.unwrap().sequence,
        second.next().await.unwrap().sequence
    );
    // A rejected cursor and two observers add nothing to the single live metric.
    assert_eq!(ui.metrics.drain().events, [aster_ui::UiMetric::TurnPage]);
    drop(first);
    for _ in 0..67 {
        reader.page(None, 1).await.unwrap();
    }
    let batch = ui.metrics.drain();
    assert_eq!(batch.events, vec![aster_ui::UiMetric::TurnPage; 64]);
    assert_eq!(batch.dropped, 3);
    assert!(ui.metrics.drain().events.is_empty());
    reader.page(None, 1).await.unwrap();
    ui.metrics.set_enabled(false);
    reader.page(None, 1).await.unwrap();
    assert!(ui.metrics.drain().events.is_empty());
    ui.metrics.set_enabled(true);
    reader.page(None, 1).await.unwrap();
    let mut readers = vec![reader.clone()];
    for _ in 1..aster_ui::MAX_OPEN_TURNS {
        readers.push(
            ui.open_turn(assistant.snapshot.record.key.item_id.clone(), false, 1)
                .await
                .unwrap(),
        );
    }
    assert!(
        ui.open_turn(assistant.snapshot.record.key.item_id.clone(), false, 1)
            .await
            .is_err()
    );
    let activity_window: Vec<_> = (0..128)
        .map(|index| ItemBodyKey {
            space: repo.space().clone(),
            item_id: format!("00000000-0000-4000-8000-{index:012x}"),
        })
        .collect();
    // The shared reader observation holds real Weft activity, even with two UI streams.
    assert!(owner.item_body_activity(activity_window.clone()).is_err());
    ui.close().await.unwrap();
    assert!(ui.metrics.drain().events.is_empty());
    let entire_window = owner.item_body_activity(activity_window).unwrap();
    drop(entire_window);
    assert_eq!(reader.current().phase, UiPhase::Closed);
    assert!(matches!(second.next().await, Some(v) if v.phase == UiPhase::Closed));
    assert!(second.next().await.is_none());
    assert!(reader.page(None, 1).await.is_err());
    // The view borrowed the platform owner and did not cancel its independent clients.
    assert!(
        client
            .item_body_get(assistant.snapshot.record.key)
            .await
            .is_ok()
    );
    for reader in readers {
        reader.close().await.unwrap();
    }
    client.close().await;
    owner.close().await.unwrap();
}

async fn window_page(window: &aster_ui::ConversationWindow, count: usize) -> aster_ui::WindowState {
    tokio::time::timeout(WAIT, async {
        let mut states = window.states();
        while let Some(state) = states.next().await {
            assert!(state.error.is_none(), "{:?}", state.error);
            if !state.loading
                && state.bodies.len() == count
                && state
                    .bodies
                    .values()
                    .all(|v| matches!(v.content, BodyContent::Page { .. }))
            {
                return state;
            }
        }
        panic!("window closed before body observations became ready")
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn window_moves_between_bounded_pages_and_retires_anchors_and_leases() {
    let temp = tempfile::tempdir().unwrap();
    let owner = owner(&temp, "window.db").await;
    let client = Client::direct(owner.clone());
    let repo = Conversations::for_owner(owner.clone(), WORKSPACE.into()).unwrap();
    let chat = repo
        .create_conversation(
            "create",
            "Window".into(),
            "project".into(),
            owner.identity().into(),
        )
        .await
        .unwrap()
        .conversation;
    for index in 0..6 {
        repo.submit_input(
            &format!("input-{index}"),
            &chat.item_id,
            None,
            format!("message-{index}"),
        )
        .await
        .unwrap();
    }
    let ui = ConversationUi::new(client.clone(), WORKSPACE.into()).unwrap();
    let rows = ui
        .turns(chat.item_id.clone(), String::new(), 64)
        .await
        .unwrap()
        .entries;
    let window = aster_ui::ConversationWindow::open(ui.clone(), false).unwrap();
    window.select(Some(chat.item_id.clone()));
    let tail = window_page(&window, 4).await;
    assert_eq!(tail.turns, rows[2..]);
    assert!(tail.next_turn.is_none());
    let item = tail
        .turns
        .last()
        .unwrap()
        .summary
        .record
        .key
        .item_id
        .clone();
    window.first_turns();
    let first = window_page(&window, 4).await;
    assert_eq!(first.turns, rows[..4]);
    window.next_turns();
    assert_eq!(window_page(&window, 2).await.turns, rows[4..]);
    window.latest_turns();
    window.reload_bodies();
    window.select(None);
    window.select(Some(chat.item_id.clone()));
    let replacement = window_page(&window, 4).await;
    assert!(replacement.window > tail.window);
    window.entry(tail.window, item.clone(), Some("missing".into()));
    assert_eq!(window.current(), replacement);
    window.entry(replacement.window, item, Some("missing".into()));
    let mut states = window.states();
    let failure = tokio::time::timeout(WAIT, async {
        while let Some(state) = states.next().await {
            if let Some(error) = state.error {
                return error;
            }
        }
        panic!("entry failure missing")
    })
    .await
    .unwrap();
    assert_eq!(failure.code, "NotFound");
    window.close().await.unwrap();
    assert!(states.next().await.unwrap().closed);
    assert!(states.next().await.is_none());
    let all: Vec<_> = (0..128)
        .map(|index| ItemBodyKey {
            space: repo.space().clone(),
            item_id: format!("00000000-0000-4000-8000-{index:012x}"),
        })
        .collect();
    drop(owner.item_body_activity(all).unwrap());
    let reopened = aster_ui::ConversationWindow::open(ui.clone(), false).unwrap();
    reopened.select(Some(chat.item_id));
    assert_eq!(window_page(&reopened, 4).await.turns, tail.turns);
    ui.close().await.unwrap();
    reopened.close().await.unwrap();
    client.close().await;
    owner.close().await.unwrap();
}
