use super::*;
use aster_ui::{TurnReader, TurnViewState};

struct NavigationFixture {
    _temp: tempfile::TempDir,
    owner: Arc<Owner>,
    client: Client,
    repo: Conversations,
    ui: Arc<ConversationUi>,
    reader: Arc<TurnReader>,
    item: String,
    source: SourceTurn,
}

impl NavigationFixture {
    async fn open(limit: u32) -> Self {
        let temp = tempfile::tempdir().unwrap();
        let owner = owner(&temp, "entry-navigation.db").await;
        let client = Client::direct(owner.clone());
        let repo = Conversations::for_owner(owner.clone(), WORKSPACE.into()).unwrap();
        let conversation = repo
            .create_conversation(
                "navigation",
                "Entry navigation".into(),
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
            thread_id: "navigation-thread".into(),
            turn_id: "navigation-turn".into(),
        };
        let assistant = repo
            .begin_assistant(
                &conversation.item_id,
                input.turn.snapshot.record.key.item_id,
                source.clone(),
            )
            .await
            .unwrap();
        let item = assistant.snapshot.record.key.item_id;
        repo.publish_events(
            &item,
            &[SourceEvent {
                event_id: "initial".into(),
                sequence: 1,
                source: source.clone(),
                changes: (0..4)
                    .map(|index| TurnChange::UpsertEntry {
                        entry: entry(index),
                    })
                    .collect(),
            }],
        )
        .await
        .unwrap();
        let ui = ConversationUi::new(client.clone(), WORKSPACE.into()).unwrap();
        let reader = ui.open_turn(item.clone(), false, limit).await.unwrap();
        next(&reader, |state| {
            matches!(state.content, BodyContent::Page { .. })
        })
        .await;
        Self {
            _temp: temp,
            owner,
            client,
            repo,
            ui,
            reader,
            item,
            source,
        }
    }

    async fn publish(&self, sequence: u64, changes: Vec<TurnChange>) {
        self.repo
            .publish_events(
                &self.item,
                &[SourceEvent {
                    event_id: format!("event-{sequence}"),
                    sequence,
                    source: self.source.clone(),
                    changes,
                }],
            )
            .await
            .unwrap();
    }

    async fn close(self) {
        self.reader.close().await.unwrap();
        self.ui.close().await.unwrap();
        self.client.close().await;
        self.owner.close().await.unwrap();
    }
}

fn entry(index: usize) -> Entry {
    Entry {
        entry_id: format!("entry-{index}"),
        source_item_id: None,
        role: EntryRole::Assistant,
        tool_call_id: None,
        status: TurnStatus::Running,
        blocks: vec![Block {
            block_id: format!("text-{index}"),
            content: BlockContent::Text {
                text: format!("chunk-{index}"),
            },
        }],
    }
}

fn entries(state: &TurnViewState) -> &[Entry] {
    let BodyContent::Page { entries, .. } = &state.content else {
        panic!("expected a complete turn page")
    };
    entries
}

fn ids(state: &TurnViewState) -> Vec<&str> {
    entries(state)
        .iter()
        .map(|entry| entry.entry_id.as_str())
        .collect()
}

fn assert_unchanged(reader: &TurnReader, before: &TurnViewState) {
    let after = reader.current();
    assert_eq!(
        after.sequence, before.sequence,
        "rejected navigation must not publish"
    );
    assert_eq!(after.phase, before.phase);
    assert_eq!(after.record, before.record);
    assert_eq!(after.body, before.body);
    assert_eq!(after.content, before.content);
    assert_eq!(after.error, before.error);
}

pub(super) async fn assert_anchor_error(reader: &TurnReader, anchor: &str, code: &str) {
    let before = reader.current();
    assert_eq!(
        reader
            .page_after_entry(anchor.into(), 1)
            .await
            .unwrap_err()
            .code,
        code
    );
    assert_unchanged(reader, &before);
}

#[tokio::test]
async fn entry_anchor_survives_confirmed_body_changes_without_skipping_entries() {
    let fixture = NavigationFixture::open(1).await;
    let first = fixture.reader.current();
    assert_eq!(ids(&first), ["entry-0"]);
    let anchor = entries(&first).last().unwrap().entry_id.clone();
    let BodyContent::Page {
        next: Some(cursor), ..
    } = &first.content
    else {
        panic!("expected a strict continuation from the displayed first page")
    };
    let cursor = cursor.clone();

    // The clicked anchor and strict cursor predate an acknowledged, observed body change.
    fixture
        .publish(
            2,
            vec![TurnChange::AppendText {
                entry_id: anchor.clone(),
                block_id: "text-0".into(),
                text: "🙂".into(),
            }],
        )
        .await;
    let changed = next(&fixture.reader, |state| {
        matches!(&state.content, BodyContent::Page { entries, .. }
            if entries[0].blocks[0].content == BlockContent::Text { text: "chunk-0🙂".into() })
    })
    .await;
    let stored = fixture.repo.read_turn(&fixture.item).await.unwrap();
    assert_ne!(cursor.version, stored.state.applied_version);
    assert_eq!(
        changed.body.as_ref().unwrap().applied_version,
        stored.state.applied_version
    );
    assert_eq!(
        fixture.reader.page(Some(cursor), 1).await.unwrap_err().code,
        "StaleCursor"
    );
    assert_unchanged(&fixture.reader, &changed);

    let successor = fixture
        .reader
        .page_after_entry(anchor.clone(), 1)
        .await
        .unwrap();
    assert_eq!(ids(&successor), ["entry-1"]);
    let repeated = fixture
        .reader
        .page_after_entry(anchor.clone(), 1)
        .await
        .unwrap();
    assert_eq!(repeated.content, successor.content);

    // A delta within the visible page and an append beyond it must not advance the window.
    fixture
        .publish(
            3,
            vec![
                TurnChange::AppendText {
                    entry_id: "entry-1".into(),
                    block_id: "text-1".into(),
                    text: " updated".into(),
                },
                TurnChange::UpsertEntry { entry: entry(4) },
            ],
        )
        .await;
    let updated = next(&fixture.reader, |state| {
        matches!(&state.content, BodyContent::Page { entries, .. }
            if entries[0].blocks[0].content == BlockContent::Text { text: "chunk-1 updated".into() })
    }).await;
    assert_eq!(ids(&updated), ["entry-1"]);
    let repeated = fixture.reader.page_after_entry(anchor, 1).await.unwrap();
    assert_eq!(repeated.content, updated.content);
    let next_page = fixture
        .reader
        .page_after_entry(entries(&updated).last().unwrap().entry_id.clone(), 1)
        .await
        .unwrap();
    assert_eq!(ids(&next_page), ["entry-2"]);
    let first_again = fixture.reader.page(None, 1).await.unwrap();
    assert_eq!(ids(&first_again), ["entry-0"]);
    fixture.close().await;
}

#[tokio::test]
async fn entry_anchor_errors_preserve_the_page_and_requested_window_size() {
    let fixture = NavigationFixture::open(2).await;
    let first = fixture.reader.current();
    assert_eq!(ids(&first), ["entry-0", "entry-1"]);
    assert_anchor_error(&fixture.reader, "missing-entry", "NotFound").await;
    assert_anchor_error(&fixture.reader, "entry-3", "OutOfRange").await;
    for limit in [0, aster_ui::MAX_PAGE + 1] {
        assert_eq!(
            fixture
                .reader
                .page_after_entry("entry-1".into(), limit)
                .await
                .unwrap_err()
                .code,
            "InvalidArgument"
        );
        assert_unchanged(&fixture.reader, &first);
    }
    fixture
        .publish(
            2,
            vec![TurnChange::AppendText {
                entry_id: "entry-0".into(),
                block_id: "text-0".into(),
                text: " retained".into(),
            }],
        )
        .await;
    let updated = next(&fixture.reader, |state| {
        matches!(&state.content, BodyContent::Page { entries, .. }
            if entries[0].blocks[0].content == BlockContent::Text { text: "chunk-0 retained".into() })
    }).await;
    assert_eq!(
        ids(&updated),
        ["entry-0", "entry-1"],
        "failed requests must retain the original page limit"
    );
    let last_anchor = entries(&updated).last().unwrap().entry_id.clone();
    let last_page = fixture
        .reader
        .page_after_entry(last_anchor.clone(), 2)
        .await
        .unwrap();
    assert_eq!(ids(&last_page), ["entry-2", "entry-3"]);
    assert!(matches!(
        &last_page.content,
        BodyContent::Page { next: None, .. }
    ));
    assert_anchor_error(&fixture.reader, "entry-3", "OutOfRange").await;
    assert_anchor_error(&fixture.reader, "missing-entry", "NotFound").await;
    let repeated = fixture
        .reader
        .page_after_entry(last_anchor, 2)
        .await
        .unwrap();
    assert_eq!(repeated.content, last_page.content);
    let bounded = fixture
        .reader
        .page_after_entry("entry-0".into(), aster_ui::MAX_PAGE)
        .await
        .unwrap();
    assert_eq!(ids(&bounded), ["entry-1", "entry-2", "entry-3"]);
    fixture.close().await;
}

#[tokio::test]
async fn entry_anchor_on_closed_reader_cannot_navigate_its_replacement() {
    let fixture = NavigationFixture::open(1).await;
    let captured = fixture.reader.current();
    let anchor = entries(&captured).last().unwrap().entry_id.clone();
    fixture.reader.close().await.unwrap();
    assert_eq!(fixture.reader.current().phase, UiPhase::Closed);
    let replacement = fixture
        .ui
        .open_turn(fixture.item.clone(), false, 1)
        .await
        .unwrap();
    let initial = next(&replacement, |state| {
        matches!(state.content, BodyContent::Page { .. })
    })
    .await;
    assert_eq!(ids(&initial), ["entry-0"]);
    assert_anchor_error(&fixture.reader, &anchor, "Closed").await;
    assert_unchanged(&replacement, &initial);
    let navigated = replacement.page_after_entry(anchor, 1).await.unwrap();
    assert_eq!(ids(&navigated), ["entry-1"]);
    fixture.ui.close().await.unwrap();
    assert_anchor_error(&replacement, "entry-1", "Closed").await;
    replacement.close().await.unwrap();
    fixture.close().await;
}
