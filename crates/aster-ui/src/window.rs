//! One bounded conversation window. The catalog, selection, entry anchor and
//! captured reader lifetime are resolved together, before any display subscribes.
use crate::{
    pages::{Pages, ReadOwner},
    *,
};
use aster_client::ProjectRef;
use aster_core::conversation::Conversation;
use futures::{
    StreamExt,
    stream::{self, BoxStream},
};
use rust_state::{Context, Feature, Input, Step, TaskId};
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use weft_core::CancellationToken;

const TURN_PAGE: u32 = 4;
const ENTRY_PAGE: u32 = 1;

#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct WindowState {
    pub conversations: Vec<Conversation>,
    pub next_conversation: Option<String>,
    pub selected: Option<Conversation>,
    pub project: Option<ProjectRef>,
    pub turns: Vec<TurnRow>,
    pub next_turn: Option<String>,
    pub bodies: BTreeMap<String, Arc<TurnViewState>>,
    pub window: u64,
    pub loading: bool,
    pub closed: bool,
    pub error: Option<UiError>,
    pub cleanup_error: Option<UiError>,
}

impl WindowState {
    pub fn execution_node(&self) -> Option<String> {
        self.selected
            .as_ref()
            .map(|chat| chat.execution_node_id.clone())
            .or_else(|| {
                self.project
                    .as_ref()
                    .map(|project| project.execution_node_id.clone())
            })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Default)]
enum Position {
    #[default]
    Latest,
    After(String),
}

#[derive(Clone, Debug, PartialEq, Eq, Default)]
struct Location {
    after: String,
    conversation: Option<String>,
    position: Position,
    window: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Intent {
    Refresh,
    NextConversations,
    Project(ProjectRef),
    Select(Option<String>),
    First,
    Next,
    Latest,
    Reload,
    Entry {
        window: u64,
        item: String,
        after: Option<String>,
    },
    Body(u64, Arc<TurnViewState>),
    Disconnected(UiError),
    Cleanup(UiError),
    Close,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Read {
    Load(Location),
    Entry {
        window: u64,
        item: String,
        after: Option<String>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Loaded {
    catalog: ConversationPage,
    selected: Option<Conversation>,
    turns: TurnPage,
    bodies: BTreeMap<String, Arc<TurnViewState>>,
}

#[derive(Clone, Debug, PartialEq, Eq, Default)]
struct Window {
    view: WindowState,
    location: Location,
    reading: Option<TaskId>,
}

impl Window {
    fn retire(&mut self) {
        self.location.window += 1;
        self.view.window = self.location.window;
        self.view.turns.clear();
        self.view.bodies.clear();
        self.view.next_turn = None;
        self.view.error = None;
    }
}

impl Feature for Window {
    const SCHEMA: &'static str = "aster/conversation-window/v2";
    type Intent = Intent;
    type Reply = (Read, Result<Option<Box<Loaded>>>);
    type ExpectedReply = Read;
    type Work = Read;
    type Fact = UiMetric;
    type Metric = UiMetric;
    type View = WindowState;

    fn expected(work: &Read) -> Read {
        work.clone()
    }

    fn accepts(&self, id: TaskId, expected: &Read, (read, result): &Self::Reply) -> bool {
        if self.reading != Some(id) || read != expected || self.view.closed {
            return false;
        }
        match read {
            Read::Load(location) => {
                location == &self.location
                    && match result {
                        Ok(Some(page)) => {
                            page.selected.as_ref().map(|chat| &chat.item_id)
                                == location.conversation.as_ref()
                                && page.turns.entries.len() == page.bodies.len()
                                && page.turns.entries.iter().all(|row| {
                                    let record = &row.summary.record;
                                    Some(&record.conversation_id) == location.conversation.as_ref()
                                        && row.body.key == record.key
                                        && page
                                            .bodies
                                            .get(&record.key.item_id)
                                            .is_some_and(|body| body.record == *record)
                                })
                        }
                        Ok(None) => false,
                        Err(_) => true,
                    }
            }
            Read::Entry { window, item, .. } => {
                *window == self.view.window
                    && self.view.bodies.contains_key(item)
                    && !matches!(result, Ok(Some(_)))
            }
        }
    }

    fn view(&self) -> WindowState {
        #[cfg(test)]
        crate::pages::contract::projected();
        let mut view = self.view.clone();
        if self.location.conversation.is_some() {
            // A pending conversation must never inherit the earlier create form.
            view.project = None;
        }
        view
    }
    fn metrics(
        &self,
        _: &Input<Intent, Self::Reply>,
        step: &Step<Read, UiMetric>,
    ) -> Vec<UiMetric> {
        step.facts.clone()
    }
    fn reduce(&mut self, input: &Input<Intent, Self::Reply>, cx: &mut Context<Read, UiMetric>) {
        if self.view.closed {
            return;
        }
        let intent = match input {
            Input::Receive {
                reply: (_, reply), ..
            } => {
                self.reading = None;
                self.view.loading = false;
                self.view.error = reply.as_ref().err().cloned();
                if let Ok(Some(page)) = reply {
                    self.view.conversations = page.catalog.entries.clone();
                    self.view.next_conversation = page.catalog.next_cursor.clone();
                    self.view.selected = page.selected.clone();
                    self.view.turns = page.turns.entries.clone();
                    self.view.next_turn = page.turns.next_cursor.clone();
                    self.view.bodies = page.bodies.clone();
                    cx.fact(UiMetric::ConversationPage);
                }
                return;
            }
            Input::Send(intent) => intent,
        };
        match intent {
            Intent::Refresh => {
                self.location.after.clear();
                if let Position::After(after) = &mut self.location.position {
                    after.clear();
                }
            }
            Intent::NextConversations => {
                let Some(after) = self
                    .view
                    .next_conversation
                    .clone()
                    .filter(|_| !self.view.loading)
                else {
                    return;
                };
                self.location.after = after;
            }
            Intent::Project(_) | Intent::Select(_) => {
                self.retire();
                self.view.selected = None;
                self.location.conversation = match intent {
                    Intent::Project(project) => {
                        self.view.project = Some(project.clone());
                        None
                    }
                    Intent::Select(id) => id.clone(),
                    _ => unreachable!(),
                };
                self.location.position = Position::Latest;
            }
            Intent::First | Intent::Next | Intent::Latest | Intent::Reload => {
                self.location.position = match intent {
                    Intent::First => Position::After(String::new()),
                    Intent::Next => {
                        let Some(after) =
                            self.view.next_turn.clone().filter(|_| !self.view.loading)
                        else {
                            return;
                        };
                        Position::After(after)
                    }
                    Intent::Latest => Position::Latest,
                    _ => self.location.position.clone(),
                };
                self.retire();
            }
            Intent::Entry {
                window,
                item,
                after,
            } => {
                if self.view.loading
                    || self.view.window != *window
                    || !self.view.bodies.contains_key(item)
                {
                    return;
                }
                self.view.loading = true;
                cx.run_latest(
                    &mut self.reading,
                    Read::Entry {
                        window: *window,
                        item: item.clone(),
                        after: after.clone(),
                    },
                );
                return;
            }
            Intent::Body(window, state) => {
                let key = &state.record.key.item_id;
                if self.view.window == *window
                    && self
                        .view
                        .selected
                        .as_ref()
                        .is_some_and(|c| c.item_id == state.record.conversation_id)
                    && self.view.bodies.get(key).is_some_and(|current| {
                        current.record == state.record && state.sequence > current.sequence
                    })
                {
                    self.view.bodies.insert(key.clone(), state.clone());
                }
                return;
            }
            Intent::Cleanup(error) => {
                self.view.cleanup_error.get_or_insert_with(|| error.clone());
                return;
            }
            Intent::Disconnected(error) => {
                self.view.error = Some(error.clone());
                return;
            }
            Intent::Close => {
                cx.cancel_slot(&mut self.reading);
                let cleanup_error = self.view.cleanup_error.take();
                self.view = WindowState {
                    closed: true,
                    cleanup_error,
                    ..WindowState::default()
                };
                self.location = Location::default();
                return;
            }
        }
        self.view.loading = true;
        cx.run_latest(&mut self.reading, Read::Load(self.location.clone()));
    }
}

pub struct ConversationWindow {
    pages: Arc<Pages<Window>>,
    done: crate::Completion,
}

impl ConversationWindow {
    pub fn open(ui: Arc<ConversationUi>, select_bodies: bool) -> Result<Self> {
        ui.ensure_open()?;
        let pages = Arc::new(Pages::new(Window::default(), ui.metrics.clone()));
        pages.send(Intent::Refresh);
        let stop = CancellationToken::new();
        let done = crate::Completion::spawn(
            stop.clone(),
            run(ui, select_bodies, pages.clone(), stop),
            crate::task_lost,
        );
        Ok(Self { pages, done })
    }
    pub fn states(&self) -> BoxStream<'static, WindowState> {
        self.pages.states(|v| v.closed)
    }
    pub fn current(&self) -> WindowState {
        self.pages.current()
    }
    pub fn select(&self, id: Option<String>) {
        self.pages.send(Intent::Select(id));
    }
    pub fn project(&self, project: ProjectRef) {
        self.pages.send(Intent::Project(project));
    }
    pub fn refresh(&self) {
        self.pages.send(Intent::Refresh);
    }
    pub fn next_conversations(&self) {
        self.pages.send(Intent::NextConversations);
    }
    pub fn first_turns(&self) {
        self.pages.send(Intent::First);
    }
    pub fn latest_turns(&self) {
        self.pages.send(Intent::Latest);
    }
    pub fn next_turns(&self) {
        self.pages.send(Intent::Next);
    }
    pub fn reload_bodies(&self) {
        self.pages.send(Intent::Reload);
    }
    pub fn entry(&self, window: u64, item: String, after: Option<String>) {
        self.pages.send(Intent::Entry {
            window,
            item,
            after,
        });
    }
    pub async fn close(&self) -> Result<()> {
        self.done.close().await
    }
}

impl Drop for ConversationWindow {
    fn drop(&mut self) {
        self.done.shutdown();
    }
}

async fn load(ui: &ConversationUi, location: &Location) -> Result<Loaded> {
    let catalog = ui.conversations(location.after.clone(), MAX_PAGE).await?;
    let mut turns = TurnPage {
        entries: vec![],
        next_cursor: None,
    };
    let mut selected = None;
    if let Some(id) = &location.conversation {
        selected = Some(ui.conversations.conversation(id).await.map_err(domain)?);
        match &location.position {
            Position::After(after) => {
                turns = ui.turns(id.clone(), after.clone(), TURN_PAGE).await?
            }
            Position::Latest => {
                // Use the opaque forward cursor without retaining preceding pages.
                let mut after = String::new();
                loop {
                    let page = ui.turns(id.clone(), after, MAX_PAGE).await?;
                    turns.entries.extend(page.entries);
                    turns
                        .entries
                        .drain(..turns.entries.len().saturating_sub(TURN_PAGE as usize));
                    let Some(next) = page.next_cursor else {
                        break;
                    };
                    after = next;
                }
            }
        }
    }
    Ok(Loaded {
        catalog,
        selected,
        turns,
        bodies: BTreeMap::new(),
    })
}

type Readers = BTreeMap<String, Arc<TurnReader>>;

async fn run(
    ui: Arc<ConversationUi>,
    select_bodies: bool,
    pages: Arc<Pages<Window>>,
    stop: CancellationToken,
) -> Result<()> {
    let mut readers = Readers::new();
    let mut owner = ReadOwner::default();
    let observe = async {
        loop {
            let mut changes = ui.changes();
            while let Some(value) = changes.next().await {
                match value {
                    Ok(_) => {
                        pages.send(Intent::Refresh);
                    }
                    Err(error) => {
                        pages.send(Intent::Disconnected(error));
                        break;
                    }
                }
            }
            drop(changes);
            weft_core::sleep(Duration::from_secs(1)).await;
        }
    };
    tokio::select! {
        biased;
        _ = stop.cancelled() => (),
        _ = ui.stop.cancelled() => (),
        _ = ui.parent.cancelled() => (),
        _ = observe => (),
        _ = drive(&ui, select_bodies, &pages, &mut readers, &mut owner) => (),
    }
    if let Err(error) = owner.finish().await {
        pages.send(Intent::Cleanup(error));
    }
    for reader in readers.into_values() {
        if let Err(error) = reader.close().await {
            pages.send(Intent::Cleanup(error));
        }
    }
    pages.send(Intent::Close);
    pages.current().cleanup_error.map_or(Ok(()), Err)
}

async fn drive(
    ui: &ConversationUi,
    select_bodies: bool,
    pages: &Pages<Window>,
    readers: &mut Readers,
    owner: &mut ReadOwner,
) {
    let mut reads = pages.reads();
    let mut window = 0;
    let mut bodies = stream::SelectAll::<BoxStream<'static, TurnViewState>>::new();
    loop {
        tokio::select! {
            biased;
            _ = reads.changed() => (),
            Some(state) = bodies.next(), if !bodies.is_empty() => {
                pages.send(Intent::Body(window, Arc::new(state)));
                continue;
            }
        }
        let Some((id, request)) = reads.borrow_and_update().clone() else {
            continue;
        };
        let complete = |result| pages.receive(id, (request.clone(), result));
        match &request {
            Read::Entry {
                window: captured,
                item,
                after,
            } => {
                let Some(reader) = readers.get(item).filter(|_| window == *captured) else {
                    complete(Err(UiError::closed()));
                    continue;
                };
                let result = match after {
                    Some(entry) => reader.page_after_entry(entry.clone(), ENTRY_PAGE).await,
                    None => reader.page(None, ENTRY_PAGE).await,
                };
                complete(result.map(|_| None));
            }
            Read::Load(location) => {
                if window != location.window {
                    bodies.clear();
                    // Retain ownership across cancellation so outer close can join every lease.
                    for reader in readers.values() {
                        if let Err(error) = reader.close().await {
                            pages.send(Intent::Cleanup(error));
                        }
                    }
                    readers.clear();
                    window = location.window;
                }
                let mut page = tokio::select! {
                    biased;
                    _ = reads.changed() => {reads.mark_changed(); continue;},
                    result = owner.run(load(ui, location)) => match result {
                        Ok(value) => value,
                        Err(error) => { complete(Err(error)); continue; },
                    },
                };
                bodies.clear();
                let old: Vec<_> = readers
                    .keys()
                    .filter(|key| {
                        !page
                            .turns
                            .entries
                            .iter()
                            .any(|row| &row.summary.record.key.item_id == *key)
                    })
                    .cloned()
                    .collect();
                for key in old {
                    if let Err(error) = readers[&key].close().await {
                        pages.send(Intent::Cleanup(error));
                    }
                    readers.remove(&key);
                }
                let mut error = None;
                for row in &page.turns.entries {
                    if !pages.active(id) {
                        break;
                    }
                    let item = row.summary.record.key.item_id.clone();
                    if !readers.contains_key(&item) {
                        match ui.open_turn(item.clone(), select_bodies, ENTRY_PAGE).await {
                            Ok(reader) => {
                                readers.insert(item.clone(), reader);
                            }
                            Err(failure) => {
                                error = Some(failure);
                                break;
                            }
                        }
                    }
                    page.bodies
                        .insert(item.clone(), Arc::new(readers[&item].current()));
                }
                bodies.extend(readers.values().map(|reader| reader.states()));
                complete(error.map_or_else(|| Ok(Some(Box::new(page))), Err));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_state::TestStore;
    use std::num::NonZeroUsize;

    #[test]
    fn switching_windows_retires_the_previous_read_before_accepting_another() {
        let tape = TestStore::record(
            Window::default(),
            WindowState::default(),
            NonZeroUsize::new(8).unwrap(),
            |s| {
                let first = s.send(Intent::Select(Some("one".into())), |e| {
                    let location = Location {
                        conversation: Some("one".into()),
                        window: 1,
                        ..Location::default()
                    };
                    let id = e.run(Read::Load(location.clone()));
                    e.state.location = location;
                    e.state.reading = Some(id);
                    e.state.view.window = 1;
                    e.state.view.loading = true;
                    e.view.window = 1;
                    e.view.loading = true;
                    id
                });
                let second = s.send(Intent::Select(Some("two".into())), |e| {
                    e.cancel(first);
                    let location = Location {
                        conversation: Some("two".into()),
                        window: 2,
                        ..Location::default()
                    };
                    let id = e.run(Read::Load(location.clone()));
                    e.state.location = location;
                    e.state.reading = Some(id);
                    e.state.view.window = 2;
                    e.view.window = 2;
                    id
                });
                let stale = Read::Load(Location {
                    conversation: Some("one".into()),
                    window: 1,
                    ..Location::default()
                });
                let current = Read::Load(Location {
                    conversation: Some("two".into()),
                    window: 2,
                    ..Location::default()
                });
                s.late(first, (stale.clone(), Err(UiError::closed())));
                s.invalid_reply(second, (stale, Err(UiError::closed())));
                s.invalid_reply(second, (current.clone(), Ok(None)));
                s.send(
                    Intent::Entry {
                        window: 1,
                        item: "old".into(),
                        after: None,
                    },
                    |_| {},
                );
                s.send(Intent::Close, |e| {
                    e.cancel(second);
                    *e.state = Window::default();
                    e.state.view.closed = true;
                    *e.view = WindowState {
                        closed: true,
                        ..WindowState::default()
                    };
                });
                s.late(second, (current, Err(UiError::closed())));
            },
        );
        assert!(tape.replay().unwrap().view.closed);
        assert_eq!(tape.metrics().count(), 0);
    }

    #[test]
    fn unchanged_loading_frame_still_replaces_and_delivers_the_read() {
        use futures::FutureExt;
        let pages = Pages::new(Window::default(), UiMetrics::new());
        let mut values = pages.states(|view| view.closed);
        let mut second = pages.states(|view| view.closed);
        assert_eq!(
            second.next().now_or_never(),
            Some(Some(WindowState::default()))
        );
        let mut reads = pages.reads();
        assert_eq!(
            values.next().now_or_never(),
            Some(Some(WindowState::default()))
        );
        pages.send(Intent::Refresh);
        assert!(values.next().now_or_never().unwrap().unwrap().loading);
        assert!(second.next().now_or_never().unwrap().unwrap().loading);
        let first = reads.borrow_and_update().clone().unwrap().0;
        pages.send(Intent::Refresh);
        assert!(values.next().now_or_never().is_none());
        assert!(reads.has_changed().unwrap());
        assert!(second.next().now_or_never().is_none());
        let (next, read) = reads.borrow_and_update().clone().unwrap();
        assert!(!pages.active(first) && pages.active(next));
        let page = Loaded {
            catalog: ConversationPage {
                entries: vec![],
                next_cursor: Some("more".into()),
            },
            selected: None,
            turns: TurnPage {
                entries: vec![],
                next_cursor: None,
            },
            bodies: BTreeMap::new(),
        };
        pages.receive(first, (read.clone(), Ok(Some(Box::new(page.clone())))));
        assert!(values.next().now_or_never().is_none());
        pages.receive(next, (read, Ok(Some(Box::new(page)))));
        let shown = values.next().now_or_never().unwrap().unwrap();
        assert_eq!(second.next().now_or_never(), Some(Some(shown.clone())));
        assert!(!shown.loading);
        assert_eq!(shown.next_conversation.as_deref(), Some("more"));
        pages.send(Intent::Close);
        assert!(values.next().now_or_never().unwrap().unwrap().closed);
    }

    #[test]
    fn two_readers_project_once_and_complete_the_replacement_conversation_read() {
        let shown = crate::pages::contract::two_readers(
            Window::default(),
            Intent::NextConversations,
            Intent::Refresh,
            |read| {
                assert_eq!(read, Read::Load(Location::default()));
                (
                    read,
                    Ok(Some(Box::new(Loaded {
                        catalog: ConversationPage {
                            entries: vec![],
                            next_cursor: Some("more".into()),
                        },
                        selected: None,
                        turns: TurnPage {
                            entries: vec![],
                            next_cursor: None,
                        },
                        bodies: BTreeMap::new(),
                    }))),
                )
            },
            |v| v.loading,
            UiMetric::ConversationPage,
        );
        assert_eq!(shown.next_conversation.as_deref(), Some("more"));
        assert!(shown.error.is_none() && shown.selected.is_none());
    }
}
