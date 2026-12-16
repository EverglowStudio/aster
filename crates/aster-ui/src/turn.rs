use crate::{ConversationUi, Result, UiError, UiMetric, UiMetrics, UiPhase, domain, types::*};
use aster_core::conversation::{
    EntryCursor, TurnContent, TurnProjection, TurnRecord, project_body,
};
use futures::{StreamExt, stream::BoxStream};
use rust_state::{Context, Feature, Input, Step, Store};
use std::{sync::Arc, time::Duration};
use tokio::sync::{OwnedSemaphorePermit, mpsc, oneshot, watch};
use weft_core::{
    CancellationToken,
    client::Client,
    items::{ItemBodySnapshot, SelectItemBody},
};

#[derive(Clone, Debug, PartialEq, Eq)]
enum PageTarget {
    Cursor(Option<EntryCursor>),
    AfterEntry(String),
}

struct PageRequest {
    target: PageTarget,
    limit: u32,
    reply: oneshot::Sender<Result<TurnViewState>>,
}

/// One active body lease and one current page, shared by coalescing subscribers.
pub struct TurnReader {
    state: watch::Receiver<TurnViewState>,
    pages: mpsc::Sender<PageRequest>,
    stop: CancellationToken,
    done: crate::Completion,
}

impl TurnReader {
    pub(crate) async fn open(
        owner: &ConversationUi,
        record: TurnRecord,
        select_body: bool,
        limit: u32,
        permit: OwnedSemaphorePermit,
    ) -> Result<Arc<Self>> {
        let client = &owner.client;
        if select_body {
            client
                .item_body_select(SelectItemBody {
                    key: record.key.clone(),
                    selected: true,
                })
                .await?;
        }
        let client = client.independent();
        let state = TurnViewState {
            sequence: 1,
            phase: UiPhase::Connecting,
            record,
            body: None,
            content: BodyContent::Loading,
            error: None,
        };
        let (publish, state_rx) = watch::channel(state.clone());
        let (pages_tx, pages) = mpsc::channel(MAX_UI_OPERATIONS);
        let stop = CancellationToken::new();
        let done = crate::Completion::spawn(
            stop.clone(),
            Actor {
                client,
                daemon: owner.daemon.clone(),
                rules: Store::new(Turn {
                    state,
                    content: None,
                    start: 0,
                    limit,
                }),
                metrics: owner.metrics.clone(),
                publish,
                pages,
                stop: stop.clone(),
                view_stop: owner.stop.clone(),
                parent: owner.parent.clone(),
                _permit: permit,
            }
            .run(),
            crate::task_lost,
        );
        Ok(Arc::new(Self {
            state: state_rx,
            pages: pages_tx,
            stop,
            done,
        }))
    }
    pub fn states(&self) -> BoxStream<'static, TurnViewState> {
        let mut state = self.state.clone();
        Box::pin(async_stream::stream! {
            loop {
                let value = state.borrow_and_update().clone();
                let closed = value.phase == UiPhase::Closed;
                yield value;
                if closed || state.changed().await.is_err() { break; }
            }
        })
    }
    pub fn current(&self) -> TurnViewState {
        self.state.borrow().clone()
    }
    /// Cursors bind the exact body version. A stale request leaves the visible page unchanged.
    pub async fn page(&self, cursor: Option<EntryCursor>, limit: u32) -> Result<TurnViewState> {
        self.request_page(PageTarget::Cursor(cursor), limit).await
    }
    /// Finds the displayed page's last entry in this reader's current complete projection.
    /// Missing anchors and anchors without a successor leave the visible page unchanged.
    pub async fn page_after_entry(&self, entry_id: String, limit: u32) -> Result<TurnViewState> {
        self.request_page(PageTarget::AfterEntry(entry_id), limit)
            .await
    }
    async fn request_page(&self, target: PageTarget, limit: u32) -> Result<TurnViewState> {
        page_limit(limit)?;
        if self.stop.is_cancelled() {
            return Err(UiError::closed());
        }
        let (reply, receive) = oneshot::channel();
        self.pages
            .try_send(PageRequest {
                target,
                limit,
                reply,
            })
            .map_err(|error| match error {
                mpsc::error::TrySendError::Full(_) => {
                    UiError::new("ResourceExhausted", "turn page queue is full")
                }
                mpsc::error::TrySendError::Closed(_) => UiError::closed(),
            })?;
        receive.await.map_err(|_| UiError::closed())?
    }
    pub async fn close(&self) -> Result<()> {
        self.stop.cancel();
        self.done.wait().await
    }
}
impl Drop for TurnReader {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

struct Actor {
    client: Client,
    daemon: Option<aster_client::DaemonClient>,
    rules: Store<Turn>,
    metrics: UiMetrics,
    publish: watch::Sender<TurnViewState>,
    pages: mpsc::Receiver<PageRequest>,
    stop: CancellationToken,
    view_stop: CancellationToken,
    parent: CancellationToken,
    _permit: OwnedSemaphorePermit,
}
impl Actor {
    async fn run(mut self) -> Result<()> {
        let mut source = observe(
            self.client.clone(),
            self.daemon.clone(),
            self.rules.state().state.record.key.clone(),
        );
        let mut failure = None;
        loop {
            tokio::select! { biased;
                _ = self.stop.cancelled() => break,
                _ = self.view_stop.cancelled() => break,
                _ = self.parent.cancelled() => break,
                request = self.pages.recv() => match request {
                    Some(request) => {
                        let value = self.apply(Event::Page(request.target, request.limit));
                        let _ = request.reply.send(value);
                    },
                    None => break,
                },
                update = source.next() => match update {
                    Some(Ok(body)) => {
                        if let Err(error) = self.apply(Event::Body(Box::new(body))) { failure = Some(error); break; }
                    },
                    Some(Err(error)) => { let _ = self.apply(Event::Interrupted(error)); },
                    None => { failure = Some(self.rules.state().state.error.clone().unwrap_or_else(|| UiError::new("Unavailable", "turn observation ended"))); break; },
                },
            }
        }
        drop(source);
        self.pages.close();
        while let Some(request) = self.pages.recv().await {
            let _ = request.reply.send(Err(UiError::closed()));
        }
        self.client.close().await;
        if self
            .client
            .stats
            .calls
            .load(std::sync::atomic::Ordering::Acquire)
            != 0
            || self
                .client
                .stats
                .watches
                .load(std::sync::atomic::Ordering::Acquire)
                != 0
        {
            failure.get_or_insert_with(|| {
                UiError::new("Unavailable", "turn observations did not drain")
            });
        }
        self.apply(Event::Close(failure.clone()))?;
        failure.map_or(Ok(()), Err)
    }

    fn apply(&mut self, event: Event) -> Result<TurnViewState> {
        let tx = self.rules.send(event);
        self.metrics.record(tx.metrics);
        match tx.step.facts.into_iter().next() {
            Some(Err(error)) => Err(error),
            Some(Ok(())) => {
                self.publish.send_replace(tx.view.clone());
                Ok(tx.view)
            }
            None => Ok(tx.view),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Event {
    Body(Box<ItemBodySnapshot>),
    Page(PageTarget, u32),
    Interrupted(UiError),
    Close(Option<UiError>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Turn {
    state: TurnViewState,
    content: Option<TurnProjection>,
    start: usize,
    limit: u32,
}

impl Feature for Turn {
    const SCHEMA: &'static str = "aster/turn/v1";
    type Intent = Event;
    type Reply = ();
    type Work = ();
    type Fact = Result<()>;
    type View = TurnViewState;
    type Metric = UiMetric;

    fn view(&self) -> Self::View {
        self.state.clone()
    }

    fn reduce(&mut self, input: &Input<Event, ()>, cx: &mut Context<(), Self::Fact>) {
        let Input::Send(event) = input else { return };
        if self.state.phase == UiPhase::Closed {
            return;
        }
        let result = match event {
            Event::Body(snapshot) => {
                if self.state.body.as_ref().is_some_and(|old| {
                    (old.peer_id == snapshot.state.peer_id && old.head > snapshot.state.head)
                        || (old == &snapshot.state && self.state.phase == UiPhase::Ready)
                }) {
                    return;
                }
                self.update(snapshot)
            }
            Event::Page(target, limit) => page_limit(*limit).and_then(|()| match target {
                PageTarget::Cursor(cursor) => self.page(cursor.as_ref(), *limit),
                PageTarget::AfterEntry(entry) => self.page_after_entry(entry, *limit),
            }),
            Event::Interrupted(error) => {
                self.state.phase = UiPhase::Reconnecting;
                self.state.error = Some(error.clone());
                Ok(())
            }
            Event::Close(failure) => {
                self.state.phase = UiPhase::Closed;
                if failure.is_some() {
                    self.state.error = failure.clone();
                }
                self.content = None;
                Ok(())
            }
        };
        if result.is_ok() {
            self.state.sequence = self.state.sequence.saturating_add(1);
        }
        cx.fact(result);
    }

    fn metrics(&self, input: &Input<Event, ()>, step: &Step<(), Self::Fact>) -> Vec<UiMetric> {
        if !matches!(step.facts.first(), Some(Ok(()))) {
            return vec![];
        }
        match input {
            Input::Send(Event::Page(..)) => vec![UiMetric::TurnPage],
            Input::Send(Event::Interrupted(_)) => vec![UiMetric::TurnReconnecting],
            _ => vec![],
        }
    }
}

impl Turn {
    fn update(&mut self, snapshot: &ItemBodySnapshot) -> Result<()> {
        let content = project_body(&self.state.record, snapshot).map_err(domain)?;
        self.state.body = Some(snapshot.state.clone());
        self.state.phase = UiPhase::Ready;
        self.state.error = None;
        match content {
            TurnContent::Unavailable(availability) => {
                self.content = None;
                self.state.content = BodyContent::Unavailable(availability);
            }
            TurnContent::Preparing => {
                self.content = None;
                self.state.content = BodyContent::Preparing;
            }
            TurnContent::Ready(content) => {
                self.start = self.start.min(content.entries.len());
                self.content = Some(content);
                self.project_page();
            }
        }
        Ok(())
    }
    fn page(&mut self, cursor: Option<&EntryCursor>, limit: u32) -> Result<()> {
        let start = if let Some(cursor) = cursor {
            let body =
                self.state.body.as_ref().ok_or_else(|| {
                    domain(aster_core::conversation::ConversationError::StaleCursor)
                })?;
            if cursor.key != self.state.record.key
                || cursor.version != body.applied_version
                || self.content.is_none()
            {
                return Err(domain(
                    aster_core::conversation::ConversationError::StaleCursor,
                ));
            }
            cursor.next_index as usize
        } else {
            0
        };
        if self
            .content
            .as_ref()
            .is_some_and(|v| start > v.entries.len())
        {
            return Err(UiError::new(
                "StaleCursor",
                "turn page is no longer available",
            ));
        }
        self.start = start;
        self.limit = limit;
        self.project_page();
        Ok(())
    }
    fn page_after_entry(&mut self, entry_id: &str, limit: u32) -> Result<()> {
        let content = self
            .content
            .as_ref()
            .ok_or_else(|| match &self.state.content {
                BodyContent::Unavailable(_) => {
                    UiError::new("Unavailable", "turn body is unavailable")
                }
                _ => UiError::new(
                    "FailedPrecondition",
                    "turn body is not ready for entry navigation",
                ),
            })?;
        let anchor = content
            .entries
            .iter()
            .position(|entry| entry.entry_id == entry_id)
            .ok_or_else(|| UiError::new("NotFound", "turn entry anchor was not found"))?;
        let start = anchor + 1;
        if start >= content.entries.len() {
            return Err(UiError::new(
                "OutOfRange",
                "turn entry anchor has no successor",
            ));
        }
        self.start = start;
        self.limit = limit;
        self.project_page();
        Ok(())
    }
    fn project_page(&mut self) {
        let (Some(content), Some(body)) = (&self.content, &self.state.body) else {
            return;
        };
        let end = (self.start + self.limit as usize).min(content.entries.len());
        self.state.content = BodyContent::Page {
            status: content.status,
            error: content.error.clone(),
            entries: content.entries[self.start..end].to_vec(),
            next: (end < content.entries.len()).then(|| EntryCursor {
                key: self.state.record.key.clone(),
                version: body.applied_version.clone(),
                next_index: end as u32,
            }),
        };
    }
}

fn observe(
    client: Client,
    daemon: Option<aster_client::DaemonClient>,
    key: weft_core::items::ItemBodyKey,
) -> BoxStream<'static, Result<ItemBodySnapshot>> {
    Box::pin(async_stream::stream! {
        let mut failures = 0u32;
        loop {
            let source_client = client.clone();
            let item = key.clone();
            let mut source = crate::observation::verified_watch(daemon.clone(), move || {
                source_client.item_body_watch(item)
            });
            let mut samples = 0;
            loop {
                match weft_core::timeout(Duration::from_secs(6), source.next()).await {
                    Ok(Some(Ok(value))) => { samples += 1; yield Ok(value); },
                    other => {
                        let error = match other {
                            Ok(Some(Err(error))) | Err(error) => UiError::from(error),
                            _ => UiError::new("Unavailable", "turn observation ended"),
                        };
                        yield Err(error);
                        break;
                    },
                }
            }
            drop(source);
            if samples > 2 { failures = 0; }
            failures += 1;
            if failures > 6 { break; }
            weft_core::sleep(Duration::from_millis(250 * (1u64 << (failures - 1).min(4)))).await;
        }
    })
}
