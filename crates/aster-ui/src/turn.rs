use crate::{Result, UiError, UiPhase, domain, types::*};
use aster_core::conversation::{
    EntryCursor, TurnContent, TurnProjection, TurnRecord, project_body,
};
use futures::{StreamExt, stream::BoxStream};
use std::{sync::Arc, time::Duration};
use tokio::sync::{OwnedSemaphorePermit, mpsc, oneshot, watch};
use weft_core::{
    CancellationToken,
    client::Client,
    items::{ItemBodySnapshot, SelectItemBody},
};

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
    done: watch::Receiver<Option<Result<()>>>,
}

impl TurnReader {
    pub(crate) async fn open(
        client: Client,
        record: TurnRecord,
        select_body: bool,
        limit: u32,
        view_stop: CancellationToken,
        parent: CancellationToken,
        permit: OwnedSemaphorePermit,
    ) -> Result<Arc<Self>> {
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
        let (done_tx, done) = watch::channel(None);
        let stop = CancellationToken::new();
        let task = weft_core::spawn(
            Actor {
                client,
                state,
                publish,
                pages,
                stop: stop.clone(),
                view_stop,
                parent,
                content: None,
                start: 0,
                limit,
                _permit: permit,
            }
            .run(),
        );
        weft_core::spawn(async move {
            let result = task
                .wait()
                .await
                .map_err(|error| UiError::new("Internal", error.to_string()))
                .and_then(|v| v);
            done_tx.send_replace(Some(result));
        });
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
        wait(self.done.clone()).await
    }
}
impl Drop for TurnReader {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

struct Actor {
    client: Client,
    state: TurnViewState,
    publish: watch::Sender<TurnViewState>,
    pages: mpsc::Receiver<PageRequest>,
    stop: CancellationToken,
    view_stop: CancellationToken,
    parent: CancellationToken,
    content: Option<TurnProjection>,
    start: usize,
    limit: u32,
    _permit: OwnedSemaphorePermit,
}
impl Actor {
    async fn run(mut self) -> Result<()> {
        let mut source = observe(self.client.clone(), self.state.record.key.clone());
        let mut failure = None;
        loop {
            tokio::select! { biased;
                _ = self.stop.cancelled() => break,
                _ = self.view_stop.cancelled() => break,
                _ = self.parent.cancelled() => break,
                request = self.pages.recv() => match request {
                    Some(request) => {
                        let value = match request.target {
                            PageTarget::Cursor(cursor) => self.page(cursor, request.limit),
                            PageTarget::AfterEntry(entry_id) => self.page_after_entry(&entry_id, request.limit),
                        };
                        let _ = request.reply.send(value);
                    },
                    None => break,
                },
                update = source.next() => match update {
                    Some(Ok(body)) => {
                        if let Err(error) = self.update(body) { failure = Some(error); break; }
                    },
                    Some(Err(error)) => { self.state.phase = UiPhase::Reconnecting; self.state.error = Some(error); self.emit(); },
                    None => { failure = Some(self.state.error.clone().unwrap_or_else(|| UiError::new("Unavailable", "turn observation ended"))); break; },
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
        self.state.phase = UiPhase::Closed;
        if failure.is_some() {
            self.state.error = failure.clone();
        }
        self.emit();
        failure.map_or(Ok(()), Err)
    }
    fn update(&mut self, snapshot: ItemBodySnapshot) -> Result<()> {
        if self.state.body.as_ref().is_some_and(|old| {
            old.peer_id == snapshot.state.peer_id && old.head > snapshot.state.head
        }) {
            return Ok(());
        }
        if self.state.body.as_ref() == Some(&snapshot.state) && self.state.phase == UiPhase::Ready {
            return Ok(());
        }
        let content = project_body(&self.state.record, &snapshot).map_err(domain)?;
        self.state.body = Some(snapshot.state);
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
        self.emit();
        Ok(())
    }
    fn page(&mut self, cursor: Option<EntryCursor>, limit: u32) -> Result<TurnViewState> {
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
        self.emit();
        Ok(self.state.clone())
    }
    fn page_after_entry(&mut self, entry_id: &str, limit: u32) -> Result<TurnViewState> {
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
        self.emit();
        Ok(self.state.clone())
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
    fn emit(&mut self) {
        self.state.sequence = self.state.sequence.saturating_add(1);
        self.publish.send_replace(self.state.clone());
    }
}

fn observe(
    client: Client,
    key: weft_core::items::ItemBodyKey,
) -> BoxStream<'static, Result<ItemBodySnapshot>> {
    Box::pin(async_stream::stream! {
        let mut failures = 0u32;
        loop {
            let mut source = client.item_body_watch(key.clone());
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

pub(crate) async fn wait(mut done: watch::Receiver<Option<Result<()>>>) -> Result<()> {
    loop {
        if let Some(result) = done.borrow_and_update().clone() {
            return result;
        }
        done.changed().await.map_err(|_| {
            UiError::new(
                "Internal",
                "conversation UI task ended without close result",
            )
        })?;
    }
}
