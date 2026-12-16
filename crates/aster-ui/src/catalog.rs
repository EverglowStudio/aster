use crate::{Result, TurnReader, UiError, domain, types::*};
use aster_client::DaemonClient;
use aster_core::conversation::Conversations;
use futures::{StreamExt, stream::BoxStream};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use tokio::sync::Semaphore;
use weft_core::{CancellationToken, client::Client, items::ReadItemBodyStates};

/// Owns only its independent view client and readers, never the shared Owner or execution.
pub struct ConversationUi {
    pub(crate) client: Client,
    pub(crate) daemon: Option<DaemonClient>,
    pub(crate) conversations: Conversations,
    pub(crate) stop: CancellationToken,
    pub(crate) parent: CancellationToken,
    pub metrics: crate::UiMetrics,
    budget: Arc<Semaphore>,
    readers: Mutex<Vec<Weak<TurnReader>>>,
    closed: OnceLock<crate::Completion>,
}

impl ConversationUi {
    pub fn new(client: Client, workspace: String) -> Result<Arc<Self>> {
        Self::open(client, workspace, None)
    }

    /// Keep the original handshake even when the Unix socket is reused.
    pub fn from_daemon(daemon: DaemonClient) -> Result<Arc<Self>> {
        Self::open(
            daemon.platform_client(),
            daemon.info().workspace,
            Some(daemon),
        )
    }

    fn open(client: Client, workspace: String, daemon: Option<DaemonClient>) -> Result<Arc<Self>> {
        let parent = client.lifetime();
        let client = client.independent();
        let conversations = Conversations::new(client.clone(), workspace).map_err(domain)?;
        Ok(Arc::new(Self {
            client,
            daemon,
            conversations,
            parent,
            stop: CancellationToken::new(),
            metrics: crate::UiMetrics::new(),
            budget: Arc::new(Semaphore::new(MAX_OPEN_TURNS)),
            readers: Mutex::new(vec![]),
            closed: OnceLock::new(),
        }))
    }
    pub fn workspace(&self) -> String {
        self.conversations.space().workspace_id.clone()
    }
    pub(crate) fn ensure_open(&self) -> Result<()> {
        if self.stop.is_cancelled() || self.parent.is_cancelled() {
            Err(UiError::closed())
        } else {
            Ok(())
        }
    }
    async fn verify_daemon(&self) -> Result<()> {
        if let Some(daemon) = &self.daemon {
            daemon.describe().await?;
            self.ensure_open()?;
        }
        Ok(())
    }
    pub async fn conversations(&self, after: String, limit: u32) -> Result<ConversationPage> {
        self.ensure_open()?;
        page_limit(limit)?;
        self.verify_daemon().await?;
        let page = self
            .conversations
            .conversations(after, limit)
            .await
            .map_err(domain)?;
        Ok(ConversationPage {
            entries: page.entries,
            next_cursor: page.has_more.then_some(page.through),
        })
    }
    /// Reads organization metadata and one batch of headers, never a body projection.
    pub async fn turns(
        &self,
        conversation_id: String,
        after: String,
        limit: u32,
    ) -> Result<TurnPage> {
        self.ensure_open()?;
        page_limit(limit)?;
        self.verify_daemon().await?;
        let page = self
            .conversations
            .turns(&conversation_id, after, limit)
            .await
            .map_err(domain)?;
        if page.entries.is_empty() {
            return Ok(TurnPage {
                entries: vec![],
                next_cursor: page.has_more.then_some(page.through),
            });
        }
        let headers = self
            .client
            .item_body_states(ReadItemBodyStates {
                space: self.conversations.space().clone(),
                item_ids: page
                    .entries
                    .iter()
                    .map(|v| v.record.key.item_id.clone())
                    .collect(),
            })
            .await?;
        if headers.entries.len() != page.entries.len() {
            return Err(UiError::new("DataLoss", "body header cardinality mismatch"));
        }
        let entries = page
            .entries
            .into_iter()
            .zip(headers.entries)
            .map(|(summary, body)| {
                if summary.record.key != body.key {
                    return Err(UiError::new("DataLoss", "body header identity mismatch"));
                }
                Ok(TurnRow { summary, body })
            })
            .collect::<Result<_>>()?;
        Ok(TurnPage {
            entries,
            next_cursor: page.has_more.then_some(page.through),
        })
    }
    /// Each subscriber owns a bounded watch; unchanged health heartbeats are not mutations.
    pub fn changes(&self) -> BoxStream<'static, Result<CatalogChange>> {
        let client = self.client.clone();
        let space = self.conversations.space().clone();
        let mut source = crate::observation::verified_watch(self.daemon.clone(), move || {
            client.item_watch(space)
        });
        let stop = self.stop.clone();
        let parent = self.parent.clone();
        Box::pin(async_stream::stream! {
            let mut previous = None;
            loop {
                let value = tokio::select! { biased;
                    _ = stop.cancelled() => break,
                    _ = parent.cancelled() => break,
                    value = source.next() => value,
                };
                match value {
                    Some(Ok(value)) => {
                        let change = CatalogChange { epoch: value.epoch, change_head: value.change_head };
                        if previous.as_ref() != Some(&change) { previous = Some(change.clone()); yield Ok(change); }
                    }
                    Some(Err(error)) => { yield Err(error.into()); break; }
                    None => break,
                }
            }
        })
    }
    pub async fn open_turn(
        &self,
        item_id: String,
        select_body: bool,
        limit: u32,
    ) -> Result<Arc<TurnReader>> {
        self.ensure_open()?;
        page_limit(limit)?;
        self.verify_daemon().await?;
        let permit = self
            .budget
            .clone()
            .try_acquire_owned()
            .map_err(|_| UiError::new("ResourceExhausted", "active turn window is full"))?;
        let record = self.conversations.turn(&item_id).await.map_err(domain)?;
        let reader = TurnReader::open(self, record, select_body, limit, permit).await?;
        // Serialize registration with close; an in-flight open never escapes the closing view.
        let retained = {
            let mut readers = self.readers.lock().unwrap();
            readers.retain(|v| v.strong_count() > 0);
            if self.stop.is_cancelled() || self.parent.is_cancelled() {
                false
            } else {
                readers.push(Arc::downgrade(&reader));
                true
            }
        };
        if !retained {
            reader.close().await?;
            return Err(UiError::closed());
        }
        Ok(reader)
    }
    fn start_close(&self) -> crate::Completion {
        self.closed
            .get_or_init(|| {
                let readers = {
                    let mut readers = self.readers.lock().unwrap();
                    self.stop.cancel();
                    self.metrics.set_enabled(false);
                    std::mem::take(&mut *readers)
                        .into_iter()
                        .filter_map(|v| v.upgrade())
                        .collect::<Vec<_>>()
                };
                let client = self.client.clone();
                let budget = self.budget.clone();
                crate::Completion::spawn(
                    self.stop.clone(),
                    async move {
                        let mut result = Ok(());
                        for reader in readers {
                            result = result.and(reader.close().await);
                        }
                        client.close().await;
                        let _drained =
                            budget
                                .acquire_many(MAX_OPEN_TURNS as u32)
                                .await
                                .map_err(|_| {
                                    UiError::new("Unavailable", "turn window did not drain")
                                })?;
                        if client
                            .stats
                            .calls
                            .load(std::sync::atomic::Ordering::Acquire)
                            != 0
                            || client
                                .stats
                                .watches
                                .load(std::sync::atomic::Ordering::Acquire)
                                != 0
                        {
                            result = result.and(Err(UiError::new(
                                "Unavailable",
                                "conversation catalog did not drain",
                            )));
                        }
                        result
                    },
                    crate::task_lost,
                )
            })
            .clone()
    }
    pub async fn close(&self) -> Result<()> {
        self.start_close().wait().await
    }
}
impl Drop for ConversationUi {
    fn drop(&mut self) {
        self.start_close();
    }
}
