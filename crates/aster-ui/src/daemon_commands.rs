//! View-local Unix observations and bounded RPC calls. Preparation and recovery
//! belong to the daemon's existing runtime; this module has no command queue.
use crate::{
    OutboxEntry, OutboxPage, Result, RuntimeLive, RuntimeSnapshot, UiError, commands::Operations,
};
use aster_client::{
    DaemonClient,
    durable::{DaemonCommands, DurableSnapshot},
    execution::command::{ApprovalResponse, Command, CommandPage},
    outgoing::Preparation,
};
use aster_codex_protocol::{Answers, ServerRequestToken, TurnTarget};
use futures::{StreamExt, stream::BoxStream};
use std::sync::Arc;
use tokio::sync::{Notify, Semaphore, watch};
use weft_core::{CancellationToken, relay::RelayTarget};

struct Inner {
    client: DaemonCommands,
    stop: CancellationToken,
    operations: Arc<Operations>,
    state: watch::Sender<RuntimeSnapshot>,
    observers: Arc<Semaphore>,
    refresh: Notify,
}
pub struct DaemonActions {
    inner: Arc<Inner>,
    done: watch::Receiver<Option<Result<()>>>,
}
impl DaemonActions {
    pub async fn open(daemon: DaemonClient) -> Result<Arc<Self>> {
        let client = DaemonCommands::open(daemon).await?;
        let mut stream = client.watch();
        let first = weft_core::timeout(std::time::Duration::from_secs(5), async {
            stream
                .next()
                .await
                .ok_or_else(|| weft_core::ConnectError::unavailable("durable observation ended"))?
        })
        .await??;
        let stop = CancellationToken::new();
        let operations = Operations::new(stop.clone(), client.lifetime());
        let (state, _) = watch::channel(snapshot(first));
        let inner = Arc::new(Inner {
            client,
            stop,
            operations,
            state,
            observers: Arc::new(Semaphore::new(64)),
            refresh: Notify::new(),
        });
        let (finished, done) = watch::channel(None);
        let shared = inner.clone();
        let task = weft_core::spawn(async move {
            loop {
                let upstream = shared.client.lifetime();
                let next = tokio::select! {
                    _ = shared.stop.cancelled() => break,
                    _ = upstream.cancelled() => break,
                    value = stream.next() => value,
                };
                match next {
                    Some(Ok(value)) => {
                        let closed = value.closed;
                        shared.state.send_replace(snapshot(value));
                        if closed {
                            break;
                        }
                    }
                    value => {
                        let error = value
                            .and_then(|v| v.err())
                            .map(UiError::from)
                            .unwrap_or_else(|| {
                                UiError::new("Unavailable", "durable observation ended")
                            });
                        shared.state.send_modify(|state| {
                            state.live = None;
                            state.observation_error = Some(error);
                        });
                        // Reopen only this read stream, always against the original
                        // Describe identity. Never replay a preparation or response.
                        tokio::select! {
                            _ = shared.stop.cancelled() => break,
                            _ = upstream.cancelled() => break,
                            _ = shared.refresh.notified() => {},
                            _ = weft_core::sleep(std::time::Duration::from_secs(1)) => {},
                        }
                        stream = shared.client.watch();
                    }
                }
            }
            shared.operations.stop();
            shared.stop.cancel();
            drop(stream);
            let closed = shared.operations.close().await;
            shared.state.send_modify(|state| {
                state.live = None;
                state.closed = true;
            });
            closed
        });
        weft_core::spawn(async move {
            let result = task
                .wait()
                .await
                .map_err(|_| UiError::new("Internal", "daemon command observer stopped"))
                .and_then(|v| v);
            finished.send_replace(Some(result));
        });
        Ok(Arc::new(Self { inner, done }))
    }
    fn ensure_open(&self) -> Result<()> {
        let state = self.snapshot();
        if let Some(error) = state.failure {
            return Err(error);
        }
        if state.closed {
            return Err(UiError::closed());
        }
        Ok(())
    }
    pub fn target(&self) -> RelayTarget {
        self.inner.client.target()
    }
    pub fn snapshot(&self) -> RuntimeSnapshot {
        let mut value = self.inner.state.borrow().clone();
        if self.inner.stop.is_cancelled() || self.inner.client.lifetime().is_cancelled() {
            value.closed = true;
            value.live = None;
        }
        value
    }
    pub fn watch(&self) -> BoxStream<'static, Result<RuntimeSnapshot>> {
        let inner = self.inner.clone();
        let permit = inner.observers.clone().try_acquire_owned();
        Box::pin(async_stream::try_stream! {
            let _permit = permit.map_err(|_| UiError::new("ResourceExhausted", "command observers are full"))?;
            let mut state = inner.state.subscribe();
            loop {
                let mut value = state.borrow_and_update().clone();
                if inner.stop.is_cancelled() || inner.client.lifetime().is_cancelled() { value.closed = true; value.live = None; }
                let closed = value.closed;
                yield value;
                if closed { break; }
                let changed = tokio::select! {
                    _ = inner.stop.cancelled() => Ok(()),
                    result = state.changed() => result.map_err(|_| UiError::new("Internal", "daemon observation ended")),
                };
                changed?;
            }
        })
    }
    pub async fn query(&self, command_id: String) -> Result<Option<OutboxEntry>> {
        self.ensure_open()?;
        let client = self.inner.client.clone();
        self.inner
            .operations
            .run(async move { Ok(client.query(command_id).await?) })
            .await
    }
    pub async fn page(&self, after: u64, limit: u32) -> Result<OutboxPage> {
        self.ensure_open()?;
        let client = self.inner.client.clone();
        self.inner
            .operations
            .run(async move { Ok(client.page(after, limit).await?) })
            .await
    }
    pub async fn receipts(&self, after: u64, limit: u32) -> Result<CommandPage> {
        self.ensure_open()?;
        let client = self.inner.client.clone();
        self.inner
            .operations
            .run(async move { Ok(client.receipts(after, limit).await?) })
            .await
    }
    pub async fn reconcile(&self, conversation_id: String) -> Result<()> {
        self.ensure_open()?;
        let client = self.inner.client.clone();
        self.inner
            .operations
            .run(async move {
                client
                    .reconcile(conversation_id)
                    .await
                    .map_err(UiError::write)
            })
            .await
    }
    async fn prepare(&self, command_id: String, preparation: Preparation) -> Result<OutboxEntry> {
        self.ensure_open()?;
        let client = self.inner.client.clone();
        self.inner
            .operations
            .run(async move {
                client
                    .prepare(command_id, preparation)
                    .await
                    .map_err(UiError::write)
            })
            .await
    }
    async fn control(
        &self,
        command_id: String,
        conversation_id: String,
        command: Command,
    ) -> Result<OutboxEntry> {
        self.ensure_open()?;
        let client = self.inner.client.clone();
        self.inner
            .operations
            .run(async move {
                client
                    .control(command_id, conversation_id, command)
                    .await
                    .map_err(UiError::write)
            })
            .await
    }
    pub async fn create_task(
        &self,
        command_id: String,
        title: String,
        project_id: String,
        model: Option<String>,
    ) -> Result<OutboxEntry> {
        self.prepare(
            command_id,
            Preparation::CreateTask {
                title,
                project_id,
                model,
            },
        )
        .await
    }
    pub async fn send(
        &self,
        command_id: String,
        conversation_id: String,
        cause_item_id: Option<String>,
        text: String,
        document_ids: Vec<String>,
    ) -> Result<OutboxEntry> {
        self.prepare(
            command_id,
            Preparation::Send {
                conversation_id,
                cause_item_id,
                text,
                document_ids,
            },
        )
        .await
    }
    pub async fn steer(
        &self,
        command_id: String,
        conversation_id: String,
        cause_item_id: Option<String>,
        text: String,
        target: TurnTarget,
    ) -> Result<OutboxEntry> {
        self.prepare(
            command_id,
            Preparation::Steer {
                conversation_id,
                cause_item_id,
                text,
                target,
            },
        )
        .await
    }
    pub async fn interrupt(
        &self,
        command_id: String,
        conversation_id: String,
        target: TurnTarget,
    ) -> Result<OutboxEntry> {
        self.control(command_id, conversation_id, Command::Interrupt { target })
            .await
    }
    pub async fn respond_approval(
        &self,
        command_id: String,
        conversation_id: String,
        token: ServerRequestToken,
        response: ApprovalResponse,
    ) -> Result<OutboxEntry> {
        self.control(
            command_id,
            conversation_id,
            Command::RespondApproval { token, response },
        )
        .await
    }
    pub async fn respond_input(
        &self,
        command_id: String,
        conversation_id: String,
        token: ServerRequestToken,
        answers: Answers,
    ) -> Result<OutboxEntry> {
        self.control(
            command_id,
            conversation_id,
            Command::RespondInput { token, answers },
        )
        .await
    }
    pub async fn withdraw(&self, command_id: String) -> Result<OutboxEntry> {
        self.ensure_open()?;
        let client = self.inner.client.clone();
        self.inner
            .operations
            .run(async move { client.withdraw(command_id).await.map_err(UiError::write) })
            .await
    }
    pub fn refresh(&self) -> Result<()> {
        self.ensure_open()?;
        self.inner.refresh.notify_one();
        Ok(())
    }
    pub async fn close(&self) -> Result<()> {
        self.inner.operations.stop();
        self.inner.stop.cancel();
        let mut done = self.done.clone();
        loop {
            if let Some(value) = done.borrow_and_update().clone() {
                return value;
            }
            done.changed()
                .await
                .map_err(|_| UiError::new("Internal", "daemon commands drain ended"))?;
        }
    }
}
impl Drop for DaemonActions {
    fn drop(&mut self) {
        self.inner.operations.stop();
        self.inner.stop.cancel();
    }
}
fn snapshot(value: DurableSnapshot) -> RuntimeSnapshot {
    let error = |v: aster_client::durable::DurableFailure| UiError::new(&v.code, v.message);
    RuntimeSnapshot {
        sequence: value.sequence,
        route: None,
        target: value.target,
        live: value.live.map(|observation| RuntimeLive {
            route_generation: 0,
            observation,
        }),
        observation_error: value.observation_error.map(error),
        failure: value.failure.map(error),
        closed: value.closed,
    }
}
