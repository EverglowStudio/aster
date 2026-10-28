use crate::{Result, registration::Registrations, unavailable};
use aster_client::{MAX_CONTROL_BYTES, proto::aster::documents::v1 as wire};
use aster_core::publisher::{Publisher, PublisherQueueObserver, SelectionKind, SourceStatus};
use connectrpc::{RequestContext, Response, ServiceRequest, ServiceResult};
use std::{path::PathBuf, sync::Arc};
use tokio::sync::{mpsc, oneshot, watch};
use weft_core::{
    CancellationToken, ConnectError,
    items::{GetItem, ItemBodyKey, ItemSpaceKey, SelectItemBody},
    service::Owner,
};

pub(crate) const CONTROL_CAPACITY: usize = 16;

enum Command {
    Register(
        wire::RegisterProjectRequest,
        oneshot::Sender<Result<wire::Project>>,
    ),
    Select(
        wire::SelectRequest,
        oneshot::Sender<Result<wire::Selection>>,
    ),
    Deselect(String, oneshot::Sender<Result<wire::Empty>>),
    SelectBody(String, oneshot::Sender<Result<wire::Empty>>),
    Selections(oneshot::Sender<Result<wire::SelectionsResponse>>),
    Sources(
        wire::SourcesRequest,
        oneshot::Sender<Result<wire::SourcesResponse>>,
    ),
}

#[derive(Clone)]
pub(crate) struct Control {
    workspace: String,
    node_id: String,
    owner: Arc<Owner>,
    source_changes: watch::Receiver<()>,
    publisher_queue: PublisherQueueObserver,
    sender: mpsc::Sender<Command>,
    stop: CancellationToken,
    pub done: watch::Receiver<Option<Result<()>>>,
}

impl Control {
    pub async fn start(owner: Arc<Owner>, workspace: String) -> Result<Self> {
        let registrations = Registrations::open(owner.clone(), workspace.clone()).await?;
        let mut publisher = Publisher::open(owner.clone(), workspace.clone()).await?;
        let source_changes = publisher.repository().source_changes();
        let publisher_queue = publisher.queue_observer();
        let (sender, mut receiver) = mpsc::channel(CONTROL_CAPACITY);
        let (finished, done) = watch::channel(None);
        let stop = CancellationToken::new();
        let cancellation = stop.clone();
        let command_owner = owner.clone();
        let command_space = ItemSpaceKey {
            app_id: "aster".into(),
            workspace_id: workspace.clone(),
        };
        tokio::spawn(async move {
            let mut result = Ok(());
            loop {
                tokio::select! {
                    _ = cancellation.cancelled() => break,
                    command = receiver.recv() => match command {
                        Some(command) => execute(command, &mut publisher, &registrations, &command_owner, &command_space).await,
                        None => break,
                    },
                    batch = publisher.next_batch() => {
                        if let Err(error) = batch { result = Err(error); break; }
                        tokio::task::yield_now().await;
                    },
                }
            }
            // Admission closes before draining. Started commands never borrow an
            // RPC future, so disconnect/cancel cannot interrupt their transaction.
            receiver.close();
            while let Some(command) = receiver.recv().await {
                if result.is_ok() {
                    execute(
                        command,
                        &mut publisher,
                        &registrations,
                        &command_owner,
                        &command_space,
                    )
                    .await;
                } else {
                    reject(command);
                }
            }
            let close = publisher.close().await;
            drop(publisher);
            drop(registrations);
            finished.send_replace(Some(result.and(close)));
        });
        Ok(Self {
            workspace,
            node_id: owner.identity().into(),
            owner,
            source_changes,
            publisher_queue,
            sender,
            stop,
            done,
        })
    }

    pub fn stop(&self) {
        self.stop.cancel();
    }
    pub fn publisher_queue_observer(&self) -> PublisherQueueObserver {
        self.publisher_queue.clone()
    }
    pub async fn close(&self) -> Result<()> {
        self.stop();
        wait(self.done.clone()).await
    }
    pub fn register(&self, router: connectrpc::Router) -> connectrpc::Router {
        let mut router = wire::SourceControlExt::register(Arc::new(self.clone()), router);
        for name in [
            "Describe",
            "RegisterProject",
            "Select",
            "Deselect",
            "Selections",
            "Sources",
            "WatchSources",
            "SelectBody",
        ] {
            router = router.with_route_limits(
                &format!("/aster.documents.v1.SourceControl/{name}"),
                connectrpc::Limits::default()
                    .with_max_request_body_size(MAX_CONTROL_BYTES)
                    .with_max_message_size(MAX_CONTROL_BYTES)
                    .with_element_memory_limit(MAX_CONTROL_BYTES * 2),
            );
        }
        router
    }
    fn check(&self, context: &RequestContext, workspace: &str) -> Result<()> {
        if context.header("x-weft-pair").is_some() || context.header("x-weft-remote").is_some() {
            return Err(ConnectError::permission_denied(
                "source control cannot be forwarded",
            ));
        }
        if workspace != self.workspace {
            return Err(ConnectError::permission_denied("source workspace mismatch"));
        }
        if self.stop.is_cancelled() || self.sender.is_closed() {
            return Err(unavailable("source controller is closed"));
        }
        Ok(())
    }
    async fn request<T>(
        &self,
        make: impl FnOnce(oneshot::Sender<Result<T>>) -> Command,
    ) -> Result<T> {
        let (reply, receive) = oneshot::channel();
        self.sender.try_send(make(reply)).map_err(|e| match e {
            mpsc::error::TrySendError::Full(_) => {
                ConnectError::resource_exhausted("source control queue is full")
            }
            mpsc::error::TrySendError::Closed(_) => unavailable("source controller is closed"),
        })?;
        receive
            .await
            .map_err(|_| unavailable("source controller stopped"))?
    }

    fn source_stream(&self) -> connectrpc::ServiceStream<wire::SourceChange> {
        enum Wake {
            Finished,
            Advance,
            Owner,
        }
        let mut changes = self.source_changes.clone();
        let mut owner_changes = self.owner.changes();
        let done = self.done.clone();
        Box::pin(async_stream::try_stream! {
            let mut revision = 0u64;
            loop {
                let completed = { done.borrow().clone() };
                if let Some(result) = completed {
                    result?;
                    break;
                }
                let current = { owner_changes.borrow_and_update().clone() };
                current?;
                changes.borrow_and_update();
                yield wire::SourceChange { revision, ..Default::default() };
                loop {
                    let wake = tokio::select! { biased;
                        result = wait(done.clone()) => result.map(|()| Wake::Finished),
                        changed = changes.changed() => {
                            if changed.is_err() {
                                // Publisher drop precedes the stored close result.
                                wait(done.clone()).await.map(|()| Wake::Finished)
                            } else {
                                Ok(Wake::Advance)
                            }
                        },
                        result = owner_change(&mut owner_changes) => result.map(|()| Wake::Owner),
                    };
                    match wake? {
                        Wake::Finished => return,
                        Wake::Advance => break,
                        Wake::Owner => {},
                    }
                }
                // Coalesce semantic commits without accumulating source rows.
                // Generic Owner writes are only observed for typed failures.
                let delay = tokio::time::sleep(std::time::Duration::from_millis(100));
                tokio::pin!(delay);
                loop {
                    let wake = tokio::select! { biased;
                        result = wait(done.clone()) => result.map(|()| Wake::Finished),
                        _ = &mut delay => Ok(Wake::Advance),
                        result = owner_change(&mut owner_changes) => result.map(|()| Wake::Owner),
                    };
                    match wake? {
                        Wake::Finished => return,
                        Wake::Advance => break,
                        Wake::Owner => {},
                    }
                }
                revision = revision.checked_add(1).ok_or_else(|| ConnectError::resource_exhausted("source subscription revision exhausted"))?;
            }
        })
    }
}

async fn owner_change(changes: &mut watch::Receiver<Result<()>>) -> Result<()> {
    changes
        .changed()
        .await
        .map_err(|_| unavailable("source owner state stream stopped"))?;
    changes.borrow_and_update().clone()
}

pub(crate) async fn wait(mut done: watch::Receiver<Option<Result<()>>>) -> Result<()> {
    loop {
        if let Some(result) = done.borrow_and_update().clone() {
            return result;
        }
        done.changed()
            .await
            .map_err(|_| unavailable("host worker stopped without a result"))?;
    }
}

async fn execute(
    command: Command,
    publisher: &mut Publisher,
    registrations: &Registrations,
    owner: &Owner,
    space: &ItemSpaceKey,
) {
    match command {
        Command::Register(request, reply) => {
            let result = registrations
                .register(
                    publisher.repository(),
                    request.command_id,
                    request.title,
                    request.root,
                )
                .await
                .map(|p| wire::Project {
                    project_id: p.project_id,
                    execution_node_id: p.execution_node_id,
                    title: p.title,
                    item_id: p.item_id,
                    ..Default::default()
                });
            let _ = reply.send(result);
        }
        Command::Select(request, reply) => {
            let kind = if request.directory {
                SelectionKind::Directory
            } else {
                SelectionKind::File
            };
            let _ = reply.send(
                publisher
                    .select(
                        &request.project_id,
                        PathBuf::from(request.relative_path),
                        kind,
                    )
                    .await
                    .map(selection),
            );
        }
        Command::Deselect(id, reply) => {
            let _ = reply.send(
                publisher
                    .deselect(&id)
                    .await
                    .map(|()| wire::Empty::default()),
            );
        }
        Command::SelectBody(item_id, reply) => {
            let result = async {
                let item = owner
                    .item_get(GetItem {
                        space: space.clone(),
                        item_id,
                    })
                    .await?;
                let source = aster_client::source_from_item(&item)?.ok_or_else(|| {
                    ConnectError::not_found("The published document is unavailable.")
                })?;
                owner
                    .item_body_select(SelectItemBody {
                        key: ItemBodyKey {
                            space: space.clone(),
                            item_id: source.item_id,
                        },
                        selected: true,
                    })
                    .await?;
                Ok(wire::Empty::default())
            }
            .await;
            let _ = reply.send(result);
        }
        Command::Selections(reply) => {
            let _ = reply.send(publisher.repository().selections().await.map(|entries| {
                wire::SelectionsResponse {
                    entries: entries.into_iter().map(selection).collect(),
                    ..Default::default()
                }
            }));
        }
        Command::Sources(request, reply) => {
            let result = async {
                if !(1..=128).contains(&request.limit) {
                    return Err(ConnectError::invalid_argument("page limit must be 1..128"));
                }
                let rows = publisher
                    .repository()
                    .sources(&request.project_id, request.after, request.limit as u64)
                    .await?;
                // Repository pages are bounded; a full final page may be followed
                // by an empty page. Never materialize an unbounded source list.
                let next_cursor = if rows.len() == request.limit as usize {
                    rows.last().map(|v| v.source_id.clone()).unwrap_or_default()
                } else {
                    String::new()
                };
                let mut entries = Vec::with_capacity(rows.len());
                for row in rows {
                    let (status, problem) = match row.status {
                        SourceStatus::Ready => ("Ready", String::new()),
                        SourceStatus::Missing => ("Missing", String::new()),
                        SourceStatus::Deselected => ("Deselected", String::new()),
                        SourceStatus::Failed(problem) => (
                            "Failed",
                            serde_json::to_value(problem)
                                .map_err(|_| unavailable("invalid source problem"))?
                                .as_str()
                                .unwrap_or_default()
                                .into(),
                        ),
                    };
                    entries.push(wire::LocalSource {
                        source_id: row.source_id,
                        project_id: row.project_id,
                        selection_id: row.selection_id,
                        relative_path: row.relative_path,
                        item_id: row.document.map(|key| key.item_id).unwrap_or_default(),
                        status: status.into(),
                        problem,
                        ..Default::default()
                    });
                }
                Ok(wire::SourcesResponse {
                    entries,
                    next_cursor,
                    ..Default::default()
                })
            }
            .await;
            let _ = reply.send(result);
        }
    }
}
fn reject(command: Command) {
    let error = unavailable("source publisher failed");
    match command {
        Command::Register(_, reply) => {
            let _ = reply.send(Err(error));
        }
        Command::Select(_, reply) => {
            let _ = reply.send(Err(error));
        }
        Command::Deselect(_, reply) | Command::SelectBody(_, reply) => {
            let _ = reply.send(Err(error));
        }
        Command::Selections(reply) => {
            let _ = reply.send(Err(error));
        }
        Command::Sources(_, reply) => {
            let _ = reply.send(Err(error));
        }
    }
}
fn selection(s: aster_core::publisher::Selection) -> wire::Selection {
    wire::Selection {
        id: s.id,
        project_id: s.project_id,
        relative_path: s.relative_path,
        directory: s.kind == SelectionKind::Directory,
        selected: s.selected,
        ..Default::default()
    }
}

#[allow(refining_impl_trait)]
impl wire::SourceControl for Control {
    async fn describe(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, wire::Scope>,
    ) -> ServiceResult<wire::DaemonInfo> {
        self.check(&ctx, &request.to_owned_message().workspace)?;
        Ok(Response::new(wire::DaemonInfo {
            workspace: self.workspace.clone(),
            node_id: self.node_id.clone(),
            ..Default::default()
        }))
    }
    async fn register_project(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, wire::RegisterProjectRequest>,
    ) -> ServiceResult<wire::Project> {
        let request = request.to_owned_message();
        self.check(&ctx, &request.workspace)?;
        self.request(|reply| Command::Register(request, reply))
            .await
            .map(Response::new)
    }
    async fn select(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, wire::SelectRequest>,
    ) -> ServiceResult<wire::Selection> {
        let request = request.to_owned_message();
        self.check(&ctx, &request.workspace)?;
        self.request(|reply| Command::Select(request, reply))
            .await
            .map(Response::new)
    }
    async fn deselect(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, wire::DeselectRequest>,
    ) -> ServiceResult<wire::Empty> {
        let request = request.to_owned_message();
        self.check(&ctx, &request.workspace)?;
        self.request(|reply| Command::Deselect(request.selection_id, reply))
            .await
            .map(Response::new)
    }
    async fn select_body(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, wire::SelectBodyRequest>,
    ) -> ServiceResult<wire::Empty> {
        let request = request.to_owned_message();
        self.check(&ctx, &request.workspace)?;
        self.request(|reply| Command::SelectBody(request.item_id, reply))
            .await
            .map(Response::new)
    }
    async fn selections(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, wire::Scope>,
    ) -> ServiceResult<wire::SelectionsResponse> {
        self.check(&ctx, &request.to_owned_message().workspace)?;
        self.request(Command::Selections).await.map(Response::new)
    }
    async fn sources(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, wire::SourcesRequest>,
    ) -> ServiceResult<wire::SourcesResponse> {
        let request = request.to_owned_message();
        self.check(&ctx, &request.workspace)?;
        self.request(|reply| Command::Sources(request, reply))
            .await
            .map(Response::new)
    }
    async fn watch_sources(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, wire::Scope>,
    ) -> ServiceResult<connectrpc::ServiceStream<wire::SourceChange>> {
        self.check(&ctx, &request.to_owned_message().workspace)?;
        Ok(Response::new(self.source_stream()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::StreamExt;
    use tokio::sync::Notify;

    #[tokio::test]
    async fn admitted_body_selection_survives_dropped_reply_and_close_drains_it() {
        use weft_core::items::{ApplyItems, ItemContentKind, ItemMutation};
        let owner = Owner::open("sqlite::memory:").await.unwrap();
        let mut control = None;
        let first: Result<ItemBodyKey> = async {
            let space = ItemSpaceKey {
                app_id: "aster".into(),
                workspace_id: "body-close".into(),
            };
            let schema = owner
                .item_apply(aster_core::publication_schema::source_query_schema_command(
                    space.clone(),
                )?)
                .await?;
            if !schema.receipt.applied || !schema.receipt.durable {
                return Err(unavailable("source query schema was not acknowledged"));
            }
            // Stored metadata exercises the same SourceDTO projection as the real Publisher contract.
            let mut created = owner
                .item_apply(ApplyItems {
                    space: space.clone(),
                    command_id: "published-metadata".into(),
                    expected_version: None,
                    mutations: vec![ItemMutation::Create {
                        temp_id: "published".into(),
                        kind: ItemContentKind::Text,
                        types: vec!["aster:document".into(), "aster:published_document".into()],
                        title: "Queued reader".into(),
                        file: None,
                        properties: [
                            ("sourceId".into(), serde_json::json!("source")),
                            ("projectId".into(), serde_json::json!("remote-project")),
                            ("sourceNodeId".into(), serde_json::json!("remote-node")),
                            ("sourcePath".into(), serde_json::json!("queued.md")),
                            ("sourceStatus".into(), serde_json::json!("Ready")),
                        ]
                        .into_iter()
                        .collect(),
                    }],
                })
                .await?;
            let item_id = created
                .created_items
                .remove("published")
                .ok_or_else(|| unavailable("missing publication identity"))?;
            let key = ItemBodyKey {
                space,
                item_id: item_id.clone(),
            };
            if owner.item_body_get(key.clone()).await?.state.selected {
                return Err(unavailable("body was already selected"));
            }
            control = Some(Control::start(owner.clone(), "body-close".into()).await?);
            let active = control
                .as_ref()
                .ok_or_else(|| unavailable("missing controller"))?;
            let (reply, receive) = oneshot::channel();
            // No yield between admission, observer disappearance and stop: close must drain this queued work.
            active
                .sender
                .try_send(Command::SelectBody(item_id, reply))
                .map_err(|_| unavailable("body selection was not admitted"))?;
            drop(receive);
            active.stop();
            Ok(key)
        }
        .await;
        let mut cleanup = Vec::new();
        if let Some(control) = control {
            let closing = control.close();
            tokio::pin!(closing);
            let result = match tokio::time::timeout(
                std::time::Duration::from_secs(10),
                &mut closing,
            )
            .await
            {
                Ok(result) => result,
                Err(_) => {
                    cleanup.push("control close exceeded 10s".to_owned());
                    closing.await
                }
            };
            if let Err(error) = result {
                cleanup.push(error.to_string());
            }
        }
        let observed = match first {
            Ok(key) => owner.item_body_get(key).await.and_then(|body| {
                if body.state.selected {
                    Ok(())
                } else {
                    Err(unavailable("admitted selection was lost"))
                }
            }),
            Err(error) => Err(error),
        };
        let closing = owner.close();
        tokio::pin!(closing);
        let result =
            match tokio::time::timeout(std::time::Duration::from_secs(10), &mut closing).await {
                Ok(result) => result,
                Err(_) => {
                    cleanup.push("owner close exceeded 10s".to_owned());
                    closing.await
                }
            };
        if let Err(error) = result {
            cleanup.push(error.to_string());
        }
        assert!(
            observed.is_ok() && cleanup.is_empty(),
            "first_error={observed:?}; cleanup={cleanup:?}"
        );
    }

    #[tokio::test]
    async fn admitted_registration_survives_dropped_reply_and_close_drains_it() {
        let root = tempfile::tempdir().unwrap();
        let owner = Owner::open("sqlite::memory:").await.unwrap();
        let control = Control::start(owner.clone(), "cancel-contract".into())
            .await
            .unwrap();
        let mut changes = control.source_changes.clone();
        changes.borrow_and_update();
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let write_owner = owner.clone();
        let entered_worker = entered.clone();
        let release_worker = release.clone();
        let blocker = tokio::spawn(async move {
            write_owner
                .storage_write(move |_| {
                    Box::pin(async move {
                        entered_worker.notify_one();
                        release_worker.notified().await;
                        Ok(())
                    })
                })
                .await
                .unwrap();
        });
        entered.notified().await;
        let (reply, receive) = oneshot::channel();
        let request = wire::RegisterProjectRequest {
            workspace: "cancel-contract".into(),
            command_id: "cancelled-rpc".into(),
            title: "Accepted".into(),
            root: root.path().to_str().unwrap().into(),
            ..Default::default()
        };
        control
            .sender
            .try_send(Command::Register(request.clone(), reply))
            .unwrap_or_else(|_| panic!("admission must succeed"));
        // Exact interleaving: command admitted, caller gone, then host stopping,
        // all before the storage actor is allowed to process the intent.
        drop(receive);
        control.stop();
        release.notify_one();
        blocker.await.unwrap();
        control.close().await.unwrap();
        control.close().await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), changes.changed())
            .await
            .unwrap()
            .unwrap();
        let repo =
            aster_core::publisher::ProjectRepository::open(owner.clone(), "cancel-contract".into())
                .await
                .unwrap();
        let projects = repo.projects(String::new(), 128).await.unwrap();
        assert_eq!(projects.len(), 1);
        let registrations = Registrations::open(owner.clone(), "cancel-contract".into())
            .await
            .unwrap();
        let replay = registrations
            .register(&repo, request.command_id, request.title, request.root)
            .await
            .unwrap();
        assert_eq!(replay.project_id, projects[0].project_id);
        owner.close().await.unwrap();
    }

    #[tokio::test]
    async fn control_admission_rejects_overflow_without_an_unbounded_waiter_queue() {
        let owner = Owner::open("sqlite::memory:").await.unwrap();
        let control = Control::start(owner.clone(), "queue-contract".into())
            .await
            .unwrap();
        let mut replies = Vec::new();
        // The current-thread test does not yield while filling all waiting slots.
        for _ in 0..CONTROL_CAPACITY {
            let (reply, receive) = oneshot::channel();
            control
                .sender
                .try_send(Command::Selections(reply))
                .unwrap_or_else(|_| panic!("bounded slot"));
            replies.push(receive);
        }
        let error = control.request(Command::Selections).await.unwrap_err();
        assert_eq!(error.code, weft_core::ErrorCode::ResourceExhausted);
        control.close().await.unwrap();
        for reply in replies {
            assert!(reply.await.unwrap().is_ok());
        }
        owner.close().await.unwrap();
    }

    #[tokio::test]
    async fn storage_worker_failure_remains_the_close_result() {
        let owner = Owner::open("sqlite::memory:").await.unwrap();
        let control = Control::start(owner.clone(), "failure-contract".into())
            .await
            .unwrap();
        let mut changes = control.source_stream();
        assert_eq!(changes.next().await.unwrap().unwrap().revision, 0);
        owner.close().await.unwrap();
        let failure = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            wait(control.done.clone()),
        )
        .await
        .unwrap()
        .unwrap_err();
        let first_close = control.close().await.unwrap_err();
        let second_close = control.close().await.unwrap_err();
        assert_eq!(first_close.code, failure.code);
        assert_eq!(first_close.to_string(), failure.to_string());
        assert_eq!(second_close.to_string(), failure.to_string());
        let stream_failure =
            tokio::time::timeout(std::time::Duration::from_secs(5), changes.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap_err();
        assert_eq!(stream_failure.code, failure.code);
        assert_eq!(stream_failure.to_string(), failure.to_string());
        assert!(changes.next().await.is_none());
    }
}
