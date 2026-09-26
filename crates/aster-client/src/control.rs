use crate::{
    DaemonInfo, DocumentCatalog, LocalSource, Page, ProjectRef, Result, Selection, SelectionKind,
    SourceStatus, proto::aster::documents::v1 as wire, types::*,
};
use std::{sync::Arc, time::Duration};
use tokio::sync::OnceCell;
use weft_core::{ConnectError, client::Client, transport::Transport};

struct Inner {
    client: Client,
    info: DaemonInfo,
    closed: OnceCell<Result<()>>,
}
impl Drop for Inner {
    fn drop(&mut self) {
        self.client.lifetime().cancel();
    }
}

/// Owns an IPC Client. Clones, catalogs and document readers share its lifetime.
#[derive(Clone)]
pub struct DaemonClient(Arc<Inner>);

impl DaemonClient {
    #[cfg(all(unix, not(target_arch = "wasm32")))]
    pub async fn connect_ipc(path: &str, workspace: String) -> Result<Self> {
        component(&workspace)?;
        let client = Client::unix(path)?;
        let result = async {
            let (transport, config) = client.connection().ok_or_else(closed)?;
            let info = weft_core::timeout(
                Duration::from_secs(5),
                wire::SourceControlClient::new(
                    transport,
                    config.with_default_max_message_size(MAX_CONTROL_BYTES),
                )
                .describe(wire::Scope {
                    workspace: workspace.clone(),
                    ..Default::default()
                }),
            )
            .await??
            .into_owned();
            if info.workspace != workspace {
                return Err(ConnectError::permission_denied("daemon workspace mismatch"));
            }
            component(&info.node_id)?;
            Ok(DaemonInfo {
                workspace,
                node_id: info.node_id,
            })
        }
        .await;
        match result {
            Ok(info) => Ok(Self(Arc::new(Inner {
                client,
                info,
                closed: OnceCell::new(),
            }))),
            Err(error) => {
                client.close().await;
                Err(error)
            }
        }
    }

    pub fn info(&self) -> DaemonInfo {
        self.0.info.clone()
    }
    /// A display capability from the original IPC handshake, not a mutation authorization.
    pub fn can_manage_project(&self, project: &ProjectRef) -> bool {
        !self.0.client.lifetime().is_cancelled() && project.execution_node_id == self.0.info.node_id
    }

    /// Persist reader selection on the daemon after it validates the published SourceDTO.
    /// This does not register a source, create a body, or acknowledge body synchronization.
    pub async fn select_body(&self, item_id: String) -> Result<()> {
        let rpc = self.rpc()?;
        self.call(async {
            rpc.select_body(wire::SelectBodyRequest {
                workspace: self.0.info.workspace.clone(),
                item_id,
                ..Default::default()
            })
            .await?;
            Ok(())
        })
        .await
    }

    /// Probe the current daemon without changing the library's original node
    /// identity. Reusing a socket path for another database requires reopening
    /// the product library, never an automatic mutation replay.
    pub async fn describe(&self) -> Result<DaemonInfo> {
        let rpc = self.rpc()?;
        let value = self
            .call(async {
                Ok(rpc
                    .describe(wire::Scope {
                        workspace: self.0.info.workspace.clone(),
                        ..Default::default()
                    })
                    .await?
                    .into_owned())
            })
            .await?;
        if value.workspace != self.0.info.workspace {
            return Err(ConnectError::permission_denied("daemon workspace changed"));
        }
        if value.node_id != self.0.info.node_id {
            return Err(ConnectError::failed_precondition(
                "daemon node identity changed",
            ));
        }
        Ok(self.info())
    }
    pub fn platform_client(&self) -> Client {
        self.0.client.clone()
    }
    pub fn catalog(&self) -> DocumentCatalog {
        // The identity was validated during the mandatory handshake.
        DocumentCatalog::new(self.platform_client(), self.0.info.workspace.clone())
            .expect("validated daemon workspace")
    }

    fn rpc(&self) -> Result<wire::SourceControlClient<Transport>> {
        if self.0.client.lifetime().is_cancelled() {
            return Err(closed());
        }
        let (transport, config) = self.0.client.connection().ok_or_else(closed)?;
        Ok(wire::SourceControlClient::new(
            transport,
            config.with_default_max_message_size(MAX_CONTROL_BYTES),
        ))
    }

    async fn call<T>(&self, future: impl std::future::Future<Output = Result<T>>) -> Result<T> {
        self.0
            .client
            .run(async { weft_core::timeout(Duration::from_secs(30), future).await? })
            .await
    }

    pub async fn register_project(
        &self,
        command_id: String,
        title: String,
        root: String,
    ) -> Result<ProjectRef> {
        component(&command_id)?;
        let rpc = self.rpc()?;
        let value = self
            .call(async {
                Ok(rpc
                    .register_project(wire::RegisterProjectRequest {
                        workspace: self.0.info.workspace.clone(),
                        command_id,
                        title,
                        root,
                        ..Default::default()
                    })
                    .await?
                    .into_owned())
            })
            .await?;
        Ok(ProjectRef {
            project_id: value.project_id,
            execution_node_id: value.execution_node_id,
            title: value.title,
            item_id: value.item_id,
        })
    }

    pub async fn select(
        &self,
        project_id: String,
        relative_path: String,
        kind: SelectionKind,
    ) -> Result<Selection> {
        let rpc = self.rpc()?;
        let value = self
            .call(async {
                Ok(rpc
                    .select(wire::SelectRequest {
                        workspace: self.0.info.workspace.clone(),
                        project_id,
                        relative_path,
                        directory: kind == SelectionKind::Directory,
                        ..Default::default()
                    })
                    .await?
                    .into_owned())
            })
            .await?;
        Ok(selection(value))
    }

    pub async fn deselect(&self, selection_id: String) -> Result<()> {
        let rpc = self.rpc()?;
        self.call(async {
            rpc.deselect(wire::DeselectRequest {
                workspace: self.0.info.workspace.clone(),
                selection_id,
                ..Default::default()
            })
            .await?;
            Ok(())
        })
        .await
    }

    pub async fn selections(&self) -> Result<Vec<Selection>> {
        let rpc = self.rpc()?;
        let value = self
            .call(async {
                Ok(rpc
                    .selections(wire::Scope {
                        workspace: self.0.info.workspace.clone(),
                        ..Default::default()
                    })
                    .await?
                    .into_owned())
            })
            .await?;
        if value.entries.len() > 256 {
            return Err(ConnectError::resource_exhausted(
                "selection response exceeds limit",
            ));
        }
        Ok(value.entries.into_iter().map(selection).collect())
    }

    /// Includes first-publication failures absent from the replicated catalog.
    pub async fn local_sources(
        &self,
        project_id: String,
        after: String,
        limit: u32,
    ) -> Result<Page<LocalSource>> {
        page_limit(limit)?;
        let rpc = self.rpc()?;
        let value = self
            .call(async {
                Ok(rpc
                    .sources(wire::SourcesRequest {
                        workspace: self.0.info.workspace.clone(),
                        project_id,
                        after,
                        limit,
                        ..Default::default()
                    })
                    .await?
                    .into_owned())
            })
            .await?;
        if value.entries.len() > limit as usize {
            return Err(ConnectError::resource_exhausted(
                "source response exceeds limit",
            ));
        }
        let entries = value
            .entries
            .into_iter()
            .map(|s| {
                let status = match (s.status.as_str(), s.problem.as_str()) {
                    ("Ready", "") => SourceStatus::Ready,
                    ("Missing", "") => SourceStatus::Missing,
                    ("Deselected", "") => SourceStatus::Deselected,
                    ("Failed", problem) => SourceStatus::Failed(
                        serde_json::from_value(serde_json::Value::String(problem.into())).map_err(
                            |_| ConnectError::failed_precondition("invalid source problem"),
                        )?,
                    ),
                    _ => return Err(ConnectError::failed_precondition("invalid source status")),
                };
                if !s.relative_path.is_empty() {
                    relative(&s.relative_path)?;
                }
                Ok(LocalSource {
                    source_id: s.source_id,
                    project_id: s.project_id,
                    selection_id: s.selection_id,
                    relative_path: s.relative_path,
                    item_id: (!s.item_id.is_empty()).then_some(s.item_id),
                    status,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Page {
            entries,
            next_cursor: (!value.next_cursor.is_empty()).then_some(value.next_cursor),
        })
    }

    pub fn source_changes(&self) -> futures::stream::BoxStream<'static, Result<SourceChange>> {
        let client = self.clone();
        self.0.client.shared_watch(async move {
            let mut response = client
                .rpc()?
                .watch_sources(wire::Scope {
                    workspace: client.0.info.workspace.clone(),
                    ..Default::default()
                })
                .await?;
            Ok(Box::pin(async_stream::try_stream! {
                while let Some(value) = response.message().await? {
                    yield SourceChange { revision: value.to_owned_message().revision };
                }
            })
                as futures::stream::BoxStream<
                    'static,
                    Result<SourceChange>,
                >)
        })
    }

    /// Idempotent local draining; a failed close remains observable. Unix HTTP
    /// has no remote cleanup ACK and this operation does not stop the daemon.
    pub async fn close(&self) -> Result<()> {
        self.0.client.lifetime().cancel();
        self.0
            .closed
            .get_or_init(|| async {
                let _remote_ack = self.0.client.close().await;
                let stats = &self.0.client.stats;
                if stats.calls.load(std::sync::atomic::Ordering::Acquire) == 0
                    && stats.watches.load(std::sync::atomic::Ordering::Acquire) == 0
                {
                    Ok(())
                } else {
                    Err(ConnectError::unavailable("daemon client did not drain"))
                }
            })
            .await
            .clone()
    }
}

fn closed() -> ConnectError {
    ConnectError::failed_precondition("daemon client is closed")
}
fn selection(value: wire::Selection) -> Selection {
    Selection {
        id: value.id,
        project_id: value.project_id,
        relative_path: value.relative_path,
        kind: if value.directory {
            SelectionKind::Directory
        } else {
            SelectionKind::File
        },
        selected: value.selected,
    }
}
