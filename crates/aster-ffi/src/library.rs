//! Read-only product sessions and a separate, local-only source control capability.
use crate::{
    mobile::{CloseResult, LibraryClose, MobileRuntime, close_result, failure, route_error},
    *,
};
use aster_client::{DaemonClient, DocumentCatalog};
use futures::{StreamExt, future, stream};
use std::sync::{
    Arc, Weak,
    atomic::{AtomicBool, Ordering},
};
use uniffi::async_runtime::BoxStream;
use weft_core::{
    CancellationToken,
    client::Client,
    items::GetItem,
    peer::{DiscoveryEvent, DiscoveryKind},
};

#[derive(uniffi::Object)]
pub struct AsterLibrary {
    client: Client,
    catalog: DocumentCatalog,
    mobile: Option<MobileRuntime>,
    daemon: Option<DaemonClient>,
    closing: AtomicBool,
    closed: Arc<LibraryClose>,
}

impl AsterLibrary {
    pub(crate) fn conversation_context(&self) -> Result<(Client, String), AsterError> {
        self.ensure_open()?;
        Ok((self.client.clone(), self.catalog.space().workspace_id))
    }

    pub(crate) fn command_daemon(&self) -> Option<DaemonClient> {
        self.daemon.clone()
    }

    pub(crate) fn command_runtime(&self) -> Option<Arc<aster_ui::CommandRuntime>> {
        self.mobile.as_ref().map(|mobile| mobile.commands.clone())
    }

    fn ensure_open(&self) -> Result<(), AsterError> {
        if self.closing.load(Ordering::Acquire) {
            return Err(aster_ui::UiError::closed().into());
        }
        Ok(())
    }
}

#[uniffi::export]
impl AsterLibrary {
    #[uniffi::constructor]
    pub async fn open_mobile(
        database_url: String,
        workspace_id: String,
        configuration_path: String,
    ) -> Result<Arc<Self>, AsterError> {
        let mobile = MobileRuntime::open(&database_url, &workspace_id, &configuration_path).await?;
        let client = mobile.client.clone();
        let catalog = match DocumentCatalog::new(client.clone(), workspace_id) {
            Ok(catalog) => catalog,
            Err(error) => {
                let _ = mobile.close().await;
                return Err(error.into());
            }
        };
        Ok(Arc::new(Self {
            client,
            catalog,
            closed: mobile.closed.clone(),
            mobile: Some(mobile),
            daemon: None,
            closing: AtomicBool::new(false),
        }))
    }

    pub async fn projects(
        &self,
        after: String,
        limit: u32,
    ) -> Result<LibraryProjectPage, AsterError> {
        self.verify_daemon().await?;
        let page = self.catalog.projects(after, limit).await?;
        Ok(LibraryProjectPage {
            entries: page.entries.into_iter().map(Into::into).collect(),
            next_cursor: page.next_cursor,
        })
    }

    pub async fn sources(
        &self,
        project_item_id: String,
        after: String,
        limit: u32,
    ) -> Result<LibrarySourcePage, AsterError> {
        self.verify_daemon().await?;
        let page = self.catalog.sources(project_item_id, after, limit).await?;
        Ok(LibrarySourcePage {
            entries: page.entries.into_iter().map(Into::into).collect(),
            next_cursor: page.next_cursor,
        })
    }

    /// Fetch one replicated source by identity; links never grant a filesystem capability.
    pub async fn source(&self, item_id: String) -> Result<LibrarySource, AsterError> {
        self.verify_daemon().await?;
        let item = self
            .client
            .item_get(GetItem {
                space: self.catalog.space(),
                item_id,
            })
            .await?;
        aster_client::source_from_item(&item)?
            .map(Into::into)
            .ok_or_else(|| failure("NotFound", "The published document is unavailable."))
    }

    pub fn changes(&self) -> BoxStream<'static, Result<LibraryChange, AsterError>> {
        // Weft's watch includes health heartbeats. Refresh metadata only for a
        // changed projection or the first snapshot after reconnecting.
        Box::pin(
            self.catalog_states()
                .scan(None, |previous, value| {
                    let changed = match value {
                        Ok(state) => {
                            let version = (
                                state.epoch.clone(),
                                state.change_head,
                                state.head,
                                state.pending,
                            );
                            if previous.as_ref() == Some(&version) {
                                None
                            } else {
                                *previous = Some(version);
                                Some(Ok(LibraryChange {
                                    head: state.head,
                                    pending: state.pending,
                                }))
                            }
                        }
                        // Connection failures have their own typed stream, not a fake catalog mutation.
                        Err(_) => {
                            *previous = None;
                            None
                        }
                    };
                    future::ready(Some(changed))
                })
                .filter_map(future::ready),
        )
    }

    /// Connected describes verified reachability, not whether body synchronization has caught up.
    pub fn connection_states(&self) -> BoxStream<'static, Result<LibraryConnection, AsterError>> {
        if let Some(mobile) = &self.mobile {
            return mobile.connection_states();
        }
        Box::pin(self.catalog_states().map(|state| {
            Ok(match state {
                Ok(_) => LibraryConnection {
                    phase: LibraryConnectionPhase::Connected,
                    route: LibraryRoute::Daemon,
                    generation: 0,
                    error: None,
                },
                Err(error) => LibraryConnection {
                    phase: if matches!(
                        error.code,
                        weft_core::ErrorCode::FailedPrecondition
                            | weft_core::ErrorCode::PermissionDenied
                    ) {
                        LibraryConnectionPhase::Failed
                    } else {
                        LibraryConnectionPhase::Reconnecting
                    },
                    route: LibraryRoute::Daemon,
                    generation: 0,
                    error: Some(aster_core::UiError::from(error).into()),
                },
            })
        }))
    }

    pub async fn open_document(
        self: Arc<Self>,
        item_id: String,
    ) -> Result<Arc<AsterDocumentReader>, AsterError> {
        // Only published documents enter the product reader. No free-form create/save entry point.
        self.source(item_id.clone()).await?;
        let workspace = self.catalog.space().workspace_id;
        let inner = if self.mobile.is_some() {
            aster_core::ItemDocumentSession::open_selected(self.client.clone(), workspace, item_id)
                .await?
        } else {
            self.daemon
                .as_ref()
                .ok_or_else(|| failure("FailedPrecondition", "The daemon reader is unavailable."))?
                .select_body(item_id.clone())
                .await?;
            aster_core::ItemDocumentSession::open(self.client.clone(), workspace, item_id).await?
        };
        Ok(Arc::new(AsterDocumentReader {
            inner,
            library: Arc::downgrade(&self),
            stop: CancellationToken::new(),
        }))
    }

    pub async fn resolve_document_link(
        &self,
        item_id: String,
        relative_href: String,
        after: String,
        limit: u32,
    ) -> Result<DocumentLinkPage, AsterError> {
        self.verify_daemon().await?;
        let page = self
            .catalog
            .resolve_document_link(item_id, relative_href, after, limit)
            .await
            .map_err(|error| {
                if error.code == weft_core::ErrorCode::Aborted {
                    failure(
                        "CatalogChanged",
                        "Document catalog changed; restart link pagination.",
                    )
                } else {
                    error.into()
                }
            })?;
        Ok(DocumentLinkPage {
            identities: page.entries.into_iter().map(Into::into).collect(),
            next_cursor: page.next_cursor,
        })
    }

    pub async fn begin_discovery(&self) -> Result<u64, AsterError> {
        self.ensure_open()?;
        self.mobile
            .as_ref()
            .ok_or_else(|| {
                failure(
                    "FailedPrecondition",
                    "Discovery belongs to the mobile library.",
                )
            })?
            .route
            .begin_discovery()
            .await
            .map_err(route_error)
    }

    /// Synchronous bounded ingress: the Apple bridge stops when Rust applies backpressure.
    pub fn discovery_event(&self, event: AppleDiscoveryEvent) -> Result<(), AsterError> {
        self.ensure_open()?;
        let route = &self
            .mobile
            .as_ref()
            .ok_or_else(|| {
                failure(
                    "FailedPrecondition",
                    "Discovery belongs to the mobile library.",
                )
            })?
            .route;
        let kind = match event.kind {
            AppleDiscoveryKind::Resolved {
                service_id,
                hostname,
                port,
                txt,
            } => {
                let event = DiscoveryEvent::bonjour_resolved(
                    event.generation,
                    event.sequence,
                    service_id,
                    &txt,
                    &hostname,
                    port,
                )
                .map_err(route_error)?;
                return route.discovery_event(event).map_err(route_error);
            }
            AppleDiscoveryKind::Removed { service_id } => DiscoveryKind::Removed { service_id },
            AppleDiscoveryKind::NetworkChanged => DiscoveryKind::NetworkChanged,
            AppleDiscoveryKind::Failed => DiscoveryKind::Failed,
        };
        route
            .discovery_event(DiscoveryEvent {
                generation: event.generation,
                sequence: event.sequence,
                kind,
            })
            .map_err(route_error)
    }

    pub async fn close(&self) -> Result<(), AsterError> {
        close_result(self.start_close()).await
    }
}

impl Drop for AsterLibrary {
    fn drop(&mut self) {
        self.start_close();
    }
}

impl AsterLibrary {
    fn start_close(&self) -> CloseResult {
        self.closing.store(true, Ordering::Release);
        self.closed.start()
    }

    async fn verify_daemon(&self) -> Result<(), AsterError> {
        self.ensure_open()?;
        if let Some(daemon) = &self.daemon {
            daemon.describe().await?;
        }
        Ok(())
    }

    fn catalog_states(
        &self,
    ) -> BoxStream<'static, Result<weft_core::items::ItemSpaceState, weft_core::ConnectError>> {
        let catalog = self.catalog.clone();
        let daemon = self.daemon.clone();
        crate::library_watch::reconnect(
            self.client.lifetime(),
            move || {
                let catalog = catalog.clone();
                let daemon = daemon.clone();
                Box::pin(async_stream::try_stream! {
                    if let Some(daemon) = daemon { daemon.describe().await?; }
                    let mut states = catalog.watch();
                    while let Some(value) = states.next().await { yield value?; }
                })
            },
            true,
        )
    }
}

#[derive(uniffi::Object)]
pub struct AsterDocumentReader {
    inner: aster_core::ItemDocumentSession,
    library: Weak<AsterLibrary>,
    stop: CancellationToken,
}

#[uniffi::export]
impl AsterDocumentReader {
    pub fn states(&self) -> BoxStream<'static, Result<DocumentReadState, AsterError>> {
        enum Update {
            Document(Box<DocumentState>),
            Connection(Result<LibraryConnection, AsterError>),
        }
        let Some(library) = self.library.upgrade() else {
            return Box::pin(stream::empty());
        };
        let documents = self
            .inner
            .states()
            .map(|value| Update::Document(Box::new(value.into())));
        let connections = library.connection_states().map(Update::Connection);
        let stop = self.stop.clone();
        let parent = library.client.lifetime();
        // Two latest projections, not an event history; subscribers own no reader/session handle.
        Box::pin(
            stream::select(documents, connections)
                .scan(
                    (None::<DocumentState>, LibraryConnection::local()),
                    |(document, connection), update| {
                        let output = match update {
                            Update::Document(value) => {
                                *document = Some(*value);
                                None
                            }
                            Update::Connection(Ok(value)) => {
                                *connection = value;
                                None
                            }
                            Update::Connection(Err(error)) => Some(Err(error)),
                        };
                        future::ready(Some(output.or_else(|| {
                            document.clone().map(|document| {
                                Ok(DocumentReadState::project(document, connection))
                            })
                        })))
                    },
                )
                .filter_map(future::ready)
                .take_until(async move {
                    future::select(Box::pin(stop.cancelled()), Box::pin(parent.cancelled())).await;
                }),
        )
    }

    pub async fn close(&self) -> Result<(), AsterError> {
        self.stop.cancel();
        self.inner.close().await.map_err(Into::into)
    }
}

impl Drop for AsterDocumentReader {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

/// Only an authenticated local IPC handshake can create this source-writing capability.
/// It is never available from the mobile library or a remote connection.
#[derive(uniffi::Object)]
pub struct AsterDaemonControl {
    library: Arc<AsterLibrary>,
}

#[uniffi::export]
impl AsterDaemonControl {
    #[uniffi::constructor]
    pub async fn connect(
        socket_path: String,
        workspace_id: String,
    ) -> Result<Arc<Self>, AsterError> {
        let daemon = DaemonClient::connect_ipc(&socket_path, workspace_id).await?;
        let closing = daemon.clone();
        let closed = LibraryClose::new(async move {
            // Unix has no remote cleanup ACK; this verifies local draining.
            closing.close().await.map_err(Into::into)
        });
        let library = Arc::new(AsterLibrary {
            client: daemon.platform_client(),
            catalog: daemon.catalog(),
            mobile: None,
            daemon: Some(daemon),
            closing: AtomicBool::new(false),
            closed,
        });
        Ok(Arc::new(Self { library }))
    }

    pub fn library(&self) -> Arc<AsterLibrary> {
        self.library.clone()
    }

    /// Read-only project capability; source mutations still validate local ownership in the daemon.
    pub fn can_manage_project(&self, project: LibraryProject) -> bool {
        !self.library.closing.load(Ordering::Acquire)
            && self.library.daemon.as_ref().is_some_and(|daemon| {
                daemon.can_manage_project(&aster_client::ProjectRef {
                    project_id: project.project_id,
                    execution_node_id: project.execution_node_id,
                    title: project.title,
                    item_id: project.item_id,
                })
            })
    }

    pub async fn register_project(
        &self,
        command_id: String,
        title: String,
        root: String,
    ) -> Result<LibraryProject, AsterError> {
        self.library.verify_daemon().await?;
        Ok(self
            .daemon()?
            .register_project(command_id, title, root)
            .await
            .map_err(aster_core::UiError::write)?
            .into())
    }

    pub async fn select(
        &self,
        project_id: String,
        relative_path: String,
        kind: LibrarySelectionKind,
    ) -> Result<LibrarySelection, AsterError> {
        self.library.verify_daemon().await?;
        Ok(self
            .daemon()?
            .select(project_id, relative_path, kind.into())
            .await
            .map_err(aster_core::UiError::write)?
            .into())
    }

    pub async fn deselect(&self, selection_id: String) -> Result<(), AsterError> {
        self.library.verify_daemon().await?;
        self.daemon()?
            .deselect(selection_id)
            .await
            .map_err(aster_core::UiError::write)
            .map_err(Into::into)
    }

    pub async fn selections(&self) -> Result<Vec<LibrarySelection>, AsterError> {
        self.library.verify_daemon().await?;
        Ok(self
            .daemon()?
            .selections()
            .await?
            .into_iter()
            .map(Into::into)
            .collect())
    }

    pub fn source_changes(&self) -> BoxStream<'static, Result<LibrarySourceChange, AsterError>> {
        match self.daemon() {
            Ok(daemon) => {
                let daemon = daemon.clone();
                Box::pin(
                    crate::library_watch::reconnect(
                        self.library.client.lifetime(),
                        move || {
                            let daemon = daemon.clone();
                            Box::pin(async_stream::try_stream! {
                                daemon.describe().await?;
                                let mut changes = daemon.source_changes();
                                while let Some(value) = changes.next().await { yield value?; }
                            })
                        },
                        false,
                    )
                    .map(|value| {
                        Ok(match value {
                            Ok(value) => LibrarySourceChange {
                                revision: Some(value.revision),
                                error: None,
                            },
                            Err(error) => LibrarySourceChange {
                                revision: None,
                                error: Some(aster_core::UiError::from(error).into()),
                            },
                        })
                    }),
                )
            }
            Err(error) => Box::pin(stream::once(future::ready(Err(error)))),
        }
    }

    pub async fn local_sources(
        &self,
        project_id: String,
        after: String,
        limit: u32,
    ) -> Result<LibraryLocalSourcePage, AsterError> {
        self.library.verify_daemon().await?;
        let page = self
            .daemon()?
            .local_sources(project_id, after, limit)
            .await?;
        Ok(LibraryLocalSourcePage {
            entries: page.entries.into_iter().map(Into::into).collect(),
            next_cursor: page.next_cursor,
        })
    }

    pub async fn close(&self) -> Result<(), AsterError> {
        self.library.close().await
    }
}

impl AsterDaemonControl {
    fn daemon(&self) -> Result<&DaemonClient, AsterError> {
        self.library.daemon.as_ref().ok_or_else(|| {
            failure(
                "PermissionDenied",
                "Source controls require the local daemon.",
            )
        })
    }
}

#[cfg(test)]
mod tests;
