use super::*;
use std::sync::Mutex;

#[derive(Default)]
pub(super) struct Children {
    pub(super) workspace: Option<Arc<AsterWorkspace>>,
    pub(super) readers: Vec<Weak<AsterDocumentReader>>,
    pub(super) conversations: Vec<Weak<AsterConversations>>,
}

impl Children {
    pub(super) fn close_before(
        children: Arc<Mutex<Self>>,
        opening: Arc<tokio::sync::RwLock<()>>,
        operation: impl Future<Output = Result<(), AsterError>> + Send + 'static,
    ) -> Arc<LibraryClose> {
        LibraryClose::new(async move {
            let _drained = opening.write().await;
            let children = std::mem::take(&mut *children.lock().unwrap());
            let mut result = Ok(());
            if let Some(workspace) = children.workspace {
                result = workspace.close().await;
            }
            for reader in children.readers.into_iter().filter_map(|r| r.upgrade()) {
                result = result.and(reader.close().await);
            }
            for view in children
                .conversations
                .into_iter()
                .filter_map(|r| r.upgrade())
            {
                result = result.and(view.close().await);
            }
            result.and(operation.await)
        })
    }
}

#[derive(Clone, Debug, uniffi::Record)]
pub struct LibraryWorkspaceState {
    pub projects: LibraryProjectPage,
    pub project: Option<LibraryProject>,
    pub sources: LibrarySourcePage,
    pub local: LibraryLocalSourcePage,
    pub selections: Vec<LibrarySelection>,
    pub can_manage: bool,
    pub selected: Option<LibrarySource>,
    pub scope: u64,
    pub document: Option<DocumentReadState>,
    pub connection: LibraryConnection,
    /// A stopped route worker or rejected daemon session needs a new library.
    pub requires_reopen: bool,
    pub loading: bool,
    pub closed: bool,
    pub error: Option<DocumentErrorInfo>,
    pub reader_error: Option<DocumentErrorInfo>,
    pub cleanup_error: Option<DocumentErrorInfo>,
}

impl LibraryWorkspaceState {
    fn project(state: &aster_ui::WorkspaceState, connection: &LibraryConnection) -> Self {
        let lists = &state.lists;
        Self {
            projects: LibraryProjectPage {
                entries: lists.projects.clone(),
                next_cursor: lists.next_project.clone(),
            },
            project: lists.project.clone(),
            sources: LibrarySourcePage {
                entries: lists.sources.iter().cloned().map(Into::into).collect(),
                next_cursor: lists.next_source.clone(),
            },
            local: LibraryLocalSourcePage {
                entries: lists.local.iter().cloned().map(Into::into).collect(),
                next_cursor: lists.next_local.clone(),
            },
            selections: lists.selections.clone(),
            can_manage: lists.can_manage,
            selected: state.selected.clone().map(Into::into),
            scope: state.scope,
            document: state.document.as_ref().map(|document| {
                DocumentReadState::project(document.as_ref().clone().into(), connection)
            }),
            connection: connection.clone(),
            requires_reopen: connection.phase == LibraryConnectionPhase::Failed,
            loading: state.loading,
            closed: state.closed,
            error: state.error.clone(),
            reader_error: state.reader_error.clone(),
            cleanup_error: state.cleanup_error.clone(),
        }
    }
}

/// Only item identities survive a foreground transition. A different library
/// must not restore a project from the previous account or execution node.
#[derive(uniffi::Object)]
pub struct AsterReadingPosition {
    owner: (String, String, bool),
    project: String,
    document: Option<String>,
}

impl AsterLibrary {
    fn reading_owner(&self) -> (String, String, bool) {
        let (node, local) = if let Some(daemon) = &self.daemon {
            (daemon.info().node_id, true)
        } else {
            (
                self.mobile
                    .as_ref()
                    .expect("mobile library")
                    .commands
                    .target()
                    .node_id,
                false,
            )
        };
        (self.catalog.space().workspace_id, node, local)
    }
}

#[derive(uniffi::Object)]
pub struct AsterWorkspace {
    pub(super) inner: aster_ui::Workspace,
    library: Weak<AsterLibrary>,
}

#[uniffi::export]
impl AsterLibrary {
    pub fn workspace(self: Arc<Self>) -> Result<Arc<AsterWorkspace>, AsterError> {
        let mut children = self.children.lock().unwrap();
        self.ensure_open()?;
        if children
            .workspace
            .as_ref()
            .is_some_and(|workspace| workspace.inner.current().closed)
        {
            children.workspace = None;
        }
        let workspace = children.workspace.get_or_insert_with(|| {
            Arc::new(AsterWorkspace {
                inner: match &self.daemon {
                    Some(daemon) => aster_ui::Workspace::open_local(daemon.clone()),
                    None => aster_ui::Workspace::open(self.catalog.clone()),
                },
                library: Arc::downgrade(&self),
            })
        });
        Ok(workspace.clone())
    }
}

#[uniffi::export]
impl AsterWorkspace {
    pub fn states(&self) -> BoxStream<'static, Result<LibraryWorkspaceState, AsterError>> {
        let Some(library) = self.library.upgrade() else {
            return Box::pin(stream::empty());
        };
        let mut connections = library.connection_states().fuse();
        let mut states = self.inner.states();
        Box::pin(async_stream::try_stream! {
            let Some(mut state) = states.next().await else { return; };
            let mut connection = LibraryConnection::local();
            yield LibraryWorkspaceState::project(&state,&connection);
            while !state.closed {
                let update = tokio::select! {
                    biased;
                    value = states.next() => {
                        let Some(value) = value else { break; };
                        state = value;
                        None
                    }
                    Some(value) = connections.next() => Some(value),
                };
                if let Some(value) = update {
                    let next = value?;
                    if next == connection { continue; }
                    connection = next;
                }
                let frame = LibraryWorkspaceState::project(&state,&connection);
                let terminal = frame.requires_reopen;
                yield frame;
                if terminal { break; }
            }
        })
    }

    pub fn position(&self) -> Option<Arc<AsterReadingPosition>> {
        let view = self.inner.current();
        Some(Arc::new(AsterReadingPosition {
            owner: self.library.upgrade()?.reading_owner(),
            project: view.lists.project.as_ref()?.item_id.clone(),
            document: view.selected.map(|s| s.item_id),
        }))
    }

    pub fn resume(&self, position: Arc<AsterReadingPosition>) {
        if self
            .library
            .upgrade()
            .is_some_and(|l| l.reading_owner() == position.owner)
        {
            self.inner
                .resume(position.project.clone(), position.document.clone());
        }
    }

    pub fn refresh(&self) {
        self.inner.refresh();
    }
    pub fn next_projects(&self) {
        self.inner.next_projects();
    }
    pub fn select_project(&self, item_id: Option<String>) {
        self.inner.project(item_id);
    }
    pub fn next_sources(&self) {
        self.inner.next_sources();
    }
    pub fn next_local_sources(&self) {
        self.inner.next_local();
    }
    pub fn select_document(&self, item_id: Option<String>) {
        self.inner.document(item_id);
    }
    pub fn reload(&self) {
        self.inner.reload();
    }
    pub fn follow(&self, scope: u64, href: String) {
        self.inner.follow(scope, href);
    }
    pub async fn close(&self) -> Result<(), AsterError> {
        self.inner.close().await.map_err(Into::into)
    }
}
