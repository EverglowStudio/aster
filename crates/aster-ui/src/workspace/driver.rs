use super::*;
use crate::pages::ReadOwner;
use aster_core::ItemDocumentSession;
use futures::{StreamExt, future, stream::BoxStream};
use std::time::Duration;
use weft_core::{CancellationToken, ErrorCode, items::GetItem};

/// Published metadata is the only authorization for opening a document here.
pub async fn publication(catalog: &DocumentCatalog, item_id: String) -> Result<SourceDTO> {
    let item = catalog
        .platform_client()
        .item_get(GetItem {
            space: catalog.space(),
            item_id,
        })
        .await?;
    aster_client::source_from_item(&item)?
        .ok_or_else(|| UiError::new("NotFound", "The published document is unavailable."))
}

pub async fn open_publication(
    catalog: &DocumentCatalog,
    daemon: Option<&DaemonClient>,
    item_id: String,
) -> Result<ItemDocumentSession> {
    acquire(catalog, daemon, item_id, &mut false).await
}

// Once a selection has been attempted, even a lost reply can only lead to an
// observation. The user can explicitly select or reload to request it again.
async fn acquire(
    catalog: &DocumentCatalog,
    daemon: Option<&DaemonClient>,
    item_id: String,
    attempted: &mut bool,
) -> Result<ItemDocumentSession> {
    if let Some(daemon) = daemon {
        daemon.describe().await?;
    }
    publication(catalog, item_id.clone()).await?;
    let workspace = catalog.space().workspace_id;
    let client = catalog.platform_client();
    if std::mem::replace(attempted, true) {
        ItemDocumentSession::open(client, workspace, item_id).await
    } else if let Some(daemon) = daemon {
        daemon.select_body(item_id.clone()).await?;
        ItemDocumentSession::open(client, workspace, item_id).await
    } else {
        ItemDocumentSession::open_selected(client, workspace, item_id).await
    }
}

#[derive(Clone)]
struct Source {
    catalog: DocumentCatalog,
    daemon: Option<DaemonClient>,
}

impl Source {
    async fn load(&self, position: Position, selected: Option<String>) -> Result<Found> {
        let projects = self.catalog.projects(position.projects, MAX_PAGE).await?;
        let mut lists = Listings {
            projects: projects.entries,
            next_project: projects.next_cursor,
            ..Listings::default()
        };
        if let Some(id) = position.project {
            let item = self
                .catalog
                .platform_client()
                .item_get(GetItem {
                    space: self.catalog.space(),
                    item_id: id.clone(),
                })
                .await?;
            let project = aster_client::project_from_item(&item)?
                .ok_or_else(|| UiError::new("NotFound", "Project unavailable."))?;
            let sources = self.catalog.sources(id, position.sources, MAX_PAGE).await?;
            lists.sources = sources.entries;
            lists.next_source = sources.next_cursor;
            if let Some(daemon) = self
                .daemon
                .as_ref()
                .filter(|daemon| daemon.can_manage_project(&project))
            {
                lists.can_manage = true;
                lists.selections = daemon
                    .selections()
                    .await?
                    .into_iter()
                    .filter(|row| row.selected && row.project_id == project.project_id)
                    .collect();
                let local = daemon
                    .local_sources(project.project_id.clone(), position.local, MAX_PAGE)
                    .await?;
                lists.local = local.entries;
                lists.next_local = local.next_cursor;
            }
            lists.project = Some(project);
        }
        let selected = match selected {
            Some(id) => Some(publication(&self.catalog, id).await?),
            None => None,
        };
        Ok(Found::Listed(Arc::new(lists), selected))
    }

    async fn read(&self, request: Read) -> Result<Found> {
        if let Some(daemon) = &self.daemon {
            daemon.describe().await?;
        }
        match request {
            Read::List(position, selected) => self.load(position, selected).await,
            Read::Link(link) => {
                match self
                    .catalog
                    .resolve_document_link(link.item, link.href, link.after, MAX_PAGE)
                    .await
                {
                    Ok(page) => Ok(Found::Links(page)),
                    Err(error) if error.code == ErrorCode::Aborted => Ok(Found::Changed),
                    Err(error) => Err(error.into()),
                }
            }
            Read::Source(id) => publication(&self.catalog, id).await.map(Found::Source),
        }
    }
}

/// Independent watches and sealed, single-reader ownership for a library view.
pub struct Workspace {
    pages: Arc<Pages<Browser>>,
    done: crate::Completion,
    stop: CancellationToken,
    grant: Option<DaemonClient>,
    pub metrics: UiMetrics,
}

impl Workspace {
    /// A replicated catalog never authorizes local source management.
    pub fn open(catalog: DocumentCatalog) -> Self {
        Self::start(Source {
            catalog,
            daemon: None,
        })
    }

    /// Only this daemon's own catalog may use its original IPC capability.
    pub fn open_local(daemon: DaemonClient) -> Self {
        Self::start(Source {
            catalog: daemon.catalog(),
            daemon: Some(daemon),
        })
    }

    fn start(source: Source) -> Self {
        let metrics = UiMetrics::new();
        let pages = Arc::new(Pages::new(Browser::default(), metrics.clone()));
        let grant = source.daemon.clone();
        let stop = CancellationToken::new();
        pages.send(Intent::Refresh);
        let done = crate::Completion::spawn(
            stop.clone(),
            Box::pin(run(source, pages.clone(), stop.clone(), metrics.clone())),
            crate::task_lost,
        );
        Self {
            pages,
            done,
            stop,
            grant,
            metrics,
        }
    }

    pub(crate) fn management(&self) -> Result<&DaemonClient> {
        if self.stop.is_cancelled() || self.current().closed {
            return Err(UiError::closed());
        }
        self.grant.as_ref().ok_or_else(|| {
            UiError::new(
                "PermissionDenied",
                "Source controls require the workspace's local daemon.",
            )
        })
    }

    pub fn states(&self) -> BoxStream<'static, WorkspaceState> {
        self.pages.states(|v| v.closed)
    }
    pub fn current(&self) -> WorkspaceState {
        self.pages.current()
    }
    pub fn resume(&self, project: String, document: Option<String>) {
        self.pages.send(Intent::Resume(project, document));
    }
    pub fn refresh(&self) {
        self.pages.send(Intent::Refresh);
    }
    pub fn next_projects(&self) {
        self.pages.send(Intent::NextProjects);
    }
    pub fn project(&self, item: Option<String>) {
        self.pages.send(Intent::Project(item));
    }
    pub fn next_sources(&self) {
        self.pages.send(Intent::NextSources);
    }
    pub fn next_local(&self) {
        self.pages.send(Intent::NextLocal);
    }
    pub fn document(&self, item: Option<String>) {
        self.pages.send(Intent::Document(item));
    }
    pub fn reload(&self) {
        self.pages.send(Intent::Reload);
    }
    pub fn follow(&self, scope: u64, href: String) {
        self.pages.send(Intent::Follow(scope, href));
    }
    pub async fn close(&self) -> Result<()> {
        self.done.close().await
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        self.done.shutdown();
    }
}

async fn run(
    source: Source,
    pages: Arc<Pages<Browser>>,
    stop: CancellationToken,
    metrics: UiMetrics,
) -> Result<()> {
    let parent = source.catalog.platform_client().lifetime();
    let mut active = None;
    let mut owner = ReadOwner::default();
    tokio::select! {
        biased;
        _ = stop.cancelled() => (),
        _ = parent.cancelled() => (),
        _ = observe(&source,&pages) => (),
        _ = read(&source,&pages,&mut owner) => (),
        _ = document(&source,&pages,&mut active) => (),
    }
    if let Err(error) = owner.finish().await {
        pages.send(Intent::Cleanup(error));
    }
    if let Some(reader) = active
        && let Err(error) = reader.close().await
    {
        pages.send(Intent::Cleanup(error));
    }
    metrics.set_enabled(false);
    pages.send(Intent::Close);
    pages.current().cleanup_error.map_or(Ok(()), Err)
}

async fn observe(source: &Source, pages: &Pages<Browser>) {
    let mut changes = crate::observation::catalog(source.catalog.clone(), source.daemon.clone());
    let mut sources = source
        .daemon
        .clone()
        .map(crate::observation::sources)
        .unwrap_or_else(|| Box::pin(futures::stream::pending()));
    let mut previous = None;
    loop {
        tokio::select! {
            Some(value) = changes.next() => match value {
                Ok(value) => {
                    let revision = (value.epoch,value.change_head,value.head,value.pending);
                    if previous.as_ref() != Some(&revision) {
                        previous = Some(revision);
                        pages.send(Intent::Refresh);
                    }
                }
                Err(error) => {previous = None;pages.send(Intent::Failed(error.into()));}
            },
            Some(value) = sources.next() => match value {
                Ok(_) => {pages.send(Intent::Refresh);}
                Err(error) => {pages.send(Intent::Failed(error.into()));}
            },
            else => return,
        }
    }
}

async fn read(source: &Source, pages: &Pages<Browser>, owner: &mut ReadOwner) {
    let mut reads = pages.reads();
    while reads.changed().await.is_ok() {
        let Some((id, request)) = reads.borrow_and_update().clone() else {
            continue;
        };
        tokio::select! {
            biased;
            _ = reads.changed() => reads.mark_changed(),
            reply = owner.run(source.read(request)) => pages.receive(id,reply),
        }
    }
}

/// Resource owner for one active reader and one cancellable recovery delay.
/// A scope change at any await invalidates the captured source before reopening.
async fn document(
    source: &Source,
    pages: &Pages<Browser>,
    active: &mut Option<ItemDocumentSession>,
) {
    let mut scopes = Box::pin(
        pages
            .states(|v| v.closed)
            .scan(None, |previous, view| {
                let changed = *previous != Some(view.scope);
                *previous = Some(view.scope);
                future::ready(Some(changed.then_some((view.scope, view.selected))))
            })
            .filter_map(future::ready),
    );
    let mut selection = scopes.next().await;
    'selection: while let Some((scope, selected)) = selection.take() {
        if let Some(reader) = active.as_ref()
            && let Err(error) = reader.close().await
        {
            pages.send(Intent::Cleanup(error));
        }
        *active = None;
        let Some(selected) = selected else {
            selection = scopes.next().await;
            continue;
        };
        let item = selected.item_id;
        let mut attempted = false;
        loop {
            let open = acquire(
                &source.catalog,
                source.daemon.as_ref(),
                item.clone(),
                &mut attempted,
            );
            let opened = tokio::select! {
                biased;
                next = scopes.next() => {selection=next;continue 'selection;},
                result = open => result,
            };
            match opened {
                Ok(reader) => {
                    let mut values = Box::pin(reader.changes());
                    *active = Some(reader);
                    loop {
                        let update = tokio::select! {
                            biased;
                            next = scopes.next() => {selection=next;continue 'selection;},
                            value = values.next() => value.map(Arc::new).ok_or_else(||UiError::new("Unavailable","Document reader stopped.")),
                        };
                        if pages
                            .send(Intent::Observed(scope, update))
                            .contains(&Fact::Recover)
                        {
                            break;
                        }
                    }
                    drop(values);
                    if let Some(reader) = active.as_ref()
                        && let Err(error) = reader.close().await
                    {
                        pages.send(Intent::Cleanup(error));
                    }
                    *active = None;
                }
                Err(error) => {
                    pages.send(Intent::Observed(scope, Err(error)));
                }
            }
            tokio::select! {
                biased;
                next = scopes.next() => {selection=next;continue 'selection;},
                _ = weft_core::sleep(Duration::from_secs(1)) => (),
            }
        }
    }
}
