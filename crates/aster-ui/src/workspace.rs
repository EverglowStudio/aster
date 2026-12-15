//! Read-only project navigation, live publication pages and document selection.
//! Only the original daemon capability can manage sources.
mod driver;
pub use driver::{Workspace, open_publication, publication};

use crate::{pages::Pages, *};
use aster_client::{
    DaemonClient, DocumentCatalog, LocalSource, Page, ProjectRef, Selection, SourceDTO,
};
use aster_core::ItemDocumentUiState;
use rust_state::{Context, Feature, Input, Step, TaskId};
use std::sync::Arc;

#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct Listings {
    pub projects: Vec<ProjectRef>,
    pub next_project: Option<String>,
    pub project: Option<ProjectRef>,
    pub sources: Vec<SourceDTO>,
    pub next_source: Option<String>,
    pub local: Vec<LocalSource>,
    pub next_local: Option<String>,
    pub selections: Vec<Selection>,
    pub can_manage: bool,
}

impl Listings {
    fn contains(&self, source: &SourceDTO) -> bool {
        self.project.as_ref().is_some_and(|project| {
            source.project_id == project.project_id
                && source.source_node_id == project.execution_node_id
        })
    }
}

#[derive(Clone, Debug, Default)]
pub struct WorkspaceState {
    pub lists: Arc<Listings>,
    pub selected: Option<SourceDTO>,
    pub document: Option<Arc<ItemDocumentUiState>>,
    pub scope: u64,
    pub loading: bool,
    pub closed: bool,
    pub error: Option<UiError>,
    pub reader_error: Option<UiError>,
    pub cleanup_error: Option<UiError>,
}

#[derive(Clone, Debug, PartialEq, Eq, Default)]
struct Position {
    projects: String,
    sources: String,
    local: String,
    project: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Link {
    item: String,
    href: String,
    after: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Read {
    List(Position, Option<String>),
    Link(Link),
    Source(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Found {
    Listed(Arc<Listings>, Option<SourceDTO>),
    Links(Page<aster_core::ItemBodyKey>),
    Source(SourceDTO),
    Changed,
}

#[derive(Clone)]
enum Intent {
    Resume(String, Option<String>),
    Refresh,
    NextProjects,
    Project(Option<String>),
    NextSources,
    NextLocal,
    Document(Option<String>),
    Reload,
    Follow(u64, String),
    Observed(u64, Result<Arc<ItemDocumentUiState>>),
    Failed(UiError),
    Cleanup(UiError),
    Close,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fact {
    Listed,
    Navigated,
    Recover,
}

#[derive(Default)]
struct Browser {
    view: WorkspaceState,
    position: Position,
    restoring: Option<String>,
    reading: Option<TaskId>,
    link: Option<Link>,
}

impl Browser {
    fn select(&mut self, value: Option<SourceDTO>) {
        self.link = None;
        self.restoring = None;
        self.view.scope += 1;
        self.view.document = None;
        self.view.reader_error = None;
        self.view.selected = value;
    }

    fn list(&mut self, cx: &mut Context<Read, Fact>) {
        let source = self
            .view
            .selected
            .as_ref()
            .map(|v| v.item_id.clone())
            .or_else(|| self.restoring.clone());
        self.view.loading = true;
        cx.run_latest(&mut self.reading, Read::List(self.position.clone(), source));
    }

    fn complete(&mut self, reply: &Result<Found>, cx: &mut Context<Read, Fact>) {
        self.reading = None;
        self.view.error = None;
        match reply {
            Ok(Found::Listed(lists, source)) => {
                self.view.lists = lists.clone();
                let selected = source.clone().filter(|source| lists.contains(source));
                if source.is_some() && selected.is_none() {
                    self.view.error = Some(UiError::new(
                        "PermissionDenied",
                        "Document belongs to another project.",
                    ));
                }
                self.restoring = None;
                if self.view.selected.as_ref().map(|v| &v.item_id)
                    != selected.as_ref().map(|v| &v.item_id)
                {
                    self.select(selected);
                } else {
                    self.view.selected = selected;
                }
                cx.fact(Fact::Listed);
            }
            Ok(Found::Source(source)) => {
                if self.view.lists.contains(source) {
                    self.select(Some(source.clone()));
                    cx.fact(Fact::Navigated);
                } else {
                    self.link = None;
                    self.view.error = Some(UiError::new(
                        "PermissionDenied",
                        "The link belongs to another project.",
                    ));
                }
            }
            Ok(Found::Changed) => {
                if let Some(link) = &mut self.link {
                    link.after.clear();
                }
            }
            Ok(Found::Links(page)) => {
                if let Some(target) = page.entries.first() {
                    cx.run_latest(&mut self.reading, Read::Source(target.item_id.clone()));
                } else if let Some(next) = &page.next_cursor {
                    if let Some(link) = &mut self.link {
                        link.after = next.clone();
                    }
                } else {
                    self.link = None;
                    self.view.error = Some(UiError::new(
                        "NotFound",
                        "This link does not refer to a published document in the selected project.",
                    ));
                }
            }
            Err(error) => {
                self.link = None;
                self.view.error = Some(error.clone());
            }
        }
        if self.reading.is_none()
            && let Some(link) = &self.link
        {
            cx.run_latest(&mut self.reading, Read::Link(link.clone()));
        }
        self.view.loading = self.reading.is_some();
    }
}

impl Feature for Browser {
    const SCHEMA: &'static str = "aster/workspace/v1";
    type Intent = Intent;
    type Work = Read;
    type Reply = Result<Found>;
    type View = WorkspaceState;
    type Fact = Fact;
    type Metric = UiMetric;

    fn view(&self) -> WorkspaceState {
        self.view.clone()
    }
    fn metrics(&self, _: &Input<Intent, Self::Reply>, step: &Step<Read, Fact>) -> Vec<UiMetric> {
        step.facts
            .iter()
            .map(|fact| match fact {
                Fact::Listed => UiMetric::ProjectPage,
                Fact::Navigated => UiMetric::DocumentLink,
                Fact::Recover => UiMetric::DocumentReconnecting,
            })
            .collect()
    }

    fn reduce(&mut self, input: &Input<Intent, Self::Reply>, cx: &mut Context<Read, Fact>) {
        if self.view.closed {
            return;
        }
        let intent = match input {
            Input::Receive { reply, .. } => return self.complete(reply, cx),
            Input::Send(intent) => intent,
        };
        let lists = &self.view.lists;
        match intent {
            Intent::Resume(project, document) => {
                if self.position.project.is_some() {
                    return;
                }
                self.position.project = Some(project.clone());
                self.restoring = document.clone();
            }
            Intent::Refresh => {
                self.position.projects.clear();
                self.position.sources.clear();
                self.position.local.clear();
                if let Some(link) = &mut self.link {
                    link.after.clear();
                }
            }
            Intent::Project(id) => {
                if &self.position.project == id {
                    return;
                }
                self.position = Position {
                    project: id.clone(),
                    ..Position::default()
                };
                self.select(None);
                self.view.lists = Arc::new(Listings::default());
            }
            Intent::NextProjects | Intent::NextSources | Intent::NextLocal => {
                if self.view.loading {
                    return;
                }
                let (position, next) = match intent {
                    Intent::NextProjects => (&mut self.position.projects, &lists.next_project),
                    Intent::NextSources => (&mut self.position.sources, &lists.next_source),
                    _ => (&mut self.position.local, &lists.next_local),
                };
                let Some(next) = next else {
                    return;
                };
                *position = next.clone();
            }
            Intent::Document(id) => {
                let selected = match id {
                    Some(item) => {
                        let Some(source) = lists
                            .sources
                            .iter()
                            .find(|source| &source.item_id == item && lists.contains(source))
                        else {
                            return;
                        };
                        Some(source.clone())
                    }
                    None => None,
                };
                self.select(selected);
                if !self.view.loading {
                    return;
                }
            }
            Intent::Reload => {
                if self.view.selected.is_some() {
                    self.view.scope += 1;
                    self.view.reader_error = None;
                    if self.link.take().is_some() {
                        cx.cancel_slot(&mut self.reading);
                        self.view.loading = false;
                    }
                }
                return;
            }
            Intent::Follow(scope, href) => {
                if *scope != self.view.scope || self.link.is_some() {
                    return;
                }
                let Some(source) = &self.view.selected else {
                    return;
                };
                let link = Link {
                    item: source.item_id.clone(),
                    href: href.clone(),
                    after: String::new(),
                };
                self.view.loading = true;
                self.link = Some(link.clone());
                cx.run_latest(&mut self.reading, Read::Link(link));
                return;
            }
            Intent::Observed(scope, update) => {
                if *scope != self.view.scope || self.view.selected.is_none() {
                    return;
                }
                match update {
                    Ok(state) => {
                        if self
                            .view
                            .selected
                            .as_ref()
                            .is_none_or(|source| source.item_id != state.key.item_id)
                        {
                            return;
                        }
                        if state.phase == UiPhase::Ready || state.error.is_some() {
                            self.view.reader_error = state.error.clone();
                        }
                        self.view.document = Some(state.clone());
                        if matches!(state.phase, UiPhase::Disconnected | UiPhase::Closed) {
                            cx.fact(Fact::Recover);
                        }
                    }
                    Err(error) => {
                        self.view.reader_error = Some(error.clone());
                        cx.fact(Fact::Recover);
                    }
                }
                return;
            }
            Intent::Failed(error) => {
                self.view.error = Some(error.clone());
                return;
            }
            Intent::Cleanup(error) => {
                self.view.cleanup_error.get_or_insert_with(|| error.clone());
                return;
            }
            Intent::Close => {
                cx.cancel_slot(&mut self.reading);
                let cleanup_error = self.view.cleanup_error.take();
                *self = Self::default();
                self.view.closed = true;
                self.view.cleanup_error = cleanup_error;
                return;
            }
        }
        self.list(cx);
    }
}

#[cfg(test)]
mod tests;
