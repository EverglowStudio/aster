//! Read-only project navigation, live publication pages and document selection.
//! Only the original daemon capability can manage sources.
mod driver;
pub use driver::{Workspace, open_publication, publication};

use crate::{pages::Pages, *};
use aster_client::{
    DaemonClient, DocumentCatalog, LocalSource, Page, ProjectRef, Selection, SourceDTO,
};
use aster_core::ItemDocumentUiState;
use rust_state::{Context, Feature, Input, Scope, Step, TaskId};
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

#[derive(Clone, Debug, Default, PartialEq)]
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

// A link target can contain private path text. Keep only item identity and
// the requested page in the receipt table. The link itself lives in Browser.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Expected {
    Listings(Position, Option<String>),
    Links { item: String, after: String },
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

#[derive(Clone, Default, PartialEq)]
struct Browser {
    selection: Scope<String>,
    view: WorkspaceState,
    position: Position,
    restoring: Option<String>,
    reading: Option<TaskId>,
    link: Option<Link>,
}

impl Browser {
    fn select(&mut self, value: Option<SourceDTO>, cx: &mut Context<Read, Fact>) {
        self.link = None;
        self.restoring = None;
        let item = value.as_ref().map(|source| source.item_id.clone());
        if self.selection.transition(item, cx) {
            self.view.scope = self.selection.generation();
            self.view.document = None;
            self.view.reader_error = None;
        }
        self.view.selected = value;
    }

    fn read(&mut self, request: Read, cx: &mut Context<Read, Fact>) {
        if let Some(previous) = self.reading {
            self.selection.retire(previous);
        }
        let scoped = !matches!(request, Read::List(..));
        let id = cx.run_latest(&mut self.reading, request);
        if scoped {
            self.selection.track(id);
        }
    }

    fn list(&mut self, cx: &mut Context<Read, Fact>) {
        let source = self
            .view
            .selected
            .as_ref()
            .map(|v| v.item_id.clone())
            .or_else(|| self.restoring.clone());
        self.view.loading = true;
        self.read(Read::List(self.position.clone(), source), cx);
    }

    fn complete(&mut self, reply: &Result<Found>, cx: &mut Context<Read, Fact>) {
        if let Some(id) = self.reading.take() {
            self.selection.retire(id);
        }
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
                    self.select(selected, cx);
                } else {
                    self.view.selected = selected;
                }
                cx.fact(Fact::Listed);
            }
            Ok(Found::Source(source)) => {
                if self.view.lists.contains(source) {
                    self.select(Some(source.clone()), cx);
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
                    self.read(Read::Source(target.item_id.clone()), cx);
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
            self.read(Read::Link(link.clone()), cx);
        }
        self.view.loading = self.reading.is_some();
    }
}

impl Feature for Browser {
    const SCHEMA: &'static str = "aster/workspace/v2";
    type Intent = Intent;
    type Work = Read;
    type Reply = Result<Found>;
    type ExpectedReply = Expected;
    type View = WorkspaceState;
    type Fact = Fact;
    type Metric = UiMetric;

    fn expected(work: &Read) -> Expected {
        match work {
            Read::List(position, source) => Expected::Listings(position.clone(), source.clone()),
            Read::Link(link) => Expected::Links {
                item: link.item.clone(),
                after: link.after.clone(),
            },
            Read::Source(item) => Expected::Source(item.clone()),
        }
    }

    fn accepts(&self, id: TaskId, expected: &Expected, result: &Self::Reply) -> bool {
        if self.reading != Some(id) || self.view.closed {
            return false;
        }
        let Ok(found) = result else { return true };
        match (expected, found) {
            (Expected::Listings(position, requested), Found::Listed(lists, source)) => {
                position == &self.position
                    && lists.project.as_ref().map(|p| &p.item_id) == position.project.as_ref()
                    && source.as_ref().map(|s| &s.item_id) == requested.as_ref()
            }
            (Expected::Links { item, after }, Found::Links(_) | Found::Changed) => {
                self.selection.key() == Some(item)
                    && self
                        .link
                        .as_ref()
                        .is_some_and(|link| &link.item == item && &link.after == after)
            }
            (Expected::Source(item), Found::Source(source)) => {
                item == &source.item_id && self.link.is_some()
            }
            _ => false,
        }
    }

    fn check(&self) -> std::result::Result<(), &'static str> {
        if self.view.scope != self.selection.generation()
            || self.selection.key() != self.view.selected.as_ref().map(|s| &s.item_id)
            || self
                .view
                .document
                .as_ref()
                .is_some_and(|d| Some(&d.key.item_id) != self.selection.key())
        {
            return Err("workspace.selection");
        }
        if self.view.loading != self.reading.is_some() {
            return Err("workspace.reading");
        }
        Ok(())
    }

    fn view(&self) -> WorkspaceState {
        #[cfg(test)]
        crate::pages::contract::projected();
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
                self.select(None, cx);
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
                self.select(selected, cx);
                if !self.view.loading {
                    return;
                }
            }
            Intent::Reload => {
                if let Some(source) = self.view.selected.clone() {
                    self.selection.transition(None, cx);
                    if self.link.is_some() {
                        cx.cancel_slot(&mut self.reading);
                        self.view.loading = false;
                    }
                    self.select(Some(source), cx);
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
                self.read(Read::Link(link), cx);
                return;
            }
            Intent::Observed(scope, update) => {
                if *scope != self.selection.generation() || self.selection.key().is_none() {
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
