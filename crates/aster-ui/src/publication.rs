//! A local source grant can register one project and select one target. Neither
//! a catalog wakeup nor an uncertain reply submits another write.
use crate::{Result, UiError, UiMetric, Workspace};
use aster_client::{DaemonClient, DaemonInfo, ProjectRef, SelectionKind};
use rust_state::{Context, Feature, Input, Step, Store, run_operation};
use std::sync::Arc;
use tokio::sync::Mutex;

pub struct SourceRequest {
    pub title: String,
    pub root: String,
    pub relative_path: String,
    pub kind: SelectionKind,
}

#[derive(Clone, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
struct Registration {
    owner: DaemonInfo,
    title: String,
    root: String,
}

#[derive(Clone, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
struct Submit {
    registration: Arc<Registration>,
    command: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Write {
    Register(String),
    Select(ProjectRef),
}
#[derive(Clone, Debug, PartialEq, Eq)]
enum Written {
    Registered(ProjectRef),
    Selected(ProjectRef),
}

#[derive(Clone, Default, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
struct Publish {
    retry: Option<Submit>,
    result: Option<Result<ProjectRef>>,
}

impl Feature for Publish {
    const SCHEMA: &'static str = "aster/publish/v1";
    type Intent = Submit;
    type Reply = Result<Written>;
    type Work = Write;
    type Fact = UiMetric;
    type Metric = UiMetric;
    type View = Option<Result<ProjectRef>>;

    fn view(&self) -> Self::View {
        self.result.clone()
    }
    fn metrics(
        &self,
        _: &Input<Submit, Self::Reply>,
        step: &Step<Write, UiMetric>,
    ) -> Vec<UiMetric> {
        step.facts.clone()
    }
    fn reduce(&mut self, input: &Input<Submit, Self::Reply>, cx: &mut Context<Write, UiMetric>) {
        match input {
            Input::Send(next) => {
                self.result = None;
                let original = self
                    .retry
                    .take()
                    .filter(|old| old.registration == next.registration)
                    .unwrap_or_else(|| next.clone());
                cx.run(Write::Register(original.command.clone()));
                self.retry = Some(original);
            }
            Input::Receive {
                reply: Ok(Written::Registered(project)),
                ..
            } => {
                cx.fact(UiMetric::SourceRegistered);
                cx.run(Write::Select(project.clone()));
            }
            Input::Receive {
                reply: Ok(Written::Selected(project)),
                ..
            } => {
                self.retry = None;
                self.result = Some(Ok(project.clone()));
                cx.fact(UiMetric::SourceSelected);
            }
            Input::Receive {
                reply: Err(error), ..
            } => {
                self.result = Some(Err(error.clone()));
                if error.code == "OutcomeUnknown" {
                    cx.fact(UiMetric::OutcomeUnknown);
                }
            }
        }
    }
}

/// Private grant data stays in memory only for an explicit retry on the same owner.
pub struct SourceDraft(Mutex<Store<Publish>>);
impl Default for SourceDraft {
    fn default() -> Self {
        Self(Mutex::new(Store::new(Publish::default())))
    }
}
impl SourceDraft {
    pub async fn publish(
        &self,
        daemon: &DaemonClient,
        workspace: &Workspace,
        request: SourceRequest,
    ) -> Result<ProjectRef> {
        let mut store = self.0.try_lock().map_err(|_| {
            UiError::new(
                "ResourceExhausted",
                "A source change is already in progress.",
            )
        })?;
        if workspace.current().closed {
            return Err(UiError::closed());
        }
        let owner = daemon.describe().await?;
        let registration = Arc::new(Registration {
            owner,
            title: request.title,
            root: request.root,
        });
        let submit = Submit {
            registration: registration.clone(),
            command: uuid::Uuid::now_v7().to_string(),
        };
        let (result, _) = run_operation(
            submit,
            |input| store.dispatch(input),
            (registration, request.relative_path, request.kind),
            |data, work| async move {
                let (descriptor, path, kind) = &data;
                let reply = match work {
                    Write::Register(id) => daemon
                        .register_project(id, descriptor.title.clone(), descriptor.root.clone())
                        .await
                        .map(Written::Registered),
                    Write::Select(project) => daemon
                        .select(project.project_id.clone(), path.clone(), *kind)
                        .await
                        .map(|_| Written::Selected(project)),
                }
                .map_err(UiError::write);
                Ok((data, reply))
            },
            |events| {
                workspace.metrics.record(events);
                Ok::<_, std::convert::Infallible>(())
            },
        )
        .await
        .map_err(|_| UiError::new("Internal", "Invalid publication transition."))?;
        let project = result?;
        workspace.project(Some(project.item_id.clone()));
        workspace.refresh();
        Ok(project)
    }
}

impl Workspace {
    pub async fn deselect(&self, daemon: &DaemonClient, id: String) -> Result<()> {
        let view = self.current();
        let lists = &view.lists;
        if view.closed
            || !lists.can_manage
            || !lists.project.as_ref().is_some_and(|project| {
                daemon.can_manage_project(project)
                    && lists
                        .selections
                        .iter()
                        .any(|s| s.selected && s.project_id == project.project_id && s.id == id)
            })
        {
            return Err(UiError::new(
                "PermissionDenied",
                "Select a current local source before stopping publication.",
            ));
        }
        daemon.describe().await?;
        daemon.deselect(id).await.map_err(UiError::write)?;
        self.refresh();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_state::{Effect, TestStore};
    use std::num::NonZeroUsize;

    fn draft(node: &str, command: &str) -> Submit {
        Submit {
            registration: Arc::new(Registration {
                owner: DaemonInfo {
                    workspace: "fixture".into(),
                    node_id: node.into(),
                },
                root: "/private/synthetic".into(),
                title: "Private title".into(),
            }),
            command: command.into(),
        }
    }

    #[test]
    fn lost_registration_waits_for_explicit_retry_and_replay_never_calls_the_daemon() {
        let original = draft("node", "original");
        let project = ProjectRef {
            item_id: "p".into(),
            project_id: "project".into(),
            title: "Private title".into(),
            execution_node_id: "node".into(),
        };
        let error = UiError::new("OutcomeUnknown", "Synthetic error");
        let tape = TestStore::record(
            Publish::default(),
            None,
            NonZeroUsize::new(5).unwrap(),
            |s| {
                let id = s.send(original.clone(), |e| {
                    e.state.retry = Some(original.clone());
                    e.run(Write::Register("original".into()))
                });
                s.receive(id, Err(error.clone()), |e| {
                    e.state.result = Some(Err(error.clone()));
                    *e.view = Some(Err(error));
                    e.fact(UiMetric::OutcomeUnknown);
                    e.metric(UiMetric::OutcomeUnknown);
                });
                let retry = s.send(draft("node", "new"), |e| {
                    e.state.result = None;
                    *e.view = None;
                    e.run(Write::Register("original".into()))
                });
                let select = s.receive(retry, Ok(Written::Registered(project.clone())), |e| {
                    e.fact(UiMetric::SourceRegistered);
                    e.metric(UiMetric::SourceRegistered);
                    e.run(Write::Select(project.clone()))
                });
                s.receive(select, Ok(Written::Selected(project.clone())), |e| {
                    e.state.retry = None;
                    e.state.result = Some(Ok(project.clone()));
                    *e.view = Some(Ok(project.clone()));
                    e.fact(UiMetric::SourceSelected);
                    e.metric(UiMetric::SourceSelected);
                });
            },
        );
        assert_eq!(tape.replay().unwrap().view(), Some(Ok(project)));
        assert_eq!(tape.metrics().count(), 3);
    }

    #[test]
    fn a_different_execution_node_never_inherits_the_original_command() {
        let mut store = Store::new(Publish::default());
        let _ = store.send(draft("one", "first"));
        let id = *store.pending().first().unwrap();
        let _ = store.receive(id, Err(UiError::closed()));
        let request = store.send(draft("two", "second"));
        assert!(
            matches!(&request.step.effects[..],[Effect::Run{work:Write::Register(value),..}] if value=="second")
        );
    }
}
