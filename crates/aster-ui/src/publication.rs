//! A local source grant can register one project and select one target. Neither
//! a catalog wakeup nor an uncertain reply submits another write.
use crate::{Result, UiError, UiMetric, Workspace};
use aster_client::{DaemonInfo, ProjectRef, SelectionKind};
use rust_state::{
    Input, Operation, OperationContext, OperationError, OperationStep, Step, TaskId, run_operation,
};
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    Register,
    Select,
}

#[derive(Clone, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
struct Retry {
    request: Submit,
    registered: Option<ProjectRef>,
}

#[derive(Clone, Default, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
struct Publish {
    retry: Option<Retry>,
}

impl Publish {
    fn submit(
        &self,
        registration: Arc<Registration>,
        new_command: impl FnOnce() -> String,
    ) -> Submit {
        if let Some(retry) = &self.retry
            && retry.request.registration == registration
        {
            return retry.request.clone();
        }
        Submit {
            registration,
            command: new_command(),
        }
    }
}

impl Operation for Publish {
    const SCHEMA: &'static str = "aster/publish/v3";
    type Intent = Submit;
    type Reply = Result<Written>;
    type Work = Write;
    type ExpectedReply = Phase;
    type Fact = UiMetric;
    type Metric = UiMetric;
    type Output = Result<ProjectRef>;

    fn expected(work: &Write) -> Phase {
        match work {
            Write::Register(_) => Phase::Register,
            Write::Select(_) => Phase::Select,
        }
    }

    fn accepts(&self, _: TaskId, expected: &Phase, reply: &Self::Reply) -> bool {
        let Some(retry) = &self.retry else {
            return false;
        };
        match (expected, reply) {
            (Phase::Register, Ok(Written::Registered(project))) => {
                retry.registered.is_none()
                    && project.execution_node_id == retry.request.registration.owner.node_id
                    && !project.project_id.is_empty()
                    && !project.item_id.is_empty()
            }
            (Phase::Select, Ok(Written::Selected(project))) => {
                retry.registered.as_ref() == Some(project)
            }
            (_, Err(_)) => true,
            _ => false,
        }
    }

    fn metrics(
        &self,
        _: &Input<Submit, Self::Reply>,
        step: &Step<Write, UiMetric>,
    ) -> Vec<UiMetric> {
        step.facts.clone()
    }
    fn reduce(
        &mut self,
        input: &Input<Submit, Self::Reply>,
        cx: &mut OperationContext<UiMetric>,
    ) -> OperationStep<Write, Self::Output> {
        match input {
            Input::Send(next) => {
                let retry = self
                    .retry
                    .take()
                    .filter(|old| old.request.registration == next.registration)
                    .unwrap_or_else(|| Retry {
                        request: next.clone(),
                        registered: None,
                    });
                let work = match &retry.registered {
                    Some(project) => Write::Select(project.clone()),
                    None => Write::Register(retry.request.command.clone()),
                };
                self.retry = Some(retry);
                OperationStep::Continue(work)
            }
            Input::Receive {
                reply: Ok(Written::Registered(project)),
                ..
            } => {
                self.retry
                    .as_mut()
                    .expect("admitted registration")
                    .registered = Some(project.clone());
                cx.fact(UiMetric::SourceRegistered);
                OperationStep::Continue(Write::Select(project.clone()))
            }
            Input::Receive {
                reply: Ok(Written::Selected(project)),
                ..
            } => {
                self.retry = None;
                cx.fact(UiMetric::SourceSelected);
                OperationStep::Finish(Ok(project.clone()))
            }
            Input::Receive {
                reply: Err(error), ..
            } => {
                if error.code == "OutcomeUnknown" {
                    cx.fact(UiMetric::OutcomeUnknown);
                }
                OperationStep::Finish(Err(error.clone()))
            }
        }
    }
}

/// Private grant data stays in memory only for an explicit retry on the same owner.
#[derive(Default)]
pub struct SourceDraft(Mutex<Option<Retry>>);

impl SourceDraft {
    pub async fn publish(
        &self,
        workspace: &Workspace,
        request: SourceRequest,
    ) -> Result<ProjectRef> {
        let mut saved = self.0.try_lock().map_err(|_| {
            UiError::new(
                "ResourceExhausted",
                "A source change is already in progress.",
            )
        })?;
        let daemon = workspace.management()?;
        let owner = daemon.describe().await?;
        let registration = Arc::new(Registration {
            owner,
            title: request.title,
            root: request.root,
        });
        // Each invocation owns one serial operation. Only the committed retry
        // identity crosses attempts. Dropping the caller discards all task IDs.
        let operation = Publish {
            retry: saved.clone(),
        };
        let submit = operation.submit(registration.clone(), || uuid::Uuid::now_v7().to_string());
        let (result, _) = run_operation(
            operation,
            submit,
            (registration, request.relative_path, request.kind),
            |data, work| async move {
                let (descriptor, path, kind) = &data;
                let reply = match work {
                    Write::Register(id) => daemon
                        .register_project(id, descriptor.title.clone(), descriptor.root.clone())
                        .await
                        .map(Written::Registered)
                        .map_err(UiError::write),
                    Write::Select(project) => {
                        if !daemon.can_manage_project(&project) {
                            return Err(UiError::new(
                                "PermissionDenied",
                                "The source grant has ended.",
                            ));
                        }
                        daemon
                            .select(project.project_id.clone(), path.clone(), *kind)
                            .await
                            .map_err(UiError::write)
                            .and_then(|selection| {
                                if selection.project_id != project.project_id
                                    || selection.kind != *kind
                                    || !selection.selected
                                    || normalized_path(path)
                                        != normalized_path(&selection.relative_path)
                                {
                                    return Err(UiError::unknown(
                                        "The selection receipt does not match the request.",
                                    ));
                                }
                                Ok(Written::Selected(project))
                            })
                    }
                };
                Ok((data, reply))
            },
            || workspace.metrics.sample(),
            |_, _| workspace.management().map(|_| ()),
            |state, batch, permit| {
                *saved = state.retry.clone();
                workspace.metrics.publish(permit, &batch.metrics);
                Ok(())
            },
        )
        .await
        .map_err(|error| match error {
            OperationError::Aborted(error) => error,
            OperationError::Rejected(_) => {
                UiError::unknown("The publication receipt does not match the request.")
            }
        })?;
        let project = result?;
        workspace.project(Some(project.item_id.clone()));
        workspace.refresh();
        Ok(project)
    }
}

// The daemon removes redundant current-directory components before returning
// a selection. Compare that canonical relative path without resolving the file.
fn normalized_path(path: &str) -> std::path::PathBuf {
    std::path::Path::new(path)
        .components()
        .filter(|part| !matches!(part, std::path::Component::CurDir))
        .collect()
}

impl Workspace {
    pub async fn deselect(&self, id: String) -> Result<()> {
        let daemon = self.management()?;
        daemon.describe().await?;
        // The selection may have changed while verifying the daemon.
        self.management()?;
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
        daemon.deselect(id).await.map_err(UiError::write)?;
        self.refresh();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_state::{Effect, Feature, Serial, Store, TestStore};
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
            Serial::new(Publish::default()),
            None,
            NonZeroUsize::new(12).unwrap(),
            |s| {
                let id = s.send(original.clone(), |e| {
                    e.state.state.retry = Some(Retry {
                        request: original.clone(),
                        registered: None,
                    });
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
                s.invalid_reply(retry, Ok(Written::Selected(project.clone())));
                let mut foreign = project.clone();
                foreign.execution_node_id = "other".into();
                s.invalid_reply(retry, Ok(Written::Registered(foreign)));
                let select = s.receive(retry, Ok(Written::Registered(project.clone())), |e| {
                    e.state.state.retry.as_mut().unwrap().registered = Some(project.clone());
                    e.fact(UiMetric::SourceRegistered);
                    e.metric(UiMetric::SourceRegistered);
                    e.run(Write::Select(project.clone()))
                });
                s.invalid_reply(select, Ok(Written::Registered(project.clone())));
                let mut other = project.clone();
                other.project_id = "different".into();
                s.invalid_reply(select, Ok(Written::Selected(other)));
                s.receive(select, Ok(Written::Selected(project.clone())), |e| {
                    e.state.state.retry = None;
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
        let mut store = Store::new(Serial::new(Publish::default()));
        let _ = store.send(draft("one", "first"));
        let id = *store.pending().first().unwrap();
        let _ = store.receive(id, Err(UiError::closed()));
        let request = store.send(draft("two", "second"));
        assert!(
            matches!(&request.step.effects[..],[Effect::Run{work:Write::Register(value),..}] if value=="second")
        );
    }

    #[test]
    fn serial_driver_stops_on_failed_registration_and_resumes_only_explicit_selection() {
        use futures::FutureExt;

        let metrics = crate::UiMetrics::new();
        metrics.set_enabled(true);
        let mut saved = None;
        let original = draft("node", "op-1");
        let mut issued = Vec::new();
        let result = run_operation(
            Publish::default(),
            original.clone(),
            (),
            |(), work| {
                issued.push(work);
                std::future::ready(Ok::<_, ()>(((), Err(UiError::unknown("interrupted")))))
            },
            || metrics.sample(),
            |_, _| Ok(()),
            |state, batch, permit| {
                saved = state.retry.clone();
                metrics.publish(permit, &batch.metrics);
                Ok(())
            },
        )
        .now_or_never()
        .unwrap()
        .unwrap()
        .0;
        assert_eq!(result.unwrap_err().code, "OutcomeUnknown");
        assert_eq!(issued, [Write::Register("op-1".into())]);
        assert_eq!(metrics.drain().events, [UiMetric::OutcomeUnknown]);

        let project = ProjectRef {
            item_id: "item".into(),
            project_id: "project".into(),
            title: "Private title".into(),
            execution_node_id: "node".into(),
        };
        let operation = Publish {
            retry: saved.take(),
        };
        let retry = operation.submit(original.registration.clone(), || panic!("extra command"));
        let interrupted = run_operation(
            operation,
            retry,
            (),
            |(), work| {
                issued.push(work.clone());
                let project = project.clone();
                async move {
                    match work {
                        Write::Register(_) => Ok::<_, ()>(((), Ok(Written::Registered(project)))),
                        Write::Select(_) => std::future::pending().await,
                    }
                }
            },
            || metrics.sample(),
            |_, _| Ok(()),
            |state, batch, permit| {
                saved = state.retry.clone();
                metrics.publish(permit, &batch.metrics);
                Ok(())
            },
        )
        .now_or_never();
        assert!(interrupted.is_none());
        assert_eq!(
            issued,
            [
                Write::Register("op-1".into()),
                Write::Register("op-1".into()),
                Write::Select(project.clone()),
            ]
        );
        assert_eq!(metrics.drain().events, [UiMetric::SourceRegistered]);
        let retry = Publish {
            retry: saved.take(),
        };
        let request = retry.submit(original.registration, || panic!("extra command"));
        let result = run_operation(
            retry,
            request,
            (),
            |(), work| {
                assert_eq!(work, Write::Select(project.clone()));
                std::future::ready(Ok::<_, ()>(((), Ok(Written::Selected(project.clone())))))
            },
            || metrics.sample(),
            |_, _| Ok(()),
            |state, batch, permit| {
                saved = state.retry.clone();
                metrics.publish(permit, &batch.metrics);
                Ok(())
            },
        )
        .now_or_never()
        .unwrap()
        .unwrap()
        .0;
        assert_eq!(result, Ok(project));
        assert!(saved.is_none());
        assert_eq!(metrics.drain().events, [UiMetric::SourceSelected]);
    }

    #[test]
    fn losing_the_grant_on_the_final_reply_retains_selection_and_publishes_no_success() {
        use futures::FutureExt;
        let metrics = crate::UiMetrics::new();
        metrics.set_enabled(true);
        let request = draft("node", "original");
        let project = ProjectRef {
            item_id: "item".into(),
            project_id: "p".into(),
            title: "private".into(),
            execution_node_id: "node".into(),
        };
        let pending = Retry {
            request: request.clone(),
            registered: Some(project.clone()),
        };
        let mut saved = Some(pending.clone());
        let result = run_operation(
            Publish {
                retry: saved.clone(),
            },
            request,
            (),
            |(), work| {
                assert_eq!(work, Write::Select(project.clone()));
                std::future::ready(Ok(((), Ok(Written::Selected(project.clone())))))
            },
            || metrics.sample(),
            |_, input| match input {
                Input::Send(_) => Ok(()),
                Input::Receive { .. } => Err("closed"),
            },
            |state, batch, permit| {
                saved = state.retry.clone();
                metrics.publish(permit, &batch.metrics);
                Ok(())
            },
        )
        .now_or_never();
        assert_eq!(result, Some(Err(OperationError::Aborted("closed"))));
        assert_eq!(saved, Some(pending));
        assert!(metrics.drain().events.is_empty());
    }
}
