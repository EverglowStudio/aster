use std::{os::unix::fs::PermissionsExt, time::Duration};

use aster_codex::{
    Codex, Event, Options,
    protocol::{Notification, TurnStatus as AdapterStatus},
};
use aster_core::{
    conversation::{Conversations, SourceTurn, TurnContent, TurnRole, TurnStatus},
    publisher::ProjectRepository,
};
use futures::StreamExt;
use tokio::sync::{mpsc, watch};
use tokio_util::sync::CancellationToken;
use weft_core::service::Owner;

use super::{
    ExecutionHandle, ExecutionState, MAX_OPERATIONS, dispatch::Completion, worker::Worker,
};
use crate::{command::*, persistence::Repository};

#[path = "tests/batching.rs"]
mod batching;
#[path = "tests/terminal.rs"]
mod terminal;

fn envelope(
    repository: &Repository,
    id: &str,
    conversation: &str,
    command: Command,
) -> CommandEnvelope {
    CommandEnvelope::new(
        repository.workspace.clone(),
        repository.node.clone(),
        id.into(),
        CommandPayload {
            conversation_id: conversation.into(),
            command,
        },
    )
    .unwrap()
}

async fn next_completion(worker: &mut Worker) -> Completion {
    tokio::time::timeout(Duration::from_secs(10), worker.calls.next())
        .await
        .unwrap()
        .expect("one owned RPC completion")
}

async fn completed_start(worker: &mut Worker, expected: &str) -> (Completion, String) {
    let completion = next_completion(worker).await;
    let Completion::Started {
        command, result, ..
    } = &completion
    else {
        panic!("expected a turn/start completion");
    };
    assert_eq!(command, expected);
    let response = result.as_ref().unwrap();
    assert_eq!(response.turn.status, AdapterStatus::Completed);
    let turn = response.turn.id.clone();
    (completion, turn)
}

async fn next_event(worker: &mut Worker) -> Event {
    tokio::time::timeout(Duration::from_secs(10), worker.events.recv())
        .await
        .unwrap()
        .expect("queued adapter event")
}

async fn drain_turn_notifications(worker: &mut Worker, thread: &str, turn: &str) {
    // The real subprocess emits these five notifications before its RPC result.
    // Consume them explicitly: no scheduler or select polling order is assumed.
    for position in 0..5 {
        let event = next_event(worker).await;
        let Event::Notification { notification, .. } = &event else {
            panic!("expected a turn notification");
        };
        let source = match (position, notification) {
            (0, Notification::TurnStarted(value)) | (4, Notification::TurnCompleted(value)) => {
                (&value.thread_id, &value.turn.id)
            }
            (1, Notification::ItemStarted(value)) | (3, Notification::ItemCompleted(value)) => {
                (&value.thread_id, &value.turn_id)
            }
            (2, Notification::AgentMessageDelta(value)) => {
                (&value.context.thread_id, &value.context.turn_id)
            }
            _ => panic!("unexpected notification order: {notification:?}"),
        };
        assert_eq!((source.0.as_str(), source.1.as_str()), (thread, turn));
        worker.event(event).await.unwrap();
    }
}

#[tokio::test]
async fn completed_rpc_then_tick_ignores_old_turn_notifications_before_next_send_response() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("project");
    std::fs::create_dir(&root).unwrap();
    let owner = Owner::open(&format!(
        "sqlite:{}",
        temp.path().join("owner.db").display()
    ))
    .await
    .unwrap();
    let repository = Repository::open(owner.clone(), "completion-order".into())
        .await
        .unwrap();
    let projects = ProjectRepository::open(owner.clone(), repository.workspace.clone())
        .await
        .unwrap();
    let project = projects
        .create_project(root, "Synthetic project".into())
        .await
        .unwrap();
    let conversations =
        Conversations::for_owner(owner.clone(), repository.workspace.clone()).unwrap();
    let conversation = conversations
        .create_conversation(
            "conversation",
            "Synthetic".into(),
            project.project_id,
            owner.identity().into(),
        )
        .await
        .unwrap()
        .conversation;
    let executable = temp.path().join("codex-fixture");
    std::fs::write(
        &executable,
        include_str!("../../tests/fixtures/execution_server.py"),
    )
    .unwrap();
    std::fs::set_permissions(&executable, std::fs::Permissions::from_mode(0o700)).unwrap();
    let mut options = Options::new(temp.path().canonicalize().unwrap());
    options.executable = executable;
    options
        .config_overrides
        .push("fixture=complete-before-response".into());
    options.request_timeout = Duration::from_secs(5);
    options.shutdown_timeout = Duration::from_millis(200);
    let adapter = Codex::spawn(options).await.unwrap();
    let cancellation = CancellationToken::new();
    let (operations, receiver) = mpsc::channel(MAX_OPERATIONS);
    let (state_tx, state) = watch::channel(ExecutionState {
        revision: repository.revision().await.unwrap(),
        closed: false,
        failure: None,
    });
    let mut worker = Worker::new(
        repository.clone(),
        projects,
        conversations.clone(),
        adapter,
        receiver,
        state_tx,
        cancellation.clone(),
    );
    let handle = ExecutionHandle {
        operations,
        repository: repository.clone(),
        state,
        terminal_observation: worker.terminal_observation.subscribe(),
    };

    worker
        .accept(envelope(
            &repository,
            "create",
            &conversation.item_id,
            Command::CreateTask { model: None },
        ))
        .await
        .unwrap();
    worker.schedule().await.unwrap();
    let created = next_completion(&mut worker).await;
    worker.complete(created).await.unwrap();
    let thread = handle
        .query("create")
        .await
        .unwrap()
        .unwrap()
        .thread_id
        .unwrap();
    let started = next_event(&mut worker).await;
    assert!(matches!(
        &started,
        Event::Notification {
            notification: Notification::ThreadStarted(_),
            ..
        }
    ));
    worker.event(started).await.unwrap();

    let mut sends = Vec::new();
    for (id, text) in [
        ("send-first", "first input"),
        ("send-second", "second input"),
    ] {
        let input = conversations
            .submit_input(id, &conversation.item_id, None, text.into())
            .await
            .unwrap();
        let item_id = input.turn.snapshot.record.key.item_id;
        let command = envelope(
            &repository,
            id,
            &conversation.item_id,
            Command::Send {
                input: InputReference {
                    item_id: item_id.clone(),
                    version: input.turn.snapshot.state.applied_version,
                    text_digest: input.text_digest,
                },
                document_ids: vec![],
            },
        );
        worker.accept(command.clone()).await.unwrap();
        sends.push((command, item_id));
    }
    assert_ne!(sends[0].1, sends[1].1);
    worker.schedule().await.unwrap();
    assert_eq!(
        handle.query("send-second").await.unwrap().unwrap().status,
        CommandStatus::Queued
    );

    // Leave all first-turn notifications in Events. Consume only the RPC result,
    // whose terminal readback clears the active session after body publication.
    let (first_completion, first_turn) = completed_start(&mut worker, "send-first").await;
    worker.complete(first_completion).await.unwrap();
    let first_done = handle.query("send-first").await.unwrap().unwrap();
    assert_eq!(first_done.status, CommandStatus::Completed);
    assert!(!first_done.publication_pending);
    assert!(
        repository
            .session(&conversation.item_id)
            .await
            .unwrap()
            .unwrap()
            .active_command
            .is_none()
    );
    let records = conversations
        .turns(&conversation.item_id, String::new(), 16)
        .await
        .unwrap();
    let first_record = records
        .entries
        .iter()
        .find(|entry| entry.record.role == TurnRole::Assistant)
        .unwrap();
    let first_body = conversations
        .read_turn(&first_record.record.key.item_id)
        .await
        .unwrap();

    // One tick wraps the queue cursor; the next claims the second Send. Its
    // actual RPC can complete while the worker has yet to bind any source turn.
    worker.schedule().await.unwrap();
    worker.schedule().await.unwrap();
    let second_dispatched = handle.query("send-second").await.unwrap().unwrap();
    assert_eq!(second_dispatched.status, CommandStatus::Dispatching);
    assert!(second_dispatched.turn_id.is_none());
    let second_session = repository
        .session(&conversation.item_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        second_session.active_command.as_deref(),
        Some("send-second")
    );
    assert_eq!(second_session.input_item_id.as_ref(), Some(&sends[1].1));
    assert!(second_session.assistant_item_id.is_none());
    let (second_completion, second_turn) = completed_start(&mut worker, "send-second").await;
    assert_ne!(first_turn, second_turn);

    // Process the old turn/started through turn/completed before consuming the
    // second completion. None may bind its source or change its durable receipt.
    drain_turn_notifications(&mut worker, &thread, &first_turn).await;
    assert_eq!(
        handle.query("send-second").await.unwrap().unwrap(),
        second_dispatched
    );
    assert_eq!(
        repository
            .session(&conversation.item_id)
            .await
            .unwrap()
            .unwrap(),
        second_session
    );
    assert_eq!(
        conversations
            .read_turn(&first_record.record.key.item_id)
            .await
            .unwrap(),
        first_body
    );
    assert_eq!(
        handle.query("send-first").await.unwrap().unwrap(),
        first_done
    );
    worker.complete(second_completion).await.unwrap();
    drain_turn_notifications(&mut worker, &thread, &second_turn).await;
    let second_done = handle.query("send-second").await.unwrap().unwrap();
    assert_eq!(second_done.status, CommandStatus::Completed);
    assert!(!second_done.publication_pending);

    let records = conversations
        .turns(&conversation.item_id, String::new(), 16)
        .await
        .unwrap();
    let assistants: Vec<_> = records
        .entries
        .iter()
        .filter(|entry| entry.record.role == TurnRole::Assistant)
        .collect();
    assert_eq!(assistants.len(), 2);
    for ((_, input), (turn, done)) in sends
        .iter()
        .zip([(&first_turn, &first_done), (&second_turn, &second_done)])
    {
        assert_eq!(done.thread_id.as_ref(), Some(&thread));
        assert_eq!(done.turn_id.as_ref(), Some(turn));
        let record = &assistants
            .iter()
            .find(|entry| {
                entry
                    .record
                    .source
                    .as_ref()
                    .is_some_and(|source| source.turn_id == turn.as_str())
            })
            .unwrap()
            .record;
        assert_eq!(record.cause_item_id.as_ref(), Some(input));
        assert_eq!(
            record.source,
            Some(SourceTurn {
                thread_id: thread.clone(),
                turn_id: turn.clone()
            })
        );
        let TurnContent::Ready(body) = conversations
            .read_turn(&record.key.item_id)
            .await
            .unwrap()
            .content
        else {
            panic!("completed assistant body");
        };
        assert_eq!(body.status, TurnStatus::Completed);
    }

    // Continue through the actual worker loop. A live request/repeated accept
    // must still be serviced; stale events cannot have killed the execution owner.
    let task = tokio::spawn(async move {
        let failure = worker.run().await.err();
        worker.finish(failure).await
    });
    assert!(
        tokio::time::timeout(Duration::from_secs(10), handle.requests())
            .await
            .unwrap()
            .unwrap()
            .is_empty()
    );
    for ((command, _), done) in sends.into_iter().zip([first_done, second_done]) {
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(10), handle.accept(command))
                .await
                .unwrap()
                .unwrap(),
            done
        );
    }
    assert!(!handle.changes().borrow().closed);
    assert!(handle.changes().borrow().failure.is_none());
    let calls: Vec<serde_json::Value> = std::fs::read_to_string(temp.path().join("calls.jsonl"))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let starts: Vec<_> = calls
        .iter()
        .filter(|call| call["method"] == "turn/start")
        .collect();
    assert_eq!(starts.len(), 2);
    for command in ["send-first", "send-second"] {
        assert_eq!(
            starts
                .iter()
                .filter(|call| call["command"] == command)
                .count(),
            1
        );
    }
    cancellation.cancel();
    let report = tokio::time::timeout(Duration::from_secs(10), task)
        .await
        .unwrap()
        .unwrap();
    assert!(report.failure.is_none(), "{report:?}");
    assert!(report.recovery_failure.is_none(), "{report:?}");
    assert!(report.adapter.reaped);
    owner.close().await.unwrap();
}
