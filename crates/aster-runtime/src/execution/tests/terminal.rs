//! The real owner replays the captured Finish-only shape after process exit.
//! Only source identities and synthetic content enter this isolated fixture.

use std::{os::unix::fs::PermissionsExt, path::Path, time::Duration};

use aster_codex::{Event, Generation, Options, protocol::Notification};
use aster_core::{conversation::*, publisher::ProjectRepository};
use serde_json::json;
use weft_core::{items::ItemBodyValue, service::Owner};

use crate::{
    codex_events::normalize_event,
    command::*,
    execution::ExecutionOwner,
    persistence::{Repository, decode, receipt},
};

const WORKSPACE: &str = "terminal-publication-recovery";
const ROOT_ENV: &str = "ASTER_TERMINAL_PUBLICATION_CRASH_ROOT";
const WINDOW_ENV: &str = "ASTER_TERMINAL_PUBLICATION_WINDOW";
const CHILD: &str = "execution::tests::terminal::pending_terminal_publication_crash_child";
const EXIT: i32 = 73;
const WAIT: Duration = Duration::from_secs(15);

fn generation() -> Generation {
    serde_json::from_str("\"019b76da-a800-7c40-b248-c3b9c0b466c3\"").unwrap()
}

fn url(root: &Path) -> String {
    format!("sqlite:{}", root.join("owner.db").display())
}

fn command(
    repository: &Repository,
    conversation: &str,
    id: &str,
    value: Command,
) -> CommandEnvelope {
    CommandEnvelope::new(
        WORKSPACE.into(),
        repository.node.clone(),
        id.into(),
        CommandPayload {
            conversation_id: conversation.into(),
            command: value,
        },
    )
    .unwrap()
}

fn item(item: serde_json::Value, completed: bool) -> Notification {
    let value = serde_json::from_value(json!({
        "threadId": "thread", "turnId": "turn", "item": item,
    }))
    .unwrap();
    if completed {
        Notification::ItemCompleted(value)
    } else {
        Notification::ItemStarted(value)
    }
}

fn projection(snapshot: &TurnSnapshot) -> &TurnProjection {
    let TurnContent::Ready(body) = &snapshot.content else {
        panic!("ready publication")
    };
    body
}

async fn stage(
    repository: &Repository,
    conversations: &Conversations,
    record: &TurnRecord,
    delivery: u64,
    notification: Notification,
    terminal: Option<CommandStatus>,
) -> SourceEvent {
    let current = conversations.read_turn(&record.key.item_id).await.unwrap();
    let body = projection(&current);
    let event = normalize_event(
        record,
        body,
        body.next_sequence,
        &Event::Notification {
            generation: generation(),
            sequence: delivery,
            notification,
        },
    )
    .unwrap()
    .unwrap();
    let session = repository
        .session(&record.conversation_id)
        .await
        .unwrap()
        .unwrap();
    repository
        .stage_event(&session, &event, terminal)
        .await
        .unwrap();
    event
}

async fn publish_prefix(repository: &Repository, conversations: &Conversations) {
    let saved = repository.publications().await.unwrap().pop().unwrap();
    let event = decode(&saved.event).unwrap();
    conversations
        .publish_events(&saved.item_id, &[event])
        .await
        .unwrap();
    repository.published(&saved.id).await.unwrap();
}

async fn prepare_and_exit(root: &Path, after_body_commit: bool) {
    let owner = Owner::open(&url(root)).await.unwrap();
    let repository = Repository::open(owner.clone(), WORKSPACE.into())
        .await
        .unwrap();
    let projects = ProjectRepository::open(owner.clone(), WORKSPACE.into())
        .await
        .unwrap();
    let project_root = root.join("project");
    std::fs::create_dir(&project_root).unwrap();
    let project = projects
        .create_project(project_root, "Synthetic recovery project".into())
        .await
        .unwrap();
    let conversations = Conversations::for_owner(owner.clone(), WORKSPACE.into()).unwrap();
    let conversation = conversations
        .create_conversation(
            "conversation",
            "Synthetic terminal".into(),
            project.project_id,
            owner.identity().into(),
        )
        .await
        .unwrap()
        .conversation;
    let input = conversations
        .submit_input(
            "input",
            &conversation.item_id,
            None,
            "synthetic input".into(),
        )
        .await
        .unwrap();
    repository
        .accept(
            command(
                &repository,
                &conversation.item_id,
                "create",
                Command::CreateTask { model: None },
            ),
            None,
        )
        .await
        .unwrap();
    let create = repository.get("create").await.unwrap().unwrap();
    repository
        .claim(&create, generation())
        .await
        .unwrap()
        .unwrap();
    repository
        .link_thread(
            &conversation.item_id,
            "create",
            "thread".into(),
            generation(),
        )
        .await
        .unwrap();
    repository
        .accept(
            command(
                &repository,
                &conversation.item_id,
                "send",
                Command::Send {
                    input: InputReference {
                        item_id: input.turn.snapshot.record.key.item_id.clone(),
                        version: input.turn.snapshot.state.applied_version,
                        text_digest: input.text_digest,
                    },
                    document_ids: vec![],
                },
            ),
            None,
        )
        .await
        .unwrap();
    let send = repository.get("send").await.unwrap().unwrap();
    repository
        .claim(&send, generation())
        .await
        .unwrap()
        .unwrap();
    repository
        .bind_turn(&conversation.item_id, "turn".into(), generation())
        .await
        .unwrap();
    let record = conversations
        .begin_assistant(
            &conversation.item_id,
            input.turn.snapshot.record.key.item_id,
            SourceTurn {
                thread_id: "thread".into(),
                turn_id: "turn".into(),
            },
        )
        .await
        .unwrap()
        .snapshot
        .record;
    repository
        .assistant(&conversation.item_id, record.key.item_id.clone())
        .await
        .unwrap();
    stage(
        &repository,
        &conversations,
        &record,
        1,
        item(
            json!({
                "id": "observed-command", "type": "commandExecution", "status": "inProgress",
                "command": "sleep 180", "cwd": "/synthetic", "commandActions": [], "aggregatedOutput": null
            }),
            false,
        ),
        None,
    )
    .await;
    publish_prefix(&repository, &conversations).await;
    stage(
        &repository,
        &conversations,
        &record,
        115,
        item(
            json!({"id": "final-answer", "type": "agentMessage", "text": "S16-STEER-OK"}),
            true,
        ),
        None,
    )
    .await;
    publish_prefix(&repository, &conversations).await;
    let terminal = stage(
        &repository,
        &conversations,
        &record,
        119,
        Notification::TurnCompleted(
            serde_json::from_value(json!({
                "threadId": "thread", "turn": {"id": "turn", "status": "completed", "items": [], "error": null}
            }))
            .unwrap(),
        ),
        Some(CommandStatus::Completed),
    )
    .await;
    assert_eq!(
        terminal.changes,
        vec![TurnChange::Finish {
            status: TurnStatus::Completed,
            error: None,
        }]
    );
    if after_body_commit {
        // Lose only the outbox ACK, after the actual body transaction commits.
        conversations
            .publish_events(&record.key.item_id, &[terminal])
            .await
            .unwrap();
    }
    let receipt = receipt(&repository.get("send").await.unwrap().unwrap()).unwrap();
    assert_eq!(receipt.status, CommandStatus::Running);
    assert!(receipt.publication_pending);
    // Abruptly leave committed SQLite state without running any owner cleanup.
    // No Codex subprocess is created in this child, so none can be orphaned.
    std::process::exit(EXIT);
}

#[tokio::test]
#[ignore = "invoked only by the isolated parent recovery contract"]
async fn pending_terminal_publication_crash_child() {
    let root = std::env::var_os(ROOT_ENV).expect("private recovery fixture root");
    let after_body_commit = std::env::var(WINDOW_ENV).unwrap() == "after-body";
    prepare_and_exit(Path::new(&root), after_body_commit).await;
}

fn options(root: &Path) -> Options {
    let executable = root.join("codex-fixture");
    std::fs::write(
        &executable,
        include_str!("../../../tests/fixtures/execution_server.py"),
    )
    .unwrap();
    std::fs::set_permissions(&executable, std::fs::Permissions::from_mode(0o700)).unwrap();
    let mut options = Options::new(root.canonicalize().unwrap());
    options.executable = executable;
    options.request_timeout = Duration::from_secs(5);
    options.shutdown_timeout = Duration::from_millis(200);
    options
}

async fn recover_window(root: &Path, after_body_commit: bool) {
    let mut child = tokio::process::Command::new(std::env::current_exe().unwrap());
    child
        .args(["--ignored", "--exact", CHILD, "--nocapture"])
        .env(ROOT_ENV, root)
        .env(
            WINDOW_ENV,
            if after_body_commit {
                "after-body"
            } else {
                "after-stage"
            },
        )
        .kill_on_drop(true);
    let status = tokio::time::timeout(WAIT, child.status())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(status.code(), Some(EXIT));
    let owner = Owner::open(&url(root)).await.unwrap();
    let repository = Repository::open(owner.clone(), WORKSPACE.into())
        .await
        .unwrap();
    let conversations = Conversations::for_owner(owner.clone(), WORKSPACE.into()).unwrap();
    let pending = repository.publications().await.unwrap();
    assert_eq!(pending.len(), 1);
    let saved = &pending[0];
    let event: SourceEvent = decode(&saved.event).unwrap();
    assert_eq!(event.event_id, format!("codex:{}:119", generation()));
    assert_eq!(event.sequence, 3);
    assert_eq!(saved.terminal_status.as_deref(), Some("completed"));
    let before = receipt(&repository.get("send").await.unwrap().unwrap()).unwrap();
    assert_eq!(before.status, CommandStatus::Running);
    assert!(before.publication_pending);
    let before_body = conversations.read_turn(&saved.item_id).await.unwrap();
    let observations = projection(&before_body).entries.clone();
    assert_eq!(observations.len(), 3);
    assert_eq!(
        projection(&before_body).status,
        if after_body_commit {
            TurnStatus::Completed
        } else {
            TurnStatus::Running
        }
    );
    // Reconstruct the same envelope from the immutable input, then prove its
    // digest matches the original command before exercising duplicate accept.
    let input = conversations
        .read_turn(before_body.record.cause_item_id.as_deref().unwrap())
        .await
        .unwrap();
    let original = command(
        &repository,
        &saved.conversation_id,
        "send",
        Command::Send {
            input: InputReference {
                item_id: input.record.key.item_id,
                version: input.state.applied_version,
                text_digest: input.record.input_digest.unwrap(),
            },
            document_ids: vec![],
        },
    );
    assert_eq!(original.identity.digest, before.digest);
    let execution = ExecutionOwner::open(owner.clone(), WORKSPACE.into(), options(root))
        .await
        .unwrap();
    let handle = execution.handle();
    let completed = tokio::time::timeout(WAIT, async {
        loop {
            let receipt = handle.query("send").await.unwrap().unwrap();
            if receipt.status == CommandStatus::Completed && !receipt.publication_pending {
                break receipt;
            }
            assert!(!handle.changes().borrow().closed);
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(completed.command_id, before.command_id);
    assert_eq!(completed.digest, before.digest);
    assert_eq!(completed.accepted_sequence, before.accepted_sequence);
    assert_eq!(completed.generation, before.generation);
    assert_eq!(completed.turn_id, before.turn_id);
    assert!(completed.failure.is_none());
    let revision = repository.revision().await.unwrap();
    assert_eq!(handle.accept(original).await.unwrap(), completed);
    assert_eq!(repository.revision().await.unwrap(), revision);
    assert!(repository.publications().await.unwrap().is_empty());
    assert_eq!(repository.active_sessions().await.unwrap(), 0);
    assert!(handle.requests().await.unwrap().is_empty());
    assert!(!handle.changes().borrow().closed);
    let published = conversations.read_turn(&saved.item_id).await.unwrap();
    let body = projection(&published);
    assert_eq!(body.status, TurnStatus::Completed);
    assert_eq!(body.next_sequence, 4);
    assert_eq!(body.entries, observations);
    assert!(body.entries[..2].iter().all(|entry| {
        entry.status == TurnStatus::Running
            && entry.tool_call_id.as_deref() == Some("observed-command")
            && matches!(
                &entry.blocks[0].content,
                BlockContent::Tool {
                    status: TurnStatus::Running,
                    result: ItemBodyValue::Null,
                    ..
                }
            )
    }));
    if after_body_commit {
        assert_eq!(published, before_body);
    }
    let replay = conversations
        .publish_events(&saved.item_id, &[event])
        .await
        .unwrap();
    assert_eq!(replay.publication, Publication::AlreadyApplied);
    assert_eq!(replay.snapshot, published);
    let closed = execution.close().await.unwrap();
    assert!(closed.failure.is_none(), "{closed:?}");
    assert!(closed.recovery_failure.is_none(), "{closed:?}");
    assert!(closed.adapter.reaped);
    let calls = std::fs::read_to_string(root.join("calls.jsonl")).unwrap();
    let methods: Vec<String> = calls
        .lines()
        .map(|line| {
            serde_json::from_str::<serde_json::Value>(line).unwrap()["method"]
                .as_str()
                .unwrap()
                .into()
        })
        .collect();
    assert_eq!(methods, ["initialize", "initialized"]);
    assert_eq!(handle.query("send").await.unwrap().unwrap(), completed);
    owner.close().await.unwrap();
    drop(execution);
    drop(handle);
    drop(conversations);
    drop(repository);
    drop(owner);
    let owner = Owner::open(&url(root)).await.unwrap();
    let repository = Repository::open(owner.clone(), WORKSPACE.into())
        .await
        .unwrap();
    assert_eq!(
        receipt(&repository.get("send").await.unwrap().unwrap()).unwrap(),
        completed
    );
    assert!(repository.publications().await.unwrap().is_empty());
    assert_eq!(repository.active_sessions().await.unwrap(), 0);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn process_exit_after_stage_or_body_commit_replays_original_terminal_without_dispatch() {
    for after_body_commit in [false, true] {
        let temp = tempfile::tempdir().unwrap();
        recover_window(temp.path(), after_body_commit).await;
    }
}
