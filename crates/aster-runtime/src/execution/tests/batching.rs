//! Accepted, not-yet-staged appends belong to the worker through owned finish.

use super::*;
use aster_core::conversation::{BlockContent, TurnRecord};
use weft_core::{ConnectError, ErrorCode};

struct Fixture {
    temp: tempfile::TempDir,
    owner: std::sync::Arc<Owner>,
    worker: Worker,
    record: TurnRecord,
}

impl Fixture {
    async fn new() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("project");
        std::fs::create_dir(&root).unwrap();
        let owner = Owner::open(&format!(
            "sqlite:{}",
            temp.path().join("owner.db").display()
        ))
        .await
        .unwrap();
        let repository = Repository::open(owner.clone(), "owned-batch".into())
            .await
            .unwrap();
        let projects = ProjectRepository::open(owner.clone(), repository.workspace.clone())
            .await
            .unwrap();
        let project = projects
            .create_project(root, "Synthetic".into())
            .await
            .unwrap();
        let conversations =
            Conversations::for_owner(owner.clone(), repository.workspace.clone()).unwrap();
        let conversation = conversations
            .create_conversation(
                "batch",
                "Batch".into(),
                project.project_id,
                owner.identity().into(),
            )
            .await
            .unwrap()
            .conversation;
        let executable = temp.path().join("codex-fixture");
        std::fs::write(
            &executable,
            include_str!("../../../tests/fixtures/execution_server.py"),
        )
        .unwrap();
        std::fs::set_permissions(&executable, std::fs::Permissions::from_mode(0o700)).unwrap();
        let mut options = Options::new(temp.path().canonicalize().unwrap());
        options.executable = executable;
        let adapter = Codex::spawn(options).await.unwrap();
        let (_operations, receiver) = mpsc::channel(MAX_OPERATIONS);
        let (state, _) = watch::channel(ExecutionState {
            revision: 0,
            closed: false,
            failure: None,
        });
        let mut worker = Worker::new(
            repository.clone(),
            projects,
            conversations.clone(),
            adapter,
            receiver,
            state,
            CancellationToken::new(),
        );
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
        let completion = next_completion(&mut worker).await;
        worker.complete(completion).await.unwrap();
        let event = next_event(&mut worker).await;
        worker.event(event).await.unwrap();
        let input = conversations
            .submit_input("input", &conversation.item_id, None, "hold-batch".into())
            .await
            .unwrap();
        worker
            .accept(envelope(
                &repository,
                "send",
                &conversation.item_id,
                Command::Send {
                    input: InputReference {
                        item_id: input.turn.snapshot.record.key.item_id,
                        version: input.turn.snapshot.state.applied_version,
                        text_digest: input.text_digest,
                    },
                    document_ids: vec![],
                },
            ))
            .await
            .unwrap();
        worker.schedule().await.unwrap();
        let completion = next_completion(&mut worker).await;
        worker.complete(completion).await.unwrap();
        // TurnStarted, ItemStarted, then one actual delta. The last event is
        // accepted into the private batch; no idle/scheduler flush has run yet.
        for _ in 0..3 {
            let event = next_event(&mut worker).await;
            worker.event(event).await.unwrap();
        }
        assert!(worker.append_batch.is_some());
        assert!(repository.publications().await.unwrap().is_empty());
        let session = repository
            .session(&conversation.item_id)
            .await
            .unwrap()
            .unwrap();
        let record = conversations
            .turn(session.assistant_item_id.as_deref().unwrap())
            .await
            .unwrap();
        let before = conversations.read_turn(&record.key.item_id).await.unwrap();
        assert!(matches!(before.content, TurnContent::Ready(body) if body.next_sequence == 2));
        Self {
            temp,
            owner,
            worker,
            record,
        }
    }
}

#[tokio::test]
async fn close_and_error_finish_publish_accepted_appends_and_keep_original_typed_failure() {
    for failed in [false, true] {
        let mut fixture = Fixture::new().await;
        let failure = failed.then(|| ConnectError::invalid_argument("synthetic event failure"));
        let close = fixture.worker.finish(failure.clone()).await;
        assert_eq!(
            close.failure.as_ref().map(|e| e.code),
            failure.as_ref().map(|e| e.code)
        );
        assert!(close.recovery_failure.is_none());
        assert!(close.adapter.failure.is_none() && close.adapter.cleanup_failure.is_none());
        assert!(close.adapter.reaped);
        assert!(fixture.worker.append_batch.is_none());
        assert!(
            fixture
                .worker
                .repository
                .publications()
                .await
                .unwrap()
                .is_empty()
        );
        let snapshot = fixture
            .worker
            .conversations
            .read_turn(&fixture.record.key.item_id)
            .await
            .unwrap();
        let TurnContent::Ready(body) = &snapshot.content else {
            panic!("ready body")
        };
        assert_eq!(body.next_sequence, 3);
        assert_eq!(
            body.entries[0].blocks[0].content,
            BlockContent::Text {
                text: "result🙂".into()
            }
        );
        let receipt = crate::persistence::receipt(
            &fixture
                .worker
                .repository
                .get("send")
                .await
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(receipt.status, CommandStatus::OutcomeUnknown);
        assert!(!receipt.publication_pending);
        fixture.owner.close().await.unwrap();
        let reopened = Owner::open(&format!(
            "sqlite:{}",
            fixture.temp.path().join("owner.db").display()
        ))
        .await
        .unwrap();
        let conversations =
            Conversations::for_owner(reopened.clone(), "owned-batch".into()).unwrap();
        assert_eq!(
            conversations
                .read_turn(&fixture.record.key.item_id)
                .await
                .unwrap(),
            snapshot
        );
        reopened.close().await.unwrap();
    }
}

#[tokio::test]
async fn failed_batch_stage_stays_owned_and_finish_preserves_the_first_error() {
    let mut fixture = Fixture::new().await;
    // Change the real durable session guard through its existing repository API.
    // This is a permanent conflict, so neither a partial stage nor close may
    // pretend the accepted append was published successfully.
    fixture
        .worker
        .repository
        .status(
            "send",
            CommandStatus::Failed,
            Some(CommandFailure::ProcessLost),
            true,
        )
        .await
        .unwrap();
    let first = fixture.worker.flush_appends().await.unwrap_err();
    assert_eq!(first.code, ErrorCode::Aborted);
    assert!(fixture.worker.append_batch.is_some());
    assert!(
        fixture
            .worker
            .repository
            .publications()
            .await
            .unwrap()
            .is_empty()
    );
    let close = fixture.worker.finish(Some(first.clone())).await;
    assert_eq!(close.failure.as_ref().unwrap().code, first.code);
    assert_eq!(close.failure.as_ref().unwrap().message, first.message);
    assert!(close.adapter.reaped);
    assert!(fixture.worker.append_batch.is_some());
    let snapshot = fixture
        .worker
        .conversations
        .read_turn(&fixture.record.key.item_id)
        .await
        .unwrap();
    assert!(matches!(snapshot.content, TurnContent::Ready(body) if body.next_sequence == 2));
    fixture.owner.close().await.unwrap();
}
