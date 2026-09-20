#![cfg(unix)]

use std::time::Duration;

use aster_codex::Options;
use aster_core::{conversation::*, publisher::ProjectRepository};
use aster_runtime::{command::*, execution::*};
use weft_core::service::Owner;

/// Central queue only. The supplied home must be an isolated, authenticated
/// Codex home prepared by the operator; this test never copies credentials.
#[tokio::test]
#[ignore = "requires installed Codex 0.142.5 and an explicitly isolated authenticated home"]
async fn installed_codex_executes_through_durable_owner_and_closes() {
    let home = std::env::var_os("ASTER_CODEX_HOME").expect("set an isolated ASTER_CODEX_HOME");
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("project");
    std::fs::create_dir(&root).unwrap();
    let root = root.canonicalize().unwrap();
    let owner = Owner::open(&format!("sqlite:{}", temp.path().join("weft.db").display()))
        .await
        .unwrap();
    let projects = ProjectRepository::open(owner.clone(), "installed-execution".into())
        .await
        .unwrap();
    let project = projects
        .create_project(root.clone(), "Synthetic execution smoke".into())
        .await
        .unwrap();
    let conversations =
        Conversations::for_owner(owner.clone(), "installed-execution".into()).unwrap();
    let conversation = conversations
        .create_conversation(
            "smoke",
            "Smoke".into(),
            project.project_id,
            owner.identity().into(),
        )
        .await
        .unwrap()
        .conversation;
    let mut options = Options::new(root);
    options.codex_home = Some(home.into());
    options.request_timeout = Duration::from_secs(120);
    if let Some(executable) = std::env::var_os("ASTER_CODEX_BINARY") {
        options.executable = executable.into();
    }
    let execution = ExecutionOwner::open(owner.clone(), "installed-execution".into(), options)
        .await
        .unwrap();
    let handle = execution.handle();
    let envelope = |id: &str, command| {
        CommandEnvelope::new(
            "installed-execution".into(),
            owner.identity().into(),
            id.into(),
            CommandPayload {
                conversation_id: conversation.item_id.clone(),
                command,
            },
        )
        .unwrap()
    };
    let work = tokio::time::timeout(Duration::from_secs(150), async {
        handle
            .accept(envelope(
                "create",
                Command::CreateTask {
                    model: std::env::var("ASTER_CODEX_MODEL").ok(),
                },
            ))
            .await
            .unwrap();
        completed(&handle, "create").await;
        let input = conversations
            .submit_input(
                "input",
                &conversation.item_id,
                None,
                "Reply exactly ASTER_EXECUTION_SMOKE_OK. Do not use tools or modify files.".into(),
            )
            .await
            .unwrap();
        handle
            .accept(envelope(
                "send",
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
        completed(&handle, "send").await;
        let turns = conversations
            .turns(&conversation.item_id, String::new(), 16)
            .await
            .unwrap();
        let assistant = turns
            .entries
            .into_iter()
            .find(|entry| entry.record.role == TurnRole::Assistant)
            .unwrap();
        let snapshot = conversations
            .read_turn(&assistant.record.key.item_id)
            .await
            .unwrap();
        let TurnContent::Ready(body) = snapshot.content else {
            panic!("expected a published body")
        };
        body
    })
    .await;
    let close = execution.close().await.unwrap();
    owner.close().await.unwrap();
    assert!(close.adapter.reaped);
    assert!(close.failure.is_none() && close.recovery_failure.is_none());
    let body = work.unwrap();
    assert_eq!(body.status, TurnStatus::Completed);
    assert!(
        body.entries
            .iter()
            .flat_map(|entry| &entry.blocks)
            .any(|block| matches!(&block.content,
        BlockContent::Text { text } if text.contains("ASTER_EXECUTION_SMOKE_OK")))
    );
}

async fn completed(handle: &ExecutionHandle, id: &str) {
    loop {
        if let Some(receipt) = handle.query(id).await.unwrap() {
            if receipt.status == CommandStatus::Completed {
                return;
            }
            assert!(
                !receipt.status.terminal() && receipt.status != CommandStatus::OutcomeUnknown,
                "execution did not complete: {:?}",
                receipt.status
            );
        }
        assert!(!handle.changes().borrow().closed, "execution worker closed");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}
