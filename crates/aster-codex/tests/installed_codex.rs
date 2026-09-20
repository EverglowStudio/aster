#![cfg(not(target_arch = "wasm32"))]

use std::time::Duration;

use aster_codex::protocol::*;
use aster_codex::{Codex, Event, Events, Options};

type TestResult<T> = Result<T, Box<dyn std::error::Error>>;

async fn model_turn(adapter: &Codex, events: &mut Events, cwd: String) -> TestResult<String> {
    let started = adapter
        .thread_start(ThreadStartParams {
            cwd: Some(cwd),
            model: std::env::var("ASTER_CODEX_SMOKE_MODEL").ok(),
            approval_policy: Some(ApprovalPolicy::Never),
            sandbox: Some(SandboxMode::ReadOnly),
            ephemeral: Some(false),
            ..Default::default()
        })?
        .result()
        .await?;
    let thread_id = started.thread.id;
    let turn = adapter.turn_start(TurnStartParams {
        thread_id: thread_id.clone(),
        input: vec![UserInput::text("Reply with exactly ASTER_CODEX_SMOKE_OK. Do not use any tools, run commands, access files or the network, or delegate work.")],
        ..Default::default()
    })?.result().await?;
    let mut marker = false;
    let mut last_sequence = 0;
    loop {
        let event = events.recv().await.ok_or_else(|| {
            std::io::Error::other("Codex event stream closed before terminal event")
        })?;
        if event.generation() != adapter.generation() || event.sequence() <= last_sequence {
            return Err(std::io::Error::other("invalid event identity or order").into());
        }
        last_sequence = event.sequence();
        match event {
            Event::Notification {
                notification: Notification::ItemCompleted(item),
                ..
            } if item.thread_id == thread_id && item.turn_id == turn.turn.id => {
                if matches!(item.item.kind, ThreadItemKind::AgentMessage) {
                    marker |= item
                        .item
                        .fields
                        .get("text")
                        .and_then(serde_json::Value::as_str)
                        .is_some_and(|text| text.trim() == "ASTER_CODEX_SMOKE_OK");
                }
            }
            Event::Notification {
                notification: Notification::TurnCompleted(completed),
                ..
            } if completed.thread_id == thread_id && completed.turn.id == turn.turn.id => {
                if completed.turn.status != TurnStatus::Completed || !marker {
                    return Err(std::io::Error::other(
                        "real Codex smoke did not produce the expected successful response",
                    )
                    .into());
                }
                return Ok(thread_id);
            }
            Event::ServerRequest { .. } => {
                return Err(
                    std::io::Error::other("unexpected server request in tool-free smoke").into(),
                );
            }
            _ => {}
        }
    }
}

/// This explicitly ignored test runs the installed executable and a real model.
/// Protocol fixtures are separate and never count as passing this smoke.
#[tokio::test]
#[ignore = "real model call; run only in the parent's scheduled smoke window"]
async fn installed_codex_thread_turn_read_and_resume() {
    assert_eq!(std::env::var("ASTER_CODEX_SMOKE").as_deref(), Ok("1"));
    let directory = tempfile::tempdir().unwrap();
    let cwd = directory.path().canonicalize().unwrap();
    let mut options = Options::new(&cwd);
    options.request_timeout = Duration::from_secs(120);
    if let Some(executable) = std::env::var_os("ASTER_CODEX_EXECUTABLE") {
        options.executable = executable.into();
    }
    let (adapter, mut events) = Codex::spawn(options.clone()).await.unwrap();
    let outcome = tokio::time::timeout(
        Duration::from_secs(180),
        model_turn(&adapter, &mut events, cwd.to_string_lossy().into_owned()),
    )
    .await;
    let report = adapter.close().await;
    assert!(report.reaped && report.cleanup_failure.is_none());
    let thread_id = outcome.unwrap().unwrap();

    // Resume only the identity this isolated test created through thread/start.
    let (adapter, _events) = Codex::spawn(options).await.unwrap();
    let result: TestResult<()> = async {
        let resumed = adapter
            .thread_resume(ThreadResumeParams {
                thread_id: thread_id.clone(),
                ..Default::default()
            })?
            .result()
            .await?;
        let read = adapter
            .thread_read(ThreadReadParams {
                thread_id: thread_id.clone(),
                include_turns: true,
            })?
            .result()
            .await?;
        if resumed.thread.id != thread_id
            || read.thread.id != thread_id
            || read.thread.turns.is_empty()
        {
            return Err(std::io::Error::other("Codex did not recover the managed thread").into());
        }
        Ok(())
    }
    .await;
    let report = adapter.close().await;
    assert!(report.reaped && report.cleanup_failure.is_none());
    result.unwrap();
}
