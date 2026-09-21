//! Real stdio checkpoints separate a written control response from its receipt.

use super::*;
use aster_codex::{Failure, Outcome};
use tokio::sync::oneshot;

const WAIT: Duration = Duration::from_secs(15);

async fn checkpoint(fixture: &Fixture, name: &str, wait: Duration) {
    tokio::time::timeout(wait, async {
        while !fixture.temp.path().join(name).exists() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the real peer must reach its checkpoint");
}

struct ControlBurst {
    fixture: Fixture,
    execution: ExecutionOwner,
    handle: ExecutionHandle,
    send: CommandEnvelope,
    interrupt: CommandEnvelope,
    assistant: TurnRecord,
    release: oneshot::Sender<()>,
    blocked: tokio::task::JoinHandle<()>,
}

async fn blocked_control_burst() -> ControlBurst {
    let mut fixture = Fixture::new("control-burst").await;
    let defaults = Options::new(fixture.temp.path().canonicalize().unwrap());
    fixture.options.request_timeout = defaults.request_timeout;
    fixture.options.shutdown_timeout = defaults.shutdown_timeout;
    assert_eq!(fixture.options.request_timeout, Duration::from_secs(60));
    assert_eq!(fixture.options.shutdown_timeout, Duration::from_secs(3));
    let execution = fixture.open().await;
    let handle = execution.handle();
    let conversation = fixture.conversation("control-backlog").await;
    fixture.task(&handle, &conversation.item_id, "create").await;
    let send = fixture
        .send(&handle, &conversation.item_id, "send", "hold-control")
        .await;
    let running = wait_status(&handle, "send", CommandStatus::Running).await;
    let assistant = tokio::time::timeout(WAIT, async {
        loop {
            let turns = fixture.conversations.turns(&conversation.item_id, String::new(), 16).await.unwrap();
            if let Some(turn) = turns.entries.into_iter().find(|turn| turn.record.role == TurnRole::Assistant) {
                let snapshot = fixture.conversations.read_turn(&turn.record.key.item_id).await.unwrap();
                if matches!(snapshot.content, TurnContent::Ready(ref body) if body.next_sequence == 3) {
                    break turn.record;
                }
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }).await.unwrap();
    let interrupt = fixture.envelope(
        "interrupt",
        &conversation.item_id,
        Command::Interrupt {
            target: target(&running),
        },
    );
    {
        // Enqueue through the public API, then drop the observation before the
        // worker accepts it. The owned operation and its RPC must still run.
        let mut observing = Box::pin(handle.accept(interrupt.clone()));
        assert!(futures::poll!(observing.as_mut()).is_pending());
    }
    checkpoint(&fixture, "control-received", WAIT).await;
    let (entered, entered_rx) = oneshot::channel();
    let (release, released) = oneshot::channel();
    let owner = fixture.owner.clone();
    let blocked = tokio::spawn(async move {
        owner
            .storage_write(move |_store| {
                Box::pin(async move {
                    entered.send(()).unwrap();
                    released.await.unwrap();
                    Ok(())
                })
            })
            .await
            .unwrap();
    });
    entered_rx.await.unwrap();
    fixture.gate("release-control-burst");
    checkpoint(&fixture, "control-response-written", WAIT).await;
    // The worker cannot publish while this real storage actor is held. The
    // peer wrote 300 ordered notifications before the original RPC response;
    // no synthetic ACK or increased adapter queue permits that response through.
    assert_eq!(fixture.count("turn/interrupt"), 1);
    ControlBurst {
        fixture,
        execution,
        handle,
        send,
        interrupt,
        assistant,
        release,
        blocked,
    }
}

fn assert_appends(snapshot: &TurnSnapshot, terminal: bool) {
    let TurnContent::Ready(body) = &snapshot.content else {
        panic!("ready body")
    };
    assert_eq!(body.next_sequence, if terminal { 305 } else { 303 });
    assert_eq!(
        body.status,
        if terminal {
            TurnStatus::Interrupted
        } else {
            TurnStatus::Running
        }
    );
    assert_eq!(body.entries.len(), 1);
    assert_eq!(
        body.entries[0].blocks[0].content,
        BlockContent::Text {
            text: format!(
                "result🙂{}",
                (0..300)
                    .map(|index| format!("{index:03};"))
                    .collect::<String>()
            ),
        }
    );
}

#[tokio::test]
async fn owner_drains_control_backlog_before_original_deadline_and_reopens_exact_receipts() {
    let ControlBurst {
        fixture,
        execution,
        handle,
        send,
        interrupt,
        assistant,
        release,
        blocked,
    } = blocked_control_burst().await;
    release.send(()).unwrap();
    blocked.await.unwrap();
    let control = wait_status(&handle, "interrupt", CommandStatus::Completed).await;
    assert_eq!(control.command_id, interrupt.identity.command_id);
    assert_eq!(control.digest, interrupt.identity.digest);
    assert!(control.failure.is_none());
    assert_eq!(fixture.count("turn/interrupt"), 1);
    // A terminal snapshot must not mask missing incremental text or receipts.
    let before = tokio::time::timeout(WAIT, async {
        loop {
            let snapshot = fixture
                .conversations
                .read_turn(&assistant.key.item_id)
                .await
                .unwrap();
            if matches!(&snapshot.content, TurnContent::Ready(body) if body.next_sequence == 303) {
                break snapshot;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert_appends(&before, false);
    let raw = fixture
        .owner
        .item_body_get(assistant.key.clone())
        .await
        .unwrap();
    let Some(ItemBodyValue::Map(fields)) = &raw.structured else {
        panic!("structured body")
    };
    let ItemBodyValue::Map(segments) = &fields["event_segments"] else {
        panic!("receipt segments")
    };
    assert_eq!(segments.len(), 1);
    let ItemBodyValue::Map(events) = &segments["1"] else {
        panic!("event receipts")
    };
    assert_eq!(events.len(), 302);
    let prefix = format!("codex:{}:", control.generation.unwrap());
    let mut sequences = Vec::new();
    for (id, value) in events {
        assert!(id.starts_with(&prefix));
        let ItemBodyValue::Map(receipt) = value else {
            panic!("receipt")
        };
        let ItemBodyValue::Integer(sequence) = receipt["sequence"] else {
            panic!("sequence")
        };
        assert!(matches!(&receipt["digest"], ItemBodyValue::Text(digest) if digest.len() == 64));
        sequences.push(sequence);
    }
    sequences.sort_unstable();
    assert_eq!(sequences, (1..=302).collect::<Vec<_>>());
    fixture.gate("release-control-terminal");
    let done = wait_status(&handle, "send", CommandStatus::Cancelled).await;
    assert!(!done.publication_pending);
    let finished = fixture
        .conversations
        .read_turn(&assistant.key.item_id)
        .await
        .unwrap();
    assert_appends(&finished, true);
    assert_no_pending_publication(&fixture.owner).await;
    let close = execution.close().await.unwrap();
    assert!(close.failure.is_none() && close.recovery_failure.is_none());
    assert!(close.adapter.failure.is_none() && close.adapter.cleanup_failure.is_none());
    assert!(close.adapter.reaped && close.adapter.unresolved.is_empty());
    let reopened = fixture.open().await;
    let next = reopened.handle();
    assert_eq!(next.accept(interrupt).await.unwrap(), control);
    assert_eq!(next.accept(send).await.unwrap(), done);
    assert_eq!(
        fixture
            .conversations
            .read_turn(&assistant.key.item_id)
            .await
            .unwrap(),
        finished
    );
    assert_no_pending_publication(&fixture.owner).await;
    assert_eq!(fixture.count("turn/interrupt"), 1);
    assert_eq!(fixture.count("turn/start"), 1);
    assert_eq!(fixture.count("thread/read"), 0);
    assert_eq!(fixture.count("thread/resume"), 0);
    let close = reopened.close().await.unwrap();
    assert!(close.failure.is_none() && close.recovery_failure.is_none() && close.adapter.reaped);
    fixture.owner.close().await.unwrap();
}

#[tokio::test]
async fn blocked_owner_keeps_original_control_deadline_and_reports_unknown_without_retry() {
    let ControlBurst {
        fixture,
        execution,
        handle,
        send,
        interrupt,
        release,
        blocked,
        ..
    } = blocked_control_burst().await;
    // Wait for actual adapter deadline/pipe cleanup, not a test timer that
    // closes it. The extra shutdown allowance only bounds observing real EOF.
    checkpoint(
        &fixture,
        "control-peer-eof",
        fixture.options.request_timeout + fixture.options.shutdown_timeout * 2,
    )
    .await;
    release.send(()).unwrap();
    blocked.await.unwrap();
    let close = tokio::time::timeout(WAIT, execution.wait_closed())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(close.adapter.failure, Some(Failure::Timeout));
    assert!(close.adapter.reaped);
    assert!(close.failure.is_some());
    assert!(close.recovery_failure.is_none());
    assert_eq!(close.adapter.unresolved.len(), 1);
    assert_eq!(close.adapter.unresolved[0].outcome, Outcome::OutcomeUnknown);
    let control = handle.query("interrupt").await.unwrap().unwrap();
    let original = handle.query("send").await.unwrap().unwrap();
    assert_eq!(control.status, CommandStatus::OutcomeUnknown);
    assert_eq!(original.status, CommandStatus::OutcomeUnknown);
    assert_eq!(control.command_id, interrupt.identity.command_id);
    assert_eq!(original.command_id, send.identity.command_id);
    assert!(!original.publication_pending);
    let reopened = fixture.open().await;
    assert_eq!(
        reopened.handle().accept(interrupt).await.unwrap().status,
        CommandStatus::OutcomeUnknown
    );
    assert_eq!(
        reopened.handle().accept(send).await.unwrap().status,
        CommandStatus::OutcomeUnknown
    );
    assert_eq!(fixture.count("turn/interrupt"), 1);
    assert_eq!(fixture.count("turn/start"), 1);
    assert!(reopened.close().await.unwrap().adapter.reaped);
    fixture.owner.close().await.unwrap();
}
