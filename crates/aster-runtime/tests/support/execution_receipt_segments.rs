//! Actual stdio, SQLite and owner controls cross the 4096-receipt boundary.

use super::*;
use std::collections::BTreeMap;

const WAIT: Duration = Duration::from_secs(60);

async fn status(handle: &ExecutionHandle, id: &str, expected: CommandStatus) -> CommandReceipt {
    tokio::time::timeout(WAIT, async {
        loop {
            let receipt = handle.query(id).await.unwrap().unwrap();
            if receipt.status == expected {
                return receipt;
            }
            assert!(
                !handle.changes().borrow().closed,
                "owner stopped before the durable fact"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}

fn segments(raw: &ItemBodySnapshot) -> &BTreeMap<String, ItemBodyValue> {
    let Some(ItemBodyValue::Map(fields)) = &raw.structured else {
        panic!("body")
    };
    assert_eq!(fields["schema_version"], ItemBodyValue::Integer(2));
    let ItemBodyValue::Map(segments) = &fields["event_segments"] else {
        panic!("segments")
    };
    segments
}

fn assert_body(snapshot: &TurnSnapshot, complete: bool) {
    let TurnContent::Ready(body) = &snapshot.content else {
        panic!("ready")
    };
    assert_eq!(body.next_sequence, if complete { 4105 } else { 4103 });
    assert_eq!(
        body.status,
        if complete {
            TurnStatus::Completed
        } else {
            TurnStatus::Running
        }
    );
    assert_eq!(body.entries.len(), 1);
    assert_eq!(body.entries[0].blocks.len(), 1);
    assert_eq!(
        body.entries[0].blocks[0].content,
        BlockContent::Text {
            text: format!(
                "result🙂{}",
                (0..4100)
                    .map(|index| format!("{index:04};"))
                    .collect::<String>()
            ),
        }
    );
}

#[tokio::test]
async fn owner_publishes_over_4096_stdio_events_and_preserves_control_and_receipts() {
    // This workload observes at most 120 seconds including both owner opens.
    // The actual control RPC keeps the production 60-second absolute deadline.
    tokio::time::timeout(Duration::from_secs(120), Box::pin(run_owner()))
        .await
        .unwrap();
}

async fn run_owner() {
    let mut fixture = Fixture::new("receipt-segments").await;
    let defaults = Options::new(fixture.temp.path().canonicalize().unwrap());
    fixture.options.request_timeout = defaults.request_timeout;
    fixture.options.shutdown_timeout = defaults.shutdown_timeout;
    assert_eq!(fixture.options.request_timeout, Duration::from_secs(60));
    assert_eq!(fixture.options.shutdown_timeout, Duration::from_secs(3));
    let execution = fixture.open().await;
    let handle = execution.handle();
    let conversation = fixture.conversation("receipt-segments").await;
    fixture.task(&handle, &conversation.item_id, "create").await;
    let send = fixture
        .send(&handle, &conversation.item_id, "send", "hold-receipts")
        .await;
    let running = wait_status(&handle, "send", CommandStatus::Running).await;
    let input = fixture
        .input("steer-input", &conversation.item_id, "synthetic control")
        .await;
    let steer = fixture.envelope(
        "steer",
        &conversation.item_id,
        Command::Steer {
            target: target(&running),
            input,
        },
    );
    handle.accept(steer.clone()).await.unwrap();
    let control = status(&handle, "steer", CommandStatus::Completed).await;
    assert_eq!(control.command_id, steer.identity.command_id);
    assert_eq!(control.digest, steer.identity.digest);
    assert!(control.failure.is_none());
    assert_eq!(fixture.count("turn/steer"), 1);
    tokio::time::timeout(WAIT, async {
        while !fixture
            .temp
            .path()
            .join("receipt-control-response-written")
            .exists()
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let turns = fixture
        .conversations
        .turns(&conversation.item_id, String::new(), 16)
        .await
        .unwrap();
    let assistants: Vec<_> = turns
        .entries
        .into_iter()
        .filter(|turn| turn.record.role == TurnRole::Assistant)
        .collect();
    assert_eq!(assistants.len(), 1);
    let record = &assistants[0].record;
    // A final item snapshot is withheld until every incremental event is checked.
    let before = tokio::time::timeout(WAIT, async {
        loop {
            let snapshot = fixture
                .conversations
                .read_turn(&record.key.item_id)
                .await
                .unwrap();
            if matches!(&snapshot.content, TurnContent::Ready(body) if body.next_sequence == 4103) {
                break snapshot;
            }
            assert!(!handle.changes().borrow().closed);
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_body(&before, false);
    let raw = fixture
        .owner
        .item_body_get(record.key.clone())
        .await
        .unwrap();
    let segments = segments(&raw);
    assert_eq!(segments.len(), 2);
    let mut sequences = Vec::new();
    let prefix = format!("codex:{}:", running.generation.unwrap());
    for (start, value) in segments {
        let ItemBodyValue::Map(receipts) = value else {
            panic!("receipts")
        };
        assert_eq!(receipts.len(), if start == "1" { 4096 } else { 6 });
        for (id, receipt) in receipts {
            assert!(id.starts_with(&prefix));
            let ItemBodyValue::Map(fields) = receipt else {
                panic!("receipt")
            };
            let ItemBodyValue::Integer(sequence) = fields["sequence"] else {
                panic!("sequence")
            };
            assert!(matches!(&fields["digest"], ItemBodyValue::Text(digest) if digest.len() == 64));
            sequences.push(sequence);
        }
    }
    sequences.sort_unstable();
    assert_eq!(sequences, (1..=4102).collect::<Vec<_>>());
    let sealed = segments["1"].clone();
    fixture.gate("release-receipt-terminal");
    let done = status(&handle, "send", CommandStatus::Completed).await;
    assert_eq!(done.command_id, send.identity.command_id);
    assert_eq!(done.digest, send.identity.digest);
    assert!(done.failure.is_none() && !done.publication_pending);
    let finished = fixture
        .conversations
        .read_turn(&record.key.item_id)
        .await
        .unwrap();
    assert_body(&finished, true);
    let final_raw = fixture
        .owner
        .item_body_get(record.key.clone())
        .await
        .unwrap();
    assert_eq!(self::segments(&final_raw)["1"], sealed);
    assert_no_pending_publication(&fixture.owner).await;
    let close = execution.close().await.unwrap();
    assert!(close.failure.is_none() && close.recovery_failure.is_none());
    assert!(close.adapter.failure.is_none() && close.adapter.cleanup_failure.is_none());
    assert!(close.adapter.reaped && !close.adapter.forced && close.adapter.unresolved.is_empty());
    fixture.owner.close().await.unwrap();

    let url = format!("sqlite:{}", fixture.temp.path().join("weft.db").display());
    let owner = Owner::open(&url).await.unwrap();
    let conversations = Conversations::for_owner(owner.clone(), WORKSPACE.into()).unwrap();
    let reopened = ExecutionOwner::open(owner.clone(), WORKSPACE.into(), fixture.options.clone())
        .await
        .unwrap();
    assert_eq!(reopened.handle().accept(send).await.unwrap(), done);
    assert_eq!(reopened.handle().accept(steer).await.unwrap(), control);
    assert_eq!(
        conversations.read_turn(&record.key.item_id).await.unwrap(),
        finished
    );
    assert_eq!(
        owner.item_body_get(record.key.clone()).await.unwrap(),
        final_raw
    );
    assert_no_pending_publication(&owner).await;
    assert_eq!(fixture.count("turn/start"), 1);
    assert_eq!(fixture.count("turn/steer"), 1);
    assert_eq!(fixture.count("thread/read"), 0);
    assert_eq!(fixture.count("thread/resume"), 0);
    let close = reopened.close().await.unwrap();
    assert!(close.failure.is_none() && close.recovery_failure.is_none());
    assert!(
        close.adapter.failure.is_none()
            && close.adapter.cleanup_failure.is_none()
            && close.adapter.reaped
    );
    owner.close().await.unwrap();
}
