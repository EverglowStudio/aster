#![cfg(unix)]

use std::os::unix::fs::PermissionsExt;
use std::time::Duration;

use aster_codex::protocol::*;
use aster_codex::{
    Codex, Event, Events, Failure, MAX_DIAGNOSTIC_BYTES, MAX_PENDING_REQUESTS, Options, Outcome,
};
use serde_json::Value;
use tempfile::TempDir;

struct Fixture {
    directory: TempDir,
    options: Options,
}

impl Fixture {
    fn new(mode: &str) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let executable = directory.path().join("codex-fixture");
        std::fs::write(&executable, include_str!("fixtures/app_server.py")).unwrap();
        std::fs::set_permissions(&executable, std::fs::Permissions::from_mode(0o700)).unwrap();
        let mut options = Options::new(directory.path().canonicalize().unwrap());
        options.executable = executable;
        options.config_overrides.push(format!("fixture={mode}"));
        options.request_timeout = Duration::from_secs(5);
        options.shutdown_timeout = Duration::from_millis(200);
        Self { directory, options }
    }

    async fn spawn(&self) -> (Codex, Events) {
        tokio::time::timeout(Duration::from_secs(10), Codex::spawn(self.options.clone()))
            .await
            .unwrap()
            .unwrap()
    }

    fn messages(&self) -> Vec<Value> {
        std::fs::read_to_string(self.directory.path().join("calls.jsonl"))
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }

    fn count(&self, method: &str) -> usize {
        self.messages()
            .iter()
            .filter(|value| value["method"] == method)
            .count()
    }

    async fn wait_for(&self, method: &str) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while self.count(method) == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    }

    async fn checkpoint(&self, name: &str) -> Value {
        let path = self.directory.path().join(name);
        tokio::time::timeout(Duration::from_secs(5), async {
            while !path.exists() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
        })
        .await
        .unwrap()
    }

    fn open_gate(&self, name: &str) {
        std::fs::write(self.directory.path().join(name), b"").unwrap();
    }
}

fn start() -> TurnStartParams {
    TurnStartParams {
        thread_id: "thread-1".into(),
        input: vec![UserInput::text("Hello")],
        ..Default::default()
    }
}

fn target(adapter: &Codex) -> TurnTarget {
    TurnTarget {
        generation: adapter.generation(),
        thread_id: "thread-1".into(),
        turn_id: "turn-1".into(),
    }
}

async fn request(events: &mut Events) -> (ServerRequestToken, std::sync::Arc<ServerRequest>) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Event::ServerRequest { token, request, .. } = events.recv().await.unwrap() {
                return (token, request);
            }
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn actual_typed_methods_share_one_initialized_connection() {
    let fixture = Fixture::new("normal");
    let (adapter, mut events) = fixture.spawn().await;
    let first = adapter
        .thread_start(ThreadStartParams::default())
        .unwrap()
        .result()
        .await
        .unwrap();
    assert_eq!(first.thread.id, "thread-1");
    let resumed = adapter
        .thread_resume(ThreadResumeParams {
            thread_id: first.thread.id.clone(),
            ..Default::default()
        })
        .unwrap()
        .result()
        .await
        .unwrap();
    assert_eq!(resumed.thread.id, first.thread.id);
    let turn = adapter.turn_start(start()).unwrap().result().await.unwrap();
    assert_eq!(turn.turn.status, TurnStatus::InProgress);
    assert_eq!(
        adapter
            .turn_steer(
                target(&adapter),
                vec![UserInput::text("More")],
                Some("client-1".into())
            )
            .unwrap()
            .result()
            .await
            .unwrap()
            .turn_id,
        "turn-1"
    );
    adapter
        .turn_interrupt(target(&adapter))
        .unwrap()
        .result()
        .await
        .unwrap();
    let Event::Notification {
        notification: Notification::TurnCompleted(n),
        ..
    } = events.recv().await.unwrap()
    else {
        panic!("missing terminal event")
    };
    assert_eq!(n.turn.status, TurnStatus::Interrupted);
    let closed = adapter.close().await;
    assert!(closed.failure.is_none());
    assert!(closed.reaped);
    assert!(!closed.forced);
    assert_eq!(fixture.count("initialize"), 1);
    assert_eq!(fixture.count("initialized"), 1);
    assert_eq!(fixture.count("turn/start"), 1);
    assert_eq!(fixture.count("turn/steer"), 1);
    assert_eq!(fixture.count("turn/interrupt"), 1);
    assert_eq!(adapter.close().await.exit_code, closed.exit_code);
}

#[tokio::test]
async fn out_of_order_responses_correlate_to_their_original_call() {
    let fixture = Fixture::new("reorder");
    let (adapter, _events) = fixture.spawn().await;
    let a = adapter
        .thread_read(ThreadReadParams {
            thread_id: "a".into(),
            include_turns: true,
        })
        .unwrap();
    let b = adapter
        .thread_read(ThreadReadParams {
            thread_id: "b".into(),
            include_turns: false,
        })
        .unwrap();
    assert_ne!(a.key, b.key);
    let (a, b) = tokio::join!(a.result(), b.result());
    assert_eq!(a.unwrap().thread.id, "a");
    assert_eq!(b.unwrap().thread.id, "b");
    assert!(adapter.close().await.reaped);
}

#[tokio::test]
async fn server_request_response_is_typed_bound_and_written_only_once() {
    let fixture = Fixture::new("approval");
    let (adapter, mut events) = fixture.spawn().await;
    adapter.turn_start(start()).unwrap().result().await.unwrap();
    let (token, params) = request(&mut events).await;
    assert!(matches!(&*params, ServerRequest::CommandApproval(_)));
    assert_eq!(
        adapter
            .respond_command(token.clone(), CommandDecision::AcceptForSession)
            .unwrap()
            .result()
            .await
            .unwrap_err()
            .failure,
        Failure::InvalidResponse
    );
    assert_eq!(
        adapter
            .respond_file_change(token.clone(), FileChangeDecision::Accept)
            .unwrap()
            .result()
            .await
            .unwrap_err()
            .failure,
        Failure::InvalidResponse
    );
    adapter
        .respond_command(token.clone(), CommandDecision::Accept)
        .unwrap()
        .result()
        .await
        .unwrap();
    assert_eq!(
        adapter
            .respond_command(token, CommandDecision::Accept)
            .unwrap()
            .result()
            .await
            .unwrap_err()
            .failure,
        Failure::StaleRequest
    );
    adapter.close().await;
    let replies: Vec<_> = fixture
        .messages()
        .into_iter()
        .filter(|m| m["id"] == "approval-1")
        .collect();
    assert_eq!(replies.len(), 1);
    assert_eq!(replies[0]["result"]["decision"], "accept");
}

#[tokio::test]
async fn answers_validate_question_ids_and_preserve_integer_server_ids() {
    let fixture = Fixture::new("questions");
    let (adapter, mut events) = fixture.spawn().await;
    adapter.turn_start(start()).unwrap().result().await.unwrap();
    let (token, _) = request(&mut events).await;
    assert_eq!(token.request_id, RequestId::Integer(42));
    assert_eq!(
        adapter
            .respond_input(token.clone(), Answers::new())
            .unwrap()
            .result()
            .await
            .unwrap_err()
            .failure,
        Failure::InvalidResponse
    );
    let answers = Answers::from([(
        "color".into(),
        Answer {
            answers: vec!["Blue".into()],
        },
    )]);
    adapter
        .respond_input(token, answers)
        .unwrap()
        .result()
        .await
        .unwrap();
    adapter.close().await;
    let answer = fixture
        .messages()
        .into_iter()
        .find(|m| m["id"] == 42)
        .unwrap();
    assert_eq!(
        answer["result"]["answers"]["color"]["answers"],
        serde_json::json!(["Blue"])
    );
}

#[tokio::test]
async fn completion_and_reused_ids_invalidate_old_approvals() {
    let fixture = Fixture::new("expired");
    let (adapter, mut events) = fixture.spawn().await;
    adapter.turn_start(start()).unwrap().result().await.unwrap();
    let (old, _) = request(&mut events).await;
    assert!(matches!(
        events.recv().await.unwrap(),
        Event::Notification {
            notification: Notification::TurnCompleted(_),
            ..
        }
    ));
    assert_eq!(
        adapter
            .respond_command(old, CommandDecision::Accept)
            .unwrap()
            .result()
            .await
            .unwrap_err()
            .failure,
        Failure::StaleRequest
    );
    adapter.close().await;

    let fixture = Fixture::new("reuse");
    let (adapter, mut events) = fixture.spawn().await;
    adapter.turn_start(start()).unwrap().result().await.unwrap();
    let (old, _) = request(&mut events).await;
    adapter
        .respond_command(old.clone(), CommandDecision::Decline)
        .unwrap()
        .result()
        .await
        .unwrap();
    let (new, _) = request(&mut events).await;
    assert_ne!(old, new);
    assert_eq!(old.request_id, new.request_id);
    assert_eq!(
        adapter
            .respond_command(old, CommandDecision::Accept)
            .unwrap()
            .result()
            .await
            .unwrap_err()
            .failure,
        Failure::StaleRequest
    );
    adapter
        .respond_command(new, CommandDecision::Decline)
        .unwrap()
        .result()
        .await
        .unwrap();
    adapter.close().await;
}

#[tokio::test]
async fn restarted_process_rejects_old_generation_controls_and_tokens() {
    let fixture = Fixture::new("approval");
    let (old, mut events) = fixture.spawn().await;
    old.turn_start(start()).unwrap().result().await.unwrap();
    let (token, _) = request(&mut events).await;
    let turn = target(&old);
    old.close().await;
    let (new, _events) = fixture.spawn().await;
    assert_ne!(old.generation(), new.generation());
    assert_eq!(
        new.turn_interrupt(turn).err().unwrap().failure,
        Failure::StaleGeneration
    );
    assert_eq!(
        new.respond_command(token, CommandDecision::Accept)
            .err()
            .unwrap()
            .failure,
        Failure::StaleGeneration
    );
    new.close().await;
}

#[tokio::test]
async fn crashed_malformed_and_unmatched_replies_keep_unknown_outcome_without_replay() {
    for mode in ["crash", "malformed", "oversize", "bad-result", "wrong-id"] {
        let fixture = Fixture::new(mode);
        let (adapter, _events) = fixture.spawn().await;
        let pending = adapter.turn_start(start()).unwrap();
        let key = pending.key.clone();
        let error = pending.result().await.unwrap_err();
        assert_eq!(error.outcome, Outcome::OutcomeUnknown, "{mode}");
        assert_eq!(error.request, Some(key.clone()));
        let closed = adapter.wait_closed().await;
        assert!(closed.reaped);
        assert!(closed.failure.is_some());
        assert!(
            closed
                .unresolved
                .iter()
                .any(|e| e.request.as_ref() == Some(&key)),
            "{mode}"
        );
        assert_eq!(fixture.count("turn/start"), 1, "{mode}");
    }
}

#[tokio::test]
async fn remote_errors_are_rejections_and_do_not_close_the_transport() {
    let fixture = Fixture::new("rpc-error");
    let (adapter, _events) = fixture.spawn().await;
    let error = adapter
        .turn_start(start())
        .unwrap()
        .result()
        .await
        .unwrap_err();
    assert_eq!(error.outcome, Outcome::Rejected);
    assert!(matches!(error.failure, Failure::Remote(error) if error.code == -32001));
    adapter
        .thread_read(ThreadReadParams {
            thread_id: "thread-1".into(),
            include_turns: false,
        })
        .unwrap()
        .result()
        .await
        .unwrap();
    assert!(adapter.close().await.failure.is_none());
}

#[tokio::test]
async fn timeout_and_explicit_close_reap_and_do_not_retry() {
    let mut fixture = Fixture::new("hang");
    fixture.options.request_timeout = Duration::from_millis(500);
    let (adapter, _events) = fixture.spawn().await;
    let error = adapter
        .turn_start(start())
        .unwrap()
        .result()
        .await
        .unwrap_err();
    assert_eq!(error.failure, Failure::Timeout);
    assert_eq!(error.outcome, Outcome::OutcomeUnknown);
    assert!(adapter.wait_closed().await.reaped);
    assert_eq!(fixture.count("turn/start"), 1);

    let fixture = Fixture::new("close-hang");
    let (adapter, _events) = fixture.spawn().await;
    let pending = adapter.turn_start(start()).unwrap();
    fixture.wait_for("turn/start").await;
    let report = adapter.close().await;
    assert!(report.forced && report.reaped);
    assert_eq!(
        pending.result().await.unwrap_err().outcome,
        Outcome::OutcomeUnknown
    );
    assert_eq!(fixture.count("turn/start"), 1);
}

#[tokio::test]
async fn bounded_event_queue_fails_loudly_and_stderr_keeps_a_bounded_tail() {
    let fixture = Fixture::new("flood");
    let (adapter, _events) = fixture.spawn().await;
    let pending = adapter.turn_start(start()).unwrap();
    let report = adapter.wait_closed().await;
    assert_eq!(report.failure, Some(Failure::Capacity("event queue")));
    assert_eq!(
        pending.result().await.unwrap_err().outcome,
        Outcome::OutcomeUnknown
    );
    assert!(report.reaped);

    let fixture = Fixture::new("diagnostics");
    let (adapter, _events) = fixture.spawn().await;
    adapter.turn_start(start()).unwrap().result().await.unwrap();
    let report = adapter.close().await;
    assert_eq!(report.diagnostics.bytes.len(), MAX_DIAGNOSTIC_BYTES);
    assert_eq!(
        report.diagnostics.discarded_bytes,
        100000 - MAX_DIAGNOSTIC_BYTES as u64
    );
}

#[tokio::test]
async fn pending_budget_and_cancelled_queued_calls_do_not_dispatch() {
    let fixture = Fixture::new("hang");
    let (adapter, _events) = fixture.spawn().await;
    // This current-thread test does not yield until the queue is full.
    let mut calls = Vec::new();
    for _ in 0..MAX_PENDING_REQUESTS {
        calls.push(
            adapter
                .thread_read(ThreadReadParams {
                    thread_id: "thread-1".into(),
                    include_turns: false,
                })
                .unwrap(),
        );
    }
    assert_eq!(
        adapter
            .thread_read(ThreadReadParams {
                thread_id: "thread-1".into(),
                include_turns: false
            })
            .err()
            .unwrap()
            .failure,
        Failure::Capacity("pending requests")
    );
    calls.clear();
    let report = adapter.close().await;
    assert!(report.reaped);
    assert!(
        report
            .unresolved
            .iter()
            .all(|e| e.outcome == Outcome::NotSent)
    );
    assert_eq!(fixture.count("thread/read"), 0);
}

#[tokio::test]
async fn permission_file_and_unsupported_requests_use_actual_response_shapes() {
    for mode in ["permissions", "file", "unsupported"] {
        let fixture = Fixture::new(mode);
        let (adapter, mut events) = fixture.spawn().await;
        adapter.turn_start(start()).unwrap().result().await.unwrap();
        match mode {
            "permissions" => {
                let (token, _) = request(&mut events).await;
                adapter
                    .respond_permissions(
                        token,
                        PermissionDecision::Grant {
                            scope: PermissionScope::Turn,
                            strict_auto_review: true,
                        },
                    )
                    .unwrap()
                    .result()
                    .await
                    .unwrap();
            }
            "file" => {
                let (token, _) = request(&mut events).await;
                adapter
                    .respond_file_change(token, FileChangeDecision::Decline)
                    .unwrap()
                    .result()
                    .await
                    .unwrap();
            }
            _ => assert!(matches!(
                events.recv().await.unwrap(),
                Event::UnsupportedRequest { .. }
            )),
        }
        // A public server resolution notification proves that the peer read the
        // response, not merely that the writer accepted it locally.
        assert!(matches!(
            events.recv().await.unwrap(),
            Event::Notification {
                notification: Notification::ServerRequestResolved(_),
                ..
            }
        ));
        adapter.close().await;
        let response = fixture
            .messages()
            .into_iter()
            .find(|m| m.get("method").is_none())
            .unwrap();
        match mode {
            "permissions" => {
                assert_eq!(
                    response["result"]["permissions"]["network"]["enabled"],
                    true
                );
                assert_eq!(response["result"]["scope"], "turn");
            }
            "file" => assert_eq!(response["result"]["decision"], "decline"),
            _ => assert_eq!(response["error"]["code"], -32601),
        }
    }
}

#[tokio::test]
async fn event_identity_order_indices_and_final_snapshots_are_preserved() {
    let fixture = Fixture::new("stream");
    let (adapter, mut events) = fixture.spawn().await;
    adapter.turn_start(start()).unwrap().result().await.unwrap();
    let mut notifications = Vec::new();
    for sequence in 1..=4 {
        let event = events.recv().await.unwrap();
        assert_eq!(event.generation(), adapter.generation());
        assert_eq!(event.sequence(), sequence);
        let Event::Notification { notification, .. } = event else {
            panic!("wrong event kind")
        };
        notifications.push(notification);
    }
    let Notification::ReasoningSummaryDelta(reasoning) = &notifications[0] else {
        panic!("missing reasoning delta")
    };
    assert_eq!(reasoning.context.item_id, "item-1");
    assert_eq!(reasoning.fields["summaryIndex"], 2);
    let Notification::ItemCompleted(item) = &notifications[2] else {
        panic!("missing authoritative snapshot")
    };
    assert_eq!(item.item.fields["text"], "authoritative");
    assert_eq!(item.item.fields["phase"], "final_answer");
    let Notification::TurnCompleted(turn) = &notifications[3] else {
        panic!("missing terminal event")
    };
    assert_eq!(turn.turn.status, TurnStatus::Completed);
    adapter.close().await;
}

#[tokio::test]
async fn startup_reports_missing_executable_wrong_version_and_configuration_exit() {
    let mut fixture = Fixture::new("normal");
    let executable = fixture.options.executable.clone();
    fixture.options.executable = fixture.directory.path().join("not-installed");
    assert!(matches!(
        Codex::spawn(fixture.options.clone())
            .await
            .err()
            .unwrap()
            .failure,
        Failure::Spawn(_)
    ));
    fixture.options.executable = executable.clone();
    let script =
        include_str!("fixtures/app_server.py").replace("codex-cli 0.142.5", "codex-cli 0.0.0");
    std::fs::write(executable, script).unwrap();
    assert_eq!(
        Codex::spawn(fixture.options).await.err().unwrap().failure,
        Failure::VersionMismatch
    );

    let fixture = Fixture::new("init-error");
    let error = Codex::spawn(fixture.options).await.err().unwrap();
    let report = error.close_report.unwrap();
    assert!(report.reaped);
    assert_eq!(report.exit_code, Some(2));
    assert!(
        String::from_utf8_lossy(&report.diagnostics.bytes)
            .contains("fixture rejected configuration")
    );
}

#[tokio::test]
async fn oversize_outgoing_calls_never_reach_the_process() {
    let fixture = Fixture::new("normal");
    let (adapter, _events) = fixture.spawn().await;
    let error = adapter
        .turn_start(TurnStartParams {
            input: vec![UserInput::text("x".repeat(aster_codex::MAX_LINE_BYTES))],
            ..start()
        })
        .err()
        .unwrap();
    assert_eq!(error.outcome, Outcome::NotSent);
    assert!(matches!(error.failure, Failure::Capacity(_)));
    adapter.close().await;
    assert_eq!(fixture.count("turn/start"), 0);
}

#[tokio::test]
async fn losing_event_consumer_terminates_and_settles_accepted_calls() {
    let fixture = Fixture::new("hang");
    let (adapter, events) = fixture.spawn().await;
    let pending = adapter.turn_start(start()).unwrap();
    fixture.wait_for("turn/start").await;
    drop(events);
    let report = adapter.wait_closed().await;
    assert_eq!(
        report.failure,
        Some(Failure::Capacity("event consumer closed"))
    );
    assert!(report.reaped);
    assert_eq!(
        pending.result().await.unwrap_err().outcome,
        Outcome::OutcomeUnknown
    );
}

async fn invalidation_interrupts_backpressured_reply(invalidation: &str) {
    let mut fixture = Fixture::new(&format!("reply-backpressure-{invalidation}"));
    // Leave time to drain the real pipe after the autonomous failure settles the
    // waiter. A caller close must not be the operation that interrupts this write.
    fixture.options.shutdown_timeout = Duration::from_secs(3);
    let (adapter, mut events) = fixture.spawn().await;
    adapter.turn_start(start()).unwrap().result().await.unwrap();
    let (token, _) = request(&mut events).await;
    assert_eq!(token.request_id, RequestId::Integer(42));
    let answer_size = 3 * 1024 * 1024;
    let pending = adapter
        .respond_input(
            token,
            Answers::from([(
                "color".into(),
                Answer {
                    answers: vec!["x".repeat(answer_size)],
                },
            )]),
        )
        .unwrap();
    let key = pending.key.clone();
    let mut result = Box::pin(pending.result());
    let prefix = fixture.checkpoint("reply-prefix.json").await;
    assert_eq!(prefix["bytes"], 1);
    // The peer has already read a prefix but deliberately cannot read the rest.
    // Keeping the same future alive proves actual in-flight write backpressure.
    assert!(
        tokio::time::timeout(Duration::from_millis(50), &mut result)
            .await
            .is_err()
    );
    fixture.open_gate("invalidate-reply");
    let outcome = tokio::time::timeout(Duration::from_secs(2), &mut result).await;
    fixture.open_gate("resume-reading");
    let autonomous_close =
        tokio::time::timeout(Duration::from_secs(5), adapter.wait_closed()).await;
    // Clean up a broken candidate before failing, but never treat caller-driven
    // close as evidence that invalidation interrupted the blocked reply.
    if autonomous_close.is_err() {
        adapter.close().await;
    }
    let error = outcome
        .expect("invalidation did not wake the blocked writer")
        .unwrap_err();
    assert_eq!(error.failure, Failure::StaleRequest);
    assert_eq!(error.outcome, Outcome::OutcomeUnknown);
    assert_eq!(error.request.as_ref(), Some(&key));
    let report = autonomous_close.expect("adapter did not terminate autonomously");
    assert_eq!(report.failure, Some(Failure::StaleRequest));
    assert!(report.reaped);
    assert!(!report.forced);
    assert!(report.cleanup_failure.is_none());
    assert_eq!(report.exit_code, Some(0));
    assert!(report.unresolved.iter().any(|error| {
        error.request.as_ref() == Some(&key) && error.outcome == Outcome::OutcomeUnknown
    }));
    let reused = fixture.checkpoint("request-reused.json").await;
    assert_eq!(reused["request_id"], 42);
    assert_eq!(reused["invalidation"], invalidation);
    let drained = fixture.checkpoint("reply-drained.json").await;
    assert_eq!(
        drained["complete_line"], false,
        "old reply completed after request ID reuse"
    );
    let received = drained["bytes"].as_u64().unwrap();
    assert!(received > 0 && received < answer_size as u64);
    assert_eq!(fixture.count("turn/start"), 1);
}

#[tokio::test]
async fn resolved_interrupts_backpressured_reply_before_request_id_reuse_can_accept_it() {
    invalidation_interrupts_backpressured_reply("resolved").await;
}

#[tokio::test]
async fn turn_completion_interrupts_backpressured_reply_before_request_id_reuse_can_accept_it() {
    invalidation_interrupts_backpressured_reply("turn").await;
}

#[tokio::test]
async fn item_completion_interrupts_backpressured_reply_before_request_id_reuse_can_accept_it() {
    invalidation_interrupts_backpressured_reply("item").await;
}
