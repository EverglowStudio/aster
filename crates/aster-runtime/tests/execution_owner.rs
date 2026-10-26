#![cfg(unix)]

#[path = "support/execution_batching.rs"]
mod execution_batching;
#[path = "support/execution_failures.rs"]
mod execution_failures;
#[path = "support/execution_observation.rs"]
mod execution_observation;
#[path = "support/execution_receipt_segments.rs"]
mod execution_receipt_segments;
#[path = "support/execution_input.rs"]
mod input_not_ready;

use std::{os::unix::fs::PermissionsExt, sync::Arc, time::Duration};

use aster_codex::{
    Options, TurnTarget,
    protocol::{Answer, CommandDecision},
};
use aster_core::{conversation::*, publisher::ProjectRepository};
use aster_runtime::{command::*, execution::*};
use serde_json::Value;
use weft_core::{
    ErrorCode,
    client::Client,
    items::*,
    relay::{RelayDelivery, RelayReceipt},
    service::Owner,
};

const WORKSPACE: &str = "execution-test";
struct Fixture {
    temp: tempfile::TempDir,
    owner: Arc<Owner>,
    conversations: Conversations,
    project_id: String,
    options: Options,
}
impl Fixture {
    async fn new(mode: &str) -> Self {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("project");
        std::fs::create_dir(&root).unwrap();
        let url = format!("sqlite:{}", temp.path().join("weft.db").display());
        let owner = Owner::open(&url).await.unwrap();
        let projects = ProjectRepository::open(owner.clone(), WORKSPACE.into())
            .await
            .unwrap();
        let project_id = projects
            .create_project(root, "Synthetic project".into())
            .await
            .unwrap()
            .project_id;
        let executable = temp.path().join("codex-fixture");
        std::fs::write(&executable, include_str!("fixtures/execution_server.py")).unwrap();
        std::fs::set_permissions(&executable, std::fs::Permissions::from_mode(0o700)).unwrap();
        let mut options = Options::new(temp.path().canonicalize().unwrap());
        options.executable = executable;
        options.config_overrides.push(format!("fixture={mode}"));
        options.request_timeout = Duration::from_secs(5);
        options.shutdown_timeout = Duration::from_millis(200);
        let conversations = Conversations::for_owner(owner.clone(), WORKSPACE.into()).unwrap();
        Self {
            temp,
            owner,
            conversations,
            project_id,
            options,
        }
    }
    async fn open(&self) -> ExecutionOwner {
        ExecutionOwner::open(self.owner.clone(), WORKSPACE.into(), self.options.clone())
            .await
            .unwrap()
    }
    async fn conversation(&self, name: &str) -> Conversation {
        self.conversations
            .create_conversation(
                name,
                name.into(),
                self.project_id.clone(),
                self.owner.identity().into(),
            )
            .await
            .unwrap()
            .conversation
    }
    fn envelope(&self, id: &str, conversation: &str, command: Command) -> CommandEnvelope {
        CommandEnvelope::new(
            WORKSPACE.into(),
            self.owner.identity().into(),
            id.into(),
            CommandPayload {
                conversation_id: conversation.into(),
                command,
            },
        )
        .unwrap()
    }
    async fn input(&self, id: &str, conversation: &str, text: &str) -> InputReference {
        let input = self
            .conversations
            .submit_input(id, conversation, None, text.into())
            .await
            .unwrap();
        reference(input)
    }
    async fn task(&self, handle: &ExecutionHandle, conversation: &str, id: &str) -> CommandReceipt {
        handle
            .accept(self.envelope(id, conversation, Command::CreateTask { model: None }))
            .await
            .unwrap();
        wait_status(handle, id, CommandStatus::Completed).await
    }
    async fn send(
        &self,
        handle: &ExecutionHandle,
        conversation: &str,
        id: &str,
        text: &str,
    ) -> CommandEnvelope {
        let input = self.input(&format!("input-{id}"), conversation, text).await;
        let envelope = self.envelope(
            id,
            conversation,
            Command::Send {
                input,
                document_ids: vec![],
            },
        );
        handle.accept(envelope.clone()).await.unwrap();
        envelope
    }
    fn calls(&self) -> Vec<Value> {
        std::fs::read_to_string(self.temp.path().join("calls.jsonl"))
            .unwrap_or_default()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }
    fn count(&self, method: &str) -> usize {
        self.calls()
            .iter()
            .filter(|v| v["method"] == method)
            .count()
    }
    fn gate(&self, name: &str) {
        std::fs::write(self.temp.path().join(name), b"").unwrap();
    }
}
fn reference(input: SubmittedInput) -> InputReference {
    InputReference {
        item_id: input.turn.snapshot.record.key.item_id,
        version: input.turn.snapshot.state.applied_version,
        text_digest: input.text_digest,
    }
}
async fn wait_status(handle: &ExecutionHandle, id: &str, status: CommandStatus) -> CommandReceipt {
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if let Some(receipt) = handle.query(id).await.unwrap()
                && receipt.status == status
            {
                return receipt;
            }
            let state = handle.changes().borrow().clone();
            assert!(
                !state.closed,
                "worker stopped before requested fact: {state:?}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}
async fn wait_requests(handle: &ExecutionHandle, count: usize) -> Vec<PendingRequest> {
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let requests = handle.requests().await.unwrap();
            if requests.len() == count {
                return requests;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}
fn target(receipt: &CommandReceipt) -> TurnTarget {
    TurnTarget {
        generation: receipt.generation.unwrap(),
        thread_id: receipt.thread_id.clone().unwrap(),
        turn_id: receipt.turn_id.clone().unwrap(),
    }
}

async fn copy_manifest(
    source: &Client,
    destination: &Client,
    manifest: &ItemManifest,
) -> ItemBatchReceipt {
    let response = destination
        .item_receive_manifest(ReceiveItemManifest {
            space: manifest.space.clone(),
            manifest: manifest.clone(),
        })
        .await
        .unwrap();
    assert_eq!(response.receipts.len(), 1);
    assert_eq!(response.receipts[0].batch_id, manifest.batch_id);
    let mut receipt = response.receipts[0].clone();
    for part in &manifest.parts {
        for offset in (0..part.bytes).step_by(MAX_ITEM_FRAGMENT_CHUNK_BYTES) {
            let chunk = source
                .item_fragment(GetItemFragment {
                    space: manifest.space.clone(),
                    batch_id: manifest.batch_id.clone(),
                    doc_id: part.doc_id.clone(),
                    offset,
                })
                .await
                .unwrap()
                .expect("fixture source fragment is complete");
            assert_eq!(chunk.hash, part.hash);
            assert_eq!(chunk.total_bytes, part.bytes);
            let ack = destination
                .item_receive_fragment(ReceiveItemFragment {
                    space: manifest.space.clone(),
                    chunk,
                })
                .await
                .unwrap();
            assert!(ack.durable);
            assert_eq!(ack.offset, offset);
            receipt = ack.operation.expect("manifest is already durable");
        }
    }
    assert!(receipt.durable);
    receipt
}

async fn copy_organization(source: &Client, destination: &Client, space: &ItemSpaceKey) {
    let mut after = 0;
    let mut epoch = None;
    loop {
        let page = source
            .item_page(PageItems {
                space: space.clone(),
                epoch: epoch.clone(),
                after,
                // Exercise epoch-bound continuation with this small fixture.
                limit: 1,
            })
            .await
            .unwrap();
        epoch = Some(page.state.epoch.clone());
        for entry in page.entries {
            assert_eq!(entry.sequence, after + 1);
            assert!(
                copy_manifest(source, destination, &entry.manifest)
                    .await
                    .applied
            );
            after = entry.sequence;
        }
        assert_eq!(after, page.through);
        if !page.has_more {
            assert_eq!(after, page.state.head);
            break;
        }
    }
}

#[tokio::test]
async fn lan_and_relay_duplicates_dispatch_once_and_terminal_events_win_delayed_start_response() {
    let fixture = Fixture::new("complete-before-response").await;
    let execution = fixture.open().await;
    let handle = execution.handle();
    let conversation = fixture.conversation("first").await;
    fixture.task(&handle, &conversation.item_id, "create").await;
    let envelope = fixture
        .send(&handle, &conversation.item_id, "send", "quick")
        .await;
    let relay = envelope.to_relay().unwrap();
    let receipt = RelayReceipt {
        command: relay.command,
        sequence: 1,
        revision: 1,
        withdrawn: false,
        acknowledged_revision: 0,
    };
    let accepted = handle
        .accept_delivery(RelayDelivery {
            receipt,
            context: Some(relay.context),
            payload: Some(relay.payload),
        })
        .await
        .unwrap();
    assert!(matches!(accepted, DeliveryAcceptance::Command(_)));
    let done = wait_status(&handle, "send", CommandStatus::Completed).await;
    assert!(!done.publication_pending);
    let mut changed = envelope.payload.clone();
    changed.command = Command::CreateTask { model: None };
    let changed = CommandEnvelope::new(
        WORKSPACE.into(),
        fixture.owner.identity().into(),
        "send".into(),
        changed,
    )
    .unwrap();
    assert_eq!(
        handle.accept(changed).await.unwrap_err().code,
        ErrorCode::Aborted
    );
    assert_eq!(fixture.count("turn/start"), 1);
    let turns = fixture
        .conversations
        .turns(&conversation.item_id, String::new(), 16)
        .await
        .unwrap();
    let assistant = turns
        .entries
        .iter()
        .find(|turn| turn.record.role == TurnRole::Assistant)
        .unwrap();
    let snapshot = fixture
        .conversations
        .read_turn(&assistant.record.key.item_id)
        .await
        .unwrap();
    let TurnContent::Ready(body) = snapshot.content else {
        panic!("ready transcript")
    };
    assert_eq!(body.status, TurnStatus::Completed);
    assert_eq!(
        body.entries[0].blocks[0].content,
        BlockContent::Text {
            text: "result🙂".into()
        }
    );
    let close = execution.close().await.unwrap();
    assert!(close.adapter.reaped);
    assert!(close.failure.is_none());
    assert_eq!(
        handle.query("send").await.unwrap().unwrap().status,
        CommandStatus::Completed
    );
    fixture.owner.close().await.unwrap();
}

#[tokio::test]
async fn bounded_event_burst_publishes_every_delta_and_reopens_without_dispatch() {
    let fixture = Fixture::new("event-burst").await;
    let execution = fixture.open().await;
    let handle = execution.handle();
    let conversation = fixture.conversation("event-burst").await;
    fixture.task(&handle, &conversation.item_id, "create").await;
    let envelope = fixture
        .send(&handle, &conversation.item_id, "burst", "quick")
        .await;
    let done = wait_status(&handle, "burst", CommandStatus::Completed).await;
    assert_eq!(done.command_id, envelope.identity.command_id);
    assert_eq!(done.digest, envelope.identity.digest);
    assert!(done.failure.is_none());
    assert!(!done.publication_pending);
    assert_eq!(handle.accept(envelope.clone()).await.unwrap(), done);

    let turns = fixture
        .conversations
        .turns(&conversation.item_id, String::new(), 16)
        .await
        .unwrap();
    let assistants: Vec<_> = turns
        .entries
        .iter()
        .filter(|turn| turn.record.role == TurnRole::Assistant)
        .collect();
    assert_eq!(assistants.len(), 1);
    let item_id = assistants[0].record.key.item_id.clone();
    let snapshot = fixture.conversations.read_turn(&item_id).await.unwrap();
    let TurnContent::Ready(body) = &snapshot.content else {
        panic!("ready burst transcript");
    };
    assert_eq!(body.status, TurnStatus::Completed);
    assert!(body.error.is_none());
    // Item start, every delta, item completion and turn completion must each
    // survive normalization/publication. The final snapshot cannot hide loss.
    assert_eq!(body.next_sequence, 300 + 4);
    assert_eq!(body.entries.len(), 1);
    assert_eq!(body.entries[0].status, TurnStatus::Completed);
    assert_eq!(body.entries[0].blocks.len(), 1);
    assert_eq!(
        body.entries[0].blocks[0].content,
        BlockContent::Text {
            text: (0..300).map(|index| format!("{index:03};")).collect(),
        }
    );
    let source = snapshot.record.source.as_ref().unwrap();
    assert_eq!(Some(&source.thread_id), done.thread_id.as_ref());
    assert_eq!(Some(&source.turn_id), done.turn_id.as_ref());
    assert!(done.generation.is_some());
    assert_no_pending_publication(&fixture.owner).await;

    let close = execution.close().await.unwrap();
    assert!(close.failure.is_none() && close.recovery_failure.is_none());
    assert!(close.adapter.failure.is_none() && close.adapter.cleanup_failure.is_none());
    assert!(close.adapter.reaped && !close.adapter.forced);
    assert!(close.adapter.unresolved.is_empty());
    assert_eq!(fixture.count("thread/start"), 1);
    assert_eq!(fixture.count("turn/start"), 1);

    let reopened = fixture.open().await;
    let next = reopened.handle();
    assert_eq!(next.query("burst").await.unwrap().unwrap(), done);
    assert_eq!(next.accept(envelope).await.unwrap(), done);
    assert_eq!(
        fixture.conversations.read_turn(&item_id).await.unwrap(),
        snapshot
    );
    assert_no_pending_publication(&fixture.owner).await;
    let close = reopened.close().await.unwrap();
    assert!(close.failure.is_none() && close.recovery_failure.is_none());
    assert!(close.adapter.failure.is_none() && close.adapter.cleanup_failure.is_none());
    assert!(close.adapter.reaped && !close.adapter.forced);
    assert!(close.adapter.unresolved.is_empty());
    assert_eq!(fixture.count("thread/start"), 1);
    assert_eq!(fixture.count("turn/start"), 1);
    assert_eq!(fixture.count("thread/resume"), 0);
    assert_eq!(fixture.count("thread/read"), 0);
    fixture.owner.close().await.unwrap();
}

async fn assert_no_pending_publication(owner: &Owner) {
    use sea_orm::{
        ConnectionTrait,
        sea_query::{Alias, Query},
    };

    // Verify committed SQL, not just the public receipt or an in-memory watch.
    owner
        .storage(|store| {
            Box::pin(async move {
                let columns = ["event_count", "event_bytes", "pending_bytes"];
                let query = Query::select()
                    .columns(columns.map(Alias::new))
                    .from(Alias::new("aster_execution_scope"))
                    .to_owned();
                let rows = store.connection().query_all(&query).await.unwrap();
                assert_eq!(rows.len(), 1);
                assert_eq!(
                    columns.map(|name| rows[0].try_get::<i64>("", name).unwrap()),
                    [0; 3]
                );
                let query = Query::select()
                    .column(Alias::new("id"))
                    .from(Alias::new("aster_execution_outbox"))
                    .to_owned();
                assert!(
                    store
                        .connection()
                        .query_all(&query)
                        .await
                        .unwrap()
                        .is_empty()
                );
                Ok(())
            })
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn conversation_fifo_other_conversation_progress_stale_controls_and_withdrawal_cutoff() {
    let fixture = Fixture::new("normal").await;
    let execution = fixture.open().await;
    let handle = execution.handle();
    let first = fixture.conversation("first").await;
    let other = fixture.conversation("other").await;
    fixture.task(&handle, &first.item_id, "create-first").await;
    fixture.task(&handle, &other.item_id, "create-other").await;
    let running = fixture
        .send(&handle, &first.item_id, "holding", "hold")
        .await;
    let active = wait_status(&handle, "holding", CommandStatus::Running).await;
    let queued = fixture
        .send(&handle, &first.item_id, "queued", "quick")
        .await;
    fixture
        .send(&handle, &first.item_id, "withdraw-me", "quick")
        .await;
    fixture
        .send(&handle, &other.item_id, "other-send", "quick")
        .await;
    wait_status(&handle, "other-send", CommandStatus::Completed).await;
    assert_eq!(
        handle.query("queued").await.unwrap().unwrap().status,
        CommandStatus::Queued
    );
    assert!(
        fixture
            .calls()
            .iter()
            .all(|call| call["command"] != "queued")
    );
    let identity = handle.query("withdraw-me").await.unwrap().unwrap();
    let mut withdraw = queued.identity.clone();
    withdraw.command_id = identity.command_id;
    withdraw.digest = identity.digest;
    assert!(matches!(
        handle.withdraw(withdraw).await.unwrap(),
        Withdrawal::Withdrawn(_)
    ));
    assert!(matches!(
        handle.withdraw(running.identity).await.unwrap(),
        Withdrawal::TooLate(_)
    ));
    let mut stale = target(&active);
    stale.turn_id = "obsolete-turn".into();
    let rejected = handle
        .accept(fixture.envelope(
            "stale",
            &first.item_id,
            Command::Interrupt { target: stale },
        ))
        .await
        .unwrap();
    assert_eq!(rejected.failure, Some(CommandFailure::StaleControl));
    assert_eq!(fixture.count("turn/interrupt"), 0);
    let steer = fixture
        .input("steer-input", &first.item_id, "more detail")
        .await;
    handle
        .accept(fixture.envelope(
            "steer",
            &first.item_id,
            Command::Steer {
                target: target(&active),
                input: steer,
            },
        ))
        .await
        .unwrap();
    wait_status(&handle, "steer", CommandStatus::Completed).await;
    handle
        .accept(fixture.envelope(
            "interrupt",
            &first.item_id,
            Command::Interrupt {
                target: target(&active),
            },
        ))
        .await
        .unwrap();
    wait_status(&handle, "holding", CommandStatus::Cancelled).await;
    wait_status(&handle, "queued", CommandStatus::Completed).await;
    let calls = fixture.calls();
    let sends: Vec<_> = calls
        .iter()
        .filter(|call| call["method"] == "turn/start")
        .map(|call| call["command"].as_str().unwrap())
        .collect();
    assert_eq!(sends, ["holding", "other-send", "queued"]);
    assert!(execution.close().await.unwrap().adapter.reaped);
    fixture.owner.close().await.unwrap();
}

#[tokio::test]
async fn responses_remain_awaiting_resolution_and_old_generation_tokens_are_rejected() {
    let fixture = Fixture::new("normal").await;
    let execution = fixture.open().await;
    let handle = execution.handle();
    let question = fixture.conversation("question").await;
    let approval = fixture.conversation("approval").await;
    fixture
        .task(&handle, &question.item_id, "create-question")
        .await;
    fixture
        .task(&handle, &approval.item_id, "create-approval")
        .await;
    fixture
        .send(&handle, &question.item_id, "question-send", "question")
        .await;
    fixture
        .send(&handle, &approval.item_id, "approval-send", "approval")
        .await;
    let requests = wait_requests(&handle, 2).await;
    let question_token = requests
        .iter()
        .find(|r| r.conversation_id == question.item_id)
        .unwrap()
        .token
        .clone();
    let approval_token = requests
        .iter()
        .find(|r| r.conversation_id == approval.item_id)
        .unwrap()
        .token
        .clone();
    let answer = Command::RespondInput {
        token: question_token.clone(),
        answers: [(
            "choice".into(),
            Answer {
                answers: vec!["synthetic-secret".into()],
            },
        )]
        .into(),
    };
    handle
        .accept(fixture.envelope("answer", &question.item_id, answer.clone()))
        .await
        .unwrap();
    handle
        .accept(fixture.envelope(
            "approval-response",
            &approval.item_id,
            Command::RespondApproval {
                token: approval_token,
                response: ApprovalResponse::Command(CommandDecision::Accept),
            },
        ))
        .await
        .unwrap();
    wait_status(&handle, "answer", CommandStatus::AwaitingResolution).await;
    wait_status(
        &handle,
        "approval-response",
        CommandStatus::AwaitingResolution,
    )
    .await;
    assert_eq!(
        handle.query("question-send").await.unwrap().unwrap().status,
        CommandStatus::WaitingForUser
    );
    fixture.gate("resolve-requests");
    wait_status(&handle, "question-send", CommandStatus::Completed).await;
    wait_status(&handle, "approval-send", CommandStatus::Completed).await;
    wait_status(&handle, "answer", CommandStatus::Completed).await;
    assert!(execution.close().await.unwrap().adapter.reaped);
    let reopened = fixture.open().await;
    let reopened_handle = reopened.handle();
    let stale = reopened_handle
        .accept(fixture.envelope("stale-answer", &question.item_id, answer))
        .await
        .unwrap();
    assert_eq!(stale.status, CommandStatus::Failed);
    assert_eq!(stale.failure, Some(CommandFailure::StaleControl));
    assert_eq!(fixture.count("response"), 2);
    assert!(reopened.close().await.unwrap().adapter.reaped);
    fixture.owner.close().await.unwrap();
    let bytes = std::fs::read(fixture.temp.path().join("weft.db")).unwrap();
    assert!(
        !bytes
            .windows(b"synthetic-secret".len())
            .any(|part| part == b"synthetic-secret")
    );
}

#[tokio::test]
async fn resolution_during_partial_response_write_never_becomes_success() {
    let fixture = Fixture::new("resolution-during-write").await;
    let execution = fixture.open().await;
    let handle = execution.handle();
    let conversation = fixture.conversation("question").await;
    fixture.task(&handle, &conversation.item_id, "create").await;
    fixture
        .send(&handle, &conversation.item_id, "send", "question")
        .await;
    let token = wait_requests(&handle, 1).await.remove(0).token;
    let answer = "x".repeat(192 * 1024);
    handle
        .accept(
            fixture.envelope(
                "answer",
                &conversation.item_id,
                Command::RespondInput {
                    token,
                    answers: [(
                        "choice".into(),
                        Answer {
                            answers: vec![answer],
                        },
                    )]
                    .into(),
                },
            ),
        )
        .await
        .unwrap();
    let close = tokio::time::timeout(Duration::from_secs(15), execution.wait_closed())
        .await
        .unwrap()
        .unwrap();
    assert!(close.adapter.reaped);
    assert!(close.adapter.failure.is_some());
    assert_eq!(
        handle.query("answer").await.unwrap().unwrap().status,
        CommandStatus::OutcomeUnknown
    );
    assert_eq!(
        handle.query("send").await.unwrap().unwrap().status,
        CommandStatus::OutcomeUnknown
    );
    fixture.owner.close().await.unwrap();
}

#[tokio::test]
async fn process_crash_is_unknown_and_public_readback_never_resends_turn_start() {
    for text in ["crash-known", "crash-unknown"] {
        let fixture = Fixture::new("normal").await;
        let execution = fixture.open().await;
        let handle = execution.handle();
        let conversation = fixture.conversation(text).await;
        fixture.task(&handle, &conversation.item_id, "create").await;
        let envelope = fixture
            .send(&handle, &conversation.item_id, "send", text)
            .await;
        let close = tokio::time::timeout(Duration::from_secs(15), execution.wait_closed())
            .await
            .unwrap()
            .unwrap();
        assert!(close.adapter.reaped);
        assert!(close.failure.is_some());
        assert_eq!(
            handle.query("send").await.unwrap().unwrap().status,
            CommandStatus::OutcomeUnknown
        );
        let reopened = fixture.open().await;
        let next = reopened.handle();
        assert_eq!(
            next.accept(envelope).await.unwrap().status,
            CommandStatus::OutcomeUnknown
        );
        next.reconcile(conversation.item_id.clone()).await.unwrap();
        let receipt = next.query("send").await.unwrap().unwrap();
        assert_eq!(
            receipt.status,
            if text == "crash-known" {
                CommandStatus::Completed
            } else {
                CommandStatus::OutcomeUnknown
            }
        );
        assert_eq!(fixture.count("turn/start"), 1);
        assert_eq!(fixture.count("thread/read"), 1);
        assert_eq!(fixture.count("thread/resume"), 1);
        assert!(reopened.close().await.unwrap().adapter.reaped);
        fixture.owner.close().await.unwrap();
    }
}

#[tokio::test]
async fn dropped_observers_do_not_cancel_accepted_work_or_process_cleanup() {
    let fixture = Fixture::new("slow-create").await;
    let execution = fixture.open().await;
    let handle = execution.handle();
    let conversation = fixture.conversation("first").await;
    let envelope = fixture.envelope(
        "create",
        &conversation.item_id,
        Command::CreateTask { model: None },
    );
    let mut observer = Box::pin(handle.accept(envelope));
    futures::future::poll_fn(|cx| {
        assert!(std::future::Future::poll(observer.as_mut(), cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
    drop(observer);
    wait_status(&handle, "create", CommandStatus::Dispatching).await;
    fixture.gate("release-create");
    wait_status(&handle, "create", CommandStatus::Completed).await;
    assert_eq!(fixture.count("thread/start"), 1);
    assert!(matches!(
        ExecutionOwner::open(
            fixture.owner.clone(),
            WORKSPACE.into(),
            fixture.options.clone()
        )
        .await,
        Err(OpenError::Storage(_))
    ));
    let mut close = Box::pin(execution.close());
    futures::future::poll_fn(|cx| {
        let _ = std::future::Future::poll(close.as_mut(), cx);
        std::task::Poll::Ready(())
    })
    .await;
    drop(close);
    assert!(execution.wait_closed().await.unwrap().adapter.reaped);
    // The borrowed platform owner is still available after execution cleanup.
    fixture.conversation("after-close").await;
    fixture.owner.close().await.unwrap();
}

#[tokio::test]
async fn missing_project_and_body_prefix_survive_reopen_without_dispatch() {
    let fixture = Fixture::new("normal").await;
    let peer = Owner::open("sqlite::memory:").await.unwrap();
    let remote = Conversations::for_owner(peer.clone(), WORKSPACE.into()).unwrap();
    let conversation = remote
        .create_conversation(
            "remote",
            "Remote".into(),
            fixture.project_id.clone(),
            fixture.owner.identity().into(),
        )
        .await
        .unwrap()
        .conversation;
    let input = remote
        .submit_input("remote-input", &conversation.item_id, None, "quick".into())
        .await
        .unwrap();
    let key = input.turn.snapshot.record.key.clone();
    let input = reference(input);
    let source = Client::direct(peer.clone());
    let target_client = Client::direct(fixture.owner.clone());
    copy_organization(&source, &target_client, remote.space()).await;
    let execution = fixture.open().await;
    let handle = execution.handle();
    fixture.task(&handle, &conversation.item_id, "create").await;
    std::fs::rename(
        fixture.temp.path().join("project"),
        fixture.temp.path().join("offline"),
    )
    .unwrap();
    handle
        .accept(fixture.envelope(
            "send",
            &conversation.item_id,
            Command::Send {
                input,
                document_ids: vec![],
            },
        ))
        .await
        .unwrap();
    wait_status(&handle, "send", CommandStatus::WaitingForProject).await;
    std::fs::rename(
        fixture.temp.path().join("offline"),
        fixture.temp.path().join("project"),
    )
    .unwrap();
    wait_status(&handle, "send", CommandStatus::WaitingForInput).await;
    assert_eq!(fixture.count("turn/start"), 0);
    assert!(
        target_client
            .item_body_get(key.clone())
            .await
            .unwrap()
            .state
            .selected
    );
    let page = source
        .item_body_page(PageItemBody {
            key: key.clone(),
            after: 0,
            limit: 64,
        })
        .await
        .unwrap();
    assert_eq!(page.through, page.state.head);
    let batches: Vec<_> = page
        .entries
        .into_iter()
        .map(|entry| ItemBodyImport {
            key: entry.key,
            schema_version: entry.schema_version,
            batch_id: entry.batch_id,
            bytes: entry.bytes,
        })
        .collect();
    assert!(batches.len() >= 2);
    target_client
        .item_body_import_many(ImportItemBody {
            key: key.clone(),
            entries: vec![batches[0].clone()],
        })
        .await
        .unwrap();
    assert_eq!(
        fixture
            .conversations
            .read_turn(&key.item_id)
            .await
            .unwrap()
            .content,
        TurnContent::Preparing
    );
    assert!(execution.close().await.unwrap().adapter.reaped);
    let reopened = fixture.open().await;
    let next = reopened.handle();
    assert_eq!(
        next.query("send").await.unwrap().unwrap().status,
        CommandStatus::WaitingForInput
    );
    assert_eq!(fixture.count("turn/start"), 0);
    assert!(
        target_client
            .item_body_get(key.clone())
            .await
            .unwrap()
            .state
            .selected
    );
    target_client
        .item_body_import_many(ImportItemBody {
            key,
            entries: batches,
        })
        .await
        .unwrap();
    wait_status(&next, "send", CommandStatus::Completed).await;
    assert_eq!(fixture.count("turn/start"), 1);
    assert_eq!(fixture.count("thread/resume"), 1);
    assert!(reopened.close().await.unwrap().adapter.reaped);
    peer.close().await.unwrap();
    fixture.owner.close().await.unwrap();
}
