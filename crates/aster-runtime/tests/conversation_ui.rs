//! Real SQLite, production Connect and `aster-runtime` owner; the subprocess is a protocol fixture.
#![cfg(unix)]

#[path = "support/conversation_review.rs"]
mod review;
#[path = "../../aster-core/tests/support/mod.rs"]
mod support;

use aster_client::execution::ExecutionClient;
use aster_core::{conversation::*, publisher::ProjectRepository};
use aster_ffi::*;
use aster_runtime::{command::*, execution::*, execution_service::ExecutionService};
use aster_ui::{ConversationActions, ConversationUi, PreparedCommand, WithdrawalState};
use futures::StreamExt;
use std::{
    os::unix::fs::PermissionsExt,
    sync::{Arc, atomic::Ordering},
    time::Duration,
};
use weft_core::{CancellationToken, ErrorCode, client::Client, items::*, relay::*, service::Owner};

const WORKSPACE: &str = "conversation-connect";
const WAIT: Duration = Duration::from_secs(15);

struct Fixture {
    temp: tempfile::TempDir,
    owner: Arc<Owner>,
    project: String,
    options: aster_codex::Options,
}
impl Fixture {
    async fn new(mode: &str) -> Self {
        let temp = tempfile::tempdir().unwrap();
        let owner = Owner::open(&format!(
            "sqlite:{}",
            temp.path().join("owner.db").display()
        ))
        .await
        .unwrap();
        let root = temp.path().join("project");
        std::fs::create_dir(&root).unwrap();
        let project = ProjectRepository::open(owner.clone(), WORKSPACE.into())
            .await
            .unwrap()
            .create_project(root, "Synthetic UI project".into())
            .await
            .unwrap()
            .project_id;
        let executable = temp.path().join("codex-fixture");
        std::fs::write(&executable, include_str!("fixtures/execution_server.py")).unwrap();
        std::fs::set_permissions(&executable, std::fs::Permissions::from_mode(0o700)).unwrap();
        let mut options = aster_codex::Options::new(temp.path().canonicalize().unwrap());
        options.executable = executable;
        options.config_overrides.push(format!("fixture={mode}"));
        options.request_timeout = Duration::from_secs(5);
        options.shutdown_timeout = Duration::from_millis(200);
        Self {
            temp,
            owner,
            project,
            options,
        }
    }
    async fn open(&self) -> ExecutionOwner {
        ExecutionOwner::open(self.owner.clone(), WORKSPACE.into(), self.options.clone())
            .await
            .unwrap()
    }
    fn gate(&self, name: &str) {
        std::fs::write(self.temp.path().join(name), b"").unwrap();
    }
    fn count(&self, method: &str) -> usize {
        std::fs::read_to_string(self.temp.path().join("calls.jsonl"))
            .unwrap_or_default()
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
            .filter(|v| v["method"] == method)
            .count()
    }
}

struct Endpoint {
    address: String,
    client: Client,
    execution: ExecutionClient,
    stop: CancellationToken,
    task: tokio::task::JoinHandle<std::io::Result<()>>,
}
impl Endpoint {
    async fn open(owner: Arc<Owner>, handle: ExecutionHandle) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = format!("http://{}", listener.local_addr().unwrap());
        let node = owner.identity().to_owned();
        let router = weft_core::rpc::router(weft_core::rpc::Handler::Owner {
            owner,
            allow_proxy: false,
        });
        let service =
            weft_core::rpc::configured_service(ExecutionService::new(handle).register(router));
        let stop = CancellationToken::new();
        let task = tokio::spawn(weft_core::server::serve_tcp_service(
            listener,
            service,
            stop.clone(),
        ));
        let client = Client::http(&address).unwrap();
        let execution = ExecutionClient::connect(client.clone(), WORKSPACE.into(), node).unwrap();
        execution.describe().await.unwrap();
        Self {
            address,
            client,
            execution,
            stop,
            task,
        }
    }
    fn views(&self, relay: Option<Client>) -> (Arc<ConversationUi>, Arc<ConversationActions>) {
        let ui = ConversationUi::new(self.client.clone(), WORKSPACE.into()).unwrap();
        let actions = ConversationActions::new(ui.clone(), self.execution.clone(), relay).unwrap();
        (ui, actions)
    }
    async fn close(self) {
        self.client.close().await;
        assert_eq!(self.client.stats.calls.load(Ordering::Acquire), 0);
        assert_eq!(self.client.stats.watches.load(Ordering::Acquire), 0);
        self.stop.cancel();
        tokio::time::timeout(WAIT, self.task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
}
async fn status(command: &PreparedCommand, expected: CommandStatus) -> CommandReceipt {
    tokio::time::timeout(WAIT, async {
        let mut states = command.states();
        while let Some(state) = states.next().await {
            if let Some(receipt) = state.owner
                && receipt.status == expected
            {
                return receipt;
            }
        }
        panic!("command observation ended before expected owner receipt")
    })
    .await
    .unwrap()
}
async fn created(actions: &ConversationActions, fixture: &Fixture, id: &str) -> String {
    let task = actions
        .create_task(id.into(), id.into(), fixture.project.clone(), None)
        .await
        .unwrap();
    task.submit().await.unwrap();
    status(&task, CommandStatus::Completed).await;
    task.current().conversation_id
}
async fn deliver(relay: &Client, handle: &ExecutionHandle, after: u64) -> Vec<DeliveryAcceptance> {
    let page = relay
        .relay_pull(PullRelay {
            target: handle.target(),
            after,
            limit: 64,
        })
        .await
        .unwrap();
    assert!(!page.has_more);
    let mut accepted = vec![];
    for entry in page.entries {
        assert_eq!(entry.receipt.acknowledged_revision, 0);
        accepted.push(handle.accept_delivery(entry).await.unwrap());
    }
    accepted
}

#[tokio::test]
async fn connect_and_relay_keep_one_identity_and_owner_decides_withdrawal() {
    let fixture = Fixture::new("normal").await;
    let execution = fixture.open().await;
    let handle = execution.handle();
    let endpoint = Endpoint::open(fixture.owner.clone(), handle.clone()).await;
    let relay_owner = Owner::open("sqlite::memory:").await.unwrap();
    let relay = Client::direct(relay_owner.clone());
    let (ui, actions) = endpoint.views(Some(relay.clone()));
    let conversation = created(&actions, &fixture, "create").await;
    let running = actions
        .send(
            "holding".into(),
            conversation.clone(),
            None,
            "hold".into(),
            vec![],
        )
        .await
        .unwrap();
    let envelope = running.envelope();
    let accepted = running.submit_relay().await.unwrap();
    assert_eq!(accepted.command, envelope.identity);
    assert!(running.current().owner.is_none());
    assert_eq!(
        running.current().phase,
        aster_ui::DeliveryPhase::RelayAccepted
    );
    running.submit().await.unwrap();
    let active = status(&running, CommandStatus::Running).await;
    assert!(matches!(
        &deliver(&relay, &handle, 0).await[..],
        [DeliveryAcceptance::Command(_)]
    ));
    assert_eq!(
        running.submit().await.unwrap().digest,
        envelope.identity.digest
    );
    assert_eq!(fixture.count("turn/start"), 1);
    let withdrawn = running.withdraw_relay().await.unwrap();
    assert!(withdrawn.withdrawn);
    assert_eq!(running.current().withdrawal, WithdrawalState::AwaitingOwner);
    deliver(&relay, &handle, accepted.revision).await;
    assert!(matches!(
        running.withdraw().await.unwrap(),
        Withdrawal::TooLate(_)
    ));
    assert_eq!(running.current().withdrawal, WithdrawalState::TooLate);

    let queued = actions
        .send(
            "queued".into(),
            conversation.clone(),
            None,
            "quick".into(),
            vec![],
        )
        .await
        .unwrap();
    queued.submit().await.unwrap();
    status(&queued, CommandStatus::Queued).await;
    assert!(matches!(
        queued.withdraw().await.unwrap(),
        Withdrawal::Withdrawn(_)
    ));
    let relay_only = actions
        .send(
            "relay-only".into(),
            conversation.clone(),
            None,
            "quick".into(),
            vec![],
        )
        .await
        .unwrap();
    let first = relay_only.submit_relay().await.unwrap();
    relay_only.withdraw_relay().await.unwrap();
    assert!(relay_only.current().owner.is_none());
    assert_eq!(
        relay_only.current().withdrawal,
        WithdrawalState::AwaitingOwner
    );
    deliver(&relay, &handle, first.revision).await;
    status(&relay_only, CommandStatus::Withdrawn).await;
    assert_eq!(relay_only.current().withdrawal, WithdrawalState::Withdrawn);

    let changed = CommandEnvelope::new(
        WORKSPACE.into(),
        fixture.owner.identity().into(),
        "holding".into(),
        CommandPayload {
            conversation_id: conversation.clone(),
            command: Command::CreateTask { model: None },
        },
    )
    .unwrap();
    assert_eq!(
        endpoint.execution.accept(changed).await.unwrap_err().code,
        ErrorCode::Aborted
    );
    let stop = actions
        .interrupt(
            "stop".into(),
            conversation,
            aster_codex::TurnTarget {
                generation: active.generation.unwrap(),
                thread_id: active.thread_id.unwrap(),
                turn_id: active.turn_id.unwrap(),
            },
        )
        .unwrap();
    stop.submit().await.unwrap();
    status(&running, CommandStatus::Cancelled).await;
    assert_eq!(fixture.count("turn/start"), 1);
    actions.close().await.unwrap();
    ui.close().await.unwrap();
    assert!(execution.close().await.unwrap().adapter.reaped);
    endpoint.close().await;
    relay.close().await;
    relay_owner.close().await.unwrap();
    fixture.owner.close().await.unwrap();
}

async fn ffi_status(command: &AsterPreparedCommand, expected: ChatCommandStatus) -> ChatReceipt {
    tokio::time::timeout(WAIT, async {
        let mut states = command.states();
        while let Some(state) = states.next().await {
            if let Some(receipt) = state.unwrap().owner
                && std::mem::discriminant(&receipt.status) == std::mem::discriminant(&expected)
            {
                return receipt;
            }
        }
        panic!("binding observation ended before expected owner receipt")
    })
    .await
    .unwrap()
}
async fn ffi_task(actions: &Arc<AsterConversationActions>, fixture: &Fixture, id: &str) -> String {
    let task = actions
        .clone()
        .create_task(id.into(), id.into(), fixture.project.clone(), None)
        .await
        .unwrap();
    task.submit().await.unwrap();
    ffi_status(&task, ChatCommandStatus::Completed).await;
    task.current().conversation_id
}

#[tokio::test]
async fn binding_requests_keep_full_tokens_and_stale_controls_never_dispatch() {
    let fixture = Fixture::new("normal").await;
    let execution = fixture.open().await;
    let endpoint = Endpoint::open(fixture.owner.clone(), execution.handle()).await;
    let relay_owner = Owner::open("sqlite::memory:").await.unwrap();
    let relay = Client::direct(relay_owner.clone());
    let binding = AsterConversations::from_clients(
        endpoint.client.clone(),
        WORKSPACE.into(),
        Some(endpoint.execution.clone()),
        Some(relay.clone()),
        false,
    )
    .unwrap();
    let actions = binding
        .commands(fixture.owner.identity().into())
        .await
        .unwrap();
    let question_id = ffi_task(&actions, &fixture, "question").await;
    let approval_id = ffi_task(&actions, &fixture, "approval").await;
    let question = actions
        .clone()
        .send(
            "question-send".into(),
            question_id.clone(),
            None,
            "question".into(),
            vec![],
        )
        .await
        .unwrap();
    let approval = actions
        .clone()
        .send(
            "approval-send".into(),
            approval_id.clone(),
            None,
            "approval".into(),
            vec![],
        )
        .await
        .unwrap();
    question.submit().await.unwrap();
    approval.submit().await.unwrap();
    ffi_status(&question, ChatCommandStatus::WaitingForUser).await;
    let active = ffi_status(&approval, ChatCommandStatus::WaitingForUser).await;
    let requests = tokio::time::timeout(WAIT, async {
        loop {
            let values = actions.requests().await.unwrap();
            if values.len() == 2 {
                break values;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let q = requests
        .iter()
        .find(|v| v.conversation_id == question_id)
        .unwrap();
    let ChatRequestContent::UserInput { questions, .. } = &q.content else {
        panic!("typed question")
    };
    assert!(questions[0].is_secret);
    assert_eq!(questions[0].id, "choice");
    assert!(matches!(q.token.request_id, ChatRequestId::String { .. }));
    let a = requests
        .iter()
        .find(|v| v.conversation_id == approval_id)
        .unwrap();
    assert!(
        matches!(&a.content, ChatRequestContent::CommandApproval { command: Some(v), .. } if v == "true")
    );

    let stale = actions
        .clone()
        .interrupt(
            "stale".into(),
            approval_id.clone(),
            ChatTurnTarget {
                generation: active.generation.clone().unwrap(),
                thread_id: active.thread_id.clone().unwrap(),
                turn_id: "old-turn".into(),
            },
        )
        .unwrap();
    let rejected = stale.submit().await.unwrap();
    assert!(matches!(
        rejected.failure,
        Some(ChatCommandFailure::StaleControl)
    ));
    assert_eq!(fixture.count("turn/interrupt"), 0);
    let mut wrong_token = q.token.clone();
    wrong_token.ordinal += 1;
    let wrong = actions
        .clone()
        .respond_input(
            "wrong-token".into(),
            question_id.clone(),
            wrong_token,
            vec![ChatAnswer {
                question_id: "choice".into(),
                answers: vec!["synthetic".into()],
            }],
        )
        .unwrap();
    assert!(matches!(
        wrong.submit().await.unwrap().failure,
        Some(ChatCommandFailure::StaleControl)
    ));
    assert_eq!(fixture.count("response"), 0);

    let answer = actions
        .clone()
        .respond_input(
            "answer".into(),
            question_id,
            q.token.clone(),
            vec![ChatAnswer {
                question_id: "choice".into(),
                answers: vec!["synthetic-secret".into()],
            }],
        )
        .unwrap();
    let decision = actions
        .clone()
        .respond_approval(
            "decision".into(),
            approval_id,
            a.token.clone(),
            ChatApprovalResponse::Command {
                decision: ChatCommandDecision::Accept,
            },
        )
        .unwrap();
    for response in [&answer, &decision] {
        assert!(matches!(
            response.submit_relay().await,
            Err(AsterError::Failure { code, .. }) if code == "FailedPrecondition"
        ));
        let state = response.current();
        assert!(matches!(state.phase, ChatDeliveryPhase::Prepared));
        assert!(state.relay.is_none() && state.owner.is_none());
    }
    let page = relay
        .relay_pull(PullRelay {
            target: execution.handle().target(),
            after: 0,
            limit: 64,
        })
        .await
        .unwrap();
    assert!(page.entries.is_empty());
    answer.submit().await.unwrap();
    decision.submit().await.unwrap();
    ffi_status(&answer, ChatCommandStatus::AwaitingResolution).await;
    ffi_status(&decision, ChatCommandStatus::AwaitingResolution).await;
    fixture.gate("resolve-requests");
    ffi_status(&question, ChatCommandStatus::Completed).await;
    ffi_status(&approval, ChatCommandStatus::Completed).await;
    assert_eq!(fixture.count("response"), 2);
    let mut one = question.states();
    let mut two = question.states();
    assert!(matches!(
        one.next().await.unwrap().unwrap().owner.unwrap().status,
        ChatCommandStatus::Completed
    ));
    assert!(matches!(
        two.next().await.unwrap().unwrap().owner.unwrap().status,
        ChatCommandStatus::Completed
    ));
    drop(one);
    let mut closing = Box::pin(binding.close());
    futures::future::poll_fn(|cx| {
        let _ = std::future::Future::poll(closing.as_mut(), cx);
        std::task::Poll::Ready(())
    })
    .await;
    drop(closing);
    // Closing is owned too: abandoning its observer cannot strand the stream.
    assert!(
        tokio::time::timeout(WAIT, two.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .closed
    );
    assert!(two.next().await.is_none());
    binding.close().await.unwrap();
    assert!(actions.requests().await.is_err());
    relay.close().await;
    relay_owner.close().await.unwrap();
    assert!(
        endpoint
            .execution
            .query("question-send".into())
            .await
            .unwrap()
            .is_some()
    );
    assert!(execution.close().await.unwrap().adapter.reaped);
    endpoint.close().await;
    fixture.owner.close().await.unwrap();
}

#[tokio::test]
async fn connect_waiting_input_survives_reopen_and_raw_prefix_without_dispatch() {
    let fixture = Fixture::new("normal").await;
    let execution = fixture.open().await;
    let endpoint = Endpoint::open(fixture.owner.clone(), execution.handle()).await;
    let (ui, actions) = endpoint.views(None);
    let conversation = created(&actions, &fixture, "create").await;
    let peer = Owner::open("sqlite::memory:").await.unwrap();
    let remote = Client::direct(peer.clone());
    let space = ItemSpaceKey {
        app_id: "aster".into(),
        workspace_id: WORKSPACE.into(),
    };
    support::sync_organization(&endpoint.client, &remote, &space).await;
    let input = Conversations::new(remote.clone(), WORKSPACE.into())
        .unwrap()
        .submit_input("late-input", &conversation, None, "quick".into())
        .await
        .unwrap();
    support::sync_organization(&remote, &endpoint.client, &space).await;
    let key = input.turn.snapshot.record.key.clone();
    let envelope = CommandEnvelope::new(
        WORKSPACE.into(),
        fixture.owner.identity().into(),
        "late-send".into(),
        CommandPayload {
            conversation_id: conversation.clone(),
            command: Command::Send {
                input: InputReference {
                    item_id: key.item_id.clone(),
                    version: input.turn.snapshot.state.applied_version,
                    text_digest: input.text_digest,
                },
                document_ids: vec![],
            },
        },
    )
    .unwrap();
    let command = actions.prepared(envelope.clone()).unwrap();
    command.submit().await.unwrap();
    status(&command, CommandStatus::WaitingForInput).await;
    let page = remote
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
        .map(|v| ItemBodyImport {
            key: v.key,
            schema_version: v.schema_version,
            batch_id: v.batch_id,
            bytes: v.bytes,
        })
        .collect();
    assert!(batches.len() >= 2);
    endpoint
        .client
        .item_body_import_many(ImportItemBody {
            key: key.clone(),
            entries: vec![batches[0].clone()],
        })
        .await
        .unwrap();
    assert_eq!(
        Conversations::new(endpoint.client.clone(), WORKSPACE.into())
            .unwrap()
            .read_turn(&key.item_id)
            .await
            .unwrap()
            .content,
        TurnContent::Preparing
    );
    assert_eq!(fixture.count("turn/start"), 0);
    actions.close().await.unwrap();
    ui.close().await.unwrap();
    assert!(execution.close().await.unwrap().adapter.reaped);
    endpoint.close().await;

    let execution = fixture.open().await;
    let endpoint = Endpoint::open(fixture.owner.clone(), execution.handle()).await;
    let (ui, actions) = endpoint.views(None);
    let replay = actions.prepared(envelope).unwrap();
    assert_eq!(
        replay.submit().await.unwrap().status,
        CommandStatus::WaitingForInput
    );
    assert_eq!(fixture.count("turn/start"), 0);
    endpoint
        .client
        .item_body_import_many(ImportItemBody {
            key,
            entries: batches,
        })
        .await
        .unwrap();
    status(&replay, CommandStatus::Completed).await;
    assert_eq!(fixture.count("turn/start"), 1);
    actions.close().await.unwrap();
    ui.close().await.unwrap();
    assert!(execution.close().await.unwrap().adapter.reaped);
    endpoint.close().await;
    remote.close().await;
    peer.close().await.unwrap();
    fixture.owner.close().await.unwrap();
}

#[tokio::test]
async fn dropped_ui_submit_is_owned_and_close_does_not_cancel_execution() {
    let fixture = Fixture::new("slow-create").await;
    let execution = fixture.open().await;
    let endpoint = Endpoint::open(fixture.owner.clone(), execution.handle()).await;
    let (ui, actions) = endpoint.views(None);
    let command = actions
        .create_task(
            "create".into(),
            "Dropped observer".into(),
            fixture.project.clone(),
            None,
        )
        .await
        .unwrap();
    let mut submit = Box::pin(command.submit());
    futures::future::poll_fn(|cx| {
        assert!(std::future::Future::poll(submit.as_mut(), cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
    drop(submit);
    status(&command, CommandStatus::Dispatching).await;
    ui.close().await.unwrap();
    command.close().await.unwrap();
    actions.close().await.unwrap();
    assert!(command.current().closed);
    assert!(command.submit().await.is_err());
    fixture.gate("release-create");
    tokio::time::timeout(WAIT, async {
        loop {
            if endpoint
                .execution
                .query("create".into())
                .await
                .unwrap()
                .unwrap()
                .status
                == CommandStatus::Completed
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(fixture.count("thread/start"), 1);
    assert!(execution.close().await.unwrap().adapter.reaped);
    endpoint.close().await;
    fixture.owner.close().await.unwrap();
}

#[tokio::test]
async fn unknown_external_outcome_is_observed_without_automatic_resubmission() {
    let fixture = Fixture::new("normal").await;
    let execution = fixture.open().await;
    let endpoint = Endpoint::open(fixture.owner.clone(), execution.handle()).await;
    let (ui, actions) = endpoint.views(None);
    let conversation = created(&actions, &fixture, "create").await;
    let command = actions
        .send(
            "unknown".into(),
            conversation,
            None,
            "crash-known".into(),
            vec![],
        )
        .await
        .unwrap();
    command.submit().await.unwrap();
    status(&command, CommandStatus::OutcomeUnknown).await;
    let closed = tokio::time::timeout(WAIT, execution.wait_closed())
        .await
        .unwrap()
        .unwrap();
    assert!(closed.failure.is_some());
    assert!(closed.adapter.reaped);
    // Page and reconnect observation are read-only, including after the owner stopped.
    actions.receipts(0, 64).await.unwrap();
    assert_eq!(
        endpoint
            .execution
            .query("unknown".into())
            .await
            .unwrap()
            .unwrap()
            .status,
        CommandStatus::OutcomeUnknown
    );
    assert_eq!(fixture.count("turn/start"), 1);
    assert_eq!(fixture.count("thread/read"), 0);
    actions.close().await.unwrap();
    ui.close().await.unwrap();
    endpoint.close().await;
    fixture.owner.close().await.unwrap();
}
