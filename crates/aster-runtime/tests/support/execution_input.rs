//! Actual owner, SQLite and Connect contracts; the child is the existing protocol fixture.
use super::*;
use aster_client::execution::{ExecutionClient, is_input_not_ready};
use aster_runtime::execution_service::ExecutionService;
use sea_orm::{
    ConnectionTrait,
    sea_query::{Alias, Query},
};
use weft_core::{
    CancellationToken,
    relay::{AcknowledgeRelay, PullRelay},
};

const WAIT: Duration = Duration::from_secs(15);

struct Endpoint {
    platform: Client,
    execution: ExecutionClient,
    stop: CancellationToken,
    task: tokio::task::JoinHandle<std::io::Result<()>>,
}
impl Endpoint {
    async fn open(owner: Arc<Owner>, handle: ExecutionHandle) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = format!("http://{}", listener.local_addr().unwrap());
        let node = owner.identity().to_owned();
        let router = weft_core::rpc::router(weft_core::rpc::Handler::for_workspace(
            owner, false, "aster", WORKSPACE,
        ));
        let service =
            weft_core::rpc::configured_service(ExecutionService::new(handle).register(router));
        let stop = CancellationToken::new();
        let task = tokio::spawn(weft_core::server::serve_tcp_service(
            listener,
            service,
            stop.clone(),
        ));
        let platform = Client::http(&address).unwrap();
        let execution = ExecutionClient::connect(platform.clone(), WORKSPACE.into(), node).unwrap();
        execution.describe().await.unwrap();
        Self {
            platform,
            execution,
            stop,
            task,
        }
    }

    async fn close(self) {
        self.platform.close().await;
        self.stop.cancel();
        tokio::time::timeout(WAIT, self.task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
}

async fn scope_counters(owner: &Owner) -> [i64; 4] {
    // Read committed execution metadata, not the asynchronously published watch.
    owner
        .storage(|store| {
            Box::pin(async move {
                let columns = [
                    "revision",
                    "next_sequence",
                    "command_count",
                    "pending_bytes",
                ];
                let query = Query::select()
                    .columns(columns.map(Alias::new))
                    .from(Alias::new("aster_execution_scope"))
                    .to_owned();
                let rows = store.connection().query_all(&query).await.unwrap();
                assert_eq!(rows.len(), 1);
                Ok(columns.map(|name| rows[0].try_get::<i64>("", name).unwrap()))
            })
        })
        .await
        .unwrap()
}

async fn wait_hold_output(fixture: &Fixture, handle: &ExecutionHandle, conversation: &str) {
    // Wait for the fixture's final initial delta. A Running receipt alone can
    // precede item/started and the delta, which legitimately advance revision.
    tokio::time::timeout(WAIT, async {
        loop {
            let turns = fixture
                .conversations
                .turns(conversation, String::new(), 16)
                .await
                .unwrap();
            for turn in turns.entries {
                if turn.record.role != TurnRole::Assistant {
                    continue;
                }
                let snapshot = fixture
                    .conversations
                    .read_turn(&turn.record.key.item_id)
                    .await
                    .unwrap();
                if let TurnContent::Ready(body) = snapshot.content
                    && body.entries.iter().flat_map(|entry| &entry.blocks).any(|block| {
                        matches!(&block.content, BlockContent::Text { text } if text == "result🙂")
                    })
                {
                    // The serial operation completes after publication's durable cleanup.
                    assert!(handle.requests().await.unwrap().is_empty());
                    return;
                }
            }
            assert!(!handle.changes().borrow().closed);
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

async fn pending_steer(
    fixture: &Fixture,
    handle: &ExecutionHandle,
) -> (
    Arc<Owner>,
    CommandEnvelope,
    ItemBodyKey,
    Vec<ItemBodyImport>,
) {
    let peer = Owner::open("sqlite::memory:").await.unwrap();
    let remote = Conversations::for_owner(peer.clone(), WORKSPACE.into()).unwrap();
    let conversation = remote
        .create_conversation(
            "remote",
            "Remote input".into(),
            fixture.project_id.clone(),
            fixture.owner.identity().into(),
        )
        .await
        .unwrap()
        .conversation;
    let input = remote
        .submit_input(
            "late-steer-input",
            &conversation.item_id,
            None,
            "more detail".into(),
        )
        .await
        .unwrap();
    let key = input.turn.snapshot.record.key.clone();
    let input = reference(input);
    let source = Client::direct(peer.clone());
    let destination = Client::direct(fixture.owner.clone());
    copy_organization(&source, &destination, remote.space()).await;
    assert!(
        !destination
            .item_body_get(key.clone())
            .await
            .unwrap()
            .state
            .selected
    );
    fixture.task(handle, &conversation.item_id, "create").await;
    fixture
        .send(handle, &conversation.item_id, "holding", "hold")
        .await;
    let active = wait_status(handle, "holding", CommandStatus::Running).await;
    wait_hold_output(fixture, handle, &conversation.item_id).await;
    let envelope = fixture.envelope(
        "late-steer",
        &conversation.item_id,
        Command::Steer {
            target: target(&active),
            input,
        },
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
    (peer, envelope, key, batches)
}

async fn import_body(owner: &Arc<Owner>, key: &ItemBodyKey, entries: Vec<ItemBodyImport>) {
    Client::direct(owner.clone())
        .item_body_import_many(ImportItemBody {
            key: key.clone(),
            entries,
        })
        .await
        .unwrap();
}

async fn close(execution: &ExecutionOwner, fixture: &Fixture, peer: &Owner) {
    let report = execution.close().await.unwrap();
    assert!(report.adapter.reaped);
    assert!(report.failure.is_none());
    assert!(report.recovery_failure.is_none());
    peer.close().await.unwrap();
    fixture.owner.close().await.unwrap();
}

#[tokio::test]
async fn steer_wait_is_not_accepted_over_direct_connect_or_relay_then_retries_the_same_envelope() {
    let fixture = Fixture::new("normal").await;
    let execution = fixture.open().await;
    let handle = execution.handle();
    let (peer, envelope, key, batches) = pending_steer(&fixture, &handle).await;
    let original = envelope.to_relay().unwrap();
    let direct = ExecutionClient::direct(Arc::new(handle.clone())).unwrap();
    let endpoint = Endpoint::open(fixture.owner.clone(), handle.clone()).await;
    let relay_owner = Owner::open("sqlite::memory:").await.unwrap();
    let relay = Client::direct(relay_owner.clone());
    let relay_receipt = relay.relay_submit(original.clone()).await.unwrap();
    let pull = PullRelay {
        target: handle.target(),
        after: 0,
        limit: 64,
    };
    let page = relay.relay_pull(pull.clone()).await.unwrap();
    assert_eq!(page.entries.len(), 1);
    let delivery = page.entries[0].clone();
    let counters = scope_counters(&fixture.owner).await;
    let receipts = handle.page(0, 64).await.unwrap();

    for prefix in [false, true] {
        if prefix {
            import_body(&fixture.owner, &key, vec![batches[0].clone()]).await;
            assert_eq!(
                fixture
                    .conversations
                    .read_turn(&key.item_id)
                    .await
                    .unwrap()
                    .content,
                TurnContent::Preparing
            );
        }
        for client in [&direct, &endpoint.execution] {
            let error = client.accept(envelope.clone()).await.unwrap_err();
            assert!(
                is_input_not_ready(&error),
                "expected the typed marker: {error:?}"
            );
            assert!(
                client
                    .query(envelope.identity.command_id.clone())
                    .await
                    .unwrap()
                    .is_none()
            );
        }
        let error = handle.accept_delivery(delivery.clone()).await.unwrap_err();
        assert!(is_input_not_ready(&error));
        assert_eq!(scope_counters(&fixture.owner).await, counters);
        let after = handle.page(0, 64).await.unwrap();
        assert_eq!(after.entries, receipts.entries);
        assert_eq!(after.through, receipts.through);
        assert!(!after.has_more);
        assert_eq!(fixture.count("turn/steer"), 0);
        assert!(handle.requests().await.unwrap().is_empty());
        assert!(!handle.changes().borrow().closed);
        assert!(
            endpoint
                .platform
                .item_body_get(key.clone())
                .await
                .unwrap()
                .state
                .selected
        );
        assert_eq!(
            relay
                .relay_query(envelope.identity.clone())
                .await
                .unwrap()
                .acknowledged_revision,
            0
        );
        assert_eq!(
            relay.relay_pull(pull.clone()).await.unwrap().entries,
            vec![delivery.clone()]
        );
        assert_eq!(envelope.to_relay().unwrap(), original);
    }

    import_body(&fixture.owner, &key, batches).await;
    let accepted = endpoint.execution.accept(envelope.clone()).await.unwrap();
    assert_eq!(accepted.command_id, original.command.command_id);
    assert_eq!(accepted.digest, original.command.digest);
    assert_eq!(accepted.accepted_sequence, counters[1] as u64);
    let completed = wait_status(&handle, "late-steer", CommandStatus::Completed).await;
    assert_eq!(direct.accept(envelope.clone()).await.unwrap(), completed);
    let DeliveryAcceptance::Command(delivered) = handle.accept_delivery(delivery).await.unwrap()
    else {
        panic!("the original relay delivery must yield the same command receipt");
    };
    assert_eq!(delivered, completed);
    assert_eq!(fixture.count("turn/steer"), 1);
    assert_eq!(fixture.count("turn/start"), 1);
    assert_eq!(envelope.to_relay().unwrap(), original);
    // Only the real durable receipt above permits this explicit transport ACK.
    let acknowledged = relay
        .relay_acknowledge(AcknowledgeRelay {
            command: envelope.identity,
            revision: relay_receipt.revision,
        })
        .await
        .unwrap();
    assert_eq!(acknowledged.acknowledged_revision, relay_receipt.revision);
    assert!(relay.relay_pull(pull).await.unwrap().entries.is_empty());
    endpoint.close().await;
    relay.close().await;
    relay_owner.close().await.unwrap();
    close(&execution, &fixture, &peer).await;
}

#[tokio::test]
async fn waiting_steer_keeps_its_old_target_and_is_durably_rejected_before_readiness() {
    let fixture = Fixture::new("normal").await;
    let execution = fixture.open().await;
    let handle = execution.handle();
    let (peer, envelope, key, batches) = pending_steer(&fixture, &handle).await;
    assert!(is_input_not_ready(
        &handle.accept(envelope.clone()).await.unwrap_err()
    ));
    let Command::Steer {
        target: old_target, ..
    } = &envelope.payload.command
    else {
        unreachable!()
    };
    handle
        .accept(fixture.envelope(
            "interrupt",
            &envelope.payload.conversation_id,
            Command::Interrupt {
                target: old_target.clone(),
            },
        ))
        .await
        .unwrap();
    wait_status(&handle, "holding", CommandStatus::Cancelled).await;
    fixture
        .send(
            &handle,
            &envelope.payload.conversation_id,
            "next-turn",
            "hold-next",
        )
        .await;
    let next = wait_status(&handle, "next-turn", CommandStatus::Running).await;
    assert_ne!(target(&next).turn_id, old_target.turn_id);
    // The input is still missing. Full-target rejection must precede readiness.
    let rejected = handle.accept(envelope.clone()).await.unwrap();
    assert_eq!(rejected.status, CommandStatus::Failed);
    assert_eq!(rejected.failure, Some(CommandFailure::StaleControl));
    assert_eq!(
        handle.query("late-steer").await.unwrap(),
        Some(rejected.clone())
    );
    import_body(&fixture.owner, &key, batches).await;
    assert_eq!(handle.accept(envelope).await.unwrap(), rejected);
    assert_eq!(fixture.count("turn/steer"), 0);
    assert_eq!(fixture.count("turn/start"), 2);
    close(&execution, &fixture, &peer).await;
}

#[tokio::test]
async fn ready_steer_with_wrong_version_or_digest_keeps_its_permanent_invalid_receipt() {
    let fixture = Fixture::new("normal").await;
    let execution = fixture.open().await;
    let handle = execution.handle();
    let (peer, envelope, key, batches) = pending_steer(&fixture, &handle).await;
    import_body(&fixture.owner, &key, batches).await;
    let Command::Steer { target, input } = &envelope.payload.command else {
        unreachable!()
    };
    for id in ["wrong-version", "wrong-digest"] {
        let mut wrong = input.clone();
        if id == "wrong-version" {
            assert!(!wrong.version.is_empty());
            wrong.version.clear();
        } else {
            wrong.text_digest = "0".repeat(64);
        }
        let command = fixture.envelope(
            id,
            &envelope.payload.conversation_id,
            Command::Steer {
                target: target.clone(),
                input: wrong,
            },
        );
        let rejected = handle.accept(command.clone()).await.unwrap();
        assert_eq!(rejected.status, CommandStatus::Failed);
        assert_eq!(rejected.failure, Some(CommandFailure::InvalidInput));
        assert_eq!(handle.accept(command).await.unwrap(), rejected);
        let corrected = fixture.envelope(
            id,
            &envelope.payload.conversation_id,
            envelope.payload.command.clone(),
        );
        let error = handle.accept(corrected).await.unwrap_err();
        assert_eq!(error.code, ErrorCode::Aborted);
        assert!(!is_input_not_ready(&error));
        assert_eq!(handle.query(id).await.unwrap(), Some(rejected));
    }
    assert_eq!(fixture.count("turn/steer"), 0);
    assert!(!handle.changes().borrow().closed);
    close(&execution, &fixture, &peer).await;
}
