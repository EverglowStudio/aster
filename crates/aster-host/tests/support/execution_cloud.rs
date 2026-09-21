//! Production daemon, PostgreSQL cloud, authenticated Connect and real relay rows.
//! Only the owned Codex subprocess is synthetic; no relay ACK is fabricated.
use super::*;
use aster_client::execution::{
    DeliveryAcceptance, ExecutionFactsClient, OwnerDelivery, ReceiptChanges,
};
use aster_host::{CloudConfig, CloudExecutionConfig, CloudServer, ServerConfig};
use weft_core::{
    relay::{RelayCommand, RelayTarget},
    service::Owner,
};

const PUBLISHER: &str = "s16-native-cloud-publisher-01234567890123456789";

#[path = "execution_responses.rs"]
mod responses;

async fn acknowledged(client: &Client, identity: &RelayCommand) {
    tokio::time::timeout(WAIT, async {
        loop {
            let receipt = client.relay_query(identity.clone()).await.unwrap();
            if receipt.acknowledged_revision == receipt.revision {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("relay revision must be durably acknowledged after its owner fact");
}
async fn fact_status(
    client: &ExecutionFactsClient,
    id: &str,
    status: CommandStatus,
) -> CommandReceipt {
    tokio::time::timeout(WAIT, async {
        loop {
            if let Some(fact) = client.query(id.into()).await.unwrap()
                && fact.receipt.status == status
            {
                return fact.receipt;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("actual owner receipt must reach cloud projection")
}
async fn cloud_live(
    client: &ExecutionFactsClient,
) -> aster_client::execution::ExecutionObservation {
    tokio::time::timeout(WAIT, async {
        loop {
            if let Some(live) = client.snapshot().await.unwrap().live {
                return live;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap()
}

struct CloudFixture {
    fixture: Fixture,
    certificate: String,
    target: RelayTarget,
    publisher_file: std::path::PathBuf,
    cloud_config: ServerConfig,
    cloud: CloudServer,
    origin: String,
    remote: Client,
    facts: ExecutionFactsClient,
}
struct FirstDelivery {
    conversation_id: String,
    create: CommandEnvelope,
    original: aster_client::execution::ExecutionObservation,
    writer: ExecutionFactsClient,
    lease: aster_client::execution::PublisherLease,
}
struct RunningOwner {
    daemon: Daemon,
    ipc: DaemonClient,
    native: ExecutionClient,
}
struct BodyDelivery {
    conversations: Conversations,
    holding: CommandEnvelope,
    _source: Fixture,
    source_daemon: Daemon,
    source_ipc: DaemonClient,
    other_id: String,
}

#[tokio::test]
#[ignore = "requires a fresh isolated WEFT_TEST_DATABASE_URL and exclusive central PostgreSQL queue"]
async fn lost_ack_replay_wait_body_withdrawal_live_and_owned_close_use_real_cloud_facts() {
    let mut cloud = open_cloud().await;
    let first = deliver_without_ack(&cloud).await;
    let running = restart_owner(&mut cloud, &first).await;
    let body = deliver_late_body(&cloud, &running, &first.conversation_id).await;
    withdraw_commands(&cloud, &running, &body, &first.conversation_id).await;
    observe_live_answer(&cloud, &running, &body).await;
    close_and_reopen(cloud, running, body).await;
}

async fn open_cloud() -> CloudFixture {
    let database =
        std::env::var("WEFT_TEST_DATABASE_URL").expect("explicit isolated PostgreSQL fixture");
    let mut fixture = execution_fixture("normal");
    let certificate = tls(&mut fixture);
    Daemon::initialize(&fixture.config).await.unwrap();
    let identity_owner = Owner::open(&format!("sqlite:{}", fixture.config.database.display()))
        .await
        .unwrap();
    let node = identity_owner.identity().to_owned();
    identity_owner.close().await.unwrap();
    let target = RelayTarget {
        app_id: "aster".into(),
        workspace_id: fixture.config.workspace.clone(),
        node_id: node,
    };
    let database_file = fixture.directory.path().join("cloud-database");
    let publisher_file = fixture.directory.path().join("cloud-publisher");
    write_private(&database_file, database);
    write_private(&publisher_file, PUBLISHER);
    let cloud_config = ServerConfig {
        workspace: fixture.config.workspace.clone(),
        database_url_file: database_file,
        endpoint: EndpointConfig {
            listen: "127.0.0.1:0".parse().unwrap(),
            access: NetworkAccess::Loopback {
                token_file: fixture.directory.path().join("token"),
            },
        },
        execution: Some(CloudExecutionConfig {
            execution_node_id: target.node_id.clone(),
            publisher_token_file: publisher_file.clone(),
        }),
        logging: fixture.config.logging.clone(),
    };
    CloudServer::initialize(&cloud_config).await.unwrap();
    let cloud = CloudServer::open(cloud_config.clone()).await.unwrap();
    let origin = format!("http://{}", cloud.address());
    let remote = Client::authenticated_loopback(&origin, TOKEN).unwrap();
    let facts = ExecutionFactsClient::connect(remote.clone(), target.clone()).unwrap();
    assert!(
        facts
            .publisher(
                1,
                serde_json::from_str("\"4e7ae4be-ccf7-4014-9fce-ce6b1a2cb8ba\"").unwrap()
            )
            .next()
            .await
            .unwrap()
            .is_err()
    );
    CloudFixture {
        fixture,
        certificate,
        target,
        publisher_file,
        cloud_config,
        cloud,
        origin,
        remote,
        facts,
    }
}

async fn deliver_without_ack(cloud: &CloudFixture) -> FirstDelivery {
    let CloudFixture {
        fixture,
        certificate,
        remote,
        facts,
        ..
    } = cloud;
    // Deliver through LAN, persist the real returned owner receipt to cloud,
    // then lose the ACK. Restart will see the same original command identity.
    let daemon = Daemon::open(fixture.config.clone()).await.unwrap();
    let ipc = fixture.connect(&daemon).await;
    let lan = Client::peer(
        &format!("https://{}", daemon.address().lan.unwrap()),
        certificate,
        TOKEN,
    )
    .unwrap();
    let native = execution(fixture, &daemon, lan.clone());
    let (_, conversation_id) = conversation(fixture, &daemon, &ipc).await;
    let create = envelope(
        &native,
        "create",
        &conversation_id,
        Command::CreateTask { model: None },
    );
    let relay = remote
        .relay_submit(create.to_relay().unwrap())
        .await
        .unwrap();
    native.accept(create.clone()).await.unwrap();
    let receipt = status(&native, "create", CommandStatus::Completed).await;
    let original = native.observation().await.unwrap();
    let writer = facts
        .clone()
        .with_publisher_token(PUBLISHER.into())
        .unwrap();
    let mut guard = writer.publisher(original.incarnation_revision, original.generation);
    let aster_client::execution::PublisherEvent::Lease(lease) =
        guard.next().await.unwrap().unwrap()
    else {
        panic!("publisher must begin with its lease");
    };
    writer
        .publish(
            &lease,
            None,
            ReceiptChanges {
                entries: vec![],
                through: None,
                has_more: false,
            },
            vec![OwnerDelivery {
                identity: create.identity.clone(),
                relay_revision: relay.revision,
                result: DeliveryAcceptance::Command(receipt.clone()),
            }],
        )
        .await
        .unwrap();
    assert_eq!(
        remote
            .relay_query(create.identity.clone())
            .await
            .unwrap()
            .acknowledged_revision,
        0
    );
    assert_eq!(
        facts.query("create".into()).await.unwrap().unwrap().receipt,
        receipt
    );
    drop(guard);
    lan.close().await;
    ipc.close().await.unwrap();
    daemon.close().await.unwrap();
    let exit_marker = fixture.directory.path().join("execution-exiting");
    if exit_marker.exists() {
        fs::rename(
            &exit_marker,
            fixture.directory.path().join("first-execution-exiting"),
        )
        .unwrap();
    }
    FirstDelivery {
        conversation_id,
        create,
        original,
        writer,
        lease,
    }
}

async fn restart_owner(cloud: &mut CloudFixture, first: &FirstDelivery) -> RunningOwner {
    let CloudFixture {
        fixture,
        cloud,
        origin,
        publisher_file,
        remote,
        facts,
        ..
    } = cloud;
    let FirstDelivery {
        create,
        original,
        writer,
        lease,
        ..
    } = first;
    fixture.config.cloud = Some(CloudConfig {
        origin: origin.clone(),
        node_id: cloud.node_id(),
        trusted_certificate_file: None,
        token_file: fixture.directory.path().join("token"),
        publisher_token_file: Some(publisher_file.clone()),
        ssh_loopback: true,
    });
    let daemon = Daemon::open(fixture.config.clone()).await.unwrap();
    let ipc = fixture.connect(&daemon).await;
    let native = execution(fixture, &daemon, ipc.platform_client());
    acknowledged(remote, &create.identity).await;
    assert_eq!(calls(fixture, "thread/start"), 1);
    let current = cloud_live(facts).await;
    assert!(current.incarnation_revision > original.incarnation_revision);
    assert_ne!(current.generation, original.generation);
    assert_eq!(
        writer.source_cursor(lease).await.unwrap_err().code,
        ErrorCode::FailedPrecondition
    );
    RunningOwner {
        daemon,
        ipc,
        native,
    }
}

async fn deliver_late_body(
    cloud: &CloudFixture,
    running: &RunningOwner,
    conversation_id: &str,
) -> BodyDelivery {
    let CloudFixture {
        fixture,
        target,
        remote,
        facts,
        ..
    } = cloud;
    let RunningOwner {
        daemon,
        ipc,
        native,
    } = running;
    let conversations =
        Conversations::new(ipc.platform_client(), fixture.config.workspace.clone()).unwrap();
    let input = conversations
        .submit_input("holding-input", conversation_id, None, "hold".into())
        .await
        .unwrap();
    let holding = envelope(
        native,
        "holding",
        conversation_id,
        Command::Send {
            input: InputReference {
                item_id: input.turn.snapshot.record.key.item_id,
                version: input.turn.snapshot.state.applied_version,
                text_digest: input.text_digest,
            },
            document_ids: vec![],
        },
    );
    native.accept(holding.clone()).await.unwrap();
    let active = status(native, "holding", CommandStatus::Running).await;

    // An isolated document node has organization but does not expose its body
    // until the existing authenticated Item pairing is explicitly connected.
    let mut source = Fixture::new();
    let source_certificate = tls(&mut source);
    let (source_daemon, source_ipc) = source.start().await;
    replication::sync_organization(
        &ipc.platform_client(),
        &source_ipc.platform_client(),
        conversations.space(),
    )
    .await;
    let input_source = Conversations::new(
        source_ipc.platform_client(),
        fixture.config.workspace.clone(),
    )
    .unwrap();
    let late = input_source
        .submit_input(
            "late-steer-input",
            conversation_id,
            None,
            "more detail".into(),
        )
        .await
        .unwrap();
    let late_key = late.turn.snapshot.record.key.clone();
    replication::sync_organization(
        &source_ipc.platform_client(),
        &ipc.platform_client(),
        conversations.space(),
    )
    .await;
    let steer = envelope(
        native,
        "late-steer",
        conversation_id,
        Command::Steer {
            target: aster_codex::TurnTarget {
                generation: active.generation.unwrap(),
                thread_id: active.thread_id.clone().unwrap(),
                turn_id: active.turn_id.clone().unwrap(),
            },
            input: InputReference {
                item_id: late_key.item_id.clone(),
                version: late.turn.snapshot.state.applied_version,
                text_digest: late.text_digest,
            },
        },
    );
    remote
        .relay_submit(steer.to_relay().unwrap())
        .await
        .unwrap();
    let other = conversations
        .create_conversation(
            "other",
            "Other".into(),
            conversations
                .conversation(conversation_id)
                .await
                .unwrap()
                .project_id,
            target.node_id.clone(),
        )
        .await
        .unwrap()
        .conversation;
    let later = envelope(
        native,
        "other-create",
        &other.item_id,
        Command::CreateTask { model: None },
    );
    remote
        .relay_submit(later.to_relay().unwrap())
        .await
        .unwrap();
    acknowledged(remote, &later.identity).await;
    fact_status(facts, "other-create", CommandStatus::Completed).await;
    assert!(native.query("late-steer".into()).await.unwrap().is_none());
    assert!(facts.query("late-steer".into()).await.unwrap().is_none());
    assert_eq!(
        remote
            .relay_query(steer.identity.clone())
            .await
            .unwrap()
            .acknowledged_revision,
        0
    );
    assert!(
        ipc.platform_client()
            .item_body_get(late_key)
            .await
            .unwrap()
            .state
            .selected
    );
    daemon
        .platform_client()
        .item_pair(items_pb::PairRequest {
            pairing_id: "s16-late-input".into(),
            scope: Some(items_pb::ItemSpaceKey {
                app_id: "aster".into(),
                workspace_id: fixture.config.workspace.clone(),
                ..Default::default()
            })
            .into(),
            base_url: format!("https://{}", source_daemon.address().lan.unwrap()),
            trusted_cert_pem: source_certificate,
            bearer_token: TOKEN.into(),
            enabled: true,
            ..Default::default()
        })
        .await
        .unwrap();
    acknowledged(remote, &steer.identity).await;
    fact_status(facts, "late-steer", CommandStatus::Completed).await;
    assert_eq!(calls(fixture, "turn/steer"), 1);
    BodyDelivery {
        conversations,
        holding,
        _source: source,
        source_daemon,
        source_ipc,
        other_id: other.item_id,
    }
}

async fn withdraw_commands(
    cloud: &CloudFixture,
    running: &RunningOwner,
    body: &BodyDelivery,
    conversation_id: &str,
) {
    let CloudFixture { remote, facts, .. } = cloud;
    let RunningOwner { native, .. } = running;
    let BodyDelivery {
        conversations,
        holding,
        ..
    } = body;
    remote
        .relay_submit(holding.to_relay().unwrap())
        .await
        .unwrap();
    acknowledged(remote, &holding.identity).await;
    remote
        .relay_withdraw(holding.identity.clone())
        .await
        .unwrap();
    acknowledged(remote, &holding.identity).await;
    assert!(matches!(
        facts
            .query("holding".into())
            .await
            .unwrap()
            .unwrap()
            .withdrawal,
        Some(Withdrawal::TooLate(_))
    ));
    let queued = conversations
        .submit_input(
            "withdraw-input",
            conversation_id,
            None,
            "never dispatched".into(),
        )
        .await
        .unwrap();
    let withdraw = envelope(
        native,
        "withdraw-before-dispatch",
        conversation_id,
        Command::Send {
            input: InputReference {
                item_id: queued.turn.snapshot.record.key.item_id,
                version: queued.turn.snapshot.state.applied_version,
                text_digest: queued.text_digest,
            },
            document_ids: vec![],
        },
    );
    remote
        .relay_submit(withdraw.to_relay().unwrap())
        .await
        .unwrap();
    remote
        .relay_withdraw(withdraw.identity.clone())
        .await
        .unwrap();
    acknowledged(remote, &withdraw.identity).await;
    assert!(matches!(
        facts
            .query("withdraw-before-dispatch".into())
            .await
            .unwrap()
            .unwrap()
            .withdrawal,
        Some(Withdrawal::Withdrawn(_))
    ));
}

async fn observe_live_answer(cloud: &CloudFixture, running: &RunningOwner, body: &BodyDelivery) {
    let CloudFixture { remote, facts, .. } = cloud;
    let RunningOwner { native, .. } = running;
    let BodyDelivery {
        conversations,
        other_id,
        ..
    } = body;
    let question = conversations
        .submit_input("question-input", other_id, None, "question".into())
        .await
        .unwrap();
    let question = envelope(
        native,
        "question",
        other_id,
        Command::Send {
            input: InputReference {
                item_id: question.turn.snapshot.record.key.item_id,
                version: question.turn.snapshot.state.applied_version,
                text_digest: question.text_digest,
            },
            document_ids: vec![],
        },
    );
    remote
        .relay_submit(question.to_relay().unwrap())
        .await
        .unwrap();
    acknowledged(remote, &question.identity).await;
    let live = tokio::time::timeout(WAIT, async {
        loop {
            let live = cloud_live(facts).await;
            if !live.requests.is_empty() {
                break live;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let actual = native.observation().await.unwrap();
    assert_eq!(live.requests[0].token, actual.requests[0].token);
    let answer = envelope(
        native,
        "answer",
        other_id,
        Command::RespondInput {
            token: live.requests[0].token.clone(),
            answers: [(
                "choice".into(),
                aster_codex::protocol::Answer {
                    answers: vec!["synthetic private answer".into()],
                },
            )]
            .into(),
        },
    );
    native.accept(answer).await.unwrap();
    tokio::time::timeout(WAIT, async {
        loop {
            if cloud_live(facts)
                .await
                .requests
                .iter()
                .any(|request| request.responding)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
}

async fn close_and_reopen(cloud: CloudFixture, running: RunningOwner, body: BodyDelivery) {
    let CloudFixture {
        fixture,
        cloud,
        cloud_config,
        remote,
        facts,
        target,
        ..
    } = cloud;
    let RunningOwner { daemon, ipc, .. } = running;
    let BodyDelivery {
        _source,
        source_daemon,
        source_ipc,
        ..
    } = body;
    let root = fixture.directory.path();
    write_private(&root.join("hold-exit"), b"");
    let mut close = Box::pin(daemon.close());
    assert!(futures::poll!(close.as_mut()).is_pending());
    drop(close);
    marker(&root.join("execution-exiting")).await;
    let mut completion = Box::pin(daemon.wait_stopped());
    assert!(futures::poll!(completion.as_mut()).is_pending());
    assert!(facts.query("holding".into()).await.unwrap().is_some());
    write_private(&root.join("release-exit"), b"");
    tokio::time::timeout(WAIT, completion)
        .await
        .unwrap()
        .unwrap();
    process_gone(&root.join("execution.pid"));
    assert_eq!(
        facts
            .query("holding".into())
            .await
            .unwrap()
            .unwrap()
            .receipt
            .status,
        CommandStatus::OutcomeUnknown
    );
    tokio::time::timeout(WAIT, async {
        while facts.snapshot().await.unwrap().live.is_some() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let persisted = facts.query("holding".into()).await.unwrap().unwrap();
    assert!(matches!(persisted.withdrawal, Some(Withdrawal::TooLate(_))));
    assert_eq!(
        calls(&fixture, "turn/start"),
        2,
        "withdrawn command never reaches Codex"
    );
    source_ipc.close().await.unwrap();
    source_daemon.close().await.unwrap();
    ipc.close().await.unwrap();
    remote.close().await;
    cloud.close().await.unwrap();
    let cloud = CloudServer::open(cloud_config).await.unwrap();
    let remote =
        Client::authenticated_loopback(&format!("http://{}", cloud.address()), TOKEN).unwrap();
    let facts = ExecutionFactsClient::connect(remote.clone(), target).unwrap();
    assert_eq!(
        facts
            .query("holding".into())
            .await
            .unwrap()
            .unwrap()
            .receipt,
        persisted.receipt
    );
    assert!(facts.snapshot().await.unwrap().live.is_none());
    remote.close().await;
    cloud.close().await.unwrap();
}
