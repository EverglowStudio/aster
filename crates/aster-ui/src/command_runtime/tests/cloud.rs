//! Explicit central-only PostgreSQL contract against the production CloudServer.
//! Publishing below is the fixture's native owner role, never mobile authority.
use super::*;
use aster_client::execution::{
    DeliveryAcceptance, ExecutionClient, ExecutionObservation, ReceiptCursor,
    command::{Command, CommandPayload, CommandReceipt, Withdrawal},
    facts::{ExecutionFactsClient, OwnerDelivery, PublisherEvent, PublisherLease},
};
use aster_host::{
    CloudExecutionConfig, CloudServer, EndpointConfig, LoggingConfig, NetworkAccess, ServerConfig,
};
use std::{os::unix::fs::PermissionsExt, path::Path};
use weft_core::{
    peer::{CloudRoute, RouteConfig, RouteKind},
    relay::{AcknowledgeRelay, PullRelay, RelayDelivery},
};

const PUBLISHER: &str = "mobile-contract-native-publisher-01234567890123456789";

mod response;

fn private(path: &Path, value: &str) {
    std::fs::write(path, value).unwrap();
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).unwrap();
}

async fn receipt(
    mac: &Mac,
    id: &str,
    predicate: impl Fn(&aster_client::execution::command::CommandReceipt) -> bool,
) -> aster_client::execution::command::CommandReceipt {
    tokio::time::timeout(WAIT, async {
        loop {
            if let Some(receipt) = mac.execution.handle().query(id).await.unwrap()
                && predicate(&receipt)
            {
                return receipt;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}

async fn publish(
    mac: &Mac,
    writer: &ExecutionFactsClient,
    lease: &PublisherLease,
    cursor: &mut Option<ReceiptCursor>,
    deliveries: Vec<OwnerDelivery>,
) {
    assert_eq!(writer.source_cursor(lease).await.unwrap(), *cursor);
    let page = mac
        .execution
        .handle()
        .receipt_changes(cursor.clone(), 64)
        .await
        .unwrap();
    assert!(!page.has_more);
    *cursor = writer
        .publish(lease, cursor.clone(), page, deliveries)
        .await
        .unwrap();
}

async fn pull(client: &Client, target: RelayTarget, id: &str) -> RelayDelivery {
    client
        .relay_pull(PullRelay {
            target,
            after: 0,
            limit: 64,
        })
        .await
        .unwrap()
        .entries
        .into_iter()
        .find(|delivery| delivery.receipt.command.command_id == id)
        .expect("original unacknowledged relay command")
}

// Keep each sequential contract stage's poll frame separate from its callers.
type PublisherStream = futures::stream::BoxStream<
    'static,
    std::result::Result<PublisherEvent, weft_core::ConnectError>,
>;

struct CloudContext {
    mac: Mac,
    directory: tempfile::TempDir,
    configuration: RouteConfig,
    pairings: Vec<weft_storage::pairings::PairingRecord>,
    cloud: CloudServer,
    target: RelayTarget,
    remote: Client,
    reader: ExecutionFactsClient,
    writer: ExecutionFactsClient,
}

struct PublisherContext {
    observation: ExecutionObservation,
    guard: PublisherStream,
    lease: PublisherLease,
    cursor: Option<ReceiptCursor>,
}

struct HeldCommand {
    hold: CommandEnvelope,
    running: CommandReceipt,
    tombstone: RelayDelivery,
    adjudication: DeliveryAcceptance,
    original_withdrawal: CommandReceipt,
}

struct CompletedHold {
    hold: CommandEnvelope,
    latest: CommandReceipt,
    original_withdrawal: CommandReceipt,
}

#[tokio::test]
#[ignore = "requires a fresh isolated WEFT_TEST_DATABASE_URL and exclusive central PostgreSQL queue"]
async fn cloud_facts_preserve_old_withdrawal_latest_owner_and_one_identity_on_lan() {
    let (mut cloud, mobile, mut publisher) = open_cloud().await;
    let create = create_task(&cloud, &mobile, &mut publisher).await;
    let held = hold_and_withdraw(&cloud, &mobile, &mut publisher, &create).await;
    mobile.close().await;
    let completed = finish_held_turn(&cloud, &mut publisher, &create, held).await;
    let reopened = reopen_and_observe(&cloud, &completed).await;
    retire_and_verify_lan(&mut cloud, &reopened, publisher, completed, &create).await;
    response::exercise(
        &mut cloud.mac,
        &reopened,
        &cloud.remote,
        &cloud.writer,
        &create.payload.conversation_id,
        cloud.directory.path(),
    )
    .await;
    reopened.close().await;
    response::assert_private(cloud.directory.path());
    cloud.remote.close().await;
    cloud.cloud.close().await.unwrap();
    cloud.mac.close().await;
}

async fn open_cloud() -> (CloudContext, Mobile, PublisherContext) {
    let database =
        std::env::var("WEFT_TEST_DATABASE_URL").expect("explicit isolated PostgreSQL fixture");
    let mac = Mac::new().await;
    let directory = tempfile::tempdir().unwrap();
    let database_file = directory.path().join("database-url");
    let publisher_file = directory.path().join("publisher-token");
    let token_file = directory.path().join("reader-token");
    private(&database_file, &database);
    private(&publisher_file, PUBLISHER);
    private(&token_file, TOKEN);
    let config = ServerConfig {
        workspace: WORKSPACE.into(),
        database_url_file: database_file,
        endpoint: EndpointConfig {
            listen: "127.0.0.1:0".parse().unwrap(),
            access: NetworkAccess::Loopback { token_file },
        },
        execution: Some(CloudExecutionConfig {
            execution_node_id: mac.owner.identity().into(),
            publisher_token_file: publisher_file,
        }),
        logging: LoggingConfig {
            directory: directory.path().join("logs"),
            filter: "warn".into(),
        },
    };
    CloudServer::initialize(&config).await.unwrap();
    let cloud = CloudServer::open(config).await.unwrap();
    let origin = format!("http://{}", cloud.address());
    let mut configuration = mac.configuration();
    configuration.cloud = Some(CloudRoute {
        pairing_id: "cloud".into(),
        node_id: cloud.node_id(),
    });
    let pairings = vec![mac.pairing(), pairing("cloud", origin.clone())];
    let mobile =
        Mobile::configured(directory.path(), configuration.clone(), pairings.clone()).await;
    route(&mobile.route, RouteKind::Cloud).await;
    let target = mobile.runtime.target();
    assert_eq!(target.node_id, mac.owner.identity());
    assert_ne!(target.node_id, cloud.node_id());
    let remote = Client::authenticated_loopback(&origin, TOKEN).unwrap();
    let reader = ExecutionFactsClient::connect(remote.clone(), target.clone()).unwrap();
    let writer = reader
        .clone()
        .with_publisher_token(PUBLISHER.into())
        .unwrap();
    let observation = mac.execution.handle().observation().await.unwrap();
    let mut guard = writer.publisher(observation.incarnation_revision, observation.generation);
    let PublisherEvent::Lease(lease) = tokio::time::timeout(WAIT, guard.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
    else {
        panic!("publisher must start with its real lease");
    };
    let cursor = lease.source_cursor.clone();
    (
        CloudContext {
            mac,
            directory,
            configuration,
            pairings,
            cloud,
            target,
            remote,
            reader,
            writer,
        },
        mobile,
        PublisherContext {
            observation,
            guard,
            lease,
            cursor,
        },
    )
}

async fn create_task(
    cloud: &CloudContext,
    mobile: &Mobile,
    publisher: &mut PublisherContext,
) -> CommandEnvelope {
    let mac = &cloud.mac;
    let remote = &cloud.remote;
    let target = &cloud.target;
    let writer = &cloud.writer;
    let lease = &publisher.lease;
    let cursor = &mut publisher.cursor;
    let observation = &publisher.observation;
    mobile
        .actions
        .create_task(
            "cloud-create".into(),
            "Cloud mobile".into(),
            mac.project.clone(),
            None,
        )
        .await
        .unwrap();
    let create = prepared(mobile, "cloud-create").await;
    mobile.organization_to(&mac.owner).await;
    let relayed = entry(&mobile.actions, "cloud-create", |value| {
        value.relay.is_some()
    })
    .await;
    assert!(relayed.owner.is_none());
    assert_eq!(relayed.relay.as_ref().unwrap().command, create.identity);
    let delivery = pull(remote, target.clone(), "cloud-create").await;
    mac.execution
        .handle()
        .accept_delivery(delivery.clone())
        .await
        .unwrap();
    let created = receipt(mac, "cloud-create", |value| {
        value.status == CommandStatus::Completed
    })
    .await;
    publish(
        mac,
        writer,
        lease,
        cursor,
        vec![OwnerDelivery {
            identity: create.identity.clone(),
            relay_revision: delivery.receipt.revision,
            result: DeliveryAcceptance::Command(created.clone()),
        }],
    )
    .await;
    remote
        .relay_acknowledge(AcknowledgeRelay {
            command: create.identity.clone(),
            revision: delivery.receipt.revision,
        })
        .await
        .unwrap();
    status(&mobile.actions, "cloud-create", CommandStatus::Completed).await;
    writer
        .publish_observation(lease, mac.execution.handle().observation().await.unwrap())
        .await
        .unwrap();
    assert_eq!(
        live(&mobile.actions).await.observation.generation,
        observation.generation
    );
    create
}

async fn hold_and_withdraw(
    cloud: &CloudContext,
    mobile: &Mobile,
    publisher: &mut PublisherContext,
    create: &CommandEnvelope,
) -> HeldCommand {
    let mac = &cloud.mac;
    let remote = &cloud.remote;
    let target = &cloud.target;
    let writer = &cloud.writer;
    let lease = &publisher.lease;
    let cursor = &mut publisher.cursor;
    mobile
        .actions
        .send(
            "cloud-hold".into(),
            create.payload.conversation_id.clone(),
            None,
            "hold-cloud".into(),
            vec![],
        )
        .await
        .unwrap();
    let hold = prepared(mobile, "cloud-hold").await;
    mobile.organization_to(&mac.owner).await;
    let Command::Send { input, .. } = &hold.payload.command else {
        panic!("holding input");
    };
    mobile.body_to(&mac.owner, &input.item_id).await;
    entry(&mobile.actions, "cloud-hold", |value| value.relay.is_some()).await;
    let delivery = pull(remote, target.clone(), "cloud-hold").await;
    mac.execution
        .handle()
        .accept_delivery(delivery.clone())
        .await
        .unwrap();
    let running = receipt(mac, "cloud-hold", |value| {
        value.status == CommandStatus::Running
    })
    .await;
    publish(
        mac,
        writer,
        lease,
        cursor,
        vec![OwnerDelivery {
            identity: hold.identity.clone(),
            relay_revision: delivery.receipt.revision,
            result: DeliveryAcceptance::Command(running.clone()),
        }],
    )
    .await;
    remote
        .relay_acknowledge(AcknowledgeRelay {
            command: hold.identity.clone(),
            revision: delivery.receipt.revision,
        })
        .await
        .unwrap();
    status(&mobile.actions, "cloud-hold", CommandStatus::Running).await;

    mobile.actions.withdraw("cloud-hold".into()).await.unwrap();
    entry(&mobile.actions, "cloud-hold", |value| {
        value.relay.as_ref().is_some_and(|v| v.withdrawn)
    })
    .await;
    let tombstone = pull(remote, target.clone(), "cloud-hold").await;
    let adjudication = mac
        .execution
        .handle()
        .accept_delivery(tombstone.clone())
        .await
        .unwrap();
    let DeliveryAcceptance::Withdrawal(Withdrawal::TooLate(old)) = &adjudication else {
        panic!("running withdrawal must be TooLate");
    };
    let original_withdrawal = old.clone();
    HeldCommand {
        hold,
        running,
        tombstone,
        adjudication,
        original_withdrawal,
    }
}

async fn finish_held_turn(
    cloud: &CloudContext,
    publisher: &mut PublisherContext,
    create: &CommandEnvelope,
    held: HeldCommand,
) -> CompletedHold {
    let HeldCommand {
        hold,
        running,
        tombstone,
        adjudication,
        original_withdrawal,
    } = held;
    let mac = &cloud.mac;
    let remote = &cloud.remote;
    let target = &cloud.target;
    let reader = &cloud.reader;
    let writer = &cloud.writer;
    let lease = &publisher.lease;
    let cursor = &mut publisher.cursor;
    let interrupt = CommandEnvelope::new(
        WORKSPACE.into(),
        target.node_id.clone(),
        "external-interrupt".into(),
        CommandPayload {
            conversation_id: create.payload.conversation_id.clone(),
            command: Command::Interrupt {
                target: aster_codex_protocol::TurnTarget {
                    generation: running.generation.unwrap(),
                    thread_id: running.thread_id.unwrap(),
                    turn_id: running.turn_id.unwrap(),
                },
            },
        },
    )
    .unwrap();
    mac.execution.handle().accept(interrupt).await.unwrap();
    let latest = receipt(mac, "cloud-hold", |value| value.status.terminal()).await;
    assert!(latest.revision > original_withdrawal.revision);
    publish(
        mac,
        writer,
        lease,
        cursor,
        vec![OwnerDelivery {
            identity: hold.identity.clone(),
            relay_revision: tombstone.receipt.revision,
            result: adjudication,
        }],
    )
    .await;
    let fact = reader.query("cloud-hold".into()).await.unwrap().unwrap();
    assert_eq!(fact.receipt, latest);
    assert!(
        matches!(fact.withdrawal, Some(Withdrawal::TooLate(value)) if value == original_withdrawal)
    );
    remote
        .relay_acknowledge(AcknowledgeRelay {
            command: hold.identity.clone(),
            revision: tombstone.receipt.revision,
        })
        .await
        .unwrap();
    writer
        .publish_observation(lease, mac.execution.handle().observation().await.unwrap())
        .await
        .unwrap();
    CompletedHold {
        hold,
        latest,
        original_withdrawal,
    }
}

async fn reopen_and_observe(cloud: &CloudContext, completed: &CompletedHold) -> Mobile {
    let hold = &completed.hold;
    let latest = completed.latest.clone();
    let original_withdrawal = completed.original_withdrawal.clone();
    let reopened = Mobile::configured(
        cloud.directory.path(),
        cloud.configuration.clone(),
        cloud.pairings.clone(),
    )
    .await;
    let restored = entry(&reopened.actions, "cloud-hold", |value| {
        value.owner.as_ref() == Some(&latest) && matches!(&value.withdrawal, Some(Withdrawal::TooLate(old)) if old == &original_withdrawal)
    }).await;
    assert_eq!(restored.identity(), Some(hold.identity.clone()));
    assert!(
        reopened
            .actions
            .query("external-interrupt".into())
            .await
            .unwrap()
            .is_none(),
        "observed foreign facts must not create outgoing records"
    );
    live(&reopened.actions).await;
    reopened
}

async fn retire_and_verify_lan(
    cloud: &mut CloudContext,
    reopened: &Mobile,
    publisher: PublisherContext,
    completed: CompletedHold,
    create: &CommandEnvelope,
) {
    let PublisherContext { guard, .. } = publisher;
    let CompletedHold { hold, latest, .. } = completed;
    let mac = &mut cloud.mac;
    let target = &cloud.target;
    drop(guard);
    tokio::time::timeout(WAIT, async {
        let mut changes = reopened.actions.watch();
        while let Some(state) = changes.next().await {
            if state.unwrap().live.is_none() {
                return;
            }
        }
        panic!("expired publisher must revoke live capabilities");
    })
    .await
    .unwrap();
    assert_eq!(
        reopened
            .actions
            .query("cloud-hold".into())
            .await
            .unwrap()
            .unwrap()
            .owner,
        Some(latest.clone())
    );

    mac.serve().await;
    let cloud_lease = reopened.route.current().unwrap();
    reopened
        .route
        .report_failure(
            cloud_lease.generation,
            weft_core::peer::RouteError::Unavailable,
        )
        .unwrap();
    let lan = route(&reopened.route, RouteKind::Lan).await;
    let execution =
        ExecutionClient::connect(lan.client(), WORKSPACE.into(), target.node_id.clone()).unwrap();
    // Explicitly repeat the original envelope through the other real route to
    // assert the owner's identity fence; the runtime never infers resend from None.
    assert_eq!(execution.accept(hold.clone()).await.unwrap(), latest);
    assert_eq!(
        execution.accept(create.clone()).await.unwrap().digest,
        create.identity.digest
    );
    assert_eq!(mac.count("thread/start"), 1);
    assert_eq!(mac.count("turn/start"), 1);
}
