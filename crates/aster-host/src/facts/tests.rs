use super::*;
use aster_client::proto::aster::execution::v1 as pb;
use futures::StreamExt;
use sea_orm::{ActiveModelTrait, ColumnTrait, EntityTrait, QueryFilter, Set, TransactionTrait};
use weft_core::{ErrorCode, client::Client, lan::AccessConfig, peer::PeerService, rpc};

const READER: &str = "s16-reader-012345678901234567890123456789";
const PUBLISHER: &str = "s16-publisher-012345678901234567890123456789";

#[path = "response_tests.rs"]
mod responses;

async fn publisher_lease(
    guard: &mut futures::stream::BoxStream<'static, Result<PublisherEvent>>,
) -> PublisherLease {
    let PublisherEvent::Lease(lease) = guard.next().await.unwrap().unwrap() else {
        panic!("publisher must begin with its lease");
    };
    lease
}

fn target() -> RelayTarget {
    Facts::target(
        "facts-contract",
        &CloudExecutionConfig {
            execution_node_id: "execution-node".into(),
            publisher_token_file: "unused-in-memory-fixture".into(),
        },
    )
    .unwrap()
}
fn generation() -> Generation {
    wire::generation("019b76da-a800-7014-9fce-ce6b1a2cb8ba".into()).unwrap()
}
fn receipt(id: &str, revision: u64) -> CommandReceipt {
    CommandReceipt {
        command_id: id.into(),
        digest: vec![7; 32],
        conversation_id: Some("conversation".into()),
        accepted_sequence: 1,
        revision,
        status: CommandStatus::Running,
        failure: None,
        thread_id: Some("thread".into()),
        turn_id: Some("turn".into()),
        generation: Some(generation()),
        publication_pending: false,
    }
}
fn page(rows: Vec<CommandReceipt>, after: Option<ReceiptCursor>) -> ReceiptChanges {
    ReceiptChanges {
        through: rows.last().map(ReceiptCursor::from_receipt).or(after),
        entries: rows,
        has_more: false,
    }
}
fn observation(incarnation_revision: u64, revision: u64) -> ExecutionObservation {
    ExecutionObservation {
        incarnation_revision,
        generation: generation(),
        state: ExecutionState {
            revision,
            closed: false,
            failure: None,
        },
        requests: vec![],
    }
}
fn lease(incarnation_revision: u64, token: &str) -> PublisherLease {
    PublisherLease {
        token: token.into(),
        incarnation_revision,
        generation: generation(),
        source_cursor: None,
    }
}

struct Endpoint {
    facts: Facts,
    client: Client,
    stop: CancellationToken,
    task: tokio::task::JoinHandle<std::io::Result<()>>,
}
impl Endpoint {
    async fn start(owner: Arc<Owner>) -> Self {
        let peer =
            PeerService::new(owner.clone(), crate::scope(&target().workspace_id).unwrap()).unwrap();
        let facts = Facts::start(
            owner.clone(),
            target(),
            PUBLISHER.into(),
            peer.identity().service_generation,
        )
        .await
        .unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let stop = CancellationToken::new();
        let router = facts.register(peer.register(rpc::router(rpc::Handler::for_workspace(
            owner,
            false,
            "aster",
            target().workspace_id,
        ))));
        let task = tokio::spawn(weft_core::lan::serve_ssh_loopback_service(
            listener,
            rpc::configured_service(router),
            stop.clone(),
            AccessConfig::new(READER).unwrap(),
        ));
        let client = Client::authenticated_loopback(&format!("http://{address}"), READER).unwrap();
        Self {
            facts,
            client,
            stop,
            task,
        }
    }
    fn reader(&self) -> ExecutionFactsClient {
        ExecutionFactsClient::connect(self.client.clone(), target()).unwrap()
    }
    fn writer(&self) -> ExecutionFactsClient {
        self.reader()
            .with_publisher_token(PUBLISHER.into())
            .unwrap()
    }
    async fn close(self) {
        self.facts.close().await.unwrap();
        self.client.close().await;
        self.stop.cancel();
        self.task.await.unwrap().unwrap();
    }
}
async fn initialized() -> Arc<Owner> {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    Facts::initialize(owner.clone(), target()).await.unwrap();
    owner
}

#[tokio::test]
async fn authenticated_reader_cannot_claim_or_publish_and_publisher_cannot_cross_node_or_proxy() {
    let owner = initialized().await;
    let endpoint = Endpoint::start(owner.clone()).await;
    let reader = endpoint.reader();
    assert!(reader.query("first".into()).await.unwrap().is_none());
    assert_eq!(
        reader
            .publisher(1, generation())
            .next()
            .await
            .unwrap()
            .err()
            .unwrap()
            .code,
        ErrorCode::PermissionDenied
    );
    let wrong = reader
        .clone()
        .with_publisher_token("wrong-publisher-0123456789012345678901".into())
        .unwrap();
    assert_eq!(
        wrong
            .publisher(1, generation())
            .next()
            .await
            .unwrap()
            .err()
            .unwrap()
            .code,
        ErrorCode::PermissionDenied
    );
    let writer = endpoint.writer();
    let mut guard = writer.publisher(1, generation());
    let lease = publisher_lease(&mut guard).await;
    assert_eq!(
        reader.source_cursor(&lease).await.unwrap_err().code,
        ErrorCode::PermissionDenied
    );
    assert_eq!(
        reader
            .publish(&lease, None, page(vec![receipt("first", 2)], None), vec![])
            .await
            .unwrap_err()
            .code,
        ErrorCode::PermissionDenied
    );
    assert_eq!(
        wrong
            .publish_observation(&lease, observation(1, 2))
            .await
            .unwrap_err()
            .code,
        ErrorCode::PermissionDenied
    );
    let cursor = writer
        .publish(&lease, None, page(vec![receipt("first", 2)], None), vec![])
        .await
        .unwrap();
    assert_eq!(
        cursor,
        Some(ReceiptCursor {
            revision: 2,
            command_id: "first".into()
        })
    );
    assert_eq!(
        reader.query("first".into()).await.unwrap().unwrap().receipt,
        receipt("first", 2)
    );
    let mut cross_node = target();
    cross_node.node_id = "other-node".into();
    let foreign = ExecutionFactsClient::connect(endpoint.client.clone(), cross_node.clone())
        .unwrap()
        .with_publisher_token(PUBLISHER.into())
        .unwrap();
    assert_eq!(
        foreign
            .publisher(1, generation())
            .next()
            .await
            .unwrap()
            .err()
            .unwrap()
            .code,
        ErrorCode::PermissionDenied
    );
    assert_eq!(
        foreign.query("first".into()).await.unwrap_err().code,
        ErrorCode::PermissionDenied
    );
    let delivery = OwnerDelivery {
        identity: weft_core::relay::RelayCommand {
            target: cross_node,
            command_id: "second".into(),
            digest: vec![7; 32],
        },
        relay_revision: 1,
        result: DeliveryAcceptance::Command(receipt("second", 3)),
    };
    assert_eq!(
        writer
            .publish(
                &lease,
                cursor.clone(),
                page(vec![], cursor.clone()),
                vec![delivery]
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::PermissionDenied
    );
    assert!(reader.query("second".into()).await.unwrap().is_none());
    let (transport, config) = endpoint.client.connection().unwrap();
    let proxy = pb::ExecutionFactsClient::new(
        transport,
        config
            .with_default_header("x-weft-remote", "execution-node")
            .with_default_header(PUBLISHER_HEADER, PUBLISHER),
    );
    assert_eq!(
        proxy
            .query(pb::QueryCommand {
                scope: Some(wire::scope(&target()).unwrap()).into(),
                command_id: "first".into(),
                ..Default::default()
            })
            .await
            .err()
            .unwrap()
            .code,
        ErrorCode::PermissionDenied
    );
    writer
        .publish_observation(&lease, observation(1, 2))
        .await
        .unwrap();
    assert!(reader.snapshot().await.unwrap().live.is_some());
    drop(guard);
    tokio::time::timeout(Duration::from_secs(3), async {
        while reader.snapshot().await.unwrap().live.is_some() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        writer.source_cursor(&lease).await.unwrap_err().code,
        ErrorCode::FailedPrecondition
    );
    assert_eq!(reader.facts_changes(0, 1).await.unwrap().entries.len(), 1);
    endpoint.close().await;
    owner.close().await.unwrap();
}

#[tokio::test]
async fn cursor_receipt_withdrawal_commit_together_replay_and_restart_do_not_regress() {
    let directory = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", directory.path().join("facts.db").display());
    let owner = Owner::open(&url).await.unwrap();
    assert!(Repository::open(owner.clone(), target()).await.is_err());
    Facts::initialize(owner.clone(), target()).await.unwrap();
    let endpoint = Endpoint::start(owner.clone()).await;
    let writer = endpoint.writer();
    let mut guard = writer.publisher(1, generation());
    let lease = publisher_lease(&mut guard).await;
    let rows = vec![receipt("A", 2), receipt("a", 2)];
    let accepted = writer
        .publish(&lease, None, page(rows.clone(), None), vec![])
        .await
        .unwrap();
    let before = writer.snapshot().await.unwrap().revision;
    // An ACK/response loss is recovered from durable cursor, then exact replay.
    assert_eq!(writer.source_cursor(&lease).await.unwrap(), accepted);
    assert_eq!(
        writer
            .publish(&lease, None, page(rows.clone(), None), vec![])
            .await
            .unwrap(),
        accepted
    );
    assert_eq!(writer.snapshot().await.unwrap().revision, before);
    let mut wrong = rows[1].clone();
    wrong.status = CommandStatus::Completed;
    let conflict = OwnerDelivery {
        identity: weft_core::relay::RelayCommand {
            target: target(),
            command_id: wrong.command_id.clone(),
            digest: wrong.digest.clone(),
        },
        relay_revision: 3,
        result: DeliveryAcceptance::Command(wrong),
    };
    assert_eq!(
        writer
            .publish(
                &lease,
                accepted.clone(),
                page(vec![receipt("new", 3)], accepted.clone()),
                vec![conflict]
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::Aborted
    );
    assert!(writer.query("new".into()).await.unwrap().is_none());
    assert_eq!(writer.source_cursor(&lease).await.unwrap(), accepted);
    let identity = weft_core::relay::RelayCommand {
        target: target(),
        command_id: "A".into(),
        digest: vec![7; 32],
    };
    let delivery = OwnerDelivery {
        identity,
        relay_revision: 10,
        result: DeliveryAcceptance::Withdrawal(Withdrawal::TooLate(rows[0].clone())),
    };
    writer
        .publish(
            &lease,
            accepted.clone(),
            page(vec![], accepted.clone()),
            vec![delivery],
        )
        .await
        .unwrap();
    let mut latest = rows[0].clone();
    latest.revision = 3;
    latest.status = CommandStatus::Completed;
    let through = writer
        .publish(
            &lease,
            accepted.clone(),
            page(vec![latest.clone()], accepted.clone()),
            vec![],
        )
        .await
        .unwrap();
    let fact = writer.query("A".into()).await.unwrap().unwrap();
    assert_eq!(fact.receipt, latest);
    assert!(matches!(fact.withdrawal, Some(Withdrawal::TooLate(old)) if old == rows[0]));
    drop(guard);
    endpoint.close().await;
    owner.close().await.unwrap();
    drop(owner);
    let owner = Owner::open(&url).await.unwrap();
    let endpoint = Endpoint::start(owner.clone()).await;
    let writer = endpoint.writer();
    assert!(writer.snapshot().await.unwrap().live.is_none());
    let mut guard = writer.publisher(2, generation());
    let next = publisher_lease(&mut guard).await;
    assert_ne!(
        next.token, lease.token,
        "server identity prevents counter reuse"
    );
    assert_eq!(next.source_cursor, through);
    assert_eq!(
        writer.source_cursor(&lease).await.unwrap_err().code,
        ErrorCode::FailedPrecondition
    );
    assert_eq!(
        writer
            .publisher(1, generation())
            .next()
            .await
            .unwrap()
            .err()
            .unwrap()
            .code,
        ErrorCode::FailedPrecondition
    );
    assert_eq!(
        writer.query("A".into()).await.unwrap().unwrap().receipt,
        latest
    );
    drop(guard);
    endpoint.close().await;
    owner.close().await.unwrap();
}

#[tokio::test]
async fn expired_live_guard_cannot_renew_and_an_old_pool_cannot_publish_after_incarnation_change() {
    let owner = initialized().await;
    let repository = Repository::open(owner.clone(), target()).await.unwrap();
    let old = lease(1, "old-session");
    repository.acquire(old.clone()).await.unwrap();
    let (signals, _) = watch::channel(Ok(FactsSignal {
        revision: 0,
        live_revision: 0,
    }));
    let mut worker = Worker {
        repository: repository.clone(),
        target: target(),
        active: Some(Active {
            lease: old.clone(),
            cancelled: CancellationToken::new(),
            deadline: Instant::now(),
            observation: Some(observation(1, 1)),
            fingerprint: None,
            responses: mpsc::channel(QUEUE_CAPACITY).0,
            pending: BTreeMap::new(),
            next_response: 0,
        }),
        server_generation: "test".into(),
        next_lease: 0,
        live_revision: 0,
        signals,
    };
    let (reply, result) = oneshot::channel();
    worker
        .execute(Operation::Cursor(old.clone(), reply))
        .await
        .unwrap();
    assert_eq!(
        result.await.unwrap().unwrap_err().code,
        ErrorCode::FailedPrecondition
    );
    assert!(worker.active.is_none());
    let newer = lease(2, "new-session");
    repository.acquire(newer.clone()).await.unwrap();
    assert_eq!(
        repository
            .publish(old, None, page(vec![receipt("old", 2)], None), vec![])
            .await
            .err()
            .unwrap()
            .code,
        ErrorCode::FailedPrecondition
    );
    assert!(repository.query("old".into()).await.unwrap().is_none());
    owner.close().await.unwrap();
}

#[tokio::test]
async fn dropped_publish_observer_and_close_wait_for_the_blocked_sql_transaction() {
    let directory = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", directory.path().join("blocked.db").display());
    let owner = Owner::open(&url).await.unwrap();
    let other = Owner::open(&url).await.unwrap();
    Facts::initialize(owner.clone(), target()).await.unwrap();
    let facts = Facts::start(
        owner.clone(),
        target(),
        PUBLISHER.into(),
        "blocked-host".into(),
    )
    .await
    .unwrap();
    let (responses, _deliveries) = mpsc::channel(QUEUE_CAPACITY);
    let lease = facts
        .request(|reply| {
            Operation::Acquire(1, generation(), CancellationToken::new(), responses, reply)
        })
        .await
        .unwrap();
    let connection = other
        .storage(|store| Box::pin(async move { Ok(store.connection().clone()) }))
        .await
        .unwrap();
    let tx = connection.begin().await.unwrap();
    entities::meta::Entity::update_many()
        .col_expr(
            entities::meta::Column::Id,
            sea_orm::sea_query::Expr::value(1),
        )
        .filter(entities::meta::Column::Id.eq(1))
        .exec(&tx)
        .await
        .unwrap();
    let mut observer = Box::pin(facts.request(|reply| {
        Operation::Publish(
            lease,
            None,
            page(vec![receipt("owned", 2)], None),
            vec![],
            reply,
        )
    }));
    assert!(
        futures::poll!(observer.as_mut()).is_pending(),
        "admit into the owned queue before dropping its observer"
    );
    drop(observer);
    let close = tokio::spawn({
        let facts = facts.clone();
        async move { facts.close().await }
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(
        !close.is_finished(),
        "close must include accepted SQL behind another real connection's write lock"
    );
    tx.commit().await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), close)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let repository = Repository::open(owner.clone(), target()).await.unwrap();
    assert_eq!(
        repository
            .query("owned".into())
            .await
            .unwrap()
            .unwrap()
            .receipt,
        receipt("owned", 2)
    );
    facts.close().await.unwrap();
    other.close().await.unwrap();
    owner.close().await.unwrap();
}

#[tokio::test]
async fn old_layout_is_rejected_without_repair() {
    let owner = initialized().await;
    let connection = owner
        .storage(|store| Box::pin(async move { Ok(store.connection().clone()) }))
        .await
        .unwrap();
    let before = entities::meta::Entity::find_by_id(1)
        .one(&connection)
        .await
        .unwrap()
        .unwrap();
    entities::meta::ActiveModel {
        id: Set(1),
        version: Set(99),
        ..Default::default()
    }
    .update(&connection)
    .await
    .unwrap();
    assert!(Repository::open(owner.clone(), target()).await.is_err());
    assert!(Facts::initialize(owner.clone(), target()).await.is_err());
    let after = entities::meta::Entity::find_by_id(1)
        .one(&connection)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(after.version, 99);
    assert_eq!(after.revision, before.revision);
    assert!(
        entities::fact::Entity::find()
            .all(&connection)
            .await
            .unwrap()
            .is_empty()
    );
    owner.close().await.unwrap();
}

#[tokio::test]
async fn live_observations_are_volatile_replaced_and_old_guard_cannot_resurrect_questions() {
    let owner = initialized().await;
    let endpoint = Endpoint::start(owner.clone()).await;
    let writer = endpoint.writer();
    let mut guard = writer.publisher(1, generation());
    let old = publisher_lease(&mut guard).await;
    let mut live = observation(1, 3);
    let question = "synthetic live capability never stored";
    live.requests.push(PendingRequest {
        conversation_id: "conversation".into(),
        token: aster_codex::ServerRequestToken { generation: generation(), request_id: aster_codex::protocol::RequestId::Integer(1), thread_id: "thread".into(), turn_id: "turn".into(), item_id: "item".into(), ordinal: 1 },
        request: Arc::new(aster_codex::protocol::ServerRequest::CommandApproval(serde_json::from_value(serde_json::json!({ "threadId":"thread", "turnId":"turn", "itemId":"item", "command":question, "cwd":"/synthetic", "commandActions":[], "startedAtMs":1 })).unwrap())), responding: true,
    });
    writer
        .publish_observation(&old, live.clone())
        .await
        .unwrap();
    assert!(
        endpoint
            .reader()
            .snapshot()
            .await
            .unwrap()
            .live
            .unwrap()
            .requests[0]
            .responding
    );
    let mut changes = endpoint.reader().watch();
    let first = changes.next().await.unwrap().unwrap();
    writer
        .publish_observation(&old, live.clone())
        .await
        .unwrap();
    let mut changed = live.clone();
    changed.requests[0].responding = false;
    assert_eq!(
        writer
            .publish_observation(&old, changed)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Aborted
    );
    assert_eq!(
        writer
            .publish_observation(&old, observation(1, 2))
            .await
            .unwrap_err()
            .code,
        ErrorCode::FailedPrecondition
    );
    let connection = owner
        .storage(|store| Box::pin(async move { Ok(store.connection().clone()) }))
        .await
        .unwrap();
    assert!(
        entities::fact::Entity::find()
            .all(&connection)
            .await
            .unwrap()
            .is_empty()
    );
    let meta = entities::meta::Entity::find_by_id(1)
        .one(&connection)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(meta.count, 0);
    assert_eq!(meta.bytes, 0);
    let mut next_guard = writer.publisher(2, generation());
    let next = publisher_lease(&mut next_guard).await;
    let signal = tokio::time::timeout(Duration::from_secs(3), changes.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(signal.revision, first.revision);
    assert!(signal.live_revision > first.live_revision);
    assert!(endpoint.reader().snapshot().await.unwrap().live.is_none());
    assert_eq!(
        writer
            .publish_observation(&old, live)
            .await
            .unwrap_err()
            .code,
        ErrorCode::FailedPrecondition
    );
    let mut final_state = observation(2, 4);
    final_state.state.closed = true;
    writer
        .publish_observation(&next, final_state)
        .await
        .unwrap();
    let closed = endpoint.reader().snapshot().await.unwrap().live.unwrap();
    assert!(closed.state.closed && closed.requests.is_empty());
    assert_eq!(
        writer
            .publish_observation(&next, observation(2, 5))
            .await
            .unwrap_err()
            .code,
        ErrorCode::FailedPrecondition
    );
    drop(changes);
    drop(guard);
    drop(next_guard);
    endpoint.close().await;
    owner.close().await.unwrap();
}

#[tokio::test]
async fn failed_owned_sql_retains_the_failure_on_repeated_close() {
    let owner = initialized().await;
    let facts = Facts::start(
        owner.clone(),
        target(),
        PUBLISHER.into(),
        "failure-host".into(),
    )
    .await
    .unwrap();
    let (responses, _deliveries) = mpsc::channel(QUEUE_CAPACITY);
    let lease = facts
        .request(|reply| {
            Operation::Acquire(1, generation(), CancellationToken::new(), responses, reply)
        })
        .await
        .unwrap();
    let connection = owner
        .storage(|store| Box::pin(async move { Ok(store.connection().clone()) }))
        .await
        .unwrap();
    use sea_orm::{
        ConnectionTrait,
        sea_query::{Alias, Table},
    };
    connection
        .execute(Table::drop().table(Alias::new("aster_execution_fact")))
        .await
        .unwrap();
    let result = facts
        .request(|reply| {
            Operation::Publish(
                lease,
                None,
                page(vec![receipt("failure", 2)], None),
                vec![],
                reply,
            )
        })
        .await;
    assert_eq!(result.unwrap_err().code, ErrorCode::Unavailable);
    assert_eq!(
        facts.close().await.unwrap_err().code,
        ErrorCode::Unavailable
    );
    assert_eq!(
        facts.close().await.unwrap_err().code,
        ErrorCode::Unavailable
    );
    owner.close().await.unwrap();
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires a fresh isolated WEFT_TEST_DATABASE_URL and exclusive central PostgreSQL queue"]
async fn postgres_independent_pools_serialize_replays_conflicts_and_publisher_incarnations() {
    let url =
        std::env::var("WEFT_TEST_DATABASE_URL").expect("explicit isolated PostgreSQL fixture");
    Owner::migrate(&url).await.unwrap();
    let first = Owner::open(&url).await.unwrap();
    let second = Owner::open(&url).await.unwrap();
    Facts::initialize(first.clone(), target()).await.unwrap();
    let a = Repository::open(first.clone(), target()).await.unwrap();
    let b = Repository::open(second.clone(), target()).await.unwrap();
    let publisher = lease(1, "pool-publisher");
    a.acquire(publisher.clone()).await.unwrap();
    let row = receipt("same", 2);
    let (x, y) = tokio::join!(
        a.publish(
            publisher.clone(),
            None,
            page(vec![row.clone()], None),
            vec![]
        ),
        b.publish(
            publisher.clone(),
            None,
            page(vec![row.clone()], None),
            vec![]
        )
    );
    assert_eq!(x.unwrap().revision, y.unwrap().revision);
    assert_eq!(a.page(0, 64).await.unwrap().entries.len(), 1);
    let cursor = a.head().await.unwrap().cursor;
    let mut completed = row.clone();
    completed.revision = 3;
    completed.status = CommandStatus::Completed;
    let mut failed = completed.clone();
    failed.status = CommandStatus::Failed;
    let (x, y) = tokio::join!(
        a.publish(
            publisher.clone(),
            cursor.clone(),
            page(vec![completed.clone()], cursor.clone()),
            vec![]
        ),
        b.publish(
            publisher.clone(),
            cursor.clone(),
            page(vec![failed.clone()], cursor.clone()),
            vec![]
        )
    );
    assert_ne!(x.is_ok(), y.is_ok());
    let winner = if x.is_ok() { completed } else { failed };
    assert_eq!(
        a.query("same".into()).await.unwrap().unwrap().receipt,
        winner
    );
    assert_eq!(
        x.err().or_else(|| y.err()).unwrap().code,
        ErrorCode::Aborted
    );
    b.acquire(lease(2, "new-pool-publisher")).await.unwrap();
    assert_eq!(
        a.publish(
            publisher,
            None,
            page(vec![receipt("late", 4)], None),
            vec![]
        )
        .await
        .err()
        .unwrap()
        .code,
        ErrorCode::FailedPrecondition
    );
    assert!(b.query("late".into()).await.unwrap().is_none());
    assert_eq!(
        a.acquire(lease(1, "old-pool")).await.err().unwrap().code,
        ErrorCode::FailedPrecondition
    );
    second.close().await.unwrap();
    first.close().await.unwrap();
}

#[tokio::test]
async fn durable_fact_count_and_metadata_budgets_reject_without_advancing_cursor() {
    let owner = initialized().await;
    let repository = Repository::open(owner.clone(), target()).await.unwrap();
    let publisher = lease(1, "capacity-publisher");
    repository.acquire(publisher.clone()).await.unwrap();
    let connection = owner
        .storage(|store| Box::pin(async move { Ok(store.connection().clone()) }))
        .await
        .unwrap();
    for (count, bytes) in [(100_000, 0), (0, 64 * 1024 * 1024)] {
        entities::meta::ActiveModel {
            id: Set(1),
            count: Set(count),
            bytes: Set(bytes),
            ..Default::default()
        }
        .update(&connection)
        .await
        .unwrap();
        let error = repository
            .publish(
                publisher.clone(),
                None,
                page(vec![receipt("over-budget", 2)], None),
                vec![],
            )
            .await
            .err()
            .unwrap();
        assert_eq!(error.code, ErrorCode::ResourceExhausted);
        assert!(
            repository
                .query("over-budget".into())
                .await
                .unwrap()
                .is_none()
        );
        assert!(repository.head().await.unwrap().cursor.is_none());
        assert_eq!(repository.head().await.unwrap().revision, 0);
    }
    owner.close().await.unwrap();
}
