//! Real Connect admission and lease cleanup; no synthetic owner success is published.
use super::*;
use aster_codex::protocol::{Answer, RequestId, ServerRequest, ServerRequestToken};

const WAIT: Duration = Duration::from_secs(15);

fn pending(ordinal: u64) -> PendingRequest {
    PendingRequest {
        conversation_id: "conversation".into(),
        token: ServerRequestToken { generation: generation(), request_id: RequestId::Integer(ordinal as i64), thread_id: "thread".into(), turn_id: "turn".into(), item_id: "item".into(), ordinal },
        request: Arc::new(ServerRequest::UserInput(serde_json::from_value(serde_json::json!({
            "threadId":"thread", "turnId":"turn", "itemId":"item",
            "questions":[{"id":"choice","header":"Choice","question":"Synthetic question","isSecret":true}]
        })).unwrap())),
        responding: false,
    }
}
fn answer(id: &str, request: &PendingRequest) -> CommandEnvelope {
    CommandEnvelope::new(
        target().workspace_id,
        target().node_id,
        id.into(),
        CommandPayload {
            conversation_id: request.conversation_id.clone(),
            command: Command::RespondInput {
                token: request.token.clone(),
                answers: [(
                    "choice".into(),
                    Answer {
                        answers: vec!["volatile-private-answer".into()],
                    },
                )]
                .into(),
            },
        },
    )
    .unwrap()
}
async fn response(
    guard: &mut futures::stream::BoxStream<'static, Result<PublisherEvent>>,
) -> VolatileResponse {
    let PublisherEvent::Response(value) = tokio::time::timeout(WAIT, guard.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
    else {
        panic!("expected volatile response");
    };
    *value
}
async fn failed(task: tokio::task::JoinHandle<Result<CommandReceipt>>, code: ErrorCode) {
    assert_eq!(
        tokio::time::timeout(WAIT, task)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err()
            .code,
        code
    );
}

#[tokio::test]
async fn volatile_response_checks_full_token_target_and_durable_completion_before_returning() {
    let owner = initialized().await;
    let endpoint = Endpoint::start(owner.clone()).await;
    let reader = endpoint.reader();
    let writer = endpoint.writer();
    let mut guard = writer.publisher(1, generation());
    let lease = publisher_lease(&mut guard).await;
    let mut live = observation(1, 2);
    live.requests.push(pending(1));
    let original = answer("answer", &live.requests[0]);
    assert_eq!(
        reader.respond(original.clone()).await.unwrap_err().code,
        ErrorCode::FailedPrecondition
    );
    writer
        .publish_observation(&lease, live.clone())
        .await
        .unwrap();
    for index in 0..7 {
        let mut bad = live.requests[0].clone();
        match index {
            0 => bad.token.ordinal += 1,
            1 => bad.token.request_id = RequestId::String("1".into()),
            2 => bad.token.thread_id = "other-thread".into(),
            3 => bad.token.turn_id = "other-turn".into(),
            4 => bad.token.item_id = "other-item".into(),
            5 => {
                bad.token.generation =
                    wire::generation("77a5beac-780c-43a1-9f99-8a1a7cf4b01a".into()).unwrap()
            }
            _ => bad.conversation_id = "other-conversation".into(),
        }
        assert_eq!(
            reader
                .respond(answer("wrong", &bad))
                .await
                .unwrap_err()
                .code,
            ErrorCode::FailedPrecondition
        );
    }
    let mut foreign = target();
    foreign.node_id = "foreign".into();
    let other = ExecutionFactsClient::connect(endpoint.client.clone(), foreign.clone()).unwrap();
    let envelope = CommandEnvelope::new(
        foreign.workspace_id,
        foreign.node_id,
        "foreign".into(),
        original.payload.clone(),
    )
    .unwrap();
    assert_eq!(
        other.respond(envelope).await.unwrap_err().code,
        ErrorCode::PermissionDenied
    );
    let observer = tokio::spawn({
        let reader = reader.clone();
        let original = original.clone();
        async move { reader.respond(original).await }
    });
    let delivery = response(&mut guard).await;
    assert_eq!(delivery.envelope.identity, original.identity);
    assert_eq!(
        delivery.envelope.to_relay().unwrap().payload,
        original.to_relay().unwrap().payload
    );
    let mut unproven = receipt("answer", 3);
    unproven.digest = original.identity.digest.clone();
    assert_eq!(
        reader
            .complete_response(&lease, delivery.delivery_id, Ok(unproven.clone()))
            .await
            .unwrap_err()
            .code,
        ErrorCode::PermissionDenied
    );
    assert_eq!(
        writer
            .complete_response(&lease, delivery.delivery_id, Ok(unproven))
            .await
            .unwrap_err()
            .code,
        ErrorCode::FailedPrecondition
    );
    assert!(
        !observer.is_finished(),
        "a completion cannot manufacture an owner fact"
    );
    assert!(reader.query("answer".into()).await.unwrap().is_none());
    assert_eq!(
        endpoint
            .client
            .relay_query(original.identity)
            .await
            .unwrap_err()
            .code,
        ErrorCode::NotFound
    );
    writer
        .complete_response(
            &lease,
            delivery.delivery_id,
            Err(ConnectError::aborted("volatile-private-answer")),
        )
        .await
        .unwrap();
    let error = tokio::time::timeout(WAIT, observer)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::Aborted);
    assert_eq!(error.message.as_deref(), Some("execution response failed"));
    assert!(reader.query("answer".into()).await.unwrap().is_none());
    drop(guard);
    endpoint.close().await;
    owner.close().await.unwrap();
}

#[tokio::test]
async fn four_response_slots_drop_on_disconnect_replacement_and_close_without_replay() {
    let owner = initialized().await;
    let endpoint = Endpoint::start(owner.clone()).await;
    let reader = endpoint.reader();
    let writer = endpoint.writer();
    let mut guard = writer.publisher(1, generation());
    let lease = publisher_lease(&mut guard).await;
    let mut live = observation(1, 2);
    live.requests = (1..=5).map(pending).collect();
    writer
        .publish_observation(&lease, live.clone())
        .await
        .unwrap();
    let mut observers = Vec::new();
    for index in 0..4 {
        let envelope = answer(&format!("answer-{index}"), &live.requests[index]);
        let reader = reader.clone();
        observers.push(tokio::spawn(async move { reader.respond(envelope).await }));
        let delivery = response(&mut guard).await;
        assert_eq!(delivery.delivery_id, index as u64 + 1);
    }
    assert_eq!(
        reader
            .respond(answer("over-capacity", &live.requests[4]))
            .await
            .unwrap_err()
            .code,
        ErrorCode::ResourceExhausted
    );
    drop(guard);
    for observer in observers {
        failed(observer, ErrorCode::Unavailable).await;
    }
    assert!(
        reader
            .facts_changes(0, 64)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    let mut guard = writer.publisher(2, generation());
    let lease2 = publisher_lease(&mut guard).await;
    assert_eq!(
        writer
            .complete_response(&lease, 1, Err(stale()))
            .await
            .unwrap_err()
            .code,
        ErrorCode::FailedPrecondition
    );
    let mut next = Box::pin(guard.next());
    assert!(
        futures::poll!(next.as_mut()).is_pending(),
        "a new lease never replays old responses"
    );
    drop(next);
    live.incarnation_revision = 2;
    live.state.revision = 3;
    writer
        .publish_observation(&lease2, live.clone())
        .await
        .unwrap();
    let observer = tokio::spawn({
        let reader = reader.clone();
        let envelope = answer("replaced", &live.requests[0]);
        async move { reader.respond(envelope).await }
    });
    response(&mut guard).await;
    let mut replacement = writer.publisher(3, generation());
    let lease3 = publisher_lease(&mut replacement).await;
    failed(observer, ErrorCode::Unavailable).await;
    assert!(reader.query("replaced".into()).await.unwrap().is_none());
    live.incarnation_revision = 3;
    live.state.revision = 4;
    writer
        .publish_observation(&lease3, live.clone())
        .await
        .unwrap();
    let observer = tokio::spawn({
        let reader = reader.clone();
        let envelope = answer("closing", &live.requests[0]);
        async move { reader.respond(envelope).await }
    });
    response(&mut replacement).await;
    endpoint.facts.close().await.unwrap();
    failed(observer, ErrorCode::Unavailable).await;
    drop(guard);
    drop(replacement);
    endpoint.close().await;
    owner.close().await.unwrap();
}

#[tokio::test]
async fn expiration_discards_queued_response_payload_and_wakes_its_waiter() {
    let owner = initialized().await;
    let repository = Repository::open(owner.clone(), target()).await.unwrap();
    let (signals, _) = watch::channel(Ok(FactsSignal {
        revision: 0,
        live_revision: 0,
    }));
    let mut worker = Worker {
        repository,
        target: target(),
        active: None,
        server_generation: "expiry-test".into(),
        next_lease: 0,
        live_revision: 0,
        signals,
    };
    let (responses, mut deliveries) = mpsc::channel(QUEUE_CAPACITY);
    let (reply, result) = oneshot::channel();
    worker
        .execute(Operation::Acquire(
            1,
            generation(),
            CancellationToken::new(),
            responses,
            reply,
        ))
        .await
        .unwrap();
    let lease = result.await.unwrap().unwrap();
    let mut live = observation(1, 2);
    live.requests.push(pending(1));
    worker.live(lease.clone(), live.clone()).await.unwrap();
    let (reply, result) = oneshot::channel();
    let slots = Arc::new(Semaphore::new(1));
    worker
        .queue_response(ResponseRequest {
            envelope: answer("expired", &live.requests[0]),
            cancelled: CancellationToken::new(),
            slot: Arc::new(slots.clone().try_acquire_owned().unwrap()),
            reply,
        })
        .await
        .unwrap();
    worker.active.as_mut().unwrap().deadline = Instant::now();
    assert_eq!(
        worker.current(&lease).await.err().unwrap().code,
        ErrorCode::FailedPrecondition
    );
    assert_eq!(
        result.await.unwrap().unwrap_err().code,
        ErrorCode::Unavailable
    );
    let delivery_id = deliveries.recv().await.unwrap();
    assert_eq!(
        slots.available_permits(),
        1,
        "expiry drops undelivered payload and its slot even while the stream queue is unpolled"
    );
    assert_eq!(
        worker
            .take_response(lease, delivery_id)
            .await
            .err()
            .unwrap()
            .code,
        ErrorCode::FailedPrecondition
    );
    assert!(deliveries.recv().await.is_none());
    assert!(
        worker
            .repository
            .query("expired".into())
            .await
            .unwrap()
            .is_none()
    );
    owner.close().await.unwrap();
}

#[tokio::test]
async fn response_completion_sql_failure_is_not_a_receipt_and_is_retained_by_close() {
    let owner = initialized().await;
    let endpoint = Endpoint::start(owner.clone()).await;
    let reader = endpoint.reader();
    let writer = endpoint.writer();
    let mut guard = writer.publisher(1, generation());
    let lease = publisher_lease(&mut guard).await;
    let mut live = observation(1, 2);
    live.requests.push(pending(1));
    writer
        .publish_observation(&lease, live.clone())
        .await
        .unwrap();
    let envelope = answer("sql-failure", &live.requests[0]);
    let observer = tokio::spawn({
        let reader = reader.clone();
        let envelope = envelope.clone();
        async move { reader.respond(envelope).await }
    });
    let delivery = response(&mut guard).await;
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
    let mut unproven = receipt("sql-failure", 3);
    unproven.digest = envelope.identity.digest;
    assert_eq!(
        writer
            .complete_response(&lease, delivery.delivery_id, Ok(unproven))
            .await
            .unwrap_err()
            .code,
        ErrorCode::Unavailable
    );
    failed(observer, ErrorCode::Unavailable).await;
    for _ in 0..2 {
        assert_eq!(
            endpoint.facts.close().await.unwrap_err().code,
            ErrorCode::Unavailable
        );
    }
    drop(guard);
    endpoint.client.close().await;
    endpoint.stop.cancel();
    endpoint.task.await.unwrap().unwrap();
    owner.close().await.unwrap();
}
