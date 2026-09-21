//! PostgreSQL + authenticated Connect + the real owner and daemon outbound loop.
//! The Codex subprocess is the existing protocol fixture, not a model invocation.
use super::*;
use aster_client::execution::{PublisherEvent, PublisherLease, VolatileResponse};
use aster_codex::protocol::{Answer, CommandDecision, ServerRequest};
use sea_orm::{
    ConnectionTrait, DatabaseConnection,
    sea_query::{Alias, Query},
};

const PRIVATE_ANSWER: &str = "s16-pg-volatile-answer-never-retained";

async fn publisher_lease(
    guard: &mut futures::stream::BoxStream<'static, aster_host::Result<PublisherEvent>>,
) -> PublisherLease {
    let PublisherEvent::Lease(lease) = guard.next().await.unwrap().unwrap() else {
        panic!("expected publisher lease");
    };
    lease
}
async fn delivery(
    guard: &mut futures::stream::BoxStream<'static, aster_host::Result<PublisherEvent>>,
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
fn answer(
    native: &ExecutionClient,
    id: &str,
    request: &aster_client::execution::PendingRequest,
) -> CommandEnvelope {
    let command = match request.request.as_ref() {
        ServerRequest::UserInput(_) => Command::RespondInput {
            token: request.token.clone(),
            answers: [(
                "choice".into(),
                Answer {
                    answers: vec![PRIVATE_ANSWER.into()],
                },
            )]
            .into(),
        },
        ServerRequest::CommandApproval(_) => Command::RespondApproval {
            token: request.token.clone(),
            response: ApprovalResponse::Command(CommandDecision::Accept),
        },
        _ => panic!("unexpected fixture request"),
    };
    envelope(native, id, &request.conversation_id, command)
}
async fn native_question(
    native: &ExecutionClient,
) -> aster_client::execution::ExecutionObservation {
    tokio::time::timeout(WAIT, async {
        loop {
            let live = native.observation().await.unwrap();
            if !live.requests.is_empty() {
                return live;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap()
}
async fn assert_no_payload(connection: &DatabaseConnection) {
    let relay = Query::select()
        .columns([Alias::new("command_id"), Alias::new("payload")])
        .from(Alias::new("weft_relay_command"))
        .to_owned();
    assert!(
        connection.query_all(&relay).await.unwrap().is_empty(),
        "no answer may create a relay row, even before completion"
    );
    let facts = Query::select()
        .columns([Alias::new("receipt"), Alias::new("withdrawal")])
        .from(Alias::new("aster_execution_fact"))
        .to_owned();
    for row in connection.query_all(&facts).await.unwrap() {
        for text in [
            Some(row.try_get::<String>("", "receipt").unwrap()),
            row.try_get::<Option<String>>("", "withdrawal").unwrap(),
        ]
        .into_iter()
        .flatten()
        {
            assert!(!text.contains(PRIVATE_ANSWER));
            let value: serde_json::Value = serde_json::from_str(&text).unwrap();
            assert!(value.get("payload").is_none());
            assert!(value.get("answers").is_none());
            assert!(value.get("response").is_none());
            assert!(!text.contains("RespondInput") && !text.contains("RespondApproval"));
        }
    }
}

async fn dropped_delivery_windows(cloud: &CloudFixture, connection: &DatabaseConnection) -> String {
    let daemon = Daemon::open(cloud.fixture.config.clone()).await.unwrap();
    let ipc = cloud.fixture.connect(&daemon).await;
    let native = execution(&cloud.fixture, &daemon, ipc.platform_client());
    let (conversations, conversation_id) = conversation(&cloud.fixture, &daemon, &ipc).await;
    native
        .accept(envelope(
            &native,
            "create",
            &conversation_id,
            Command::CreateTask { model: None },
        ))
        .await
        .unwrap();
    status(&native, "create", CommandStatus::Completed).await;
    send(&conversations, &native, &conversation_id, "question").await;
    let live = native_question(&native).await;
    let writer = cloud
        .facts
        .clone()
        .with_publisher_token(PUBLISHER.into())
        .unwrap();
    let mut guard = writer.publisher(live.incarnation_revision, live.generation);
    let lease = publisher_lease(&mut guard).await;
    writer
        .publish_observation(&lease, live.clone())
        .await
        .unwrap();
    let before = calls(&cloud.fixture, "response");
    let first = answer(&native, "lost-before-accept", &live.requests[0]);
    let observer = tokio::spawn({
        let reader = cloud.facts.clone();
        let first = first.clone();
        async move { reader.respond(first).await }
    });
    let received = delivery(&mut guard).await;
    assert_eq!(received.envelope.identity, first.identity);
    assert_no_payload(connection).await;
    assert!(
        cloud
            .facts
            .query(first.identity.command_id.clone())
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        cloud
            .remote
            .relay_query(first.identity.clone())
            .await
            .unwrap_err()
            .code,
        ErrorCode::NotFound
    );
    drop(received);
    drop(guard);
    assert_eq!(
        tokio::time::timeout(WAIT, observer)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err()
            .code,
        ErrorCode::Unavailable
    );
    assert!(
        native
            .query(first.identity.command_id.clone())
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        cloud
            .facts
            .query(first.identity.command_id)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        calls(&cloud.fixture, "response"),
        before,
        "querying missing identity never sends an answer"
    );

    // A separate explicit answer remains in memory after real owner acceptance
    // until its completion. Dropping that stream does not undo the owner fact.
    let mut guard = writer.publisher(live.incarnation_revision, live.generation);
    let lease = publisher_lease(&mut guard).await;
    writer
        .publish_observation(&lease, live.clone())
        .await
        .unwrap();
    let second = answer(&native, "lost-after-accept", &live.requests[0]);
    let observer = tokio::spawn({
        let reader = cloud.facts.clone();
        let second = second.clone();
        async move { reader.respond(second).await }
    });
    let received = delivery(&mut guard).await;
    let original = native.accept(received.envelope).await.unwrap();
    assert_eq!(
        writer
            .complete_response(&lease, received.delivery_id, Ok(original.clone()))
            .await
            .unwrap_err()
            .code,
        ErrorCode::FailedPrecondition
    );
    assert!(!observer.is_finished());
    let page = native.receipt_changes(None, 64).await.unwrap();
    assert!(!page.has_more);
    writer.publish(&lease, None, page, vec![]).await.unwrap();
    assert_no_payload(connection).await;
    let published = cloud
        .facts
        .query(second.identity.command_id.clone())
        .await
        .unwrap()
        .unwrap()
        .receipt;
    assert_eq!(published.digest, original.digest);
    assert_eq!(published.accepted_sequence, original.accepted_sequence);
    assert!(published.revision >= original.revision);
    assert!(
        !observer.is_finished(),
        "a published fact alone is not volatile completion"
    );
    assert_eq!(
        cloud
            .remote
            .relay_query(second.identity.clone())
            .await
            .unwrap_err()
            .code,
        ErrorCode::NotFound
    );
    drop(guard);
    assert_eq!(
        tokio::time::timeout(WAIT, observer)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err()
            .code,
        ErrorCode::Unavailable
    );
    assert_eq!(
        cloud
            .facts
            .query(second.identity.command_id)
            .await
            .unwrap()
            .unwrap()
            .receipt,
        published
    );
    assert_no_payload(connection).await;
    daemon.close().await.unwrap();
    ipc.close().await.unwrap();
    conversation_id
}

async fn normal_cloud_response(
    cloud: &CloudFixture,
    running: &RunningOwner,
    original_conversation: &str,
    kind: &str,
) {
    let conversations = Conversations::new(
        running.ipc.platform_client(),
        cloud.fixture.config.workspace.clone(),
    )
    .unwrap();
    let project = conversations
        .conversation(original_conversation)
        .await
        .unwrap()
        .project_id;
    let conversation = conversations
        .create_conversation(kind, kind.into(), project, running.daemon.address().node_id)
        .await
        .unwrap()
        .conversation;
    let create_id = format!("{kind}-create");
    running
        .native
        .accept(envelope(
            &running.native,
            &create_id,
            &conversation.item_id,
            Command::CreateTask { model: None },
        ))
        .await
        .unwrap();
    status(&running.native, &create_id, CommandStatus::Completed).await;
    let input = conversations
        .submit_input(
            &format!("{kind}-input"),
            &conversation.item_id,
            None,
            kind.into(),
        )
        .await
        .unwrap();
    let send_id = format!("{kind}-send");
    running
        .native
        .accept(envelope(
            &running.native,
            &send_id,
            &conversation.item_id,
            Command::Send {
                input: InputReference {
                    item_id: input.turn.snapshot.record.key.item_id,
                    version: input.turn.snapshot.state.applied_version,
                    text_digest: input.text_digest,
                },
                document_ids: vec![],
            },
        ))
        .await
        .unwrap();
    let request = tokio::time::timeout(WAIT, async {
        loop {
            if let Some(request) = cloud_live(&cloud.facts)
                .await
                .requests
                .into_iter()
                .find(|request| request.conversation_id == conversation.item_id)
            {
                return request;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let id = format!("{kind}-answer");
    let response = answer(&running.native, &id, &request);
    let original = tokio::time::timeout(WAIT, cloud.facts.respond(response.clone()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(original.command_id, response.identity.command_id);
    assert_eq!(original.digest, response.identity.digest);
    let durable = cloud
        .facts
        .query(id.clone())
        .await
        .unwrap()
        .unwrap()
        .receipt;
    assert_eq!(durable.accepted_sequence, original.accepted_sequence);
    assert!(durable.revision >= original.revision);
    assert_eq!(
        cloud
            .remote
            .relay_query(response.identity)
            .await
            .unwrap_err()
            .code,
        ErrorCode::NotFound
    );
    status(&running.native, &id, CommandStatus::AwaitingResolution).await;
    write_private(
        &cloud.fixture.directory.path().join("resolve-requests"),
        b"",
    );
    status(&running.native, &id, CommandStatus::Completed).await;
    status(&running.native, &send_id, CommandStatus::Completed).await;
    fs::remove_file(cloud.fixture.directory.path().join("resolve-requests")).unwrap();
}

#[tokio::test]
#[ignore = "requires a fresh isolated WEFT_TEST_DATABASE_URL and exclusive central PostgreSQL queue"]
async fn volatile_answers_use_real_owner_facts_without_pg_payload_or_relay_even_when_completion_is_lost()
 {
    let mut cloud = open_cloud().await;
    let url = fs::read_to_string(&cloud.cloud_config.database_url_file).unwrap();
    let database = Owner::open(url.trim()).await.unwrap();
    let connection = database
        .storage(|store| Box::pin(async move { Ok(store.connection().clone()) }))
        .await
        .unwrap();
    let conversation_id = dropped_delivery_windows(&cloud, &connection).await;
    cloud.fixture.config.cloud = Some(CloudConfig {
        origin: cloud.origin.clone(),
        node_id: cloud.cloud.node_id(),
        trusted_certificate_file: None,
        token_file: cloud.fixture.directory.path().join("token"),
        publisher_token_file: Some(cloud.publisher_file.clone()),
        ssh_loopback: true,
    });
    let daemon = Daemon::open(cloud.fixture.config.clone()).await.unwrap();
    let ipc = cloud.fixture.connect(&daemon).await;
    let native = execution(&cloud.fixture, &daemon, ipc.platform_client());
    let running = RunningOwner {
        daemon,
        ipc,
        native,
    };
    normal_cloud_response(&cloud, &running, &conversation_id, "question").await;
    assert_no_payload(&connection).await;
    normal_cloud_response(&cloud, &running, &conversation_id, "approval").await;
    assert_no_payload(&connection).await;
    assert!(
        cloud
            .facts
            .query("lost-before-accept".into())
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        cloud
            .facts
            .query("lost-after-accept".into())
            .await
            .unwrap()
            .is_some()
    );
    running.daemon.close().await.unwrap();
    running.ipc.close().await.unwrap();
    cloud.remote.close().await;
    cloud.cloud.close().await.unwrap();
    assert_no_payload(&connection).await;
    database.close().await.unwrap();
}
