//! Mobile delivery over the real cloud service; host contracts cover PG payloads.
use super::*;
use aster_codex_protocol::{Answer, Answers};

const ANSWER: &str = "cloud-mobile-private-answer-826491";
const LOST_ANSWER: &str = "cloud-mobile-lost-answer-307518";

pub(super) fn assert_private(directory: &Path) {
    assert_private_sqlite_has_no(directory, ANSWER);
    assert_private_sqlite_has_no(directory, LOST_ANSWER);
}

// The shared context contains concrete contract values, not stage futures.
struct ResponseContext<'a> {
    mac: &'a mut Mac,
    mobile: &'a Mobile,
    remote: &'a Client,
    writer: &'a ExecutionFactsClient,
    conversation: &'a str,
    directory: &'a Path,
    cloud: weft_core::peer::RouteLease,
    target: RelayTarget,
    guard: PublisherStream,
    lease: PublisherLease,
    cursor: Option<ReceiptCursor>,
}

struct CloudQuestion {
    id: &'static str,
    question_id: String,
    token: aster_codex_protocol::ServerRequestToken,
}

struct ForwardedResponse {
    queued: OutboxEntry,
    response: Box<aster_client::execution::facts::VolatileResponse>,
}

pub(super) async fn exercise(
    mac: &mut Mac,
    mobile: &Mobile,
    remote: &Client,
    writer: &ExecutionFactsClient,
    conversation: &str,
    directory: &Path,
) {
    let mut context = open_response(mac, mobile, remote, writer, conversation, directory).await;
    let question = deliver_question(&mut context, "cloud-answer").await;
    let response = forward_answer(&mut context, &question, ANSWER).await;
    complete_answer(&mut context, question, response).await;
    let question = deliver_question(&mut context, "cloud-lost-answer").await;
    let response = forward_answer(&mut context, &question, LOST_ANSWER).await;
    lose_completion(context, question, response).await;
    assert_eq!(mac.count("response"), 1);
}

async fn open_response<'a>(
    mac: &'a mut Mac,
    mobile: &'a Mobile,
    remote: &'a Client,
    writer: &'a ExecutionFactsClient,
    conversation: &'a str,
    directory: &'a Path,
) -> ResponseContext<'a> {
    let lan = mobile.route.current().unwrap();
    assert_eq!(lan.kind, RouteKind::Lan);
    mac.stop_listener().await;
    mobile
        .route
        .report_failure(lan.generation, weft_core::peer::RouteError::Unavailable)
        .unwrap();
    let cloud = route(&mobile.route, RouteKind::Cloud).await;
    let target = mobile.runtime.target();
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
    ResponseContext {
        mac,
        mobile,
        remote,
        writer,
        conversation,
        directory,
        cloud,
        target,
        guard,
        lease,
        cursor,
    }
}

async fn deliver_question(context: &mut ResponseContext<'_>, id: &'static str) -> CloudQuestion {
    let mac = &*context.mac;
    let mobile = context.mobile;
    let remote = context.remote;
    let writer = context.writer;
    let conversation = context.conversation;
    let cloud = &context.cloud;
    let target = &context.target;
    let lease = &context.lease;
    let cursor = &mut context.cursor;
    let question_id = format!("{id}-question");
    mobile
        .actions
        .send(
            question_id.clone(),
            conversation.into(),
            None,
            "question".into(),
            vec![],
        )
        .await
        .unwrap();
    let question = prepared(mobile, &question_id).await;
    mobile.organization_to(&mac.owner).await;
    let Command::Send { input, .. } = &question.payload.command else {
        panic!("question input must use its original body reference");
    };
    mobile.body_to(&mac.owner, &input.item_id).await;
    entry(&mobile.actions, &question_id, |value| value.relay.is_some()).await;
    let relayed = pull(remote, target.clone(), &question_id).await;
    mac.execution
        .handle()
        .accept_delivery(relayed.clone())
        .await
        .unwrap();
    let waiting = receipt(mac, &question_id, |value| {
        value.status == CommandStatus::WaitingForUser
    })
    .await;
    publish(
        mac,
        writer,
        lease,
        cursor,
        vec![OwnerDelivery {
            identity: question.identity.clone(),
            relay_revision: relayed.receipt.revision,
            result: DeliveryAcceptance::Command(waiting),
        }],
    )
    .await;
    remote
        .relay_acknowledge(AcknowledgeRelay {
            command: question.identity,
            revision: relayed.receipt.revision,
        })
        .await
        .unwrap();
    let observation = mac.execution.handle().observation().await.unwrap();
    let token = observation
        .requests
        .iter()
        .find(|request| request.conversation_id == conversation)
        .unwrap()
        .token
        .clone();
    writer
        .publish_observation(lease, observation)
        .await
        .unwrap();
    tokio::time::timeout(WAIT, async {
        let mut states = mobile.actions.watch();
        while let Some(state) = states.next().await {
            let state = state.unwrap();
            assert!(state.failure.is_none());
            if let Some(live) = state.live
                && live.route_generation == cloud.generation
                && live
                    .observation
                    .requests
                    .iter()
                    .any(|request| request.token == token && !request.responding)
            {
                return;
            }
        }
        panic!("original live cloud request must reach the mobile runtime");
    })
    .await
    .unwrap();
    CloudQuestion {
        id,
        question_id,
        token,
    }
}

async fn forward_answer(
    context: &mut ResponseContext<'_>,
    question: &CloudQuestion,
    marker: &str,
) -> ForwardedResponse {
    let mobile = context.mobile;
    let conversation = context.conversation;
    let directory = context.directory;
    let guard = &mut context.guard;
    let id = question.id;
    let token = question.token.clone();
    let answers: Answers = [(
        "choice".into(),
        Answer {
            answers: vec![marker.into()],
        },
    )]
    .into();
    let queued = mobile
        .actions
        .respond_input(id.into(), conversation.into(), token.clone(), answers)
        .await
        .unwrap();
    assert_eq!(queued.payload, PayloadAvailability::NotRetained);
    let PublisherEvent::Response(response) = tokio::time::timeout(WAIT, guard.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
    else {
        panic!("mobile answer must use the volatile publisher channel");
    };
    assert_eq!(Some(response.envelope.identity.clone()), queued.identity());
    let Command::RespondInput {
        token: actual,
        answers,
    } = &response.envelope.payload.command
    else {
        panic!("original response envelope must retain its typed answer");
    };
    assert_eq!(actual, &token);
    assert_eq!(answers["choice"].answers, vec![marker.to_owned()]);
    assert!(matches!(
        mobile.runtime.inner.store.load(id).await.unwrap(),
        OutboxLoad::PayloadUnavailable
    ));
    assert_private(directory);
    ForwardedResponse { queued, response }
}

async fn complete_answer(
    context: &mut ResponseContext<'_>,
    question: CloudQuestion,
    forwarded: ForwardedResponse,
) {
    let CloudQuestion {
        id, question_id, ..
    } = question;
    let ForwardedResponse { queued, response } = forwarded;
    let mac = &*context.mac;
    let mobile = context.mobile;
    let writer = context.writer;
    let directory = context.directory;
    let lease = &context.lease;
    let cursor = &mut context.cursor;
    let original = mac
        .execution
        .handle()
        .accept(response.envelope)
        .await
        .unwrap();
    let awaiting = receipt(mac, id, |value| {
        value.status == CommandStatus::AwaitingResolution
    })
    .await;
    publish(mac, writer, lease, cursor, vec![]).await;
    writer
        .complete_response(lease, response.delivery_id, Ok(original))
        .await
        .unwrap();
    let answered = status(&mobile.actions, id, CommandStatus::AwaitingResolution).await;
    assert_eq!(answered.identity(), queued.identity());
    assert_eq!(answered.owner, Some(awaiting));
    assert!(answered.relay.is_none());
    std::fs::write(mac.directory.path().join("resolve-requests"), b"").unwrap();
    receipt(mac, &question_id, |value| {
        value.status == CommandStatus::Completed
    })
    .await;
    let completed = receipt(mac, id, |value| value.status == CommandStatus::Completed).await;
    publish(mac, writer, lease, cursor, vec![]).await;
    let observed = status(&mobile.actions, id, CommandStatus::Completed).await;
    assert_eq!(observed.identity(), queued.identity());
    assert_eq!(observed.owner, Some(completed.clone()));
    assert_eq!(
        writer.query(id.into()).await.unwrap().unwrap().receipt,
        completed
    );
    assert!(observed.relay.is_none());
    assert_private(directory);
    std::fs::remove_file(mac.directory.path().join("resolve-requests")).unwrap();
}

async fn lose_completion(
    context: ResponseContext<'_>,
    question: CloudQuestion,
    forwarded: ForwardedResponse,
) {
    let ResponseContext {
        mac,
        mobile,
        writer,
        guard,
        cloud,
        directory,
        ..
    } = context;
    let ForwardedResponse { queued, response } = forwarded;
    let id = question.id;
    // Lose the publisher after the real volatile delivery, before any
    // owner acceptance or completion. No error or receipt is fabricated.
    drop(response);
    drop(guard);
    let uncertain = entry(&mobile.actions, id, |value| {
        value.delivery == DeliveryState::Uncertain && value.error.is_some()
    })
    .await;
    assert_eq!(uncertain.identity(), queued.identity());
    assert!(uncertain.owner.is_none() && uncertain.relay.is_none());
    assert!(writer.query(id.into()).await.unwrap().is_none());
    // Finish the actual query/decision path, rather than waiting for an
    // arbitrary interval and assuming the worker did not resend.
    let cloud = connection::Lease::Routed(cloud);
    tokio::time::timeout(WAIT, delivery::drive(&mobile.runtime.inner, &cloud, id))
        .await
        .unwrap()
        .unwrap();
    let queried = mobile.actions.query(id.into()).await.unwrap().unwrap();
    assert_eq!(queried.identity(), queued.identity());
    assert_eq!(queried.delivery, DeliveryState::Uncertain);
    assert!(queried.owner.is_none() && queried.relay.is_none());
    assert!(mac.execution.handle().query(id).await.unwrap().is_none());
    assert!(mobile.runtime.inner.responses.lock().unwrap().is_empty());
    assert_private(directory);
}
