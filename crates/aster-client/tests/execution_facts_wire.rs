use aster_client::execution::{command::*, facts::wire as facts, wire, *};
use aster_codex_protocol::{Generation, RequestId, ServerRequest, ServerRequestToken};
use std::sync::Arc;
use weft_core::ErrorCode;

fn generation() -> Generation {
    serde_json::from_str("\"019b76da-a800-7014-9fce-ce6b1a2cb8ba\"").unwrap()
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
fn request(ordinal: u64, bytes: usize) -> PendingRequest {
    let token = ServerRequestToken {
        generation: generation(),
        request_id: RequestId::Integer(ordinal as i64),
        thread_id: "thread".into(),
        turn_id: "turn".into(),
        item_id: "item".into(),
        ordinal,
    };
    let request = ServerRequest::CommandApproval(
        serde_json::from_value(serde_json::json!({
            "threadId":"thread", "turnId":"turn", "itemId":"item", "startedAtMs":1,
            "command":"x".repeat(bytes), "cwd":"/synthetic", "commandActions":[]
        }))
        .unwrap(),
    );
    PendingRequest {
        conversation_id: "conversation".into(),
        token,
        request: Arc::new(request),
        responding: true,
    }
}
#[test]
fn receipt_cursor_preserves_equal_revision_rows_and_facts_use_an_independent_cursor() {
    let rows = vec![receipt("A", 7), receipt("a", 7), receipt("z", 9)];
    let page = ReceiptChanges {
        through: Some(ReceiptCursor::from_receipt(&rows[2])),
        entries: rows.clone(),
        has_more: false,
    };
    wire::check_changes(&page, None, 64).unwrap();
    let roundtrip = wire::receipt_changes(wire::encode_receipt_changes(page).unwrap()).unwrap();
    assert_eq!(roundtrip.entries, rows);
    let next = ReceiptChanges {
        entries: vec![rows[1].clone()],
        through: Some(ReceiptCursor::from_receipt(&rows[1])),
        has_more: true,
    };
    wire::check_changes(&next, Some(&ReceiptCursor::from_receipt(&rows[0])), 1).unwrap();
    assert!(wire::check_changes(&next, next.through.as_ref(), 1).is_err());
    let page = OwnerFactsPage {
        entries: vec![OwnerFactChange {
            revision: 123,
            fact: OwnerFact {
                receipt: rows[0].clone(),
                withdrawal: Some(Withdrawal::TooLate(rows[0].clone())),
            },
        }],
        through: 123,
        has_more: false,
    };
    let decoded = facts::page(facts::encode_page(page).unwrap(), 122, 1).unwrap();
    assert_eq!(decoded.through, 123);
    assert_eq!(decoded.entries[0].fact.receipt.revision, 7);
    assert!(matches!(
        decoded.entries[0].fact.withdrawal,
        Some(Withdrawal::TooLate(_))
    ));
}
#[test]
fn observation_roundtrips_responding_and_rejects_duplicate_stale_and_oversized_capabilities() {
    let observation = ExecutionObservation {
        incarnation_revision: 1,
        generation: generation(),
        state: ExecutionState {
            revision: 2,
            closed: false,
            failure: None,
        },
        requests: vec![request(1, 1024)],
    };
    let decoded =
        wire::observation(wire::encode_observation(observation.clone()).unwrap()).unwrap();
    assert!(decoded.requests[0].responding);
    assert_eq!(decoded.requests[0].token, observation.requests[0].token);
    let mut bad = observation.clone();
    bad.requests.push(bad.requests[0].clone());
    assert!(wire::encode_observation(bad).is_err());
    let mut bad = observation.clone();
    bad.state.closed = true;
    assert!(wire::encode_observation(bad).is_err());
    let mut bad = observation.clone();
    bad.requests = (0..129).map(|n| request(n, 1)).collect();
    assert!(wire::encode_observation(bad).is_err());
    let mut bad = observation.clone();
    bad.requests = vec![request(1, wire::MAX_REQUEST_BYTES + 1)];
    assert!(wire::encode_observation(bad).is_err());
    let mut bad = observation;
    bad.requests = (0..6).map(|n| request(n, 3 * 1024 * 1024)).collect();
    assert!(wire::encode_observation(bad).is_err());
}
#[test]
fn live_budget_checks_actual_json_and_proto_encodings_not_only_raw_request_content() {
    // Protobuf JSON base64 expansion must count against its own encoding budget.
    let mut observation = ExecutionObservation {
        incarnation_revision: 1,
        generation: generation(),
        state: ExecutionState {
            revision: 2,
            closed: false,
            failure: None,
        },
        requests: (0..4).map(|n| request(n, 3 * 1024 * 1024)).collect(),
    };
    let encoded = wire::encode_observation(observation.clone()).unwrap();
    assert!(buffa::Message::encoded_len(&encoded) as usize <= MAX_EXECUTION_RESPONSE_BYTES);
    assert!(serde_json::to_vec(&encoded).unwrap().len() <= MAX_EXECUTION_RESPONSE_BYTES);
    observation.requests.push(request(4, 3 * 1024 * 1024));
    // The aggregate stays below 16 MiB, and must remain valid in both encodings.
    let encoded = wire::encode_observation(observation).unwrap();
    wire::check_size(&encoded, MAX_EXECUTION_RESPONSE_BYTES).unwrap();
    let small_limit = buffa::Message::encoded_len(&encoded) as usize;
    assert_eq!(
        wire::check_size(&encoded, small_limit).unwrap_err().code,
        ErrorCode::ResourceExhausted
    );
}

#[test]
fn publisher_response_roundtrips_only_volatile_commands_and_completion_strips_diagnostics() {
    let envelope = CommandEnvelope::new(
        "workspace".into(),
        "node".into(),
        "answer".into(),
        CommandPayload {
            conversation_id: "conversation".into(),
            command: Command::RespondInput {
                token: request(1, 1).token,
                answers: [(
                    "choice".into(),
                    aster_codex_protocol::Answer {
                        answers: vec!["private answer".into()],
                    },
                )]
                .into(),
            },
        },
    )
    .unwrap();
    let identity = envelope.identity.clone();
    let encoded =
        facts::encode_publisher_event(PublisherEvent::Response(Box::new(VolatileResponse {
            delivery_id: 1,
            envelope,
        })))
        .unwrap();
    let PublisherEvent::Response(response) = facts::publisher_event(encoded).unwrap() else {
        panic!("expected response");
    };
    assert_eq!(response.delivery_id, 1);
    assert_eq!(response.envelope.identity, identity);
    assert!(matches!(
        response.envelope.payload.command,
        Command::RespondInput { .. }
    ));
    let ordinary = CommandEnvelope::new(
        "workspace".into(),
        "node".into(),
        "create".into(),
        CommandPayload {
            conversation_id: "conversation".into(),
            command: Command::CreateTask { model: None },
        },
    )
    .unwrap();
    assert_eq!(
        facts::validate_response(&ordinary).unwrap_err().code,
        ErrorCode::InvalidArgument
    );
    let result =
        facts::encode_response_result(Err(weft_core::ConnectError::unavailable("private answer")))
            .unwrap();
    let error = facts::response_result(Some(result)).unwrap().unwrap_err();
    assert_eq!(error.code, ErrorCode::Unavailable);
    assert_eq!(error.message.as_deref(), Some("execution response failed"));
}
