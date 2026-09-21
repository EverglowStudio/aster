use aster_client::execution::{
    PendingRequest, command::*, input_not_ready, is_input_not_ready, wire,
};
use aster_codex_protocol::{Generation, RequestId, ServerRequest, ServerRequestToken};
use std::sync::Arc;
use weft_core::{ConnectError, ErrorCode};

#[test]
fn input_not_ready_requires_the_code_and_canonical_empty_detail_not_the_message() {
    let mut waiting = input_not_ready();
    assert_eq!(waiting.code, ErrorCode::FailedPrecondition);
    assert_eq!(waiting.details.len(), 1);
    assert_eq!(
        waiting.details[0].type_url,
        "aster.execution.v1.InputNotReady"
    );
    assert_eq!(waiting.details[0].value.as_deref(), Some(""));
    assert!(waiting.details[0].debug.is_none());
    waiting.message = Some("A translated diagnostic".into());
    let encoded = serde_json::to_vec(&waiting).unwrap();
    let decoded: ConnectError = serde_json::from_slice(&encoded).unwrap();
    assert!(is_input_not_ready(&decoded));
    waiting.message = None;
    assert!(is_input_not_ready(&waiting));

    let lookalike = ConnectError::failed_precondition("execution input is not ready");
    assert!(!is_input_not_ready(&lookalike));
    for code in [
        ErrorCode::Unavailable,
        ErrorCode::InvalidArgument,
        ErrorCode::Internal,
    ] {
        let mut wrong = waiting.clone();
        wrong.code = code;
        assert!(!is_input_not_ready(&wrong));
    }
    let mut other_type = waiting.clone();
    other_type.details[0].type_url = "aster.execution.v1.Empty".into();
    assert!(!is_input_not_ready(&other_type));
    // Missing, malformed and nonempty protobuf values are not this marker.
    for value in [None, Some("!".into()), Some("CAE".into())] {
        let mut wrong = waiting.clone();
        wrong.details[0].value = value;
        assert!(!is_input_not_ready(&wrong));
    }
}

#[test]
fn both_transports_preserve_canonical_payload_bytes_and_reject_tampering() {
    let command = CommandEnvelope::new(
        "scope".into(),
        "node".into(),
        "command".into(),
        CommandPayload {
            conversation_id: "conversation".into(),
            command: Command::CreateTask {
                model: Some("fixture".into()),
            },
        },
    )
    .unwrap();
    let relay = command.to_relay().unwrap();
    assert_eq!(
        relay.payload,
        br#"{"conversation_id":"conversation","command":{"CreateTask":{"model":"fixture"}}}"#
    );
    let encoded = wire::submit(command).unwrap();
    assert_eq!(encoded.payload, relay.payload);
    let decoded = wire::envelope(encoded.clone()).unwrap();
    assert_eq!(decoded.identity, relay.command);
    assert_eq!(decoded.to_relay().unwrap().payload, relay.payload);
    let mut changed = encoded;
    changed.payload.push(b' ');
    assert_eq!(
        wire::envelope(changed).unwrap_err().code,
        ErrorCode::InvalidArgument
    );
}

#[test]
fn live_request_roundtrip_preserves_id_kind_fields_and_exact_context() {
    let generation: Generation =
        serde_json::from_str("\"4e7ae4be-ccf7-4014-9fce-ce6b1a2cb8ba\"").unwrap();
    let payload = serde_json::json!({
        "threadId":"thread", "turnId":"turn", "itemId":"item", "startedAtMs":1,
        "command":"true", "cwd":"/synthetic", "commandActions":[{"type":"unknown","nested":{"flag":true}}],
        "availableDecisions":["accept","decline"], "reason":"synthetic"
    });
    for request_id in [RequestId::Integer(7), RequestId::String("7".into())] {
        let request =
            ServerRequest::CommandApproval(serde_json::from_value(payload.clone()).unwrap());
        let token = ServerRequestToken {
            generation,
            request_id,
            thread_id: "thread".into(),
            turn_id: "turn".into(),
            item_id: "item".into(),
            ordinal: 17,
        };
        let pending = PendingRequest {
            conversation_id: "conversation".into(),
            token: token.clone(),
            request: Arc::new(request),
            responding: true,
        };
        let expected = serde_json::to_value(pending.request.as_ref()).unwrap();
        let encoded = wire::encode_request(pending).unwrap();
        let decoded = wire::request(encoded.clone()).unwrap();
        assert_eq!(decoded.token, token);
        assert!(decoded.responding);
        assert_eq!(
            serde_json::to_value(decoded.request.as_ref()).unwrap(),
            expected
        );
        let mut wrong = encoded;
        let mut changed = wrong.token.into_option().unwrap();
        changed.turn_id = "other-turn".into();
        wrong.token = Some(changed).into();
        assert!(wire::request(wrong).is_err());
    }
}
