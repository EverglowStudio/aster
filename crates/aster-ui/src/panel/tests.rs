use super::*;
use aster_client::execution::{ExecutionObservation, ExecutionState, PendingRequest};
use aster_codex_protocol::{
    Generation, RequestContext, RequestId, ServerRequest, UserInputRequest,
};
use rust_state::Store;
use weft_core::{
    peer::{RouteKind, RoutePhase, RouteStatus},
    relay::RelayTarget,
};

fn snapshot() -> RuntimeSnapshot {
    let generation = Generation(uuid::Uuid::from_u128(1));
    let context = RequestContext {
        thread_id: "thread".into(),
        turn_id: "turn".into(),
        item_id: "question".into(),
    };
    let token = ServerRequestToken {
        generation,
        request_id: RequestId::Integer(7),
        ordinal: 3,
        thread_id: context.thread_id.clone(),
        turn_id: context.turn_id.clone(),
        item_id: context.item_id.clone(),
    };
    RuntimeSnapshot {
        sequence: 1,
        route: Some(RouteStatus {
            phase: RoutePhase::Connected,
            generation: 4,
            target_node_id: "node".into(),
            route: Some(RouteKind::Cloud),
            connected_node_id: Some("relay".into()),
            service_generation: Some("service".into()),
            last_error: None,
            candidates: 1,
            attempt_in_flight: false,
        }),
        target: RelayTarget {
            app_id: "aster".into(),
            workspace_id: "test".into(),
            node_id: "node".into(),
        },
        live: Some(RuntimeLive {
            route_generation: 4,
            observation: ExecutionObservation {
                incarnation_revision: 1,
                generation,
                state: ExecutionState {
                    revision: 1,
                    closed: false,
                    failure: None,
                },
                requests: vec![PendingRequest {
                    conversation_id: "conversation".into(),
                    token,
                    request: Arc::new(ServerRequest::UserInput(UserInputRequest {
                        context,
                        questions: vec![],
                        auto_resolution_ms: None,
                    })),
                    responding: false,
                }],
            },
        }),
        observation_error: None,
        failure: None,
        closed: false,
    }
}

#[test]
fn the_full_live_token_and_the_current_verified_route_are_both_required() {
    let mut snapshot = snapshot();
    let live = snapshot.current_live().unwrap();
    let original = live.observation.requests[0].token.clone();
    assert!(live.can_answer("conversation", &original));
    assert!(!live.can_answer("other", &original));
    for change in [
        (|v: &mut ServerRequestToken| v.request_id = RequestId::String("7".into()))
            as fn(&mut ServerRequestToken),
        |v| v.generation = Generation(uuid::Uuid::nil()),
        |v| v.ordinal += 1,
        |v| v.thread_id.push('2'),
        |v| v.turn_id.push('2'),
        |v| v.item_id.push('2'),
    ] {
        let mut old = original.clone();
        change(&mut old);
        assert!(!live.can_answer("conversation", &old));
    }
    for retire in [
        (|v: &mut RuntimeSnapshot| v.route.as_mut().unwrap().generation += 1)
            as fn(&mut RuntimeSnapshot),
        |v| v.route.as_mut().unwrap().route = None,
        |v| v.route.as_mut().unwrap().phase = RoutePhase::Reconnecting,
        |v| v.route.as_mut().unwrap().target_node_id = "other".into(),
        |v| v.observation_error = Some(UiError::closed()),
        |v| v.live.as_mut().unwrap().observation.state.closed = true,
        |v| {
            v.live.as_mut().unwrap().observation.state.failure =
                Some(weft_core::ConnectError::unavailable("test"))
        },
        |v| v.failure = Some(UiError::closed()),
        |v| v.closed = true,
    ] {
        let mut old = snapshot.clone();
        retire(&mut old);
        assert!(old.current_live().is_none());
    }
    snapshot.route = None;
    snapshot.live.as_mut().unwrap().route_generation = 0;
    assert!(
        snapshot
            .current_live()
            .unwrap()
            .can_answer("conversation", &original)
    );
    snapshot.live.as_mut().unwrap().observation.requests[0].responding = true;
    assert!(
        !snapshot
            .current_live()
            .unwrap()
            .can_answer("conversation", &original)
    );
}

#[test]
fn uncertain_command_requires_explicit_lookup_and_never_dispatches_a_replacement() {
    let mut panel = Store::new(Panel::new(snapshot()));
    let event = Intent::Begin {
        id: "original".into(),
        access: Access::Create {
            node: "node".into(),
            valid_title: true,
        },
    };
    assert_eq!(
        panel.send(event.clone()).metrics,
        [UiMetric::CommandAdmitted]
    );
    assert!(panel.send(event.clone()).step.facts.is_empty());
    let tx = panel.send(Intent::Finished {
        id: "original".into(),
        result: Err(UiError::unknown("lost acknowledgement")),
    });
    assert!(tx.step.effects.is_empty());
    assert_eq!(tx.metrics, [UiMetric::OutcomeUnknown]);
    assert_eq!(tx.view.unconfirmed.as_deref(), Some("original"));
    assert!(panel.send(event.clone()).step.facts.is_empty());
    assert!(
        panel
            .send(Intent::Begin {
                id: "wrong".into(),
                access: Access::Query("other".into())
            })
            .step
            .facts
            .is_empty()
    );
    let lookup = Intent::Begin {
        id: "query".into(),
        access: Access::Query("original".into()),
    };
    assert_eq!(panel.send(lookup.clone()).step.facts, [Fact::Admitted]);
    let absent = panel.send(Intent::Finished {
        id: "query".into(),
        result: Ok(false),
    });
    assert_eq!(absent.view.unconfirmed.as_deref(), Some("original"));
    assert!(!absent.view.can_prepare());
    assert_eq!(panel.send(lookup).step.facts, [Fact::Admitted]);
    let found = panel.send(Intent::Finished {
        id: "query".into(),
        result: Ok(true),
    });
    assert!(found.view.can_prepare());
    assert!(panel.send(Intent::Close).view.closed);
    assert!(panel.send(event).step.facts.is_empty());
    assert!(panel.pending().is_empty());
}

#[test]
fn only_a_complete_running_identity_can_produce_a_control() {
    let mut receipt = CommandReceipt {
        command_id: "command".into(),
        digest: vec![1; 32],
        conversation_id: Some("chat".into()),
        accepted_sequence: 1,
        revision: 2,
        status: CommandStatus::Running,
        failure: None,
        generation: Some(Generation(uuid::Uuid::from_u128(1))),
        thread_id: Some("thread".into()),
        turn_id: Some("turn".into()),
        publication_pending: true,
    };
    assert_eq!(control_target(&receipt).unwrap().turn_id, "turn");
    receipt.generation = None;
    assert!(control_target(&receipt).is_none());
    receipt.generation = Some(Generation(uuid::Uuid::from_u128(1)));
    receipt.status = CommandStatus::OutcomeUnknown;
    assert!(control_target(&receipt).is_none());
}
