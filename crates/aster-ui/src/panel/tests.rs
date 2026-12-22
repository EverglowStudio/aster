use super::*;
use aster_client::execution::{ExecutionObservation, ExecutionState, PendingRequest};
use aster_codex_protocol::{
    Generation, RequestContext, RequestId, ServerRequest, UserInputRequest,
};
use rust_state::{Admission, Effect, Store};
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
    let mut panel = Store::new(Panel::new(snapshot(), false));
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
fn late_lookup_cannot_clear_a_different_unconfirmed_command() {
    let mut panel = Store::new(Panel::new(snapshot(), true));
    let first = panel.send(Intent::Notice(Some("first".into())));
    assert!(!first.view.can_prepare());
    let lookup = panel.send(Intent::Begin {
        id: "lookup".into(),
        access: Access::Query("first".into()),
    });
    assert_eq!(lookup.step.facts, [Fact::Admitted]);
    let second = panel.send(Intent::Notice(Some("second".into())));
    assert!(second.view.busy);
    let state = panel
        .send(Intent::Finished {
            id: "lookup".into(),
            result: Ok(true),
        })
        .view;
    assert_eq!(state.unconfirmed.as_deref(), Some("second"));
    assert!(!state.can_prepare());
    assert!(
        state
            .receipt_action(&receipt(CommandStatus::OutcomeUnknown))
            .is_none()
    );
    assert!(panel.send(Intent::Close).view.closed);
    assert!(panel.pending().is_empty());
}

fn receipt(status: CommandStatus) -> CommandReceipt {
    CommandReceipt {
        command_id: "command".into(),
        digest: vec![1; 32],
        conversation_id: Some("chat".into()),
        accepted_sequence: 1,
        revision: 2,
        status,
        failure: None,
        generation: Some(Generation(uuid::Uuid::from_u128(1))),
        thread_id: Some("thread".into()),
        turn_id: Some("turn".into()),
        publication_pending: true,
    }
}

#[test]
fn receipt_navigation_supersedes_background_reads_and_preserves_both_cursors() {
    fn read(step: &Step<Position, Fact>, after: (u64, u64)) -> TaskId {
        let Some(Effect::Run { id, work }) = step.effects.last() else {
            panic!("expected a receipt read after {after:?}");
        };
        assert_eq!((work.outbox, work.owner), after);
        *id
    }

    let mut runtime = snapshot();
    runtime.route = None;
    let mut panel = Store::new(Panel::new(runtime.clone(), true));
    let mut wake = || {
        runtime.sequence += 1;
        Intent::Observe(Arc::new(runtime.clone()))
    };
    let pages = |after: (u64, u64), outbox, owner| {
        let mut row = receipt(CommandStatus::Completed);
        row.accepted_sequence = owner;
        (
            Position {
                outbox: after.0,
                owner: after.1,
            },
            Ok((
                Arc::new(OutboxPage {
                    entries: vec![], // A target-filtered page still advances the storage cursor.
                    through: outbox,
                    has_more: true,
                }),
                Arc::new(CommandPage {
                    entries: vec![row],
                    through: owner,
                    has_more: true,
                }),
            )),
        )
    };

    assert!(panel.send(Intent::Refresh).view.refreshing);
    let first = panel.send(wake());
    assert!(first.view.refreshing);
    let shown = panel.receive(read(&first.step, (0, 0)), pages((0, 0), 64, 17));
    assert!(!shown.view.refreshing && shown.view.outbox.has_more && shown.view.owner.has_more);

    // The host can tap Next on the displayed page after a wake starts another read.
    let background = read(&panel.send(wake()).step, (0, 0));
    let next = panel.send(Intent::NextOutbox);
    let pending = read(&next.step, (64, 0));
    assert!(next.view.refreshing);
    assert!(panel.send(Intent::NextOutbox).step.effects.is_empty());
    let old = panel.receive(background, pages((0, 0), 64, 17));
    assert_eq!(old.step.admission, Admission::Stale);
    assert!(old.view.refreshing);

    let updated = panel.send(wake());
    assert!(updated.view.refreshing);
    assert!(panel.send(Intent::NextOwner).step.effects.is_empty());
    let stale = panel.receive(pending, pages((64, 0), 128, 17));
    assert_eq!(stale.step.admission, Admission::Stale);
    let shown = panel.receive(read(&updated.step, (64, 0)), pages((64, 0), 128, 17));
    assert!(!shown.view.refreshing);
    assert_eq!(shown.view.outbox.through, 128);

    let _ = read(&panel.send(wake()).step, (64, 0));
    let owner = panel.send(Intent::NextOwner);
    assert!(owner.view.refreshing);
    let id = read(&owner.step, (64, 17));
    for wrong in [(64, 0), (0, 17)] {
        let rejected = panel.receive(id, pages(wrong, 128, 34));
        assert_eq!(rejected.step.admission, Admission::InvalidReply);
        assert!(panel.pending().contains(&id));
        assert_eq!(rejected.view.owner.through, 17);
    }
    let shown = panel.receive(id, pages((64, 17), 128, 34));
    assert_eq!(shown.view.owner.through, 34);
    let _ = read(&panel.send(wake()).step, (64, 17));
    let next = read(&panel.send(Intent::NextOutbox).step, (128, 17));
    let refresh = panel.send(Intent::Refresh);
    assert!(refresh.view.refreshing);
    assert!(panel.send(Intent::NextOutbox).step.effects.is_empty());
    let stale = panel.receive(next, pages((128, 17), 192, 34));
    assert_eq!(stale.step.admission, Admission::Stale);
    let reset = panel.receive(read(&refresh.step, (0, 0)), pages((0, 0), 64, 17));
    assert!(!reset.view.refreshing && panel.pending().is_empty());

    let background = panel.send(wake());
    assert!(!background.view.refreshing);
    runtime.failure = Some(UiError::closed());
    let mut obsolete = runtime.clone();
    obsolete.failure = None;
    obsolete.sequence -= 1;
    let lost = panel.send(Intent::Observe(Arc::new(runtime)));
    assert!(!lost.view.available() && panel.pending().is_empty());
    let restored = panel.send(Intent::Observe(Arc::new(obsolete)));
    assert!(!restored.view.available());
    let denied = panel.send(Intent::Begin {
        id: "late-action".into(),
        access: Access::Create {
            node: "node".into(),
            valid_title: true,
        },
    });
    assert!(denied.step.facts.is_empty() && !denied.view.busy);
    let stale = panel.receive(read(&background.step, (0, 0)), pages((0, 0), 64, 17));
    assert_eq!(stale.step.admission, Admission::Stale);
}

#[test]
fn only_a_complete_running_identity_can_produce_a_control() {
    let mut receipt = receipt(CommandStatus::Running);
    assert_eq!(control_target(&receipt).unwrap().turn_id, "turn");
    receipt.generation = None;
    assert!(control_target(&receipt).is_none());
    receipt.generation = Some(Generation(uuid::Uuid::from_u128(1)));
    receipt.status = CommandStatus::OutcomeUnknown;
    assert!(control_target(&receipt).is_none());
}

#[test]
fn a_pending_response_can_only_refresh_even_when_another_turn_is_unknown() {
    let mut daemon = snapshot();
    daemon.route = None;
    let mut panel = Panel::new(daemon, true);
    let waiting = receipt(CommandStatus::AwaitingResolution);
    let mut unknown = receipt(CommandStatus::OutcomeUnknown);
    unknown.command_id = "other".into();
    let pending = panel.state.receipt_action(&waiting).unwrap();
    let reconcile = panel.state.receipt_action(&unknown).unwrap();
    assert!(matches!(pending, ReceiptAction::RefreshFacts { .. }));
    assert!(matches!(reconcile, ReceiptAction::ReconcileOriginal { .. }));
    Arc::make_mut(&mut panel.state.owner).entries = vec![waiting.clone(), unknown.clone()];
    assert!(panel.allows(&Access::Receipt(pending.clone())));
    assert!(panel.allows(&Access::Receipt(reconcile.clone())));
    let mut forged = waiting;
    forged.status = CommandStatus::OutcomeUnknown;
    assert!(!panel.allows(&Access::Receipt(
        panel.state.receipt_action(&forged).unwrap()
    )));
    panel.state.selected = Some("different".into());
    assert!(panel.state.receipt_action(&unknown).is_none());
    assert!(!panel.allows(&Access::Receipt(pending)));
    assert!(!panel.allows(&Access::Receipt(reconcile)));
    panel.state.selected = None;
    unknown.conversation_id = None;
    assert!(matches!(
        panel.state.receipt_action(&unknown),
        Some(ReceiptAction::RefreshFacts { .. })
    ));
    assert!(
        panel
            .state
            .receipt_action(&receipt(CommandStatus::Completed))
            .is_none()
    );
}

#[test]
fn routed_panels_keep_offline_admission_but_never_reconcile_a_thread() {
    let mut routed = snapshot();
    routed.route.as_mut().unwrap().phase = RoutePhase::Reconnecting;
    let mut panel = Panel::new(routed, false);
    assert!(panel.state.check_binding("node").is_ok());
    assert_eq!(
        panel.state.check_binding("different").unwrap_err().code,
        "PermissionDenied"
    );
    assert!(panel.state.can_prepare());
    let unknown = receipt(CommandStatus::OutcomeUnknown);
    let refresh = panel.state.receipt_action(&unknown).unwrap();
    assert!(matches!(refresh, ReceiptAction::RefreshFacts { .. }));
    Arc::make_mut(&mut panel.state.outbox)
        .entries
        .push(OutboxEntry {
            command_id: unknown.command_id.clone(),
            target: panel.state.runtime.target.clone(),
            digest: Some(unknown.digest.clone()),
            conversation_id: unknown.conversation_id.clone(),
            sequence: 1,
            revision: 1,
            delivery: DeliveryState::Attempted,
            payload: PayloadAvailability::Released,
            withdraw_requested: false,
            owner: Some(unknown),
            relay: None,
            withdrawal: None,
            error: None,
        });
    assert!(
        !panel.allows(&Access::Receipt(ReceiptAction::ReconcileOriginal {
            command_id: "command".into(),
            digest: vec![1; 32],
            conversation_id: "chat".into(),
        }))
    );
    let mut store = Store::new(panel);
    let check = Intent::Begin {
        id: "refresh".into(),
        access: Access::Receipt(refresh),
    };
    assert_eq!(store.send(check.clone()).step.facts, [Fact::Admitted]);
    let busy = store.send(check.clone());
    assert!(busy.step.facts.is_empty() && !busy.view.can_submit());
    assert!(busy.view.check_binding("node").is_ok());
    let mut failed = snapshot();
    failed.failure = Some(UiError::new("Unavailable", "worker stopped"));
    let lost = store.send(Intent::Observe(Arc::new(failed))).view;
    assert_eq!(lost.check_binding("node").unwrap_err().code, "Unavailable");
    assert!(
        lost.receipt_action(&receipt(CommandStatus::OutcomeUnknown))
            .is_none()
    );
    assert!(store.send(check).step.facts.is_empty());
    let closed = store.send(Intent::Close).view;
    assert!(closed.check_binding("node").is_err());
}

#[test]
fn two_cursors_replay_interrupted_reads_as_one_terminal_panel() {
    use rust_state::Recorder;
    use std::num::NonZeroUsize;
    let mut tape = Recorder::new(Panel::new(snapshot(), true), NonZeroUsize::new(12).unwrap());
    let first = tape.send(Intent::Refresh);
    let [Effect::Run { id, work }] = first.step.effects.as_slice() else {
        panic!("missing initial receipt read")
    };
    assert_eq!((work.outbox, work.owner), (0, 0));
    let interrupted = UiError::new("Unavailable", "interrupted");
    let failure = tape.receive(*id, (Position::default(), Err(interrupted.clone())));
    assert_eq!(failure.view.error, Some(interrupted));
    assert!(!failure.view.refreshing);
    let next = tape.send(Intent::Refresh);
    assert!(next.view.refreshing);
    let [Effect::Run { id, .. }] = next.step.effects.as_slice() else {
        panic!("missing refresh")
    };
    let closed = tape.send(Intent::Close);
    assert_eq!(closed.step.effects, [Effect::Cancel { id: *id }]);
    assert!(closed.view.closed);
    assert!(!closed.view.can_submit());
    assert_eq!(
        tape.receive(*id, (Position::default(), Err(UiError::closed())))
            .step
            .admission,
        Admission::Stale
    );
    let finished = tape.finish().replay().unwrap();
    assert!(finished.state.closed && finished.reading.is_none());
}

#[test]
fn restarted_daemon_revokes_old_authority_even_if_loss_was_coalesced() {
    use crate::daemon_commands::ObservationCursor;
    use aster_client::durable::DurableSnapshot;
    let original = snapshot();
    let token = original.current_live().unwrap().observation.requests[0]
        .token
        .clone();
    let frame = |sequence, live: bool| DurableSnapshot {
        target: original.target.clone(),
        sequence,
        live: live.then(|| original.current_live().unwrap().observation.clone()),
        failure: None,
        observation_error: None,
        closed: false,
    };
    let mut cursor = ObservationCursor::default();
    let old = cursor.reopen();
    let authorized = cursor.accept(old, frame(900, true)).unwrap();
    let mut panel = Store::new(Panel::new(authorized.clone(), true));
    assert!(panel.state().state.can_answer("conversation", &token));
    let current = cursor.reopen();
    let revoked = cursor.accept(current, frame(1, false)).unwrap();
    assert!(revoked.sequence > authorized.sequence);
    assert!(revoked.route.is_none());
    let revoked = panel.send(Intent::Observe(Arc::new(revoked)));
    assert!(!revoked.view.can_answer("conversation", &token));
    assert!(cursor.accept(old, frame(901, true)).is_none());
    assert!(cursor.accept(current, frame(0, true)).is_none());
    let late = panel.send(Intent::Observe(Arc::new(authorized)));
    assert!(!late.view.can_answer("conversation", &token));
    let restored = cursor.accept(current, frame(2, true)).unwrap();
    let restored = panel.send(Intent::Observe(Arc::new(restored)));
    assert!(restored.view.can_answer("conversation", &token));
}

#[test]
fn two_readers_project_once_and_complete_the_replacement_receipt_read() {
    let shown = crate::pages::contract::two_readers(
        Panel::new(snapshot(), true),
        Intent::NextOutbox,
        Intent::Refresh,
        |position| {
            assert_eq!(position, Position::default());
            (
                position,
                Ok((
                    Arc::new(OutboxPage {
                        entries: vec![],
                        through: 3,
                        has_more: true,
                    }),
                    Arc::new(CommandPage {
                        entries: vec![],
                        through: 4,
                        has_more: true,
                    }),
                )),
            )
        },
        |v| v.refreshing,
        UiMetric::ReceiptPage,
    );
    assert_eq!((shown.outbox.through, shown.owner.through), (3, 4));
    assert!(shown.error.is_none() && !shown.busy);
}

#[test]
fn background_read_delivers_its_fact_even_when_both_pages_are_identical() {
    use futures::{FutureExt, StreamExt};
    let metrics = UiMetrics::new();
    metrics.set_enabled(true);
    let pages = Pages::new(Panel::new(snapshot(), true), metrics.clone());
    let mut reads = pages.reads();
    let mut next = snapshot();
    next.sequence += 1;
    pages.send(Intent::Observe(Arc::new(next)));
    let (id, position) = reads.borrow_and_update().clone().unwrap();
    let mut values = pages.states(|v| v.closed);
    let before = values.next().now_or_never().unwrap().unwrap();
    assert!(!before.refreshing);
    pages.receive(
        id,
        (position, Ok((before.outbox.clone(), before.owner.clone()))),
    );
    assert!(values.next().now_or_never().is_none());
    assert_eq!(metrics.drain().events, [UiMetric::ReceiptPage]);
    assert!(!pages.active(id));
}
