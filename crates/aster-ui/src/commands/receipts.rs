use super::*;
use crate::writer::{Writer, states};
use crate::{UiMetric, UiMetrics};
use rust_state::{Context, Feature, Input, Step, TaskId};
use std::convert::Infallible;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Event {
    Submitting,
    Withdrawing,
    Failed(UiError),
    Owner(Box<CommandReceipt>, Option<WithdrawalState>),
    Relay(Box<RelayReceipt>),
    Observation(Option<UiError>),
    Closed(Option<UiError>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fact {
    Owner,
    Relay,
    Unknown,
    WrongOwner,
    WrongRelay,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Receipt(CommandViewState);

impl Feature for Receipt {
    const SCHEMA: &'static str = "aster/command-receipt/v1";
    type Intent = Event;
    type Reply = Infallible;
    type Work = Infallible;
    type ExpectedReply = Infallible;

    fn expected(work: &Infallible) -> Infallible {
        match *work {}
    }
    fn accepts(&self, _: TaskId, expected: &Infallible, _: &Infallible) -> bool {
        match *expected {}
    }

    type Fact = Fact;
    type View = CommandViewState;
    type Metric = UiMetric;

    fn view(&self) -> Self::View {
        self.0.clone()
    }

    fn reduce(&mut self, input: &Input<Event, Infallible>, cx: &mut Context<Infallible, Fact>) {
        let state = &mut self.0;
        let event = match input {
            Input::Send(event) => event,
            Input::Receive { reply, .. } => match *reply {},
        };
        if state.closed {
            return;
        }
        match event {
            Event::Submitting => {
                if state.owner.is_some() || state.relay.is_some() {
                    return;
                }
                state.phase = DeliveryPhase::Submitting;
                state.error = None;
            }
            Event::Withdrawing => {
                if state.withdrawal == WithdrawalState::NotRequested {
                    state.withdrawal = WithdrawalState::AwaitingOwner;
                }
                state.error = None;
            }
            Event::Failed(error) => {
                // A late transport error cannot invalidate a confirmed owner receipt.
                if error.code == "OutcomeUnknown" {
                    if state.owner.is_none() {
                        state.phase = DeliveryPhase::OutcomeUnknown;
                    }
                    cx.fact(Fact::Unknown);
                } else if state.owner.is_none() {
                    state.phase = DeliveryPhase::Failed;
                }
                state.error = Some(error.clone());
            }
            Event::Owner(receipt, withdrawal) => {
                if receipt.command_id != state.command_id
                    || receipt.digest != state.digest
                    || receipt
                        .conversation_id
                        .as_ref()
                        .is_some_and(|v| v != &state.conversation_id)
                {
                    cx.fact(Fact::WrongOwner);
                    return;
                }
                if let Some(value) = withdrawal
                    && state.withdrawal != WithdrawalState::Withdrawn
                {
                    state.withdrawal = *value;
                }
                if state
                    .owner
                    .as_ref()
                    .is_none_or(|old| old.revision < receipt.revision)
                {
                    if receipt.status == CommandStatus::Withdrawn {
                        state.withdrawal = WithdrawalState::Withdrawn;
                    }
                    state.owner = Some((**receipt).clone());
                    state.phase = DeliveryPhase::OwnerObserved;
                    state.error = None;
                    cx.fact(Fact::Owner);
                } else if withdrawal.is_none() {
                    return;
                }
            }
            Event::Relay(receipt) => {
                if receipt.command.command_id != state.command_id
                    || receipt.command.digest != state.digest
                    || receipt.command.target != state.target
                {
                    cx.fact(Fact::WrongRelay);
                    return;
                }
                if state.relay.as_ref().is_some_and(|old| {
                    old.revision > receipt.revision
                        || (old.revision == receipt.revision
                            && old.acknowledged_revision >= receipt.acknowledged_revision
                            && state.phase != DeliveryPhase::OutcomeUnknown
                            && state.phase != DeliveryPhase::Failed)
                }) {
                    return;
                }
                state.relay = Some((**receipt).clone());
                if state.owner.is_none() {
                    state.phase = DeliveryPhase::RelayAccepted;
                }
                cx.fact(Fact::Relay);
            }
            Event::Observation(error) => {
                if &state.observation_error == error {
                    return;
                }
                state.observation_error = error.clone();
            }
            Event::Closed(error) => {
                if error.is_some() {
                    state.observation_error = error.clone();
                }
                state.closed = true;
            }
        }
        state.sequence = state.sequence.saturating_add(1);
    }

    fn metrics(
        &self,
        _: &Input<Event, Infallible>,
        step: &Step<Infallible, Fact>,
    ) -> Vec<UiMetric> {
        step.facts
            .iter()
            .filter_map(|fact| match fact {
                Fact::Owner => Some(UiMetric::OwnerReceipt),
                Fact::Relay => Some(UiMetric::RelayReceipt),
                Fact::Unknown => Some(UiMetric::OutcomeUnknown),
                Fact::WrongOwner | Fact::WrongRelay => None,
            })
            .collect()
    }
}

/// RPC completions and observation events share one writer. Observing a
/// command never retains the writer or its task state.
#[derive(Clone)]
pub(super) struct Publication {
    writer: Arc<Mutex<Writer<Receipt>>>,
    state: watch::Receiver<CommandViewState>,
}

impl Publication {
    pub(super) fn new(state: CommandViewState, metrics: UiMetrics) -> Self {
        let (writer, state) = Writer::new(Receipt(state), metrics);
        Self {
            writer: Arc::new(Mutex::new(writer)),
            state,
        }
    }
    pub(super) fn current(&self) -> CommandViewState {
        self.state.borrow().clone()
    }
    pub(super) fn states(&self) -> BoxStream<'static, CommandViewState> {
        states(self.state.clone(), |view| view.closed)
    }
    pub(super) fn send(&self, event: Event) -> Result<()> {
        let batch = self.writer.lock().unwrap().apply(Input::Send(event));
        match batch.step.facts.first() {
            Some(Fact::WrongOwner) => Err(UiError::new(
                "Conflict",
                "execution receipt identity mismatch",
            )),
            Some(Fact::WrongRelay) => {
                Err(UiError::new("Conflict", "relay receipt identity mismatch"))
            }
            _ => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_state::TestStore;
    use std::num::NonZeroUsize;
    use weft_core::relay::RelayTarget;

    fn initial() -> CommandViewState {
        CommandViewState {
            sequence: 1,
            command_id: "synthetic".into(),
            target: RelayTarget {
                app_id: "aster".into(),
                workspace_id: "workspace".into(),
                node_id: "node".into(),
            },
            digest: vec![1; 32],
            conversation_id: "conversation".into(),
            phase: DeliveryPhase::Prepared,
            owner: None,
            relay: None,
            withdrawal: WithdrawalState::NotRequested,
            error: None,
            observation_error: None,
            closed: false,
        }
    }

    #[test]
    fn unknown_is_read_only_until_a_matching_fact_arrives_and_replay_only_projects() {
        let initial = initial();
        let receipt = CommandReceipt {
            command_id: initial.command_id.clone(),
            digest: initial.digest.clone(),
            conversation_id: Some(initial.conversation_id.clone()),
            accepted_sequence: 1,
            revision: 3,
            status: CommandStatus::Completed,
            failure: None,
            thread_id: None,
            turn_id: None,
            generation: None,
            publication_pending: false,
        };
        let owner = Event::Owner(Box::new(receipt.clone()), None);
        let tape = TestStore::record(
            Receipt(initial.clone()),
            initial,
            NonZeroUsize::new(12).unwrap(),
            |s| {
                s.send(Event::Submitting, |e| {
                    e.state.0.sequence = 2;
                    e.state.0.phase = DeliveryPhase::Submitting;
                    e.view.sequence = 2;
                    e.view.phase = DeliveryPhase::Submitting;
                });
                let error = UiError::unknown("synthetic response lost");
                s.send(Event::Failed(error.clone()), |e| {
                    e.state.0.sequence = 3;
                    e.state.0.phase = DeliveryPhase::OutcomeUnknown;
                    e.state.0.error = Some(error.clone());
                    e.view.sequence = 3;
                    e.view.phase = DeliveryPhase::OutcomeUnknown;
                    e.view.error = Some(error);
                    e.fact(Fact::Unknown);
                    e.metric(UiMetric::OutcomeUnknown);
                });
                s.send(Event::Observation(None), |_| {});
                let mut foreign = receipt.clone();
                foreign.digest[0] = 2;
                s.send(Event::Owner(Box::new(foreign), None), |e| {
                    e.fact(Fact::WrongOwner)
                });
                s.send(owner.clone(), |e| {
                    e.state.0.sequence = 4;
                    e.state.0.owner = Some(receipt.clone());
                    e.state.0.phase = DeliveryPhase::OwnerObserved;
                    e.state.0.error = None;
                    e.view.sequence = 4;
                    e.view.owner = Some(receipt.clone());
                    e.view.phase = DeliveryPhase::OwnerObserved;
                    e.view.error = None;
                    e.fact(Fact::Owner);
                    e.metric(UiMetric::OwnerReceipt);
                });
                s.send(owner.clone(), |_| {});
                let mut stale = receipt.clone();
                stale.revision -= 1;
                stale.status = CommandStatus::Running;
                s.send(Event::Owner(Box::new(stale), None), |_| {});
                s.send(Event::Closed(None), |e| {
                    e.state.0.sequence = 5;
                    e.state.0.closed = true;
                    e.view.sequence = 5;
                    e.view.closed = true;
                });
                s.send(owner.clone(), |_| {});
            },
        );
        tape.verify().unwrap();
        assert_eq!(tape.replay().unwrap().0.owner, Some(receipt));
        assert_eq!(
            tape.metrics().map(|(_, m)| *m).collect::<Vec<_>>(),
            [UiMetric::OutcomeUnknown, UiMetric::OwnerReceipt]
        );
    }

    #[test]
    fn foreign_relay_is_a_call_error_without_a_snapshot_or_delivery_metric() {
        use futures::FutureExt;
        use weft_core::relay::RelayCommand;
        let initial = initial();
        let metrics = UiMetrics::new();
        metrics.set_enabled(true);
        let publication = Publication::new(initial.clone(), metrics.clone());
        let mut states = publication.states();
        assert_eq!(states.next().now_or_never(), Some(Some(initial.clone())));
        let mut relay = RelayReceipt {
            command: RelayCommand {
                command_id: initial.command_id,
                target: initial.target,
                digest: initial.digest,
            },
            sequence: 1,
            revision: 1,
            withdrawn: false,
            acknowledged_revision: 1,
        };
        relay.command.target.node_id = "wrong".into();
        let send = |value| publication.send(Event::Relay(Box::new(value)));
        assert_eq!(send(relay.clone()).unwrap_err().code, "Conflict");
        assert!(states.next().now_or_never().is_none());
        assert!(metrics.drain().events.is_empty());
        relay.command.target.node_id = "node".into();
        send(relay.clone()).unwrap();
        let accepted = states.next().now_or_never().unwrap().unwrap();
        assert_eq!(accepted.sequence, 2);
        assert_eq!(accepted.phase, DeliveryPhase::RelayAccepted);
        assert_eq!(accepted.relay.as_ref(), Some(&relay));
        assert!(accepted.owner.is_none());
        publication.send(Event::Closed(None)).unwrap();
        relay.revision += 1;
        send(relay).unwrap();
        let closed = states.next().now_or_never().unwrap().unwrap();
        assert!(closed.closed && closed.sequence == 3);
        assert_eq!(closed.relay, accepted.relay);
        assert_eq!(states.next().now_or_never(), Some(None));
        assert_eq!(metrics.drain().events, [UiMetric::RelayReceipt]);
    }
}
