use super::*;
use crate::{UiMetric, UiMetrics};
use rust_state::{Context, Feature, Input, Step, Store};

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
    type Reply = ();
    type Work = ();
    type Fact = Fact;
    type View = CommandViewState;
    type Metric = UiMetric;

    fn view(&self) -> Self::View {
        self.0.clone()
    }

    fn reduce(&mut self, input: &Input<Event, ()>, cx: &mut Context<(), Fact>) {
        let state = &mut self.0;
        let Input::Send(event) = input else { return };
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

    fn metrics(&self, _: &Input<Event, ()>, step: &Step<(), Fact>) -> Vec<UiMetric> {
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

/// The watch write lock serializes RPC completions and observation events.
#[derive(Clone)]
pub(super) struct Publication {
    state: watch::Sender<Store<Receipt>>,
    metrics: UiMetrics,
}

impl Publication {
    pub(super) fn new(state: CommandViewState, metrics: UiMetrics) -> Self {
        Self {
            state: watch::channel(Store::new(Receipt(state))).0,
            metrics,
        }
    }
    pub(super) fn current(&self) -> CommandViewState {
        self.state.borrow().state().view()
    }
    pub(super) fn states(&self) -> BoxStream<'static, CommandViewState> {
        let mut state = self.state.subscribe();
        Box::pin(async_stream::stream! {
            loop {
                let value = state.borrow_and_update().state().view();
                let closed = value.closed;
                yield value;
                if closed || state.changed().await.is_err() { break; }
            }
        })
    }
    pub(super) fn send(&self, event: Event) -> Result<()> {
        let mut result = Ok(());
        self.state.send_if_modified(|store| {
            let sequence = store.state().0.sequence;
            let tx = store.send(event);
            self.metrics.record(tx.metrics);
            result = match tx.step.facts.first() {
                Some(Fact::WrongOwner) => Err(UiError::new(
                    "Conflict",
                    "execution receipt identity mismatch",
                )),
                Some(Fact::WrongRelay) => {
                    Err(UiError::new("Conflict", "relay receipt identity mismatch"))
                }
                _ => Ok(()),
            };
            tx.view.sequence != sequence
        });
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_state::TestStore;
    use std::num::NonZeroUsize;
    use weft_core::relay::RelayTarget;

    #[test]
    fn unknown_is_read_only_until_a_matching_fact_arrives_and_replay_only_projects() {
        let initial = CommandViewState {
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
        };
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
                    *e.view = e.state.0.clone();
                });
                let error = UiError::unknown("synthetic response lost");
                s.send(Event::Failed(error.clone()), |e| {
                    e.state.0.sequence = 3;
                    e.state.0.phase = DeliveryPhase::OutcomeUnknown;
                    e.state.0.error = Some(error);
                    *e.view = e.state.0.clone();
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
                    *e.view = e.state.0.clone();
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
                    *e.view = e.state.0.clone();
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
}
