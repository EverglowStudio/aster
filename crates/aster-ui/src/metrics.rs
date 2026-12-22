use rust_state::{
    Batch, Clock, DispatchBatch, Feature, Hub, Input, MetricPermit, MonotonicClock, SharedMetrics,
};

/// No identity, content, free-form error, path or request payload can be attached.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UiMetric {
    ProjectPage,
    SourceRegistered,
    SourceSelected,
    DocumentLink,
    DocumentReconnecting,
    ConversationPage,
    ReceiptPage,
    CommandAdmitted,
    TurnPage,
    TurnReconnecting,
    OwnerReceipt,
    RelayReceipt,
    OutcomeUnknown,
}

/// One consent boundary per view. Only the serial writer records a transition.
#[derive(Clone)]
pub struct UiMetrics {
    events: SharedMetrics<UiMetric>,
    clock: MonotonicClock,
}

impl UiMetrics {
    pub(crate) fn new() -> Self {
        Self {
            events: SharedMetrics::default(),
            clock: MonotonicClock::default(),
        }
    }

    pub fn set_enabled(&self, enabled: bool) {
        self.events.set_enabled(enabled);
    }

    pub fn drain(&self) -> Batch<UiMetric> {
        self.events.drain()
    }

    pub(crate) fn sample(&self) -> (u64, Option<MetricPermit>) {
        (self.clock.now_ms(), self.events.permit())
    }

    pub(crate) fn publish(&self, permit: Option<MetricPermit>, events: &[UiMetric]) {
        if let Some(permit) = permit {
            self.events.commit(permit, events.to_vec());
        }
    }

    pub(crate) fn apply<S: Feature<Metric = UiMetric, View: Clone + PartialEq>>(
        &self,
        hub: &mut Hub<S>,
        input: Input<S::Intent, S::Reply>,
    ) -> DispatchBatch<S> {
        let (now, permit) = self.sample();
        hub.enable_metrics(permit.is_some());
        let mut batch = hub.apply(input, now);
        if let Some(permit) = permit {
            self.events
                .commit(permit, std::mem::take(&mut batch.metrics));
        }
        batch
    }
}
