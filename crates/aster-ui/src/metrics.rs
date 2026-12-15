use rust_state::{Batch, SharedMetrics};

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
pub struct UiMetrics(SharedMetrics<UiMetric>);

impl UiMetrics {
    pub(crate) fn new() -> Self {
        Self(SharedMetrics::default())
    }

    pub fn set_enabled(&self, enabled: bool) {
        self.0.set_enabled(enabled);
    }

    pub fn drain(&self) -> Batch<UiMetric> {
        self.0.drain()
    }

    pub(crate) fn record(&self, events: Vec<UiMetric>) {
        self.0.record_all(events);
    }
}
