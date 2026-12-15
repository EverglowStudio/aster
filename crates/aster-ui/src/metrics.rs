use rust_state::{Batch, Metrics};
use std::{
    num::NonZeroUsize,
    sync::{Arc, Mutex},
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
pub struct UiMetrics(Arc<Mutex<Metrics<UiMetric>>>);

impl UiMetrics {
    pub(crate) fn new() -> Self {
        Self(Arc::new(Mutex::new(Metrics::new(
            NonZeroUsize::new(64).unwrap(),
        ))))
    }

    pub fn set_enabled(&self, enabled: bool) {
        self.0.lock().unwrap().set_enabled(enabled);
    }

    pub fn drain(&self) -> Batch<UiMetric> {
        self.0.lock().unwrap().drain()
    }

    pub(crate) fn record(&self, events: Vec<UiMetric>) {
        if !events.is_empty() {
            self.0.lock().unwrap().extend(events);
        }
    }
}
