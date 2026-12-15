//! A visible page has one replaceable read and zero or more watchers. Newer
//! navigation supersedes an unfinished read. Mutations never enter this slot.
use crate::{UiMetric, UiMetrics};
use futures::stream::BoxStream;
use rust_state::{Admission, Effect, Feature, Input, Store, TaskId};
use tokio::sync::watch;

pub(crate) struct Pages<S: Feature> {
    values: watch::Sender<Store<S>>,
    read: watch::Sender<Option<(TaskId, S::Work)>>,
    metrics: UiMetrics,
}

impl<S> Pages<S>
where
    S: Feature<Metric = UiMetric> + Send + Sync + 'static,
    S::View: Send + 'static,
{
    pub fn new(initial: S, metrics: UiMetrics) -> Self {
        Self {
            values: watch::channel(Store::new(initial)).0,
            read: watch::channel(None).0,
            metrics,
        }
    }

    pub fn current(&self) -> S::View {
        self.values.borrow().state().view()
    }

    pub fn states(&self, closed: fn(&S::View) -> bool) -> BoxStream<'static, S::View> {
        let mut values = self.values.subscribe();
        Box::pin(async_stream::stream! {
            loop {
                let value = values.borrow_and_update().state().view();
                let end = closed(&value);
                yield value;
                if end || values.changed().await.is_err() { break; }
            }
        })
    }

    pub fn reads(&self) -> watch::Receiver<Option<(TaskId, S::Work)>> {
        let mut reads = self.read.subscribe();
        reads.mark_changed();
        reads
    }

    pub fn active(&self, id: TaskId) -> bool {
        self.values.borrow().pending().contains(&id)
    }

    pub fn send(&self, intent: S::Intent) -> Vec<S::Fact> {
        self.apply(Input::Send(intent))
    }

    pub fn receive(&self, id: TaskId, reply: S::Reply) {
        self.apply(Input::Receive { id, reply });
    }

    fn apply(&self, input: Input<S::Intent, S::Reply>) -> Vec<S::Fact> {
        let mut facts = Vec::new();
        self.values.send_if_modified(|store| {
            let tx = store.dispatch(input);
            if tx.step.admission != Admission::Applied {
                return false;
            }
            self.metrics.record(tx.metrics);
            facts = tx.step.facts;
            debug_assert!(store.pending().len() <= 1);
            for effect in tx.step.effects {
                match effect {
                    Effect::Run { id, work } => {
                        self.read.send_replace(Some((id, work)));
                    }
                    Effect::Cancel { .. } => {
                        self.read.send_replace(None);
                    }
                }
            }
            true
        });
        facts
    }
}
