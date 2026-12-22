//! The owner serializes a commit and its publication. Subscribers only retain
//! the latest projection. Facts and effects are delivered even on unchanged views.
use crate::{UiMetric, UiMetrics};
use futures::stream::BoxStream;
use rust_state::{DispatchBatch, Feature, Hub, Input};
use tokio::sync::watch;

pub(crate) struct Writer<S: Feature> {
    pub hub: Hub<S>,
    values: watch::Sender<S::View>,
    metrics: UiMetrics,
}

impl<S: Feature<Metric = UiMetric, View: Clone + PartialEq>> Writer<S> {
    pub fn new(initial: S, metrics: UiMetrics) -> (Self, watch::Receiver<S::View>) {
        let hub = Hub::new(initial);
        let (values, reader) = watch::channel(hub.view().clone());
        (
            Self {
                hub,
                values,
                metrics,
            },
            reader,
        )
    }

    pub fn apply(&mut self, input: Input<S::Intent, S::Reply>) -> DispatchBatch<S> {
        let batch = self.metrics.apply(&mut self.hub, input);
        if batch.changed {
            self.values.send_replace(batch.view.clone());
        }
        batch
    }
}

pub(crate) fn states<V: Clone + Send + Sync + 'static>(
    mut values: watch::Receiver<V>,
    closed: fn(&V) -> bool,
) -> BoxStream<'static, V> {
    Box::pin(async_stream::stream! {
        loop {
            let value = values.borrow_and_update().clone();
            let end = closed(&value);
            yield value;
            if end || values.changed().await.is_err() { break; }
        }
    })
}
