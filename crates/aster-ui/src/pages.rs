//! A visible page has a single replaceable read and independent observers.
//! Durable actions use their own drivers and never enter this coalescing slot.
use crate::{
    UiMetric, UiMetrics,
    writer::{Writer, states},
};
use futures::stream::BoxStream;
use rust_state::{Admission, Effect, Feature, Input, TaskId};
use std::sync::Mutex;
use tokio::sync::watch;

pub(crate) struct Pages<S: Feature> {
    writer: Mutex<Writer<S>>,
    values: watch::Receiver<S::View>,
    read: watch::Sender<Option<(TaskId, S::Work)>>,
}

impl<S> Pages<S>
where
    S: Feature<Metric = UiMetric, View: Clone + PartialEq + Send + Sync + 'static>,
{
    pub fn new(initial: S, metrics: UiMetrics) -> Self {
        let (writer, values) = Writer::new(initial, metrics);
        Self {
            writer: Mutex::new(writer),
            values,
            read: watch::channel(None).0,
        }
    }

    pub fn current(&self) -> S::View {
        self.values.borrow().clone()
    }

    pub fn states(&self, closed: fn(&S::View) -> bool) -> BoxStream<'static, S::View> {
        states(self.values.clone(), closed)
    }

    pub fn reads(&self) -> watch::Receiver<Option<(TaskId, S::Work)>> {
        let mut reads = self.read.subscribe();
        reads.mark_changed();
        reads
    }

    pub fn active(&self, id: TaskId) -> bool {
        self.writer.lock().unwrap().hub.pending().contains(&id)
    }

    pub fn send(&self, intent: S::Intent) -> Vec<S::Fact> {
        self.apply(Input::Send(intent))
    }

    pub fn receive(&self, id: TaskId, reply: S::Reply) {
        self.apply(Input::Receive { id, reply });
    }

    fn apply(&self, input: Input<S::Intent, S::Reply>) -> Vec<S::Fact> {
        let mut writer = self.writer.lock().unwrap();
        let batch = writer.apply(input);
        // Publish the final slot once. A cancelled read yields to its replacement
        // without an intermediate wakeup, even when the projection is unchanged.
        let completed = batch.step.admission == Admission::Applied
            && matches!(batch.input, Input::Receive { .. });
        let mut update = completed.then_some(None);
        for effect in batch.step.effects {
            match effect {
                Effect::Run { id, work } => {
                    assert!(matches!(update, None | Some(None)), "parallel page reads");
                    update = Some(Some((id, work)));
                }
                Effect::Cancel { .. } => update = Some(None),
                Effect::Notify { .. } => unreachable!("page reads require completion"),
            }
        }
        if let Some(slot) = update {
            self.read.send_replace(slot);
        }
        batch.step.facts
    }
}

/// A cancelled select branch drops its business future immediately. The
/// session retains this owner outside select so replacement and shutdown
/// both wait for the transport's actual asynchronous cleanup.
#[derive(Default)]
pub(crate) struct ReadOwner {
    context: Option<rust_runtime::CallContext>,
    failure: Option<crate::UiError>,
}

impl ReadOwner {
    pub async fn run<T>(
        &mut self,
        read: impl Future<Output = crate::Result<T>>,
    ) -> crate::Result<T> {
        self.drain().await;
        let context = self.context.insert(rust_runtime::CallContext::default());
        let result = context
            .run(read)
            .await
            .map_err(|_| crate::UiError::closed());
        self.drain().await;
        result?
    }

    async fn drain(&mut self) {
        if let Some(context) = &self.context
            && let Err(error) = context.wait_cleanup().await
        {
            self.failure
                .get_or_insert_with(|| crate::UiError::new("Internal", error.to_string()));
        }
        self.context = None;
    }

    pub async fn finish(mut self) -> crate::Result<()> {
        self.drain().await;
        self.failure.map_or(Ok(()), Err)
    }
}

#[cfg(test)]
pub(crate) mod contract;

#[cfg(test)]
mod tests {
    use super::*;
    use futures::FutureExt;
    use std::cell::Cell;

    #[test]
    fn cancelled_read_and_dropped_drain_waiter_keep_the_transport_slot_occupied() {
        let (release, released) = tokio::sync::oneshot::channel();
        let mut owner = ReadOwner::default();
        let old = owner.run(async move {
            rust_runtime::current_context()
                .unwrap()
                .defer_cleanup_result(async move {
                    let _ = released.await;
                    Err(std::io::Error::other("test cleanup failed"))
                })
                .unwrap();
            std::future::pending::<crate::Result<()>>().await
        });
        assert!(old.now_or_never().is_none());
        let started = Cell::new(false);
        let replacement = || async {
            started.set(true);
            Ok(())
        };
        assert!(owner.run(replacement()).now_or_never().is_none());
        assert!(!started.get());
        release.send(()).unwrap();
        assert_eq!(owner.run(replacement()).now_or_never(), Some(Ok(())));
        assert!(started.get());
        assert_eq!(
            owner.finish().now_or_never().unwrap().unwrap_err().code,
            "Internal"
        );
    }
}
