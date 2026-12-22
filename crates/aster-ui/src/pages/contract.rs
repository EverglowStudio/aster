//! Count calls at the product projection itself, including any accidental
//! projection from the subscriber path. One thread polls the whole scenario.
use super::*;
use futures::{FutureExt, StreamExt};
use std::cell::Cell;

thread_local! {
    static VIEWS: Cell<usize> = const { Cell::new(0) };
}

pub(crate) fn projected() {
    VIEWS.set(VIEWS.get() + 1);
}

pub(crate) fn two_readers<S>(
    initial: S,
    noop: S::Intent,
    refresh: S::Intent,
    reply: impl Fn(S::Work) -> S::Reply,
    loading: fn(&S::View) -> bool,
    metric: UiMetric,
) -> S::View
where
    S: Feature<
            Metric = UiMetric,
            Intent: Clone,
            Work: Clone,
            View: Clone + PartialEq + Send + Sync + 'static,
        >,
{
    let sink = UiMetrics::new();
    sink.set_enabled(true);
    let pages = Pages::new(initial, sink.clone());
    let mut readers = [pages.states(|_| false), pages.states(|_| false)];
    let mut reads = pages.reads();
    assert!(reads.borrow_and_update().is_none());
    for reader in &mut readers {
        let first = reader.next().now_or_never().unwrap().unwrap();
        assert!(!loading(&first) && first == pages.current());
    }
    VIEWS.set(0);
    assert!(pages.send(noop).is_empty());
    for reader in &mut readers {
        assert!(reader.next().now_or_never().is_none());
    }
    assert!(VIEWS.get() <= 1);
    assert!(!reads.has_changed().unwrap());
    assert!(sink.drain().events.is_empty());

    pages.send(refresh.clone());
    for reader in &mut readers {
        assert!(loading(&reader.next().now_or_never().unwrap().unwrap()));
    }
    let (old, previous) = reads.borrow_and_update().clone().unwrap();
    VIEWS.set(0);
    pages.send(refresh);
    assert!(reads.changed().now_or_never().unwrap().is_ok());
    let (id, work) = reads.borrow_and_update().clone().unwrap();
    assert_ne!(id, old);
    assert!(pages.active(id) && !pages.active(old));
    pages.receive(old, reply(previous));
    for reader in &mut readers {
        assert!(reader.next().now_or_never().is_none());
    }
    assert_eq!(VIEWS.get(), 1);
    assert!(!reads.has_changed().unwrap());
    assert!(sink.drain().events.is_empty());

    // Poll the live transport owner through a real suspension. No timer or
    // additional UI action is needed to wake the read or publish its result.
    let mut owner = ReadOwner::default();
    let (release, gate) = tokio::sync::oneshot::channel();
    let response = {
        let read = owner.run(async {
            assert!(rust_runtime::current_context().is_some());
            gate.await.unwrap();
            Ok(reply(work))
        });
        let mut read = std::pin::pin!(read);
        assert!(read.as_mut().now_or_never().is_none());
        assert!(pages.active(id));
        release.send(()).unwrap();
        read.now_or_never().unwrap().unwrap()
    };
    pages.receive(id, response);
    owner.finish().now_or_never().unwrap().unwrap();
    assert!(!pages.active(id));
    assert!(reads.borrow_and_update().is_none());
    let shown = pages.current();
    assert!(!loading(&shown));
    for reader in &mut readers {
        assert!(reader.next().now_or_never().unwrap().unwrap() == shown);
        assert!(reader.next().now_or_never().is_none());
    }
    assert_eq!(sink.drain().events, [metric]);
    shown
}
