use super::*;
use crate::publisher::PublisherQueueSnapshot;
use std::time::Duration;

impl Watch {
    // Only the fixture drives the poll. Delivery still uses the production
    // filter, bounded queue and receiver waker.
    pub(in crate::publisher) fn manual_watcher(&mut self) -> notify::PollWatcher {
        self.watcher.take();
        notify::PollWatcher::new(
            self.event_handler(),
            Config::default()
                .with_follow_symlinks(false)
                .with_compare_contents(true)
                .with_manual_polling(),
        )
        .unwrap()
    }
}

fn changed(watch: &Watch) {
    watch.hint(Ok(Event::new(EventKind::Any)));
}

fn conserved(observer: &PublisherQueueObserver) -> PublisherQueueSnapshot {
    let snapshot = observer.snapshot();
    assert_eq!(
        snapshot.enqueued,
        snapshot.dequeued + snapshot.discarded_on_close + snapshot.resident as u64
    );
    assert!(snapshot.resident <= snapshot.lifetime_high_water);
    assert!(snapshot.lifetime_high_water <= EVENT_CAPACITY);
    snapshot
}

#[tokio::test]
async fn admission_overflow_and_both_receive_paths_conserve_actual_hints() {
    let mut watch = Watch::new();
    let observer = watch.queue_observer();
    let window = observer.start_window().unwrap();
    watch.hint(Ok(Event::new(EventKind::Access(
        notify::event::AccessKind::Any,
    ))));
    watch.hint(Ok(
        Event::new(EventKind::Any).add_path(PathBuf::from("unselected.md"))
    ));
    assert_eq!(conserved(&observer), PublisherQueueSnapshot::default());
    for count in 1..=EVENT_CAPACITY {
        changed(&watch);
        let snapshot = conserved(&observer);
        assert_eq!(snapshot.resident, count);
        assert_eq!(snapshot.lifetime_high_water, count);
        assert_eq!(snapshot.enqueued, count as u64);
    }
    for _ in 0..7 {
        changed(&watch);
    }
    let full = conserved(&observer);
    assert_eq!(full.resident, EVENT_CAPACITY);
    assert_eq!(full.enqueued, EVENT_CAPACITY as u64);
    assert_eq!(full.overflowed, 7);
    assert!(watch.take_overflow());
    assert!(!watch.take_overflow());
    assert!(matches!(watch.try_recv(), Ok(Hint::Changed)));
    assert_eq!(conserved(&observer).dequeued, 1);
    changed(&watch);
    assert_eq!(conserved(&observer).enqueued, EVENT_CAPACITY as u64 + 1);
    assert!(matches!(watch.recv().await, Some(Hint::Changed)));
    while watch.try_recv().is_ok() {}
    let empty = conserved(&observer);
    assert_eq!(empty.resident, 0);
    assert_eq!(empty.dequeued, EVENT_CAPACITY as u64 + 1);
    assert_eq!(empty.discarded_on_close, 0);
    assert_eq!(window.finish().high_water, EVENT_CAPACITY);
    watch.close();
    let closed = conserved(&observer);
    assert!(closed.closed);
    // The old overflow signal includes closed sends; only Full increments the
    // observation's overflow count, and neither failure changes occupancy.
    changed(&watch);
    assert!(watch.take_overflow());
    assert_eq!(conserved(&observer), closed);
    assert!(watch.recv().await.is_none());
}

#[test]
fn window_starts_with_resident_and_excludes_the_preparation_peak() {
    let mut watch = Watch::new();
    let observer = watch.queue_observer();
    let other = observer.clone();
    for _ in 0..EVENT_CAPACITY {
        changed(&watch);
    }
    for _ in 3..EVENT_CAPACITY {
        assert!(watch.try_recv().is_ok());
    }
    let window = observer.start_window().unwrap();
    assert!(other.start_window().is_none());
    assert_eq!(window.snapshot().start.resident, 3);
    assert_eq!(window.snapshot().high_water, 3);
    while watch.try_recv().is_ok() {}
    for _ in 0..7 {
        changed(&watch);
    }
    while watch.try_recv().is_ok() {}
    let observed = window.snapshot();
    assert_eq!(observed, window.snapshot());
    assert_eq!(observed.high_water, 7);
    assert_eq!(observed.current.lifetime_high_water, EVENT_CAPACITY);
    assert_eq!(observed.current.resident, 0);
    assert!(other.start_window().is_none());
    assert_eq!(window.finish(), observed);
    assert_eq!(observer.snapshot(), observed.current);
    let next = other.start_window().unwrap();
    assert_eq!(next.snapshot().high_water, 0);
    changed(&watch);
    assert_eq!(next.snapshot().high_water, 1);
    drop(next);
    let third = observer.start_window().unwrap();
    assert_eq!(third.snapshot().high_water, 1);
    changed(&watch);
    assert_eq!(third.snapshot().high_water, 2);
    assert_eq!(observed.high_water, 7);
    conserved(&observer);
    watch.close();
    let final_window = third.finish();
    assert!(final_window.current.closed);
    assert_eq!(final_window.current.resident, 0);
    assert_eq!(final_window.current.discarded_on_close, 2);
    assert_eq!(final_window.high_water, 2);
    let terminal_window = observer.start_window().unwrap().finish();
    assert!(terminal_window.start.closed);
    assert_eq!(terminal_window.high_water, 0);
}

#[tokio::test]
async fn cancelling_a_pending_receive_does_not_take_or_lose_a_hint() {
    let mut watch = Watch::new();
    let observer = watch.queue_observer();
    let window = observer.start_window().unwrap();
    let initial = observer.snapshot();
    let mut pending = Box::pin(watch.recv());
    assert!(futures::poll!(pending.as_mut()).is_pending());
    drop(pending);
    assert_eq!(observer.snapshot(), initial);
    changed(&watch);
    assert_eq!(conserved(&observer).resident, 1);
    assert!(matches!(watch.recv().await, Some(Hint::Changed)));
    let consumed = conserved(&observer);
    let mut pending = Box::pin(watch.recv());
    assert!(futures::poll!(pending.as_mut()).is_pending());
    drop(pending);
    assert_eq!(observer.snapshot(), consumed);
    changed(&watch);
    watch.close();
    let closed = conserved(&observer);
    assert_eq!(closed.enqueued, 2);
    assert_eq!(closed.dequeued, 1);
    assert_eq!(closed.discarded_on_close, 1);
    assert_eq!(window.finish().high_water, 1);
}

#[tokio::test]
async fn concurrent_producers_and_receiver_preserve_occupancy_and_totals() {
    const PRODUCERS: usize = 4;
    const ATTEMPTS: usize = 1024;
    let mut watch = Watch::new();
    let observer = watch.queue_observer();
    let window = observer.start_window().unwrap();
    let tx = watch.tx.clone();
    let queue = observer.clone();
    let overflow = watch.overflow.clone();
    let (finished, mut done) = tokio::sync::oneshot::channel();
    let workers = std::thread::spawn(move || {
        std::thread::scope(|scope| {
            for _ in 0..PRODUCERS {
                let tx = &tx;
                let queue = &queue;
                let overflow = &overflow;
                scope.spawn(move || {
                    for _ in 0..ATTEMPTS {
                        send(tx, queue, overflow, &[], Ok(Event::new(EventKind::Any)));
                        conserved(queue);
                        std::thread::yield_now();
                    }
                });
            }
        });
        let _ = finished.send(());
    });
    let mut received = 0;
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            tokio::select! {
                hint = watch.recv() => {
                    assert!(matches!(hint, Some(Hint::Changed)));
                    received += 1;
                    conserved(&observer);
                }
                result = &mut done => { result.unwrap(); break; }
            }
        }
    })
    .await
    .expect("concurrent hint delivery did not finish");
    workers.join().unwrap();
    while watch.try_recv().is_ok() {
        received += 1;
    }
    let snapshot = conserved(&observer);
    assert_eq!(snapshot.enqueued, received);
    assert_eq!(snapshot.dequeued, received);
    assert_eq!(snapshot.resident, 0);
    assert!(received > 0);
    assert_eq!(
        snapshot.enqueued + snapshot.overflowed,
        (PRODUCERS * ATTEMPTS) as u64
    );
    assert_eq!(window.finish().high_water, snapshot.lifetime_high_water);
}

#[tokio::test]
async fn real_watcher_close_and_drop_release_hints_while_observers_survive() {
    for explicit_close in [true, false] {
        let root = tempfile::tempdir().unwrap();
        let mut watch = Watch::new();
        watch.rebuild(&[(
            root.path().canonicalize().unwrap(),
            SelectionKind::Directory,
        )]);
        assert!(!watch.unavailable);
        assert!(watch.watcher.is_some());
        let observer = watch.queue_observer();
        let retained = observer.clone();
        let window = observer.start_window().unwrap();
        let weak_sender = watch.tx.downgrade();
        changed(&watch);
        changed(&watch);
        changed(&watch);
        assert!(watch.try_recv().is_ok());
        if explicit_close {
            watch.close();
            assert!(watch.watcher.is_none());
            assert!(watch.rx.is_empty());
            assert!(matches!(
                watch.try_recv(),
                Err(mpsc::error::TryRecvError::Disconnected)
            ));
            let closed = conserved(&observer);
            watch.close();
            assert_eq!(conserved(&observer), closed);
        }
        drop(watch);
        // Some notify backends finish dropping their callback asynchronously.
        // A surviving sender would retain the queue even with closed=true.
        tokio::time::timeout(Duration::from_secs(5), async {
            while weak_sender.upgrade().is_some() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("notify callback retained the queue after Watch drop");
        let closed = conserved(&retained);
        assert!(closed.closed);
        assert_eq!(closed.resident, 0);
        assert_eq!(closed.dequeued, 1);
        assert!(closed.discarded_on_close >= 2);
        assert_eq!(window.finish().current, closed);
        assert_eq!(retained.snapshot(), observer.snapshot());
    }
}
