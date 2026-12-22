// Installed in a disposable copy of each page module by the paired sampler.
// The only probe in the real Feature::view is a relaxed counter increment.
#[cfg(test)]
static ADOPTION_PROJECTIONS: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

#[cfg(test)]
#[test]
#[ignore = "release sampling only"]
fn adoption_two_readers() {
    use futures::{FutureExt, StreamExt};
    use std::{sync::atomic::Ordering, time::Instant};

    let initial = adoption_initial();
    let pages = crate::pages::Pages::new(initial, crate::UiMetrics::new());
    let mut readers = [pages.states(|v| v.closed), pages.states(|v| v.closed)];
    for reader in &mut readers {
        assert!(adoption_empty(
            &reader.next().now_or_never().unwrap().unwrap()
        ));
    }
    let mut reads = pages.reads();
    assert!(reads.borrow_and_update().is_none());
    let expected = std::env::var("ADOPTION_SIDE").unwrap();
    let n: usize = std::env::var("ADOPTION_N").unwrap().parse().unwrap();
    let warmup: usize = std::env::var("ADOPTION_WARMUP").unwrap().parse().unwrap();
    let mut samples = Vec::with_capacity(n);
    for i in 0..(warmup + n) {
        ADOPTION_PROJECTIONS.store(0, Ordering::Relaxed);
        let start = Instant::now();
        let facts = pages.send(std::hint::black_box(adoption_noop()));
        let dispatched = Instant::now();
        let frames = readers
            .each_mut()
            .map(|reader| reader.next().now_or_never());
        let finished = Instant::now();
        let elapsed = finished.duration_since(start).as_nanos();
        let dispatch = dispatched.duration_since(start).as_nanos();
        let polls = finished.duration_since(dispatched).as_nanos();
        let count = ADOPTION_PROJECTIONS.load(Ordering::Relaxed);
        let duplicates = frames.iter().flatten().count();
        assert!(facts.is_empty());
        assert!(!reads.has_changed().unwrap());
        for frame in frames.into_iter().flatten() {
            assert!(adoption_empty(&frame.expect("unexpected EOF")));
        }
        match expected.as_str() {
            "old" => assert_eq!((count, duplicates), (3, 2)),
            "new" => assert!(count <= 1 && duplicates == 0),
            _ => panic!("invalid comparison side"),
        }
        if i >= warmup {
            samples.push((elapsed, dispatch, polls, count, duplicates));
        }
    }
    // A change must still wake both readers and deliver an executable read.
    let _ = pages.send(Intent::Refresh);
    for reader in &mut readers {
        assert!(!adoption_empty(
            &reader.next().now_or_never().unwrap().unwrap()
        ));
    }
    let id = reads.borrow_and_update().as_ref().unwrap().0;
    assert!(pages.active(id));
    let _ = pages.send(Intent::Close);
    assert!(!pages.active(id));
    for reader in &mut readers {
        assert!(reader.next().now_or_never().unwrap().unwrap().closed);
        assert!(reader.next().now_or_never().unwrap().is_none());
    }
    for (elapsed, dispatch, polls, count, duplicates) in samples {
        println!(
            "ADOPTION_SAMPLE elapsed_ns={elapsed} dispatch_ns={dispatch} reader_poll_ns={polls} projections={count} duplicate_frames={duplicates}"
        );
    }
}
