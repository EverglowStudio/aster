use super::watch::Hint;
use std::{
    sync::{Arc, Mutex, MutexGuard},
    task::{Context, Poll},
};
use tokio::sync::mpsc::{Receiver, Sender, error::TryRecvError, error::TrySendError};

/// Counts hints in one Publisher's notify queue, not published documents.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PublisherQueueSnapshot {
    pub resident: usize,
    pub lifetime_high_water: usize,
    pub enqueued: u64,
    /// Hints taken by the Publisher; this is not a processing or persistence ACK.
    pub dequeued: u64,
    /// Queued hints released by close/drop without delivery to the Publisher.
    pub discarded_on_close: u64,
    /// Full-queue rejections. Neither these nor closed-queue sends are enqueued.
    pub overflowed: u64,
    pub closed: bool,
}

/// Fixed-size observations without ownership of the queue, watcher or any task.
/// Clones remain readable after the Publisher closes or is dropped.
#[derive(Clone, Debug)]
pub struct PublisherQueueObserver {
    state: Arc<Mutex<State>>,
}

/// One installed window. Dropping it removes only the observation window.
#[derive(Debug)]
pub struct PublisherQueueWindow {
    observer: PublisherQueueObserver,
    active: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PublisherQueueWindowSnapshot {
    pub start: PublisherQueueSnapshot,
    pub current: PublisherQueueSnapshot,
    /// Maximum resident count since installation, including the starting count.
    pub high_water: usize,
}

#[derive(Debug, Default)]
struct State {
    snapshot: PublisherQueueSnapshot,
    window: Option<Window>,
}

#[derive(Debug)]
struct Window {
    start: PublisherQueueSnapshot,
    high_water: usize,
}

impl PublisherQueueObserver {
    pub(super) fn new() -> Self {
        Self {
            state: Arc::new(Mutex::new(State::default())),
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn snapshot(&self) -> PublisherQueueSnapshot {
        self.lock().snapshot
    }

    /// Installs at most one window across all clones. An existing window is
    /// never replaced. Installation also works on a closed, static queue.
    pub fn start_window(&self) -> Option<PublisherQueueWindow> {
        let mut state = self.lock();
        if state.window.is_some() {
            return None;
        }
        state.window = Some(Window {
            start: state.snapshot,
            high_water: state.snapshot.resident,
        });
        Some(PublisherQueueWindow {
            observer: self.clone(),
            active: true,
        })
    }

    // Every queue mutation and its accounting share this lock. In particular,
    // a receiver cannot remove a just-sent hint before it has been counted.
    pub(super) fn try_send(&self, tx: &Sender<Hint>, hint: Hint) -> Result<(), TrySendError<Hint>> {
        let mut state = self.lock();
        let result = tx.try_send(hint);
        match &result {
            Ok(()) => {
                state.snapshot.enqueued += 1;
                state.snapshot.resident += 1;
                let resident = state.snapshot.resident;
                state.snapshot.lifetime_high_water =
                    state.snapshot.lifetime_high_water.max(resident);
                if let Some(window) = &mut state.window {
                    window.high_water = window.high_water.max(resident);
                }
            }
            Err(TrySendError::Full(_)) => state.snapshot.overflowed += 1,
            Err(TrySendError::Closed(_)) => {}
        }
        result
    }

    pub(super) fn try_recv(&self, rx: &mut Receiver<Hint>) -> Result<Hint, TryRecvError> {
        let mut state = self.lock();
        let result = rx.try_recv();
        if result.is_ok() {
            state.snapshot.resident -= 1;
            state.snapshot.dequeued += 1;
        }
        result
    }

    pub(super) fn poll_recv(
        &self,
        rx: &mut Receiver<Hint>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Hint>> {
        let mut state = self.lock();
        let result = rx.poll_recv(cx);
        if matches!(result, Poll::Ready(Some(_))) {
            state.snapshot.resident -= 1;
            state.snapshot.dequeued += 1;
        }
        // Pending retains only Tokio's receiver waker, never this guard.
        result
    }

    pub(super) fn close(&self, rx: &mut Receiver<Hint>) {
        let mut state = self.lock();
        rx.close();
        while rx.try_recv().is_ok() {
            state.snapshot.resident -= 1;
            state.snapshot.discarded_on_close += 1;
        }
        state.snapshot.closed = true;
    }
}

impl PublisherQueueWindow {
    /// Reading does not reset either peak or remove the window.
    pub fn snapshot(&self) -> PublisherQueueWindowSnapshot {
        let state = self.observer.lock();
        let window = state.window.as_ref().expect("installed queue window");
        PublisherQueueWindowSnapshot {
            start: window.start,
            current: state.snapshot,
            high_water: window.high_water,
        }
    }

    /// Returns the final observation and releases the slot without changing
    /// admission, reconciliation or the Publisher's lifetime peak.
    pub fn finish(mut self) -> PublisherQueueWindowSnapshot {
        let mut state = self.observer.lock();
        let window = state.window.take().expect("installed queue window");
        self.active = false;
        PublisherQueueWindowSnapshot {
            start: window.start,
            current: state.snapshot,
            high_water: window.high_water,
        }
    }
}

impl Drop for PublisherQueueWindow {
    fn drop(&mut self) {
        if self.active {
            self.observer.lock().window = None;
        }
    }
}
