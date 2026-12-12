use super::{queue::PublisherQueueObserver, types::*};
#[cfg(target_os = "macos")]
#[path = "vnode.rs"]
mod vnode;
#[cfg(any(test, not(target_os = "macos")))]
use notify::Config;
use notify::{
    Event, EventKind,
    event::{ModifyKind, RenameMode},
};
#[cfg(not(target_os = "macos"))]
use notify::{RecommendedWatcher as NativeWatcher, RecursiveMode, Watcher};
use std::{
    future::poll_fn,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::sync::mpsc;
#[cfg(target_os = "macos")]
use vnode::NativeWatcher;

pub(super) enum Hint {
    Changed,
    RefreshWatches,
    Rename(PathBuf, PathBuf),
    RenameCandidate(PathBuf),
    Unavailable,
}

pub(super) struct Watch {
    watcher: Option<NativeWatcher>,
    tx: mpsc::Sender<Hint>,
    rx: mpsc::Receiver<Hint>,
    queue: PublisherQueueObserver,
    overflow: Arc<AtomicBool>,
    pub unavailable: bool,
    interests: Vec<(PathBuf, SelectionKind)>,
    #[cfg(test)]
    pub(super) rebuilds: usize,
}

impl Watch {
    pub fn new() -> Self {
        let (tx, rx) = mpsc::channel(EVENT_CAPACITY);
        let overflow = Arc::new(AtomicBool::new(false));
        Self {
            watcher: None,
            tx,
            rx,
            queue: PublisherQueueObserver::new(),
            overflow,
            unavailable: false,
            interests: Vec::new(),
            #[cfg(test)]
            rebuilds: 0,
        }
    }

    fn event_handler(&self) -> impl notify::EventHandler + use<> {
        let tx = self.tx.clone();
        let queue = self.queue.clone();
        let overflow = self.overflow.clone();
        let interests = self.interests.clone();
        move |event| send(&tx, &queue, &overflow, &interests, event)
    }

    pub fn rebuild(&mut self, paths: &[(PathBuf, SelectionKind)]) {
        #[cfg(test)]
        {
            self.rebuilds += 1;
        }
        self.watcher.take();
        self.unavailable = false;
        self.interests = paths.to_vec();
        self.install(paths);
    }

    #[cfg(target_os = "macos")]
    fn install(&mut self, paths: &[(PathBuf, SelectionKind)]) {
        if paths.is_empty() {
            return;
        }
        let Ok(mut watcher) = NativeWatcher::new(self.event_handler()) else {
            self.unavailable = true;
            return;
        };
        for (path, kind) in paths {
            self.unavailable |= watcher.select(path, *kind).is_err();
        }
        self.watcher = Some(watcher);
    }

    #[cfg(target_os = "macos")]
    pub(super) fn observe(&mut self, path: &std::path::Path) {
        if let Some(watcher) = &mut self.watcher {
            self.unavailable |= watcher.observe(path).is_err();
        }
    }

    #[cfg(not(target_os = "macos"))]
    fn install(&mut self, paths: &[(PathBuf, SelectionKind)]) {
        let watcher = NativeWatcher::new(
            self.event_handler(),
            Config::default().with_follow_symlinks(false),
        );
        let mut watcher = match watcher {
            Ok(w) => w,
            Err(_) => {
                self.unavailable = true;
                return;
            }
        };
        for (path, kind) in paths {
            // A file's parent is necessary for editor atomic replacement; events
            // are hints only and never broaden the persisted selection.
            let watched = if *kind == SelectionKind::File {
                path.parent().unwrap_or(path)
            } else {
                path
            };
            let mode = if *kind == SelectionKind::Directory {
                RecursiveMode::Recursive
            } else {
                RecursiveMode::NonRecursive
            };
            if watcher.watch(watched, mode).is_err() {
                self.unavailable = true;
            }
            if *kind == SelectionKind::Directory
                && let Some(parent) = path.parent()
                && watcher.watch(parent, RecursiveMode::NonRecursive).is_err()
            {
                self.unavailable = true;
            }
        }
        self.watcher = Some(watcher);
    }

    pub fn hint(&self, event: notify::Result<Event>) {
        send(
            &self.tx,
            &self.queue,
            &self.overflow,
            &self.interests,
            event,
        );
    }
    pub fn queue_observer(&self) -> PublisherQueueObserver {
        self.queue.clone()
    }
    pub async fn recv(&mut self) -> Option<Hint> {
        poll_fn(|cx| self.queue.poll_recv(&mut self.rx, cx)).await
    }
    pub fn try_recv(&mut self) -> std::result::Result<Hint, mpsc::error::TryRecvError> {
        self.queue.try_recv(&mut self.rx)
    }
    pub fn take_overflow(&self) -> bool {
        self.overflow.swap(false, Ordering::AcqRel)
    }
    pub fn close(&mut self) {
        // Notify can join a callback that is sending a hint. Never hold the
        // accounting lock while dropping the watcher.
        self.watcher.take();
        self.queue.close(&mut self.rx);
    }
}

impl Drop for Watch {
    fn drop(&mut self) {
        self.close();
    }
}

fn send(
    tx: &mpsc::Sender<Hint>,
    queue: &PublisherQueueObserver,
    overflow: &AtomicBool,
    interests: &[(PathBuf, SelectionKind)],
    event: notify::Result<Event>,
) {
    if let Ok(event) = &event
        && !relevant(event, interests)
    {
        return;
    }
    let hint = match event {
        Ok(event) if matches!(event.kind, EventKind::Access(_)) => return,
        Ok(event)
            if event.kind == EventKind::Modify(ModifyKind::Name(RenameMode::Both))
                && event.paths.len() == 2
                && event
                    .paths
                    .iter()
                    .all(|p| p.as_os_str().len() <= MAX_PATH_BYTES) =>
        {
            Hint::Rename(event.paths[0].clone(), event.paths[1].clone())
        }
        Ok(event)
            if matches!(event.kind, EventKind::Modify(ModifyKind::Name(_)))
                && event.paths.len() == 1
                && event.paths[0].as_os_str().len() <= MAX_PATH_BYTES =>
        {
            Hint::RenameCandidate(event.paths[0].clone())
        }
        Ok(event) if event.need_rescan() => Hint::RefreshWatches,
        Ok(event) if touches_selected_directory(&event, interests) => Hint::RefreshWatches,
        Ok(_) => Hint::Changed,
        Err(_) => Hint::Unavailable,
    };
    if queue.try_send(tx, hint).is_err() {
        overflow.store(true, Ordering::Release);
    }
}

fn touches_selected_directory(event: &Event, interests: &[(PathBuf, SelectionKind)]) -> bool {
    use notify::event::{CreateKind, RemoveKind};
    let structural = matches!(
        event.kind,
        EventKind::Create(CreateKind::Folder | CreateKind::Any)
            | EventKind::Remove(RemoveKind::Folder | RemoveKind::Any)
            | EventKind::Modify(ModifyKind::Name(_))
            | EventKind::Any
            | EventKind::Other
    );
    structural
        && event.paths.iter().any(|path| {
            interests
                .iter()
                .any(|(selected, kind)| *kind == SelectionKind::Directory && path == selected)
        })
}

fn relevant(event: &Event, interests: &[(PathBuf, SelectionKind)]) -> bool {
    use notify::event::{CreateKind, RemoveKind};
    if matches!(event.kind, EventKind::Access(_)) {
        return false;
    }
    if event.need_rescan() || event.paths.is_empty() {
        return true;
    }
    let rename = matches!(event.kind, EventKind::Modify(ModifyKind::Name(_)));
    let directory = matches!(
        event.kind,
        EventKind::Create(CreateKind::Folder | CreateKind::Any)
            | EventKind::Remove(RemoveKind::Folder | RemoveKind::Any)
            | EventKind::Any
            | EventKind::Other
    ) || rename;
    event.paths.iter().any(|path| {
        interests.iter().any(|(selected, kind)| match kind {
            SelectionKind::File => {
                path == selected || (rename && path.parent() == selected.parent())
            }
            SelectionKind::Directory => {
                path == selected
                    || (path.starts_with(selected) && (directory || text_extension(path)))
            }
        })
    })
}

#[cfg(test)]
#[path = "watch_tests.rs"]
mod tests;
