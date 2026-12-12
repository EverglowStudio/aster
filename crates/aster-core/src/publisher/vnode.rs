//! macOS vnode hints. A directory vnode reports changes to its entries, not
//! writes to their contents. Subscribe to files as the bounded scan visits them.
use super::{Event, EventKind, MAX_LIVE_IDENTITIES, ModifyKind, RenameMode, SelectionKind};
use crate::publisher::filesystem::{open_root, open_source};
use nix::{
    errno::Errno,
    sys::event::{EvFlags, EventFilter, FilterFlag as Note, KEvent, Kqueue},
    sys::resource::{Resource, getrlimit},
};
use notify::{EventHandler, event::Flag};
use std::{
    collections::HashSet,
    ffi::OsStr,
    fs::File,
    io,
    os::{
        fd::AsRawFd,
        unix::{ffi::OsStrExt, net::UnixStream},
    },
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    thread,
};

struct Node {
    file: File,
    path: PathBuf,
    missing: bool,
}

impl Node {
    fn event(&self, flags: Note) -> Option<Event> {
        if self.missing {
            // A parent write is anonymous. Only wake for the selected name.
            let name = self.path.file_name()?;
            if !flags.intersects(Note::NOTE_DELETE | Note::NOTE_RENAME | Note::NOTE_REVOKE)
                && rustix::fs::statat(&self.file, name, rustix::fs::AtFlags::SYMLINK_NOFOLLOW)
                    .is_err_and(|err| err == rustix::io::Errno::NOENT)
            {
                return None;
            }
        } else if flags.contains(Note::NOTE_RENAME)
            && let Ok(to) = rustix::fs::getpath(&self.file)
        {
            // The publisher still proves the old and new paths share identity.
            return Some(
                Event::new(EventKind::Modify(ModifyKind::Name(RenameMode::Both)))
                    .add_path(self.path.clone())
                    .add_path(OsStr::from_bytes(to.as_bytes()).into()),
            );
        }
        let event = if self.missing
            || flags.intersects(
                Note::NOTE_DELETE | Note::NOTE_RENAME | Note::NOTE_REVOKE | Note::NOTE_LINK,
            ) {
            // A replacement needs a new descriptor even if the name is unchanged.
            Event::new(EventKind::Other).set_flag(Flag::Rescan)
        } else {
            Event::new(EventKind::Any)
        };
        Some(event.add_path(self.path.clone()))
    }
}

pub(super) struct NativeWatcher {
    queue: Arc<Kqueue>,
    nodes: Arc<Mutex<Vec<Node>>>,
    paths: HashSet<PathBuf>,
    remaining: usize,
    stop: UnixStream,
    worker: Option<thread::JoinHandle<()>>,
}

impl NativeWatcher {
    pub(super) fn new(handler: impl EventHandler) -> io::Result<Self> {
        let (soft_limit, _) = getrlimit(Resource::RLIMIT_NOFILE)?;
        Self::with_limit(handler, soft_limit as usize)
    }

    fn with_limit(mut handler: impl EventHandler, soft_limit: usize) -> io::Result<Self> {
        // Leave at least three quarters for the host, database and scan stack.
        // The kqueue and both ends of its shutdown socket also cost descriptors.
        let remaining = (soft_limit / 4).saturating_sub(3).min(MAX_LIVE_IDENTITIES);
        if remaining == 0 {
            return Err(io::ErrorKind::ResourceBusy.into());
        }
        let queue = Arc::new(Kqueue::new()?);
        rustix::io::fcntl_setfd(&*queue, rustix::io::FdFlags::CLOEXEC)?;
        let nodes = Arc::new(Mutex::new(Vec::<Node>::new()));
        let (stop, wake) = UnixStream::pair()?;
        let shutdown = KEvent::new(
            wake.as_raw_fd() as usize,
            EventFilter::EVFILT_READ,
            EvFlags::EV_ADD,
            Note::empty(),
            0,
            0,
        );
        queue.kevent(&[shutdown], &mut [], None)?;
        let worker = {
            let queue = queue.clone();
            let nodes = nodes.clone();
            thread::Builder::new()
                .name("aster-vnode".into())
                .spawn(move || {
                    let _wake = wake;
                    let mut batch = [shutdown; 32];
                    loop {
                        let count = match queue.kevent(&[], &mut batch, None) {
                            Ok(count) => count,
                            Err(Errno::EINTR) => continue,
                            Err(err) => {
                                handler.handle_event(Err(notify::Error::io(err.into())));
                                return;
                            }
                        };
                        for event in &batch[..count] {
                            if event.ident() == shutdown.ident() {
                                return;
                            }
                            let hint =
                                nodes.lock().unwrap()[event.udata() as usize].event(event.fflags());
                            if let Some(hint) = hint {
                                handler.handle_event(Ok(hint));
                            }
                        }
                    }
                })?
        };
        Ok(Self {
            queue,
            nodes,
            paths: HashSet::new(),
            remaining,
            stop,
            worker: Some(worker),
        })
    }

    pub(super) fn select(&mut self, path: &Path, kind: SelectionKind) -> io::Result<()> {
        match self.observe(path) {
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                let parent = open_root(path.parent().ok_or(err)?)?;
                self.register(path, parent, true)?;
                // Close the gap between seeing a missing file and arming its parent.
                match Self::open(path) {
                    Err(err)
                        if err.kind() == io::ErrorKind::NotFound && kind == SelectionKind::File =>
                    {
                        Ok(())
                    }
                    Ok(file) => self.register(path, file, false),
                    Err(err) => Err(err),
                }
            }
            result => result,
        }
    }

    pub(super) fn observe(&mut self, path: &Path) -> io::Result<()> {
        if self.paths.contains(path) {
            return Ok(());
        }
        if self.remaining == 0 {
            return Err(io::ErrorKind::ResourceBusy.into());
        }
        self.register(path, Self::open(path)?, false)
    }

    fn open(path: &Path) -> io::Result<File> {
        let relative = path
            .strip_prefix("/")
            .ok()
            .and_then(Path::to_str)
            .ok_or(io::ErrorKind::InvalidInput)?;
        open_source(Path::new("/"), relative, false)
    }

    fn register(&mut self, path: &Path, file: File, missing: bool) -> io::Result<()> {
        if self.remaining == 0 {
            return Err(io::ErrorKind::ResourceBusy.into());
        }
        let mut nodes = self.nodes.lock().unwrap();
        let event = KEvent::new(
            file.as_raw_fd() as usize,
            EventFilter::EVFILT_VNODE,
            EvFlags::EV_ADD | EvFlags::EV_CLEAR,
            Note::NOTE_WRITE
                | Note::NOTE_EXTEND
                | Note::NOTE_DELETE
                | Note::NOTE_RENAME
                | Note::NOTE_LINK
                | Note::NOTE_ATTRIB
                | Note::NOTE_REVOKE,
            0,
            nodes.len() as isize,
        );
        self.queue.kevent(&[event], &mut [], None)?;
        self.remaining -= 1;
        if !missing {
            self.paths.insert(path.to_owned());
        }
        nodes.push(Node {
            file,
            path: path.to_owned(),
            missing,
        });
        Ok(())
    }
}

impl Drop for NativeWatcher {
    fn drop(&mut self) {
        let _ = self.stop.shutdown(std::net::Shutdown::Write);
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::publisher::watch::Watch;

    #[test]
    fn low_descriptor_budget_counts_missing_parents_and_close_releases_every_node() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().canonicalize().unwrap();
        let mut watch = Watch::new();
        // A soft limit of 20 allows two vnode descriptors plus three for control.
        let mut watcher = NativeWatcher::with_limit(watch.event_handler(), 20).unwrap();
        let nodes = Arc::downgrade(&watcher.nodes);
        let queue = Arc::downgrade(&watcher.queue);
        watcher
            .select(&root.join("missing.md"), SelectionKind::File)
            .unwrap();
        watch.watcher = Some(watcher);
        watch.observe(&root);
        watch.observe(&root);
        assert!(!watch.unavailable);
        watch.observe(root.parent().unwrap());
        assert!(watch.unavailable);
        assert_eq!(nodes.upgrade().unwrap().lock().unwrap().len(), 2);
        watch.close();
        assert!(nodes.upgrade().is_none());
        assert!(queue.upgrade().is_none());
    }
}
