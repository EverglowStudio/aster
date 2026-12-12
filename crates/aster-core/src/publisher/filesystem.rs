use super::types::*;
use rustix::fs::{Dir, FileType, Mode, OFlags, open, openat};
use serde::{Deserialize, Serialize};
use std::{
    fs::{File, Metadata},
    io::Read,
    os::{
        fd::OwnedFd,
        unix::{ffi::OsStrExt, fs::MetadataExt},
    },
    path::{Component, Path, PathBuf},
    time::{Duration, SystemTime},
};

pub(super) type ReadResult<T> = std::result::Result<T, SourceProblem>;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Fingerprint {
    pub device: u64,
    pub inode: u64,
    pub links: u64,
    size: u64,
    modified: (i64, i64),
    changed: (i64, i64),
    pub created: Option<(u64, u32)>,
}

impl Fingerprint {
    fn new(m: &Metadata) -> Self {
        Self {
            device: m.dev(),
            inode: m.ino(),
            links: m.nlink(),
            size: m.len(),
            modified: (m.mtime(), m.mtime_nsec()),
            changed: (m.ctime(), m.ctime_nsec()),
            created: m
                .created()
                .ok()
                .and_then(|t| t.duration_since(SystemTime::UNIX_EPOCH).ok())
                .map(|t| (t.as_secs(), t.subsec_nanos())),
        }
    }

    pub fn same_file(&self, other: &Self) -> bool {
        self.device == other.device
            && self.inode == other.inode
            && self.links == 1
            && other.links == 1
            && self.created == other.created
    }
}

pub(super) fn io_problem(error: std::io::Error) -> SourceProblem {
    if error.raw_os_error() == Some(rustix::io::Errno::LOOP.raw_os_error()) {
        SourceProblem::Symlink
    } else if error.kind() == std::io::ErrorKind::PermissionDenied {
        SourceProblem::PermissionDenied
    } else {
        SourceProblem::Io
    }
}

/// Open every component relative to a directory descriptor. No ancestor or final
/// symlink is followed, including when a directory is replaced during traversal.
fn open_components(base: OwnedFd, path: &Path, directory: bool) -> std::io::Result<File> {
    let components: Vec<_> = path
        .components()
        .filter(|c| *c != Component::CurDir)
        .collect();
    let mut fd = base;
    for (index, part) in components.iter().enumerate() {
        let Component::Normal(name) = part else {
            return Err(std::io::Error::from(std::io::ErrorKind::InvalidInput));
        };
        let last = index + 1 == components.len();
        let mut flags = OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK;
        if !last || directory {
            flags |= OFlags::DIRECTORY;
        }
        fd = openat(&fd, *name, flags, Mode::empty())?;
    }
    Ok(File::from(fd))
}

pub(super) fn open_root(root: &Path) -> std::io::Result<File> {
    let suffix = root
        .strip_prefix("/")
        .map_err(|_| std::io::ErrorKind::InvalidInput)?;
    let fd = open(
        "/",
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
        Mode::empty(),
    )?;
    open_components(fd, suffix, true)
}

pub(super) fn open_source(root: &Path, path: &str, directory: bool) -> std::io::Result<File> {
    let root = open_root(root)?;
    open_components(root.into(), Path::new(path), directory)
}

pub(super) fn fingerprint(root: &Path, path: &str) -> std::io::Result<Fingerprint> {
    Ok(Fingerprint::new(
        &open_source(root, path, false)?.metadata()?,
    ))
}

pub(super) enum Observation {
    Text {
        text: String,
        fingerprint: Fingerprint,
        hash: String,
    },
    Unchanged,
    Missing,
    Failed(SourceProblem),
}

pub(super) fn read_text(root: &Path, path: &str, previous: Option<&Fingerprint>) -> Observation {
    for attempt in 0..3 {
        let result = read_once(root, path, previous, || {});
        if !matches!(result, Observation::Failed(SourceProblem::Unstable)) || attempt == 2 {
            return result;
        }
    }
    Observation::Failed(SourceProblem::Unstable)
}

fn read_once(
    root: &Path,
    path: &str,
    previous: Option<&Fingerprint>,
    after_open: impl FnOnce(),
) -> Observation {
    let read = || -> ReadResult<Observation> {
        let mut file = match open_source(root, path, false) {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Observation::Missing),
            Err(e) => return Err(io_problem(e)),
        };
        let metadata = file.metadata().map_err(io_problem)?;
        if !metadata.is_file() {
            return Err(SourceProblem::NotRegular);
        }
        let before = Fingerprint::new(&metadata);
        if before.size > MAX_TEXT_BYTES as u64 {
            return Err(SourceProblem::TooLarge);
        }
        if previous == Some(&before) {
            return Ok(Observation::Unchanged);
        }
        after_open();
        // This is an observation window, not a claim that an editor has finished
        // a semantic save. A stable empty file is a valid document.
        std::thread::sleep(Duration::from_millis(30));
        if Fingerprint::new(&file.metadata().map_err(io_problem)?) != before {
            return Err(SourceProblem::Unstable);
        }
        let mut bytes = Vec::with_capacity(before.size as usize);
        (&mut file)
            .take(MAX_TEXT_BYTES as u64 + 1)
            .read_to_end(&mut bytes)
            .map_err(io_problem)?;
        if bytes.len() > MAX_TEXT_BYTES {
            return Err(SourceProblem::TooLarge);
        }
        if Fingerprint::new(&file.metadata().map_err(io_problem)?) != before
            || fingerprint(root, path).map_err(io_problem)? != before
            || bytes.len() as u64 != before.size
        {
            return Err(SourceProblem::Unstable);
        }
        let text = String::from_utf8(bytes).map_err(|_| SourceProblem::InvalidUtf8)?;
        if text
            .chars()
            .any(|c| c.is_control() && !matches!(c, '\n' | '\r' | '\t'))
        {
            return Err(SourceProblem::Binary);
        }
        let hash = blake3::hash(text.as_bytes()).to_hex().to_string();
        Ok(Observation::Text {
            text,
            fingerprint: before,
            hash,
        })
    };
    read().unwrap_or_else(Observation::Failed)
}

pub(super) enum ScanEntry {
    Candidate(String),
    #[cfg(target_os = "macos")]
    Directory(String),
    Skipped,
    Problem(String, SourceProblem),
}

/// Depth-first traversal retains at most MAX_DEPTH directory descriptors. It does
/// not collect or sort the contents of a directory in memory.
pub(super) struct Scan {
    root: PathBuf,
    selection: Selection,
    stack: Vec<(String, Dir)>,
    started: bool,
}

impl Scan {
    pub fn new(root: PathBuf, selection: Selection) -> Self {
        Self {
            root,
            selection,
            stack: Vec::new(),
            started: false,
        }
    }

    pub fn next(&mut self) -> Option<ScanEntry> {
        if !self.started {
            self.started = true;
            if self.selection.kind == SelectionKind::File {
                return Some(ScanEntry::Candidate(self.selection.relative_path.clone()));
            }
            match self.directory(&self.selection.relative_path) {
                Ok(dir) => self.stack.push((self.selection.relative_path.clone(), dir)),
                Err(p) => return Some(ScanEntry::Problem(self.selection.relative_path.clone(), p)),
            }
        }
        loop {
            let (parent, dir) = self.stack.last_mut()?;
            let entry = match dir.next() {
                None => {
                    self.stack.pop();
                    continue;
                }
                Some(Err(e)) => {
                    return Some(ScanEntry::Problem(parent.clone(), io_problem(e.into())));
                }
                Some(Ok(entry)) => entry,
            };
            let name = entry.file_name().to_bytes();
            if name == b"." || name == b".." {
                return Some(ScanEntry::Skipped);
            }
            let path = Path::new(parent).join(std::ffi::OsStr::from_bytes(name));
            let path = match relative(&path) {
                Ok(path) => path,
                Err(_) => {
                    return Some(ScanEntry::Problem(
                        parent.clone(),
                        SourceProblem::InvalidPath,
                    ));
                }
            };
            if entry.file_type() == FileType::Symlink {
                return Some(ScanEntry::Problem(path, SourceProblem::Symlink));
            }
            // Unknown d_type occurs on some filesystems. Resolve it through the
            // same no-follow descriptor walk, never std::fs::metadata.
            let is_directory = if entry.file_type() == FileType::Unknown {
                match open_source(&self.root, &path, false).and_then(|f| f.metadata()) {
                    Ok(m) => m.is_dir(),
                    Err(e) => return Some(ScanEntry::Problem(path, io_problem(e))),
                }
            } else {
                entry.file_type() == FileType::Directory
            };
            if is_directory {
                if self.stack.len() == MAX_DEPTH {
                    return Some(ScanEntry::Problem(path, SourceProblem::DepthLimit));
                }
                match self.directory(&path) {
                    Ok(dir) => self.stack.push((path.clone(), dir)),
                    Err(e) => return Some(ScanEntry::Problem(path, e)),
                }
                #[cfg(target_os = "macos")]
                return Some(ScanEntry::Directory(path));
                #[cfg(not(target_os = "macos"))]
                return Some(ScanEntry::Skipped);
            }
            return Some(if text_extension(Path::new(&path)) {
                ScanEntry::Candidate(path)
            } else {
                ScanEntry::Skipped
            });
        }
    }

    fn directory(&self, path: &str) -> ReadResult<Dir> {
        let file = open_source(&self.root, path, true).map_err(io_problem)?;
        Dir::new(OwnedFd::from(file)).map_err(|e| io_problem(e.into()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn publisher_read_detects_atomic_replacement_during_observation() {
        let temp = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(temp.path()).unwrap();
        std::fs::write(root.join("a.md"), "old content").unwrap();
        let result = read_once(&root, "a.md", None, || {
            std::fs::write(root.join("replacement"), "new content").unwrap();
            std::fs::rename(root.join("replacement"), root.join("a.md")).unwrap();
        });
        assert!(matches!(
            result,
            Observation::Failed(SourceProblem::Unstable)
        ));
        let Observation::Text { text, .. } = read_text(&root, "a.md", None) else {
            panic!("new stable text expected")
        };
        assert_eq!(text, "new content");
    }

    #[test]
    fn publisher_read_never_follows_a_replaced_ancestor_or_blocks_on_fifo() {
        let temp = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(temp.path()).unwrap();
        std::fs::create_dir(root.join("selected")).unwrap();
        std::fs::create_dir(root.join("outside")).unwrap();
        std::fs::write(root.join("selected/a.md"), "last-good").unwrap();
        std::fs::write(root.join("outside/a.md"), "private").unwrap();
        let result = read_once(&root, "selected/a.md", None, || {
            std::fs::rename(root.join("selected"), root.join("old-selected")).unwrap();
            std::os::unix::fs::symlink(root.join("outside"), root.join("selected")).unwrap();
        });
        assert!(matches!(result, Observation::Failed(_)));
        assert!(
            std::process::Command::new("mkfifo")
                .arg(root.join("pipe.txt"))
                .status()
                .unwrap()
                .success()
        );
        assert!(matches!(
            read_text(&root, "pipe.txt", None),
            Observation::Failed(SourceProblem::NotRegular)
        ));
    }
}
