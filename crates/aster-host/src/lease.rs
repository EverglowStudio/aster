use crate::{Result, invalid, unavailable};
use std::{
    fs::{self, File, OpenOptions},
    io,
    os::unix::fs::{DirBuilderExt, FileTypeExt, MetadataExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::net::UnixListener;
use weft_core::ConnectError;

/// Cooperating daemon exclusion uses permanent lock inodes. Only the socket
/// inode created by this lease is removed. Other files are never replaced.
pub(crate) struct Lease {
    pub database: PathBuf,
    pub socket: PathBuf,
    socket_identity: Option<(u64, u64)>,
    _database_lock: File,
    _socket_lock: File,
}

impl Lease {
    pub fn acquire(database: &Path, socket: &Path, initialize: bool) -> Result<Self> {
        if database == Path::new(":memory:") || !database.is_absolute() || !socket.is_absolute() {
            return Err(invalid(
                "daemon requires explicit absolute database and socket paths",
            ));
        }
        if !initialize && !fs::metadata(database).is_ok_and(|m| m.is_file() && m.len() != 0) {
            return Err(ConnectError::failed_precondition(
                "initialize the daemon database explicitly before serving",
            ));
        }
        let database = private_file(database)?;
        let file = OpenOptions::new()
            .create(initialize)
            .truncate(false)
            .read(true)
            .write(true)
            .mode(0o600)
            .open(&database)
            .map_err(|_| unavailable("daemon database file is unavailable"))?;
        if !file
            .metadata()
            .map_err(|_| unavailable("database metadata unavailable"))?
            .is_file()
        {
            return Err(invalid("daemon database must be a regular file"));
        }
        let database =
            fs::canonicalize(database).map_err(|_| unavailable("database path unavailable"))?;
        let socket = private_file(socket)?;
        std::os::unix::net::SocketAddr::from_pathname(&socket)
            .map_err(|_| invalid("invalid Unix socket path"))?;
        let database_lock = lock(&suffix(&database, ".aster.lock"))?;
        let socket_lock = lock(&suffix(&socket, ".lock"))?;
        Ok(Self {
            database,
            socket,
            socket_identity: None,
            _database_lock: database_lock,
            _socket_lock: socket_lock,
        })
    }

    pub fn database_url(&self) -> Result<String> {
        let file = url::Url::from_file_path(&self.database)
            .map_err(|_| invalid("invalid database path"))?;
        Ok(format!("sqlite:{}", file.path()))
    }

    pub async fn bind(&mut self) -> Result<UnixListener> {
        match fs::symlink_metadata(&self.socket) {
            Ok(metadata) => {
                if !metadata.file_type().is_socket() {
                    return Err(invalid("socket path is occupied by a non-socket file"));
                }
                match tokio::time::timeout(
                    Duration::from_millis(500),
                    tokio::net::UnixStream::connect(&self.socket),
                )
                .await
                {
                    Ok(Err(error)) if error.kind() == io::ErrorKind::ConnectionRefused => {}
                    _ => {
                        return Err(ConnectError::already_exists(
                            "socket is active or could not be verified stale",
                        ));
                    }
                }
                remove_socket(&self.socket, (metadata.dev(), metadata.ino()))?;
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(_) => return Err(unavailable("socket metadata unavailable")),
        }
        let listener = UnixListener::bind(&self.socket)
            .map_err(|_| unavailable("could not bind Unix socket"))?;
        let metadata = fs::symlink_metadata(&self.socket)
            .map_err(|_| unavailable("socket metadata unavailable"))?;
        self.socket_identity = Some((metadata.dev(), metadata.ino()));
        fs::set_permissions(&self.socket, fs::Permissions::from_mode(0o600))
            .map_err(|_| unavailable("could not secure Unix socket"))?;
        Ok(listener)
    }
}
impl Drop for Lease {
    fn drop(&mut self) {
        if let Some(identity) = self.socket_identity {
            let _ = remove_socket(&self.socket, identity);
        }
    }
}

fn private_file(path: &Path) -> Result<PathBuf> {
    let name = path
        .file_name()
        .ok_or_else(|| invalid("file path has no name"))?;
    let parent = path
        .parent()
        .ok_or_else(|| invalid("file path has no parent"))?;
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(parent)
        .map_err(|_| unavailable("could not prepare private host directory"))?;
    let parent = fs::canonicalize(parent).map_err(|_| unavailable("host directory unavailable"))?;
    let metadata =
        fs::metadata(&parent).map_err(|_| unavailable("host directory metadata unavailable"))?;
    // A private parent is the IPC capability. Never chmod an existing user's
    // shared directory to make it appear safe; require an explicitly private one.
    if metadata.mode() & 0o077 != 0 || metadata.uid() != rustix::process::geteuid().as_raw() {
        return Err(invalid(
            "host directory must be owned by the current user with mode 0700",
        ));
    }
    Ok(parent.join(name))
}
fn suffix(path: &Path, value: &str) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(value);
    PathBuf::from(name)
}
fn lock(path: &Path) -> Result<File> {
    if let Ok(metadata) = fs::symlink_metadata(path)
        && !metadata.is_file()
    {
        return Err(invalid("host lock must be a regular file"));
    }
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .mode(0o600)
        .open(path)
        .map_err(|_| unavailable("host lock unavailable"))?;
    file.try_lock()
        .map_err(|_| ConnectError::already_exists("database or socket is already owned"))?;
    Ok(file)
}
fn remove_socket(path: &Path, identity: (u64, u64)) -> Result<()> {
    match fs::symlink_metadata(path) {
        Ok(metadata)
            if metadata.file_type().is_socket() && (metadata.dev(), metadata.ino()) == identity =>
        {
            fs::remove_file(path).map_err(|_| unavailable("could not remove owned socket"))
        }
        Ok(_) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(_) => Err(unavailable("could not inspect owned socket")),
    }
}
