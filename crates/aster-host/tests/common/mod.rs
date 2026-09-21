use aster_client::{DaemonClient, SourceDTO};
use aster_host::{Daemon, DaemonConfig, LoggingConfig};
use std::{
    fs,
    io::Write,
    os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    time::Duration,
};

pub struct Fixture {
    pub directory: tempfile::TempDir,
    pub config: DaemonConfig,
    pub root: PathBuf,
}
impl Fixture {
    pub fn new() -> Self {
        let directory = tempfile::Builder::new()
            .permissions(fs::Permissions::from_mode(0o700))
            .tempdir()
            .unwrap();
        let root = directory.path().join("sources");
        fs::DirBuilder::new().mode(0o700).create(&root).unwrap();
        let root = fs::canonicalize(root).unwrap();
        let config = DaemonConfig {
            workspace: "host-contracts".into(),
            database: directory.path().join("node.db"),
            socket: directory.path().join("ipc.sock"),
            lan: None,
            cloud: None,
            execution: None,
            logging: LoggingConfig {
                directory: directory.path().join("logs"),
                filter: "info".into(),
            },
        };
        Self {
            directory,
            config,
            root,
        }
    }
    pub async fn start(&self) -> (Daemon, DaemonClient) {
        Daemon::initialize(&self.config).await.unwrap();
        let daemon = Daemon::open(self.config.clone()).await.unwrap();
        let client = self.connect(&daemon).await;
        (daemon, client)
    }
    pub async fn connect(&self, daemon: &Daemon) -> DaemonClient {
        DaemonClient::connect_ipc(
            daemon.address().socket.to_str().unwrap(),
            self.config.workspace.clone(),
        )
        .await
        .unwrap()
    }
}

pub fn write_private(path: &Path, contents: impl AsRef<[u8]>) {
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .unwrap();
    file.write_all(contents.as_ref()).unwrap();
}

pub async fn sources(
    client: &DaemonClient,
    project_item_id: &str,
    expected: usize,
) -> Vec<SourceDTO> {
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let page = client
                .catalog()
                .sources(project_item_id.into(), String::new(), 128)
                .await
                .unwrap();
            if page.entries.len() == expected {
                return page.entries;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("publisher must converge without a manual rescan")
}
