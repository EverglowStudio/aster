use super::*;
use aster_core::publisher::ProjectRepository;
use aster_runtime::{execution::ExecutionOwner, execution_service::ExecutionService};
use std::{net::SocketAddr, os::unix::fs::PermissionsExt, path::Path};
use weft_core::{
    CancellationToken,
    items::*,
    lan::{self, AccessConfig},
    peer::{PeerScope, PeerService, RouteConfig, RouteKind},
    rpc,
};
use weft_storage::pairings::{PairingRecord, PairingRoute};

pub(super) const TOKEN: &str = "mobile-runtime-contract-token-01234567890123456789";

pub(super) fn scope() -> PeerScope {
    PeerScope {
        app_id: "aster".into(),
        workspace_id: WORKSPACE.into(),
    }
}

pub(super) struct Mac {
    pub directory: tempfile::TempDir,
    pub owner: Arc<Owner>,
    pub execution: ExecutionOwner,
    pub project: String,
    pub address: SocketAddr,
    stop: CancellationToken,
    serving: Option<tokio::task::JoinHandle<std::io::Result<()>>>,
}

impl Mac {
    pub async fn new() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let owner = Owner::open(&format!(
            "sqlite:{}",
            directory.path().join("mac.db").display()
        ))
        .await
        .unwrap();
        let root = directory.path().join("project");
        std::fs::create_dir(&root).unwrap();
        let project = ProjectRepository::open(owner.clone(), WORKSPACE.into())
            .await
            .unwrap()
            .create_project(root, "Synthetic mobile contract".into())
            .await
            .unwrap()
            .project_id;
        let executable = directory.path().join("codex-fixture");
        std::fs::write(
            &executable,
            include_str!("../../../../aster-runtime/tests/fixtures/execution_server.py"),
        )
        .unwrap();
        std::fs::set_permissions(&executable, std::fs::Permissions::from_mode(0o700)).unwrap();
        let mut options = aster_codex::Options::new(directory.path().canonicalize().unwrap());
        options.executable = executable;
        options.request_timeout = Duration::from_secs(5);
        options.shutdown_timeout = Duration::from_millis(200);
        let execution = ExecutionOwner::open(owner.clone(), WORKSPACE.into(), options)
            .await
            .unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        drop(listener);
        Self {
            directory,
            owner,
            execution,
            project,
            address,
            stop: CancellationToken::new(),
            serving: None,
        }
    }

    pub fn configuration(&self) -> RouteConfig {
        RouteConfig {
            scope: scope(),
            target_node_id: self.owner.identity().into(),
            lan_pairing_id: "lan".into(),
            cloud: None,
            cached_lan_origins: vec![],
        }
    }

    pub fn pairing(&self) -> PairingRecord {
        pairing("lan", format!("http://{}", self.address))
    }

    pub async fn serve(&mut self) {
        assert!(self.serving.is_none());
        let listener = tokio::net::TcpListener::bind(self.address).await.unwrap();
        let peer = PeerService::new(self.owner.clone(), scope()).unwrap();
        let router = peer.register(rpc::router(rpc::Handler::for_workspace(
            self.owner.clone(),
            false,
            "aster",
            WORKSPACE,
        )));
        let service = rpc::configured_service(
            ExecutionService::new(self.execution.handle()).register(router),
        );
        self.stop = CancellationToken::new();
        self.serving = Some(tokio::spawn(lan::serve_ssh_loopback_service(
            listener,
            service,
            self.stop.clone(),
            AccessConfig::new(TOKEN).unwrap(),
        )));
    }

    pub fn count(&self, method: &str) -> usize {
        std::fs::read_to_string(self.directory.path().join("calls.jsonl"))
            .unwrap_or_default()
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
            .filter(|value| value["method"] == method)
            .count()
    }

    pub async fn stop_listener(&mut self) {
        self.stop.cancel();
        if let Some(server) = self.serving.take() {
            tokio::time::timeout(WAIT, server)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
        }
    }

    pub async fn close(mut self) {
        self.stop_listener().await;
        let report = self.execution.close().await.unwrap();
        assert!(report.adapter.reaped);
        assert!(report.failure.is_none() && report.recovery_failure.is_none());
        self.owner.close().await.unwrap();
    }
}

pub(super) struct Mobile {
    pub owner: Arc<Owner>,
    pub route: Arc<RouteSession>,
    pub runtime: Arc<CommandRuntime>,
    pub actions: Arc<RuntimeActions>,
}

impl Mobile {
    pub async fn open(directory: &Path, mac: &Mac) -> Self {
        Self::configured(directory, mac.configuration(), vec![mac.pairing()]).await
    }

    pub async fn configured(
        directory: &Path,
        configuration: RouteConfig,
        pairings: Vec<PairingRecord>,
    ) -> Self {
        let database = format!("sqlite:{}", directory.join("mobile.db").display());
        let owner = Owner::open_with_route(&database, &configuration)
            .await
            .unwrap();
        for pairing in pairings {
            save(&owner, pairing).await;
        }
        let target = RelayTarget {
            app_id: "aster".into(),
            workspace_id: WORKSPACE.into(),
            node_id: configuration.target_node_id.clone(),
        };
        let route = Arc::new(RouteSession::open(&owner, configuration).await.unwrap());
        let runtime = CommandRuntime::open(owner.clone(), route.clone(), target)
            .await
            .unwrap();
        let actions = crate::ConversationActions::borrow_runtime(runtime.clone()).unwrap();
        Self {
            owner,
            route,
            runtime,
            actions,
        }
    }

    pub async fn close(self) {
        self.actions.close().await.unwrap();
        tokio::time::timeout(WAIT, self.runtime.close())
            .await
            .unwrap()
            .unwrap();
        self.route.close().await.unwrap();
        self.owner.close().await.unwrap();
    }

    pub async fn organization_to(&self, owner: &Arc<Owner>) {
        sync::sync_organization(
            &Client::direct(self.owner.clone()),
            &Client::direct(owner.clone()),
            &ItemSpaceKey {
                app_id: "aster".into(),
                workspace_id: WORKSPACE.into(),
            },
        )
        .await;
    }

    pub async fn body_to(&self, owner: &Arc<Owner>, item_id: &str) {
        let key = ItemBodyKey {
            space: ItemSpaceKey {
                app_id: "aster".into(),
                workspace_id: WORKSPACE.into(),
            },
            item_id: item_id.into(),
        };
        let mut after = 0;
        loop {
            let page = self
                .owner
                .item_body_page(PageItemBody {
                    key: key.clone(),
                    after,
                    limit: 32,
                })
                .await
                .unwrap();
            for value in page.entries {
                after = value.sequence;
                owner
                    .item_body_import_many(ImportItemBody {
                        key: key.clone(),
                        entries: vec![ItemBodyImport {
                            key: value.key,
                            schema_version: value.schema_version,
                            batch_id: value.batch_id,
                            bytes: value.bytes,
                        }],
                    })
                    .await
                    .unwrap();
            }
            if after >= page.state.head {
                break;
            }
        }
    }
}

pub(super) fn pairing(id: &str, base_url: String) -> PairingRecord {
    PairingRecord {
        id: id.into(),
        app_id: "aster".into(),
        workspace_id: WORKSPACE.into(),
        base_url,
        trusted_cert_pem: String::new(),
        bearer_token: TOKEN.into(),
        route: PairingRoute::SshLoopback,
        enabled: true,
    }
}

pub(super) async fn save(owner: &Owner, pairing: PairingRecord) {
    owner
        .storage_write(move |store| {
            Box::pin(async move {
                store
                    .pairing_save(pairing)
                    .await
                    .map_err(|_| weft_core::ConnectError::internal("contract pairing"))?;
                Ok(())
            })
        })
        .await
        .unwrap();
}

pub(super) async fn route(
    route: &RouteSession,
    expected: RouteKind,
) -> weft_core::peer::RouteLease {
    tokio::time::timeout(WAIT, async {
        let mut states = route.watch();
        while states.next().await.is_some() {
            if let Some(lease) = route.current()
                && lease.kind == expected
            {
                return lease;
            }
        }
        panic!("route ended before verified lease")
    })
    .await
    .unwrap()
}

pub(super) fn assert_private_sqlite_has_no(directory: &Path, text: &str) {
    for path in [directory.join("mobile.db"), directory.join("mobile.db-wal")] {
        if path.exists() {
            let bytes = std::fs::read(path).unwrap();
            assert!(
                !bytes
                    .windows(text.len())
                    .any(|window| window == text.as_bytes()),
                "response entered private SQLite bytes"
            );
        }
    }
}
