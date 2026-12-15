//! Real TLS Publisher peer -> fresh reader daemon -> private UDS -> product FFI.
//! This is a local peer contract, not deployed cloud/PostgreSQL or rendered Apple UI evidence.
#![cfg(feature = "native-services")]
#![cfg(all(unix, not(target_os = "ios"), not(target_arch = "wasm32")))]

use aster_client::{DaemonClient, proto::aster::documents::v1 as wire};
use aster_ffi::*;
use aster_host::{CloudConfig, Daemon, DaemonConfig, EndpointConfig, LoggingConfig, NetworkAccess};
use futures::StreamExt;
use std::{
    error::Error,
    fmt::Display,
    fs,
    future::Future,
    io,
    os::unix::fs::PermissionsExt,
    path::Path,
    sync::{Arc, atomic::Ordering},
    time::Duration,
};
use weft_core::{
    ConnectError, ErrorCode,
    client::Client,
    items::{GetItem, ItemBodyAvailability, ItemBodyKey, ItemSpaceKey, SelectItemBody},
    peer::RoutePhase,
};

type Result<T> = std::result::Result<T, Box<dyn Error + Send + Sync>>;
const WORKSPACE: &str = "s18-daemon-reader";
const TOKEN: &str = "s18-reader-contract-01234567890123456789";
const ROUTE: Duration = Duration::from_secs(20);
const BODY: Duration = Duration::from_secs(40);
const POLL: Duration = Duration::from_millis(25);
const CLOSE: Duration = Duration::from_secs(10);

fn check(value: bool, message: &'static str) -> Result<()> {
    if value {
        Ok(())
    } else {
        Err(io::Error::other(message).into())
    }
}
fn need<T>(value: Option<T>) -> Result<T> {
    value.ok_or_else(|| io::Error::other("required contract resource is absent").into())
}
fn private(path: &Path, bytes: impl AsRef<[u8]>) -> Result<()> {
    fs::write(path, bytes)?;
    fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
    Ok(())
}
fn configuration(root: &Path, name: &str) -> DaemonConfig {
    DaemonConfig {
        workspace: WORKSPACE.into(),
        database: root.join(format!("{name}.db")),
        socket: root.join(format!("{name}.sock")),
        lan: None,
        cloud: None,
        execution: None,
        logging: LoggingConfig {
            directory: root.join(format!("{name}-logs")),
            filter: "warn".into(),
        },
    }
}

#[derive(Default)]
struct Owned {
    readers: Vec<Arc<AsterDocumentReader>>,
    controls: Vec<Arc<AsterDaemonControl>>,
    ipc: Vec<DaemonClient>,
    clients: Vec<(Client, bool)>,
    daemons: Vec<Daemon>,
    cleanup: Vec<String>,
}
impl Owned {
    async fn connect(&mut self, config: &DaemonConfig) -> Result<Arc<AsterDaemonControl>> {
        let control =
            AsterDaemonControl::connect(need(config.socket.to_str())?.into(), WORKSPACE.into())
                .await?;
        self.controls.push(control.clone());
        Ok(control)
    }
    async fn reader(
        &mut self,
        library: Arc<AsterLibrary>,
        item_id: &str,
    ) -> Result<Arc<AsterDocumentReader>> {
        // Acquisition is never dropped by a timeout; the resulting owner is retained before observing it.
        let reader = library.open_document(item_id.into()).await?;
        self.readers.push(reader.clone());
        Ok(reader)
    }
    async fn close(&mut self) {
        while let Some(reader) = self.readers.pop() {
            closed("reader", reader.close(), &mut self.cleanup).await;
        }
        while let Some(control) = self.controls.pop() {
            closed("FFI library", control.close(), &mut self.cleanup).await;
        }
        while let Some(ipc) = self.ipc.pop() {
            closed("IPC client", ipc.close(), &mut self.cleanup).await;
        }
        while let Some((client, direct)) = self.clients.pop() {
            closed(
                "platform client",
                async {
                    let acknowledged = client.close().await;
                    check(!direct || acknowledged, "direct client did not close")?;
                    check(
                        client.stats.calls.load(Ordering::Acquire) == 0
                            && client.stats.watches.load(Ordering::Acquire) == 0,
                        "client did not drain",
                    )
                },
                &mut self.cleanup,
            )
            .await;
        }
        while let Some(daemon) = self.daemons.pop() {
            let socket = daemon.address().socket;
            closed("daemon", daemon.close(), &mut self.cleanup).await;
            if socket.exists() {
                self.cleanup.push("daemon socket survived close".into());
            }
        }
    }
}

async fn closed<E: Display>(
    name: &str,
    future: impl Future<Output = std::result::Result<(), E>>,
    failures: &mut Vec<String>,
) {
    tokio::pin!(future);
    let result = match tokio::time::timeout(CLOSE, &mut future).await {
        Ok(result) => result,
        Err(_) => {
            failures.push(format!("{name}: close exceeded 10s"));
            // A late close is a failure, but the same owned close must still complete.
            future.await
        }
    };
    if let Err(error) = result {
        failures.push(format!("{name}: {error}"));
    }
}

async fn published(library: &AsterLibrary, project: &str) -> Result<LibrarySource> {
    tokio::time::timeout(BODY, async {
        loop {
            let page = library.sources(project.into(), String::new(), 64).await?;
            if let Some(source) = page
                .entries
                .into_iter()
                .find(|source| source.status == LibrarySourceStatus::Ready)
            {
                return Ok(source);
            }
            tokio::time::sleep(POLL).await;
        }
    })
    .await?
}
async fn readable(
    reader: &AsterDocumentReader,
    text: &str,
    version: &[DocumentPeerVersion],
) -> Result<()> {
    tokio::time::timeout(BODY, async {
        let mut states = reader.states();
        while let Some(state) = states.next().await {
            let state = state?;
            check(
                state.document.error.is_none(),
                "reader reported a document error",
            )?;
            if let Some(body) = state.document.body
                && body.availability == DocumentBodyAvailability::Ready
            {
                check(body.selected, "FFI open did not select the daemon body")?;
                // Initialization and later raw pages may be observed separately.
                // Only the complete expected bytes AND version satisfy this read.
                if body.text.as_deref() == Some(text) && body.version == version {
                    return Ok(());
                }
            }
        }
        Err(io::Error::other("reader ended before the body arrived").into())
    })
    .await?
}
fn denied<T>(result: std::result::Result<T, ConnectError>, code: ErrorCode) -> Result<()> {
    match result {
        Err(error) if error.code == code => Ok(()),
        Err(error) => Err(io::Error::other(format!(
            "SelectBody returned {:?}, expected {code:?}",
            error.code
        ))
        .into()),
        Ok(_) => Err(io::Error::other(format!("SelectBody accepted; expected {code:?}")).into()),
    }
}

async fn exercise(root: &Path, owned: &mut Owned) -> Result<()> {
    let source_root = root.join("publisher-root");
    fs::create_dir(&source_root)?;
    let text = format!(
        "# Reader contract\n{}\n中文结尾\n",
        "0123456789abcdef".repeat(65_536)
    );
    check(text.len() > 1024 * 1024, "contract body must exceed 1 MiB")?;
    fs::write(source_root.join("remote.md"), &text)?;
    let rcgen::CertifiedKey { cert, signing_key } =
        rcgen::generate_simple_self_signed(vec!["localhost".into(), "127.0.0.1".into()])?;
    private(&root.join("certificate"), cert.pem())?;
    private(&root.join("key"), signing_key.serialize_pem())?;
    private(&root.join("token"), TOKEN)?;
    let mut publisher_config = configuration(root, "publisher");
    publisher_config.lan = Some(EndpointConfig {
        listen: "127.0.0.1:0".parse()?,
        access: NetworkAccess::Tls {
            certificate_file: root.join("certificate"),
            private_key_file: root.join("key"),
            token_file: root.join("token"),
        },
    });
    Daemon::initialize(&publisher_config).await?;
    let publisher = Daemon::open(publisher_config.clone()).await?;
    let publisher_address = publisher.address();
    let direct = publisher.platform_client();
    owned.clients.push((direct.clone(), true));
    owned.daemons.push(publisher);
    let publisher_control = owned.connect(&publisher_config).await?;
    let project = publisher_control
        .register_project(
            "project".into(),
            "Remote project".into(),
            need(source_root.to_str())?.into(),
        )
        .await?;
    check(
        publisher_control.can_manage_project(project.clone()),
        "local project lost its management capability",
    )?;
    publisher_control
        .select(
            project.project_id.clone(),
            "remote.md".into(),
            LibrarySelectionKind::File,
        )
        .await?;
    let source = published(&publisher_control.library(), &project.item_id).await?;
    let local = publisher_control
        .local_sources(project.project_id.clone(), String::new(), 64)
        .await?;
    check(
        local
            .entries
            .iter()
            .any(|row| row.item_id.as_deref() == Some(source.item_id.as_str())),
        "original local publishing is no longer manageable",
    )?;
    let key = ItemBodyKey {
        space: ItemSpaceKey {
            app_id: "aster".into(),
            workspace_id: WORKSPACE.into(),
        },
        item_id: source.item_id.clone(),
    };
    let original = direct.item_body_get(key.clone()).await?;
    check(
        original.text.as_deref() == Some(text.as_str()),
        "publisher body differs",
    )?;
    let version = &original.state.applied_version;
    // A real ordinary document is replicated only as organization data; it is a negative source case.
    let ordinary = aster_core::create_document(
        direct.clone(),
        WORKSPACE.into(),
        "ordinary".into(),
        "Not published".into(),
    )
    .await?;

    let origin = format!("https://{}", need(publisher_address.lan)?);
    let network = Client::peer(&origin, &cert.pem(), TOKEN)?;
    owned.clients.push((network.clone(), false));
    let (transport, config) = need(network.connection())?;
    denied(
        wire::SourceControlClient::new(transport, config)
            .select_body(wire::SelectBodyRequest {
                workspace: WORKSPACE.into(),
                item_id: source.item_id.clone(),
                ..Default::default()
            })
            .await,
        ErrorCode::Unimplemented,
    )?;

    // The cloud configuration slot points to a real local TLS peer, not a deployed cloud fixture.
    let mut reader_config = configuration(root, "reader");
    reader_config.cloud = Some(CloudConfig {
        origin,
        node_id: publisher_address.node_id.clone(),
        trusted_certificate_file: Some(root.join("certificate")),
        token_file: root.join("token"),
        publisher_token_file: None,
        ssh_loopback: false,
    });
    Daemon::initialize(&reader_config).await?;
    let daemon = Daemon::open(reader_config.clone()).await?;
    let reader_node = daemon.address().node_id;
    let route = daemon.cloud_states();
    owned.daemons.push(daemon);
    check(
        reader_node != publisher_address.node_id,
        "reader reused publisher identity",
    )?;
    let mut route = need(route)?;
    tokio::time::timeout(ROUTE, async {
        while let Some(state) = route.next().await {
            check(
                !matches!(state.phase, RoutePhase::Failed | RoutePhase::Closed),
                "reader route failed",
            )?;
            if state.phase == RoutePhase::Connected {
                return check(
                    state.connected_node_id.as_deref() == Some(publisher_address.node_id.as_str()),
                    "reader route connected to another node",
                );
            }
        }
        Err(io::Error::other("route stream ended").into())
    })
    .await??;
    drop(route);
    let control = owned.connect(&reader_config).await?;
    let library = control.library();
    let ipc =
        DaemonClient::connect_ipc(need(reader_config.socket.to_str())?, WORKSPACE.into()).await?;
    owned.ipc.push(ipc.clone());
    let client = ipc.platform_client();
    let remote_project = tokio::time::timeout(BODY, async {
        loop {
            if let Some(value) = library
                .projects(String::new(), 64)
                .await?
                .entries
                .into_iter()
                .find(|value| value.item_id == project.item_id)
            {
                return Ok::<_, Box<dyn Error + Send + Sync>>(value);
            }
            tokio::time::sleep(POLL).await;
        }
    })
    .await??;
    let replicated = published(&library, &remote_project.item_id).await?;
    check(
        replicated.item_id == source.item_id
            && replicated.source_node_id == publisher_address.node_id,
        "replicated SourceDTO identity differs",
    )?;
    check(
        !control.can_manage_project(remote_project.clone()),
        "remote project incorrectly grants management",
    )?;
    check(
        !ipc.can_manage_project(&aster_client::ProjectRef {
            project_id: remote_project.project_id.clone(),
            execution_node_id: remote_project.execution_node_id.clone(),
            title: remote_project.title.clone(),
            item_id: remote_project.item_id.clone(),
        }),
        "typed client incorrectly grants remote management",
    )?;
    check(
        control.selections().await?.is_empty(),
        "reader has local source selections",
    )?;
    check(
        matches!(control.local_sources(remote_project.project_id.clone(), String::new(), 64).await,
        Err(AsterError::Failure { code, .. }) if code == "NotFound"),
        "remote local-source error was suppressed",
    )?;
    let before = client.item_body_get(key.clone()).await?;
    check(
        !before.state.selected
            && before.state.availability == ItemBodyAvailability::NotLoaded
            && before.text.is_none(),
        "fresh reader already had a selected/cached body",
    )?;

    let request = wire::SelectBodyRequest {
        workspace: WORKSPACE.into(),
        item_id: source.item_id.clone(),
        ..Default::default()
    };
    let (transport, config) = need(client.connection())?;
    let rpc = wire::SourceControlClient::new(transport.clone(), config.clone());
    let mut wrong_scope = request.clone();
    wrong_scope.workspace = "other-workspace".into();
    denied(
        rpc.select_body(wrong_scope).await,
        ErrorCode::PermissionDenied,
    )?;
    for (header, value) in [
        ("x-weft-remote", "https://example.invalid"),
        ("x-weft-pair", "aster/reader/pair"),
    ] {
        let forwarded = wire::SourceControlClient::new(
            transport.clone(),
            config.clone().with_default_header(header, value),
        );
        denied(
            forwarded.select_body(request.clone()).await,
            ErrorCode::PermissionDenied,
        )?;
    }
    denied(
        client
            .item_body_select(SelectItemBody {
                key: key.clone(),
                selected: true,
            })
            .await,
        ErrorCode::PermissionDenied,
    )?;
    check(
        client.item_body_get(key.clone()).await? == before,
        "rejected request changed reader body selection/state",
    )?;
    tokio::time::timeout(BODY, async {
        loop {
            match client
                .item_get(GetItem {
                    space: ordinary.key.space.clone(),
                    item_id: ordinary.key.item_id.clone(),
                })
                .await
            {
                Ok(_) => return Ok(()),
                Err(error) if error.code == ErrorCode::NotFound => tokio::time::sleep(POLL).await,
                Err(error) => return Err(error),
            }
        }
    })
    .await??;
    let ordinary_before = client.item_body_get(ordinary.key.clone()).await?;
    denied(
        ipc.select_body(ordinary.key.item_id.clone()).await,
        ErrorCode::NotFound,
    )?;
    check(
        client.item_body_get(ordinary.key.clone()).await? == ordinary_before
            && !ordinary_before.state.selected,
        "non-published body selection changed",
    )?;
    match library
        .clone()
        .open_document(ordinary.key.item_id.clone())
        .await
    {
        Err(AsterError::Failure { code, .. }) if code == "NotFound" => {}
        Ok(reader) => {
            owned.readers.push(reader);
            return Err(io::Error::other("FFI accepted a non-published document").into());
        }
        Err(error) => return Err(error.into()),
    }

    // Only the FFI open performs the successful SelectBody; no manifests/body pages are copied by this test.
    let reader = owned.reader(library.clone(), &source.item_id).await?;
    readable(&reader, &text, version).await?;
    let received = client.item_body_get(key.clone()).await?;
    check(
        received.text == original.text
            && received.state.applied_version == original.state.applied_version,
        "real body synchronization did not retain bytes/version",
    )?;
    ipc.select_body(source.item_id.clone()).await?;
    check(
        client.item_body_get(key.clone()).await? == received,
        "repeated selection changed the cached body",
    )?;
    owned.close().await;
    check(owned.cleanup.is_empty(), "close failed before reopening")?;
    check(
        !publisher_control.can_manage_project(project.clone()),
        "closed FFI control still grants management",
    )?;

    // Same reader database, publisher stopped, route disabled. Nothing is seeded or reinitialized.
    reader_config.cloud = None;
    let reopened = Daemon::open(reader_config.clone()).await?;
    let reopened_node = reopened.address().node_id;
    owned.daemons.push(reopened);
    check(
        reopened_node == reader_node,
        "reader identity changed after reopening",
    )?;
    let control = owned.connect(&reader_config).await?;
    check(
        !control.can_manage_project(remote_project),
        "reopen changed remote project ownership",
    )?;
    let ipc =
        DaemonClient::connect_ipc(need(reader_config.socket.to_str())?, WORKSPACE.into()).await?;
    owned.ipc.push(ipc.clone());
    let restored = ipc.platform_client().item_body_get(key).await?;
    check(
        restored == received,
        "persisted body/selection/version changed after reopening",
    )?;
    check(
        control.selections().await?.is_empty(),
        "reader acquired a filesystem source",
    )?;
    let reader = owned.reader(control.library(), &source.item_id).await?;
    readable(&reader, &text, version).await
}

#[tokio::test]
async fn fresh_daemon_reader_selects_remote_publication_over_uds_and_reopens_offline() {
    let directory = tempfile::Builder::new()
        .prefix("reader-")
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir_in("/tmp")
        .expect("private contract directory");
    let root = directory
        .path()
        .canonicalize()
        .expect("contract directory identity");
    let mut owned = Owned::default();
    let first = exercise(&root, &mut owned).await;
    owned.close().await;
    assert!(
        first.is_ok() && owned.cleanup.is_empty(),
        "first_error={first:?}; cleanup={:?}",
        owned.cleanup
    );
}

#[tokio::test]
async fn workspace_requires_reopen_only_when_the_daemon_identity_changes() -> Result<()> {
    async fn seed(daemon: &Daemon, title: &str) -> Result<String> {
        let client = daemon.platform_client();
        let repo = aster_core::conversation::Conversations::new(client.clone(), WORKSPACE.into())?;
        repo.install_schema().await?;
        let row = repo
            .create_conversation(
                "create",
                title.into(),
                "project".into(),
                daemon.address().node_id,
            )
            .await?;
        client.close().await;
        Ok(row.conversation.item_id)
    }

    async fn refresh(window: &AsterConversationWindow) -> Result<ChatWindowState> {
        window.refresh();
        let mut states = window.states();
        tokio::time::timeout(ROUTE, async {
            loop {
                let frame = need(states.next().await)??;
                check(!frame.closed, "refresh closed the conversation window")?;
                check(
                    frame.selected.is_none(),
                    "a conversation was unexpectedly selected",
                )?;
                if !frame.loading {
                    return Ok(frame);
                }
            }
        })
        .await?
    }

    async fn wait_phase(
        states: &mut rust_runtime::BoxStream<
            'static,
            std::result::Result<LibraryWorkspaceState, AsterError>,
        >,
        phase: LibraryConnectionPhase,
    ) -> Result<LibraryWorkspaceState> {
        tokio::time::timeout(ROUTE, async {
            loop {
                let frame = need(states.next().await)??;
                check(
                    !frame.closed,
                    "workspace closed before its host requested cleanup",
                )?;
                check(
                    frame.requires_reopen
                        == (frame.connection.phase == LibraryConnectionPhase::Failed),
                    "only a terminal failure should require reopening the library",
                )?;
                if frame.connection.phase == phase {
                    return Ok(frame);
                }
                if phase == LibraryConnectionPhase::Failed {
                    check(
                        frame.connection.phase != LibraryConnectionPhase::Connected,
                        "workspace adopted a different node",
                    )?;
                }
            }
        })
        .await?
    }

    let directory = tempfile::Builder::new()
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir_in("/tmp")?;
    let root = directory.path().canonicalize()?;
    let original = configuration(&root, "original");
    let mut replacement = configuration(&root, "replacement");
    replacement.socket = original.socket.clone();
    Daemon::initialize(&original).await?;
    Daemon::initialize(&replacement).await?;
    let mut owned = Owned::default();
    let result: Result<()> = async {
        let daemon = Daemon::open(original.clone()).await?;
        let node = daemon.address().node_id;
        owned.daemons.push(daemon);
        let control = owned.connect(&original).await?;
        let library = control.library();
        let view = library.conversations()?;
        let window = view.window()?;
        let workspace = library.clone().workspace()?;
        let mut states = workspace.states();
        wait_phase(&mut states, LibraryConnectionPhase::Connected).await?;

        need(owned.daemons.pop())?.close().await?;
        wait_phase(&mut states, LibraryConnectionPhase::Reconnecting).await?;
        check(
            !window.current().closed,
            "disconnect closed sibling conversations",
        )?;
        let restarted = Daemon::open(original).await?;
        let original_chat = seed(&restarted, "Original").await?;
        owned.daemons.push(restarted);
        wait_phase(&mut states, LibraryConnectionPhase::Connected).await?;
        let recovered = refresh(&window).await?;
        check(
            recovered.error.is_none()
                && recovered.conversations.len() == 1
                && recovered.conversations[0].item_id == original_chat,
            "the window could not read the restarted original node",
        )?;

        need(owned.daemons.pop())?.close().await?;
        wait_phase(&mut states, LibraryConnectionPhase::Reconnecting).await?;
        let other = Daemon::open(replacement).await?;
        check(
            other.address().node_id != node,
            "fixture reused the same node",
        )?;
        let foreign = seed(&other, "Replacement only").await?;
        check(
            foreign != original_chat,
            "fixture reused the conversation identity",
        )?;
        owned.daemons.push(other);
        let failed = wait_phase(&mut states, LibraryConnectionPhase::Failed).await?;
        check(
            need(failed.connection.error)?.code == "FailedPrecondition",
            "the identity failure was lost",
        )?;
        check(
            tokio::time::timeout(CLOSE, states.next()).await?.is_none(),
            "workspace emitted after terminal failure",
        )?;
        check(
            !window.current().closed,
            "a workspace observation closed its sibling",
        )?;
        let rejected = refresh(&window).await?;
        check(
            rejected
                .conversations
                .iter()
                .all(|row| row.item_id != foreign),
            "the old window adopted the replacement node's conversations",
        )?;
        check(
            need(rejected.error)?.code == "FailedPrecondition",
            "window refresh lost the identity failure",
        )?;
        check(
            matches!(view.page(String::new(), 64).await,
                Err(AsterError::Failure { code, .. }) if code == "FailedPrecondition"),
            "conversation pagination adopted the replacement node",
        )?;
        check(
            matches!(tokio::time::timeout(ROUTE, view.changes().next()).await?,
                Some(Err(AsterError::Failure { code, .. })) if code == "FailedPrecondition"),
            "conversation watch adopted the replacement node",
        )?;
        control.close().await?;
        check(
            window.current().closed,
            "library close did not drain its conversation window",
        )
    }
    .await;
    owned.close().await;
    check(owned.cleanup.is_empty(), "daemon cleanup failed")?;
    result
}

#[tokio::test]
async fn source_draft_and_deselection_use_only_the_current_local_workspace() -> Result<()> {
    let directory = tempfile::Builder::new()
        .prefix("draft-")
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir_in("/tmp")?;
    let root = directory.path().canonicalize()?;
    let files = root.join("published");
    fs::create_dir(&files)?;
    fs::write(files.join("example.txt"), "synthetic publication")?;
    let config = configuration(&root, "draft");
    Daemon::initialize(&config).await?;
    let mut owned = Owned::default();
    owned.daemons.push(Daemon::open(config.clone()).await?);
    let result: Result<()> = async {
        let control = owned.connect(&config).await?;
        let workspace = control.library().workspace()?;
        let mut states = workspace.states();
        let project = control
            .publish(
                AsterSourceDraft::new(),
                "Local project".into(),
                need(files.to_str())?.into(),
                "example.txt".into(),
                LibrarySelectionKind::File,
            )
            .await?;
        let selected = tokio::time::timeout(ROUTE, async {
            loop {
                let state = need(states.next().await)??;
                if state.can_manage
                    && state.project.as_ref() == Some(&project)
                    && !state.sources.entries.is_empty()
                    && let Some(active) = state.selections.iter().find(|s| s.selected)
                {
                    return Ok::<_, Box<dyn Error + Send + Sync>>(active.id.clone());
                }
            }
        })
        .await??;
        workspace.select_project(None);
        check(
            control.stop_publishing(selected.clone()).await.is_err(),
            "stale selection could stop publication",
        )?;
        check(
            control.selections().await?.iter().any(|s| s.selected),
            "stale selection changed the source",
        )?;
        workspace.select_project(Some(project.item_id));
        tokio::time::timeout(ROUTE, async {
            loop {
                let state = need(states.next().await)??;
                if state.can_manage && state.selections.iter().any(|s| s.selected) {
                    return Ok::<_, Box<dyn Error + Send + Sync>>(());
                }
            }
        })
        .await??;
        control.stop_publishing(selected).await?;
        check(
            control.selections().await?.iter().all(|s| !s.selected),
            "explicit stop failed",
        )
    }
    .await;
    owned.close().await;
    check(owned.cleanup.is_empty(), "daemon cleanup failed")?;
    result
}
