#![cfg(all(unix, not(target_os = "ios"), not(target_arch = "wasm32")))]
mod common;
#[path = "support/source_changes.rs"]
mod source_changes;
use aster_client::{DaemonClient, SelectionKind, SourceProblem, SourceStatus};
use aster_host::{Daemon, EndpointConfig, NetworkAccess};
use common::*;
use futures::StreamExt;
use std::{
    fs,
    os::unix::fs::{MetadataExt, PermissionsExt, symlink},
    time::Duration,
};
use weft_core::{ErrorCode, client::Client, items::ItemBodyKey, peer::PeerScope};

#[tokio::test]
async fn ipc_publisher_persists_identity_and_last_good_body_across_restart() {
    let fixture = Fixture::new();
    fs::write(fixture.root.join("read me.md"), "你好 from the real source").unwrap();
    let (daemon, client) = fixture.start().await;
    let body_observer = daemon.body_sync_queue_observer();
    let body_window = body_observer.begin_window().unwrap();
    let project = client
        .register_project(
            "register".into(),
            "Project".into(),
            fixture.root.to_str().unwrap().into(),
        )
        .await
        .unwrap();
    let again = client
        .register_project(
            "register".into(),
            "Project".into(),
            fixture.root.to_str().unwrap().into(),
        )
        .await
        .unwrap();
    assert_eq!(again, project);
    assert_eq!(
        client
            .register_project(
                "register".into(),
                "Changed payload".into(),
                fixture.root.to_str().unwrap().into()
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::Aborted
    );
    let selection = client
        .select(
            project.project_id.clone(),
            "read me.md".into(),
            SelectionKind::File,
        )
        .await
        .unwrap();
    let source = sources(&client, &project.item_id, 1).await.remove(0);
    let key = ItemBodyKey {
        space: client.catalog().space(),
        item_id: source.item_id.clone(),
    };
    let body = client
        .platform_client()
        .item_body_get(key.clone())
        .await
        .unwrap();
    assert_eq!(body.text.as_deref(), Some("你好 from the real source"));
    assert_eq!(
        fs::read_to_string(fixture.root.join("read me.md")).unwrap(),
        "你好 from the real source"
    );
    client.deselect(selection.id).await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let page = client
                .catalog()
                .sources(project.item_id.clone(), String::new(), 64)
                .await
                .unwrap();
            if page.entries[0].status == SourceStatus::Deselected {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    client.close().await.unwrap();
    client.close().await.unwrap();
    let socket = daemon.address().socket;
    daemon.close().await.unwrap();
    assert!(!socket.exists());
    let final_body = body_observer.snapshot();
    assert_eq!(
        final_body.lifecycle,
        weft_core::BodySyncQueueLifecycle::Drained
    );
    assert_eq!(final_body.resident.total(), 0);
    assert_eq!(final_body.total_high_water, 0); // Local Publisher work is not body sync.
    assert_eq!(
        body_window.snapshot().state,
        weft_core::BodySyncWindowState::OwnerDrained
    );
    drop(daemon);
    assert_eq!(body_observer.snapshot(), final_body);
    let daemon = Daemon::open(fixture.config.clone()).await.unwrap();
    let client = fixture.connect(&daemon).await;
    assert_eq!(
        client
            .register_project(
                "register".into(),
                "Project".into(),
                fixture.root.to_str().unwrap().into()
            )
            .await
            .unwrap(),
        project
    );
    let page = client
        .catalog()
        .sources(project.item_id, String::new(), 64)
        .await
        .unwrap();
    assert_eq!(page.entries[0].source_id, source.source_id);
    assert_eq!(page.entries[0].item_id, source.item_id);
    assert_eq!(
        client
            .platform_client()
            .item_body_get(key)
            .await
            .unwrap()
            .text,
        body.text
    );
    client.close().await.unwrap();
    daemon.close().await.unwrap();
}

#[tokio::test]
async fn first_publication_failure_has_a_typed_local_invalidation_and_no_body() {
    let fixture = Fixture::new();
    fs::write(fixture.root.join("binary.txt"), b"hello\0not text").unwrap();
    let (daemon, client) = fixture.start().await;
    let project = client
        .register_project(
            "failure".into(),
            "Failure".into(),
            fixture.root.to_str().unwrap().into(),
        )
        .await
        .unwrap();
    let mut changes = client.source_changes();
    assert_eq!(changes.next().await.unwrap().unwrap().revision, 0);
    client
        .select(
            project.project_id.clone(),
            "binary.txt".into(),
            SelectionKind::File,
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            changes.next().await.unwrap().unwrap();
            let page = client
                .local_sources(project.project_id.clone(), String::new(), 64)
                .await
                .unwrap();
            if let Some(source) = page.entries.first()
                && matches!(source.status, SourceStatus::Failed(_))
            {
                assert!(source.item_id.is_none());
                assert_eq!(source.status, SourceStatus::Failed(SourceProblem::Binary));
                break;
            }
        }
    })
    .await
    .unwrap();
    assert!(
        client
            .catalog()
            .sources(project.item_id, String::new(), 64)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    client.close().await.unwrap();
    assert!(changes.next().await.is_none());
    daemon.close().await.unwrap();
}

#[tokio::test]
async fn daemon_rejects_implicit_initialization_wrong_scope_and_source_escape() {
    let fixture = Fixture::new();
    assert!(Daemon::open(fixture.config.clone()).await.is_err());
    let (daemon, client) = fixture.start().await;
    assert!(
        DaemonClient::connect_ipc(
            daemon.address().socket.to_str().unwrap(),
            "another-workspace".into()
        )
        .await
        .is_err()
    );
    let project = client
        .register_project(
            "paths".into(),
            "Paths".into(),
            fixture.root.to_str().unwrap().into(),
        )
        .await
        .unwrap();
    let outside = fixture.directory.path().join("outside.md");
    fs::write(&outside, "must remain private").unwrap();
    symlink(&outside, fixture.root.join("link.md")).unwrap();
    for path in ["../outside.md", "link.md"] {
        assert!(
            client
                .select(project.project_id.clone(), path.into(), SelectionKind::File)
                .await
                .is_err()
        );
    }
    assert!(client.selections().await.unwrap().is_empty());
    assert!(
        daemon.pull_relay_page(0).await.is_err(),
        "unconfigured relay must fail explicitly"
    );
    assert_eq!(
        fs::metadata(daemon.address().socket).unwrap().mode() & 0o777,
        0o600
    );
    assert!(
        Daemon::open(fixture.config.clone()).await.is_err(),
        "one database/socket owner"
    );
    client.close().await.unwrap();
    daemon.close().await.unwrap();
    let shared = fixture.directory.path().join("shared");
    fs::create_dir(&shared).unwrap();
    fs::set_permissions(&shared, fs::Permissions::from_mode(0o755)).unwrap();
    let mut invalid = fixture.config.clone();
    invalid.socket = shared.join("ipc.sock");
    assert!(Daemon::open(invalid).await.is_err());
}

#[tokio::test]
async fn dropping_close_future_keeps_owned_shutdown_and_watch_cleanup_running() {
    let fixture = Fixture::new();
    let (daemon, client) = fixture.start().await;
    let queue = daemon.publisher_queue_observer();
    let retained = daemon.publisher_queue_observer();
    assert!(!queue.snapshot().closed);
    let window = queue.start_window().unwrap();
    assert!(retained.start_window().is_none());
    let mut changes = client.source_changes();
    changes.next().await.unwrap().unwrap();
    let mut close = Box::pin(daemon.close());
    assert!(futures::poll!(close.as_mut()).is_pending());
    drop(close);
    tokio::time::timeout(Duration::from_secs(10), daemon.close())
        .await
        .unwrap()
        .unwrap();
    assert!(client.selections().await.is_err());
    client.close().await.unwrap();
    assert!(changes.next().await.is_none());
    daemon.close().await.unwrap();
    let closed = queue.snapshot();
    assert!(closed.closed);
    assert_eq!(closed.resident, 0);
    assert_eq!(closed.enqueued, closed.dequeued + closed.discarded_on_close);
    drop(daemon);
    assert_eq!(retained.snapshot(), closed);
    assert_eq!(window.finish().current, closed);
    // A live observer of the old instance cannot retain its database/socket.
    let reopened = Daemon::open(fixture.config.clone()).await.unwrap();
    assert!(!reopened.publisher_queue_observer().snapshot().closed);
    assert_eq!(retained.snapshot(), closed);
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn describe_reconnect_preserves_identity_and_rejects_a_different_database() {
    let mut fixture = Fixture::new();
    let (daemon, client) = fixture.start().await;
    let original = client.info();
    daemon.close().await.unwrap();
    let daemon = Daemon::open(fixture.config.clone()).await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Ok(info) = client.describe().await {
                assert_eq!(info, original);
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    daemon.close().await.unwrap();
    fixture.config.database = fixture.directory.path().join("different.db");
    Daemon::initialize(&fixture.config).await.unwrap();
    let replacement = Daemon::open(fixture.config.clone()).await.unwrap();
    assert_ne!(replacement.address().node_id, original.node_id);
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Err(error) = client.describe().await
                && error.code == ErrorCode::FailedPrecondition
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        client.info(),
        original,
        "a probe must never replace the frozen node identity"
    );
    client.close().await.unwrap();
    replacement.close().await.unwrap();
}

#[tokio::test]
async fn authenticated_lan_has_identity_and_documents_but_no_source_control() {
    let mut fixture = Fixture::new();
    let rcgen::CertifiedKey { cert, signing_key } =
        rcgen::generate_simple_self_signed(vec!["localhost".into(), "127.0.0.1".into()]).unwrap();
    let certificate = fixture.directory.path().join("cert.pem");
    let key = fixture.directory.path().join("key.pem");
    let token = fixture.directory.path().join("token");
    write_private(&certificate, cert.pem());
    write_private(&key, signing_key.serialize_pem());
    write_private(&token, "contract-token-012345678901234567890123456789");
    fixture.config.lan = Some(EndpointConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        access: NetworkAccess::Tls {
            certificate_file: certificate,
            private_key_file: key,
            token_file: token,
        },
    });
    let (daemon, local) = fixture.start().await;
    let origin = format!("https://{}", daemon.address().lan.unwrap());
    let client = Client::peer(
        &origin,
        &cert.pem(),
        "contract-token-012345678901234567890123456789",
    )
    .unwrap();
    let scope = PeerScope {
        app_id: "aster".into(),
        workspace_id: fixture.config.workspace.clone(),
    };
    assert_eq!(
        client.peer_identity(scope.clone()).await.unwrap().node_id,
        daemon.address().node_id
    );
    assert!(
        daemon
            .address()
            .bonjour_txt
            .unwrap()
            .windows(4)
            .any(|v| v == b"app=")
    );
    let bad = Client::peer(
        &origin,
        &cert.pem(),
        "wrong-contract-token-01234567890123456789012",
    )
    .unwrap();
    assert!(bad.peer_identity(scope).await.is_err());
    let (transport, config) = client.connection().unwrap();
    let control =
        aster_client::proto::aster::documents::v1::SourceControlClient::new(transport, config);
    assert!(
        control
            .describe(aster_client::proto::aster::documents::v1::Scope {
                workspace: fixture.config.workspace.clone(),
                ..Default::default()
            })
            .await
            .is_err()
    );
    let (transport, config) = local.platform_client().connection().unwrap();
    let forwarded = aster_client::proto::aster::documents::v1::SourceControlClient::new(
        transport,
        config.with_default_header("x-weft-remote", "https://example.invalid"),
    );
    assert!(
        forwarded
            .describe(aster_client::proto::aster::documents::v1::Scope {
                workspace: fixture.config.workspace.clone(),
                ..Default::default()
            })
            .await
            .is_err()
    );
    bad.close().await;
    client.close().await;
    local.close().await.unwrap();
    daemon.close().await.unwrap();
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn macos_bonjour_close_observer_cancellation_drains_and_reopens_incarnation() {
    let mut fixture = Fixture::new();
    let rcgen::CertifiedKey { cert, signing_key } =
        rcgen::generate_simple_self_signed(vec!["localhost".into(), "127.0.0.1".into()]).unwrap();
    let certificate = fixture.directory.path().join("bonjour-cert.pem");
    let key = fixture.directory.path().join("bonjour-key.pem");
    let token = fixture.directory.path().join("bonjour-token");
    let bearer = "bonjour-contract-token-01234567890123456789";
    write_private(&certificate, cert.pem());
    write_private(&key, signing_key.serialize_pem());
    write_private(&token, bearer);
    fixture.config.lan = Some(EndpointConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        access: NetworkAccess::Tls {
            certificate_file: certificate,
            private_key_file: key,
            token_file: token,
        },
    });
    Daemon::initialize(&fixture.config).await.unwrap();
    let mut previous = None;
    for _ in 0..2 {
        // On macOS open waits for the actual DNS-SD Add callback. No test
        // publication path replaces the production publisher here.
        let daemon = Daemon::open(fixture.config.clone()).await.unwrap();
        let address = daemon.address();
        let lan = address.lan.unwrap();
        assert_ne!(lan.port(), 0);
        let client = Client::peer(&format!("https://{lan}"), &cert.pem(), bearer).unwrap();
        let scope = PeerScope {
            app_id: "aster".into(),
            workspace_id: fixture.config.workspace.clone(),
        };
        let identity = client.peer_identity(scope.clone()).await.unwrap();
        assert_eq!(identity.node_id, address.node_id);
        let mut expected = Vec::new();
        for (key, value) in [
            ("app", &identity.app_id),
            ("workspace", &identity.workspace_id),
            ("node", &identity.node_id),
            ("generation", &identity.service_generation),
        ] {
            let entry = format!("{key}={value}");
            expected.push(u8::try_from(entry.len()).unwrap());
            expected.extend_from_slice(entry.as_bytes());
        }
        assert_eq!(address.bonjour_txt.as_deref(), Some(expected.as_slice()));
        if let Some((node, generation)) = previous {
            assert_eq!(identity.node_id, node);
            assert_ne!(identity.service_generation, generation);
        }
        previous = Some((identity.node_id, identity.service_generation));
        let mut close = Box::pin(daemon.close());
        assert!(futures::poll!(close.as_mut()).is_pending());
        drop(close);
        // This is only an observer; it does not issue a second stop request.
        tokio::time::timeout(Duration::from_secs(10), daemon.wait_stopped())
            .await
            .unwrap()
            .unwrap();
        assert!(!address.socket.exists());
        assert!(client.peer_identity(scope).await.is_err());
        let listener = tokio::net::TcpListener::bind(lan).await.unwrap();
        drop(listener);
        daemon.close().await.unwrap();
        client.close().await;
    }
}
