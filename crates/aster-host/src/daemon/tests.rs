//! Exercise the production supervisor with real SQLite, UDS and TLS listeners.
//! Only the private DNS-SD function table injects deterministic responder faults.
use super::*;
use crate::{
    EndpointConfig, LoggingConfig, NetworkAccess,
    bonjour::tests::{Contract, Mode},
};
use std::{fs, os::unix::fs::PermissionsExt, time::Duration};
use weft_core::{ErrorCode, peer::PeerScope};

const LIMIT: Duration = Duration::from_secs(10);
const TOKEN: &str = "bonjour-owner-contract-01234567890123456789";

struct Fixture {
    _directory: tempfile::TempDir,
    config: DaemonConfig,
    certificate: String,
}
impl Fixture {
    async fn new() -> Self {
        let directory = tempfile::Builder::new()
            .permissions(fs::Permissions::from_mode(0o700))
            .tempdir()
            .unwrap();
        let root = directory.path();
        let rcgen::CertifiedKey { cert, signing_key } =
            rcgen::generate_simple_self_signed(vec!["localhost".into(), "127.0.0.1".into()])
                .unwrap();
        let certificate = cert.pem();
        for (name, value) in [
            ("certificate", certificate.clone()),
            ("key", signing_key.serialize_pem()),
            ("token", TOKEN.into()),
        ] {
            fs::write(root.join(name), value).unwrap();
            fs::set_permissions(root.join(name), fs::Permissions::from_mode(0o600)).unwrap();
        }
        let config = DaemonConfig {
            workspace: "bonjour-owner-contracts".into(),
            database: root.join("node.db"),
            socket: root.join("ipc.sock"),
            lan: Some(EndpointConfig {
                listen: "127.0.0.1:0".parse().unwrap(),
                access: NetworkAccess::Tls {
                    certificate_file: root.join("certificate"),
                    private_key_file: root.join("key"),
                    token_file: root.join("token"),
                },
            }),
            cloud: None,
            execution: None,
            logging: LoggingConfig {
                directory: root.join("logs"),
                filter: "info".into(),
            },
        };
        Daemon::initialize(&config).await.unwrap();
        Self {
            _directory: directory,
            config,
            certificate,
        }
    }

    async fn open(&self, contract: &Contract) -> Result<Daemon> {
        tokio::time::timeout(
            LIMIT,
            Daemon::open_inner(self.config.clone(), |port, txt| {
                contract.start_at(port, txt)
            }),
        )
        .await
        .unwrap()
    }
}

#[tokio::test]
async fn bonjour_start_and_async_failure_drain_the_host_and_preserve_the_error() {
    let fixture = Fixture::new().await;
    let failed = Contract::new(Mode::RegisterError, false);
    let error = fixture.open(&failed).await.err().unwrap();
    assert_eq!(error.code, ErrorCode::Unavailable);
    assert!(!fixture.config.socket.exists());

    for event in *b"!-P" {
        let contract = Contract::new(Mode::Normal, false);
        contract.send(b'+');
        let daemon = fixture.open(&contract).await.unwrap();
        let lan = daemon.address().lan.unwrap();
        contract.send(event);
        let error = tokio::time::timeout(LIMIT, daemon.wait_stopped())
            .await
            .unwrap()
            .unwrap_err();
        assert_eq!(error.code, ErrorCode::Unavailable);
        assert_eq!(daemon.close().await.unwrap_err().message, error.message);
        assert_eq!(daemon.close().await.unwrap_err().message, error.message);
        assert!(!fixture.config.socket.exists());
        drop(TcpListener::bind(lan).await.unwrap());
        contract.released();
    }
}

#[tokio::test]
async fn bonjour_withdrawal_and_join_precede_listener_cancel_after_close_observer_drop() {
    let fixture = Fixture::new().await;
    let mut contract = Contract::new(Mode::Normal, true);
    contract.send(b'+');
    let daemon = fixture.open(&contract).await.unwrap();
    let lan = daemon.address().lan.unwrap();
    let client = Client::peer(&format!("https://{lan}"), &fixture.certificate, TOKEN).unwrap();
    let scope = PeerScope {
        app_id: "aster".into(),
        workspace_id: fixture.config.workspace.clone(),
    };
    let identity = client.peer_identity(scope.clone()).await.unwrap();
    let mut closing = Box::pin(daemon.close());
    assert!(futures::poll!(closing.as_mut()).is_pending());
    drop(closing);
    tokio::time::timeout(LIMIT, contract.withdrawing.notified())
        .await
        .unwrap();
    // Deallocation is deliberately gated on the DNS-SD thread. The supervisor
    // must not publish completion or stop its listener while withdrawal runs.
    assert!(daemon.done.completed().is_none());
    assert_eq!(client.peer_identity(scope.clone()).await.unwrap(), identity);
    assert!(TcpListener::bind(lan).await.is_err());
    contract.release();
    tokio::time::timeout(LIMIT, daemon.wait_stopped())
        .await
        .unwrap()
        .unwrap();
    contract.released();
    assert!(!fixture.config.socket.exists());
    assert!(client.peer_identity(scope).await.is_err());
    drop(TcpListener::bind(lan).await.unwrap());
    daemon.close().await.unwrap();
    client.close().await;
}

#[tokio::test]
async fn bonjour_pending_open_observer_drop_withdraws_and_releases_the_host() {
    let fixture = Fixture::new().await;
    let contract = Contract::new(Mode::Normal, false);
    let (started, ready) = tokio::sync::oneshot::channel();
    let mut opening = Box::pin(Daemon::open_inner(fixture.config.clone(), |port, txt| {
        let publisher = contract.start_at(port, txt)?;
        let _ = started.send(publisher.done.clone());
        Ok(publisher)
    }));
    let done = tokio::select! {
        _ = &mut opening => panic!("open must wait for a real Add callback"),
        result = ready => result.unwrap(),
    };
    drop(opening);
    tokio::time::timeout(LIMIT, done.wait())
        .await
        .unwrap()
        .unwrap();
    tokio::time::timeout(LIMIT, async {
        while fixture.config.socket.exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    contract.released();
    // The same database/socket can reopen after the unobserved cleanup. No
    // source or schema reset is needed, and this reopen has no LAN publisher.
    let mut config = fixture.config.clone();
    config.lan = None;
    let reopened = Daemon::open(config).await.unwrap();
    reopened.close().await.unwrap();
}
