#![cfg(all(
    feature = "postgres",
    unix,
    not(target_os = "ios"),
    not(target_arch = "wasm32")
))]
mod common;
use aster_client::{DocumentCatalog, SelectionKind};
use aster_host::{CloudConfig, CloudServer, Daemon, EndpointConfig, NetworkAccess, ServerConfig};
use common::*;
use futures::StreamExt;
use std::{fs, time::Duration};
use weft_core::{
    client::Client,
    items::ItemBodyKey,
    peer::{RouteError, RoutePhase},
    relay::{MAX_RELAY_PAGE_BYTES, MAX_RELAY_PAGE_ENTRIES, RelayEnvelope, RelayTarget},
};

const TOKEN: &str = "isolated-contract-token-01234567890123456789";

fn large_text() -> String {
    let mut output = String::with_capacity(1_100_000);
    let mut seed = 0xface_cafe_1234_5678u64;
    while output.len() < 1024 * 1024 {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        output.push(char::from_u32(0x4e00 + (seed % 20_000) as u32).unwrap());
        output.push(char::from_u32(0x21 + ((seed >> 17) % 90) as u32).unwrap());
    }
    output
}

#[tokio::test]
#[ignore = "requires an isolated WEFT_TEST_DATABASE_URL and exclusive central PostgreSQL queue"]
async fn sqlite_to_postgres_over_connect_survives_both_hosts_and_bounds_unacknowledged_relay() {
    let database =
        std::env::var("WEFT_TEST_DATABASE_URL").expect("explicit isolated PostgreSQL fixture");
    let mut fixture = Fixture::new();
    fixture.config.workspace = format!(
        "s10-{}",
        &blake3::hash(fixture.directory.path().as_os_str().as_encoded_bytes()).to_hex()[..20]
    );
    let token_file = fixture.directory.path().join("token");
    write_private(&token_file, TOKEN);
    let database_file = fixture.directory.path().join("database-url");
    write_private(&database_file, database);
    let cloud_config = ServerConfig {
        execution: None,
        workspace: fixture.config.workspace.clone(),
        database_url_file: database_file,
        endpoint: EndpointConfig {
            listen: "127.0.0.1:0".parse().unwrap(),
            access: NetworkAccess::Loopback {
                token_file: token_file.clone(),
            },
        },
        logging: fixture.config.logging.clone(),
    };
    CloudServer::initialize(&cloud_config).await.unwrap();
    let cloud = CloudServer::open(cloud_config.clone()).await.unwrap();
    let cloud_body = cloud.body_sync_queue_observer();
    let cloud_window = cloud_body.begin_window().unwrap();
    let origin = format!("http://{}", cloud.address());
    fixture.config.cloud = Some(CloudConfig {
        publisher_token_file: None,
        origin: origin.clone(),
        node_id: cloud.node_id(),
        trusted_certificate_file: None,
        token_file,
        ssh_loopback: true,
    });
    let text = large_text();
    assert!(text.len() >= 1024 * 1024);
    fs::write(fixture.root.join("large.md"), &text).unwrap();
    let (daemon, ipc) = fixture.start().await;
    let daemon_body = daemon.body_sync_queue_observer();
    let daemon_window = daemon_body.begin_window().unwrap();
    let mut states = daemon.cloud_states().unwrap();
    tokio::time::timeout(Duration::from_secs(20), async {
        while states.next().await.unwrap().phase != RoutePhase::Connected {}
    })
    .await
    .unwrap();
    assert_ne!(
        daemon.address().node_id,
        cloud.node_id(),
        "cloud owns an independent PG node"
    );
    let project = ipc
        .register_project(
            "cloud-project".into(),
            "Cloud Project".into(),
            fixture.root.to_str().unwrap().into(),
        )
        .await
        .unwrap();
    ipc.select(
        project.project_id.clone(),
        "large.md".into(),
        SelectionKind::File,
    )
    .await
    .unwrap();
    let source = sources(&ipc, &project.item_id, 1).await.remove(0);
    let remote = Client::authenticated_loopback(&origin, TOKEN).unwrap();
    let catalog = DocumentCatalog::new(remote.clone(), fixture.config.workspace.clone()).unwrap();
    let key = ItemBodyKey {
        space: catalog.space(),
        item_id: source.item_id.clone(),
    };
    tokio::time::timeout(Duration::from_secs(40), async {
        loop {
            if remote
                .item_body_get(key.clone())
                .await
                .is_ok_and(|s| s.text.as_deref() == Some(text.as_str()))
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("organization and independent body must both reach PostgreSQL");
    let projects = catalog.projects(String::new(), 64).await.unwrap();
    assert!(
        projects
            .entries
            .iter()
            .any(|p| p.project_id == project.project_id)
    );
    let target = RelayTarget {
        app_id: "aster".into(),
        workspace_id: fixture.config.workspace.clone(),
        node_id: daemon.address().node_id,
    };
    let mut commands = Vec::new();
    for n in 0..(MAX_RELAY_PAGE_ENTRIES + 3) {
        let envelope = RelayEnvelope::new(
            target.clone(),
            format!("command-{n}"),
            vec![7; 16],
            vec![9; 64],
        )
        .unwrap();
        commands.push(envelope.command.clone());
        remote.relay_submit(envelope).await.unwrap();
    }
    let first = daemon.pull_relay_page(0).await.unwrap();
    assert_eq!(first.entries.len(), MAX_RELAY_PAGE_ENTRIES as usize);
    assert!(first.has_more);
    assert!(
        first
            .entries
            .iter()
            .map(|e| {
                e.payload.as_ref().map_or(0, Vec::len) + e.context.as_ref().map_or(0, Vec::len)
            })
            .sum::<usize>()
            <= MAX_RELAY_PAGE_BYTES
    );
    let rest = daemon.pull_relay_page(first.through).await.unwrap();
    assert_eq!(rest.entries.len(), 3);
    for command in &commands {
        assert_eq!(
            remote
                .relay_query(command.clone())
                .await
                .unwrap()
                .acknowledged_revision,
            0,
            "document host has no execution ACK authority"
        );
    }
    ipc.close().await.unwrap();
    daemon.close().await.unwrap();
    // The existing host chain awaits its real RouteSession before closing Owner.
    let daemon_final = daemon_body.snapshot();
    assert_eq!(
        daemon_final.lifecycle,
        weft_core::BodySyncQueueLifecycle::Drained
    );
    assert_eq!(daemon_final.resident.total(), 0);
    assert!(daemon_final.queued_high_water > 0);
    assert!(daemon_final.total_high_water >= daemon_final.queued_high_water);
    assert_eq!(
        daemon_window.snapshot().state,
        weft_core::BodySyncWindowState::OwnerDrained
    );
    drop(daemon);
    assert_eq!(daemon_body.snapshot(), daemon_final);
    assert_eq!(
        remote
            .item_body_get(key.clone())
            .await
            .unwrap()
            .text
            .as_deref(),
        Some(text.as_str()),
        "Mac offline must not remove cloud content"
    );
    remote.close().await;
    cloud.close().await.unwrap();
    let cloud_final = cloud_body.snapshot();
    assert_eq!(
        cloud_final.lifecycle,
        weft_core::BodySyncQueueLifecycle::Drained
    );
    assert_eq!(cloud_final.resident.total(), 0);
    assert_eq!(cloud_final.total_high_water, 0); // Inbound requests are not schedulers.
    assert_eq!(
        cloud_window.snapshot().state,
        weft_core::BodySyncWindowState::OwnerDrained
    );
    drop(cloud);
    assert_eq!(cloud_body.snapshot(), cloud_final);

    let cloud = CloudServer::open(cloud_config).await.unwrap();
    let remote =
        Client::authenticated_loopback(&format!("http://{}", cloud.address()), TOKEN).unwrap();
    assert_eq!(
        remote
            .item_body_get(key.clone())
            .await
            .unwrap()
            .text
            .as_deref(),
        Some(text.as_str())
    );
    assert_eq!(
        remote
            .relay_query(commands[0].clone())
            .await
            .unwrap()
            .acknowledged_revision,
        0
    );
    let cloud_setting = fixture.config.cloud.as_mut().unwrap();
    cloud_setting.origin = format!("http://{}", cloud.address());
    cloud_setting.node_id = "wrong-cloud-node".into();
    let daemon = Daemon::open(fixture.config.clone()).await.unwrap();
    let mut states = daemon.cloud_states().unwrap();
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if states.next().await.unwrap().last_error == Some(RouteError::NodeMismatch) {
                break;
            }
        }
    })
    .await
    .unwrap();
    assert!(
        daemon.pull_relay_page(0).await.is_err(),
        "saved pairing must not bypass current node identity checks after restart"
    );
    daemon.close().await.unwrap();
    fixture.config.cloud = None;
    let daemon = Daemon::open(fixture.config.clone()).await.unwrap();
    assert!(daemon.cloud_states().is_none());
    assert!(daemon.pull_relay_page(0).await.is_err());
    let ipc = fixture.connect(&daemon).await;
    assert_eq!(
        ipc.platform_client()
            .item_body_get(key)
            .await
            .unwrap()
            .text
            .as_deref(),
        Some(text.as_str())
    );
    ipc.close().await.unwrap();
    daemon.close().await.unwrap();
    remote.close().await;
    cloud.close().await.unwrap();
}
