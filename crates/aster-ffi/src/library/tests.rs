use super::*;
use std::time::Duration;
use tokio::sync::oneshot;
use weft_core::peer::RoutePhase;

const WAIT: Duration = Duration::from_secs(15);

async fn library(root: &std::path::Path) -> (Arc<AsterLibrary>, String, String) {
    let database = format!("sqlite://{}?mode=rwc", root.join("mobile.db").display());
    let config = root.join("connection.json");
    std::fs::write(
        &config,
        serde_json::to_vec(&serde_json::json!({
            "workspace_id": "ffi-close",
            "lan": {"node_id": "offline-mac", "origin": "http://127.0.0.1:9",
                "trusted_cert_pem": "", "bearer_token": "a".repeat(32), "ssh_loopback": true},
            "cloud": null,
        }))
        .unwrap(),
    )
    .unwrap();
    let config = config.to_str().unwrap().to_owned();
    let library = AsterLibrary::open_mobile(database.clone(), "ffi-close".into(), config.clone())
        .await
        .unwrap();
    (library, database, config)
}

#[tokio::test]
async fn dropped_close_observer_still_drains_admitted_command_then_route_and_owner() {
    let root = tempfile::tempdir().unwrap();
    let (library, database, config) = library(root.path()).await;
    let mobile = library.mobile.as_ref().unwrap();
    let owner = mobile.owner.clone();
    let route = mobile.route.clone();
    let runtime = mobile.commands.clone();
    let client = library.client.clone();
    let view = library.conversations().unwrap();
    let actions = view.durable_commands().await.unwrap();
    let (entered, waiting) = oneshot::channel();
    let (release, released) = oneshot::channel();
    let blocked_owner = owner.clone();
    let blocker = weft_core::spawn(async move {
        blocked_owner
            .storage(move |_| {
                Box::pin(async move {
                    entered.send(()).unwrap();
                    released.await.unwrap();
                    Ok(())
                })
            })
            .await
    });
    tokio::time::timeout(WAIT, waiting).await.unwrap().unwrap();

    // The real actor is held so this owned command remains admitted but uncommitted.
    let mut creating = Box::pin(actions.create_task(
        "drain-before-owner".into(),
        "Owned operation".into(),
        "project".into(),
        None,
    ));
    assert!(futures::poll!(creating.as_mut()).is_pending());
    let mut closing = Box::pin(library.close());
    assert!(futures::poll!(closing.as_mut()).is_pending());
    drop(creating);
    drop(closing);
    tokio::task::yield_now().await;
    assert!(!owner.lifetime().is_cancelled());
    assert!(!client.lifetime().is_cancelled());
    assert_ne!(route.status().phase, RoutePhase::Closed);
    assert!(library.conversations().is_err());
    release.send(()).unwrap();
    tokio::time::timeout(WAIT, blocker.wait())
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    // No second close poll is needed to reach the Owner, the last cleanup stage.
    tokio::time::timeout(WAIT, owner.lifetime().cancelled())
        .await
        .unwrap();
    assert!(runtime.snapshot().closed);
    assert!(client.lifetime().is_cancelled());
    assert_eq!(route.status().phase, RoutePhase::Closed);
    tokio::time::timeout(WAIT, library.close())
        .await
        .unwrap()
        .unwrap();
    library.close().await.unwrap();
    assert_eq!(client.stats.calls.load(Ordering::Acquire), 0);
    assert_eq!(client.stats.watches.load(Ordering::Acquire), 0);

    let reopened = AsterLibrary::open_mobile(database, "ffi-close".into(), config)
        .await
        .unwrap();
    assert_eq!(
        reopened.mobile.as_ref().unwrap().owner.identity(),
        owner.identity()
    );
    let view = reopened.conversations().unwrap();
    let recovered = view
        .durable_commands()
        .await
        .unwrap()
        .query("drain-before-owner".into())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(recovered.command_id, "drain-before-owner");
    assert!(recovered.owner.is_none() && recovered.relay.is_none());
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn dropping_library_closes_every_owned_resource_even_with_a_surviving_action() {
    let root = tempfile::tempdir().unwrap();
    let (library, database, config) = library(root.path()).await;
    let mobile = library.mobile.as_ref().unwrap();
    let owner = mobile.owner.clone();
    let route = mobile.route.clone();
    let runtime = mobile.commands.clone();
    let client = library.client.clone();
    let view = library.conversations().unwrap();
    let actions = view.durable_commands().await.unwrap();
    let mut states = actions.watch();
    assert!(!states.next().await.unwrap().unwrap().closed);
    let weak = Arc::downgrade(&library);
    // UniFFI can release its final library reference from a foreign thread.
    std::thread::spawn(move || {
        assert!(tokio::runtime::Handle::try_current().is_err());
        drop(library);
    })
    .join()
    .unwrap();
    assert!(weak.upgrade().is_none());

    tokio::time::timeout(WAIT, owner.lifetime().cancelled())
        .await
        .unwrap();
    assert!(runtime.snapshot().closed);
    assert!(actions.snapshot().closed && actions.snapshot().live.is_none());
    assert!(client.lifetime().is_cancelled());
    assert_eq!(route.status().phase, RoutePhase::Closed);
    assert!(actions.refresh().is_err());
    let closed = states.next().await.unwrap().unwrap();
    assert!(closed.closed && closed.live.is_none());
    assert!(states.next().await.is_none());
    // Join the already-started final Owner close before reopening the real database.
    tokio::time::timeout(WAIT, owner.close())
        .await
        .unwrap()
        .unwrap();
    let reopened = AsterLibrary::open_mobile(database, "ffi-close".into(), config)
        .await
        .unwrap();
    assert_eq!(
        reopened.mobile.as_ref().unwrap().owner.identity(),
        owner.identity()
    );
    reopened.close().await.unwrap();
}
