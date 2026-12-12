use super::*;
use std::{sync::atomic::Ordering, time::Duration};

#[tokio::test]
async fn lost_close_has_one_error_id_across_concurrent_observers() {
    let close = LibraryClose::new(async {
        uniffi::async_runtime::current_context()
            .unwrap()
            .defer_cleanup(async {
                panic!("cleanup lost");
            })
            .unwrap();
        Ok(())
    });
    let task = close.start();
    let (a, b) = tokio::join!(close_result(task.clone()), task.close());
    let mut ids = [a, b, task.completed().unwrap()]
        .map(|result| {
            let AsterError::Failure { code, error_id, .. } = result.unwrap_err();
            assert_eq!(code, "Internal");
            error_id
        })
        .into_iter();
    let first = ids.next().unwrap();
    assert_eq!(first.len(), 36);
    assert!(ids.all(|id| id == first));
}

#[tokio::test]
async fn cache_failure_is_retained_after_runtime_client_route_and_owner_are_closed() {
    let root = tempfile::tempdir().unwrap();
    let database = format!(
        "sqlite://{}?mode=rwc",
        root.path().join("mobile.db").display()
    );
    let config = root.path().join("connection.json");
    std::fs::write(
        &config,
        serde_json::to_vec(&serde_json::json!({
            "workspace_id": "cache-close",
            "lan": {"node_id": "offline-mac", "origin": "http://127.0.0.1:9",
                "trusted_cert_pem": "", "bearer_token": "a".repeat(32), "ssh_loopback": true},
            "cloud": null,
        }))
        .unwrap(),
    )
    .unwrap();
    let mobile = MobileRuntime::open(&database, "cache-close", config.to_str().unwrap())
        .await
        .unwrap();
    // Make the actual atomic rename fail without altering the database or route.
    *mobile.cache.written.lock().await = None;
    std::fs::remove_file(&mobile.cache.path).unwrap();
    std::fs::create_dir(&mobile.cache.path).unwrap();
    let first = tokio::time::timeout(Duration::from_secs(15), mobile.close())
        .await
        .unwrap()
        .unwrap_err();
    assert!(matches!(&first, AsterError::Failure { code, .. } if code == "Unavailable"));
    assert!(mobile.commands.snapshot().closed);
    assert!(mobile.commands.snapshot().live.is_none());
    assert!(mobile.client.lifetime().is_cancelled());
    assert_eq!(mobile.route.status().phase, RoutePhase::Closed);
    assert!(mobile.owner.lifetime().is_cancelled());
    assert_eq!(mobile.client.stats.calls.load(Ordering::Acquire), 0);
    assert_eq!(mobile.client.stats.watches.load(Ordering::Acquire), 0);
    assert!(
        mobile
            .owner
            .storage(|_| Box::pin(async { Ok(()) }))
            .await
            .is_err()
    );
    // Repairing the filesystem does not erase the completed close's first failure.
    std::fs::remove_dir(&mobile.cache.path).unwrap();
    let AsterError::Failure { error_id, .. } = first;
    let AsterError::Failure {
        code,
        error_id: repeated_id,
        ..
    } = mobile.close().await.unwrap_err();
    assert_eq!(code, "Unavailable");
    assert_eq!(repeated_id, error_id);
}
