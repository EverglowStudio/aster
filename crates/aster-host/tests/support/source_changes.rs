use super::*;
use aster_client::{LocalSource, SourceChange};
use sea_orm::{
    ConnectionTrait, Database, DatabaseConnection,
    sea_query::{Alias, Expr, ExprTrait, Query},
};

type Changes = futures::stream::BoxStream<'static, Result<SourceChange, weft_core::ConnectError>>;

// Observe only the two fixture rows, without writing through a second connection.
// Persisted epochs prove the real periodic scan ran; idle time alone does not.
async fn scan_epochs(database: &DatabaseConnection, selection_id: &str) -> Vec<String> {
    let query = Query::select()
        .column(Alias::new("seen"))
        .from(Alias::new("aster_published_source"))
        .and_where(Expr::col(Alias::new("selection_id")).eq(selection_id))
        .limit(3)
        .to_owned();
    database
        .query_all(&query)
        .await
        .unwrap()
        .into_iter()
        .map(|row| row.try_get("", "seen").unwrap())
        .collect()
}

async fn next_status(
    client: &DaemonClient,
    changes: &mut Changes,
    project_id: &str,
    status: SourceStatus,
) -> LocalSource {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            assert!(changes.next().await.unwrap().unwrap().revision > 0);
            let page = client
                .local_sources(project_id.into(), String::new(), 64)
                .await
                .unwrap();
            if let Some(source) = page
                .entries
                .into_iter()
                .find(|source| source.status == status)
            {
                return source;
            }
        }
    })
    .await
    .expect("a committed source status must reach the Unix observer")
}

#[tokio::test]
async fn periodic_unchanged_scan_keeps_source_watch_quiet_and_second_page_valid() {
    let fixture = Fixture::new();
    fs::write(fixture.root.join("a.md"), "first text").unwrap();
    fs::write(fixture.root.join("b.md"), "second text").unwrap();
    let (daemon, client) = fixture.start().await;
    let project = client
        .register_project(
            "quiet-scan".into(),
            "Quiet".into(),
            fixture.root.to_str().unwrap().into(),
        )
        .await
        .unwrap();
    let selection = client
        .select(
            project.project_id.clone(),
            String::new(),
            SelectionKind::Directory,
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let page = client
                .local_sources(project.project_id.clone(), String::new(), 64)
                .await
                .unwrap();
            if page.entries.len() == 2
                && page
                    .entries
                    .iter()
                    .all(|source| source.status == SourceStatus::Ready && source.item_id.is_some())
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let database = Database::connect(format!(
        "sqlite:{}?mode=ro",
        fixture.config.database.display()
    ))
    .await
    .unwrap();
    let before = scan_epochs(&database, &selection.id).await;
    assert_eq!(before.len(), 2);
    assert!(!before[0].is_empty());
    assert_eq!(before[0], before[1]);
    let mut changes = client.source_changes();
    assert_eq!(changes.next().await.unwrap().unwrap().revision, 0);
    let first = client
        .local_sources(project.project_id.clone(), String::new(), 1)
        .await
        .unwrap();
    let cursor = first.next_cursor.unwrap();
    let second = client
        .local_sources(project.project_id.clone(), cursor.clone(), 1)
        .await
        .unwrap();
    assert_eq!(first.entries.len(), 1);
    assert_eq!(second.entries.len(), 1);
    assert_ne!(first.entries[0].source_id, second.entries[0].source_id);

    // No RPC mutation, filesystem event injection or manual reconcile occurs here.
    // Production reconciliation waits 30 seconds after its previous cycle.
    tokio::select! {
        event = changes.next() => panic!("unchanged scan invalidated the source page: {event:?}"),
        completed = tokio::time::timeout(Duration::from_secs(40), async {
            tokio::time::sleep(Duration::from_secs(31)).await;
            loop {
                let epochs = scan_epochs(&database, &selection.id).await;
                assert_eq!(epochs.len(), 2);
                if epochs.iter().all(|epoch| epoch != &before[0] && !epoch.is_empty()) && epochs[0] == epochs[1] {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }) => completed.expect("the actual periodic scan must complete"),
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(250), changes.next())
            .await
            .is_err()
    );
    assert_eq!(
        client
            .local_sources(project.project_id.clone(), cursor, 1)
            .await
            .unwrap(),
        second
    );

    // The same subscription must still observe a real content-only change.
    let source = &second.entries[0];
    fs::write(
        fixture.root.join(&source.relative_path),
        "changed after quiet rescan",
    )
    .unwrap();
    tokio::time::timeout(Duration::from_secs(10), changes.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let body = client
        .platform_client()
        .item_body_get(ItemBodyKey {
            space: client.catalog().space(),
            item_id: source.item_id.clone().unwrap(),
        })
        .await
        .unwrap();
    assert_eq!(body.text.as_deref(), Some("changed after quiet rescan"));

    drop(changes);
    let mut fresh = client.source_changes();
    assert_eq!(fresh.next().await.unwrap().unwrap().revision, 0);
    database.close().await.unwrap();
    client.close().await.unwrap();
    assert!(fresh.next().await.is_none());
    let socket = daemon.address().socket;
    daemon.close().await.unwrap();
    daemon.close().await.unwrap();
    assert!(!socket.exists());
    let reopened = Daemon::open(fixture.config.clone()).await.unwrap();
    let client = fixture.connect(&reopened).await;
    let mut changes = client.source_changes();
    assert_eq!(changes.next().await.unwrap().unwrap().revision, 0);
    client.close().await.unwrap();
    assert!(changes.next().await.is_none());
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn no_item_failure_recovery_missing_and_deselection_reach_unix_watch() {
    let fixture = Fixture::new();
    let path = fixture.root.join("binary.txt");
    fs::write(&path, b"first\0failure").unwrap();
    let (daemon, client) = fixture.start().await;
    let project = client
        .register_project(
            "source-status".into(),
            "Status".into(),
            fixture.root.to_str().unwrap().into(),
        )
        .await
        .unwrap();
    let mut changes = client.source_changes();
    assert_eq!(changes.next().await.unwrap().unwrap().revision, 0);
    let selection = client
        .select(
            project.project_id.clone(),
            "binary.txt".into(),
            SelectionKind::File,
        )
        .await
        .unwrap();
    let failed = next_status(
        &client,
        &mut changes,
        &project.project_id,
        SourceStatus::Failed(SourceProblem::Binary),
    )
    .await;
    assert!(failed.item_id.is_none());
    fs::write(&path, [0xff, 0xfe]).unwrap();
    let invalid = next_status(
        &client,
        &mut changes,
        &project.project_id,
        SourceStatus::Failed(SourceProblem::InvalidUtf8),
    )
    .await;
    assert_eq!(invalid.source_id, failed.source_id);
    assert!(invalid.item_id.is_none());
    fs::remove_file(&path).unwrap();
    let missing = next_status(
        &client,
        &mut changes,
        &project.project_id,
        SourceStatus::Missing,
    )
    .await;
    assert_eq!(missing.source_id, failed.source_id);
    assert!(missing.item_id.is_none());
    fs::write(&path, "recovered text").unwrap();
    let ready = next_status(
        &client,
        &mut changes,
        &project.project_id,
        SourceStatus::Ready,
    )
    .await;
    assert_eq!(ready.source_id, failed.source_id);
    assert!(ready.item_id.is_some());
    client.deselect(selection.id).await.unwrap();
    let deselected = next_status(
        &client,
        &mut changes,
        &project.project_id,
        SourceStatus::Deselected,
    )
    .await;
    assert_eq!(deselected.source_id, ready.source_id);
    assert_eq!(deselected.item_id, ready.item_id);
    let body = client
        .platform_client()
        .item_body_get(ItemBodyKey {
            space: client.catalog().space(),
            item_id: ready.item_id.unwrap(),
        })
        .await
        .unwrap();
    assert_eq!(body.text.as_deref(), Some("recovered text"));
    client.close().await.unwrap();
    assert!(changes.next().await.is_none());
    daemon.close().await.unwrap();
}
