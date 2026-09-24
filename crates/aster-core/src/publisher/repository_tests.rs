use super::*;
use tokio::sync::Notify;

#[derive(Default)]
pub(super) struct CommitGate {
    pub entered: Notify,
    pub release: Notify,
}

async fn cancel_committed_write(finish: bool) {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("project");
    std::fs::create_dir(&root).unwrap();
    std::fs::write(root.join("binary.txt"), b"binary\0input").unwrap();
    let url = format!("sqlite:{}", temp.path().join("node.db").display());
    let owner = Owner::open(&url).await.unwrap();
    let repository = ProjectRepository::open(owner.clone(), "commit-contract".into())
        .await
        .unwrap();
    let project = repository
        .create_project(root, "Commit".into())
        .await
        .unwrap();
    let selection = repository
        .select(&project.project_id, "binary.txt", SelectionKind::File)
        .await
        .unwrap();
    let pending = if finish {
        let row = repository.reserve(&selection, "binary.txt").await.unwrap();
        let intent = repository
            .stage(
                &row,
                row.path.clone(),
                SourceStatus::Failed(SourceProblem::Binary),
                None,
                None,
                None,
            )
            .await
            .unwrap();
        Some((row, intent))
    } else {
        None
    };
    let mut changes = repository.source_changes();
    let gate = Arc::new(CommitGate::default());
    let mut worker_repository = repository.clone();
    worker_repository.source_changes.committed = Some(gate.clone());
    let worker = tokio::spawn(async move {
        if let Some((row, intent)) = pending {
            worker_repository
                .finish(&row, intent, None, "committed-epoch")
                .await
        } else {
            worker_repository
                .reserve(&selection, "binary.txt")
                .await
                .map(|_| ())
        }
    });
    tokio::time::timeout(std::time::Duration::from_secs(5), gate.entered.notified())
        .await
        .unwrap();
    // The SQL commit has returned, but its owned operation has not notified or
    // replied. Cancel that observer and request close at this exact boundary.
    assert!(!changes.has_changed().unwrap());
    worker.abort();
    assert!(worker.await.unwrap_err().is_cancelled());
    let mut close = Box::pin(owner.close());
    assert!(futures::poll!(close.as_mut()).is_pending());
    gate.release.notify_one();
    tokio::time::timeout(std::time::Duration::from_secs(5), &mut close)
        .await
        .unwrap()
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), changes.changed())
        .await
        .unwrap()
        .unwrap();
    owner.close().await.unwrap();

    let reopened = Owner::open_existing(&url).await.unwrap();
    let saved = ProjectRepository::open(reopened.clone(), "commit-contract".into())
        .await
        .unwrap();
    let rows = saved
        .sources(&project.project_id, String::new(), 10)
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert!(rows[0].document.is_none());
    assert_eq!(
        rows[0].status,
        if finish {
            SourceStatus::Failed(SourceProblem::Binary)
        } else {
            SourceStatus::Missing
        }
    );
    assert!(saved.pending(&rows[0].source_id).await.unwrap().is_none());
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn committed_reservation_notifies_after_observer_cancellation_and_owner_close() {
    cancel_committed_write(false).await;
}

#[tokio::test]
async fn committed_failure_notifies_after_observer_cancellation_and_owner_close() {
    cancel_committed_write(true).await;
}
