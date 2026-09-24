use super::*;

fn take_change(changes: &mut tokio::sync::watch::Receiver<()>) {
    assert!(
        changes.has_changed().unwrap(),
        "semantic commit must notify"
    );
    changes.borrow_and_update();
}

#[tokio::test]
async fn unchanged_scans_and_same_content_bookkeeping_do_not_invalidate_sources() {
    let mut f = Fixture::new().await;
    fs::write(f.root.join("a.md"), "unchanged content").unwrap();
    let selection = f.select("a.md", SelectionKind::File).await;
    f.sync().await;
    let original = f.sources().await.remove(0);
    let body = f
        .owner
        .item_body_get(original.document.clone().unwrap())
        .await
        .unwrap();
    let mut changes = f.publisher.repository.source_changes();
    let mut owner_changes = f.owner.changes();
    owner_changes.borrow_and_update();
    let before = f
        .publisher
        .repository
        .source_at(&f.project.project_id, "a.md")
        .await
        .unwrap()
        .unwrap();
    for _ in 0..3 {
        let reports = f.sync().await;
        assert_eq!(reports.iter().map(|r| r.published).sum::<usize>(), 0);
        assert!(!changes.has_changed().unwrap());
    }
    let after = f
        .publisher
        .repository
        .source_at(&f.project.project_id, "a.md")
        .await
        .unwrap()
        .unwrap();
    assert_ne!(
        before.seen, after.seen,
        "the actual scan bookkeeping committed"
    );
    assert!(
        owner_changes.has_changed().unwrap(),
        "generic Owner wakeups still exist"
    );
    assert!(!selection_state(&f.owner, &selection.id).await.dirty);

    // A different fingerprint with the same text also updates only bookkeeping.
    fs::write(f.root.join("save.tmp"), "unchanged content").unwrap();
    fs::rename(f.root.join("save.tmp"), f.root.join("a.md")).unwrap();
    f.sync().await;
    let replaced = f
        .publisher
        .repository
        .source_at(&f.project.project_id, "a.md")
        .await
        .unwrap()
        .unwrap();
    assert_ne!(after.fingerprint, replaced.fingerprint);
    assert_eq!(after.content_hash, replaced.content_hash);
    assert!(!changes.has_changed().unwrap());
    assert_eq!(f.select("a.md", SelectionKind::File).await, selection);
    f.sync().await;
    assert!(
        !changes.has_changed().unwrap(),
        "reselecting an active scope is bookkeeping"
    );
    let current = f.sources().await.remove(0);
    assert_eq!(current, original);
    assert_eq!(
        f.owner
            .item_body_get(current.document.unwrap())
            .await
            .unwrap()
            .state
            .applied_version,
        body.state.applied_version
    );

    fs::write(f.root.join("a.md"), "real content change").unwrap();
    f.sync().await;
    take_change(&mut changes);
    assert_eq!(f.body(&original).await, "real content change");
    f.close().await;
}

#[tokio::test]
async fn reservation_and_selection_ownership_notify_without_an_item() {
    let mut f = Fixture::new().await;
    fs::write(f.root.join("a.txt"), b"binary\0input").unwrap();
    let first = f.select("a.txt", SelectionKind::File).await;
    let mut changes = f.publisher.repository.source_changes();
    let row = f
        .publisher
        .repository
        .reserve(&first, "a.txt")
        .await
        .unwrap();
    take_change(&mut changes);
    assert!(row.item_id.is_none());
    assert_eq!(
        decode::<SourceStatus>(&row.status).unwrap(),
        SourceStatus::Missing
    );
    assert_eq!(
        f.publisher
            .repository
            .reserve(&first, "a.txt")
            .await
            .unwrap(),
        row
    );
    assert!(!changes.has_changed().unwrap());
    assert_eq!(
        f.publisher
            .repository
            .select(&f.project.project_id, "a.txt", SelectionKind::Directory)
            .await
            .unwrap_err()
            .code,
        weft_core::ErrorCode::InvalidArgument
    );
    assert!(
        !changes.has_changed().unwrap(),
        "a rolled-back selection must not notify"
    );

    f.publisher.deselect(&first.id).await.unwrap();
    take_change(&mut changes);
    let second = f.select("", SelectionKind::Directory).await;
    take_change(&mut changes);
    let claimed = f
        .publisher
        .repository
        .reserve(&second, "a.txt")
        .await
        .unwrap();
    take_change(&mut changes);
    assert_eq!(claimed.id, row.id);
    assert_eq!(claimed.selection_id, second.id);
    assert_eq!(claimed.status, row.status);
    assert!(claimed.item_id.is_none());
    f.sync().await;
    take_change(&mut changes);
    assert_eq!(
        f.sources().await.remove(0).status,
        SourceStatus::Failed(SourceProblem::Binary)
    );
    f.close().await;
}

#[tokio::test]
async fn failures_missing_rename_deselection_and_recovery_notify() {
    let mut f = Fixture::new().await;
    fs::write(f.root.join("a.txt"), b"binary\0input").unwrap();
    let selection = f.select("a.txt", SelectionKind::File).await;
    let mut changes = f.publisher.repository.source_changes();
    f.sync().await;
    take_change(&mut changes);
    let first = f.sources().await.remove(0);
    assert_eq!(first.status, SourceStatus::Failed(SourceProblem::Binary));
    assert!(first.document.is_none());
    f.sync().await;
    assert!(!changes.has_changed().unwrap());

    fs::write(f.root.join("a.txt"), [0xff, 0xfe]).unwrap();
    f.sync().await;
    take_change(&mut changes);
    let invalid = f.sources().await.remove(0);
    assert_eq!(
        invalid.status,
        SourceStatus::Failed(SourceProblem::InvalidUtf8)
    );
    assert!(invalid.document.is_none());
    fs::remove_file(f.root.join("a.txt")).unwrap();
    f.sync().await;
    take_change(&mut changes);
    assert_eq!(f.sources().await.remove(0).status, SourceStatus::Missing);
    f.sync().await;
    assert!(!changes.has_changed().unwrap());

    fs::write(f.root.join("a.txt"), "recovered text").unwrap();
    f.sync().await;
    take_change(&mut changes);
    let ready = f.sources().await.remove(0);
    assert_eq!(ready.source_id, first.source_id);
    assert_eq!(ready.status, SourceStatus::Ready);
    assert_eq!(f.body(&ready).await, "recovered text");
    fs::rename(f.root.join("a.txt"), f.root.join("b.txt")).unwrap();
    f.publisher
        .hint(Ok(rename_hint(f.root.join("a.txt"), f.root.join("b.txt"))));
    f.sync().await;
    take_change(&mut changes);
    let renamed = f.sources().await.remove(0);
    assert_eq!(renamed.source_id, ready.source_id);
    assert_eq!(renamed.document, ready.document);
    assert_eq!(renamed.relative_path, "b.txt");
    assert_eq!(
        f.publisher.repository.selections().await.unwrap()[0].relative_path,
        "b.txt"
    );

    f.publisher.deselect(&selection.id).await.unwrap();
    take_change(&mut changes);
    assert_eq!(f.sources().await.remove(0).status, SourceStatus::Deselected);
    f.sync().await;
    take_change(&mut changes);
    assert_eq!(f.body(&ready).await, "recovered text");
    f.publisher.deselect(&selection.id).await.unwrap();
    f.sync().await;
    assert!(!changes.has_changed().unwrap());
    assert_eq!(
        f.select("b.txt", SelectionKind::File).await.id,
        selection.id
    );
    take_change(&mut changes);
    f.sync().await;
    take_change(&mut changes);
    let restored = f.sources().await.remove(0);
    assert_eq!(restored.document, ready.document);
    assert_eq!(restored.status, SourceStatus::Ready);
    f.close().await;
}
