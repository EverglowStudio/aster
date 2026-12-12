use super::*;
use notify::{
    Event, EventKind,
    event::{ModifyKind, RenameMode},
};
use std::{
    fs,
    future::{Future, poll_fn},
    os::unix::fs::{PermissionsExt, symlink},
    task::Poll,
};
use weft_core::items::{GetItem, ItemBodyAvailability, ListItems};

#[path = "source_change_tests.rs"]
mod source_changes;

struct Fixture {
    _temp: tempfile::TempDir,
    root: PathBuf,
    url: String,
    owner: Arc<Owner>,
    publisher: Publisher,
    project: ProjectRef,
}

impl Fixture {
    async fn new() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("project");
        fs::create_dir(&root).unwrap();
        let root = fs::canonicalize(root).unwrap();
        let url = format!("sqlite:{}", temp.path().join("weft.db").display());
        let owner = Owner::open(&url).await.unwrap();
        let publisher = Publisher::open(owner.clone(), "publisher-tests".into())
            .await
            .unwrap();
        let project = publisher
            .repository()
            .create_project(root.clone(), "Test project".into())
            .await
            .unwrap();
        Self {
            _temp: temp,
            root,
            url,
            owner,
            publisher,
            project,
        }
    }
    async fn select(&mut self, path: &str, kind: SelectionKind) -> Selection {
        self.publisher
            .select(&self.project.project_id, path.into(), kind)
            .await
            .unwrap()
    }
    async fn reopen_with_missing_watch_parent(&mut self) -> (PathBuf, PathBuf) {
        let parent = self.root.join("notes");
        let away = self.root.join("away");
        fs::create_dir(&parent).unwrap();
        fs::write(parent.join("a.md"), "recovered").unwrap();
        self.select("notes/a.md", SelectionKind::File).await;
        self.publisher.close().await.unwrap();
        fs::rename(&parent, &away).unwrap();
        self.publisher = Publisher::open(self.owner.clone(), "publisher-tests".into())
            .await
            .unwrap();
        (away, parent)
    }
    async fn sync(&mut self) -> Vec<BatchReport> {
        reconcile(&mut self.publisher).await
    }
    async fn sources(&self) -> Vec<PublishedSource> {
        self.publisher
            .repository
            .sources(&self.project.project_id, String::new(), SOURCE_PAGE)
            .await
            .unwrap()
    }
    async fn body(&self, source: &PublishedSource) -> String {
        let body = self
            .owner
            .item_body_get(source.document.clone().unwrap())
            .await
            .unwrap();
        assert_eq!(body.state.availability, ItemBodyAvailability::Ready);
        body.text.unwrap()
    }
    async fn close(&mut self) {
        self.publisher.close().await.unwrap();
        self.owner.close().await.unwrap();
    }
}

async fn reconcile(publisher: &mut Publisher) -> Vec<BatchReport> {
    let mut reports = Vec::new();
    for _ in 0..1024 {
        let report = publisher.reconcile_batch().await.unwrap();
        assert!(report.examined <= SCAN_BATCH);
        assert!(report.problems.len() <= SCAN_BATCH);
        let done = report.complete;
        reports.push(report);
        if done {
            return reports;
        }
    }
    panic!("bounded reconciliation did not converge");
}

fn large_text() -> String {
    let mut text = String::with_capacity(1_100_000);
    let mut seed = 0xc0ffeed15ea5eu64;
    while text.len() < 1024 * 1024 {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        text.push(char::from_u32(0x4e00 + (seed % 20_000) as u32).unwrap());
        text.push(char::from_u32(0x21 + ((seed >> 17) % 90) as u32).unwrap());
    }
    text
}

#[tokio::test]
async fn publisher_one_mib_atomic_replacement_and_restart_preserve_identity() {
    assert_eq!(
        MAX_TEXT_BYTES,
        4 * 1024 * 1024,
        "requires a 4 MiB maximum text size"
    );
    let mut f = Fixture::new().await;
    let text = large_text();
    fs::write(f.root.join("a.md"), &text).unwrap();
    fs::write(f.root.join("unselected.md"), "private").unwrap();
    f.select("a.md", SelectionKind::File).await;
    f.sync().await;
    let first = f.sources().await.remove(0);
    assert_eq!(f.body(&first).await, text);
    let children = f
        .owner
        .item_children(ListItems {
            space: f.publisher.repository.space(),
            item_id: Some(f.project.item_id.clone()),
            after: String::new(),
            limit: 128,
        })
        .await
        .unwrap();
    assert_eq!(children.entries.len(), 1);
    assert_eq!(children.entries[0].edge.as_ref().unwrap().name, "a.md");
    assert_eq!(
        children.entries[0].item.id,
        first.document.as_ref().unwrap().item_id
    );
    let first_body = f
        .owner
        .item_body_get(first.document.clone().unwrap())
        .await
        .unwrap();
    let reports = f.sync().await;
    assert_eq!(reports.iter().map(|r| r.published).sum::<usize>(), 0);
    assert_eq!(
        f.owner
            .item_body_get(first.document.clone().unwrap())
            .await
            .unwrap()
            .state
            .applied_version,
        first_body.state.applied_version
    );
    fs::write(f.root.join("save.tmp"), "replacement\n汉字").unwrap();
    fs::rename(f.root.join("save.tmp"), f.root.join("a.md")).unwrap();
    f.sync().await;
    let replaced = f.sources().await.remove(0);
    assert_eq!(first.document, replaced.document);
    assert_eq!(f.body(&replaced).await, "replacement\n汉字");
    assert_eq!(
        fs::read_to_string(f.root.join("a.md")).unwrap(),
        "replacement\n汉字"
    );
    assert_eq!(f.sources().await.len(), 1);
    f.close().await;
    f.owner = Owner::open(&f.url).await.unwrap();
    f.publisher = Publisher::open(f.owner.clone(), "publisher-tests".into())
        .await
        .unwrap();
    let project = f
        .publisher
        .repository
        .create_project(f.root.clone(), "Different picker label".into())
        .await
        .unwrap();
    assert_eq!(project, f.project);
    f.sync().await;
    assert_eq!(f.sources().await.remove(0).document, first.document);
    assert_eq!(f.body(&first).await, "replacement\n汉字");
    f.close().await;
}

#[tokio::test]
async fn publisher_cancelled_batch_is_resumable_and_close_retains_worker_error() {
    let mut f = Fixture::new().await;
    fs::write(f.root.join("a.md"), "before").unwrap();
    f.select("a.md", SelectionKind::File).await;
    f.sync().await;
    let source = f.sources().await.remove(0);
    fs::write(f.root.join("a.md"), "after cancellation").unwrap();
    {
        let mut batch = std::pin::pin!(f.publisher.reconcile_batch());
        poll_fn(|cx| {
            assert!(batch.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
    }
    f.publisher.close().await.unwrap();
    assert_eq!(f.body(&source).await, "before");
    f.publisher = Publisher::open(f.owner.clone(), "publisher-tests".into())
        .await
        .unwrap();
    f.sync().await;
    assert_eq!(f.body(&source).await, "after cancellation");
    f.publisher.read = Some(tokio::task::spawn_blocking(|| {
        panic!("controlled read worker failure")
    }));
    assert!(f.publisher.close().await.is_err());
    assert!(f.publisher.close().await.is_err());
    assert_eq!(f.body(&source).await, "after cancellation");
    f.owner.close().await.unwrap();
}

async fn selection_state(owner: &Arc<Owner>, id: &str) -> entities::selection::Model {
    use sea_orm::EntityTrait;
    let id = id.to_owned();
    owner
        .storage(move |store| {
            Box::pin(async move {
                entities::selection::Entity::find_by_id(id)
                    .one(store.connection())
                    .await
                    .map_err(repository::database)?
                    .ok_or_else(invalid_schema)
            })
        })
        .await
        .unwrap()
}

async fn cancelled_deselection_discards_stale_work(scan_worker: bool) {
    let mut f = Fixture::new().await;
    fs::write(f.root.join("a.md"), "last-good").unwrap();
    let selection = f.select("a.md", SelectionKind::File).await;
    f.sync().await;
    let original = f.sources().await.remove(0);
    let before = f
        .owner
        .item_body_get(original.document.clone().unwrap())
        .await
        .unwrap();
    f.publisher.watch.close();
    while f.publisher.watch.try_recv().is_ok() {}
    fs::write(f.root.join("a.md"), "must not publish after deselection").unwrap();
    let observed = filesystem::read_text(&f.root, "a.md", None);
    let Observation::Text {
        text,
        fingerprint,
        hash,
    } = &observed
    else {
        panic!("stable text expected")
    };
    let repository = f.publisher.repository.clone();
    let row = repository
        .source_at(&f.project.project_id, "a.md")
        .await
        .unwrap()
        .unwrap();
    repository
        .stage(
            &row,
            row.path.clone(),
            SourceStatus::Ready,
            Some(text.clone()),
            Some(encode(fingerprint).unwrap()),
            Some(hash.clone()),
        )
        .await
        .unwrap();

    // Hold the exact worker that reset_cycle must drain after deselection commits.
    let (release, wait) = tokio::sync::oneshot::channel::<()>();
    let mut scope = Scope {
        selection: selection.clone(),
        root: f.root.clone(),
        scan: None,
        scan_job: None,
        entries: VecDeque::new(),
        scanning_done: !scan_worker,
        after: String::new(),
        rows: VecDeque::new(),
        sweep_done: false,
    };
    if scan_worker {
        let scan = Scan::new(f.root.clone(), selection.clone());
        scope.scan_job = Some(tokio::task::spawn_blocking(move || {
            let _ = wait.blocking_recv();
            (scan, vec![ScanEntry::Candidate("a.md".into())], true)
        }));
    } else {
        f.publisher.candidate = Some("a.md".into());
        f.publisher.read = Some(tokio::task::spawn_blocking(move || {
            let _ = wait.blocking_recv();
            observed
        }));
    }
    f.publisher.scope = Some(scope);
    f.publisher.cycle = true;
    f.publisher.dirty = false;
    f.publisher.epoch = uuid::Uuid::now_v7().to_string();
    let mut deselect = Box::pin(f.publisher.deselect(&selection.id));
    let persisted = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::select! {
            biased;
            result = &mut deselect => panic!("worker must still be blocked: {result:?}"),
            state = async {
                loop {
                    let state = selection_state(&f.owner, &selection.id).await;
                    if !state.selected {
                        break state;
                    }
                    tokio::task::yield_now().await;
                }
            } => state,
        }
    })
    .await
    .expect("deselection must commit without waiting for the worker");
    assert!(persisted.dirty);
    // The actor read above follows the commit and its reply. Poll through that
    // reply to the blocked worker, then drop at that exact suspension point.
    poll_fn(|cx| {
        assert!(deselect.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    drop(deselect);
    assert!(f.publisher.reset_pending);

    // Even a stale completion cannot clear the durable cleanup obligation.
    repository.selection_clean(&selection).await.unwrap();
    assert!(selection_state(&f.owner, &selection.id).await.dirty);
    release.send(()).unwrap();
    let reports = f.sync().await;
    assert_eq!(reports.iter().map(|r| r.published).sum::<usize>(), 0);
    assert!(!f.publisher.reset_pending);
    assert!(f.publisher.read.is_none());
    assert!(f.publisher.scope.is_none());
    assert!(f.publisher.candidate.is_none());
    assert!(repository.pending(&row.id).await.unwrap().is_none());
    let state = selection_state(&f.owner, &selection.id).await;
    assert!(!state.selected);
    assert!(!state.dirty);
    assert!(repository.scan_selections(true).await.unwrap().is_empty());
    let source = f.sources().await.remove(0);
    assert_eq!(source.status, SourceStatus::Deselected);
    assert_eq!(source.document, original.document);
    let after = f
        .owner
        .item_body_get(original.document.clone().unwrap())
        .await
        .unwrap();
    assert_eq!(after.text, before.text);
    assert_eq!(after.state.applied_version, before.state.applied_version);
    assert!(!after.state.selected);

    f.close().await;
    f.owner = Owner::open(&f.url).await.unwrap();
    f.publisher = Publisher::open(f.owner.clone(), "publisher-tests".into())
        .await
        .unwrap();
    f.sync().await;
    assert_eq!(f.sources().await.remove(0).status, SourceStatus::Deselected);
    assert_eq!(f.body(&original).await, "last-good");
    assert!(
        f.publisher
            .repository
            .current_sources(&f.project.project_id, String::new(), 10)
            .await
            .unwrap()
            .is_empty()
    );
    f.close().await;
}

#[tokio::test]
async fn publisher_cancelled_deselection_cannot_resume_old_read() {
    cancelled_deselection_discards_stale_work(false).await;
}

#[tokio::test]
async fn publisher_cancelled_deselection_cannot_resume_old_scan() {
    cancelled_deselection_discards_stale_work(true).await;
}

#[tokio::test]
async fn publisher_unselected_parent_events_do_not_wake_scans() {
    let mut f = Fixture::new().await;
    fs::create_dir(f.root.join("selected")).unwrap();
    f.select("selected", SelectionKind::Directory).await;
    f.sync().await;
    while f.publisher.watch.try_recv().is_ok() {}
    f.publisher.hint(Ok(
        Event::new(EventKind::Modify(ModifyKind::Any)).add_path(f.root.join("unselected.md"))
    ));
    assert!(f.publisher.watch.try_recv().is_err());
    f.publisher.hint(Ok(
        Event::new(EventKind::Modify(ModifyKind::Any)).add_path(f.root.join("selected/a.md"))
    ));
    assert!(f.publisher.watch.try_recv().is_ok());
    f.close().await;
}

#[tokio::test]
async fn publisher_rejects_unknown_schema_without_erasing_existing_sources() {
    use sea_orm::{ActiveModelTrait, EntityTrait, IntoActiveModel, Set, TransactionTrait};
    let mut f = Fixture::new().await;
    fs::write(f.root.join("a.md"), "preserve").unwrap();
    f.select("a.md", SelectionKind::File).await;
    f.sync().await;
    let source = f.sources().await.remove(0);
    f.publisher.close().await.unwrap();
    f.owner
        .storage_write(|store| {
            Box::pin(async move {
                let tx = store
                    .connection()
                    .begin()
                    .await
                    .map_err(repository::database)?;
                let row = entities::schema::Entity::find_by_id(1)
                    .one(&tx)
                    .await
                    .map_err(repository::database)?
                    .unwrap();
                let mut row = row.into_active_model();
                row.version = Set(99);
                row.update(&tx).await.map_err(repository::database)?;
                tx.commit().await.map_err(repository::database)
            })
        })
        .await
        .unwrap();
    assert!(
        ProjectRepository::open(f.owner.clone(), "publisher-tests".into())
            .await
            .is_err()
    );
    assert_eq!(f.body(&source).await, "preserve");
    f.owner.close().await.unwrap();
}

#[tokio::test]
async fn publisher_last_good_survives_invalid_deleted_and_deselected_sources() {
    let mut f = Fixture::new().await;
    let file = f.root.join("a.txt");
    fs::write(&file, "last-good").unwrap();
    let selection = f.select("a.txt", SelectionKind::File).await;
    f.sync().await;
    let original = f.sources().await.remove(0);
    for (bytes, problem) in [
        (&[0xff, 0xfe][..], SourceProblem::InvalidUtf8),
        (b"text\0binary".as_slice(), SourceProblem::Binary),
    ] {
        fs::write(&file, bytes).unwrap();
        f.sync().await;
        let source = f.sources().await.remove(0);
        assert_eq!(source.status, SourceStatus::Failed(problem));
        assert_eq!(source.document, original.document);
        assert_eq!(f.body(&source).await, "last-good");
    }
    fs::write(&file, "").unwrap();
    f.sync().await;
    assert_eq!(f.body(&original).await, "");
    fs::remove_file(&file).unwrap();
    f.sync().await;
    assert_eq!(f.sources().await.remove(0).status, SourceStatus::Missing);
    assert!(
        f.publisher
            .repository
            .current_sources(&f.project.project_id, String::new(), 10)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(f.body(&original).await, "");
    fs::write(&file, "restored").unwrap();
    f.sync().await;
    assert_eq!(f.sources().await.remove(0).document, original.document);
    f.publisher.deselect(&selection.id).await.unwrap();
    fs::write(&file, "do not publish").unwrap();
    f.sync().await;
    assert_eq!(f.sources().await.remove(0).status, SourceStatus::Deselected);
    assert_eq!(f.body(&original).await, "restored");
    assert!(
        !f.owner
            .item_body_get(original.document.clone().unwrap())
            .await
            .unwrap()
            .state
            .selected
    );
    assert!(
        f.publisher
            .repository
            .resolve_document(&f.project.project_id, &original.document.unwrap().item_id)
            .await
            .is_err()
    );
    f.close().await;
}

#[tokio::test]
async fn publisher_directory_scope_binary_symlink_and_relative_links() {
    let mut f = Fixture::new().await;
    fs::create_dir(f.root.join("chosen")).unwrap();
    fs::create_dir(f.root.join("outside")).unwrap();
    fs::write(f.root.join("chosen/a.md"), "[b](b.txt)").unwrap();
    fs::write(f.root.join("chosen/b.txt"), "B").unwrap();
    fs::write(
        f.root.join("chosen/image.png"),
        "not selected even if UTF-8",
    )
    .unwrap();
    fs::write(f.root.join("outside/private.md"), "private").unwrap();
    symlink(f.root.join("outside"), f.root.join("chosen/link")).unwrap();
    symlink(
        f.root.join("outside/private.md"),
        f.root.join("chosen/link.md"),
    )
    .unwrap();
    assert!(
        f.publisher
            .select(
                &f.project.project_id,
                "../outside".into(),
                SelectionKind::Directory
            )
            .await
            .is_err()
    );
    assert!(
        f.publisher
            .select(
                &f.project.project_id,
                "chosen/link.md".into(),
                SelectionKind::File
            )
            .await
            .is_err()
    );
    f.select("chosen", SelectionKind::Directory).await;
    let reports = f.sync().await;
    assert!(
        reports
            .iter()
            .any(|r| r.problems.iter().any(|(_, p)| *p == SourceProblem::Symlink))
    );
    let sources = f.sources().await;
    assert_eq!(sources.len(), 2);
    let target = sources
        .iter()
        .find(|s| s.relative_path == "chosen/b.txt")
        .unwrap();
    assert_eq!(
        f.publisher
            .repository
            .resolve_link(&f.project.project_id, "chosen/a.md", "./b.txt#anchor")
            .await
            .unwrap(),
        target.document
    );
    assert_eq!(
        f.publisher
            .repository
            .resolve_link(&f.project.project_id, "chosen/a.md", "b%2Etxt")
            .await
            .unwrap(),
        target.document
    );
    for link in [
        "../outside/private.md",
        "../../outside.md",
        "https://example.com/x",
        "image.png",
    ] {
        assert!(
            f.publisher
                .repository
                .resolve_link(&f.project.project_id, "chosen/a.md", link)
                .await
                .unwrap()
                .is_none()
        );
    }
    assert_eq!(
        f.publisher
            .repository
            .resolve_document(
                &f.project.project_id,
                &target.document.as_ref().unwrap().item_id
            )
            .await
            .unwrap(),
        f.root.join("chosen/b.txt")
    );
    fs::remove_file(f.root.join("chosen/b.txt")).unwrap();
    f.sync().await;
    assert_eq!(
        f.publisher
            .repository
            .resolve_link(&f.project.project_id, "chosen/a.md", "b.txt")
            .await
            .unwrap(),
        target.document
    );
    assert_eq!(f.body(target).await, "B");
    f.close().await;
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn publisher_unpaired_mac_rename_uses_live_birth_identity() {
    let mut f = Fixture::new().await;
    fs::write(f.root.join("old.md"), "original").unwrap();
    let selection = f.select("old.md", SelectionKind::File).await;
    f.sync().await;
    let source = f.sources().await.remove(0);
    fs::rename(f.root.join("old.md"), f.root.join("new.md")).unwrap();
    f.publisher
        .hint(Ok(Event::new(EventKind::Modify(ModifyKind::Name(
            RenameMode::Any,
        )))
        .add_path(f.root.join("new.md"))));
    f.sync().await;
    let updated = f.sources().await.remove(0);
    assert_eq!(updated.relative_path, "new.md");
    assert_eq!(updated.document, source.document);
    assert_eq!(
        f.publisher.repository.selections().await.unwrap()[0].id,
        selection.id
    );
    f.close().await;
}

fn rename_hint(from: PathBuf, to: PathBuf) -> Event {
    Event::new(EventKind::Modify(ModifyKind::Name(RenameMode::Both)))
        .add_path(from)
        .add_path(to)
}

async fn restart_pending_rename(kind: SelectionKind, metadata_committed: bool) {
    let mut f = Fixture::new().await;
    fs::write(f.root.join("a.md"), "original").unwrap();
    let selected_path = if kind == SelectionKind::File {
        "a.md"
    } else {
        ""
    };
    let selection = f.select(selected_path, kind).await;
    f.sync().await;
    let original = f.sources().await.remove(0);
    let children_request = ListItems {
        space: f.publisher.repository.space(),
        item_id: Some(f.project.item_id.clone()),
        after: String::new(),
        limit: 128,
    };
    let children = f
        .owner
        .item_children(children_request.clone())
        .await
        .unwrap();
    let original_edge = children.entries[0].edge.clone();
    assert_eq!(original_edge.as_ref().unwrap().name, "a.md");
    let before = f
        .owner
        .item_body_get(original.document.clone().unwrap())
        .await
        .unwrap();
    f.publisher.watch.close();
    let row = f
        .publisher
        .repository
        .source_at(&f.project.project_id, "a.md")
        .await
        .unwrap()
        .unwrap();
    fs::rename(f.root.join("a.md"), f.root.join("b.md")).unwrap();
    let previous: Fingerprint = decode(row.fingerprint.as_deref().unwrap()).unwrap();
    assert!(previous.same_file(&filesystem::fingerprint(&f.root, "b.md").unwrap()));
    let pending = f
        .publisher
        .repository
        .stage(&row, "b.md".into(), SourceStatus::Ready, None, None, None)
        .await
        .unwrap();
    if metadata_committed {
        f.publisher
            .repository
            .apply_metadata(&pending, row.item_id.as_deref().unwrap())
            .await
            .unwrap();
    }
    // Exit at either durable boundary before finish, closing the actual database.
    // On startup b.md is the only traversal candidate, ahead of the old-row sweep.
    f.close().await;
    f.owner = Owner::open(&f.url).await.unwrap();
    f.publisher = Publisher::open(f.owner.clone(), "publisher-tests".into())
        .await
        .unwrap();
    assert_eq!(
        f.publisher.repository.pending(&row.id).await.unwrap(),
        Some(pending)
    );
    let mut changes = f.publisher.repository.source_changes();
    assert!(
        f.publisher
            .repository
            .source_at(&f.project.project_id, "b.md")
            .await
            .unwrap()
            .is_none()
    );
    f.sync().await;
    assert!(
        changes.has_changed().unwrap(),
        "recovered rename must notify"
    );
    changes.borrow_and_update();
    f.sync().await;
    assert!(
        !changes.has_changed().unwrap(),
        "completed rename replay is quiet"
    );
    let sources = f.sources().await;
    assert_eq!(sources.len(), 1);
    assert_eq!(sources[0].source_id, original.source_id);
    assert_eq!(sources[0].selection_id, original.selection_id);
    assert_eq!(sources[0].document, original.document);
    assert_eq!(sources[0].relative_path, "b.md");
    assert_eq!(sources[0].status, SourceStatus::Ready);
    assert!(
        f.publisher
            .repository
            .pending(&row.id)
            .await
            .unwrap()
            .is_none()
    );
    let children = f.owner.item_children(children_request).await.unwrap();
    assert_eq!(children.entries.len(), 1);
    assert_eq!(children.entries[0].edge, original_edge);
    let after = f
        .owner
        .item_body_get(original.document.clone().unwrap())
        .await
        .unwrap();
    assert_eq!(after.state.applied_version, before.state.applied_version);
    assert_eq!(after.text, before.text);
    let current = f.publisher.repository.selections().await.unwrap().remove(0);
    assert_eq!(current.id, selection.id);
    assert_eq!(
        current.relative_path,
        if kind == SelectionKind::File {
            "b.md"
        } else {
            ""
        }
    );
    fs::write(f.root.join("b.md"), "edit after recovery").unwrap();
    f.sync().await;
    assert_eq!(f.sources().await.len(), 1);
    assert_eq!(f.body(&original).await, "edit after recovery");
    f.close().await;
}

#[tokio::test]
async fn publisher_restarts_pending_directory_rename_before_allocating_target_identity() {
    for metadata_committed in [false, true] {
        restart_pending_rename(SelectionKind::Directory, metadata_committed).await;
    }
}

#[tokio::test]
async fn publisher_restarts_pending_file_rename_before_loading_selection() {
    for metadata_committed in [false, true] {
        restart_pending_rename(SelectionKind::File, metadata_committed).await;
    }
}

#[tokio::test]
async fn publisher_proven_rename_reuses_id_but_offline_copy_does_not() {
    let mut f = Fixture::new().await;
    fs::write(f.root.join("old.md"), "same text").unwrap();
    f.select("", SelectionKind::Directory).await;
    f.sync().await;
    let original = f.sources().await.remove(0);
    fs::rename(f.root.join("old.md"), f.root.join("new.md")).unwrap();
    f.publisher.hint(Ok(rename_hint(
        f.root.join("old.md"),
        f.root.join("new.md"),
    )));
    f.sync().await;
    let renamed = f.sources().await.remove(0);
    assert_eq!(renamed.relative_path, "new.md");
    assert_eq!(renamed.document, original.document);
    // An equal-content copy and a source deletion are not proof of a rename.
    f.publisher.close().await.unwrap();
    fs::write(f.root.join("copy.md"), "same text").unwrap();
    fs::remove_file(f.root.join("new.md")).unwrap();
    f.publisher = Publisher::open(f.owner.clone(), "publisher-tests".into())
        .await
        .unwrap();
    f.sync().await;
    let sources = f.sources().await;
    assert_eq!(sources.len(), 2);
    let copy = sources
        .iter()
        .find(|s| s.relative_path == "copy.md")
        .unwrap();
    assert_ne!(copy.document, original.document);
    assert_eq!(
        sources
            .iter()
            .find(|s| s.relative_path == "new.md")
            .unwrap()
            .status,
        SourceStatus::Missing
    );
    assert_eq!(f.body(&original).await, "same text");
    f.close().await;
}

#[tokio::test]
async fn publisher_file_selection_follows_only_a_verified_rename() {
    let mut f = Fixture::new().await;
    fs::write(f.root.join("old.md"), "original").unwrap();
    let selection = f.select("old.md", SelectionKind::File).await;
    f.sync().await;
    let original = f.sources().await.remove(0);
    fs::rename(f.root.join("old.md"), f.root.join("new.md")).unwrap();
    f.publisher.hint(Ok(rename_hint(
        f.root.join("old.md"),
        f.root.join("new.md"),
    )));
    f.sync().await;
    let selected = f.publisher.repository.selections().await.unwrap().remove(0);
    assert_eq!(selected.id, selection.id);
    assert_eq!(selected.relative_path, "new.md");
    fs::write(f.root.join("old.md"), "unselected new file").unwrap();
    fs::write(f.root.join("new.md"), "later edit").unwrap();
    f.sync().await;
    assert_eq!(f.sources().await.len(), 1);
    assert_eq!(f.body(&original).await, "later edit");
    f.close().await;
}

#[tokio::test]
async fn publisher_bounded_batches_overflow_and_no_outside_event_upload() {
    let mut f = Fixture::new().await;
    fs::create_dir(f.root.join("chosen")).unwrap();
    for i in 0..(SCAN_BATCH * 2 + 5) {
        fs::write(f.root.join(format!("chosen/{i}.txt")), format!("{i}")).unwrap();
    }
    fs::write(f.root.join("unselected.txt"), "private").unwrap();
    f.select("chosen", SelectionKind::Directory).await;
    for _ in 0..EVENT_CAPACITY + 100 {
        f.publisher.hint(Ok(
            Event::new(EventKind::Any).add_path(f.root.join("chosen/0.txt"))
        ));
    }
    let reports = f.sync().await;
    assert!(reports.len() > 2);
    assert!(reports.iter().any(|r| r.events_overflowed));
    let mut after = String::new();
    let mut total = 0;
    loop {
        let page = f
            .publisher
            .repository
            .sources(&f.project.project_id, after.clone(), 17)
            .await
            .unwrap();
        if page.is_empty() {
            break;
        }
        assert!(page.len() <= 17);
        assert!(
            page.iter()
                .all(|r| r.relative_path.starts_with("chosen/") && r.status == SourceStatus::Ready)
        );
        after = page.last().unwrap().source_id.clone();
        total += page.len();
    }
    assert_eq!(total, SCAN_BATCH * 2 + 5);
    f.close().await;
}

#[tokio::test]
async fn publisher_permission_and_size_failures_keep_last_good() {
    let mut f = Fixture::new().await;
    let file = f.root.join("a.txt");
    fs::write(&file, "safe").unwrap();
    f.select("a.txt", SelectionKind::File).await;
    f.sync().await;
    let original = f.sources().await.remove(0);
    fs::write(&file, vec![b'x'; MAX_TEXT_BYTES + 1]).unwrap();
    f.sync().await;
    assert_eq!(
        f.sources().await.remove(0).status,
        SourceStatus::Failed(SourceProblem::TooLarge)
    );
    assert_eq!(f.body(&original).await, "safe");
    fs::write(&file, "changed").unwrap();
    fs::set_permissions(&file, fs::Permissions::from_mode(0o0)).unwrap();
    // This contract requires an ordinary user; a privileged test runner cannot
    // demonstrate permission denial and must not count this as a passing case.
    let error = fs::File::open(&file).expect_err("run publisher contracts as an unprivileged user");
    assert_eq!(error.kind(), std::io::ErrorKind::PermissionDenied);
    f.sync().await;
    assert_eq!(
        f.sources().await.remove(0).status,
        SourceStatus::Failed(SourceProblem::PermissionDenied)
    );
    assert_eq!(f.body(&original).await, "safe");
    fs::set_permissions(&file, fs::Permissions::from_mode(0o600)).unwrap();
    f.sync().await;
    assert_eq!(f.body(&original).await, "changed");
    f.close().await;
}

#[tokio::test]
async fn publisher_project_identity_is_node_local_and_root_is_never_replicated() {
    let mut f = Fixture::new().await;
    assert_eq!(
        uuid::Uuid::parse_str(&f.project.project_id)
            .unwrap()
            .get_version_num(),
        7
    );
    assert_eq!(
        f.publisher
            .repository
            .resolve_project(&f.project.project_id)
            .await
            .unwrap(),
        f.root
    );
    let item = f
        .owner
        .item_snapshot(GetItem {
            space: f.publisher.repository.space(),
            item_id: f.project.item_id.clone(),
        })
        .await
        .unwrap();
    let metadata = serde_json::to_string(&item).unwrap();
    assert!(!metadata.contains(f.root.to_str().unwrap()));
    assert!(metadata.contains(&f.project.execution_node_id));
    let other = Owner::open("sqlite::memory:").await.unwrap();
    let other_repo = ProjectRepository::open(other.clone(), "publisher-tests".into())
        .await
        .unwrap();
    assert!(
        other_repo
            .resolve_project(&f.project.project_id)
            .await
            .is_err()
    );
    let other_workspace = ProjectRepository::open(f.owner.clone(), "other-workspace".into())
        .await
        .unwrap();
    assert!(
        other_workspace
            .resolve_project(&f.project.project_id)
            .await
            .is_err()
    );
    fs::remove_dir(&f.root).unwrap();
    assert!(
        f.publisher
            .repository
            .resolve_project(&f.project.project_id)
            .await
            .is_err()
    );
    other.close().await.unwrap();
    f.close().await;
}

#[tokio::test]
async fn publisher_replays_a_committed_body_after_lost_completion_without_duplicates() {
    let mut f = Fixture::new().await;
    fs::write(f.root.join("a.md"), "initial").unwrap();
    let selection = f.select("a.md", SelectionKind::File).await;
    f.sync().await;
    let original = f.sources().await.remove(0);
    let row = f
        .publisher
        .repository
        .source_at(&f.project.project_id, "a.md")
        .await
        .unwrap()
        .unwrap();
    fs::write(f.root.join("a.md"), "durable next text").unwrap();
    let Observation::Text {
        text,
        fingerprint,
        hash,
    } = filesystem::read_text(&f.root, "a.md", None)
    else {
        panic!("stable text expected")
    };
    let pending = f
        .publisher
        .repository
        .stage(
            &row,
            row.path.clone(),
            SourceStatus::Ready,
            Some(text.clone()),
            Some(encode(&fingerprint).unwrap()),
            Some(hash),
        )
        .await
        .unwrap();
    let request = EditItemBody {
        key: original.document.clone().unwrap(),
        command_id: format!("aster.publish.body:{}", pending.command_id),
        expected_version: None,
        text,
    };
    let committed = f.owner.item_body_edit(request.clone()).await.unwrap();
    assert!(!committed.receipt.duplicate);
    f.close().await;
    f.owner = Owner::open(&f.url).await.unwrap();
    f.publisher = Publisher::open(f.owner.clone(), "publisher-tests".into())
        .await
        .unwrap();
    let mut changes = f.publisher.repository.source_changes();
    f.sync().await;
    assert!(
        changes.has_changed().unwrap(),
        "recovered content commit must notify"
    );
    changes.borrow_and_update();
    f.sync().await;
    assert!(
        !changes.has_changed().unwrap(),
        "completed content replay is quiet"
    );
    let duplicate = f.owner.item_body_edit(request).await.unwrap();
    assert!(duplicate.receipt.duplicate);
    assert_eq!(duplicate.receipt.batch_id, committed.receipt.batch_id);
    assert!(
        f.publisher
            .repository
            .pending(&row.id)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(f.sources().await.remove(0).document, original.document);
    assert_eq!(f.body(&original).await, "durable next text");
    assert_eq!(
        f.publisher.repository.selections().await.unwrap()[0].id,
        selection.id
    );
    f.close().await;
}

#[tokio::test]
async fn publisher_notify_wakeup_and_close_leave_the_owner_usable() {
    let mut f = Fixture::new().await;
    let queue = f.publisher.queue_observer();
    fs::write(f.root.join("a.md"), "before").unwrap();
    f.select("a.md", SelectionKind::File).await;
    f.sync().await;
    let source = f.sources().await.remove(0);
    f.publisher.dirty = false;
    let before = queue.snapshot();
    fs::write(f.root.join("a.md"), "notify change").unwrap();
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            f.publisher.next_batch().await.unwrap();
            if f.body(&source).await == "notify change" {
                break;
            }
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "native notify did not wake publication (unavailable={}, before={before:?}, after={:?})",
            f.publisher.watch.unavailable,
            queue.snapshot()
        )
    });
    assert!(queue.snapshot().dequeued > before.dequeued);
    let window = queue.start_window().unwrap();
    f.publisher.close().await.unwrap();
    f.publisher.close().await.unwrap();
    let closed = queue.snapshot();
    assert!(closed.closed);
    assert_eq!(closed.resident, 0);
    assert_eq!(closed.enqueued, closed.dequeued + closed.discarded_on_close);
    assert_eq!(window.finish().current, closed);
    assert!(f.publisher.reconcile_batch().await.is_err());
    assert_eq!(f.body(&source).await, "notify change");
    f.owner.close().await.unwrap();
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn native_vnodes_follow_replacement_rename_and_nested_edits() {
    let mut f = Fixture::new().await;
    let old = f.root.join("old.md");
    let renamed = f.root.join("renamed.md");
    let nested = f.root.join("docs/sub/note.txt");
    fs::create_dir_all(nested.parent().unwrap()).unwrap();
    fs::write(&old, "original").unwrap();
    fs::write(&nested, "nested").unwrap();
    fs::write(f.root.join("unselected.md"), "private").unwrap();
    f.select("old.md", SelectionKind::File).await;
    f.select("docs", SelectionKind::Directory).await;
    f.sync().await;
    let original = f
        .sources()
        .await
        .into_iter()
        .find(|s| s.relative_path == "old.md")
        .unwrap();
    async fn change(
        f: &mut Fixture,
        path: &Path,
        expected: &str,
        apply: impl FnOnce(),
    ) -> PublishedSource {
        let queue = f.publisher.queue_observer();
        let before = queue.snapshot().dequeued;
        let mut next = Box::pin(f.publisher.next_batch());
        assert!(futures::poll!(next.as_mut()).is_pending());
        apply();
        let report = tokio::time::timeout(Duration::from_secs(8), next)
            .await
            .expect("native notification")
            .unwrap();
        assert!(report.complete && !report.watch_unavailable);
        assert!(queue.snapshot().dequeued > before);
        let sources = f.sources().await;
        assert!(!sources.iter().any(|s| s.relative_path == "unselected.md"));
        let source = sources
            .into_iter()
            .find(|s| f.root.join(&s.relative_path) == path)
            .unwrap();
        assert_eq!(f.body(&source).await, expected);
        source
    }

    let temp = f.root.join("save.tmp");
    let replaced = change(&mut f, &old, "replaced", || {
        fs::write(&temp, "replaced").unwrap();
        fs::rename(&temp, &old).unwrap();
    })
    .await;
    assert_eq!(replaced.document, original.document);
    change(&mut f, &old, "edited", || {
        fs::write(&old, "edited").unwrap()
    })
    .await;
    let moved = change(&mut f, &renamed, "edited", || {
        fs::rename(&old, &renamed).unwrap()
    })
    .await;
    assert_eq!(moved.source_id, original.source_id);
    assert_eq!(moved.document, original.document);
    change(&mut f, &renamed, "after move", || {
        fs::write(&renamed, "after move").unwrap()
    })
    .await;
    change(&mut f, &nested, "nested edit", || {
        fs::write(&nested, "nested edit").unwrap()
    })
    .await;
    let new_note = f.root.join("docs/sub/new/deeper/note.md");
    change(&mut f, &new_note, "new", || {
        fs::create_dir_all(new_note.parent().unwrap()).unwrap();
        fs::write(&new_note, "new").unwrap();
    })
    .await;
    change(&mut f, &new_note, "new edit", || {
        fs::write(&new_note, "new edit").unwrap();
    })
    .await;
    assert_eq!(f.sources().await.len(), 3);
    f.close().await;
}

#[tokio::test]
async fn notify_edits_wake_during_watch_backoff_and_after_atomic_replacement() {
    use notify::{RecursiveMode, Watcher};

    let mut f = Fixture::new().await;
    fs::create_dir_all(f.root.join("docs/sub")).unwrap();
    fs::write(f.root.join("a.md"), "before").unwrap();
    fs::write(f.root.join("docs/sub/b.md"), "nested").unwrap();
    f.select("a.md", SelectionKind::File).await;
    f.select("docs", SelectionKind::Directory).await;
    f.reopen_with_missing_watch_parent().await;
    assert!(f.sync().await.last().unwrap().watch_unavailable);
    let sources = f.sources().await;
    let mut watcher = f.publisher.watch.manual_watcher();
    watcher.watch(&f.root, RecursiveMode::NonRecursive).unwrap();
    watcher
        .watch(&f.root.join("docs"), RecursiveMode::Recursive)
        .unwrap();
    let queue = f.publisher.queue_observer();
    let rebuilds = f.publisher.watch.rebuilds;
    let retry = f.publisher.next_watch_refresh;
    tokio::time::timeout(Duration::from_secs(8), async {
        for (relative, text, replace) in [
            ("a.md", "edited", false),
            ("a.md", "replaced", true),
            ("a.md", "edited again", false),
            ("docs/sub/b.md", "nested edit", false),
        ] {
            let path = f.root.join(relative);
            let source = sources
                .iter()
                .find(|s| s.relative_path == relative)
                .unwrap();
            let before = queue.snapshot().dequeued;
            let mut batch = Box::pin(f.publisher.next_batch());
            assert!(futures::poll!(batch.as_mut()).is_pending());
            if replace {
                let tmp = f.root.join("save.tmp");
                fs::write(&tmp, text).unwrap();
                fs::rename(tmp, &path).unwrap();
            } else {
                fs::write(&path, text).unwrap();
            }
            watcher.poll().unwrap();
            let report = batch.await.unwrap();
            assert!(report.complete && report.watch_unavailable);
            assert_eq!(f.body(source).await, text);
            assert!(queue.snapshot().dequeued > before);
            assert_eq!(f.publisher.watch.rebuilds, rebuilds);
            assert_eq!(f.publisher.next_watch_refresh, retry);
        }
    })
    .await
    .expect("a failed watch must not delay notify events for a healthy file");
    drop(watcher);
    f.close().await;
}

#[tokio::test]
async fn publisher_drop_releases_queued_hints_without_observer_retaining_owner() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let publisher = Publisher::open(owner.clone(), "queue-drop".into())
        .await
        .unwrap();
    let owner_refs = Arc::strong_count(&owner);
    let queue = publisher.queue_observer();
    let retained = queue.clone();
    let window = queue.start_window().unwrap();
    assert_eq!(Arc::strong_count(&owner), owner_refs);
    for _ in 0..3 {
        publisher.hint(Ok(Event::new(EventKind::Any)));
    }
    assert_eq!(queue.snapshot().resident, 3);
    drop(publisher);
    let closed = retained.snapshot();
    assert!(closed.closed);
    assert_eq!(closed.resident, 0);
    assert_eq!(closed.enqueued, 3);
    assert_eq!(closed.dequeued, 0);
    assert_eq!(closed.discarded_on_close, 3);
    assert_eq!(Arc::strong_count(&owner), owner_refs - 1);
    owner.close().await.unwrap();
    let weak_owner = Arc::downgrade(&owner);
    drop(owner);
    assert!(weak_owner.upgrade().is_none());
    assert_eq!(window.finish().current, closed);
    assert_eq!(retained.snapshot(), queue.snapshot());
}

#[tokio::test]
async fn missing_watch_parent_waits_between_attempts_and_recovers_on_deadline() {
    let mut f = Fixture::new().await;
    let (away, parent) = f.reopen_with_missing_watch_parent().await;

    for attempt in 1..=2 {
        let report = f.publisher.next_batch().await.unwrap();
        assert!(report.complete && report.watch_unavailable);
        let retry = f.publisher.next_watch_refresh;
        assert!(retry > Instant::now());
        f.publisher.accept_hint(watch::Hint::Unavailable);
        assert!(f.publisher.next_batch().await.unwrap().watch_unavailable);
        assert_eq!(f.publisher.watch.rebuilds, attempt);
        assert_eq!(f.publisher.next_watch_refresh, retry);

        // Freeze only the idle wait. SQLite and file operations use real I/O.
        tokio::time::pause();
        assert!(
            tokio::time::timeout_at(retry - Duration::from_secs(1), f.publisher.next_batch())
                .await
                .is_err()
        );
        tokio::time::advance(Duration::from_secs(1)).await;
        tokio::time::resume();
    }

    fs::rename(away, parent).unwrap();
    let report = f.publisher.next_batch().await.unwrap();
    assert!(report.complete && !report.watch_unavailable);
    let source = f.sources().await.remove(0);
    assert_eq!(f.body(&source).await, "recovered");
    f.close().await;
}

#[tokio::test]
async fn reconcile_skips_redundant_watch_rebuild_and_recovers_dirty_watches() {
    let mut f = Fixture::new().await;
    fs::write(f.root.join("a.md"), "v1").unwrap();
    let open_rebuilds = f.publisher.watch.rebuilds;
    assert_eq!(open_rebuilds, 1);

    f.select("a.md", SelectionKind::File).await;
    let after_select = f.publisher.watch.rebuilds;
    assert_eq!(after_select, open_rebuilds + 1);
    assert!(!f.publisher.watches_dirty);

    // Initial publication right after select must not tear down and recreate the watcher.
    f.sync().await;
    assert_eq!(f.publisher.watch.rebuilds, after_select);
    let source = f.sources().await.remove(0);
    assert_eq!(f.body(&source).await, "v1");

    // Normal content changes must not rebuild a healthy watcher either.
    fs::write(f.root.join("a.md"), "v2").unwrap();
    f.sync().await;
    assert_eq!(f.publisher.watch.rebuilds, after_select);
    assert_eq!(f.body(&source).await, "v2");

    // Explicit reconcile request rebuilds watches once and clears watches_dirty.
    f.publisher.request_reconcile();
    assert!(f.publisher.watches_dirty);
    f.sync().await;
    assert_eq!(f.publisher.watch.rebuilds, after_select + 1);
    assert!(!f.publisher.watches_dirty);

    // Hint::Unavailable triggers a single recovery rebuild on the next cycle.
    f.publisher.accept_hint(watch::Hint::Unavailable);
    assert!(f.publisher.watch.unavailable);
    assert!(f.publisher.watches_dirty);
    f.sync().await;
    assert_eq!(f.publisher.watch.rebuilds, after_select + 2);
    assert!(!f.publisher.watch.unavailable);
    assert!(!f.publisher.watches_dirty);

    // Kernel rescan flag triggers a watch rebuild even without watch.unavailable.
    f.publisher.hint(Ok(
        Event::new(EventKind::Other).set_flag(notify::event::Flag::Rescan)
    ));
    f.sync().await;
    assert_eq!(f.publisher.watch.rebuilds, after_select + 3);
    assert!(!f.publisher.watches_dirty);

    // Structural events on a selected directory root trigger a watch rebuild.
    let subdir = f.root.join("dir");
    fs::create_dir(&subdir).unwrap();
    f.select("dir", SelectionKind::Directory).await;
    let after_dir_select = f.publisher.watch.rebuilds;
    f.sync().await;
    assert_eq!(f.publisher.watch.rebuilds, after_dir_select);
    f.publisher.hint(Ok(Event::new(EventKind::Create(
        notify::event::CreateKind::Folder,
    ))
    .add_path(subdir)));
    f.sync().await;
    assert_eq!(f.publisher.watch.rebuilds, after_dir_select + 1);
    assert!(!f.publisher.watches_dirty);

    // Direct reconcile_batch() still repairs watches once next_watch_refresh elapses,
    // even when next_reconcile was pushed forward by recent content edits.
    f.publisher.next_reconcile = Instant::now() + Duration::from_secs(60);
    f.publisher.next_watch_refresh = Instant::now();
    f.sync().await;
    assert_eq!(f.publisher.watch.rebuilds, after_dir_select + 2);
    assert!(!f.publisher.watches_dirty);

    // Same-instance cancellation and resumption of reconcile_batch() does not rebuild redundantly.
    fs::write(f.root.join("a.md"), "v3").unwrap();
    {
        let mut batch = std::pin::pin!(f.publisher.reconcile_batch());
        poll_fn(|cx| {
            assert!(batch.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
    }
    f.sync().await;
    assert_eq!(f.publisher.watch.rebuilds, after_dir_select + 2);
    assert_eq!(f.body(&source).await, "v3");

    // Idle next_batch() wakes at next_watch_refresh even if next_reconcile is later.
    f.publisher.dirty = false;
    f.publisher.next_reconcile = Instant::now() + Duration::from_secs(60);
    f.publisher.next_watch_refresh = Instant::now();
    f.publisher.next_batch().await.unwrap();
    assert_eq!(f.publisher.watch.rebuilds, after_dir_select + 3);
    assert!(!f.publisher.watches_dirty);

    f.close().await;
}
