//! Read-only publication of explicitly selected local UTF-8 sources.
//!
//! A host owns one Publisher per execution owner/workspace and drives next_batch.
//! Each call performs at most SCAN_BATCH traversal/source steps. Notifications are
//! bounded hints; startup, overflow and periodic reconciliation recover lost hints.
//! Source/project state uses the existing Weft database actor. Immutable publish
//! intents bridge independently committing Item operations, without nested SQL
//! transactions. Closing drains file reads and leaves the borrowed owner open.

mod entities;
mod filesystem;
mod queue;
mod repository;
mod types;
mod watch;

pub use queue::{
    PublisherQueueObserver, PublisherQueueSnapshot, PublisherQueueWindow,
    PublisherQueueWindowSnapshot,
};
pub use repository::ProjectRepository;
pub use types::*;

use entities::{intent, source};
use filesystem::{Fingerprint, Observation, Scan, ScanEntry};
use repository::{decode, encode, file_title, invalid_schema};
use std::{
    collections::{BTreeMap, VecDeque},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::{task::JoinHandle, time::Instant};
use weft_core::{
    ConnectError,
    items::{
        ApplyItems, EditItemBody, ItemBodyKey, ItemContentKind, ItemMutation, ItemOrderTarget,
        ItemRef, SelectItemBody,
    },
    service::Owner,
};

const RECONCILE_INTERVAL: Duration = Duration::from_secs(30);
const DEBOUNCE: Duration = Duration::from_millis(100);

struct Scope {
    selection: Selection,
    root: PathBuf,
    scan: Option<Scan>,
    scan_job: Option<JoinHandle<(Scan, Vec<ScanEntry>, bool)>>,
    entries: VecDeque<ScanEntry>,
    scanning_done: bool,
    after: String,
    rows: VecDeque<source::Model>,
    sweep_done: bool,
}

struct LiveSource {
    path: String,
    fingerprint: Fingerprint,
}

pub struct Publisher {
    repository: ProjectRepository,
    watch: watch::Watch,
    selections: VecDeque<Selection>,
    scope: Option<Scope>,
    epoch: String,
    cycle: bool,
    dirty: bool,
    watches_dirty: bool,
    file_scope_dirty: bool,
    reset_pending: bool,
    next_reconcile: Instant,
    next_watch_refresh: Instant,
    candidate: Option<String>,
    read: Option<JoinHandle<Observation>>,
    closed: bool,
    close_error: Option<ConnectError>,
    // Only paired notifications or birth identities observed during this process
    // can move identities. Startup never matches saved inodes or equal content.
    renames: VecDeque<(PathBuf, PathBuf)>,
    rename_candidates: VecDeque<PathBuf>,
    live: BTreeMap<(String, u64, u64), LiveSource>,
}

impl Publisher {
    pub async fn open(owner: Arc<Owner>, workspace: String) -> Result<Self> {
        let repository = ProjectRepository::open(owner, workspace).await?;
        let mut publisher = Self {
            repository,
            watch: watch::Watch::new(),
            selections: VecDeque::new(),
            scope: None,
            epoch: String::new(),
            cycle: false,
            dirty: true,
            watches_dirty: true,
            file_scope_dirty: false,
            reset_pending: false,
            next_reconcile: Instant::now(),
            next_watch_refresh: Instant::now(),
            candidate: None,
            read: None,
            closed: false,
            close_error: None,
            renames: VecDeque::new(),
            rename_candidates: VecDeque::new(),
            live: BTreeMap::new(),
        };
        publisher.refresh_watches().await?;
        Ok(publisher)
    }

    pub fn repository(&self) -> &ProjectRepository {
        &self.repository
    }

    /// Observes only this Publisher's bounded notify hint queue. The handle
    /// remains readable after close/drop and does not keep the Publisher alive.
    pub fn queue_observer(&self) -> PublisherQueueObserver {
        self.watch.queue_observer()
    }

    /// Host file pickers call this only after the user explicitly chooses a path.
    /// A project by itself grants no publication scope.
    pub async fn select(
        &mut self,
        project_id: &str,
        path: PathBuf,
        kind: SelectionKind,
    ) -> Result<Selection> {
        self.ensure_open()?;
        let path = relative(&path)?;
        let root = self.repository.resolve_project(project_id).await?;
        let file = filesystem::open_source(&root, &path, kind == SelectionKind::Directory)
            .map_err(|_| {
                ConnectError::failed_precondition("selected source is unavailable or is a symlink")
            })?;
        let metadata = file
            .metadata()
            .map_err(|_| ConnectError::failed_precondition("selected source is unavailable"))?;
        if (kind == SelectionKind::File && !metadata.is_file())
            || (kind == SelectionKind::Directory && !metadata.is_dir())
        {
            return Err(ConnectError::invalid_argument(
                "selected source has the wrong kind",
            ));
        }
        self.invalidate_cycle();
        let selection = self.repository.select(project_id, &path, kind).await?;
        self.reset_cycle().await?;
        self.refresh_watches().await?;
        Ok(selection)
    }

    /// Stops future source reads immediately. The reconciliation sweep publishes
    /// deselection metadata and releases body selection, retaining history.
    pub async fn deselect(&mut self, selection_id: &str) -> Result<()> {
        self.ensure_open()?;
        // A started owner operation can commit after this future is dropped.
        // Invalidate before submitting it, and retain that state while draining.
        self.invalidate_cycle();
        self.repository.set_selected(selection_id, false).await?;
        self.reset_cycle().await?;
        self.refresh_watches().await
    }

    /// Accept system wakeups through the same bounded queue as notify. This is
    /// useful when a host reports volume reconnects or receives paired renames.
    pub fn hint(&self, event: notify::Result<notify::Event>) {
        if !self.closed {
            self.watch.hint(event);
        }
    }

    pub fn request_reconcile(&mut self) {
        self.dirty = true;
        self.watches_dirty = true;
    }

    /// Waits for work when idle; hosts can cancel this future and later resume it.
    /// Durable intents retain any operation already accepted by the owner.
    pub async fn next_batch(&mut self) -> Result<BatchReport> {
        self.ensure_open()?;
        if !self.cycle
            && !self.dirty
            && !self.reset_pending
            && self.renames.is_empty()
            && self.rename_candidates.is_empty()
        {
            let deadline = self.next_reconcile.min(self.next_watch_refresh);
            if Instant::now() < deadline {
                let lifetime = self.repository.owner.lifetime();
                tokio::select! {
                    _ = lifetime.cancelled() => return Err(ConnectError::failed_precondition("publisher owner is closed")),
                    hint = self.watch.recv() => {
                        if let Some(hint) = hint { self.accept_hint(hint); }
                        tokio::time::sleep(DEBOUNCE).await;
                    },
                    _ = tokio::time::sleep_until(deadline) => {}
                }
            }
            self.dirty = true;
        }
        self.reconcile_batch().await
    }

    /// Advance one bounded reconciliation batch without waiting for a notification.
    /// Repeated calls until complete are also a deterministic startup/reconnect API.
    pub async fn reconcile_batch(&mut self) -> Result<BatchReport> {
        self.ensure_open()?;
        if self.reset_pending {
            self.reset_cycle().await?;
        }
        let mut report = BatchReport::default();
        for _ in 0..EVENT_CAPACITY {
            match self.watch.try_recv() {
                Ok(hint) => self.accept_hint(hint),
                Err(_) => break,
            }
        }
        report.events_overflowed = self.watch.take_overflow();
        if report.events_overflowed {
            self.renames.clear();
            self.rename_candidates.clear();
            self.live.clear();
            self.dirty = true;
            self.watches_dirty = true;
        }
        report.watch_unavailable = self.watch.unavailable;
        self.recover_renames(&mut report).await?;
        if report.examined == SCAN_BATCH {
            return Ok(report);
        }
        if !self.renames.is_empty() || !self.rename_candidates.is_empty() {
            // Reconcile hints without restarting the directory walk; a frequently
            // renamed file must not starve other selected files.
            self.watches_dirty = true;
            self.file_scope_dirty = true;
            if let Some(job) = self.read.as_mut() {
                let result = job.await;
                self.read = None;
                if result.is_err() {
                    return Err(self.worker_failed("source read worker failed"));
                }
            }
            while let Some((from, to)) = self.renames.front().cloned() {
                if report.examined >= SCAN_BATCH / 2 {
                    break;
                }
                self.prove_rename(&from, &to).await?;
                self.renames.pop_front();
                report.examined += 1;
            }
            while let Some(path) = self.rename_candidates.front().cloned() {
                if report.examined >= SCAN_BATCH / 2 {
                    break;
                }
                for selection in self.repository.selections().await? {
                    let root = PathBuf::from(
                        self.repository
                            .local_project(&selection.project_id)
                            .await?
                            .root,
                    );
                    if let Ok(path) = path.strip_prefix(&root)
                        && let Ok(path) = relative(path)
                    {
                        self.prove_live_rename(&selection, &root, &path).await?;
                    }
                }
                self.rename_candidates.pop_front();
                report.examined += 1;
            }
            self.refresh_file_scope().await?;
            self.refresh_watches().await?;
        }
        if self.file_scope_dirty {
            self.refresh_file_scope().await?;
        }
        if !self.cycle {
            if self.watches_dirty || Instant::now() >= self.next_watch_refresh {
                self.refresh_watches().await?;
            }
            report.watch_unavailable = self.watch.unavailable;
            self.selections = self.repository.scan_selections(true).await?.into();
            self.epoch = uuid::Uuid::now_v7().to_string();
            self.cycle = true;
            self.dirty = false;
        }
        while report.examined < SCAN_BATCH {
            if self.scope.is_none() {
                let Some(selection) = self.selections.front().cloned() else {
                    self.cycle = false;
                    self.next_reconcile = Instant::now() + RECONCILE_INTERVAL;
                    report.complete = true;
                    return Ok(report);
                };
                let root = PathBuf::from(
                    self.repository
                        .local_project(&selection.project_id)
                        .await?
                        .root,
                );
                let scan = selection
                    .selected
                    .then(|| Scan::new(root.clone(), selection.clone()));
                self.scope = Some(Scope {
                    scanning_done: !selection.selected,
                    selection,
                    root,
                    scan,
                    scan_job: None,
                    entries: VecDeque::new(),
                    after: String::new(),
                    rows: VecDeque::new(),
                    sweep_done: false,
                });
                self.selections.pop_front();
            }
            if let Some(path) = self.candidate.clone() {
                self.publish_path(&path, &mut report).await?;
                self.candidate = None;
                report.examined += 1;
                continue;
            }
            let scope = self.scope.as_mut().ok_or_else(invalid_schema)?;
            if !scope.entries.is_empty() {
                match scope.entries.pop_front().ok_or_else(invalid_schema)? {
                    ScanEntry::Candidate(path) => {
                        #[cfg(target_os = "macos")]
                        if scope.selection.kind == SelectionKind::Directory {
                            self.watch.observe(&scope.root.join(&path));
                            report.watch_unavailable |= self.watch.unavailable;
                        }
                        self.candidate = Some(path);
                        continue;
                    }
                    #[cfg(target_os = "macos")]
                    ScanEntry::Directory(path) => {
                        self.watch.observe(&scope.root.join(path));
                        report.watch_unavailable |= self.watch.unavailable;
                    }
                    ScanEntry::Problem(path, problem) => {
                        report.rejected += 1;
                        report.problems.push((path, problem));
                    }
                    ScanEntry::Skipped => {}
                }
                report.examined += 1;
                continue;
            }
            if !scope.scanning_done {
                if scope.scan_job.is_none() {
                    let mut scan = scope.scan.take().ok_or_else(invalid_schema)?;
                    let count = SCAN_BATCH - report.examined;
                    scope.scan_job = Some(tokio::task::spawn_blocking(move || {
                        let mut entries = Vec::with_capacity(count);
                        let mut done = false;
                        for _ in 0..count {
                            if let Some(entry) = scan.next() {
                                entries.push(entry);
                            } else {
                                done = true;
                                break;
                            }
                        }
                        (scan, entries, done)
                    }));
                }
                let result = scope.scan_job.as_mut().ok_or_else(invalid_schema)?.await;
                scope.scan_job = None;
                let (scan, entries, done) = match result {
                    Ok(result) => result,
                    Err(_) => return Err(self.worker_failed("source scan worker failed")),
                };
                let scope = self.scope.as_mut().ok_or_else(invalid_schema)?;
                scope.scan = Some(scan);
                scope.entries = entries.into();
                scope.scanning_done = done;
                continue;
            }
            if scope.rows.is_empty() && !scope.sweep_done {
                scope.rows = self
                    .repository
                    .source_rows(&scope.selection.id, &scope.after, SOURCE_PAGE)
                    .await?
                    .into();
                scope.sweep_done = scope.rows.is_empty();
            }
            if let Some(row) = scope.rows.front().cloned() {
                let selected = scope.selection.selected;
                if selected && row.seen != self.epoch {
                    self.candidate = Some(row.path.clone());
                    // The candidate survives cancellation until publish_path succeeds.
                } else if !selected {
                    self.publish_deselected(&row).await?;
                    report.examined += 1;
                } else {
                    report.examined += 1;
                }
                let scope = self.scope.as_mut().ok_or_else(invalid_schema)?;
                scope.after = row.id;
                scope.rows.pop_front();
                continue;
            }
            self.repository.selection_clean(&scope.selection).await?;
            self.scope = None;
        }
        Ok(report)
    }

    async fn recover_renames(&mut self, report: &mut BatchReport) -> Result<()> {
        let rows = self
            .repository
            .pending_rename_sources(SCAN_BATCH as u64)
            .await?;
        if rows.is_empty() {
            return Ok(());
        }
        // Durable rename targets own their source identity before any traversal
        // can reserve that path. Discard cached paths, including file selections.
        self.reset_cycle().await?;
        let active = self.repository.selections().await?;
        for row in rows {
            if active.iter().any(|s| s.id == row.selection_id) {
                if let Some(pending) = self.repository.pending(&row.id).await? {
                    self.replay(&row, pending).await?;
                }
            } else {
                self.publish_deselected(&row).await?;
            }
            report.examined += 1;
        }
        Ok(())
    }

    async fn publish_path(&mut self, path: &str, report: &mut BatchReport) -> Result<()> {
        let scope = self.scope.as_ref().ok_or_else(invalid_schema)?;
        let selection = scope.selection.clone();
        let root = scope.root.clone();
        self.prove_live_rename(&selection, &root, path).await?;
        if self
            .repository
            .source_at(&selection.project_id, path)
            .await?
            .is_none()
            && filesystem::open_source(&root, path, false)
                .is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound)
        {
            // A stale traversal entry after a verified rename is not a new source.
            return Ok(());
        }
        let mut row = self.repository.reserve(&selection, path).await?;
        if let Some(pending) = self.repository.pending(&row.id).await? {
            self.replay(&row, pending).await?;
            row = self
                .repository
                .source_at(&selection.project_id, path)
                .await?
                .ok_or_else(invalid_schema)?;
        }
        if self.read.is_none() {
            let path = path.to_owned();
            let previous: Option<Fingerprint> =
                if decode::<SourceStatus>(&row.status)? == SourceStatus::Ready {
                    row.fingerprint.as_deref().map(decode).transpose()?
                } else {
                    None
                };
            self.read = Some(tokio::task::spawn_blocking(move || {
                filesystem::read_text(&root, &path, previous.as_ref())
            }));
        }
        let observed = self.read.as_mut().ok_or_else(invalid_schema)?.await;
        self.read = None;
        let observed = match observed {
            Ok(observed) => observed,
            Err(_) => return Err(self.worker_failed("source read worker failed")),
        };
        let (status, text, fingerprint, hash) = match observed {
            Observation::Unchanged => {
                if let Some(previous) = row.fingerprint.as_deref().map(decode).transpose()? {
                    self.remember_live(&row, previous);
                }
                self.repository.seen(&row, &self.epoch, None).await?;
                return Ok(());
            }
            Observation::Text {
                text,
                fingerprint,
                hash,
            } => {
                self.remember_live(&row, fingerprint.clone());
                let fingerprint = Some(encode(&fingerprint)?);
                if row.content_hash.as_ref() == Some(&hash)
                    && decode::<SourceStatus>(&row.status)? == SourceStatus::Ready
                {
                    self.repository.seen(&row, &self.epoch, fingerprint).await?;
                    return Ok(());
                }
                (SourceStatus::Ready, Some(text), fingerprint, Some(hash))
            }
            Observation::Missing => (SourceStatus::Missing, None, None, None),
            Observation::Failed(problem) => {
                report.rejected += 1;
                report.problems.push((path.into(), problem));
                (SourceStatus::Failed(problem), None, None, None)
            }
        };
        if text.is_none() && decode::<SourceStatus>(&row.status)? == status {
            self.repository.seen(&row, &self.epoch, None).await?;
            return Ok(());
        }
        let changed_body = text.is_some();
        let pending = self
            .repository
            .stage(&row, path.into(), status, text, fingerprint, hash)
            .await?;
        self.replay(&row, pending).await?;
        report.published += usize::from(changed_body);
        Ok(())
    }

    fn remember_live(&mut self, row: &source::Model, fingerprint: Fingerprint) {
        if fingerprint.links != 1 || fingerprint.created.is_none() {
            return;
        }
        let key = (
            row.project_id.clone(),
            fingerprint.device,
            fingerprint.inode,
        );
        if !self.live.contains_key(&key) && self.live.len() == MAX_LIVE_IDENTITIES {
            self.live.pop_first();
        }
        self.live.insert(
            key,
            LiveSource {
                path: row.path.clone(),
                fingerprint,
            },
        );
    }

    async fn prove_live_rename(
        &self,
        selection: &Selection,
        root: &Path,
        path: &str,
    ) -> Result<()> {
        if self
            .repository
            .source_at(&selection.project_id, path)
            .await?
            .is_some()
        {
            return Ok(());
        }
        let absolute = root.join(path);
        if let Some((from, to)) = self
            .renames
            .iter()
            .find(|(_, to)| to.as_path() == absolute.as_path())
        {
            return self.prove_rename(from, to).await;
        }
        let Ok(current) = filesystem::fingerprint(root, path) else {
            return Ok(());
        };
        if current.created.is_none() {
            return Ok(());
        }
        let key = (selection.project_id.clone(), current.device, current.inode);
        let Some(previous) = self.live.get(&key) else {
            return Ok(());
        };
        if !previous.fingerprint.same_file(&current) || !included(selection, &previous.path) {
            return Ok(());
        }
        // A creation timestamp plus a live observation excludes inode reuse and
        // offline content guessing. Paired events cover filesystems without it.
        self.prove_rename(&root.join(&previous.path), &root.join(path))
            .await
    }

    fn worker_failed(&mut self, message: &'static str) -> ConnectError {
        let error = ConnectError::internal(message);
        self.close_error = Some(error.clone());
        self.closed = true;
        self.watch.close();
        error
    }

    async fn replay(&self, row: &source::Model, pending: intent::Model) -> Result<()> {
        let row = if row.item_id.is_none() && pending.text.is_some() {
            self.ensure_document(row).await?
        } else {
            row.clone()
        };
        let item_id = row.item_id.clone();
        if let Some(id) = &item_id {
            let key = ItemBodyKey {
                space: self.repository.space(),
                item_id: id.clone(),
            };
            if let Some(text) = &pending.text {
                let result = self
                    .repository
                    .owner
                    .item_body_edit(EditItemBody {
                        key: key.clone(),
                        command_id: format!("aster.publish.body:{}", pending.command_id),
                        expected_version: None,
                        text: text.clone(),
                    })
                    .await?;
                if !result.receipt.applied || !result.receipt.durable {
                    return Err(ConnectError::unavailable(
                        "body publication was not acknowledged",
                    ));
                }
            }
            self.repository.apply_metadata(&pending, id).await?;
            let selected = decode::<SourceStatus>(&pending.status)? != SourceStatus::Deselected;
            self.repository
                .owner
                .item_body_select(SelectItemBody { key, selected })
                .await?;
        }
        self.repository
            .finish(&row, pending, item_id, &self.epoch)
            .await
    }

    async fn ensure_document(&self, row: &source::Model) -> Result<source::Model> {
        if row.item_id.is_none() {
            let project = self.repository.project(&row.project_id).await?;
            let result = self
                .repository
                .owner
                .item_apply(ApplyItems {
                    space: self.repository.space(),
                    command_id: format!("aster.source:{}", row.id),
                    expected_version: None,
                    mutations: vec![
                        ItemMutation::Create {
                            temp_id: "document".into(),
                            kind: ItemContentKind::Text,
                            types: vec!["aster:document".into(), "aster:published_document".into()],
                            title: file_title(&row.initial_path),
                            file: None,
                            properties: [
                                ("projectId".into(), serde_json::json!(row.project_id)),
                                ("sourceNodeId".into(), serde_json::json!(row.node)),
                                ("sourceId".into(), serde_json::json!(row.id)),
                            ]
                            .into(),
                        },
                        ItemMutation::Link {
                            temp_id: "project-source".into(),
                            parent: ItemRef::Id(project.item_id),
                            child: ItemRef::Temp("document".into()),
                            relation: weft_core::items::DIRECTORY_RELATION.into(),
                            types: vec![],
                            name: file_title(&row.initial_path),
                            properties: Default::default(),
                            order: ItemOrderTarget::End,
                        },
                    ],
                })
                .await?;
            if !result.receipt.applied || !result.receipt.durable {
                return Err(ConnectError::unavailable(
                    "source creation was not acknowledged",
                ));
            }
            let item_id = result
                .created_items
                .get("document")
                .cloned()
                .ok_or_else(invalid_schema)?;
            // Keep the reference even if the process stops between body/metadata
            // commits or the user deselects before recovery can drain the intent.
            return self.repository.remember_item(row, item_id).await;
        }
        Ok(row.clone())
    }

    async fn publish_deselected(&self, row: &source::Model) -> Result<()> {
        // A durable but not yet published read is not permission to keep uploading
        // after deselection. Already committed bodies remain readable by identity.
        let row = if row.item_id.is_none()
            && self
                .repository
                .pending(&row.id)
                .await?
                .is_some_and(|p| p.text.is_some())
        {
            // Recover a possibly committed creation by its original command, but
            // do not replay the unconfirmed body after deselection.
            self.ensure_document(row).await?
        } else {
            row.clone()
        };
        self.repository.discard_intent(&row.id).await?;
        if decode::<SourceStatus>(&row.status)? == SourceStatus::Deselected {
            return Ok(());
        }
        let pending = self
            .repository
            .stage(
                &row,
                row.path.clone(),
                SourceStatus::Deselected,
                None,
                None,
                None,
            )
            .await?;
        self.replay(&row, pending).await
    }

    async fn prove_rename(&self, from: &Path, to: &Path) -> Result<()> {
        for selection in self.repository.selections().await? {
            let root = PathBuf::from(
                self.repository
                    .local_project(&selection.project_id)
                    .await?
                    .root,
            );
            let (Ok(old), Ok(new)) = (from.strip_prefix(&root), to.strip_prefix(&root)) else {
                continue;
            };
            let (Ok(old), Ok(new)) = (relative(old), relative(new)) else {
                continue;
            };
            if !included(&selection, &old) {
                continue;
            }
            if selection.kind == SelectionKind::Directory && !included(&selection, &new) {
                continue;
            }
            let Some(row) = self
                .repository
                .source_at(&selection.project_id, &old)
                .await?
            else {
                continue;
            };
            if self
                .repository
                .source_at(&selection.project_id, &new)
                .await?
                .is_some()
            {
                continue;
            }
            let Some(previous) = row
                .fingerprint
                .as_deref()
                .map(decode::<Fingerprint>)
                .transpose()?
            else {
                continue;
            };
            let missing = filesystem::open_source(&root, &old, false)
                .is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound);
            let Ok(current) = filesystem::fingerprint(&root, &new) else {
                continue;
            };
            if !missing || !previous.same_file(&current) {
                continue;
            }
            if let Some(pending) = self.repository.pending(&row.id).await? {
                self.replay(&row, pending).await?;
            }
            let row = self
                .repository
                .source_at(&selection.project_id, &old)
                .await?
                .ok_or_else(invalid_schema)?;
            let status = decode(&row.status)?;
            let pending = self
                .repository
                .stage(&row, new, status, None, None, None)
                .await?;
            self.replay(&row, pending).await?;
            return Ok(());
        }
        Ok(())
    }

    async fn refresh_watches(&mut self) -> Result<()> {
        let mut paths = Vec::new();
        for selection in self.repository.selections().await? {
            let root = self
                .repository
                .local_project(&selection.project_id)
                .await?
                .root;
            paths.push((
                Path::new(&root).join(selection.relative_path),
                selection.kind,
            ));
        }
        self.watch.rebuild(&paths);
        // An unavailable watch is a reported condition, not pending work.
        // Advance the idle deadline after every attempt, including failures.
        self.watches_dirty = false;
        self.next_watch_refresh = Instant::now() + RECONCILE_INTERVAL;
        Ok(())
    }

    async fn refresh_file_scope(&mut self) -> Result<()> {
        let active = self.repository.selections().await?;
        for queued in &mut self.selections {
            if let Some(current) = active.iter().find(|s| s.id == queued.id) {
                *queued = current.clone();
            }
        }
        let Some(scope) = self.scope.as_mut() else {
            self.file_scope_dirty = false;
            return Ok(());
        };
        if scope.selection.kind != SelectionKind::File {
            self.file_scope_dirty = false;
            return Ok(());
        }
        let Some(current) = active.iter().find(|s| s.id == scope.selection.id) else {
            self.file_scope_dirty = false;
            return Ok(());
        };
        if current.relative_path == scope.selection.relative_path {
            self.file_scope_dirty = false;
            return Ok(());
        }
        if let Some(job) = scope.scan_job.as_mut() {
            let result = job.await;
            scope.scan_job = None;
            if result.is_err() {
                return Err(self.worker_failed("source scan worker failed"));
            }
        }
        let scope = self.scope.as_mut().ok_or_else(invalid_schema)?;
        scope.selection = current.clone();
        scope.scan = Some(Scan::new(scope.root.clone(), current.clone()));
        scope.entries.clear();
        scope.rows.clear();
        scope.after.clear();
        scope.scanning_done = false;
        scope.sweep_done = false;
        self.candidate = None;
        self.file_scope_dirty = false;
        Ok(())
    }

    fn accept_hint(&mut self, hint: watch::Hint) {
        self.dirty = true;
        match hint {
            watch::Hint::RefreshWatches => self.watches_dirty = true,
            watch::Hint::Rename(from, to) => {
                self.watches_dirty = true;
                if self.renames.len() < EVENT_CAPACITY {
                    self.renames.push_back((from, to));
                }
            }
            watch::Hint::RenameCandidate(path) => {
                self.watches_dirty = true;
                if self.rename_candidates.len() < EVENT_CAPACITY {
                    self.rename_candidates.push_back(path);
                }
            }
            watch::Hint::Unavailable => {
                self.watches_dirty |= !self.watch.unavailable;
                self.watch.unavailable = true;
            }
            watch::Hint::Changed => {}
        }
    }

    fn invalidate_cycle(&mut self) {
        self.reset_pending = true;
        self.dirty = true;
        self.watches_dirty = true;
    }

    async fn reset_cycle(&mut self) -> Result<()> {
        self.invalidate_cycle();
        let mut failure = None;
        if let Some(job) = self.read.as_mut() {
            if job.await.is_err() {
                failure = Some(ConnectError::internal("source read worker failed"));
            }
            self.read = None;
        }
        if let Some(scope) = &mut self.scope
            && let Some(job) = scope.scan_job.as_mut()
        {
            if job.await.is_err() {
                failure = Some(ConnectError::internal("source scan worker failed"));
            }
            scope.scan_job = None;
        }
        self.scope = None;
        self.candidate = None;
        self.selections.clear();
        self.cycle = false;
        self.dirty = true;
        self.file_scope_dirty = false;
        self.reset_pending = false;
        failure.map_or(Ok(()), Err)
    }

    fn ensure_open(&self) -> Result<()> {
        if self.closed || self.repository.owner.lifetime().is_cancelled() {
            Err(ConnectError::failed_precondition("publisher is closed"))
        } else {
            Ok(())
        }
    }

    /// Drop stops notify immediately; explicit close also drains bounded file work.
    /// It does not close the caller's owner or deselect persistent sources.
    pub async fn close(&mut self) -> Result<()> {
        self.watch.close();
        self.closed = true;
        if let Err(error) = self.reset_cycle().await {
            self.close_error = Some(error);
        }
        self.close_error.clone().map_or(Ok(()), Err)
    }
}

impl Drop for Publisher {
    fn drop(&mut self) {
        self.watch.close();
    }
}

#[cfg(test)]
mod tests;
