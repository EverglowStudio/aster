use super::{
    entities::{intent, project, schema, selection, source},
    filesystem,
    types::*,
};
use sea_orm::{
    ActiveModelTrait, ColumnTrait, Condition, ConnectionTrait, EntityTrait, IntoActiveModel,
    QueryFilter, QueryOrder, QuerySelect, Schema, Set, TransactionTrait,
    sea_query::{Alias, Expr, ExprTrait, Index, Query},
};
use std::{
    path::{Path, PathBuf},
    sync::Arc,
};
use tokio::sync::watch;
use weft_core::{
    ConnectError,
    items::{ApplyItems, ItemBodyKey, ItemContentKind, ItemMutation, ItemRef, ItemSpaceKey},
    service::Owner,
};

pub(super) fn database(_: sea_orm::DbErr) -> ConnectError {
    ConnectError::unavailable("publisher database operation failed")
}
pub(super) fn invalid_schema() -> ConnectError {
    ConnectError::failed_precondition("unsupported publisher storage schema")
}
pub(super) fn encode<T: serde::Serialize>(value: &T) -> Result<String> {
    serde_json::to_string(value).map_err(|_| invalid_schema())
}
pub(super) fn decode<T: serde::de::DeserializeOwned>(value: &str) -> Result<T> {
    serde_json::from_str(value).map_err(|_| invalid_schema())
}

#[derive(Clone)]
struct SourceChanges {
    sender: watch::Sender<()>,
    #[cfg(test)]
    committed: Option<Arc<tests::CommitGate>>,
}

impl SourceChanges {
    // Call inside the owned storage operation, after commit. Dropping the
    // requesting future must not skip notification of an already committed change.
    async fn notify(&self) {
        #[cfg(test)]
        if let Some(gate) = &self.committed {
            gate.entered.notify_one();
            gate.release.notified().await;
        }
        self.sender.send_replace(());
    }
}

/// Node-local project paths and source mappings share the Weft owner and pool.
/// Only ProjectRef and Document Item metadata are replicated to readers.
#[derive(Clone)]
pub struct ProjectRepository {
    pub(super) owner: Arc<Owner>,
    pub(super) workspace: String,
    pub(super) node: String,
    source_changes: SourceChanges,
}

impl ProjectRepository {
    pub async fn open(owner: Arc<Owner>, workspace: String) -> Result<Self> {
        if workspace.is_empty() || workspace.len() > 128 || workspace.contains('\0') {
            return Err(ConnectError::invalid_argument("invalid workspace identity"));
        }
        owner
            .storage_write(|store| {
                Box::pin(async move {
                    let tx = store.connection().begin().await.map_err(database)?;
                    let builder = Schema::new(tx.get_database_backend());
                    for mut table in [
                        builder.create_table_from_entity(schema::Entity),
                        builder.create_table_from_entity(project::Entity),
                        builder.create_table_from_entity(selection::Entity),
                        builder.create_table_from_entity(source::Entity),
                        builder.create_table_from_entity(intent::Entity),
                    ] {
                        tx.execute(table.if_not_exists()).await.map_err(database)?;
                    }
                    for (name, table, columns) in [
                        (
                            "aster_project_root",
                            "aster_project",
                            vec!["workspace", "node", "root"],
                        ),
                        (
                            "aster_selection_path",
                            "aster_source_selection",
                            vec!["project_id", "path"],
                        ),
                        (
                            "aster_source_path",
                            "aster_published_source",
                            vec!["project_id", "path"],
                        ),
                    ] {
                        let mut index = Index::create();
                        index
                            .name(name)
                            .table(Alias::new(table))
                            .unique()
                            .if_not_exists();
                        for col in columns {
                            index.col(Alias::new(col));
                        }
                        tx.execute(&index).await.map_err(database)?;
                    }
                    match schema::Entity::find_by_id(1)
                        .one(&tx)
                        .await
                        .map_err(database)?
                    {
                        Some(row) if row.version != 1 => return Err(invalid_schema()),
                        None => {
                            schema::ActiveModel {
                                id: Set(1),
                                version: Set(1),
                            }
                            .insert(&tx)
                            .await
                            .map_err(database)?;
                        }
                        _ => {}
                    }
                    tx.commit().await.map_err(database)
                })
            })
            .await?;
        Ok(Self {
            node: owner.identity().into(),
            owner,
            workspace,
            source_changes: SourceChanges {
                sender: watch::channel(()).0,
                #[cfg(test)]
                committed: None,
            },
        })
    }

    /// Coalesced, process-local invalidations from this repository and its clones.
    /// Hosts emit an initial snapshot and retain Owner/Publisher failure handling.
    /// Successful source/project/selection commits notify; scan bookkeeping does not.
    /// This is not a durable revision or a subscription to other repository instances.
    pub fn source_changes(&self) -> watch::Receiver<()> {
        self.source_changes.sender.subscribe()
    }

    pub(super) fn space(&self) -> ItemSpaceKey {
        ItemSpaceKey {
            app_id: "aster".into(),
            workspace_id: self.workspace.clone(),
        }
    }

    /// Explicitly register a user-chosen execution root. This does not select its files.
    /// Re-selecting that root on the same node returns its original project identity.
    pub async fn create_project(&self, root: PathBuf, title: String) -> Result<ProjectRef> {
        if title.is_empty()
            || title.len() > weft_core::items::MAX_ITEM_TITLE_BYTES
            || title.contains('\0')
        {
            return Err(ConnectError::invalid_argument("invalid project title"));
        }
        let canonical = std::fs::canonicalize(root)
            .map_err(|_| ConnectError::failed_precondition("project directory is unavailable"))?;
        filesystem::open_root(&canonical)
            .map_err(|_| ConnectError::failed_precondition("project directory is unavailable"))?;
        let root = canonical
            .to_str()
            .filter(|s| s.len() <= MAX_PATH_BYTES)
            .ok_or_else(|| ConnectError::invalid_argument("invalid project path"))?
            .to_owned();
        let workspace = self.workspace.clone();
        let node = self.node.clone();
        let changes = self.source_changes.clone();
        let row = self
            .owner
            .storage_write(move |store| {
                Box::pin(async move {
                    let tx = store.connection().begin().await.map_err(database)?;
                    let existing = project::Entity::find()
                        .filter(project::Column::Workspace.eq(&workspace))
                        .filter(project::Column::Node.eq(&node))
                        .filter(project::Column::Root.eq(&root))
                        .one(&tx)
                        .await
                        .map_err(database)?;
                    let changed = existing.is_none();
                    let row = match existing {
                        Some(row) => row,
                        None => project::ActiveModel {
                            id: Set(uuid::Uuid::new_v4().to_string()),
                            workspace: Set(workspace),
                            node: Set(node),
                            root: Set(root),
                            title: Set(title),
                            item_id: Set(None),
                        }
                        .insert(&tx)
                        .await
                        .map_err(database)?,
                    };
                    tx.commit().await.map_err(database)?;
                    if changed {
                        changes.notify().await;
                    }
                    Ok(row)
                })
            })
            .await?;
        self.publish_project(row).await
    }

    async fn publish_project(&self, mut row: project::Model) -> Result<ProjectRef> {
        if row.item_id.is_none() {
            // Only a real local publication declares schema. Opening a daemon
            // just to read replicated sources must not create competing facts.
            // Lost results replay the same command through Owner; replicas also
            // reuse its synchronized receipt before starting local publication.
            let schema = self
                .owner
                .item_apply(crate::publication_schema::source_query_schema_command(
                    self.space(),
                )?)
                .await?;
            if !schema.receipt.applied || !schema.receipt.durable {
                return Err(ConnectError::unavailable(
                    "source query schema was not durably acknowledged",
                ));
            }
            let result = self
                .owner
                .item_apply(ApplyItems {
                    space: self.space(),
                    command_id: format!("aster.project:{}", row.id),
                    expected_version: None,
                    mutations: vec![ItemMutation::Create {
                        temp_id: "project".into(),
                        kind: ItemContentKind::Metadata,
                        types: vec![
                            weft_core::items::DIRECTORY_TYPE.into(),
                            "aster:project".into(),
                        ],
                        title: row.title.clone(),
                        file: None,
                        properties: [
                            ("projectId".into(), serde_json::json!(row.id)),
                            ("executionNodeId".into(), serde_json::json!(row.node)),
                        ]
                        .into(),
                    }],
                })
                .await?;
            if !result.receipt.applied || !result.receipt.durable {
                return Err(ConnectError::unavailable(
                    "project publication was not acknowledged",
                ));
            }
            row.item_id = Some(
                result
                    .created_items
                    .get("project")
                    .cloned()
                    .ok_or_else(invalid_schema)?,
            );
            let mut saved = row.clone().into_active_model();
            saved.item_id = Set(row.item_id.clone());
            let changes = self.source_changes.clone();
            self.owner
                .storage_write(move |store| {
                    Box::pin(async move {
                        let tx = store.connection().begin().await.map_err(database)?;
                        saved.update(&tx).await.map_err(database)?;
                        tx.commit().await.map_err(database)?;
                        changes.notify().await;
                        Ok(())
                    })
                })
                .await?;
        }
        Ok(ProjectRef {
            project_id: row.id,
            execution_node_id: row.node,
            title: row.title,
            item_id: row.item_id.ok_or_else(invalid_schema)?,
        })
    }

    pub async fn project(&self, project_id: &str) -> Result<ProjectRef> {
        self.publish_project(self.local_project(project_id).await?)
            .await
    }

    /// Resolve only on the execution owner. A phone passes projectId, never a cwd.
    pub async fn resolve_project(&self, project_id: &str) -> Result<PathBuf> {
        let row = self.local_project(project_id).await?;
        let root = PathBuf::from(row.root);
        filesystem::open_root(&root)
            .map_err(|_| ConnectError::failed_precondition("project directory is unavailable"))?;
        Ok(root)
    }

    pub(super) async fn local_project(&self, id: &str) -> Result<project::Model> {
        let id = id.to_owned();
        let workspace = self.workspace.clone();
        let node = self.node.clone();
        self.owner
            .storage(move |store| {
                Box::pin(async move {
                    project::Entity::find_by_id(id)
                        .filter(project::Column::Workspace.eq(workspace))
                        .filter(project::Column::Node.eq(node))
                        .one(store.connection())
                        .await
                        .map_err(database)?
                        .ok_or_else(|| {
                            ConnectError::not_found("project is not owned by this execution node")
                        })
                })
            })
            .await
    }

    pub async fn projects(&self, after: String, limit: u64) -> Result<Vec<ProjectRef>> {
        page_limit(limit)?;
        let workspace = self.workspace.clone();
        let node = self.node.clone();
        let rows = self
            .owner
            .storage(move |store| {
                Box::pin(async move {
                    project::Entity::find()
                        .filter(project::Column::Workspace.eq(workspace))
                        .filter(project::Column::Node.eq(node))
                        .filter(project::Column::Id.gt(after))
                        .order_by_asc(project::Column::Id)
                        .limit(limit)
                        .all(store.connection())
                        .await
                        .map_err(database)
                })
            })
            .await?;
        let mut result = Vec::with_capacity(rows.len());
        for row in rows {
            result.push(self.publish_project(row).await?);
        }
        Ok(result)
    }

    pub(super) async fn select(
        &self,
        project_id: &str,
        path: &str,
        kind: SelectionKind,
    ) -> Result<Selection> {
        self.local_project(project_id).await?;
        let project_id = project_id.to_owned();
        let path = path.to_owned();
        let workspace = self.workspace.clone();
        let node = self.node.clone();
        let changes = self.source_changes.clone();
        let row = self
            .owner
            .storage_write(move |store| {
                Box::pin(async move {
                    let tx = store.connection().begin().await.map_err(database)?;
                    let active = selection::Entity::find()
                        .filter(selection::Column::Workspace.eq(&workspace))
                        .filter(selection::Column::Node.eq(&node))
                        .filter(
                            Condition::any()
                                .add(selection::Column::Selected.eq(true))
                                .add(selection::Column::Dirty.eq(true)),
                        )
                        .limit(MAX_SELECTIONS + 1)
                        .all(&tx)
                        .await
                        .map_err(database)?;
                    for row in &active {
                        if !row.selected || row.project_id != project_id || row.path == path {
                            continue;
                        }
                        if (row.directory && Path::new(&path).starts_with(&row.path))
                            || (kind == SelectionKind::Directory
                                && Path::new(&row.path).starts_with(&path))
                        {
                            return Err(ConnectError::invalid_argument(
                                "source selections must not overlap",
                            ));
                        }
                    }
                    let existing = selection::Entity::find()
                        .filter(selection::Column::ProjectId.eq(&project_id))
                        .filter(selection::Column::Path.eq(&path))
                        .one(&tx)
                        .await
                        .map_err(database)?;
                    if active.len() as u64 >= MAX_SELECTIONS
                        && !existing.as_ref().is_some_and(|s| s.selected || s.dirty)
                    {
                        return Err(ConnectError::resource_exhausted("too many selected paths"));
                    }
                    let changed = existing.as_ref().is_none_or(|row| !row.selected);
                    let row = match existing {
                        Some(row) => {
                            if row.directory != (kind == SelectionKind::Directory) {
                                return Err(ConnectError::invalid_argument(
                                    "selection kind cannot change",
                                ));
                            }
                            let mut row = row.into_active_model();
                            row.selected = Set(true);
                            row.dirty = Set(true);
                            row.update(&tx).await.map_err(database)?
                        }
                        None => selection::ActiveModel {
                            id: Set(uuid::Uuid::new_v4().to_string()),
                            workspace: Set(workspace),
                            node: Set(node),
                            project_id: Set(project_id),
                            path: Set(path),
                            directory: Set(kind == SelectionKind::Directory),
                            selected: Set(true),
                            dirty: Set(true),
                        }
                        .insert(&tx)
                        .await
                        .map_err(database)?,
                    };
                    tx.commit().await.map_err(database)?;
                    if changed {
                        changes.notify().await;
                    }
                    Ok(row)
                })
            })
            .await?;
        Ok(selection_view(row))
    }

    pub(super) async fn set_selected(&self, id: &str, selected: bool) -> Result<()> {
        let id = id.to_owned();
        let workspace = self.workspace.clone();
        let node = self.node.clone();
        let changes = self.source_changes.clone();
        self.owner
            .storage_write(move |store| {
                Box::pin(async move {
                    let tx = store.connection().begin().await.map_err(database)?;
                    let row = selection::Entity::find_by_id(id)
                        .filter(selection::Column::Workspace.eq(workspace))
                        .filter(selection::Column::Node.eq(node))
                        .one(&tx)
                        .await
                        .map_err(database)?
                        .ok_or_else(|| ConnectError::not_found("source selection was not found"))?;
                    let changed = row.selected != selected;
                    let mut row = row.into_active_model();
                    row.selected = Set(selected);
                    row.dirty = Set(true);
                    row.update(&tx).await.map_err(database)?;
                    tx.commit().await.map_err(database)?;
                    if changed {
                        changes.notify().await;
                    }
                    Ok(())
                })
            })
            .await
    }

    pub async fn selections(&self) -> Result<Vec<Selection>> {
        self.scan_selections(false).await
    }

    pub(super) async fn scan_selections(&self, include_dirty: bool) -> Result<Vec<Selection>> {
        let workspace = self.workspace.clone();
        let node = self.node.clone();
        self.owner
            .storage(move |store| {
                Box::pin(async move {
                    let rows = selection::Entity::find()
                        .filter(selection::Column::Workspace.eq(workspace))
                        .filter(selection::Column::Node.eq(node))
                        .filter(if include_dirty {
                            Condition::any()
                                .add(selection::Column::Selected.eq(true))
                                .add(selection::Column::Dirty.eq(true))
                        } else {
                            Condition::all().add(selection::Column::Selected.eq(true))
                        })
                        .order_by_asc(selection::Column::Id)
                        .limit(MAX_SELECTIONS + 1)
                        .all(store.connection())
                        .await
                        .map_err(database)?;
                    if rows.len() as u64 > MAX_SELECTIONS {
                        return Err(invalid_schema());
                    }
                    Ok(rows.into_iter().map(selection_view).collect())
                })
            })
            .await
    }

    pub(super) async fn selection_clean(&self, scanned: &Selection) -> Result<()> {
        let scanned = scanned.clone();
        let workspace = self.workspace.clone();
        let node = self.node.clone();
        self.owner
            .storage_write(move |store| {
                Box::pin(async move {
                    let tx = store.connection().begin().await.map_err(database)?;
                    let row = selection::Entity::find_by_id(&scanned.id)
                        .filter(selection::Column::Workspace.eq(workspace))
                        .filter(selection::Column::Node.eq(node))
                        .one(&tx)
                        .await
                        .map_err(database)?
                        .ok_or_else(invalid_schema)?;
                    // A stale selected scope cannot acknowledge a persisted
                    // deselection or a changed path that it has not swept.
                    if selection_view(row.clone()) == scanned {
                        let mut row = row.into_active_model();
                        row.dirty = Set(false);
                        row.update(&tx).await.map_err(database)?;
                    }
                    tx.commit().await.map_err(database)
                })
            })
            .await
    }

    pub(super) async fn discard_intent(&self, id: &str) -> Result<()> {
        let id = id.to_owned();
        self.owner
            .storage_write(move |store| {
                Box::pin(async move {
                    let tx = store.connection().begin().await.map_err(database)?;
                    intent::Entity::delete_by_id(id)
                        .exec(&tx)
                        .await
                        .map_err(database)?;
                    tx.commit().await.map_err(database)
                })
            })
            .await
    }

    pub(super) async fn source_at(
        &self,
        project_id: &str,
        path: &str,
    ) -> Result<Option<source::Model>> {
        let project_id = project_id.to_owned();
        let path = path.to_owned();
        let workspace = self.workspace.clone();
        let node = self.node.clone();
        self.owner
            .storage(move |store| {
                Box::pin(async move {
                    source::Entity::find()
                        .filter(source::Column::Workspace.eq(workspace))
                        .filter(source::Column::Node.eq(node))
                        .filter(source::Column::ProjectId.eq(project_id))
                        .filter(source::Column::Path.eq(path))
                        .one(store.connection())
                        .await
                        .map_err(database)
                })
            })
            .await
    }

    pub(super) async fn reserve(&self, selection: &Selection, path: &str) -> Result<source::Model> {
        let selection = selection.clone();
        let path = path.to_owned();
        let workspace = self.workspace.clone();
        let node = self.node.clone();
        let changes = self.source_changes.clone();
        self.owner
            .storage_write(move |store| {
                Box::pin(async move {
                    let tx = store.connection().begin().await.map_err(database)?;
                    let row = source::Entity::find()
                        .filter(source::Column::ProjectId.eq(&selection.project_id))
                        .filter(source::Column::Path.eq(&path))
                        .one(&tx)
                        .await
                        .map_err(database)?;
                    let changed = row
                        .as_ref()
                        .is_none_or(|row| row.selection_id != selection.id);
                    let row = match row {
                        Some(row) => {
                            let mut row = row.into_active_model();
                            row.selection_id = Set(selection.id);
                            row.update(&tx).await.map_err(database)?
                        }
                        None => source::ActiveModel {
                            id: Set(uuid::Uuid::new_v4().to_string()),
                            workspace: Set(workspace),
                            node: Set(node),
                            project_id: Set(selection.project_id),
                            selection_id: Set(selection.id),
                            path: Set(path.clone()),
                            initial_path: Set(path),
                            item_id: Set(None),
                            status: Set(encode(&SourceStatus::Missing)?),
                            fingerprint: Set(None),
                            content_hash: Set(None),
                            seen: Set(String::new()),
                        }
                        .insert(&tx)
                        .await
                        .map_err(database)?,
                    };
                    tx.commit().await.map_err(database)?;
                    if changed {
                        changes.notify().await;
                    }
                    Ok(row)
                })
            })
            .await
    }

    pub(super) async fn source_rows(
        &self,
        selection_id: &str,
        after: &str,
        limit: u64,
    ) -> Result<Vec<source::Model>> {
        page_limit(limit)?;
        let selection_id = selection_id.to_owned();
        let after = after.to_owned();
        let workspace = self.workspace.clone();
        let node = self.node.clone();
        self.owner
            .storage(move |store| {
                Box::pin(async move {
                    source::Entity::find()
                        .filter(source::Column::Workspace.eq(workspace))
                        .filter(source::Column::Node.eq(node))
                        .filter(source::Column::SelectionId.eq(selection_id))
                        .filter(source::Column::Id.gt(after))
                        .order_by_asc(source::Column::Id)
                        .limit(limit)
                        .all(store.connection())
                        .await
                        .map_err(database)
                })
            })
            .await
    }

    /// History pagination returns small source projections, including missing and
    /// deselected records, never pending document text.
    pub async fn sources(
        &self,
        project_id: &str,
        after: String,
        limit: u64,
    ) -> Result<Vec<PublishedSource>> {
        self.list_sources(project_id, after, limit, false).await
    }

    /// Missing and deselected sources are hidden before applying the page limit.
    pub async fn current_sources(
        &self,
        project_id: &str,
        after: String,
        limit: u64,
    ) -> Result<Vec<PublishedSource>> {
        self.list_sources(project_id, after, limit, true).await
    }

    async fn list_sources(
        &self,
        project_id: &str,
        after: String,
        limit: u64,
        current: bool,
    ) -> Result<Vec<PublishedSource>> {
        page_limit(limit)?;
        self.local_project(project_id).await?;
        let project_id = project_id.to_owned();
        let space = self.space();
        let active: Vec<_> = if current {
            self.selections().await?.into_iter().map(|s| s.id).collect()
        } else {
            Vec::new()
        };
        if current && active.is_empty() {
            return Ok(Vec::new());
        }
        self.owner
            .storage(move |store| {
                Box::pin(async move {
                    let mut query = source::Entity::find()
                        .filter(source::Column::ProjectId.eq(project_id))
                        .filter(source::Column::Id.gt(after))
                        .order_by_asc(source::Column::Id)
                        .limit(limit);
                    if current {
                        query = query
                            .filter(source::Column::SelectionId.is_in(active))
                            .filter(source::Column::Status.ne(encode(&SourceStatus::Missing)?))
                            .filter(source::Column::Status.ne(encode(&SourceStatus::Deselected)?));
                    }
                    let rows = query.all(store.connection()).await.map_err(database)?;
                    let mut result = Vec::with_capacity(rows.len());
                    for row in rows {
                        let selected = selection::Entity::find_by_id(&row.selection_id)
                            .one(store.connection())
                            .await
                            .map_err(database)?
                            .is_some_and(|s| s.selected);
                        result.push(PublishedSource {
                            source_id: row.id,
                            project_id: row.project_id,
                            selection_id: row.selection_id,
                            relative_path: row.path,
                            status: if selected {
                                decode(&row.status)?
                            } else {
                                SourceStatus::Deselected
                            },
                            document: row.item_id.map(|item_id| ItemBodyKey {
                                space: space.clone(),
                                item_id,
                            }),
                            content_hash: row.content_hash,
                        });
                    }
                    Ok(result)
                })
            })
            .await
    }

    /// Resolve a published document on its execution node for a later command.
    /// This is a path lookup only; the publisher never modifies the source file.
    pub async fn resolve_document(&self, project_id: &str, item_id: &str) -> Result<PathBuf> {
        let root = self.resolve_project(project_id).await?;
        let project_id = project_id.to_owned();
        let item_id = item_id.to_owned();
        let path = self
            .owner
            .storage(move |store| {
                Box::pin(async move {
                    let row = source::Entity::find()
                        .filter(source::Column::ProjectId.eq(project_id))
                        .filter(source::Column::ItemId.eq(item_id))
                        .one(store.connection())
                        .await
                        .map_err(database)?
                        .ok_or_else(|| ConnectError::not_found("document source was not found"))?;
                    let selected = selection::Entity::find_by_id(row.selection_id)
                        .one(store.connection())
                        .await
                        .map_err(database)?
                        .is_some_and(|s| s.selected);
                    if !selected {
                        return Err(ConnectError::failed_precondition(
                            "document source is deselected",
                        ));
                    }
                    Ok(row.path)
                })
            })
            .await?;
        let file = filesystem::open_source(&root, &path, false)
            .map_err(|_| ConnectError::failed_precondition("document source is unavailable"))?;
        if !file
            .metadata()
            .map_err(|_| ConnectError::failed_precondition("document source is unavailable"))?
            .is_file()
        {
            return Err(ConnectError::failed_precondition(
                "document source is not a regular file",
            ));
        }
        Ok(root.join(path))
    }

    /// Resolve a relative Markdown target only when a selected source has already
    /// been published. This lookup never opens or uploads the target path.
    pub async fn resolve_link(
        &self,
        project_id: &str,
        from: &str,
        target: &str,
    ) -> Result<Option<ItemBodyKey>> {
        self.local_project(project_id).await?;
        let target = target.split(['#', '?']).next().unwrap_or_default();
        let target = percent_encoding::percent_decode_str(target)
            .decode_utf8()
            .map_err(|_| ConnectError::invalid_argument("invalid document link encoding"))?;
        let target: &str = target.as_ref();
        if target.is_empty() || target.contains(':') || Path::new(target).is_absolute() {
            return Ok(None);
        }
        let mut joined = Path::new(from)
            .parent()
            .unwrap_or(Path::new(""))
            .to_path_buf();
        for component in Path::new(target).components() {
            match component {
                std::path::Component::Normal(part) => joined.push(part),
                std::path::Component::CurDir => {}
                std::path::Component::ParentDir if joined.pop() => {}
                _ => return Ok(None),
            }
        }
        let path = relative(&joined)?;
        let Some(row) = self.source_at(project_id, &path).await? else {
            return Ok(None);
        };
        if !self
            .selections()
            .await?
            .iter()
            .any(|s| s.id == row.selection_id)
        {
            return Ok(None);
        }
        Ok(row.item_id.map(|item_id| ItemBodyKey {
            space: self.space(),
            item_id,
        }))
    }

    pub(super) async fn pending(&self, source_id: &str) -> Result<Option<intent::Model>> {
        let id = source_id.to_owned();
        self.owner
            .storage(move |store| {
                Box::pin(async move {
                    intent::Entity::find_by_id(id)
                        .one(store.connection())
                        .await
                        .map_err(database)
                })
            })
            .await
    }

    pub(super) async fn pending_rename_sources(&self, limit: u64) -> Result<Vec<source::Model>> {
        page_limit(limit)?;
        let workspace = self.workspace.clone();
        let node = self.node.clone();
        self.owner
            .storage(move |store| {
                Box::pin(async move {
                    // Correlate paths without loading pending document bodies.
                    source::Entity::find()
                        .filter(source::Column::Workspace.eq(workspace))
                        .filter(source::Column::Node.eq(node))
                        .filter(
                            source::Column::Id.in_subquery(
                                Query::select()
                                    .column(intent::Column::SourceId)
                                    .from(intent::Entity)
                                    .and_where(
                                        Expr::col((intent::Entity, intent::Column::SourceId))
                                            .eq(Expr::col((source::Entity, source::Column::Id))),
                                    )
                                    .and_where(
                                        Expr::col((intent::Entity, intent::Column::Path))
                                            .ne(Expr::col((source::Entity, source::Column::Path))),
                                    )
                                    .to_owned(),
                            ),
                        )
                        .order_by_asc(source::Column::Id)
                        .limit(limit)
                        .all(store.connection())
                        .await
                        .map_err(database)
                })
            })
            .await
    }

    pub(super) async fn remember_item(
        &self,
        row: &source::Model,
        item_id: String,
    ) -> Result<source::Model> {
        let id = row.id.clone();
        let changes = self.source_changes.clone();
        self.owner
            .storage_write(move |store| {
                Box::pin(async move {
                    let tx = store.connection().begin().await.map_err(database)?;
                    let row = source::Entity::find_by_id(id)
                        .one(&tx)
                        .await
                        .map_err(database)?
                        .ok_or_else(invalid_schema)?;
                    let changed = row.item_id.as_ref() != Some(&item_id);
                    let mut row = row.into_active_model();
                    row.item_id = Set(Some(item_id));
                    let row = row.update(&tx).await.map_err(database)?;
                    tx.commit().await.map_err(database)?;
                    if changed {
                        changes.notify().await;
                    }
                    Ok(row)
                })
            })
            .await
    }

    /// Persist an immutable command payload before calling any independently
    /// committing Weft Item operation. A retry always drains this intent first.
    pub(super) async fn stage(
        &self,
        row: &source::Model,
        path: String,
        status: SourceStatus,
        text: Option<String>,
        fingerprint: Option<String>,
        hash: Option<String>,
    ) -> Result<intent::Model> {
        let source_id = row.id.clone();
        let status = encode(&status)?;
        self.owner
            .storage_write(move |store| {
                Box::pin(async move {
                    let tx = store.connection().begin().await.map_err(database)?;
                    let existing = intent::Entity::find_by_id(&source_id)
                        .one(&tx)
                        .await
                        .map_err(database)?;
                    let row = match existing {
                        Some(row) => row,
                        None => intent::ActiveModel {
                            source_id: Set(source_id),
                            command_id: Set(uuid::Uuid::new_v4().to_string()),
                            path: Set(path),
                            status: Set(status),
                            fingerprint: Set(fingerprint),
                            content_hash: Set(hash),
                            text: Set(text),
                        }
                        .insert(&tx)
                        .await
                        .map_err(database)?,
                    };
                    tx.commit().await.map_err(database)?;
                    Ok(row)
                })
            })
            .await
    }

    pub(super) async fn seen(
        &self,
        row: &source::Model,
        epoch: &str,
        fingerprint: Option<String>,
    ) -> Result<()> {
        let mut row = row.clone().into_active_model();
        row.seen = Set(epoch.into());
        if let Some(fingerprint) = fingerprint {
            row.fingerprint = Set(Some(fingerprint));
        }
        self.owner
            .storage_write(move |store| {
                Box::pin(async move {
                    let tx = store.connection().begin().await.map_err(database)?;
                    row.update(&tx).await.map_err(database)?;
                    tx.commit().await.map_err(database)
                })
            })
            .await
    }

    pub(super) async fn finish(
        &self,
        row: &source::Model,
        pending: intent::Model,
        item_id: Option<String>,
        epoch: &str,
    ) -> Result<()> {
        let id = row.id.clone();
        let epoch = epoch.to_owned();
        let changes = self.source_changes.clone();
        self.owner
            .storage_write(move |store| {
                Box::pin(async move {
                    let tx = store.connection().begin().await.map_err(database)?;
                    let row = source::Entity::find_by_id(id)
                        .one(&tx)
                        .await
                        .map_err(database)?
                        .ok_or_else(invalid_schema)?;
                    let changed = row.path != pending.path
                        || row.item_id != item_id
                        || row.status != pending.status
                        || (pending.text.is_some() && row.content_hash != pending.content_hash);
                    let old_path = row.path.clone();
                    let selection_id = row.selection_id.clone();
                    let mut row = row.into_active_model();
                    row.path = Set(pending.path.clone());
                    row.item_id = Set(item_id);
                    row.status = Set(pending.status);
                    row.seen = Set(epoch);
                    if pending.text.is_some() {
                        row.fingerprint = Set(pending.fingerprint);
                        row.content_hash = Set(pending.content_hash);
                    }
                    row.update(&tx).await.map_err(database)?;
                    if old_path != pending.path {
                        let s = selection::Entity::find_by_id(selection_id)
                            .one(&tx)
                            .await
                            .map_err(database)?
                            .ok_or_else(invalid_schema)?;
                        if !s.directory && s.path == old_path {
                            let mut s = s.into_active_model();
                            s.path = Set(pending.path);
                            s.update(&tx).await.map_err(database)?;
                        }
                    }
                    intent::Entity::delete_by_id(pending.source_id)
                        .exec(&tx)
                        .await
                        .map_err(database)?;
                    tx.commit().await.map_err(database)?;
                    if changed {
                        changes.notify().await;
                    }
                    Ok(())
                })
            })
            .await
    }

    pub(super) async fn apply_metadata(
        &self,
        pending: &intent::Model,
        item_id: &str,
    ) -> Result<()> {
        let item = ItemRef::Id(item_id.into());
        let result = self
            .owner
            .item_apply(ApplyItems {
                space: self.space(),
                command_id: format!("aster.publish.meta:{}", pending.command_id),
                expected_version: None,
                mutations: vec![
                    ItemMutation::SetTitle {
                        item: item.clone(),
                        title: file_title(&pending.path),
                    },
                    ItemMutation::SetProperty {
                        item: item.clone(),
                        key: "sourcePath".into(),
                        value: Some(serde_json::json!(pending.path)),
                    },
                    ItemMutation::SetProperty {
                        item,
                        key: "sourceStatus".into(),
                        value: Some(
                            serde_json::to_value(decode::<SourceStatus>(&pending.status)?)
                                .map_err(|_| invalid_schema())?,
                        ),
                    },
                ],
            })
            .await?;
        if result.receipt.applied && result.receipt.durable {
            Ok(())
        } else {
            Err(ConnectError::unavailable(
                "source metadata publication was not acknowledged",
            ))
        }
    }
}

pub(super) fn file_title(path: &str) -> String {
    Path::new(path)
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("Document")
        .to_owned()
}
fn page_limit(limit: u64) -> Result<()> {
    if limit == 0 || limit > SOURCE_PAGE {
        Err(ConnectError::invalid_argument("invalid source page size"))
    } else {
        Ok(())
    }
}
fn selection_view(row: selection::Model) -> Selection {
    Selection {
        id: row.id,
        project_id: row.project_id,
        relative_path: row.path,
        kind: if row.directory {
            SelectionKind::Directory
        } else {
            SelectionKind::File
        },
        selected: row.selected,
    }
}

#[cfg(test)]
#[path = "repository_tests.rs"]
mod tests;
