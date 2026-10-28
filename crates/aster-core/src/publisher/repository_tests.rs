use super::*;
use crate::publication_schema::source_query_schema_command;
use tokio::sync::Notify;
use weft_core::items::{
    GetItem, ItemFilter, ItemPropertyDefinition, ItemQuery, ItemQueryOrder, ItemQueryScope,
    ItemSchemaCardinality, ItemSchemaValueType, PROPERTY_SCHEMA_TYPE, QueryItems,
    SCHEMA_DEFINITION_PROPERTY,
};

#[tokio::test]
async fn source_query_schema_publication_replays_after_lost_receipt_and_owner_reopen() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("project");
    std::fs::create_dir(&root).unwrap();
    let url = format!("sqlite:{}", temp.path().join("schema.db").display());
    let owner = Owner::open(&url).await.unwrap();
    let workspace = "source-query-schema";
    let space = ItemSpaceKey {
        app_id: "aster".into(),
        workspace_id: workspace.into(),
    };

    let repository = ProjectRepository::open(owner.clone(), workspace.into())
        .await
        .unwrap();
    assert_eq!(owner.item_state(space.clone()).await.unwrap().item_count, 0);
    // Poll real publication through its reservation and schema operations, but
    // discard its observer before it can consume the committed schema receipt.
    // FIFO storage barriers make the cancellation boundary deterministic.
    let mut creating = Box::pin(repository.create_project(root.clone(), "Source".into()));
    assert!(futures::poll!(creating.as_mut()).is_pending());
    owner.storage(|_| Box::pin(async { Ok(()) })).await.unwrap();
    assert!(futures::poll!(creating.as_mut()).is_pending());
    owner.storage(|_| Box::pin(async { Ok(()) })).await.unwrap();
    drop(creating);
    let published = owner.item_state(space.clone()).await.unwrap();
    assert_eq!(published.item_count, 2);
    assert_eq!(published.edge_count, 0);
    assert_eq!(published.pending, 0);

    let receipt = owner
        .item_apply(source_query_schema_command(space.clone()).unwrap())
        .await
        .unwrap();
    assert!(receipt.receipt.applied && receipt.receipt.durable && receipt.receipt.duplicate);
    assert_eq!(receipt.created_items.len(), 2);
    assert_eq!(receipt.state, published);
    for name in ["projectId", "sourceNodeId"] {
        let item = owner
            .item_get(GetItem {
                space: space.clone(),
                item_id: receipt.created_items[&format!("source-query-{name}")].clone(),
            })
            .await
            .unwrap();
        assert_eq!(item.summary.kind, ItemContentKind::Metadata);
        assert_eq!(item.summary.types, vec![PROPERTY_SCHEMA_TYPE.to_owned()]);
        assert!(item.body_ref.is_none());
        let definition: ItemPropertyDefinition =
            serde_json::from_value(item.properties[SCHEMA_DEFINITION_PROPERTY].clone()).unwrap();
        assert_eq!(definition.name, name);
        assert_eq!(definition.value_type, ItemSchemaValueType::String);
        assert_eq!(definition.cardinality, ItemSchemaCardinality::One);
        assert!(definition.ref_types.is_empty());
        assert!(definition.value_index);
    }
    owner.close().await.unwrap();

    let reopened = Owner::open_existing(&url).await.unwrap();
    let repository = ProjectRepository::open(reopened.clone(), workspace.into())
        .await
        .unwrap();
    assert_eq!(reopened.item_state(space.clone()).await.unwrap(), published);
    let project = repository
        .create_project(root, "Source".into())
        .await
        .unwrap();
    let replay = reopened
        .item_apply(source_query_schema_command(space.clone()).unwrap())
        .await
        .unwrap();
    assert_eq!(replay.receipt, receipt.receipt);
    assert_eq!(replay.created_items, receipt.created_items);
    assert_eq!(replay.state.item_count, 3);
    assert_eq!(replay.state.head, published.head + 1);
    assert_eq!(
        repository.project(&project.project_id).await.unwrap(),
        project
    );
    assert_eq!(
        reopened.item_state(space.clone()).await.unwrap(),
        replay.state
    );
    let schemas = reopened
        .item_query(QueryItems {
            space,
            query: ItemQuery {
                scope: ItemQueryScope::All,
                filter: ItemFilter {
                    types: vec![PROPERTY_SCHEMA_TYPE.into()],
                    properties: vec![],
                },
                edge_filter: ItemFilter::default(),
                relations: vec![],
                order: ItemQueryOrder::ScopeDefault,
            },
            after: String::new(),
            limit: 3,
        })
        .await
        .unwrap();
    assert!(!schemas.has_more);
    assert_eq!(schemas.entries.len(), 2);
    assert!(schemas.entries.iter().all(|entry| {
        receipt
            .created_items
            .values()
            .any(|id| id == &entry.item.id)
    }));
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn source_query_schema_conflict_stops_project_publication() {
    let root = tempfile::tempdir().unwrap();
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let space = ItemSpaceKey {
        app_id: "aster".into(),
        workspace_id: "schema-conflict".into(),
    };
    let mut conflict = source_query_schema_command(space.clone()).unwrap();
    // Another payload under the fixed command identity cannot be treated as a
    // successful declaration, repaired automatically, or retried with a new ID.
    conflict.mutations = vec![ItemMutation::Create {
        temp_id: "different".into(),
        kind: ItemContentKind::Metadata,
        types: vec![],
        title: "Different payload".into(),
        properties: Default::default(),
        file: None,
    }];
    owner.item_apply(conflict).await.unwrap();
    let before = owner.item_state(space.clone()).await.unwrap();
    let repository = ProjectRepository::open(owner.clone(), space.workspace_id.clone())
        .await
        .unwrap();
    let result = repository
        .create_project(root.path().into(), "Source".into())
        .await;
    assert!(matches!(result, Err(error) if error.code == weft_core::ErrorCode::Aborted));
    assert_eq!(owner.item_state(space).await.unwrap(), before);
    owner.close().await.unwrap();
}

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
