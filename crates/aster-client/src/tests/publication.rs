use super::{links::Loopback, *};
use aster_core::publisher::{Publisher, SelectionKind as PublishSelectionKind};
use std::fs;

async fn reconcile(publisher: &mut Publisher) {
    for _ in 0..16 {
        let report = publisher.reconcile_batch().await.unwrap();
        assert_eq!(report.rejected, 0, "{:?}", report.problems);
        assert!(report.problems.is_empty());
        if report.complete {
            return;
        }
    }
    panic!("small publication did not finish within bounded batches");
}

// Raw import supplies definitions without a reader-side initialization step.
async fn sync_organization(source: &Owner, target: &Owner, space: &ItemSpaceKey) {
    let mut after = 0;
    let mut epoch = None;
    for _ in 0..32 {
        let page = source
            .item_page(PageItems {
                space: space.clone(),
                epoch: epoch.clone(),
                after,
                limit: 2,
            })
            .await
            .unwrap();
        epoch = Some(page.state.epoch.clone());
        for batch in &page.entries {
            assert_eq!(batch.sequence, after + 1);
            let accepted = target
                .item_receive_manifest(ReceiveItemManifest {
                    space: space.clone(),
                    manifest: batch.manifest.clone(),
                })
                .await
                .unwrap();
            assert_eq!(accepted.receipts.len(), 1);
            assert_eq!(accepted.receipts[0].batch_id, batch.batch_id);
            let mut receipt = accepted.receipts[0].clone();
            for part in &batch.manifest.parts {
                for offset in (0..part.bytes).step_by(MAX_ITEM_FRAGMENT_CHUNK_BYTES) {
                    let chunk = source
                        .item_fragment(GetItemFragment {
                            space: space.clone(),
                            batch_id: batch.batch_id.clone(),
                            doc_id: part.doc_id.clone(),
                            offset,
                        })
                        .await
                        .unwrap()
                        .expect("the publisher persisted its fragment");
                    assert_eq!(chunk.hash, part.hash);
                    assert_eq!(chunk.total_bytes, part.bytes);
                    let ack = target
                        .item_receive_fragment(ReceiveItemFragment {
                            space: space.clone(),
                            chunk,
                        })
                        .await
                        .unwrap();
                    assert!(ack.durable);
                    assert_eq!(ack.batch_id, batch.batch_id);
                    assert_eq!(ack.doc_id, part.doc_id);
                    assert_eq!(ack.offset, offset);
                    receipt = ack.operation.expect("the manifest is persisted");
                }
            }
            assert!(receipt.durable);
            assert_eq!(receipt.batch_id, batch.batch_id);
            after = batch.sequence;
        }
        assert_eq!(after, page.through);
        if !page.has_more {
            assert_eq!(after, page.state.head);
            let recovered = target
                .item_recover(RecoverItems {
                    space: space.clone(),
                    limit: 128,
                })
                .await
                .unwrap();
            assert_eq!(recovered.pending, 0);
            for version in page.state.applied_version {
                assert!(recovered.applied_version.iter().any(|received| {
                    received.peer_id == version.peer_id && received.counter >= version.counter
                }));
            }
            return;
        }
    }
    panic!("small organization exceeded its raw page budget");
}

async fn resolve_link(catalog: &DocumentCatalog, from: &str) -> Vec<ItemBodyKey> {
    let mut after = String::new();
    for _ in 0..3 {
        let page = catalog
            .resolve_document_link(
                from.into(),
                "../read%20me.md#heading".into(),
                after.clone(),
                1,
            )
            .await
            .unwrap();
        match page.next_cursor {
            Some(next) => {
                assert!(page.entries.is_empty());
                assert_ne!(next, after);
                after = next;
            }
            None => return page.entries,
        }
    }
    panic!("link did not terminate after all three matching edges");
}

async fn assert_read_only_catalogs(
    owner: &Owner,
    catalogs: [&DocumentCatalog; 2],
    project: &ProjectRef,
    expected: &[SourceDTO],
) {
    let before = owner.item_state(catalogs[0].space()).await.unwrap();
    for catalog in catalogs {
        let projects = catalog.projects(String::new(), 1).await.unwrap();
        assert_eq!(projects.entries, vec![project.clone()]);
        assert!(projects.next_cursor.is_none());
        let mut after = String::new();
        for (index, source) in expected.iter().enumerate() {
            let page = catalog
                .sources(project.item_id.clone(), after.clone(), 1)
                .await
                .unwrap();
            assert_eq!(
                page.entries,
                vec![source.clone()],
                "project/node filters must run before LIMIT; parallel edges stay distinct"
            );
            if index + 1 == expected.len() {
                assert!(page.next_cursor.is_none());
            } else {
                let next = page.next_cursor.expect("another source edge remains");
                assert_ne!(next, after);
                after = next;
            }
        }
        let target = &expected[1];
        let keys = if target.status == SourceStatus::Deselected {
            vec![]
        } else {
            vec![ItemBodyKey {
                space: catalog.space(),
                item_id: target.item_id.clone(),
            }]
        };
        assert_eq!(resolve_link(catalog, &expected[0].item_id).await, keys);
    }
    assert_eq!(owner.item_state(before.key.clone()).await.unwrap(), before);
}

#[tokio::test]
async fn published_sources_query_over_direct_connect_and_raw_read_only_replica() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("project");
    fs::create_dir_all(root.join("docs")).unwrap();
    fs::write(root.join("docs/start.md"), "[Read](../read%20me.md)\n").unwrap();
    fs::write(root.join("read me.md"), "# Published target\n").unwrap();
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let mut publisher = Publisher::open(owner.clone(), "published-catalog".into())
        .await
        .unwrap();
    let published_project = publisher
        .repository()
        .create_project(fs::canonicalize(root).unwrap(), "Selected project".into())
        .await
        .unwrap();
    let project = ProjectRef {
        project_id: published_project.project_id,
        execution_node_id: published_project.execution_node_id,
        title: published_project.title,
        item_id: published_project.item_id,
    };
    publisher
        .select(
            &project.project_id,
            "docs/start.md".into(),
            PublishSelectionKind::File,
        )
        .await
        .unwrap();
    reconcile(&mut publisher).await;
    let target_selection = publisher
        .select(
            &project.project_id,
            "read me.md".into(),
            PublishSelectionKind::File,
        )
        .await
        .unwrap();
    reconcile(&mut publisher).await;
    let published = publisher
        .repository()
        .sources(&project.project_id, String::new(), 128)
        .await
        .unwrap();
    assert_eq!(published.len(), 2);
    let mut expected = Vec::new();
    for (path, title, text) in [
        ("docs/start.md", "start.md", "[Read](../read%20me.md)\n"),
        ("read me.md", "read me.md", "# Published target\n"),
    ] {
        let source = published.iter().find(|s| s.relative_path == path).unwrap();
        let key = source.document.clone().unwrap();
        let body = owner.item_body_get(key.clone()).await.unwrap();
        assert_eq!(body.state.availability, ItemBodyAvailability::Ready);
        assert_eq!(body.text.as_deref(), Some(text));
        expected.push(SourceDTO {
            source_id: source.source_id.clone(),
            project_id: project.project_id.clone(),
            source_node_id: project.execution_node_id.clone(),
            item_id: key.item_id,
            title: title.into(),
            relative_path: path.into(),
            status: SourceStatus::Ready,
        });
    }
    expected.push(expected[1].clone());
    let direct =
        DocumentCatalog::new(Client::direct(owner.clone()), "published-catalog".into()).unwrap();
    let space = direct.space();
    let target = owner
        .item_get(GetItem {
            space: space.clone(),
            item_id: expected[1].item_id.clone(),
        })
        .await
        .unwrap();
    let mut mutations = Vec::new();
    // Valid published metadata with exactly one wrong discriminator comes first.
    // A filter applied after pagination would expose empty pages here.
    for (temp, field) in [
        ("wrong-project", "projectId"),
        ("wrong-node", "sourceNodeId"),
    ] {
        let mut properties = target.properties.clone();
        properties.insert(field.into(), serde_json::json!("foreign"));
        properties.insert("sourceId".into(), serde_json::json!(temp));
        mutations.push(ItemMutation::Create {
            temp_id: temp.into(),
            kind: ItemContentKind::Text,
            types: target.summary.types.clone(),
            title: target.summary.title.clone(),
            properties,
            file: None,
        });
        mutations.push(ItemMutation::Link {
            temp_id: format!("edge-{temp}"),
            parent: ItemRef::Id(project.item_id.clone()),
            child: ItemRef::Temp(temp.into()),
            relation: DIRECTORY_RELATION.into(),
            types: vec![],
            name: temp.into(),
            properties: Default::default(),
            order: ItemOrderTarget::Start,
        });
    }
    mutations.push(ItemMutation::Link {
        temp_id: "parallel-target".into(),
        parent: ItemRef::Id(project.item_id.clone()),
        child: ItemRef::Id(expected[1].item_id.clone()),
        relation: DIRECTORY_RELATION.into(),
        types: vec![],
        name: "another target assertion".into(),
        properties: Default::default(),
        order: ItemOrderTarget::End,
    });
    owner
        .item_apply(ApplyItems {
            space: space.clone(),
            command_id: "catalog-filter-and-parallel-edges".into(),
            expected_version: None,
            mutations,
        })
        .await
        .unwrap();
    let rpc = Loopback::new(owner.clone(), "published-catalog");
    assert_read_only_catalogs(&owner, [&direct, &rpc.catalog], &project, &expected).await;

    let replica = Owner::open("sqlite::memory:").await.unwrap();
    sync_organization(&owner, &replica, &space).await;
    let reader =
        DocumentCatalog::new(Client::direct(replica.clone()), "published-catalog".into()).unwrap();
    let reader_rpc = Loopback::new(replica.clone(), "published-catalog");
    assert_read_only_catalogs(
        &replica,
        [&reader, &reader_rpc.catalog],
        &project,
        &expected,
    )
    .await;
    for source in &expected[..2] {
        let body = replica
            .item_body_get(ItemBodyKey {
                space: space.clone(),
                item_id: source.item_id.clone(),
            })
            .await
            .unwrap();
        assert_eq!(body.state.availability, ItemBodyAvailability::NotLoaded);
        assert!(!body.state.selected);
        assert_eq!(body.text, None);
    }

    publisher.deselect(&target_selection.id).await.unwrap();
    reconcile(&mut publisher).await;
    expected[1].status = SourceStatus::Deselected;
    expected[2].status = SourceStatus::Deselected;
    assert_read_only_catalogs(&owner, [&direct, &rpc.catalog], &project, &expected).await;
    sync_organization(&owner, &replica, &space).await;
    assert_read_only_catalogs(
        &replica,
        [&reader, &reader_rpc.catalog],
        &project,
        &expected,
    )
    .await;

    publisher.close().await.unwrap();
    direct.platform_client().close().await;
    rpc.close().await;
    reader.platform_client().close().await;
    reader_rpc.close().await;
    replica.close().await.unwrap();
    owner.close().await.unwrap();
}

#[tokio::test]
async fn synced_publisher_reuses_schema_receipt_before_publishing_local_project() {
    let left_root = tempfile::tempdir().unwrap();
    let right_root = tempfile::tempdir().unwrap();
    let left = Owner::open("sqlite::memory:").await.unwrap();
    let right = Owner::open("sqlite::memory:").await.unwrap();
    assert_ne!(left.identity(), right.identity());
    let mut left_publisher = Publisher::open(left.clone(), "multi-publisher".into())
        .await
        .unwrap();
    let mut right_publisher = Publisher::open(right.clone(), "multi-publisher".into())
        .await
        .unwrap();
    let left_project = left_publisher
        .repository()
        .create_project(fs::canonicalize(left_root.path()).unwrap(), "Left".into())
        .await
        .unwrap();
    let left_catalog =
        DocumentCatalog::new(Client::direct(left.clone()), "multi-publisher".into()).unwrap();
    let right_catalog =
        DocumentCatalog::new(Client::direct(right.clone()), "multi-publisher".into()).unwrap();
    let space = left_catalog.space();
    assert_eq!(right.item_state(space.clone()).await.unwrap().head, 0);
    let original_schema = left
        .item_apply(
            aster_core::publication_schema::source_query_schema_command(space.clone()).unwrap(),
        )
        .await
        .unwrap();
    assert!(original_schema.receipt.duplicate);
    assert_eq!(original_schema.created_items.len(), 2);
    // The second writer must receive the existing fixed initialization command
    // before creating a local project. Independent schema genesis is unsupported.
    sync_organization(&left, &right, &space).await;
    let right_project = right_publisher
        .repository()
        .create_project(fs::canonicalize(right_root.path()).unwrap(), "Right".into())
        .await
        .unwrap();
    let reused_schema = right
        .item_apply(
            aster_core::publication_schema::source_query_schema_command(space.clone()).unwrap(),
        )
        .await
        .unwrap();
    assert!(reused_schema.receipt.duplicate);
    assert!(reused_schema.receipt.applied && reused_schema.receipt.durable);
    assert_eq!(
        reused_schema.receipt.batch_id,
        original_schema.receipt.batch_id
    );
    assert_eq!(reused_schema.created_items, original_schema.created_items);
    sync_organization(&right, &left, &space).await;
    assert_eq!(
        left.item_state(space.clone())
            .await
            .unwrap()
            .applied_version,
        right.item_state(space).await.unwrap().applied_version
    );
    let mut expected_ids = vec![left_project.item_id, right_project.item_id];
    expected_ids.sort();
    for catalog in [&left_catalog, &right_catalog] {
        let schema = catalog
            .platform_client()
            .item_query(QueryItems {
                space: catalog.space(),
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
                limit: 128,
            })
            .await
            .unwrap();
        assert_eq!(schema.entries.len(), 2);
        assert!(!schema.has_more);
        let page = catalog.projects(String::new(), 128).await.unwrap();
        assert!(page.next_cursor.is_none());
        let mut projects: Vec<_> = page.entries.into_iter().map(|p| p.item_id).collect();
        projects.sort();
        assert_eq!(projects, expected_ids);
        for project in &expected_ids {
            let sources = catalog
                .sources(project.clone(), String::new(), 1)
                .await
                .unwrap();
            assert!(sources.entries.is_empty());
            assert!(sources.next_cursor.is_none());
        }
    }
    left_publisher.close().await.unwrap();
    right_publisher.close().await.unwrap();
    left_catalog.platform_client().close().await;
    right_catalog.platform_client().close().await;
    left.close().await.unwrap();
    right.close().await.unwrap();
}
