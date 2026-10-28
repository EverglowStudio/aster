use super::*;
use std::sync::{Arc, atomic::Ordering};
use tokio::task::JoinHandle;
use weft_core::{ConnectError, port::Endpoint};

pub(super) struct Loopback {
    pub(super) catalog: DocumentCatalog,
    caller: Arc<Endpoint>,
    server: Arc<Endpoint>,
    requests: JoinHandle<()>,
    responses: JoinHandle<()>,
}

impl Loopback {
    pub(super) fn new(owner: Arc<Owner>, workspace: &str) -> Self {
        let (caller, mut outgoing) = Endpoint::new(None, 101).unwrap();
        let (server, mut incoming) = Endpoint::new(Some(owner), 101).unwrap();
        let weak_server = Arc::downgrade(&server);
        let requests = tokio::spawn(async move {
            while let Some(bytes) = outgoing.recv().await {
                let Some(server) = weak_server.upgrade() else {
                    break;
                };
                server.receive(bytes).unwrap();
            }
        });
        let weak_caller = Arc::downgrade(&caller);
        let responses = tokio::spawn(async move {
            while let Some(bytes) = incoming.recv().await {
                let Some(caller) = weak_caller.upgrade() else {
                    break;
                };
                caller.receive(bytes).unwrap();
            }
        });
        Self {
            catalog: DocumentCatalog::new(Client::port(caller.clone()), workspace.into()).unwrap(),
            caller,
            server,
            requests,
            responses,
        }
    }

    fn completed_queries(&self) -> u64 {
        assert_eq!(self.caller.active_calls(), 0);
        assert_eq!(self.server.active_calls(), 0);
        // These tests send only unary reads, without watches or cancellation.
        // Each exchange has Request / Response+End and equal Data/Credit counts,
        // so this difference counts real RPCs, independent of response chunking.
        self.server.stats.sent.load(Ordering::Relaxed)
            - self.caller.stats.sent.load(Ordering::Relaxed)
    }

    pub(super) async fn close(self) {
        assert!(self.catalog.platform_client().close().await);
        assert!(self.caller.close().await);
        self.requests.await.unwrap();
        self.responses.await.unwrap();
        assert_eq!(self.caller.stats.buffered.load(Ordering::Relaxed), 0);
        assert_eq!(self.server.stats.buffered.load(Ordering::Relaxed), 0);
    }
}

fn create(temp: &str, kind: ItemContentKind, properties: serde_json::Value) -> ItemMutation {
    ItemMutation::Create {
        temp_id: temp.into(),
        kind,
        types: match kind {
            ItemContentKind::Metadata => vec![DIRECTORY_TYPE.into()],
            ItemContentKind::Text => {
                vec!["aster:document".into(), "aster:published_document".into()]
            }
            _ => vec![],
        },
        title: temp.into(),
        file: None,
        properties: serde_json::from_value(properties).unwrap(),
    }
}

fn link(temp: &str, parent: ItemRef, child: ItemRef) -> ItemMutation {
    ItemMutation::Link {
        temp_id: temp.into(),
        parent,
        child,
        relation: DIRECTORY_RELATION.into(),
        types: vec![],
        name: temp.into(),
        properties: Default::default(),
        order: ItemOrderTarget::End,
    }
}

fn published(source: &str, path: &str) -> serde_json::Value {
    serde_json::json!({"projectId":"project-one",
        "sourceNodeId":"mac-one","sourceId":source,"sourcePath":path,"sourceStatus":"Ready"})
}

#[tokio::test]
async fn catalog_requires_explicit_source_query_schema_on_direct_and_connect() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let catalog = DocumentCatalog::new(Client::direct(owner.clone()), "unindexed".into()).unwrap();
    // Deliberately omit the writer's declaration to verify the read-side error.
    let created = owner
        .item_apply(ApplyItems {
            space: catalog.space(),
            command_id: "unindexed-publication".into(),
            expected_version: None,
            mutations: vec![
                create(
                    "project",
                    ItemContentKind::Metadata,
                    serde_json::json!({"projectId":"project-one","executionNodeId":"mac-one"}),
                ),
                ItemMutation::AddType {
                    item: ItemRef::Temp("project".into()),
                    type_id: "aster:project".into(),
                },
                create(
                    "from",
                    ItemContentKind::Text,
                    published("from", "docs/start.md"),
                ),
                link(
                    "source-edge",
                    ItemRef::Temp("project".into()),
                    ItemRef::Temp("from".into()),
                ),
            ],
        })
        .await
        .unwrap();
    let rpc = Loopback::new(owner.clone(), "unindexed");
    let before = owner.item_state(catalog.space()).await.unwrap();
    let mut failures = Vec::new();
    for reader in [&catalog, &rpc.catalog] {
        assert_eq!(
            reader
                .projects(String::new(), 1)
                .await
                .unwrap()
                .entries
                .len(),
            1
        );
        failures.push(
            reader
                .sources(created.created_items["project"].clone(), String::new(), 1)
                .await
                .unwrap_err()
                .code,
        );
        failures.push(
            reader
                .resolve_document_link(
                    created.created_items["from"].clone(),
                    "start.md".into(),
                    String::new(),
                    1,
                )
                .await
                .unwrap_err()
                .code,
        );
    }
    assert_eq!(failures, vec![connectrpc::ErrorCode::FailedPrecondition; 4]);
    assert_eq!(owner.item_state(catalog.space()).await.unwrap(), before);
    owner
        .item_apply(
            aster_core::publication_schema::source_query_schema_command(catalog.space()).unwrap(),
        )
        .await
        .unwrap();
    for reader in [&catalog, &rpc.catalog] {
        let page = reader
            .sources(created.created_items["project"].clone(), String::new(), 1)
            .await
            .unwrap();
        assert_eq!(page.entries.len(), 1);
        assert_eq!(page.entries[0].item_id, created.created_items["from"]);
        assert!(page.next_cursor.is_none());
        let link = reader
            .resolve_document_link(
                created.created_items["from"].clone(),
                "start.md".into(),
                String::new(),
                1,
            )
            .await
            .unwrap();
        assert_eq!(link.entries.len(), 1);
        assert_eq!(link.entries[0].item_id, created.created_items["from"]);
        assert!(link.next_cursor.is_none());
    }
    catalog.platform_client().close().await;
    rpc.close().await;
    owner.close().await.unwrap();
}

#[tokio::test]
async fn link_pages_bound_real_connect_queries_and_reach_late_parents_and_children() {
    const PARENTS: usize = 130;
    const NOISE: usize = 129;
    const LIMIT: u32 = 64;
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let rpc = Loopback::new(owner.clone(), "late-links");
    let space = rpc.catalog.space();
    owner
        .item_apply(
            aster_core::publication_schema::source_query_schema_command(space.clone()).unwrap(),
        )
        .await
        .unwrap();
    let mut mutations = vec![create(
        "from",
        ItemContentKind::Text,
        published("from", "docs/start.md"),
    )];
    for i in 0..PARENTS {
        let id = format!("parent-{i}");
        mutations.push(create(
            &id,
            ItemContentKind::Metadata,
            serde_json::json!({}),
        ));
        mutations.push(link(
            &format!("parent-edge-{i}"),
            ItemRef::Temp(id),
            ItemRef::Temp("from".into()),
        ));
    }
    let created = owner
        .item_apply(ApplyItems {
            space: space.clone(),
            command_id: "late-parents".into(),
            expected_version: None,
            mutations,
        })
        .await
        .unwrap()
        .created_items;
    let from = created["from"].clone();
    // Entry UUID ordering is deliberately not guessed. Choose the actual last
    // parent as the matching project, after more than one full platform page.
    let mut after = String::new();
    let mut parents = Vec::new();
    for _ in 0..PARENTS.div_ceil(128) {
        let page = owner
            .item_parents(ListItems {
                space: space.clone(),
                item_id: Some(from.clone()),
                after,
                limit: 128,
            })
            .await
            .unwrap();
        parents.extend(page.entries);
        after = page.through;
        if !page.has_more {
            break;
        }
    }
    assert_eq!(parents.len(), PARENTS);
    let project = parents.last().unwrap().item.id.clone();
    let mut mutations = vec![ItemMutation::AddType {
        item: ItemRef::Id(project.clone()),
        type_id: "aster:project".into(),
    }];
    for (key, value) in [("projectId", "project-one"), ("executionNodeId", "mac-one")] {
        mutations.push(ItemMutation::SetProperty {
            item: ItemRef::Id(project.clone()),
            key: key.into(),
            value: Some(serde_json::json!(value)),
        });
    }
    for i in 0..NOISE {
        let id = format!("noise-{i}");
        mutations.push(create(
            &id,
            ItemContentKind::Metadata,
            serde_json::json!({}),
        ));
        mutations.push(link(
            &format!("noise-edge-{i}"),
            ItemRef::Id(project.clone()),
            ItemRef::Temp(id),
        ));
    }
    mutations.push(create(
        "target",
        ItemContentKind::Text,
        published("target", "read me.md"),
    ));
    mutations.push(link(
        "target-edge",
        ItemRef::Id(project),
        ItemRef::Temp("target".into()),
    ));
    let target = owner
        .item_apply(ApplyItems {
            space: space.clone(),
            command_id: "late-target".into(),
            expected_version: None,
            mutations,
        })
        .await
        .unwrap()
        .created_items["target"]
        .clone();
    // All unrelated children are excluded in SQL before the first child page.
    let pages = PARENTS;
    let mut after = String::new();
    for step in 0..pages {
        let before = rpc.completed_queries();
        let page = rpc
            .catalog
            .resolve_document_link(from.clone(), "../read%20me.md".into(), after.clone(), LIMIT)
            .await
            .unwrap();
        let queries = rpc.completed_queries() - before;
        assert!(
            queries <= u64::from(LIMIT) + 5,
            "step {step}: {queries} RPCs"
        );
        if step < PARENTS - 1 {
            assert_eq!(queries, 4, "unrelated parents must not trigger child scans");
        }
        if step + 1 == pages {
            assert_eq!(
                page.entries,
                vec![ItemBodyKey {
                    space: space.clone(),
                    item_id: target.clone()
                }]
            );
            assert!(page.next_cursor.is_none(), "a match is terminal");
        } else {
            assert!(
                page.entries.is_empty(),
                "the target is on the final child page"
            );
            let next = page
                .next_cursor
                .expect("an empty filtered page is not NotFound");
            assert_ne!(next, after);
            assert!(next.len() <= 24 * 1024);
            after = next;
        }
    }
    rpc.close().await;
    owner.close().await.unwrap();
}

fn assert_code(error: ConnectError, expected: connectrpc::ErrorCode) {
    assert_eq!(error.code, expected, "{error}");
}

#[tokio::test]
async fn link_cursor_is_replayable_query_scoped_and_invalidated_without_a_watch() {
    let (owner, direct, ids) = fixture().await;
    let rpc = Loopback::new(owner.clone(), "catalog");
    let from = ids["from"].clone();
    let href = "../read%20me.md".to_owned();
    for limit in [0, 129, u32::MAX] {
        assert_code(
            rpc.catalog
                .resolve_document_link(from.clone(), href.clone(), String::new(), limit)
                .await
                .unwrap_err(),
            connectrpc::ErrorCode::InvalidArgument,
        );
    }
    assert_eq!(
        rpc.completed_queries(),
        0,
        "invalid limits must not query the graph"
    );
    let page = rpc
        .catalog
        .resolve_document_link(from.clone(), href.clone(), String::new(), 1)
        .await
        .unwrap();
    assert_eq!(
        rpc.completed_queries(),
        6,
        "one parent, one child and their metadata only"
    );
    assert!(page.entries.is_empty());
    let after = page.next_cursor.unwrap();
    let before = rpc.completed_queries();
    let resumed = DocumentCatalog::new(rpc.catalog.platform_client(), "catalog".into()).unwrap();
    let matched = resumed
        .resolve_document_link(from.clone(), href.clone(), after.clone(), 1)
        .await
        .unwrap();
    assert_eq!(rpc.completed_queries() - before, 6);
    assert_eq!(matched.entries[0].item_id, ids["target"]);
    assert_eq!(matched.entries.len(), 1);
    assert!(matched.next_cursor.is_none());
    assert_eq!(
        resumed
            .resolve_document_link(
                from.clone(),
                "../read%20me.md#another-heading".into(),
                after.clone(),
                1
            )
            .await
            .unwrap(),
        matched
    );
    for (item, href, cursor) in [
        (ids["target"].clone(), href.clone(), after.clone()),
        (from.clone(), "../old.md".into(), after.clone()),
        (from.clone(), href.clone(), "not json".into()),
        (from.clone(), href.clone(), "x".repeat(24 * 1024 + 1)),
    ] {
        assert_code(
            resumed
                .resolve_document_link(item, href, cursor, 1)
                .await
                .unwrap_err(),
            connectrpc::ErrorCode::InvalidArgument,
        );
    }
    let foreign =
        DocumentCatalog::new(rpc.catalog.platform_client(), "other-workspace".into()).unwrap();
    assert_code(
        foreign
            .resolve_document_link(from.clone(), href.clone(), after.clone(), 1)
            .await
            .unwrap_err(),
        connectrpc::ErrorCode::InvalidArgument,
    );
    let mut old_epoch: serde_json::Value = serde_json::from_str(&after).unwrap();
    old_epoch["epoch"] = serde_json::json!("retired-database-epoch");
    assert_code(
        resumed
            .resolve_document_link(from.clone(), href.clone(), old_epoch.to_string(), 1)
            .await
            .unwrap_err(),
        connectrpc::ErrorCode::Aborted,
    );
    owner
        .item_apply(ApplyItems {
            space: direct.space(),
            command_id: "rename-during-pagination".into(),
            expected_version: None,
            mutations: vec![ItemMutation::SetTitle {
                item: ItemRef::Id(ids["target"].clone()),
                title: "new title".into(),
            }],
        })
        .await
        .unwrap();
    assert_code(
        resumed
            .resolve_document_link(from.clone(), href.clone(), after, 1)
            .await
            .unwrap_err(),
        connectrpc::ErrorCode::Aborted,
    );
    let fresh = resumed
        .resolve_document_link(from, href, String::new(), 128)
        .await
        .unwrap();
    assert_eq!(
        fresh, matched,
        "clearing the stale cursor restores the lookup"
    );
    direct.platform_client().close().await;
    rpc.close().await;
    owner.close().await.unwrap();
}

#[tokio::test]
async fn link_pagination_reports_not_found_only_after_the_last_filtered_child_page() {
    let (owner, catalog, ids) = fixture().await;
    let mut after = String::new();
    // QueryItems excludes `foreign` before pagination. The four remaining rows
    // are `from`, `target`, `history` (deselected), and `incomplete` (no source DTO).
    for step in 0..4 {
        let page = catalog
            .resolve_document_link(
                ids["from"].clone(),
                "../missing.md".into(),
                after.clone(),
                1,
            )
            .await
            .unwrap();
        assert!(page.entries.is_empty());
        if step == 3 {
            assert!(page.next_cursor.is_none());
        } else {
            let next = page
                .next_cursor
                .expect("matching child pages remain until the final incomplete source");
            assert_ne!(after, next);
            after = next;
        }
    }
    catalog.platform_client().close().await;
    owner.close().await.unwrap();
}
