use crate::*;
use futures::StreamExt;
use std::collections::BTreeMap;
use weft_core::{client::Client, items::*, service::Owner};

mod links;
#[cfg(unix)]
mod publication;

async fn fixture() -> (
    std::sync::Arc<Owner>,
    DocumentCatalog,
    BTreeMap<String, String>,
) {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let catalog = DocumentCatalog::new(Client::direct(owner.clone()), "catalog".into()).unwrap();
    owner
        .item_apply(
            aster_core::publication_schema::source_query_schema_command(catalog.space()).unwrap(),
        )
        .await
        .unwrap();
    let mut mutations = Vec::new();
    for (temp, kind, properties) in [
        (
            "unrelated",
            ItemContentKind::Metadata,
            serde_json::json!({}),
        ),
        (
            "project",
            ItemContentKind::Metadata,
            serde_json::json!({"projectId":"project-one","executionNodeId":"mac-one"}),
        ),
        (
            "other",
            ItemContentKind::Metadata,
            serde_json::json!({"projectId":"project-two","executionNodeId":"mac-two"}),
        ),
        (
            "from",
            ItemContentKind::Text,
            serde_json::json!({"projectId":"project-one","sourceNodeId":"mac-one","sourceId":"from","sourcePath":"docs/start.md","sourceStatus":"Ready"}),
        ),
        (
            "target",
            ItemContentKind::Text,
            serde_json::json!({"projectId":"project-one","sourceNodeId":"mac-one","sourceId":"target","sourcePath":"read me.md","sourceStatus":"Ready"}),
        ),
        (
            "history",
            ItemContentKind::Text,
            serde_json::json!({"projectId":"project-one","sourceNodeId":"mac-one","sourceId":"history","sourcePath":"old.md","sourceStatus":"Deselected"}),
        ),
        (
            "incomplete",
            ItemContentKind::Text,
            serde_json::json!({"projectId":"project-one","sourceNodeId":"mac-one","sourceId":"incomplete"}),
        ),
        (
            "foreign",
            ItemContentKind::Text,
            serde_json::json!({"projectId":"project-two","sourceNodeId":"mac-two","sourceId":"foreign","sourcePath":"elsewhere.md","sourceStatus":"Ready"}),
        ),
    ] {
        mutations.push(ItemMutation::Create {
            temp_id: temp.into(),
            kind,
            types: match temp {
                "project" | "other" => vec![DIRECTORY_TYPE.into(), "aster:project".into()],
                "unrelated" => vec![DIRECTORY_TYPE.into()],
                _ => vec!["aster:document".into(), "aster:published_document".into()],
            },
            title: temp.into(),
            file: None,
            properties: serde_json::from_value(properties).unwrap(),
        });
    }
    for child in ["from", "target", "history", "incomplete", "foreign"] {
        mutations.push(ItemMutation::Link {
            temp_id: format!("edge-{child}"),
            parent: ItemRef::Temp("project".into()),
            child: ItemRef::Temp(child.into()),
            relation: DIRECTORY_RELATION.into(),
            types: vec![],
            name: child.into(),
            properties: Default::default(),
            order: ItemOrderTarget::End,
        });
    }
    let result = owner
        .item_apply(ApplyItems {
            space: catalog.space(),
            command_id: "fixture".into(),
            expected_version: None,
            mutations,
        })
        .await
        .unwrap();
    (owner, catalog, result.created_items)
}

#[tokio::test]
async fn catalog_paginates_replicated_metadata_without_local_roots() {
    let (owner, catalog, ids) = fixture().await;
    let mut cursor = String::new();
    let mut projects = Vec::new();
    loop {
        let page = catalog.projects(cursor, 1).await.unwrap();
        assert!(page.entries.len() <= 1);
        assert_eq!(
            page.entries.len(),
            1,
            "types are filtered before pagination"
        );
        projects.extend(page.entries);
        match page.next_cursor {
            Some(next) => cursor = next,
            None => break,
        }
    }
    assert_eq!(projects.len(), 2);
    let mut cursor = String::new();
    let mut sources = Vec::new();
    loop {
        let page = catalog
            .sources(ids["project"].clone(), cursor, 2)
            .await
            .unwrap();
        assert!(page.entries.len() <= 2);
        sources.extend(page.entries);
        match page.next_cursor {
            Some(next) => cursor = next,
            None => break,
        }
    }
    assert_eq!(
        sources.len(),
        3,
        "incomplete and cross-project metadata are not catalog entries"
    );
    assert!(
        sources.iter().any(|v| v.status == SourceStatus::Deselected),
        "history remains readable"
    );
    for limit in [0, 129, u32::MAX] {
        assert!(catalog.projects(String::new(), limit).await.is_err());
    }
    catalog.platform_client().close().await;
    owner.close().await.unwrap();
}

#[tokio::test]
async fn links_resolve_only_selected_published_items_inside_the_project() {
    let (owner, catalog, ids) = fixture().await;
    let resolved = catalog
        .resolve_document_link(
            ids["from"].clone(),
            "../read%20me.md#heading".into(),
            String::new(),
            128,
        )
        .await
        .unwrap();
    assert_eq!(resolved.entries.len(), 1);
    assert_eq!(resolved.entries[0].item_id, ids["target"]);
    assert!(resolved.next_cursor.is_none());
    for href in [
        "../../read%20me.md",
        "/read%20me.md",
        "%2Fread%20me.md",
        "file:///read%20me.md",
        "https://example.com/",
        "../old.md",
        "../elsewhere.md",
        "../not-selected.md",
    ] {
        let page = catalog
            .resolve_document_link(ids["from"].clone(), href.into(), String::new(), 128)
            .await
            .unwrap();
        assert!(page.entries.is_empty(), "{href}");
        assert!(page.next_cursor.is_none(), "{href}");
    }
    owner
        .item_apply(ApplyItems {
            space: catalog.space(),
            command_id: "deselect-target".into(),
            expected_version: None,
            mutations: vec![ItemMutation::SetProperty {
                item: ItemRef::Id(ids["target"].clone()),
                key: "sourceStatus".into(),
                value: Some(serde_json::json!("Deselected")),
            }],
        })
        .await
        .unwrap();
    let page = catalog
        .resolve_document_link(
            ids["from"].clone(),
            "../read%20me.md".into(),
            String::new(),
            128,
        )
        .await
        .unwrap();
    assert!(page.entries.is_empty());
    assert!(page.next_cursor.is_none());
    catalog.platform_client().close().await;
    owner.close().await.unwrap();
}

#[tokio::test]
async fn catalog_watch_shares_client_close_and_invalid_metadata_is_explicit() {
    let (owner, catalog, ids) = fixture().await;
    let mut states = catalog.watch();
    states.next().await.unwrap().unwrap();
    let mut item = owner
        .item_get(GetItem {
            space: catalog.space(),
            item_id: ids["from"].clone(),
        })
        .await
        .unwrap();
    item.properties
        .insert("sourcePath".into(), serde_json::json!("/private/root.md"));
    assert!(source_from_item(&item).is_err());
    item.properties
        .insert("sourcePath".into(), serde_json::json!("valid:name.md"));
    assert_eq!(
        source_from_item(&item).unwrap().unwrap().relative_path,
        "valid:name.md"
    );
    let client = catalog.platform_client();
    assert!(client.close().await);
    assert!(states.next().await.is_none());
    assert!(catalog.projects(String::new(), 64).await.is_err());
    owner.close().await.unwrap();
}
