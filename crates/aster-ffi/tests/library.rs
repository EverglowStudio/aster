#![cfg(unix)]

use aster_core::publisher::{Publisher, SelectionKind};
use aster_ffi::{AsterLibrary, DocumentIdentity, DocumentReadAccess, DocumentReadState};
use futures::{Stream, StreamExt};
use std::{path::Path, time::Duration};
use weft_core::{
    client::Client,
    items::{
        GetItemFragment, MAX_ITEM_FRAGMENT_CHUNK_BYTES, PageItems, ReceiveItemFragment,
        ReceiveItemManifest, RecoverItems,
    },
    service::Owner,
};

async fn ready(
    stream: &mut (impl Stream<Item = Result<DocumentReadState, aster_ffi::AsterError>> + Unpin),
) -> DocumentReadState {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let state = stream
                .next()
                .await
                .expect("reader ended")
                .expect("reader failed");
            if state
                .document
                .body
                .as_ref()
                .is_some_and(|body| body.text.is_some())
            {
                return state;
            }
        }
    })
    .await
    .expect("body not observed")
}

fn configuration(directory: &Path) -> String {
    let path = directory.join("connection.json");
    // A configured but disconnected loopback peer exercises the real route worker.
    let value = serde_json::json!({
        "workspace_id": "library-test",
        "lan": {"node_id": "offline-node", "origin": "http://127.0.0.1:9",
            "trusted_cert_pem": "", "bearer_token": "a".repeat(32), "ssh_loopback": true},
        "cloud": null,
    });
    std::fs::write(&path, serde_json::to_vec(&value).unwrap()).unwrap();
    path.to_str().unwrap().to_owned()
}

async fn publish(database: &str, root: &Path) {
    let owner = Owner::open(database).await.unwrap();
    let mut publisher = Publisher::open(owner.clone(), "library-test".into())
        .await
        .unwrap();
    let project = publisher
        .repository()
        .create_project(root.to_owned(), "Test project".into())
        .await
        .unwrap();
    publisher
        .select(&project.project_id, "".into(), SelectionKind::Directory)
        .await
        .unwrap();
    let mut complete = false;
    for _ in 0..100 {
        if publisher.reconcile_batch().await.unwrap().complete {
            complete = true;
            break;
        }
    }
    assert!(complete, "publisher did not finish the selected fixture");
    publisher.close().await.unwrap();
    owner.close().await.unwrap();
}

async fn resolve_link(
    library: &AsterLibrary,
    item_id: &str,
    href: &str,
) -> Option<DocumentIdentity> {
    tokio::time::timeout(Duration::from_secs(10), async {
        let mut after = String::new();
        loop {
            let page = library
                .resolve_document_link(item_id.into(), href.into(), after, 1)
                .await
                .unwrap();
            assert!(page.identities.len() <= 1);
            if let Some(identity) = page.identities.into_iter().next() {
                return Some(identity);
            }
            match page.next_cursor {
                Some(next) => after = next,
                None => return None,
            }
        }
    })
    .await
    .expect("link lookup did not finish the published fixture")
}

#[tokio::test]
async fn mobile_reads_real_publications_offline_and_reopens_without_writes() {
    let temp = tempfile::tempdir().unwrap();
    let files = temp.path().join("selected");
    std::fs::create_dir(&files).unwrap();
    let text = "# 中文文档 🌙\n\n```rust\nlet text = \"</script>\";\n```\n".repeat(32_000);
    assert!(text.len() > 1024 * 1024);
    std::fs::write(files.join("notes.md"), &text).unwrap();
    std::fs::write(files.join("linked.txt"), "linked content").unwrap();
    let database = format!(
        "sqlite://{}?mode=rwc",
        temp.path().join("library.sqlite").display()
    );
    publish(&database, &files).await;
    let config = configuration(temp.path());
    let library =
        AsterLibrary::open_mobile(database.clone(), "library-test".into(), config.clone())
            .await
            .unwrap();
    let projects = library.projects("".into(), 64).await.unwrap();
    assert_eq!(projects.entries.len(), 1);
    let sources = library
        .sources(projects.entries[0].item_id.clone(), "".into(), 64)
        .await
        .unwrap();
    let source = sources
        .entries
        .iter()
        .find(|source| source.relative_path == "notes.md")
        .unwrap();
    let identity = source.item_id.clone();
    assert!(source.markdown);
    assert!(!source.relative_path.contains(temp.path().to_str().unwrap()));
    let reader = library
        .clone()
        .open_document(identity.clone())
        .await
        .unwrap();
    let mut first = reader.states();
    let mut second = reader.states();
    for state in [ready(&mut first).await, ready(&mut second).await] {
        assert_eq!(state.access, DocumentReadAccess::Cached);
        assert!(
            state.document.body.unwrap().text.as_deref() == Some(text.as_str()),
            "complete published body differs"
        );
    }
    let linked = resolve_link(&library, &identity, "linked.txt")
        .await
        .unwrap();
    assert_eq!(
        library.source(linked.item_id).await.unwrap().relative_path,
        "linked.txt"
    );
    assert!(
        resolve_link(&library, &identity, "../outside.txt")
            .await
            .is_none()
    );
    assert!(
        library
            .resolve_document_link(identity.clone(), "linked.txt".into(), "".into(), 0)
            .await
            .is_err()
    );
    let absent = library
        .resolve_document_link(identity.clone(), "not-selected.txt".into(), "".into(), 1)
        .await
        .unwrap();
    assert!(absent.identities.is_empty());
    assert!(
        absent.next_cursor.is_some(),
        "a filtered first child page must retain its continuation"
    );
    let stale_cursor = absent.next_cursor.unwrap();
    assert!(
        resolve_link(&library, &identity, "not-selected.txt")
            .await
            .is_none()
    );
    reader.close().await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(2), first.next())
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        tokio::time::timeout(Duration::from_secs(2), second.next())
            .await
            .unwrap()
            .is_none()
    );
    library.close().await.unwrap();
    library.close().await.unwrap();
    // A real organization mutation invalidates the opaque continuation even
    // when a new native lookup has not observed the organization watch yet.
    let owner = Owner::open(&database).await.unwrap();
    let client = Client::direct(owner.clone());
    client
        .item_apply(weft_core::items::ApplyItems {
            space: weft_core::items::ItemSpaceKey {
                app_id: "aster".into(),
                workspace_id: "library-test".into(),
            },
            command_id: "rename-project-for-link-cursor".into(),
            expected_version: None,
            mutations: vec![weft_core::items::ItemMutation::SetTitle {
                item: weft_core::items::ItemRef::Id(projects.entries[0].item_id.clone()),
                title: "Updated test project".into(),
            }],
        })
        .await
        .unwrap();
    client.close().await;
    owner.close().await.unwrap();
    let reopened = AsterLibrary::open_mobile(database, "library-test".into(), config)
        .await
        .unwrap();
    let invalidated = reopened
        .resolve_document_link(identity.clone(), "not-selected.txt".into(), stale_cursor, 1)
        .await;
    assert!(
        matches!(invalidated, Err(aster_ffi::AsterError::Failure { code, .. }) if code == "CatalogChanged")
    );
    assert!(
        resolve_link(&reopened, &identity, "linked.txt")
            .await
            .is_some()
    );
    let reader = reopened
        .clone()
        .open_document(identity.clone())
        .await
        .unwrap();
    let mut stream = reader.states();
    assert_eq!(ready(&mut stream).await.document.identity.item_id, identity);
    drop(reader);
    assert!(
        tokio::time::timeout(Duration::from_secs(2), stream.next())
            .await
            .unwrap()
            .is_none()
    );
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn organization_without_body_is_not_an_empty_document() {
    let temp = tempfile::tempdir().unwrap();
    let files = temp.path().join("selected");
    std::fs::create_dir(&files).unwrap();
    std::fs::write(files.join("notes.md"), "unfetched body").unwrap();
    let source_database = format!(
        "sqlite://{}?mode=rwc",
        temp.path().join("source.sqlite").display()
    );
    publish(&source_database, &files).await;
    let source = Owner::open(&source_database).await.unwrap();
    let target_database = format!(
        "sqlite://{}?mode=rwc",
        temp.path().join("target.sqlite").display()
    );
    let target = Owner::open(&target_database).await.unwrap();
    let space = weft_core::items::ItemSpaceKey {
        app_id: "aster".into(),
        workspace_id: "library-test".into(),
    };
    // Transfer only organization data to exercise the documented body-arrives-later boundary.
    let source_client = Client::direct(source.clone());
    let target_client = Client::direct(target.clone());
    let mut after = 0;
    let mut epoch = None;
    loop {
        let page = source_client
            .item_page(PageItems {
                space: space.clone(),
                epoch: epoch.clone(),
                after,
                limit: 64,
            })
            .await
            .unwrap();
        epoch = Some(page.state.epoch.clone());
        if page.entries.is_empty() {
            assert_eq!(after, page.state.head);
            assert!(!page.has_more);
            break;
        }
        assert!(page.through > after);
        for batch in &page.entries {
            assert_eq!(batch.sequence, after + 1);
            let accepted = target_client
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
                    let chunk = source_client
                        .item_fragment(GetItemFragment {
                            space: space.clone(),
                            batch_id: batch.batch_id.clone(),
                            doc_id: part.doc_id.clone(),
                            offset,
                        })
                        .await
                        .unwrap()
                        .expect("source organization fragment must be persisted");
                    assert_eq!(chunk.hash, part.hash);
                    assert_eq!(chunk.total_bytes, part.bytes);
                    assert_eq!(chunk.offset, offset);
                    assert!(!chunk.bytes.is_empty() && chunk.bytes.len() <= 256 * 1024);
                    let ack = target_client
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
            break;
        }
    }
    target_client
        .item_recover(RecoverItems {
            space: space.clone(),
            limit: 128,
        })
        .await
        .unwrap();
    source_client.close().await;
    target_client.close().await;
    source.close().await.unwrap();
    target.close().await.unwrap();
    let library = AsterLibrary::open_mobile(
        target_database,
        "library-test".into(),
        configuration(temp.path()),
    )
    .await
    .unwrap();
    let project = library
        .projects("".into(), 64)
        .await
        .unwrap()
        .entries
        .remove(0);
    let item = library
        .sources(project.item_id, "".into(), 64)
        .await
        .unwrap()
        .entries
        .remove(0);
    let reader = library.clone().open_document(item.item_id).await.unwrap();
    let mut updates = reader.states();
    let observed = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let state = updates.next().await.unwrap().unwrap();
            if state.document.body.is_some() {
                break state;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(observed.access, DocumentReadAccess::NotLoaded);
    assert!(observed.document.body.unwrap().text.is_none());
    reader.close().await.unwrap();
    library.close().await.unwrap();
}

#[tokio::test]
async fn changing_route_identities_requires_a_fresh_profile() {
    let temp = tempfile::tempdir().unwrap();
    let path = configuration(temp.path());
    let mut config: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    config["cloud"] = serde_json::json!({"node_id": "cloud-node", "origin": "http://127.0.0.1:9",
        "trusted_cert_pem": "", "bearer_token": "b".repeat(32), "ssh_loopback": true});
    std::fs::write(&path, serde_json::to_vec(&config).unwrap()).unwrap();
    let database = format!(
        "sqlite://{}?mode=rwc",
        temp.path().join("library.sqlite").display()
    );
    let library = AsterLibrary::open_mobile(database.clone(), "library-test".into(), path.clone())
        .await
        .unwrap();
    library.close().await.unwrap();
    config["cloud"] = serde_json::Value::Null;
    std::fs::write(&path, serde_json::to_vec(&config).unwrap()).unwrap();
    let result = AsterLibrary::open_mobile(database, "library-test".into(), path).await;
    assert!(
        matches!(result, Err(aster_ffi::AsterError::Failure { code, .. }) if code == "FailedPrecondition")
    );
}
