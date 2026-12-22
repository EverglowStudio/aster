use super::*;
use aster_client::SourceStatus;
use rust_state::{Admission, Effect, Store};
use weft_core::items::ItemSpaceKey;

fn source(id: &str) -> SourceDTO {
    SourceDTO {
        source_id: id.into(),
        project_id: "project".into(),
        source_node_id: "node".into(),
        item_id: id.into(),
        title: id.into(),
        relative_path: id.into(),
        status: SourceStatus::Ready,
    }
}

fn page() -> Store<Browser> {
    let lists = Listings {
        project: Some(ProjectRef {
            project_id: "project".into(),
            execution_node_id: "node".into(),
            item_id: "p".into(),
            title: "Test".into(),
        }),
        sources: vec![source("a"), source("b")],
        ..Default::default()
    };
    let mut store = Store::new(Browser::default());
    let _ = store.send(Intent::Project(Some("p".into())));
    let id = task(&store);
    let page = store.receive(id, Ok(Found::Listed(Arc::new(lists), None)));
    assert_eq!(page.metrics, [UiMetric::ProjectPage]);
    let _ = store.send(Intent::Document(Some("a".into())));
    store
}

fn task(store: &Store<Browser>) -> TaskId {
    assert_eq!(store.pending().len(), 1);
    *store.pending().first().unwrap()
}

fn links(next: Option<&str>, found: bool) -> Result<Found> {
    Ok(Found::Links(Page {
        entries: if found { vec![key("b")] } else { vec![] },
        next_cursor: next.map(str::to_owned),
    }))
}

fn key(item: &str) -> aster_core::ItemBodyKey {
    aster_core::ItemBodyKey {
        space: ItemSpaceKey {
            app_id: "aster".into(),
            workspace_id: "fixture".into(),
        },
        item_id: item.into(),
    }
}

fn after(step: &Step<Read, Fact>) -> &str {
    let [
        Effect::Run {
            work: Read::Link(link),
            ..
        },
    ] = &step.effects[..]
    else {
        panic!("expected a single link read")
    };
    &link.after
}

#[test]
fn empty_link_pages_continue_catalog_changes_restart_and_old_sources_are_retired() {
    let mut store = page();
    let scope = store.state().view.scope;
    assert_eq!(
        after(&store.send(Intent::Follow(scope, "b".into())).step),
        ""
    );
    assert_eq!(
        after(
            &store
                .receive(task(&store), links(Some("opaque"), false))
                .step
        ),
        "opaque"
    );
    assert_eq!(
        after(&store.receive(task(&store), Ok(Found::Changed)).step),
        ""
    );
    let _ = store.receive(task(&store), links(None, true));
    let stale = task(&store);
    let _ = store.send(Intent::Refresh);
    let old = store.receive(stale, Ok(Found::Source(source("b"))));
    assert_eq!(old.step.admission, Admission::Stale);
    assert_eq!(old.view.selected, Some(source("a")));
    let listed = store.receive(
        task(&store),
        Ok(Found::Listed(old.view.lists, Some(source("a")))),
    );
    assert_eq!(after(&listed.step), "");
    let _ = store.receive(task(&store), links(None, true));
    let result = store.receive(task(&store), Ok(Found::Source(source("b"))));
    assert_eq!(result.view.selected, Some(source("b")));
    assert_eq!(result.metrics, [UiMetric::DocumentLink]);
    assert!(
        store
            .send(Intent::Follow(scope, "a".into()))
            .step
            .effects
            .is_empty()
    );
    assert!(store.pending().is_empty());
}

#[test]
fn absence_page_failure_and_foreign_documents_never_authorize_navigation() {
    let mut store = page();
    let scope = store.state().view.scope;
    let mut foreign = source("b");
    foreign.source_node_id = "other".into();
    let lookup_error = UiError::new("Unavailable", "Test page failed.");
    for (reply, code) in [
        (links(None, false), "NotFound"),
        (Err(lookup_error), "Unavailable"),
        (Ok(Found::Source(foreign)), "PermissionDenied"),
    ] {
        let _ = store.send(Intent::Follow(scope, "b".into()));
        if code == "PermissionDenied" {
            let _ = store.receive(task(&store), links(None, true));
        }
        let result = store.receive(task(&store), reply);
        assert_eq!(result.view.error.unwrap().code, code);
        assert_eq!(result.view.selected, Some(source("a")));
        assert!(store.pending().is_empty());
    }
    let _ = store.send(Intent::Follow(scope, "b".into()));
    let old = task(&store);
    let _ = store.send(Intent::Document(None));
    assert_eq!(
        store.receive(old, links(None, true)).step.admission,
        Admission::Stale
    );
    let read = task(&store);
    let _ = store.send(Intent::Close);
    assert_eq!(
        store.receive(read, Err(UiError::closed())).step.admission,
        Admission::Stale
    );
    assert!(store.state().view.closed && store.pending().is_empty());
}

fn observed(id: &str, phase: UiPhase) -> Result<Arc<ItemDocumentUiState>> {
    Ok(Arc::new(ItemDocumentUiState {
        key: key(id),
        phase,
        sequence: 1,
        metadata: None,
        body: None,
        title_save: Default::default(),
        body_save: Default::default(),
        error: None,
    }))
}

#[test]
fn reader_recovery_depends_only_on_the_current_scope_and_survives_first_open_failure() {
    let mut store = page();
    let scope = store.state().view.scope;
    let initial = store.send(Intent::Observed(
        scope,
        Err(UiError::new("Unavailable", "Test offline")),
    ));
    assert!(initial.view.document.is_none());
    assert_eq!(initial.step.facts, [Fact::Recover]);
    assert_eq!(initial.metrics, [UiMetric::DocumentReconnecting]);
    let ready = store.send(Intent::Observed(scope, observed("a", UiPhase::Ready)));
    assert!(ready.view.reader_error.is_none());
    let exhausted = store.send(Intent::Observed(scope, observed("a", UiPhase::Closed)));
    assert_eq!(exhausted.step.facts, [Fact::Recover]);
    assert!(
        store
            .send(Intent::Observed(
                scope,
                observed("b", UiPhase::Disconnected)
            ))
            .step
            .facts
            .is_empty()
    );
    let _ = store.send(Intent::Reload);
    assert!(
        store
            .send(Intent::Observed(scope, Err(UiError::closed())))
            .step
            .facts
            .is_empty()
    );
    let _ = store.send(Intent::Cleanup(UiError::closed()));
    let closed = store.send(Intent::Close);
    assert!(closed.view.cleanup_error.is_some() && closed.view.selected.is_none());
    assert!(store.send(Intent::Reload).step.effects.is_empty());
}

#[test]
fn changed_project_retires_links_and_mismatched_listings_do_not_consume_the_read() {
    use rust_state::Recorder;
    use std::num::NonZeroUsize;
    let mut store = Recorder::from_store(page(), NonZeroUsize::new(16).unwrap());
    let scope = store.state().view.scope;
    let _ = store.send(Intent::Follow(scope, "private-link".into()));
    let old = task(store.store());
    let _ = store.send(Intent::Project(Some("other".into())));
    let current = task(store.store());
    assert_ne!(old, current);
    assert_eq!(
        store.receive(old, links(None, true)).step.admission,
        Admission::Stale
    );
    let update = store.send(Intent::Observed(scope, observed("a", UiPhase::Ready)));
    assert!(update.view.document.is_none() && update.view.selected.is_none());
    let lists = |item: &str| {
        Arc::new(Listings {
            project: Some(ProjectRef {
                item_id: item.into(),
                project_id: "other-project".into(),
                title: "Other".into(),
                execution_node_id: "other-node".into(),
            }),
            ..Default::default()
        })
    };
    for wrong in [
        links(None, true),
        Ok(Found::Listed(lists("p"), None)),
        Ok(Found::Listed(lists("other"), Some(source("a")))),
    ] {
        let rejected = store.receive(current, wrong);
        assert_eq!(rejected.step.admission, Admission::InvalidReply);
        assert!(store.store().pending().contains(&current));
        assert!(!rejected.view.lists.can_manage);
    }
    let loaded = store.receive(current, Ok(Found::Listed(lists("other"), None)));
    assert_eq!(loaded.step.admission, Admission::Applied);
    assert_eq!(loaded.view.lists.project.as_ref().unwrap().item_id, "other");
    assert!(!loaded.view.lists.can_manage && !loaded.view.loading);
    assert!(store.store().check().is_ok());
    let replayed = store.finish().replay().unwrap();
    assert!(replayed.view.document.is_none() && replayed.selection.key().is_none());
}

#[cfg(not(target_arch = "wasm32"))]
#[tokio::test]
async fn a_read_only_workspace_cannot_acquire_management_from_its_displayed_sources() {
    use weft_core::{client::Client, service::Owner};
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let client = Client::direct(owner.clone());
    let catalog = DocumentCatalog::new(client.clone(), "fixture".into()).unwrap();
    let workspace = Workspace::open(catalog);
    let draft = SourceDraft::default();
    let publish = draft
        .publish(
            &workspace,
            SourceRequest {
                root: "/private/fixture".into(),
                relative_path: "source".into(),
                kind: aster_client::SelectionKind::File,
                title: "fixture".into(),
            },
        )
        .await;
    assert_eq!(publish.unwrap_err().code, "PermissionDenied");
    assert_eq!(
        workspace.deselect("old".into()).await.unwrap_err().code,
        "PermissionDenied"
    );
    workspace.close().await.unwrap();
    assert!(workspace.current().closed);
    assert_eq!(
        workspace.deselect("old".into()).await.unwrap_err().code,
        "Closed"
    );
    client.close().await;
    owner.close().await.unwrap();
}

#[test]
fn two_readers_project_once_and_complete_the_replacement_project_read() {
    let shown = crate::pages::contract::two_readers(
        Browser::default(),
        Intent::NextProjects,
        Intent::Refresh,
        |read| {
            assert_eq!(read, Read::List(Position::default(), None));
            Ok(Found::Listed(
                Arc::new(Listings {
                    next_project: Some("more".into()),
                    ..Default::default()
                }),
                None,
            ))
        },
        |v| v.loading,
        UiMetric::ProjectPage,
    );
    assert_eq!(shown.lists.next_project.as_deref(), Some("more"));
    assert!(shown.error.is_none() && shown.selected.is_none());
}
