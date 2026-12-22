//! Exercise the production draft, IPC router, registration ledger and catalog
//! observer together. Only the delivery of the first committed reply is cut.
use crate::control::{CONTROL_CAPACITY, Command, Control};
use aster_client::{DaemonClient, SelectionKind};
use aster_ui::{SourceDraft, SourceRequest, Workspace};
use futures::StreamExt;
use std::{fs, os::unix::fs::PermissionsExt, time::Duration};
use tokio::{net::UnixListener, sync::mpsc};
use weft_core::{CancellationToken, rpc, server::serve_unix_service, service::Owner};

#[derive(Debug, PartialEq, Eq)]
enum Write {
    Register(String),
    Select(String),
}

async fn forward(
    backend: Control,
    mut commands: mpsc::Receiver<Command>,
    writes: mpsc::UnboundedSender<Write>,
) {
    let mut lose_first = true;
    while let Some(command) = commands.recv().await {
        match &command {
            Command::Register(request, _) => {
                writes
                    .send(Write::Register(request.command_id.clone()))
                    .unwrap();
            }
            Command::Select(request, _) => {
                writes
                    .send(Write::Select(request.project_id.clone()))
                    .unwrap();
            }
            _ => {}
        }
        if lose_first && let Command::Register(request, reply) = command {
            lose_first = false;
            // Wait for real durable registration, then drop the RPC response
            // sender. Control::request converts this into an unavailable call.
            backend
                .request(|ack| Command::Register(request, ack))
                .await
                .unwrap();
            drop(reply);
        } else {
            backend
                .sender
                .send(command)
                .await
                .unwrap_or_else(|_| panic!("controller stopped"));
        }
    }
}

#[tokio::test]
async fn catalog_wakeup_after_lost_registration_never_rewrites_until_explicit_same_id_retry() {
    let temp = tempfile::Builder::new()
        .prefix("draft-")
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir_in("/tmp")
        .unwrap();
    let root = temp.path().canonicalize().unwrap();
    let source = root.join("source");
    let other = root.join("other");
    fs::create_dir(&source).unwrap();
    fs::create_dir(&other).unwrap();
    fs::write(source.join("note.txt"), "synthetic").unwrap();

    let scope = "catalog-wakeup";
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let controller = Control::start(owner.clone(), scope.into()).await.unwrap();
    let (sender, incoming) = mpsc::channel(CONTROL_CAPACITY);
    let (issued, mut writes) = mpsc::unbounded_channel();
    let forwarding = tokio::spawn(forward(controller.clone(), incoming, issued));
    let router = Control {
        sender,
        ..controller.clone()
    }
    .register(rpc::router(rpc::Handler::for_workspace(
        owner.clone(),
        false,
        "aster",
        scope,
    )));
    let socket = root.join("control.sock");
    let stop = CancellationToken::new();
    let listener = tokio::spawn(serve_unix_service(
        UnixListener::bind(&socket).unwrap(),
        rpc::configured_service(router),
        stop.clone(),
    ));
    let client = DaemonClient::connect_ipc(socket.to_str().unwrap(), scope.into())
        .await
        .unwrap();
    let workspace = Workspace::open_local(client.clone());
    let observed = tokio::time::timeout(Duration::from_secs(20), async {
        let mut views = workspace.states();
        let draft = SourceDraft::default();
        let request = || SourceRequest {
            title: "Original".into(),
            root: source.to_str().unwrap().into(),
            relative_path: "note.txt".into(),
            kind: SelectionKind::File,
        };
        let error = draft.publish(&workspace, request()).await.unwrap_err();
        assert_eq!(error.code, "OutcomeUnknown");
        let Ok(Write::Register(original)) = writes.try_recv() else {
            panic!("expected a registration")
        };
        assert!(!original.is_empty());
        let committed = loop {
            let view = views.next().await.unwrap();
            if !view.loading
                && let [project] = view.lists.projects.as_slice()
            {
                assert_eq!(project.title, "Original");
                break project.clone();
            }
        };

        // An unrelated registration changes the watched catalog after the loss.
        // Do not explicitly refresh the workspace or manufacture a wakeup.
        let wake = client
            .register_project(
                "independent".into(),
                "Other".into(),
                other.to_str().unwrap().into(),
            )
            .await
            .unwrap();
        loop {
            let view = views.next().await.unwrap();
            if !view.loading && view.lists.projects.contains(&wake) {
                assert_eq!(view.lists.projects.len(), 2);
                assert!(view.lists.projects.contains(&committed));
                break;
            }
        }
        assert!(client.selections().await.unwrap().is_empty());
        assert_eq!(
            writes.try_recv().unwrap(),
            Write::Register("independent".into())
        );
        assert_eq!(writes.try_recv(), Err(mpsc::error::TryRecvError::Empty));

        let retried = draft.publish(&workspace, request()).await.unwrap();
        assert_eq!(retried, committed);
        assert_eq!(writes.try_recv().unwrap(), Write::Register(original));
        assert_eq!(
            writes.try_recv().unwrap(),
            Write::Select(committed.project_id.clone())
        );
        let selections = client.selections().await.unwrap();
        assert_eq!(selections.len(), 1);
        assert!(selections[0].selected);
        assert_eq!(selections[0].project_id, committed.project_id);
        assert_eq!(selections[0].relative_path, "note.txt");
    })
    .await;
    tokio::time::timeout(Duration::from_secs(10), async {
        workspace.close().await.unwrap();
        client.close().await.unwrap();
        stop.cancel();
        listener.await.unwrap().unwrap();
        forwarding.await.unwrap();
        controller.close().await.unwrap();
        owner.close().await.unwrap();
    })
    .await
    .expect("workspace, listener or control queue failed to drain");
    observed.expect("catalog wakeup or explicit retry did not settle");
    assert_eq!(
        writes.try_recv(),
        Err(mpsc::error::TryRecvError::Disconnected)
    );
}
