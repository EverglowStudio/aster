//! Selected the typed conversation API review contracts over the existing production Connect fixture.
use super::{Endpoint, Fixture, WAIT, WORKSPACE};
use aster_core::conversation::{BlockContent, Conversations, TurnContent, TurnRole, TurnStatus};
use aster_ffi::AsterConversations;
use aster_runtime::command::Command;
use aster_ui::{ConversationActions, ConversationUi};
use bytes::Bytes;
use connectrpc::client::{ClientTransport, HttpClient, full_body};
use futures::StreamExt;
use http_body_util::{BodyExt, Limited, combinators::UnsyncBoxBody};
use hyper_util::{
    rt::{TokioExecutor, TokioIo},
    service::TowerToHyperService,
};
use std::{
    io,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{net::TcpListener, task::JoinSet};
use weft_core::{CancellationToken, client::Client, items::MAX_ITEM_MESSAGE};

async fn watches(client: &Client, expected: u32) {
    tokio::time::timeout(WAIT, async {
        while client.stats.watches.load(Ordering::Acquire) != expected {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("owned execution watches did not drain independently of foreign streams");
}

async fn shared_client_is_open(endpoint: &Endpoint) {
    assert!(!endpoint.client.stats.closed.load(Ordering::Acquire));
    assert!(
        endpoint
            .execution
            .query("not-admitted".into())
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        !endpoint
            .execution
            .describe()
            .await
            .unwrap()
            .node_id
            .is_empty()
    );
}

#[tokio::test]
async fn retained_execution_changes_drain_on_actions_close_without_closing_shared_client() {
    let fixture = Fixture::new("normal").await;
    let execution = fixture.open().await;
    let endpoint = Endpoint::open(fixture.owner.clone(), execution.handle()).await;
    let mut sibling = endpoint.execution.changes();
    assert!(
        !tokio::time::timeout(WAIT, sibling.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .closed
    );
    let (ui, actions) = endpoint.views(None);
    let mut unpolled = actions.changes();
    let mut first = actions.changes();
    let mut second = actions.changes();
    assert!(
        !tokio::time::timeout(WAIT, first.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .closed
    );
    assert!(
        !tokio::time::timeout(WAIT, second.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .closed
    );

    tokio::time::timeout(WAIT, actions.close())
        .await
        .unwrap()
        .unwrap();
    // Assert cleanup before polling or dropping any of the retained UI streams.
    assert_eq!(endpoint.client.stats.watches.load(Ordering::Acquire), 1);
    shared_client_is_open(&endpoint).await;
    assert!(first.next().await.is_none());
    assert!(second.next().await.is_none());
    assert!(unpolled.next().await.is_none());
    let mut after_close = actions.changes();
    assert!(after_close.next().await.is_none());
    assert_eq!(endpoint.client.stats.watches.load(Ordering::Acquire), 1);
    drop((first, second, unpolled, after_close, sibling));
    ui.close().await.unwrap();
    assert!(execution.close().await.unwrap().adapter.reaped);
    endpoint.close().await;
    fixture.owner.close().await.unwrap();
}

#[tokio::test]
async fn dropped_binding_close_drains_retained_execution_changes() {
    let fixture = Fixture::new("normal").await;
    let execution = fixture.open().await;
    let endpoint = Endpoint::open(fixture.owner.clone(), execution.handle()).await;
    let mut sibling = endpoint.execution.changes();
    tokio::time::timeout(WAIT, sibling.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let binding = AsterConversations::from_clients(
        endpoint.client.clone(),
        WORKSPACE.into(),
        Some(endpoint.execution.clone()),
        None,
        false,
    )
    .unwrap();
    let actions = binding
        .commands(fixture.owner.identity().into())
        .await
        .unwrap();
    let unpolled = actions.changes();
    let mut first = actions.changes();
    let mut second = actions.changes();
    tokio::time::timeout(WAIT, first.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    tokio::time::timeout(WAIT, second.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let mut closing = Box::pin(binding.close());
    futures::future::poll_fn(|cx| {
        let _ = std::future::Future::poll(closing.as_mut(), cx);
        std::task::Poll::Ready(())
    })
    .await;
    drop(closing);
    // No foreign stream is polled or dropped while the owned close completes.
    watches(&endpoint.client, 1).await;
    tokio::time::timeout(WAIT, binding.close())
        .await
        .unwrap()
        .unwrap();
    shared_client_is_open(&endpoint).await;
    assert!(actions.requests().await.is_err());
    assert_eq!(endpoint.client.stats.watches.load(Ordering::Acquire), 1);
    drop((first, second, unpolled, sibling));
    assert!(execution.close().await.unwrap().adapter.reaped);
    endpoint.close().await;
    fixture.owner.close().await.unwrap();
}

#[tokio::test]
async fn dropped_actions_release_unpolled_execution_changes() {
    let fixture = Fixture::new("normal").await;
    let execution = fixture.open().await;
    let endpoint = Endpoint::open(fixture.owner.clone(), execution.handle()).await;
    let (ui, actions) = endpoint.views(None);
    let unpolled = actions.changes();
    watches(&endpoint.client, 1).await;
    drop(actions);
    watches(&endpoint.client, 0).await;
    shared_client_is_open(&endpoint).await;
    drop(unpolled);
    ui.close().await.unwrap();
    assert!(execution.close().await.unwrap().adapter.reaped);
    endpoint.close().await;
    fixture.owner.close().await.unwrap();
}

#[tokio::test]
async fn preparation_ack_loss_preserves_unknown_and_retries_one_conversation_and_user_item() {
    let fixture = Fixture::new("normal").await;
    let execution = fixture.open().await;
    let endpoint = Endpoint::open(fixture.owner.clone(), execution.handle()).await;
    let proxy = AckLossProxy::open(&endpoint.address).await;
    let client = Client::http(&proxy.address).unwrap();
    let ui = ConversationUi::new(client.clone(), WORKSPACE.into()).unwrap();
    let actions = ConversationActions::new(ui.clone(), endpoint.execution.clone(), None).unwrap();
    let facts = Conversations::for_owner(fixture.owner.clone(), WORKSPACE.into()).unwrap();

    proxy.lose_next("/Apply");
    let error = actions
        .create_task(
            "create-lost".into(),
            "Synthetic lost ACK".into(),
            fixture.project.clone(),
            None,
        )
        .await
        .err()
        .expect("the committed create response must be lost");
    assert_eq!(error.code, "OutcomeUnknown");
    assert_eq!(proxy.faults.dropped.load(Ordering::Acquire), 1);
    assert_eq!(proxy.faults.writes.load(Ordering::Acquire), 1);
    let before = facts.conversations(String::new(), 64).await.unwrap();
    assert!(!before.has_more);
    assert_eq!(before.entries.len(), 1);
    let conversation = before.entries[0].item_id.clone();
    let task = actions
        .create_task(
            "create-lost".into(),
            "Synthetic lost ACK".into(),
            fixture.project.clone(),
            None,
        )
        .await
        .unwrap();
    assert_eq!(task.envelope().payload.conversation_id, conversation);
    assert_eq!(
        facts
            .conversations(String::new(), 64)
            .await
            .unwrap()
            .entries,
        before.entries
    );
    assert!(
        endpoint
            .execution
            .query("create-lost".into())
            .await
            .unwrap()
            .is_none()
    );

    proxy.lose_next("/BodyMutate");
    let error = actions
        .send(
            "send-lost".into(),
            conversation.clone(),
            None,
            "Synthetic input 🐚".into(),
            vec![],
        )
        .await
        .err()
        .expect("the committed body response must be lost");
    assert_eq!(error.code, "OutcomeUnknown");
    assert_eq!(proxy.faults.dropped.load(Ordering::Acquire), 2);
    assert_eq!(proxy.faults.writes.load(Ordering::Acquire), 4);
    let before = facts.turns(&conversation, String::new(), 64).await.unwrap();
    assert!(!before.has_more);
    assert_eq!(before.entries.len(), 1);
    let record = &before.entries[0].record;
    assert_eq!(record.role, TurnRole::User);
    let body = facts.read_turn(&record.key.item_id).await.unwrap();
    let TurnContent::Ready(projection) = &body.content else {
        panic!("the lost body ACK follows SQL commit")
    };
    assert_eq!(projection.status, TurnStatus::Completed);
    assert_eq!(projection.entries.len(), 1);
    assert_eq!(
        projection.entries[0].blocks[0].content,
        BlockContent::Text {
            text: "Synthetic input 🐚".into()
        }
    );
    let input = actions
        .send(
            "send-lost".into(),
            conversation.clone(),
            None,
            "Synthetic input 🐚".into(),
            vec![],
        )
        .await
        .unwrap();
    let Command::Send {
        input: reference, ..
    } = input.envelope().payload.command
    else {
        panic!("expected a prepared Send")
    };
    assert_eq!(reference.item_id, record.key.item_id);
    assert_eq!(reference.version, body.state.applied_version);
    assert_eq!(Some(reference.text_digest), record.input_digest);
    assert_eq!(proxy.faults.writes.load(Ordering::Acquire), 5);
    assert_eq!(
        facts
            .turns(&conversation, String::new(), 64)
            .await
            .unwrap()
            .entries,
        before.entries
    );
    assert_eq!(facts.read_turn(&record.key.item_id).await.unwrap(), body);
    assert!(
        endpoint
            .execution
            .query("send-lost".into())
            .await
            .unwrap()
            .is_none()
    );

    // Same identity with different input is a certain conflict, not a transport outcome.
    let error = actions
        .send(
            "send-lost".into(),
            conversation.clone(),
            None,
            "Different input".into(),
            vec![],
        )
        .await
        .err()
        .expect("changed content must conflict");
    assert_eq!(error.code, "Conflict");
    let error = actions
        .create_task(
            "invalid-project".into(),
            "Invalid project".into(),
            String::new(),
            None,
        )
        .await
        .err()
        .expect("empty project is invalid before any write");
    assert_eq!(error.code, "InvalidArgument");

    // The preliminary conversation read in prepare_input keeps the ordinary read mapping.
    proxy.lose_next("/Get");
    let writes = proxy.faults.writes.load(Ordering::Acquire);
    let error = actions
        .send(
            "read-lost".into(),
            conversation.clone(),
            None,
            "Not written".into(),
            vec![],
        )
        .await
        .err()
        .expect("the preliminary read response must be lost");
    assert_eq!(error.code, "Unavailable");
    assert_eq!(proxy.faults.writes.load(Ordering::Acquire), writes);
    assert_eq!(proxy.faults.dropped.load(Ordering::Acquire), 3);
    assert_eq!(
        facts
            .turns(&conversation, String::new(), 64)
            .await
            .unwrap()
            .entries
            .len(),
        1
    );
    assert_eq!(fixture.count("thread/start"), 0);
    assert_eq!(fixture.count("turn/start"), 0);

    actions.close().await.unwrap();
    ui.close().await.unwrap();
    client.close().await;
    proxy.close().await;
    assert!(execution.close().await.unwrap().adapter.reaped);
    endpoint.close().await;
    fixture.owner.close().await.unwrap();
}

#[derive(Default)]
struct Faults {
    drop_ack: Mutex<Option<&'static str>>,
    dropped: AtomicUsize,
    writes: AtomicUsize,
}

/// The same post-commit ACK loss mechanism as Weft's organization_http fixture.
/// All requests and storage results still pass through the real Connect service.
struct AckLossProxy {
    address: String,
    faults: Arc<Faults>,
    stop: CancellationToken,
    task: Option<tokio::task::JoinHandle<()>>,
}
impl AckLossProxy {
    async fn open(upstream: &str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = format!("http://{}", listener.local_addr().unwrap());
        let faults = Arc::new(Faults::default());
        let stop = CancellationToken::new();
        let task_stop = stop.clone();
        let fault_state = faults.clone();
        let upstream = upstream.to_owned();
        let task = tokio::spawn(async move {
            let mut connections = JoinSet::new();
            let transport = HttpClient::plaintext();
            loop {
                tokio::select! { biased;
                    _ = task_stop.cancelled() => break,
                    Some(_) = connections.join_next() => {},
                    accepted = listener.accept() => {
                        let (socket, _) = accepted.unwrap();
                        let upstream = upstream.clone();
                        let faults = fault_state.clone();
                        let transport = transport.clone();
                        let service = tower::service_fn(move |request| forward(request, upstream.clone(), faults.clone(), transport.clone()));
                        connections.spawn(async move {
                            let builder = hyper_util::server::conn::auto::Builder::new(TokioExecutor::new());
                            let _ = builder.serve_connection(TokioIo::new(socket), TowerToHyperService::new(service)).await;
                        });
                    }
                }
            }
            connections.abort_all();
            while connections.join_next().await.is_some() {}
        });
        Self {
            address,
            faults,
            stop,
            task: Some(task),
        }
    }
    fn lose_next(&self, method: &'static str) {
        assert!(
            self.faults
                .drop_ack
                .lock()
                .unwrap()
                .replace(method)
                .is_none()
        );
    }
    async fn close(mut self) {
        assert!(self.faults.drop_ack.lock().unwrap().is_none());
        self.stop.cancel();
        tokio::time::timeout(WAIT, self.task.take().unwrap())
            .await
            .unwrap()
            .unwrap();
    }
}
impl Drop for AckLossProxy {
    fn drop(&mut self) {
        self.stop.cancel();
        if let Some(task) = &self.task {
            task.abort();
        }
    }
}

async fn forward(
    request: http::Request<hyper::body::Incoming>,
    upstream: String,
    faults: Arc<Faults>,
    transport: HttpClient,
) -> io::Result<http::Response<UnsyncBoxBody<Bytes, io::Error>>> {
    let path = request.uri().path().to_owned();
    if path.ends_with("/Apply") || path.ends_with("/BodyMutate") {
        faults.writes.fetch_add(1, Ordering::AcqRel);
    }
    let (mut parts, body) = request.into_parts();
    let bytes = Limited::new(body, MAX_ITEM_MESSAGE)
        .collect()
        .await
        .map_err(io::Error::other)?
        .to_bytes();
    parts.uri = format!("{upstream}{}", parts.uri.path_and_query().unwrap())
        .parse()
        .unwrap();
    parts.headers.insert(
        http::header::HOST,
        parts.uri.authority().unwrap().as_str().parse().unwrap(),
    );
    let response = transport
        .send(http::Request::from_parts(parts, full_body(bytes)))
        .await
        .map_err(io::Error::other)?;
    let drop_ack = {
        let mut method = faults.drop_ack.lock().unwrap();
        if response.status().is_success() && method.is_some_and(|method| path.ends_with(method)) {
            method.take().is_some()
        } else {
            false
        }
    };
    if drop_ack {
        // Drain the real response after its transaction committed, then sever HTTP.
        Limited::new(response.into_body(), MAX_ITEM_MESSAGE)
            .collect()
            .await
            .map_err(io::Error::other)?;
        faults.dropped.fetch_add(1, Ordering::AcqRel);
        return Err(io::Error::other("fixture loses HTTP ACK after SQL commit"));
    }
    Ok(response.map(|body| body.map_err(io::Error::other).boxed_unsync()))
}
