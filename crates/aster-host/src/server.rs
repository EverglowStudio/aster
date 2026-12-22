use crate::{Result, ServerConfig, facts::Facts, scope, unavailable};
use std::{net::SocketAddr, sync::Arc};
use tokio::{net::TcpListener, sync::oneshot};
use weft_core::{CancellationToken, client::Client, peer::PeerService, rpc, service::Owner};

/// A document/relay replica with its own PostgreSQL node identity and storage.
/// It has no source controller, local-file publisher, or execution adapter.
pub struct CloudServer {
    owner: Arc<Owner>,
    address: SocketAddr,
    stop: CancellationToken,
    done: crate::Completion,
}

impl CloudServer {
    pub async fn initialize(config: &ServerConfig) -> Result<()> {
        scope(&config.workspace)?;
        let database = config.database_url()?;
        Owner::migrate(&database).await?;
        if let Some(execution) = &config.execution {
            let target = Facts::target(&config.workspace, execution)?;
            let owner = Owner::open(&database).await?;
            let result = Facts::initialize(owner.clone(), target).await;
            let closed = owner.close().await;
            result.and(closed)?;
        }
        Ok(())
    }

    pub async fn open(config: ServerConfig) -> Result<Self> {
        let (send, receive) = oneshot::channel();
        tokio::spawn(async move {
            if let Err(Ok(server)) = send.send(Self::open_inner(config).await) {
                let _ = server.close().await;
            }
        });
        receive
            .await
            .map_err(|_| unavailable("cloud startup worker stopped"))?
    }
    async fn open_inner(config: ServerConfig) -> Result<Self> {
        let scope = scope(&config.workspace)?;
        let publisher = config
            .execution
            .as_ref()
            .map(|execution| {
                let target = Facts::target(&config.workspace, execution)?;
                let token = crate::config::token(&execution.publisher_token_file)?;
                aster_client::execution::facts::validate_publisher_token(&token)?;
                Ok::<_, weft_core::ConnectError>((target, token))
            })
            .transpose()?;
        let access = config.endpoint.prepare(true)?;
        let database = config.database_url()?;
        let listener = TcpListener::bind(config.endpoint.listen)
            .await
            .map_err(|_| unavailable("could not bind cloud listener"))?;
        let address = listener
            .local_addr()
            .map_err(|_| unavailable("cloud listener address unavailable"))?;
        let owner = Owner::open(&database).await?;
        let peer = match PeerService::new(owner.clone(), scope) {
            Ok(peer) => peer,
            Err(_) => {
                let _ = owner.close().await;
                return Err(unavailable("cloud node identity unavailable"));
            }
        };
        let facts = match publisher {
            Some((target, token)) => match Facts::start(
                owner.clone(),
                target,
                token,
                peer.identity().service_generation,
            )
            .await
            {
                Ok(facts) => Some(facts),
                Err(error) => {
                    let _ = owner.close().await;
                    return Err(error);
                }
            },
            None => None,
        };
        let router = peer.register(rpc::router(rpc::Handler::for_workspace(
            owner.clone(),
            false,
            "aster",
            config.workspace.clone(),
        )));
        let router = match &facts {
            Some(facts) => facts.register(router),
            None => router,
        };
        let service = rpc::configured_service(router);
        let stop = CancellationToken::new();
        let cancellation = stop.clone();
        let owned = owner.clone();
        let done = crate::Completion::spawn(
            stop.clone(),
            async move {
                let serving = async {
                    access
                        .serve(listener, service, cancellation.clone())
                        .await
                        .map_err(|_| unavailable("cloud listener failed"))
                };
                tokio::pin!(serving);
                let mut changes = owned.changes();
                let failure = async {
                    loop {
                        if let Err(error) = changes.borrow_and_update().clone() {
                            return error;
                        }
                        if changes.changed().await.is_err() {
                            return unavailable("cloud storage worker stopped");
                        }
                    }
                };
                let facts_failure = async {
                    match &facts {
                        Some(facts) => facts
                            .done
                            .wait()
                            .await
                            .and(Err(unavailable("execution facts stopped unexpectedly"))),
                        None => futures::future::pending().await,
                    }
                };
                let (business, served) = tokio::select! { biased;
                    result = &mut serving => (result, true),
                    error = failure => (Err(error), false),
                    error = facts_failure => (error, false),
                    _ = cancellation.cancelled() => (Ok(()), false),
                };
                // Close publisher admission and drain accepted facts before joining
                // streaming responses or closing their shared platform storage.
                cancellation.cancel();
                let mut cleanup = Ok(());
                if let Some(facts) = &facts {
                    cleanup = cleanup.and(facts.close().await);
                }
                if !served {
                    cleanup = cleanup.and(serving.await);
                }
                let closed = owned.close().await;
                weft_core::task::Outcome {
                    business,
                    cleanup: cleanup.and(closed),
                }
                .connect_result()
            },
            crate::task_lost,
        );
        Ok(Self {
            owner,
            address,
            stop,
            done,
        })
    }

    pub fn address(&self) -> SocketAddr {
        self.address
    }
    pub fn node_id(&self) -> String {
        self.owner.identity().into()
    }
    pub fn platform_client(&self) -> Client {
        Client::direct(self.owner.clone())
    }
    /// Observe the private Owner's body queues; a passive server can remain empty.
    pub fn body_sync_queue_observer(&self) -> weft_core::BodySyncQueueObserver {
        self.owner.body_sync_queue_observer()
    }
    pub async fn wait_stopped(&self) -> Result<()> {
        self.done.wait().await
    }
    pub async fn close(&self) -> Result<()> {
        self.stop.cancel();
        self.wait_stopped().await
    }
}
impl Drop for CloudServer {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}
