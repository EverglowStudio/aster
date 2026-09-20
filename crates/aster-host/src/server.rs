use crate::{Result, ServerConfig, control::wait, scope, unavailable};
use std::{net::SocketAddr, sync::Arc};
use tokio::{net::TcpListener, sync::watch};
use weft_core::{CancellationToken, client::Client, peer::PeerService, rpc, service::Owner};

/// A document/relay replica with its own PostgreSQL node identity and storage.
/// It has no source controller, local-file publisher, or execution adapter.
pub struct CloudServer {
    owner: Arc<Owner>,
    address: SocketAddr,
    stop: CancellationToken,
    done: watch::Receiver<Option<Result<()>>>,
}

impl CloudServer {
    pub async fn initialize(config: &ServerConfig) -> Result<()> {
        scope(&config.workspace)?;
        Owner::migrate(&config.database_url()?).await
    }

    pub async fn open(config: ServerConfig) -> Result<Self> {
        let scope = scope(&config.workspace)?;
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
        let service = rpc::configured_service(peer.register(rpc::router(rpc::Handler::Owner {
            owner: owner.clone(),
            allow_proxy: false,
        })));
        let stop = CancellationToken::new();
        let (finished, done) = watch::channel(None);
        let cancellation = stop.clone();
        let owned = owner.clone();
        tokio::spawn(async move {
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
            let result = tokio::select! { biased;
                result = &mut serving => result,
                error = failure => {
                    cancellation.cancel(); let _ = serving.await; Err(error)
                },
                _ = cancellation.cancelled() => serving.await,
            };
            let closed = owned.close().await;
            finished.send_replace(Some(result.and(closed)));
        });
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
    pub async fn wait_stopped(&self) -> Result<()> {
        wait(self.done.clone()).await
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
