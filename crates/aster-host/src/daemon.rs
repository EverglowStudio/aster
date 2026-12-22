use crate::{
    DaemonConfig, Result, control::Control, registration::Registrations, scope, unavailable,
};
use aster_core::publisher::{Publisher, PublisherQueueObserver};
use aster_runtime::{execution::ExecutionOwner, execution_service::ExecutionService};
use futures::StreamExt;
use std::{net::SocketAddr, path::PathBuf, sync::Arc};
use tokio::{net::TcpListener, sync::oneshot, task::JoinSet};
use weft_core::{
    CancellationToken, ConnectError,
    client::Client,
    peer::{PeerService, RouteConfig, RoutePhase, RouteSession},
    relay::{MAX_RELAY_PAGE_ENTRIES, PullRelay, RelayPage, RelayTarget},
    rpc,
    service::Owner,
};

#[cfg(all(test, target_os = "macos"))]
mod tests;

#[derive(Clone, Debug)]
pub struct DaemonAddress {
    pub socket: PathBuf,
    pub lan: Option<SocketAddr>,
    pub node_id: String,
    /// The macOS daemon advertises these bytes and the bound LAN port before
    /// open succeeds. They carry exactly this listener's PeerService incarnation.
    pub bonjour_txt: Option<Vec<u8>>,
}

pub struct Daemon {
    owner: Arc<Owner>,
    workspace: String,
    route: Option<Arc<RouteSession>>,
    address: DaemonAddress,
    stop: CancellationToken,
    done: crate::Completion,
    publisher_queue: PublisherQueueObserver,
}

impl Daemon {
    /// Explicitly initialize the current layout; the platform rejects old schemas.
    /// No network listener starts and no source is selected by initialization.
    pub async fn initialize(config: &DaemonConfig) -> Result<()> {
        scope(&config.workspace)?;
        let lease = weft_host::DatabaseLease::acquire(
            &config.database,
            &config.socket,
            true,
            ".aster.lock",
            weft_host::ParentAccess::Private,
        )
        .map_err(lease_error)?;
        let url = lease.database_url().map_err(lease_error)?;
        Owner::migrate(&url).await?;
        let owner = Owner::open_with_route(&url, &reserved_route(config)?).await?;
        let initialized = async {
            Registrations::open(owner.clone(), config.workspace.clone()).await?;
            let mut publisher = Publisher::open(owner.clone(), config.workspace.clone()).await?;
            publisher.close().await
        }
        .await;
        let closed = owner.close().await;
        initialized.and(closed)
    }

    pub async fn open(config: DaemonConfig) -> Result<Self> {
        // Startup can already own a version probe or initializing app-server.
        // Its lifetime must not be borrowed from the caller's observation.
        let (send, receive) = oneshot::channel();
        tokio::spawn(async move {
            let result = Self::open_inner(
                config,
                #[cfg(target_os = "macos")]
                crate::bonjour::Bonjour::start,
            )
            .await;
            if let Err(Ok(daemon)) = send.send(result) {
                let _ = daemon.close().await;
            }
        });
        receive
            .await
            .map_err(|_| unavailable("daemon startup worker stopped"))?
    }

    async fn open_inner(
        config: DaemonConfig,
        #[cfg(target_os = "macos")] start_bonjour: impl FnOnce(
            u16,
            Vec<u8>,
        )
            -> Result<crate::bonjour::Bonjour>,
    ) -> Result<Self> {
        let execution_options = config.execution.as_ref().map(|c| c.options()).transpose()?;
        let publisher_token = match (&execution_options, &config.cloud) {
            (Some(_), Some(cloud)) => {
                let path = cloud.publisher_token_file.as_ref().ok_or_else(|| {
                    crate::invalid("cloud execution requires publisher_token_file")
                })?;
                let token = crate::config::token(path)?;
                aster_client::execution::facts::validate_publisher_token(&token)?;
                Some(token)
            }
            _ => None,
        };
        let peer_scope = scope(&config.workspace)?;
        let cloud_record = config
            .cloud
            .as_ref()
            .map(|c| c.record(peer_scope.clone()))
            .transpose()?;
        let route_config = reserved_route(&config)?;
        let lan = match &config.lan {
            Some(endpoint) => {
                let access = endpoint.prepare(false)?;
                let listener = TcpListener::bind(endpoint.listen)
                    .await
                    .map_err(|_| unavailable("could not bind daemon LAN listener"))?;
                let address = listener
                    .local_addr()
                    .map_err(|_| unavailable("LAN address unavailable"))?;
                Some((listener, access, address))
            }
            None => None,
        };
        let mut lease = weft_host::DatabaseLease::acquire(
            &config.database,
            &config.socket,
            false,
            ".aster.lock",
            weft_host::ParentAccess::Private,
        )
        .map_err(lease_error)?;
        let unix = lease.bind().map_err(lease_error)?;
        // Reserve the cloud pairing even when disabled in this launch; removing
        // cloud configuration must not resurrect a previously saved sync loop.
        let owner =
            Owner::open_with_route(&lease.database_url().map_err(lease_error)?, &route_config)
                .await?;
        let route = match cloud_record {
            Some(record) => {
                let result = async {
                    owner
                        .storage_write(move |store| {
                            Box::pin(async move {
                                store
                                    .pairing_save(record)
                                    .await
                                    .map_err(|_| unavailable("cloud pairing persistence failed"))
                            })
                        })
                        .await?;
                    RouteSession::open_with_item_sync(&owner, route_config)
                        .await
                        .map(Arc::new)
                        .map_err(|_| {
                            ConnectError::failed_precondition("cloud route could not be opened")
                        })
                }
                .await;
                match result {
                    Ok(route) => Some(route),
                    Err(error) => {
                        let _ = owner.close().await;
                        return Err(error);
                    }
                }
            }
            None => None,
        };
        let control = match Control::start(owner.clone(), config.workspace.clone()).await {
            Ok(control) => control,
            Err(error) => {
                if let Some(route) = &route {
                    let _ = route.close().await;
                }
                let _ = owner.close().await;
                return Err(error);
            }
        };
        let peer = match PeerService::new(owner.clone(), peer_scope) {
            Ok(peer) => peer,
            Err(_) => {
                let _ = control.close().await;
                if let Some(route) = &route {
                    let _ = route.close().await;
                }
                let _ = owner.close().await;
                return Err(ConnectError::failed_precondition(
                    "daemon node identity is invalid",
                ));
            }
        };
        let address = DaemonAddress {
            socket: lease.socket.clone(),
            lan: lan.as_ref().map(|(_, _, address)| *address),
            node_id: owner.identity().into(),
            bonjour_txt: lan.as_ref().map(|_| peer.bonjour_txt()),
        };
        let execution = match execution_options {
            Some(options) => {
                match ExecutionOwner::open(owner.clone(), config.workspace.clone(), options).await {
                    Ok(execution) => Some(execution),
                    Err(error) => {
                        // Adapter startup owns and awaits failed-process cleanup.
                        let _ = control.close().await;
                        if let Some(route) = &route {
                            let _ = route.close().await;
                        }
                        let _ = owner.close().await;
                        return Err(crate::execution::startup(error));
                    }
                }
            }
            None => None,
        };
        let commands = match &execution {
            Some(execution) => {
                let opened = async {
                    let runtime = aster_ui::CommandRuntime::open_direct(
                        owner.clone(),
                        Arc::new(execution.handle()),
                    )
                    .await
                    .map_err(crate::durable::error)?;
                    match crate::durable::DurableService::new(runtime.clone()) {
                        Ok(service) => Ok((runtime, service)),
                        Err(error) => {
                            let _ = runtime.close().await;
                            Err(error)
                        }
                    }
                }
                .await;
                match opened {
                    Ok(commands) => Some(commands),
                    Err(error) => {
                        let _ = execution.close().await;
                        let _ = control.close().await;
                        if let Some(route) = &route {
                            let _ = route.close().await;
                        }
                        let _ = owner.close().await;
                        return Err(error);
                    }
                }
            }
            None => None,
        };
        let execution_service = execution
            .as_ref()
            .map(|execution| ExecutionService::new(execution.handle()));
        #[cfg(target_os = "macos")]
        let mut bonjour = match (&address.lan, &address.bonjour_txt) {
            (Some(lan), Some(txt)) => match start_bonjour(lan.port(), txt.clone()) {
                Ok(publisher) => Some(publisher),
                Err(error) => {
                    if let Some((runtime, _)) = &commands {
                        let _ = runtime.close().await;
                    }
                    if let Some(execution) = &execution {
                        let _ = execution.close().await;
                    }
                    let _ = control.close().await;
                    if let Some(route) = &route {
                        let _ = route.close().await;
                    }
                    let _ = owner.close().await;
                    return Err(error);
                }
            },
            _ => None,
        };
        #[cfg(target_os = "macos")]
        let announcement = bonjour.as_ref().map(|publisher| publisher.ready.clone());
        let outbound =
            match (&execution, &route, publisher_token) {
                (Some(execution), Some(route), Some(token)) => Some(
                    crate::outbound::Outbound::start(execution.handle(), route.clone(), token),
                ),
                _ => None,
            };
        // A stop request must not cancel listeners until Bonjour has been
        // withdrawn and its owner joined. The supervisor owns both lifetimes.
        let stop = CancellationToken::new();
        let listener_stop = CancellationToken::new();
        let mut listeners = JoinSet::new();
        let local = rpc::router(rpc::Handler::for_workspace(
            owner.clone(),
            false,
            "aster",
            config.workspace.clone(),
        ));
        let local = control.register(local);
        // The private preparation API is deliberately absent from the LAN router.
        let local = match &commands {
            Some((_, service)) => service.clone().register(local),
            None => local,
        };
        let local = match &execution_service {
            Some(execution) => execution.clone().register(local),
            None => local,
        };
        let service = rpc::configured_service(local);
        let cancelled = listener_stop.clone();
        listeners.spawn(async move {
            weft_core::server::serve_unix_service(unix, service, cancelled)
                .await
                .map_err(|_| unavailable("daemon IPC listener failed"))
        });
        if let Some((listener, access, _)) = lan {
            let router = peer.register(rpc::router(rpc::Handler::for_workspace(
                owner.clone(),
                false,
                "aster",
                config.workspace.clone(),
            )));
            let router = match execution_service {
                Some(execution) => execution.register(router),
                None => router,
            };
            let cancelled = listener_stop.clone();
            listeners.spawn(async move {
                access
                    .serve(listener, rpc::configured_service(router), cancelled)
                    .await
                    .map_err(|_| unavailable("daemon LAN listener failed"))
            });
        }
        let cancellation = stop.clone();
        let owned = owner.clone();
        let sync = route.clone();
        let publisher_queue = control.publisher_queue_observer();
        let done = crate::Completion::spawn(
            stop.clone(),
            async move {
                let mut changes = owned.changes();
                let failure = async {
                    loop {
                        if let Err(error) = changes.borrow_and_update().clone() {
                            return error;
                        }
                        if changes.changed().await.is_err() {
                            return unavailable("daemon storage worker stopped");
                        }
                    }
                };
                let cloud_failure = async {
                    let Some(route) = &sync else {
                        return futures::future::pending::<ConnectError>().await;
                    };
                    let mut states = route.watch();
                    while let Some(state) = states.next().await {
                        if matches!(state.phase, RoutePhase::Failed | RoutePhase::Closed) {
                            return unavailable("cloud route worker stopped");
                        }
                    }
                    unavailable("cloud route state stream stopped")
                };
                let publication_failure = async {
                    #[cfg(target_os = "macos")]
                    if let Some(publisher) = &bonjour {
                        return match publisher.done.wait().await {
                            Err(error) => error,
                            Ok(()) => unavailable("Bonjour publisher stopped unexpectedly"),
                        };
                    }
                    futures::future::pending::<ConnectError>().await
                };
                let execution_failure = async {
                    let Some(execution) = &execution else {
                        return futures::future::pending::<ConnectError>().await;
                    };
                    // The worker handles individual thread refusals. Once the
                    // owner exits, every mounted execution endpoint is unusable.
                    match execution
                        .wait_closed()
                        .await
                        .and_then(crate::execution::closed)
                    {
                        Err(error) => error,
                        Ok(()) => unavailable("execution owner stopped unexpectedly"),
                    }
                };
                let commands_failure = async {
                    match &commands {
                        Some((runtime, _)) => match runtime.wait().await {
                            Err(error) => crate::durable::error(error),
                            Ok(()) => unavailable("command runtime stopped unexpectedly"),
                        },
                        None => futures::future::pending().await,
                    }
                };
                let outbound_failure = async {
                    match &outbound {
                        Some(outbound) => outbound.failed().await,
                        None => futures::future::pending().await,
                    }
                };
                let business = tokio::select! { biased;
                    _ = cancellation.cancelled() => Ok(()),
                    result = control.done.wait() => result.and(Err(unavailable("publisher stopped unexpectedly"))),
                    error = failure => Err(error),
                    error = cloud_failure => Err(error),
                    error = publication_failure => Err(error),
                    error = execution_failure => Err(error),
                    error = commands_failure => Err(error),
                    error = outbound_failure => Err(error),
                    result = listeners.join_next() => listener_result(result),
                };
                let mut cleanup = Ok(());
                control.stop();
                if let Some(outbound) = &outbound {
                    outbound.stop();
                }
                // Drain durable admission/preparation while its direct execution
                // handle and Owner are still alive. This also terminates Unix watches.
                if let Some((runtime, _)) = &commands {
                    cleanup = cleanup.and(runtime.close().await.map_err(crate::durable::error));
                }
                // Stop execution admission and own its drain before awaiting Bonjour
                // or listeners. Execution Watch must finish before listener join;
                // the shared Owner and route remain alive throughout this cleanup.
                let execution_close = execution.map(|execution| {
                    tokio::spawn(async move {
                        execution.close().await.and_then(crate::execution::closed)
                    })
                });
                #[cfg(target_os = "macos")]
                if let Some(publisher) = &mut bonjour {
                    let closed = publisher.close().await;
                    cleanup = cleanup.and(closed);
                }
                listener_stop.cancel();
                while let Some(joined) = listeners.join_next().await {
                    let next = listener_result(Some(joined));
                    cleanup = cleanup.and(next);
                }
                if let Some(execution_close) = execution_close {
                    let closed = execution_close
                        .await
                        .map_err(|_| unavailable("execution cleanup worker stopped"))
                        .and_then(|result| result);
                    cleanup = cleanup.and(closed);
                }
                if let Some(outbound) = &outbound {
                    // Native reap/recover is complete. The still-live route carries
                    // real final facts, then the guard and borrowed client are dropped.
                    cleanup = cleanup.and(outbound.close().await);
                }
                let closed = control.close().await;
                cleanup = cleanup.and(closed);
                if let Some(route) = sync {
                    let closed = route
                        .close()
                        .await
                        .map_err(|_| unavailable("cloud route did not drain"));
                    cleanup = cleanup.and(closed);
                }
                let closed = owned.close().await;
                cleanup = cleanup.and(closed);
                drop(lease);
                weft_core::task::Outcome { business, cleanup }.connect_result()
            },
            crate::task_lost,
        );
        let daemon = Self {
            owner,
            workspace: config.workspace,
            route,
            address,
            stop,
            done,
            publisher_queue,
        };
        #[cfg(target_os = "macos")]
        if let Some(announcement) = announcement
            && let Err(error) = announcement.wait().await
        {
            // Cleanup was transferred before waiting for the real Add callback.
            // Dropping this open future also drops daemon and requests shutdown.
            let closed = daemon.close().await;
            return Err(closed.err().unwrap_or(error));
        }
        Ok(daemon)
    }

    pub fn address(&self) -> DaemonAddress {
        self.address.clone()
    }
    pub fn platform_client(&self) -> Client {
        Client::direct(self.owner.clone())
    }
    /// Observe the private Owner's body queues without retaining the host or tasks.
    pub fn body_sync_queue_observer(&self) -> weft_core::BodySyncQueueObserver {
        self.owner.body_sync_queue_observer()
    }
    /// Returns the existing Control worker's Publisher queue observer. This is
    /// local observation only; retaining it does not retain the daemon or Owner.
    pub fn publisher_queue_observer(&self) -> PublisherQueueObserver {
        self.publisher_queue.clone()
    }
    pub fn cloud_states(
        &self,
    ) -> Option<futures::stream::BoxStream<'static, weft_core::peer::RouteStatus>> {
        self.route.as_ref().map(|route| route.watch())
    }

    /// Pull one bounded page over the currently identity-verified cloud lease.
    /// This does not deliver to the execution owner or ACK a page. The later
    /// relay composition must durably accept each revision before acknowledging.
    pub async fn pull_relay_page(&self, after: u64) -> Result<RelayPage> {
        let route = self
            .route
            .as_ref()
            .ok_or_else(|| ConnectError::failed_precondition("cloud relay is not configured"))?;
        let lease = route
            .current()
            .ok_or_else(|| unavailable("cloud relay is not connected"))?;
        lease
            .client()
            .relay_pull(PullRelay {
                target: RelayTarget {
                    app_id: "aster".into(),
                    workspace_id: self.workspace.clone(),
                    node_id: self.owner.identity().into(),
                },
                after,
                limit: MAX_RELAY_PAGE_ENTRIES,
            })
            .await
    }
    pub async fn wait_stopped(&self) -> Result<()> {
        self.done.wait().await
    }
    pub async fn close(&self) -> Result<()> {
        self.stop.cancel();
        self.wait_stopped().await
    }
}
impl Drop for Daemon {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

fn lease_error(error: std::io::Error) -> ConnectError {
    use std::io::ErrorKind;
    let result = match error.kind() {
        ErrorKind::AddrInUse => ConnectError::already_exists("database or socket already owned"),
        ErrorKind::NotFound => {
            ConnectError::failed_precondition("initialize the daemon database before serving")
        }
        ErrorKind::InvalidInput => {
            ConnectError::invalid_argument("invalid database or socket path")
        }
        _ => unavailable("host lease unavailable"),
    };
    result.with_source(error)
}

fn reserved_route(config: &DaemonConfig) -> Result<RouteConfig> {
    let scope = scope(&config.workspace)?;
    match &config.cloud {
        Some(cloud) => cloud.route(scope),
        None => Ok(RouteConfig {
            scope,
            target_node_id: "disabled".into(),
            lan_pairing_id: "aster-cloud".into(),
            cloud: None,
            cached_lan_origins: Vec::new(),
        }),
    }
}
pub(crate) fn listener_result(
    value: Option<std::result::Result<Result<()>, tokio::task::JoinError>>,
) -> Result<()> {
    match value {
        Some(Ok(result)) => result,
        _ => Err(unavailable("host listener worker stopped")),
    }
}
