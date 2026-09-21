//! Owned execution/relay composition borrowing the identity-verified cloud route.
use crate::{Result, control::wait, unavailable};
use aster_client::execution::{command::MAX_PAGE, *};
use aster_runtime::execution::ExecutionHandle;
use futures::{StreamExt, stream::BoxStream};
use std::{sync::Arc, time::Duration};
use tokio::sync::watch;
use weft_core::{
    CancellationToken, ConnectError, ErrorCode,
    client::Client,
    peer::{RouteError, RouteLease, RouteSession},
    relay::{AcknowledgeRelay, MAX_RELAY_PAGE_ENTRIES, PullRelay},
};

const POLL_INTERVAL: Duration = Duration::from_secs(2);
const RECEIPT_PAGES_PER_TURN: usize = 4;

pub(crate) struct Outbound {
    stop: CancellationToken,
    pub failure: watch::Receiver<Option<ConnectError>>,
    done: watch::Receiver<Option<Result<()>>>,
}
impl Outbound {
    pub fn start(handle: ExecutionHandle, route: Arc<RouteSession>, token: String) -> Self {
        let stop = CancellationToken::new();
        let (failed, failure) = watch::channel(None);
        let (finished, done) = watch::channel(None);
        let cancellation = stop.clone();
        tokio::spawn(async move {
            let result = run(handle, route, token, cancellation, failed).await;
            finished.send_replace(Some(result));
        });
        Self {
            stop,
            failure,
            done,
        }
    }
    pub fn stop(&self) {
        self.stop.cancel();
    }
    /// Execution must be closing concurrently. Final facts wait for its real
    /// terminal observation, while the route and platform Owner are still alive.
    pub async fn close(&self) -> Result<()> {
        self.stop();
        wait(self.done.clone()).await
    }
    pub async fn failed(&self) -> ConnectError {
        let mut failure = self.failure.clone();
        loop {
            if let Some(error) = failure.borrow_and_update().clone() {
                return error;
            }
            if failure.changed().await.is_err() {
                return unavailable("execution outbound worker stopped");
            }
        }
    }
}
impl Drop for Outbound {
    fn drop(&mut self) {
        self.stop();
    }
}

struct Session {
    route_generation: u64,
    client: Client,
    facts: ExecutionFactsClient,
    lease: PublisherLease,
    guard: BoxStream<'static, Result<PublisherEvent>>,
    cursor: Option<ReceiptCursor>,
    relay_after: u64,
    last_observation: Option<(u64, bool, Option<ErrorCode>)>,
}
impl Session {
    async fn open(handle: &ExecutionHandle, route: RouteLease, token: &str) -> Result<Self> {
        let client = route.client();
        let facts = ExecutionFactsClient::connect(client.clone(), handle.target())?
            .with_publisher_token(token.into())?;
        let observation = handle.observation().await?;
        let mut guard = facts.publisher(observation.incarnation_revision, observation.generation);
        let event = guard
            .next()
            .await
            .ok_or_else(|| unavailable("cloud publisher guard ended"))??;
        let PublisherEvent::Lease(lease) = event else {
            return Err(ConnectError::data_loss(
                "cloud publisher did not establish a lease",
            ));
        };
        let cursor = lease.source_cursor.clone();
        Ok(Self {
            route_generation: route.generation,
            client,
            facts,
            lease,
            guard,
            cursor,
            relay_after: 0,
            last_observation: None,
        })
    }
    async fn renew(&mut self) -> Result<()> {
        self.cursor = self.facts.source_cursor(&self.lease).await?;
        Ok(())
    }
    async fn receipts(&mut self, handle: &ExecutionHandle, pages: usize) -> Result<bool> {
        for _ in 0..pages {
            let page = handle
                .receipt_changes(self.cursor.clone(), MAX_PAGE)
                .await?;
            let more = page.has_more;
            if !page.entries.is_empty() {
                self.cursor = self
                    .facts
                    .publish(&self.lease, self.cursor.clone(), page, vec![])
                    .await?;
            }
            if !more {
                return Ok(false);
            }
        }
        Ok(true)
    }
    async fn relay(&mut self, handle: &ExecutionHandle, stop: &CancellationToken) -> Result<bool> {
        let page = self
            .client
            .relay_pull(PullRelay {
                target: handle.target(),
                after: self.relay_after,
                limit: MAX_RELAY_PAGE_ENTRIES,
            })
            .await?;
        for delivery in page.entries {
            if stop.is_cancelled() {
                return Ok(false);
            }
            let identity = delivery.receipt.command.clone();
            let relay_revision = delivery.receipt.revision;
            let result = match handle.accept_delivery(delivery).await {
                Ok(result) => result,
                Err(error) if is_input_not_ready(&error) => continue,
                Err(error) => return Err(error),
            };
            // The cloud transaction commits the actual owner result first.
            // Neither receipt-page progress nor an ACK is execution success.
            self.cursor = self
                .facts
                .publish(
                    &self.lease,
                    self.cursor.clone(),
                    ReceiptChanges {
                        entries: vec![],
                        through: self.cursor.clone(),
                        has_more: false,
                    },
                    vec![OwnerDelivery {
                        identity: identity.clone(),
                        relay_revision,
                        result,
                    }],
                )
                .await?;
            self.client
                .relay_acknowledge(AcknowledgeRelay {
                    command: identity,
                    revision: relay_revision,
                })
                .await?;
        }
        // A Wait does not block later entries or later pages. A complete scan
        // restarts at zero to revisit the original, still-unacknowledged envelope.
        self.relay_after = if page.has_more { page.through } else { 0 };
        Ok(page.has_more)
    }
    async fn observation(&mut self, handle: &ExecutionHandle, force: bool) -> Result<()> {
        let state = handle.changes().borrow().clone();
        if !force && self.last_observation == Some(state_key(&state)) {
            return Ok(());
        }
        let observation = handle.observation().await?;
        let key = state_key(&observation.state);
        self.facts
            .publish_observation(&self.lease, observation)
            .await?;
        self.last_observation = Some(key);
        Ok(())
    }
    async fn step(&mut self, handle: &ExecutionHandle, stop: &CancellationToken) -> Result<bool> {
        let receipts = self.receipts(handle, RECEIPT_PAGES_PER_TURN).await?;
        if stop.is_cancelled() {
            return Ok(false);
        }
        let relay = self.relay(handle, stop).await?;
        self.observation(handle, false).await?;
        Ok(receipts || relay)
    }

    async fn drive(&mut self, handle: &ExecutionHandle, stop: &CancellationToken) -> Result<bool> {
        let facts = self.facts.clone();
        let lease = self.lease.clone();
        maintain(&facts, &lease, self.step(handle, stop)).await
    }
    async fn respond(
        &mut self,
        handle: &ExecutionHandle,
        stop: &CancellationToken,
        response: VolatileResponse,
    ) -> Result<()> {
        let facts = self.facts.clone();
        let lease = self.lease.clone();
        maintain(&facts, &lease, async {
            // Revalidate this exact lease before handing a buffered event to the
            // owner. The owner validates the original complete request token.
            self.renew().await?;
            if stop.is_cancelled() || handle.changes().borrow().closed {
                return Err(ConnectError::canceled(
                    "execution response admission stopped",
                ));
            }
            let result = handle.accept(response.envelope).await;
            if result.is_ok() {
                while self.receipts(handle, RECEIPT_PAGES_PER_TURN).await? {
                    self.renew().await?;
                }
            }
            self.facts
                .complete_response(&self.lease, response.delivery_id, result)
                .await
        })
        .await
    }
}
async fn maintain<T>(
    facts: &ExecutionFactsClient,
    lease: &PublisherLease,
    step: impl std::future::Future<Output = Result<T>>,
) -> Result<T> {
    let mut interval = tokio::time::interval(POLL_INTERVAL);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    interval.tick().await;
    tokio::pin!(step);
    let mut renewal_failure = None;
    loop {
        tokio::select! { biased;
            result = &mut step => return match renewal_failure {
                Some(error) => Err(error),
                None => result,
            },
            _ = interval.tick(), if renewal_failure.is_none() => {
                // A failed renewal must not drop an admitted owner operation.
                if let Err(error) = facts.source_cursor(lease).await {
                    renewal_failure = Some(error);
                }
            },
        }
    }
}
fn state_key(state: &ExecutionState) -> (u64, bool, Option<ErrorCode>) {
    (
        state.revision,
        state.closed,
        state.failure.as_ref().map(|error| error.code),
    )
}

async fn run(
    handle: ExecutionHandle,
    route: Arc<RouteSession>,
    token: String,
    stop: CancellationToken,
    failed: watch::Sender<Option<ConnectError>>,
) -> Result<()> {
    let mut changes = handle.changes();
    let mut routes = route.watch();
    let mut session: Option<Session> = None;
    let mut failure = None;
    loop {
        if stop.is_cancelled() || changes.borrow().closed {
            break;
        }
        if let Some(lease) = route.current() {
            if session
                .as_ref()
                .is_none_or(|session| session.route_generation != lease.generation)
            {
                session = None;
                match Session::open(&handle, lease.clone(), &token).await {
                    Ok(opened) => session = Some(opened),
                    Err(_) if stop.is_cancelled() || changes.borrow().closed => break,
                    Err(error) if transient(&error) => {
                        if let Err(error) = report(&route, lease.generation, &error) {
                            failure = Some(error);
                            break;
                        }
                    }
                    Err(error) => {
                        failure = Some(error);
                        break;
                    }
                }
            }
        } else {
            session = None;
        }
        if let Some(active) = &mut session {
            match active.renew().await {
                Ok(()) => {}
                Err(_) if stop.is_cancelled() || changes.borrow().closed => break,
                Err(error) if error.code == ErrorCode::FailedPrecondition => {
                    // Re-handshake can replace an expired guard. A rejected
                    // incarnation at the handshake itself remains terminal.
                    session = None;
                    continue;
                }
                Err(error) if transient(&error) => {
                    if let Err(error) = report(&route, active.route_generation, &error) {
                        failure = Some(error);
                        break;
                    }
                    session = None;
                }
                Err(error) => {
                    failure = Some(error);
                    break;
                }
            }
        }
        if let Some(active) = &mut session {
            match active.drive(&handle, &stop).await {
                Ok(true) => {
                    tokio::task::yield_now().await;
                    continue;
                }
                Ok(false) => {}
                Err(_) if stop.is_cancelled() || changes.borrow().closed => break,
                Err(error) if transient(&error) => {
                    if let Err(error) = report(&route, active.route_generation, &error) {
                        failure = Some(error);
                        break;
                    }
                    session = None;
                }
                Err(error) => {
                    failure = Some(error);
                    break;
                }
            }
        }
        let publisher_event = async {
            match &mut session {
                Some(active) => active.guard.next().await,
                None => futures::future::pending().await,
            }
        };
        tokio::select! { biased;
            _ = stop.cancelled() => break,
            event = publisher_event => {
                if let Some(Ok(PublisherEvent::Response(response))) = event {
                    let Some(active) = session.as_mut() else {
                        failure = Some(unavailable("cloud publisher ended"));
                        break;
                    };
                    match active.respond(&handle, &stop, *response).await {
                        Ok(()) => {},
                        Err(_) if stop.is_cancelled() || changes.borrow().closed => break,
                        Err(error) if error.code == ErrorCode::FailedPrecondition => session = None,
                        Err(error) if transient(&error) => {
                            if let Err(error) = report(&route, active.route_generation, &error) {
                                failure = Some(error);
                                break;
                            }
                            session = None;
                        },
                        Err(error) => { failure = Some(error); break; },
                    }
                } else {
                    session = None;
                }
            },
            result = changes.changed() => { if result.is_err() { failure = Some(unavailable("execution observation ended")); break; } },
            state = routes.next() => { if state.is_none() { failure = Some(unavailable("cloud route observation ended")); break; } },
            _ = tokio::time::sleep(POLL_INTERVAL) => {},
        }
    }
    if let Some(error) = &failure {
        failed.send_replace(Some(error.clone()));
    }
    // The host now closes native execution. No further relay admission occurs.
    while !changes.borrow().closed {
        if changes.changed().await.is_err() {
            failure.get_or_insert_with(|| unavailable("execution terminal state was lost"));
            break;
        }
    }
    let final_result = finalize(&handle, &route, &token, &mut session).await;
    failure.map_or(final_result, Err)
}
async fn finalize(
    handle: &ExecutionHandle,
    route: &RouteSession,
    token: &str,
    session: &mut Option<Session>,
) -> Result<()> {
    let lease = route
        .current()
        .ok_or_else(|| unavailable("final execution facts have no connected cloud route"))?;
    if session
        .as_ref()
        .is_none_or(|session| session.route_generation != lease.generation)
    {
        *session = Some(Session::open(handle, lease.clone(), token).await?);
    }
    let renewal = session
        .as_mut()
        .ok_or_else(|| unavailable("cloud publisher is unavailable"))?
        .renew()
        .await;
    if let Err(error) = renewal {
        if error.code != ErrorCode::FailedPrecondition {
            return Err(error);
        }
        // Native cleanup may outlive the guard. A fresh authenticated handshake
        // may replace this same incarnation, but cannot revive the old lease.
        *session = None;
        *session = Some(Session::open(handle, lease, token).await?);
        session
            .as_mut()
            .ok_or_else(|| unavailable("cloud publisher is unavailable"))?
            .renew()
            .await?;
    }
    let active = session
        .as_mut()
        .ok_or_else(|| unavailable("cloud publisher is unavailable"))?;
    // At most 100,000 owner identities exist; each bounded page advances a
    // durable cursor. Close awaits all final rows without collecting them.
    let receipts = async {
        while active.receipts(handle, RECEIPT_PAGES_PER_TURN).await? {
            active.renew().await?;
        }
        Ok(())
    }
    .await;
    // Even a receipt read/write error must not skip the real terminal observation.
    let observation = active.observation(handle, true).await;
    receipts.and(observation)
}
fn transient(error: &ConnectError) -> bool {
    matches!(
        error.code,
        ErrorCode::Unavailable | ErrorCode::DeadlineExceeded | ErrorCode::Canceled
    )
}
fn report(route: &RouteSession, generation: u64, error: &ConnectError) -> Result<()> {
    route
        .report_failure(
            generation,
            if error.code == ErrorCode::DeadlineExceeded {
                RouteError::Timeout
            } else {
                RouteError::Unavailable
            },
        )
        .map_err(|_| unavailable("cloud route failure could not be reported"))
}
