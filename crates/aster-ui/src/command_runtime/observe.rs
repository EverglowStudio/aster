use super::*;
use aster_client::execution::{
    command::{MAX_PAGE, Withdrawal},
    facts::{ExecutionFactsClient, OwnerFact},
};
use futures::{StreamExt, stream::BoxStream};
use weft_core::CancellationToken;

pub(super) fn subscribe(
    inner: Arc<worker::Inner>,
    stop: CancellationToken,
) -> BoxStream<'static, Result<RuntimeSnapshot>> {
    let permit = inner.observers.clone().try_acquire_owned();
    Box::pin(async_stream::try_stream! {
        let _permit = permit.map_err(|_| UiError::new("ResourceExhausted", "command observers are full"))?;
        let mut state = inner.state.subscribe();
        loop {
            state.borrow_and_update();
            let mut value = inner.snapshot();
            if stop.is_cancelled() { value.closed = true; value.live = None; }
            let closed = value.closed;
            yield value;
            if closed { break; }
            let result = tokio::select! {
                _ = stop.cancelled() => Ok(()),
                result = state.changed() => result.map_err(|_| UiError::new("Internal", "command observation ended")),
            };
            result?;
        }
    })
}

pub(super) async fn routes(inner: Arc<worker::Inner>) -> Result<()> {
    let connection::Connection::Routed(route) = &inner.connection else {
        tokio::select! {
            _ = inner.stop.cancelled() => return Ok(()),
            _ = inner.owner_stop.cancelled() => return Err(UiError::closed()),
        }
    };
    let mut changes = route.watch();
    loop {
        let client_stop = route
            .current()
            .map(|lease| lease.client().lifetime())
            .unwrap_or_default();
        let status = tokio::select! {
            _ = inner.stop.cancelled() => return Ok(()),
            _ = inner.owner_stop.cancelled() => return Err(UiError::closed()),
            status = changes.next() => status,
            _ = client_stop.cancelled() => {
                invalidate(&inner);
                // Do not spin on a retired client before RouteSession publishes
                // its next transition. Its original credentials remain owned there.
                tokio::select! {
                    _ = inner.stop.cancelled() => return Ok(()),
                    _ = inner.owner_stop.cancelled() => return Err(UiError::closed()),
                    status = changes.next() => status,
                }
            }
        };
        let Some(status) = status else {
            invalidate(&inner);
            return Ok(());
        };
        let current = route.current();
        let retired = current.as_ref().is_none_or(|lease| {
            inner
                .state
                .borrow()
                .live
                .as_ref()
                .is_some_and(|live| live.route_generation != lease.generation)
        });
        if retired {
            inner.responses.lock().unwrap().clear();
        }
        inner.state.send_modify(|state| {
            if retired {
                state.live = None;
            }
            if state
                .route
                .as_ref()
                .is_none_or(|old| old.generation != status.generation)
            {
                state.observation_error = None;
            }
            state.route = Some(status);
            state.sequence = state.sequence.saturating_add(1);
        });
        inner.wake.notify_one();
    }
}

fn invalidate(inner: &worker::Inner) {
    inner.responses.lock().unwrap().clear();
    inner.state.send_modify(|state| {
        state.live = None;
        state.sequence = state.sequence.saturating_add(1);
    });
    inner.wake.notify_one();
}

pub(super) async fn run(inner: Arc<worker::Inner>) -> Result<()> {
    let mut routes = inner.connection.changes();
    loop {
        if inner.stop.is_cancelled() {
            return Ok(());
        }
        if let Some(lease) = inner.connection.current() {
            if lease.cloud().is_some() {
                cloud(&inner, &lease).await?;
            } else {
                execution(&inner, &lease).await?;
            }
        }
        tokio::select! {
            _ = inner.stop.cancelled() => return Ok(()),
            _ = weft_core::sleep(worker::POLL_INTERVAL) => {},
            _ = routes.next() => {
                // A terminal route can remain absent while local queuing stays
                // available. Recreate no connection and do not busy-loop EOF.
                if inner.connection.current().is_none() {
                    tokio::select! {
                        _ = inner.stop.cancelled() => return Ok(()),
                        _ = weft_core::sleep(worker::POLL_INTERVAL) => {},
                    }
                }
            }
        }
    }
}

async fn execution(inner: &worker::Inner, lease: &connection::Lease) -> Result<()> {
    let execution = lease.execution(&inner.target)?;
    let mut signals = execution.changes();
    let mut routes = inner.connection.changes();
    let mut cursor = None;
    loop {
        if !inner.current(lease) {
            return Ok(());
        }
        let observation = match execution.observation().await {
            Ok(value) => value,
            Err(error) => {
                inner.observation_error(lease, error.into());
                return Ok(());
            }
        };
        live(inner, lease, Some(observation));
        let page = match execution.receipt_changes(cursor.clone(), MAX_PAGE).await {
            Ok(value) => value,
            Err(error) => {
                inner.observation_error(lease, error.into());
                return Ok(());
            }
        };
        if !inner.current(lease) {
            return Ok(());
        }
        for receipt in page.entries {
            record_fact(
                inner,
                OwnerFact {
                    receipt,
                    withdrawal: None,
                },
            )
            .await?;
        }
        cursor = page.through;
        if page.has_more {
            continue;
        }
        tokio::select! {
            _ = inner.stop.cancelled() => return Ok(()),
            _ = routes.next() => {},
            _ = weft_core::sleep(worker::POLL_INTERVAL) => {},
            signal = signals.next() => match signal {
                Some(Ok(_)) => {},
                Some(Err(error)) => { inner.observation_error(lease, error.into()); return Ok(()); },
                None => { ended(inner, lease); return Ok(()); }
            }
        }
    }
}

async fn cloud(inner: &worker::Inner, lease: &connection::Lease) -> Result<()> {
    let facts = ExecutionFactsClient::connect(
        lease.cloud().expect("cloud connection").client(),
        inner.target.clone(),
    )?;
    let mut signals = facts.watch();
    let mut routes = inner.connection.changes();
    let mut cursor = 0;
    loop {
        if !inner.current(lease) {
            return Ok(());
        }
        let snapshot = match facts.snapshot().await {
            Ok(value) => value,
            Err(error) => {
                inner.observation_error(lease, error.into());
                return Ok(());
            }
        };
        live(inner, lease, snapshot.live);
        let previous = cursor;
        let page = match facts.facts_changes(cursor, MAX_PAGE).await {
            Ok(value) => value,
            Err(error) => {
                inner.observation_error(lease, error.into());
                return Ok(());
            }
        };
        if !inner.current(lease) {
            return Ok(());
        }
        for change in page.entries {
            record_fact(inner, change.fact).await?;
            // Both withdrawal's original receipt and latest receipt committed.
            cursor = change.revision;
        }
        if page.through < cursor || (page.has_more && page.through <= previous) {
            return Err(UiError::new(
                "Internal",
                "owner facts cursor did not advance",
            ));
        }
        cursor = page.through;
        if page.has_more {
            continue;
        }
        tokio::select! {
            _ = inner.stop.cancelled() => return Ok(()),
            _ = routes.next() => {},
            _ = weft_core::sleep(worker::POLL_INTERVAL) => {},
            signal = signals.next() => match signal {
                Some(Ok(_)) => {},
                Some(Err(error)) => { inner.observation_error(lease, error.into()); return Ok(()); },
                None => { ended(inner, lease); return Ok(()); }
            }
        }
    }
}

fn ended(inner: &worker::Inner, lease: &connection::Lease) {
    inner.observation_error(
        lease,
        UiError::new("Unavailable", "execution observation ended"),
    );
}

fn live(
    inner: &worker::Inner,
    lease: &connection::Lease,
    observation: Option<ExecutionObservation>,
) {
    if !inner.current(lease) {
        return;
    }
    let live = observation
        .filter(|value| !value.state.closed && value.state.failure.is_none())
        .map(|observation| RuntimeLive {
            route_generation: lease.generation(),
            observation,
        });
    inner.responses.lock().unwrap().retain(|_, response| {
        live.as_ref().is_some_and(|live| {
            response.generation == live.route_generation
                && prepare::response_is_live(live, &response.envelope)
        })
    });
    inner.state.send_modify(|state| {
        state.live = live;
        state.observation_error = None;
        state.sequence = state.sequence.saturating_add(1);
    });
}

/// A cloud fact can carry an older withdrawal decision and a newer owner
/// receipt. Record each with its own original receipt; never rewrite either.
pub(super) async fn record_fact(inner: &worker::Inner, fact: OwnerFact) -> Result<()> {
    let Some(before) = inner.store.query(&fact.receipt.command_id).await? else {
        return Ok(());
    };
    if before.target != inner.target {
        return Ok(());
    }
    let Some(identity) = before.identity() else {
        return Ok(());
    };
    if let Some(withdrawal) = fact.withdrawal {
        let original = match &withdrawal {
            Withdrawal::Withdrawn(v) | Withdrawal::TooLate(v) => v.clone(),
        };
        inner
            .store
            .record_owner(identity.clone(), original, Some(withdrawal))
            .await
            .map_err(UiError::write)?;
    }
    let after = inner
        .store
        .record_owner(identity, fact.receipt, None)
        .await
        .map_err(UiError::write)?;
    inner.discard_response(&after.command_id);
    if before.revision != after.revision {
        inner.changed();
    }
    Ok(())
}
