use super::*;
use aster_client::execution::{
    EXECUTION_CALL_TIMEOUT, ExecutionClient,
    command::Withdrawal,
    facts::{ExecutionFactsClient, OwnerFact},
};
use weft_core::{
    ConnectError, ErrorCode,
    peer::{RouteKind, RouteLease},
    relay::{RelayCommand, RelayReceipt},
};

/// Only commands with positive evidence of no previous acceptance may send.
/// A missing query result does not turn Uncertain into Pending.
fn may_send(entry: &OutboxEntry) -> bool {
    !entry.withdraw_requested
        && entry.owner.is_none()
        && entry.relay.is_none()
        && matches!(
            entry.delivery,
            DeliveryState::Pending | DeliveryState::InputNotReady
        )
}

pub(super) async fn drive(inner: &worker::Inner, lease: &RouteLease, id: &str) -> Result<()> {
    if !inner.current(lease) {
        return Ok(());
    }
    let Some(entry) = inner.store.query(id).await? else {
        return Ok(());
    };
    let Some(identity) = entry.identity() else {
        return Ok(());
    };
    if identity.target != inner.target {
        return Err(UiError::new(
            "PermissionDenied",
            "outgoing execution target mismatch",
        ));
    }
    match lease.kind {
        RouteKind::Lan => {
            let execution = ExecutionClient::connect(
                lease.client(),
                inner.target.workspace_id.clone(),
                inner.target.node_id.clone(),
            )?;
            match execution.query(id.to_owned()).await {
                Ok(Some(receipt)) => {
                    observe::record_fact(
                        inner,
                        OwnerFact {
                            receipt,
                            withdrawal: None,
                        },
                    )
                    .await?;
                }
                Ok(None) => {}
                Err(error) => {
                    inner.observation_error(lease, error.into());
                    return Ok(());
                }
            }
            let entry = current_entry(inner, &identity).await?;
            if !inner.current(lease) {
                return Ok(());
            }
            if entry.withdraw_requested {
                if entry.withdrawal.is_none() {
                    match execution.withdraw(identity.clone()).await {
                        Ok(withdrawal) => {
                            let receipt = match &withdrawal {
                                Withdrawal::Withdrawn(v) | Withdrawal::TooLate(v) => v.clone(),
                            };
                            observe::record_fact(
                                inner,
                                OwnerFact {
                                    receipt,
                                    withdrawal: Some(withdrawal),
                                },
                            )
                            .await?;
                        }
                        Err(error) => {
                            attempt_error(inner, identity, error).await?;
                        }
                    }
                }
                return Ok(());
            }
            let Some(payload) = ready(inner, lease, &entry).await? else {
                return Ok(());
            };
            match execution.accept((*payload.envelope).clone()).await {
                Ok(receipt) => {
                    observe::record_fact(
                        inner,
                        OwnerFact {
                            receipt,
                            withdrawal: None,
                        },
                    )
                    .await?;
                }
                Err(error) => {
                    attempt_error(inner, identity, error).await?;
                }
            }
        }
        RouteKind::Cloud => {
            let client = lease.client();
            let facts = ExecutionFactsClient::connect(client.clone(), inner.target.clone())?;
            match facts.query(id.to_owned()).await {
                Ok(Some(fact)) => {
                    observe::record_fact(inner, fact).await?;
                }
                Ok(None) => {}
                Err(error) => {
                    inner.observation_error(lease, error.into());
                    return Ok(());
                }
            }
            if !inner.current(lease) {
                return Ok(());
            }
            // A lost submit reply may still have a real relay receipt. Querying
            // it is read-only; neither its absence nor its ACK is an owner fact.
            match weft_core::timeout(EXECUTION_CALL_TIMEOUT, client.relay_query(identity.clone()))
                .await
            {
                Ok(Ok(receipt)) => record_relay(inner, receipt).await?,
                Ok(Err(error)) if error.code == ErrorCode::NotFound => {}
                Ok(Err(error)) | Err(error) => {
                    inner.observation_error(lease, error.into());
                    return Ok(());
                }
            }
            let entry = current_entry(inner, &identity).await?;
            if !inner.current(lease) {
                return Ok(());
            }
            if entry.withdraw_requested {
                if entry.withdrawal.is_none() && !entry.relay.as_ref().is_some_and(|v| v.withdrawn)
                {
                    match weft_core::timeout(
                        EXECUTION_CALL_TIMEOUT,
                        client.relay_withdraw(identity.clone()),
                    )
                    .await
                    {
                        Ok(Ok(receipt)) => record_relay(inner, receipt).await?,
                        Ok(Err(error)) | Err(error) => {
                            attempt_error(inner, identity, error).await?;
                        }
                    }
                }
                return Ok(());
            }
            let Some(payload) = ready(inner, lease, &entry).await? else {
                return Ok(());
            };
            if !payload.envelope.payload.command.retain_payload() {
                // The original live response crosses only the active publisher's
                // memory channel. A relay envelope would persist its payload.
                match facts.respond((*payload.envelope).clone()).await {
                    Ok(receipt) => {
                        observe::record_fact(
                            inner,
                            OwnerFact {
                                receipt,
                                withdrawal: None,
                            },
                        )
                        .await?;
                    }
                    Err(error) => {
                        attempt_error(inner, identity, error).await?;
                    }
                }
                return Ok(());
            }
            let envelope = payload.envelope.to_relay()?;
            match weft_core::timeout(EXECUTION_CALL_TIMEOUT, client.relay_submit(envelope)).await {
                Ok(Ok(receipt)) => record_relay(inner, receipt).await?,
                Ok(Err(error)) | Err(error) => {
                    attempt_error(inner, identity, error).await?;
                }
            }
        }
    }
    Ok(())
}

async fn current_entry(inner: &worker::Inner, identity: &RelayCommand) -> Result<OutboxEntry> {
    let entry = inner
        .store
        .query(&identity.command_id)
        .await?
        .ok_or_else(|| UiError::new("NotFound", "outgoing command not found"))?;
    if entry.identity().as_ref() != Some(identity) {
        return Err(UiError::new("Conflict", "outgoing identity changed"));
    }
    Ok(entry)
}

async fn ready(
    inner: &worker::Inner,
    lease: &RouteLease,
    entry: &OutboxEntry,
) -> Result<Option<prepare::Payload>> {
    if !may_send(entry) {
        inner.discard_response(&entry.command_id);
        return Ok(None);
    }
    let Some(payload) = prepare::envelope(inner, lease, entry).await? else {
        return Ok(None);
    };
    if payload.envelope.identity.target != inner.target
        || entry.identity().as_ref() != Some(&payload.envelope.identity)
    {
        return Err(UiError::new(
            "Conflict",
            "outgoing envelope identity changed",
        ));
    }
    if !inner.current(lease)
        || (!payload.envelope.payload.command.retain_payload()
            && !inner
                .snapshot()
                .live
                .as_ref()
                .is_some_and(|live| prepare::response_is_live(live, &payload.envelope)))
    {
        return Ok(None);
    }
    match inner
        .store
        .mark_attempt(payload.envelope.identity.clone())
        .await
    {
        Ok(_) => inner.changed(),
        Err(error) => {
            let latest = current_entry(inner, &payload.envelope.identity).await?;
            if error.code == ErrorCode::FailedPrecondition
                && (latest.withdraw_requested || latest.owner.is_some())
            {
                return Ok(None);
            }
            return Err(UiError::write(error));
        }
    }
    // Losing the lease after the durable attempt marker is conservative:
    // recovery must query the original ID and cannot infer that nothing ran.
    if !inner.current(lease) {
        return Ok(None);
    }
    Ok(Some(payload))
}

async fn attempt_error(
    inner: &worker::Inner,
    identity: RelayCommand,
    error: ConnectError,
) -> Result<()> {
    // The original typed detail reaches the store before UiError::write can
    // erase it. InputNotReady is safe to retry with the identical envelope.
    inner
        .store
        .record_attempt_error(identity, error)
        .await
        .map_err(UiError::write)?;
    inner.changed();
    Ok(())
}

async fn record_relay(inner: &worker::Inner, receipt: RelayReceipt) -> Result<()> {
    let before = inner.store.query(&receipt.command.command_id).await?;
    let after = inner
        .store
        .record_relay(receipt)
        .await
        .map_err(UiError::write)?;
    if before.is_none_or(|entry| entry.revision != after.revision) {
        inner.changed();
    }
    Ok(())
}
