//! Bounded projections of the existing preparation, outbox and observation types.
use super::*;
use crate::execution::{
    command::{Withdrawal, bounded_encode, capacity, identifier, invalid},
    wire as execution,
};
use crate::outgoing::*;
use weft_core::relay::RelayReceipt;

pub fn encode_preparation(value: &Preparation) -> Result<Vec<u8>> {
    value.validate()?;
    bounded_encode(value, MAX_PREPARATION_JSON_BYTES)
}
pub fn preparation(bytes: &[u8]) -> Result<Preparation> {
    if bytes.len() > MAX_PREPARATION_JSON_BYTES {
        return Err(capacity());
    }
    let value: Preparation = serde_json::from_slice(bytes).map_err(|_| invalid("preparation"))?;
    value.validate()?;
    Ok(value)
}
pub fn encode_error(value: ConnectError) -> pb::Failure {
    pb::Failure {
        code: value.code.as_str().into(),
        message: value.message.unwrap_or_default(),
        ..Default::default()
    }
}
fn error(value: pb::Failure) -> Result<ConnectError> {
    let code = serde_json::from_value(serde_json::Value::String(value.code))
        .map_err(|_| invalid("error code"))?;
    Ok(ConnectError::new(code, value.message))
}
fn withdrawal(value: pb::Withdrawal) -> Result<Withdrawal> {
    let receipt = execution::receipt(
        value
            .receipt
            .into_option()
            .ok_or_else(|| invalid("withdrawal"))?,
    )?;
    Ok(if value.too_late {
        Withdrawal::TooLate(receipt)
    } else {
        Withdrawal::Withdrawn(receipt)
    })
}
pub fn encode_entry(value: OutboxEntry) -> Result<pb::OutboxEntry> {
    let value = pb::OutboxEntry {
        command_id: value.command_id,
        scope: Some(execution::scope(&value.target)?).into(),
        digest: value.digest,
        conversation_id: value.conversation_id,
        sequence: value.sequence,
        revision: value.revision,
        delivery: match value.delivery {
            DeliveryState::Pending => "pending",
            DeliveryState::Attempted | DeliveryState::Uncertain => "uncertain",
            DeliveryState::InputNotReady => "input_not_ready",
            DeliveryState::Failed => "failed",
        }
        .into(),
        payload: match value.payload {
            PayloadAvailability::Preparing => "preparing",
            PayloadAvailability::Retained => "retained",
            PayloadAvailability::NotRetained => "not_retained",
            PayloadAvailability::Released => "released",
        }
        .into(),
        withdraw_requested: value.withdraw_requested,
        owner: value
            .owner
            .map(execution::encode_receipt)
            .transpose()?
            .into(),
        relay: value
            .relay
            .map(|v| {
                Ok::<_, ConnectError>(pb::RelayFact {
                    identity: Some(execution::identity(v.command)?).into(),
                    sequence: v.sequence,
                    revision: v.revision,
                    withdrawn: v.withdrawn,
                    acknowledged_revision: v.acknowledged_revision,
                    ..Default::default()
                })
            })
            .transpose()?
            .into(),
        withdrawal: value
            .withdrawal
            .map(|v| {
                let (v, too_late) = match v {
                    Withdrawal::Withdrawn(v) => (v, false),
                    Withdrawal::TooLate(v) => (v, true),
                };
                Ok::<_, ConnectError>(pb::Withdrawal {
                    receipt: Some(execution::encode_receipt(v)?).into(),
                    too_late,
                    ..Default::default()
                })
            })
            .transpose()?
            .into(),
        error: value.error.map(encode_error).into(),
        ..Default::default()
    };
    execution::check_size(&value, MAX_OUTBOX_PAGE_BYTES)?;
    Ok(value)
}
pub fn entry(value: pb::OutboxEntry, target: &RelayTarget) -> Result<OutboxEntry> {
    execution::check_size(&value, MAX_OUTBOX_PAGE_BYTES)?;
    identifier(&value.command_id)?;
    if execution::target(value.scope.into_option().ok_or_else(|| invalid("scope"))?)? != *target {
        return Err(ConnectError::permission_denied("outgoing target mismatch"));
    }
    if value
        .digest
        .as_ref()
        .is_some_and(|digest| digest.len() != 32)
        || value.sequence == 0
        || value.revision < value.sequence
    {
        return Err(invalid("outgoing identity"));
    }
    let result = OutboxEntry {
        command_id: value.command_id,
        target: target.clone(),
        digest: value.digest,
        conversation_id: value.conversation_id,
        sequence: value.sequence,
        revision: value.revision,
        delivery: match value.delivery.as_str() {
            "pending" => DeliveryState::Pending,
            "uncertain" => DeliveryState::Uncertain,
            "input_not_ready" => DeliveryState::InputNotReady,
            "failed" => DeliveryState::Failed,
            _ => return Err(invalid("outgoing delivery")),
        },
        payload: match value.payload.as_str() {
            "preparing" => PayloadAvailability::Preparing,
            "retained" => PayloadAvailability::Retained,
            "not_retained" => PayloadAvailability::NotRetained,
            "released" => PayloadAvailability::Released,
            _ => return Err(invalid("outgoing payload")),
        },
        withdraw_requested: value.withdraw_requested,
        owner: value
            .owner
            .into_option()
            .map(execution::receipt)
            .transpose()?,
        relay: value
            .relay
            .into_option()
            .map(|v| {
                let value = RelayReceipt {
                    command: execution::command(
                        v.identity
                            .into_option()
                            .ok_or_else(|| invalid("relay identity"))?,
                    )?,
                    sequence: v.sequence,
                    revision: v.revision,
                    withdrawn: v.withdrawn,
                    acknowledged_revision: v.acknowledged_revision,
                };
                value.validate().map_err(|_| invalid("relay receipt"))?;
                Ok::<_, ConnectError>(value)
            })
            .transpose()?,
        withdrawal: value.withdrawal.into_option().map(withdrawal).transpose()?,
        error: value.error.into_option().map(error).transpose()?,
    };
    for receipt in result
        .owner
        .iter()
        .chain(result.withdrawal.iter().map(|v| match v {
            Withdrawal::Withdrawn(v) | Withdrawal::TooLate(v) => v,
        }))
    {
        if receipt.command_id != result.command_id
            || Some(&receipt.digest) != result.digest.as_ref()
        {
            return Err(invalid("outgoing receipt identity"));
        }
    }
    if result
        .relay
        .as_ref()
        .is_some_and(|v| result.identity().as_ref() != Some(&v.command))
    {
        return Err(invalid("outgoing relay identity"));
    }
    Ok(result)
}
pub fn encode_snapshot(value: DurableSnapshot) -> Result<pb::DurableSnapshot> {
    let encode_failure = |v: DurableFailure| pb::Failure {
        code: v.code,
        message: v.message,
        ..Default::default()
    };
    let value = pb::DurableSnapshot {
        scope: Some(execution::scope(&value.target)?).into(),
        sequence: value.sequence,
        live: value
            .live
            .map(execution::encode_observation)
            .transpose()?
            .into(),
        observation_error: value.observation_error.map(encode_failure).into(),
        failure: value.failure.map(encode_failure).into(),
        closed: value.closed,
        ..Default::default()
    };
    execution::check_size(&value, MAX_DURABLE_RESPONSE_BYTES)?;
    Ok(value)
}
pub fn snapshot(value: pb::DurableSnapshot, target: &RelayTarget) -> Result<DurableSnapshot> {
    execution::check_size(&value, MAX_DURABLE_RESPONSE_BYTES)?;
    if execution::target(value.scope.into_option().ok_or_else(|| invalid("scope"))?)? != *target {
        return Err(ConnectError::permission_denied("durable target mismatch"));
    }
    let failure = |v: pb::Failure| DurableFailure {
        code: v.code,
        message: v.message,
    };
    let live = value
        .live
        .into_option()
        .map(execution::observation)
        .transpose()?;
    if (value.closed || value.failure.as_option().is_some()) && live.is_some() {
        return Err(invalid("closed durable observation"));
    }
    Ok(DurableSnapshot {
        target: target.clone(),
        sequence: value.sequence,
        live,
        observation_error: value.observation_error.into_option().map(failure),
        failure: value.failure.into_option().map(failure),
        closed: value.closed,
    })
}
