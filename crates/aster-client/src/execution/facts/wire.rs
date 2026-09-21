//! Shared bounded encoding and validation for the cloud facts service.
use super::*;
use crate::execution::wire as execution;

pub fn validate_response(value: &CommandEnvelope) -> Result<()> {
    value.validate()?;
    if value.payload.command.retain_payload() {
        return Err(invalid("volatile response command"));
    }
    Ok(())
}
pub fn encode_publisher_event(value: PublisherEvent) -> Result<pb::PublisherEvent> {
    let event = match value {
        PublisherEvent::Lease(value) => {
            pb::publisher_event::Event::Lease(Box::new(encode_lease(value)?))
        }
        PublisherEvent::Response(value) => {
            incarnation(value.delivery_id)?;
            validate_response(&value.envelope)?;
            pb::publisher_event::Event::Response(Box::new(pb::VolatileResponse {
                delivery_id: value.delivery_id,
                envelope: Some(execution::submit(value.envelope)?).into(),
                ..Default::default()
            }))
        }
    };
    let result = pb::PublisherEvent {
        event: Some(event),
        ..Default::default()
    };
    execution::check_size(&result, MAX_FACT_BYTES)?;
    Ok(result)
}
pub fn publisher_event(value: pb::PublisherEvent) -> Result<PublisherEvent> {
    execution::check_size(&value, MAX_FACT_BYTES)?;
    match value.event.ok_or_else(|| invalid("publisher event"))? {
        pb::publisher_event::Event::Lease(value) => Ok(PublisherEvent::Lease(lease(*value)?)),
        pb::publisher_event::Event::Response(value) => {
            incarnation(value.delivery_id)?;
            let envelope = execution::envelope(
                value
                    .envelope
                    .into_option()
                    .ok_or_else(|| invalid("response envelope"))?,
            )?;
            validate_response(&envelope)?;
            Ok(PublisherEvent::Response(Box::new(VolatileResponse {
                delivery_id: value.delivery_id,
                envelope,
            })))
        }
    }
}
pub fn encode_response_result(
    value: Result<CommandReceipt>,
) -> Result<pb::response_completion::Result> {
    Ok(match value {
        Ok(receipt) => {
            validate_receipt(&receipt)?;
            pb::response_completion::Result::Receipt(Box::new(execution::encode_receipt(receipt)?))
        }
        Err(error) => pb::response_completion::Result::ErrorCode(error.code.as_str().into()),
    })
}
pub fn response_result(
    value: Option<pb::response_completion::Result>,
) -> Result<Result<CommandReceipt>> {
    Ok(match value.ok_or_else(|| invalid("response completion"))? {
        pb::response_completion::Result::Receipt(value) => {
            let receipt = execution::receipt(*value)?;
            validate_receipt(&receipt)?;
            Ok(receipt)
        }
        pb::response_completion::Result::ErrorCode(value) => {
            let code = serde_json::from_value(serde_json::Value::String(value))
                .map_err(|_| invalid("response failure code"))?;
            Err(weft_core::ConnectError::new(
                code,
                "execution response failed",
            ))
        }
    })
}

pub fn incarnation(value: u64) -> Result<()> {
    if value == 0 || value > i64::MAX as u64 {
        return Err(invalid("publisher incarnation"));
    }
    Ok(())
}
pub fn validate_receipt(value: &CommandReceipt) -> Result<()> {
    incarnation(value.revision)?;
    incarnation(value.accepted_sequence)?;
    execution::receipt(execution::encode_receipt(value.clone())?)?;
    Ok(())
}
pub fn withdrawal_receipt(value: &Withdrawal) -> &CommandReceipt {
    match value {
        Withdrawal::Withdrawn(value) | Withdrawal::TooLate(value) => value,
    }
}
pub fn encode_withdrawal(value: Withdrawal) -> Result<pb::Withdrawal> {
    let too_late = matches!(&value, Withdrawal::TooLate(_));
    let receipt = withdrawal_receipt(&value);
    validate_receipt(receipt)?;
    if !too_late && receipt.status != CommandStatus::Withdrawn {
        return Err(invalid("withdrawal status"));
    }
    Ok(pb::Withdrawal {
        receipt: Some(execution::encode_receipt(receipt.clone())?).into(),
        too_late,
        ..Default::default()
    })
}
pub fn withdrawal(value: pb::Withdrawal) -> Result<Withdrawal> {
    let receipt = execution::receipt(
        value
            .receipt
            .into_option()
            .ok_or_else(|| invalid("withdrawal receipt"))?,
    )?;
    let result = if value.too_late {
        Withdrawal::TooLate(receipt)
    } else {
        Withdrawal::Withdrawn(receipt)
    };
    encode_withdrawal(result.clone())?;
    Ok(result)
}
pub fn encode_fact(value: OwnerFact) -> Result<pb::OwnerFact> {
    validate_receipt(&value.receipt)?;
    if let Some(withdrawal) = &value.withdrawal {
        let other = withdrawal_receipt(withdrawal);
        if other.command_id != value.receipt.command_id
            || other.digest != value.receipt.digest
            || other.accepted_sequence != value.receipt.accepted_sequence
        {
            return Err(conflict());
        }
    }
    Ok(pb::OwnerFact {
        receipt: Some(execution::encode_receipt(value.receipt)?).into(),
        withdrawal: value.withdrawal.map(encode_withdrawal).transpose()?.into(),
        ..Default::default()
    })
}
pub fn fact(value: pb::OwnerFact) -> Result<OwnerFact> {
    let result = OwnerFact {
        receipt: execution::receipt(
            value
                .receipt
                .into_option()
                .ok_or_else(|| invalid("owner fact receipt"))?,
        )?,
        withdrawal: value.withdrawal.into_option().map(withdrawal).transpose()?,
    };
    encode_fact(result.clone())?;
    Ok(result)
}
pub fn encode_delivery(value: OwnerDelivery) -> Result<pb::OwnerDelivery> {
    incarnation(value.relay_revision)?;
    let receipt = match &value.result {
        DeliveryAcceptance::Command(value) => value,
        DeliveryAcceptance::Withdrawal(value) => withdrawal_receipt(value),
    };
    validate_receipt(receipt)?;
    if receipt.command_id != value.identity.command_id || receipt.digest != value.identity.digest {
        return Err(conflict());
    }
    Ok(pb::OwnerDelivery {
        identity: Some(execution::identity(value.identity)?).into(),
        relay_revision: value.relay_revision,
        result: Some(match value.result {
            DeliveryAcceptance::Command(value) => {
                pb::owner_delivery::Result::Command(Box::new(execution::encode_receipt(value)?))
            }
            DeliveryAcceptance::Withdrawal(value) => {
                pb::owner_delivery::Result::Withdrawal(Box::new(encode_withdrawal(value)?))
            }
        }),
        ..Default::default()
    })
}
pub fn delivery(value: pb::OwnerDelivery) -> Result<OwnerDelivery> {
    let result = OwnerDelivery {
        identity: execution::command(
            value
                .identity
                .into_option()
                .ok_or_else(|| invalid("delivery identity"))?,
        )?,
        relay_revision: value.relay_revision,
        result: match value.result.ok_or_else(|| invalid("delivery result"))? {
            pb::owner_delivery::Result::Command(value) => {
                DeliveryAcceptance::Command(execution::receipt(*value)?)
            }
            pb::owner_delivery::Result::Withdrawal(value) => {
                DeliveryAcceptance::Withdrawal(withdrawal(*value)?)
            }
        },
    };
    encode_delivery(result.clone())?;
    Ok(result)
}
pub fn encode_lease(value: PublisherLease) -> Result<pb::PublisherLease> {
    incarnation(value.incarnation_revision)?;
    identifier(&value.token)?;
    if let Some(cursor) = &value.source_cursor {
        cursor.validate()?;
    }
    Ok(pb::PublisherLease {
        token: value.token,
        incarnation_revision: value.incarnation_revision,
        generation: value.generation.to_string(),
        source_cursor: value.source_cursor.map(execution::encode_cursor).into(),
        ..Default::default()
    })
}
pub fn lease(value: pb::PublisherLease) -> Result<PublisherLease> {
    let result = PublisherLease {
        token: value.token,
        incarnation_revision: value.incarnation_revision,
        generation: execution::generation(value.generation)?,
        source_cursor: value
            .source_cursor
            .into_option()
            .map(execution::cursor)
            .transpose()?,
    };
    encode_lease(result.clone())?;
    Ok(result)
}
pub fn check_page(after: u64, limit: u32) -> Result<()> {
    if after > i64::MAX as u64 || !(1..=MAX_PAGE).contains(&limit) {
        return Err(invalid("facts page cursor or limit"));
    }
    Ok(())
}
pub fn encode_page(value: OwnerFactsPage) -> Result<pb::OwnerFactsPage> {
    if value.entries.len() > MAX_PAGE as usize {
        return Err(capacity());
    }
    let value = pb::OwnerFactsPage {
        entries: value
            .entries
            .into_iter()
            .map(|value| {
                Ok(pb::OwnerFactChange {
                    revision: value.revision,
                    fact: Some(encode_fact(value.fact)?).into(),
                    ..Default::default()
                })
            })
            .collect::<Result<_>>()?,
        through: value.through,
        has_more: value.has_more,
        ..Default::default()
    };
    execution::check_size(&value, MAX_FACT_BYTES)?;
    Ok(value)
}
pub fn page(value: pb::OwnerFactsPage, after: u64, limit: u32) -> Result<OwnerFactsPage> {
    check_page(after, limit)?;
    execution::check_size(&value, MAX_FACT_BYTES)?;
    if value.entries.len() > limit as usize {
        return Err(capacity());
    }
    let mut through = after;
    let mut entries = Vec::with_capacity(value.entries.len());
    for entry in value.entries {
        if entry.revision <= through || entry.revision > i64::MAX as u64 {
            return Err(invalid("facts order"));
        }
        through = entry.revision;
        entries.push(OwnerFactChange {
            revision: through,
            fact: fact(
                entry
                    .fact
                    .into_option()
                    .ok_or_else(|| invalid("owner fact"))?,
            )?,
        });
    }
    if through != value.through || (value.has_more && entries.is_empty()) {
        return Err(invalid("facts page cursor"));
    }
    Ok(OwnerFactsPage {
        entries,
        through,
        has_more: value.has_more,
    })
}
pub fn encode_snapshot(value: FactsSnapshot) -> Result<pb::FactsSnapshot> {
    let result = pb::FactsSnapshot {
        revision: value.revision,
        source_cursor: value.source_cursor.map(execution::encode_cursor).into(),
        live: value
            .live
            .map(execution::encode_observation)
            .transpose()?
            .into(),
        ..Default::default()
    };
    execution::check_size(&result, MAX_EXECUTION_RESPONSE_BYTES)?;
    Ok(result)
}
pub fn snapshot(value: pb::FactsSnapshot) -> Result<FactsSnapshot> {
    execution::check_size(&value, MAX_EXECUTION_RESPONSE_BYTES)?;
    if value.revision > i64::MAX as u64 {
        return Err(invalid("facts revision"));
    }
    Ok(FactsSnapshot {
        revision: value.revision,
        source_cursor: value
            .source_cursor
            .into_option()
            .map(execution::cursor)
            .transpose()?,
        live: value
            .live
            .into_option()
            .map(execution::observation)
            .transpose()?,
    })
}
