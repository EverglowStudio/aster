use super::{entities::record, repository::*, *};
use crate::execution::{
    command::{CommandReceipt, Withdrawal, bounded_encode},
    is_input_not_ready,
};
use weft_core::relay::{RelayCommand, RelayReceipt};
use weft_storage::sea_orm::{ActiveModelTrait, EntityTrait, IntoActiveModel};

pub(super) fn snapshot(row: &record::Model) -> Result<OutboxEntry> {
    if row.sequence <= 0 || row.revision < row.sequence {
        return Err(schema_error());
    }
    let target = weft_core::relay::RelayTarget {
        app_id: "aster".into(),
        workspace_id: row.workspace.clone(),
        node_id: row.node.clone(),
    };
    check_target(&row.workspace, &target).map_err(|_| schema_error())?;
    identifier(&row.command_id).map_err(|_| schema_error())?;
    if row.digest.as_ref().is_some_and(|v| v.len() != 32) {
        return Err(schema_error());
    }
    let mut state = OutboxEntry {
        command_id: row.command_id.clone(),
        target,
        digest: row.digest.clone(),
        conversation_id: row.conversation_id.clone(),
        sequence: row.sequence as u64,
        revision: row.revision as u64,
        payload: decode(&row.payload_state)?,
        delivery: decode(&row.delivery)?,
        withdraw_requested: row.withdrawal_requested,
        owner: row
            .owner_receipt
            .as_deref()
            .map(decode_receipt)
            .transpose()?,
        relay: None,
        withdrawal: None,
        error: None,
    };
    if let Some(receipt) = &state.owner {
        validate_owner(
            &state.identity().ok_or_else(schema_error)?,
            &state.conversation_id,
            receipt,
        )
        .map_err(|_| schema_error())?;
    }
    state.relay = match (
        row.relay_sequence,
        row.relay_revision,
        row.relay_withdrawn,
        row.relay_acknowledged_revision,
    ) {
        (None, None, None, None) => None,
        (Some(sequence), Some(revision), Some(withdrawn), Some(acknowledged_revision)) => {
            let receipt = RelayReceipt {
                command: state.identity().ok_or_else(schema_error)?,
                sequence: sequence as u64,
                revision: revision as u64,
                withdrawn,
                acknowledged_revision: acknowledged_revision as u64,
            };
            receipt.validate().map_err(|_| schema_error())?;
            Some(receipt)
        }
        _ => return Err(schema_error()),
    };
    state.withdrawal = match (&row.withdrawal_kind, &row.withdrawal_receipt) {
        (None, None) => None,
        (Some(kind), Some(receipt)) => {
            let receipt = decode_receipt(receipt)?;
            validate_owner(
                &state.identity().ok_or_else(schema_error)?,
                &state.conversation_id,
                &receipt,
            )
            .map_err(|_| schema_error())?;
            Some(match kind.as_str() {
                "withdrawn" => Withdrawal::Withdrawn(receipt),
                "too_late" => Withdrawal::TooLate(receipt),
                _ => return Err(schema_error()),
            })
        }
        _ => return Err(schema_error()),
    };
    if let Some(code) = &row.error_code {
        state.error = Some(if state.delivery == DeliveryState::InputNotReady {
            crate::execution::input_not_ready()
        } else {
            ConnectError::new(
                decode(code)?,
                if state.delivery == DeliveryState::Failed && state.digest.is_none() {
                    "outgoing preparation failed"
                } else {
                    "outgoing transport attempt failed"
                },
            )
        });
    }
    state.delivery = state.delivery.recovered();
    Ok(state)
}

fn decode_receipt(value: &str) -> Result<CommandReceipt> {
    if value.len() > MAX_RECEIPT_BYTES {
        return Err(schema_error());
    }
    decode(value)
}

fn validate_owner(
    identity: &RelayCommand,
    conversation: &Option<String>,
    receipt: &CommandReceipt,
) -> Result<()> {
    if receipt.command_id != identity.command_id
        || receipt.digest != identity.digest
        || receipt.accepted_sequence == 0
        || receipt.accepted_sequence > receipt.revision
        || receipt.revision > i64::MAX as u64
        || conversation
            .as_ref()
            .zip(receipt.conversation_id.as_ref())
            .is_some_and(|(a, b)| a != b)
    {
        return Err(conflict());
    }
    for id in [
        &receipt.conversation_id,
        &receipt.thread_id,
        &receipt.turn_id,
    ]
    .into_iter()
    .flatten()
    {
        identifier(id)?;
    }
    Ok(())
}

fn update_pending(row: &mut record::Model) -> Result<()> {
    let state = snapshot(row)?;
    // A terminal receipt cannot adjudicate a separately requested withdrawal.
    let withdrawal_pending =
        state.withdraw_requested && state.withdrawal.is_none() && state.identity().is_some();
    row.pending = withdrawal_pending
        || match &state.owner {
            Some(owner) => !owner.status.terminal() || owner.publication_pending,
            None => {
                state.delivery != DeliveryState::Failed
                    && (!state.withdraw_requested || state.digest.is_some())
            }
        };
    Ok(())
}

impl OutgoingStore {
    /// This intent must commit before any withdrawal transport. A preparing
    /// command needs no invented identity; its preparation is released locally.
    pub async fn request_withdraw(&self, command_id: &str) -> Result<OutboxEntry> {
        identifier(command_id)?;
        let id = key(&self.workspace, command_id);
        self.write(move |tx, meta| {
            Box::pin(async move {
                let mut row = sql!(record::Entity::find_by_id(&id).one(tx))
                    .map_err(database)?
                    .ok_or_else(missing)?;
                if row.withdrawal_requested {
                    return snapshot(&row);
                }
                row.withdrawal_requested = true;
                release(tx, meta, &mut row).await?;
                update_pending(&mut row)?;
                save(tx, meta, row).await
            })
        })
        .await
    }

    /// A known original identity can create a permanent before-envelope tombstone.
    /// It also binds a preparing row's digest without permitting later delivery.
    pub async fn request_withdraw_identity(&self, identity: RelayCommand) -> Result<OutboxEntry> {
        check_target(&self.workspace, &identity.target)?;
        identity
            .validate()
            .map_err(|_| invalid("withdrawal identity"))?;
        let id = key(&self.workspace, &identity.command_id);
        self.write(move |tx, meta| {
            Box::pin(async move {
                let existing = sql!(record::Entity::find_by_id(&id).one(tx)).map_err(database)?;
                let mut row = if let Some(row) = existing {
                    matches(&row, &identity)?;
                    if row.withdrawal_requested && row.digest.is_some() {
                        return snapshot(&row);
                    }
                    row
                } else {
                    let row =
                        new_record(meta, identity.target.clone(), identity.command_id.clone())?;
                    sql!(row.clone().into_active_model().insert(tx)).map_err(database)?;
                    row
                };
                row.digest = Some(identity.digest);
                row.withdrawal_requested = true;
                release(tx, meta, &mut row).await?;
                update_pending(&mut row)?;
                save(tx, meta, row).await
            })
        })
        .await
    }

    /// Persist before sending. After losing this observer, query projects the
    /// Attempted marker as Uncertain and recovery must reconcile the same ID.
    pub async fn mark_attempt(&self, identity: RelayCommand) -> Result<OutboxEntry> {
        self.claim_attempt(identity, DeliveryState::Pending, None)
            .await
    }

    /// A confirmed prerequisite rejection permits a retry of this exact
    /// revision. An observer of an older rejection cannot claim a later attempt.
    pub async fn retry_input(&self, identity: RelayCommand, revision: u64) -> Result<OutboxEntry> {
        self.claim_attempt(identity, DeliveryState::InputNotReady, Some(revision))
            .await
    }

    async fn claim_attempt(
        &self,
        identity: RelayCommand,
        expected: DeliveryState,
        revision: Option<u64>,
    ) -> Result<OutboxEntry> {
        self.mutate_identity(identity, move |_, _, row| {
            Box::pin(async move {
                if row.withdrawal_requested
                    || row.owner_receipt.is_some()
                    || row.relay_sequence.is_some()
                    || decode::<DeliveryState>(&row.delivery)? != expected
                    || revision.is_some_and(|value| value != row.revision as u64)
                    || decode::<PayloadAvailability>(&row.payload_state)?
                        == PayloadAvailability::Preparing
                {
                    return Err(ConnectError::failed_precondition(
                        "outgoing command cannot be sent",
                    ));
                }
                row.delivery = json(&DeliveryState::Attempted)?;
                row.error_code = None;
                Ok(())
            })
        })
        .await
        .map(|mut state| {
            state.delivery = DeliveryState::Attempted;
            state
        })
    }

    /// Classify the original ConnectError before any UI conversion drops details.
    /// Arbitrary server messages/details are deliberately never persisted.
    pub async fn record_attempt_error(
        &self,
        identity: RelayCommand,
        error: ConnectError,
    ) -> Result<OutboxEntry> {
        let waiting = is_input_not_ready(&error);
        let code = json(&error.code)?;
        self.mutate_identity(identity, move |_, _, row| {
            Box::pin(async move {
                row.delivery = json(&if waiting {
                    DeliveryState::InputNotReady
                } else {
                    DeliveryState::Uncertain
                })?;
                row.error_code = Some(code);
                Ok(())
            })
        })
        .await
    }

    /// Preserve the actual relay acceptance/withdrawal/ACK independently of owner facts.
    pub async fn record_relay(&self, receipt: RelayReceipt) -> Result<OutboxEntry> {
        receipt.validate().map_err(|_| invalid("relay receipt"))?;
        self.mutate_identity(receipt.command.clone(), move |_, _, row| {
            Box::pin(async move {
                if let Some(previous) = snapshot(row)?.relay {
                    if !previous
                        .state()
                        .observes(receipt.state())
                        .map_err(ledger_error)?
                    {
                        return Ok(());
                    }
                }
                row.relay_sequence = Some(receipt.sequence as i64);
                row.relay_revision = Some(receipt.revision as i64);
                row.relay_withdrawn = Some(receipt.withdrawn);
                row.relay_acknowledged_revision = Some(receipt.acknowledged_revision as i64);
                Ok(())
            })
        })
        .await
    }

    /// LAN and cloud observations enter through the same original owner receipt.
    /// A late observation cannot erase a recorded withdrawal adjudication.
    pub async fn record_owner(
        &self,
        identity: RelayCommand,
        receipt: CommandReceipt,
        withdrawal: Option<Withdrawal>,
    ) -> Result<OutboxEntry> {
        validate_owner(&identity, &None, &receipt)?;
        let bytes = bounded_encode(&receipt, MAX_RECEIPT_BYTES)?;
        let encoded = String::from_utf8(bytes).map_err(|_| schema_error())?;
        let decision = withdrawal
            .as_ref()
            .map(|withdrawal| {
                let (kind, original) = match withdrawal {
                    Withdrawal::Withdrawn(original) => ("withdrawn", original),
                    Withdrawal::TooLate(original) => ("too_late", original),
                };
                if original != &receipt
                    || (kind == "withdrawn")
                        != (original.status == crate::execution::command::CommandStatus::Withdrawn)
                    || (kind == "too_late" && original.status.pending())
                {
                    return Err(conflict());
                }
                Ok(kind.to_owned())
            })
            .transpose()?;
        self.mutate_identity(identity.clone(), move |tx, meta, row| {
            Box::pin(async move {
                validate_owner(&identity, &row.conversation_id, &receipt)?;
                let previous = snapshot(row)?.owner;
                if let Some(previous) = &previous {
                    if previous.accepted_sequence != receipt.accepted_sequence {
                        return Err(conflict());
                    }
                    if previous.revision == receipt.revision && previous != &receipt {
                        return Err(conflict());
                    }
                }
                if let Some(kind) = decision {
                    if let Some(old) = &row.withdrawal_receipt {
                        let previous = decode_receipt(old)?;
                        if previous.revision == receipt.revision
                            && (previous != receipt
                                || row.withdrawal_kind.as_deref() != Some(kind.as_str()))
                        {
                            return Err(conflict());
                        }
                        if previous.revision <= receipt.revision {
                            row.withdrawal_kind = Some(kind);
                            row.withdrawal_receipt = Some(encoded.clone());
                        }
                    } else {
                        row.withdrawal_kind = Some(kind);
                        row.withdrawal_receipt = Some(encoded.clone());
                    }
                }
                if previous
                    .as_ref()
                    .is_none_or(|old| old.revision <= receipt.revision)
                {
                    row.owner_receipt = Some(encoded);
                    if row.conversation_id.is_none() {
                        row.conversation_id = receipt.conversation_id;
                    }
                    release(tx, meta, row).await?;
                }
                Ok(())
            })
        })
        .await
    }

    async fn mutate_identity<F>(&self, identity: RelayCommand, action: F) -> Result<OutboxEntry>
    where
        F: for<'a> FnOnce(
                &'a weft_storage::sea_orm::DatabaseTransaction,
                &'a mut super::entities::metadata::Model,
                &'a mut record::Model,
            ) -> weft_core::service::StorageFuture<'a, Result<()>>
            + Send
            + 'static,
    {
        check_target(&self.workspace, &identity.target)?;
        identity
            .validate()
            .map_err(|_| invalid("outgoing identity"))?;
        let id = key(&self.workspace, &identity.command_id);
        self.write(move |tx, meta| {
            Box::pin(async move {
                let mut row = sql!(record::Entity::find_by_id(&id).one(tx))
                    .map_err(database)?
                    .ok_or_else(missing)?;
                matches(&row, &identity)?;
                if row.digest.is_none() {
                    return Err(conflict());
                }
                let previous = row.clone();
                action(tx, meta, &mut row).await?;
                update_pending(&mut row)?;
                if row == previous {
                    return snapshot(&row);
                }
                save(tx, meta, row).await
            })
        })
        .await
    }
}
