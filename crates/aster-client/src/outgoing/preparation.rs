use super::{
    entities::{content, record},
    facts::snapshot,
    repository::*,
    *,
};
use crate::execution::command::{Command, CommandEnvelope, MAX_DOCUMENTS, bounded_encode};
use weft_core::relay::{RelayCommand, RelayTarget};
use weft_storage::sea_orm::{ActiveModelTrait, EntityTrait, IntoActiveModel};

impl Preparation {
    pub fn validate(&self) -> Result<()> {
        match self {
            Self::CreateTask {
                title,
                project_id,
                model,
            } => {
                if title.len() > weft_core::items::MAX_ITEM_TITLE_BYTES || title.contains('\0') {
                    return Err(invalid("preparation title"));
                }
                identifier(project_id)?;
                if let Some(model) = model {
                    identifier(model)?;
                }
            }
            Self::Send {
                conversation_id,
                cause_item_id,
                text,
                document_ids,
            } => {
                validate_input(conversation_id, cause_item_id, text)?;
                if document_ids.len() > MAX_DOCUMENTS {
                    return Err(capacity());
                }
                for id in document_ids {
                    identifier(id)?;
                }
            }
            Self::Steer {
                conversation_id,
                cause_item_id,
                text,
                target,
            } => {
                validate_input(conversation_id, cause_item_id, text)?;
                identifier(&target.thread_id)?;
                identifier(&target.turn_id)?;
            }
        }
        Ok(())
    }

    fn conversation_id(&self) -> Option<String> {
        match self {
            Self::CreateTask { .. } => None,
            Self::Send {
                conversation_id, ..
            }
            | Self::Steer {
                conversation_id, ..
            } => Some(conversation_id.clone()),
        }
    }

    fn matches(&self, envelope: &CommandEnvelope) -> Result<()> {
        let same = match (self, &envelope.payload.command) {
            (Self::CreateTask { model, .. }, Command::CreateTask { model: other }) => {
                model == other
            }
            (
                Self::Send {
                    conversation_id,
                    text,
                    document_ids,
                    ..
                },
                Command::Send {
                    input,
                    document_ids: other,
                },
            ) => {
                *conversation_id == envelope.payload.conversation_id
                    && document_ids == other
                    && blake3::hash(text.as_bytes()).to_hex().as_str() == input.text_digest
            }
            (
                Self::Steer {
                    conversation_id,
                    text,
                    target,
                    ..
                },
                Command::Steer {
                    target: other,
                    input,
                },
            ) => {
                *conversation_id == envelope.payload.conversation_id
                    && target == other
                    && blake3::hash(text.as_bytes()).to_hex().as_str() == input.text_digest
            }
            _ => false,
        };
        if same { Ok(()) } else { Err(conflict()) }
    }
}

fn validate_input(conversation: &str, cause: &Option<String>, text: &str) -> Result<()> {
    identifier(conversation)?;
    if let Some(cause) = cause {
        identifier(cause)?;
    }
    if text.len() > MAX_PREPARATION_TEXT_BYTES {
        return Err(capacity());
    }
    Ok(())
}

pub(super) fn from_stored(text: &str) -> Result<Preparation> {
    if text.len() > MAX_PREPARATION_JSON_BYTES {
        return Err(schema_error());
    }
    let preparation: Preparation = decode(text)?;
    preparation.validate().map_err(|_| schema_error())?;
    Ok(preparation)
}

impl OutgoingStore {
    /// Settle a definite local preparation rejection, without inventing a
    /// transport identity or remote result. Storage/uncertain errors must not
    /// enter this path. The original preparation digest still fences replays.
    pub async fn fail_prepare(
        &self,
        command_id: &str,
        code: weft_core::ErrorCode,
    ) -> Result<OutboxEntry> {
        use weft_core::ErrorCode;
        if !matches!(
            code,
            ErrorCode::InvalidArgument
                | ErrorCode::ResourceExhausted
                | ErrorCode::NotFound
                | ErrorCode::PermissionDenied
                | ErrorCode::AlreadyExists
                | ErrorCode::Aborted
        ) {
            return Err(invalid("preparation failure"));
        }
        identifier(command_id)?;
        let id = key(&self.workspace, command_id);
        self.write(move |tx, meta| {
            Box::pin(async move {
                let mut row = sql!(record::Entity::find_by_id(&id).one(tx))
                    .map_err(database)?
                    .ok_or_else(missing)?;
                if row.withdrawal_requested
                    || decode::<DeliveryState>(&row.delivery)? == DeliveryState::Failed
                {
                    return snapshot(&row);
                }
                if decode::<PayloadAvailability>(&row.payload_state)?
                    != PayloadAvailability::Preparing
                    || row.digest.is_some()
                {
                    return Err(conflict());
                }
                release(tx, meta, &mut row).await?;
                row.delivery = json(&DeliveryState::Failed)?;
                row.error_code = Some(json(&code)?);
                row.pending = false;
                save(tx, meta, row).await
            })
        })
        .await
    }

    /// Commit these exact arguments before invoking any conversation/body write.
    /// Exact replays return the existing state, including withdrawal intent.
    pub async fn begin_prepare(
        &self,
        command_id: String,
        target: RelayTarget,
        preparation: Preparation,
    ) -> Result<OutboxEntry> {
        check_target(&self.workspace, &target)?;
        // Reuse relay identifier rules without inventing a command digest.
        RelayCommand {
            target: target.clone(),
            command_id: command_id.clone(),
            digest: vec![0; 32],
        }
        .validate()
        .map_err(|_| invalid("preparation identity"))?;
        preparation.validate()?;
        let bytes = bounded_encode(&preparation, MAX_PREPARATION_JSON_BYTES)?;
        let digest = blake3::hash(&bytes).as_bytes().to_vec();
        let preparation_json = String::from_utf8(bytes).map_err(|_| schema_error())?;
        let id = key(&self.workspace, &command_id);
        self.write(move |tx, meta| {
            Box::pin(async move {
                if let Some(row) =
                    sql!(record::Entity::find_by_id(&id).one(tx)).map_err(database)?
                {
                    if row.node != target.node_id
                        || row.preparation_digest.as_ref() != Some(&digest)
                    {
                        return Err(conflict());
                    }
                    return snapshot(&row);
                }
                let total = weft_storage::ledger::charge(
                    meta.preparation_bytes,
                    preparation_json.len() as i64,
                    MAX_PREPARATION_BYTES as i64,
                )
                .map_err(ledger_error)?;
                let mut row = new_record(meta, target, command_id)?;
                row.preparation_digest = Some(digest);
                row.conversation_id = preparation.conversation_id();
                row.payload_state = json(&PayloadAvailability::Preparing)?;
                meta.preparation_bytes = total;
                let result = snapshot(&row)?;
                sql!(row.into_active_model().insert(tx)).map_err(database)?;
                sql!(
                    content::Model {
                        id,
                        preparation: Some(preparation_json),
                        payload: None
                    }
                    .into_active_model()
                    .insert(tx)
                )
                .map_err(database)?;
                Ok(result)
            })
        })
        .await
    }

    /// Freeze the first successful preparation's exact canonical envelope. Once
    /// sealed, a replay never consults a latest body snapshot to rebuild it.
    pub async fn finish_prepare(&self, envelope: CommandEnvelope) -> Result<OutboxEntry> {
        check_target(&self.workspace, &envelope.identity.target)?;
        envelope.validate()?;
        let payload = envelope.to_relay()?.payload;
        let id = key(&self.workspace, &envelope.identity.command_id);
        self.write(move |tx, meta| {
            Box::pin(async move {
                let mut row = sql!(record::Entity::find_by_id(&id).one(tx))
                    .map_err(database)?
                    .ok_or_else(missing)?;
                matches(&row, &envelope.identity)?;
                let state: PayloadAvailability = decode(&row.payload_state)?;
                if state != PayloadAvailability::Preparing {
                    // A withdrawal may release an unfinished preparation. It still
                    // accepts the exact supplied identity solely for reconciliation.
                    if row.withdrawal_requested && row.digest.is_none() {
                        return Err(ConnectError::failed_precondition(
                            "preparation was withdrawn",
                        ));
                    }
                    if row.digest.as_ref() != Some(&envelope.identity.digest) {
                        return Err(conflict());
                    }
                    return snapshot(&row);
                }
                let mut content = content(tx, id).await?;
                let original = content.preparation.as_deref().ok_or_else(schema_error)?;
                if row.preparation_digest.as_deref()
                    != Some(blake3::hash(original.as_bytes()).as_bytes().as_slice())
                {
                    return Err(schema_error());
                }
                let preparation = from_stored(original)?;
                preparation.matches(&envelope)?;
                if !envelope.payload.command.retain_payload() {
                    return Err(conflict());
                }
                // Release the preparation and charge only the canonical envelope
                // in this same transaction; their budgets remain independent.
                meta.preparation_bytes = weft_storage::ledger::charge(
                    meta.preparation_bytes,
                    -(original.len() as i64),
                    MAX_PREPARATION_BYTES as i64,
                )
                .map_err(ledger_error)?;
                content.preparation = None;
                row.digest = Some(envelope.identity.digest);
                row.conversation_id = Some(envelope.payload.conversation_id);
                if row.withdrawal_requested {
                    row.payload_state = json(&PayloadAvailability::Released)?;
                    sql!(content::Entity::delete_by_id(&row.id).exec(tx)).map_err(database)?;
                } else {
                    charge_payload(meta, payload.len())?;
                    content.payload = Some(payload);
                    row.payload_state = json(&PayloadAvailability::Retained)?;
                    sql!(content.into_active_model().reset_all().update(tx)).map_err(database)?;
                }
                save(tx, meta, row).await
            })
        })
        .await
    }

    /// Persist an already formed envelope. Responses governed by retain_payload
    /// never enter the content table, even temporarily inside this transaction.
    pub async fn enqueue(&self, envelope: CommandEnvelope) -> Result<OutboxEntry> {
        check_target(&self.workspace, &envelope.identity.target)?;
        envelope.validate()?;
        let retained = envelope.payload.command.retain_payload();
        let payload = if retained {
            Some(envelope.to_relay()?.payload)
        } else {
            None
        };
        let id = key(&self.workspace, &envelope.identity.command_id);
        let conversation_id = envelope.payload.conversation_id;
        let identity = envelope.identity;
        // No answer/token/approval payload is captured by the owned SQL closure.
        self.write(move |tx, meta| {
            Box::pin(async move {
                if let Some(row) =
                    sql!(record::Entity::find_by_id(&id).one(tx)).map_err(database)?
                {
                    matches(&row, &identity)?;
                    if row.digest.is_none() {
                        return Err(conflict());
                    }
                    return snapshot(&row);
                }
                let mut row = new_record(meta, identity.target, identity.command_id)?;
                row.digest = Some(identity.digest);
                row.conversation_id = Some(conversation_id);
                row.payload_state = json(&if retained {
                    PayloadAvailability::Retained
                } else {
                    PayloadAvailability::NotRetained
                })?;
                if let Some(payload) = payload {
                    charge_payload(meta, payload.len())?;
                    sql!(
                        content::Model {
                            id,
                            preparation: None,
                            payload: Some(payload)
                        }
                        .into_active_model()
                        .insert(tx)
                    )
                    .map_err(database)?;
                }
                let result = snapshot(&row)?;
                sql!(row.into_active_model().insert(tx)).map_err(database)?;
                Ok(result)
            })
        })
        .await
    }
}
