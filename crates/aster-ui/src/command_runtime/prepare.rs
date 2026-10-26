use super::*;
use aster_client::{
    execution::command::{Command, CommandEnvelope, CommandPayload, InputReference},
    outgoing::{OutboxLoad, Preparation},
};
use aster_core::conversation::{ConversationError, ConversationResult};
use std::collections::btree_map::Entry;
use weft_core::ErrorCode;

pub(super) async fn finish(
    inner: &worker::Inner,
    id: String,
    preparation: Preparation,
) -> Result<()> {
    let envelope = match build(inner, &id, preparation).await {
        Ok(envelope) => envelope,
        Err(error) => {
            if let Some(code) = rejection(&error) {
                inner
                    .store
                    .fail_prepare(&id, code)
                    .await
                    .map_err(UiError::write)?;
                inner.changed();
                return Ok(());
            }
            return Err(crate::commands::preparation_write(error));
        }
    };
    match inner.store.finish_prepare(envelope).await {
        Ok(_) => inner.changed(),
        Err(error) => {
            // A withdrawal committed while core was preparing wins.
            let withdrawn = inner
                .store
                .query(&id)
                .await?
                .is_some_and(|entry| entry.withdraw_requested);
            if error.code == ErrorCode::FailedPrecondition && withdrawn {
                return Ok(());
            }
            // Only the envelope budget is a local rejection here. A schema or
            // identity failure in the outbox is a supervision failure.
            if error.code == ErrorCode::ResourceExhausted {
                inner
                    .store
                    .fail_prepare(&id, error.code)
                    .await
                    .map_err(UiError::write)?;
                inner.changed();
            } else {
                return Err(UiError::write(error));
            }
        }
    }
    Ok(())
}

fn rejection(error: &ConversationError) -> Option<ErrorCode> {
    match error {
        // Core turns failed validation of persisted metadata/body into DataLoss
        // with the original source. Only operation validation reaches this arm.
        ConversationError::Invalid(_) => Some(ErrorCode::InvalidArgument),
        ConversationError::Capacity => Some(ErrorCode::ResourceExhausted),
        ConversationError::WrongWriter => Some(ErrorCode::PermissionDenied),
        ConversationError::Conflict => Some(ErrorCode::Aborted),
        ConversationError::Platform(error)
            if matches!(
                error.code,
                ErrorCode::InvalidArgument
                    | ErrorCode::ResourceExhausted
                    | ErrorCode::NotFound
                    | ErrorCode::PermissionDenied
                    | ErrorCode::AlreadyExists
                    | ErrorCode::Aborted
            ) =>
        {
            Some(error.code)
        }
        _ => None,
    }
}

async fn build(
    inner: &worker::Inner,
    id: &str,
    preparation: Preparation,
) -> ConversationResult<CommandEnvelope> {
    // Only the serial worker prepares bodies. Recovery replays the original
    // persisted arguments with core's original idempotency key.
    let payload = match preparation {
        Preparation::CreateTask {
            title,
            project_id,
            model,
        } => {
            let value = inner
                .conversations
                .create_conversation(id, title, project_id, inner.target.node_id.clone())
                .await?;
            CommandPayload {
                conversation_id: value.conversation.item_id,
                command: Command::CreateTask { model },
            }
        }
        Preparation::Send {
            conversation_id,
            cause_item_id,
            text,
            document_ids,
        } => {
            let input = input(inner, id, &conversation_id, cause_item_id, text).await?;
            CommandPayload {
                conversation_id,
                command: Command::Send {
                    input,
                    document_ids,
                },
            }
        }
        Preparation::Steer {
            conversation_id,
            cause_item_id,
            text,
            target,
        } => {
            let input = input(inner, id, &conversation_id, cause_item_id, text).await?;
            CommandPayload {
                conversation_id,
                command: Command::Steer { input, target },
            }
        }
    };
    Ok(CommandEnvelope::new(
        inner.target.workspace_id.clone(),
        inner.target.node_id.clone(),
        id.into(),
        payload,
    )?)
}

async fn input(
    inner: &worker::Inner,
    id: &str,
    conversation_id: &str,
    cause_item_id: Option<String>,
    text: String,
) -> ConversationResult<InputReference> {
    let conversation = inner.conversations.conversation(conversation_id).await?;
    if conversation.execution_node_id != inner.target.node_id {
        return Err(ConversationError::WrongWriter);
    }
    let value = inner
        .conversations
        .submit_input(id, conversation_id, cause_item_id, text)
        .await?;
    Ok(InputReference {
        item_id: value.turn.snapshot.record.key.item_id,
        version: value.turn.snapshot.state.applied_version,
        text_digest: value.text_digest,
    })
}

pub(super) async fn control(
    inner: &worker::Inner,
    command_id: String,
    conversation_id: String,
    command: Command,
) -> Result<OutboxEntry> {
    let envelope = CommandEnvelope::new(
        inner.target.workspace_id.clone(),
        inner.target.node_id.clone(),
        command_id.clone(),
        CommandPayload {
            conversation_id,
            command,
        },
    )?;
    let retained = envelope.payload.command.retain_payload();
    // A response can exist only in this bounded immediate window. There is no
    // memory backlog while offline and no response reconstruction after reopen.
    let live = inner.snapshot().live;
    let permit = if !retained && live.is_some() {
        Some(
            inner
                .response_slots
                .clone()
                .try_acquire_owned()
                .map_err(|_| {
                    UiError::new("ResourceExhausted", "immediate response window is full")
                })?,
        )
    } else {
        None
    };
    let entry = inner
        .store
        .enqueue(envelope.clone())
        .await
        .map_err(UiError::write)?;
    if let (Some(live), Some(permit)) = (live, permit)
        && entry.delivery == DeliveryState::Pending
        && entry.owner.is_none()
        && !entry.withdraw_requested
        && inner
            .route
            .current()
            .is_some_and(|lease| lease.generation == live.route_generation)
        && response_is_live(&live, &envelope)
        && let Entry::Vacant(slot) = inner.responses.lock().unwrap().entry(command_id)
    {
        slot.insert(worker::Response {
            envelope: Box::new(envelope),
            generation: live.route_generation,
            _permit: permit,
        });
    }
    inner.changed();
    inner.wake.notify_one();
    Ok(entry)
}

pub(super) struct Payload {
    pub envelope: Box<CommandEnvelope>,
    pub _permit: Option<tokio::sync::OwnedSemaphorePermit>,
}

pub(super) fn response_is_live(live: &RuntimeLive, envelope: &CommandEnvelope) -> bool {
    let token = match &envelope.payload.command {
        Command::RespondApproval { token, .. } | Command::RespondInput { token, .. } => token,
        _ => return false,
    };
    token.generation == live.observation.generation
        && live.observation.requests.iter().any(|request| {
            request.token == *token
                && request.conversation_id == envelope.payload.conversation_id
                && !request.responding
        })
}

pub(super) async fn envelope(
    inner: &worker::Inner,
    lease: &weft_core::peer::RouteLease,
    entry: &OutboxEntry,
) -> Result<Option<Payload>> {
    match inner.store.load(&entry.command_id).await? {
        OutboxLoad::Prepared(envelope) => Ok(Some(Payload {
            envelope,
            _permit: None,
        })),
        OutboxLoad::PayloadUnavailable => Ok(inner
            .responses
            .lock()
            .unwrap()
            .remove(&entry.command_id)
            .filter(|response| response.generation == lease.generation)
            .map(|response| Payload {
                envelope: response.envelope,
                _permit: Some(response._permit),
            })),
        OutboxLoad::Preparing(_) | OutboxLoad::WithdrawalRequested => Ok(None),
    }
}
