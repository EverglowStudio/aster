//! Answers exist only in a bounded, single-lease memory window.
use super::*;
use aster_client::execution::facts::wire as facts_wire;
use aster_codex::protocol::ServerRequest;
use tokio::sync::OwnedSemaphorePermit;
use weft_core::relay::RelayCommand;

pub(super) struct ResponseRequest {
    pub envelope: CommandEnvelope,
    pub cancelled: CancellationToken,
    pub slot: Arc<OwnedSemaphorePermit>,
    pub reply: oneshot::Sender<Result<CommandReceipt>>,
}
impl ResponseRequest {
    pub fn reject(self, error: ConnectError) {
        self.cancelled.cancel();
        let _ = self.reply.send(Err(error));
    }
}
pub(super) struct QueuedResponse {
    pub value: VolatileResponse,
    pub cancelled: CancellationToken,
    // Both the queued payload and its pending completion retain the same slot.
    pub _slot: Arc<OwnedSemaphorePermit>,
}
pub(super) struct PendingResponse {
    identity: RelayCommand,
    conversation_id: String,
    envelope: Option<CommandEnvelope>,
    cancelled: CancellationToken,
    reply: oneshot::Sender<Result<CommandReceipt>>,
    slot: Arc<OwnedSemaphorePermit>,
}
impl Worker {
    pub(super) fn prune_responses(&mut self) {
        if let Some(active) = &mut self.active {
            active.pending.retain(|_, pending| {
                !pending.cancelled.is_cancelled() && !pending.reply.is_closed()
            });
        }
    }
    pub(super) fn clear_responses(&mut self, error: ConnectError) {
        if let Some(active) = &mut self.active {
            for (_, pending) in std::mem::take(&mut active.pending) {
                pending.cancelled.cancel();
                let _ = pending.reply.send(Err(error.clone()));
            }
        }
    }
    pub(super) async fn queue_response(&mut self, request: ResponseRequest) -> Result<()> {
        let result =
            async {
                self.refresh().await?;
                facts_wire::validate_response(&request.envelope)?;
                if request.envelope.identity.target != self.target {
                    return Err(ConnectError::permission_denied("response target mismatch"));
                }
                if request.cancelled.is_cancelled() || request.reply.is_closed() {
                    return Err(ConnectError::canceled("response observer ended"));
                }
                let active = self.active.as_mut().ok_or_else(stale)?;
                let live = active.observation.as_ref().ok_or_else(stale)?;
                validate_live_response(&request.envelope, &active.lease, live)?;
                if active.pending.values().any(|pending| {
                    pending.identity.command_id == request.envelope.identity.command_id
                }) {
                    return Err(conflict());
                }
                active.next_response = active.next_response.checked_add(1).ok_or_else(capacity)?;
                facts_wire::incarnation(active.next_response)?;
                Ok(active.next_response)
            }
            .await;
        let delivery_id = match result {
            Ok(id) => id,
            Err(error) => return respond(request.reply, Err(error)),
        };
        let active = self.active.as_mut().ok_or_else(stale)?;
        let identity = request.envelope.identity.clone();
        let conversation_id = request.envelope.payload.conversation_id.clone();
        // The stream queue holds only identifiers. Ending a lease drops every
        // undelivered answer here even if the network stream is backpressured.
        if let Err(error) = active.responses.try_send(delivery_id) {
            let error = match error {
                mpsc::error::TrySendError::Full(_) => capacity(),
                mpsc::error::TrySendError::Closed(_) => stale(),
            };
            return respond(request.reply, Err(error));
        }
        active.pending.insert(
            delivery_id,
            PendingResponse {
                identity,
                conversation_id,
                envelope: Some(request.envelope),
                cancelled: request.cancelled,
                reply: request.reply,
                slot: request.slot,
            },
        );
        Ok(())
    }
    pub(super) async fn take_response(
        &mut self,
        lease: PublisherLease,
        delivery_id: u64,
    ) -> Result<Option<QueuedResponse>> {
        self.current(&lease).await?;
        let Some(pending) = self
            .active
            .as_mut()
            .and_then(|active| active.pending.get_mut(&delivery_id))
        else {
            return Ok(None);
        };
        let Some(envelope) = pending.envelope.take() else {
            return Ok(None);
        };
        Ok(Some(QueuedResponse {
            value: VolatileResponse {
                delivery_id,
                envelope,
            },
            cancelled: pending.cancelled.clone(),
            _slot: pending.slot.clone(),
        }))
    }
    pub(super) async fn complete_response(
        &mut self,
        lease: PublisherLease,
        delivery_id: u64,
        result: Result<CommandReceipt>,
    ) -> Result<()> {
        self.current(&lease).await?;
        let pending = self
            .active
            .as_ref()
            .and_then(|active| active.pending.get(&delivery_id))
            .ok_or_else(stale)?;
        if pending.cancelled.is_cancelled() || pending.reply.is_closed() {
            self.active
                .as_mut()
                .ok_or_else(stale)?
                .pending
                .remove(&delivery_id);
            return Err(stale());
        }
        if pending.envelope.is_some() {
            return Err(stale());
        }
        if let Ok(receipt) = &result {
            facts_wire::validate_receipt(receipt)?;
            if receipt.command_id != pending.identity.command_id
                || receipt.digest != pending.identity.digest
                || receipt.conversation_id.as_deref() != Some(pending.conversation_id.as_str())
            {
                return Err(conflict());
            }
            // Completion never writes a receipt. Only a normal publisher commit
            // can make the real owner's identity and result visible here.
            let fact = self
                .repository
                .query(receipt.command_id.clone())
                .await?
                .ok_or_else(stale)?;
            if fact.receipt.digest != receipt.digest
                || fact.receipt.accepted_sequence != receipt.accepted_sequence
                || fact.receipt.revision < receipt.revision
                || (fact.receipt.revision == receipt.revision && fact.receipt != *receipt)
            {
                return Err(conflict());
            }
        }
        self.current(&lease).await?;
        let pending = self
            .active
            .as_mut()
            .and_then(|active| active.pending.remove(&delivery_id))
            .ok_or_else(stale)?;
        let _ = pending.reply.send(result);
        Ok(())
    }
}

fn validate_live_response(
    envelope: &CommandEnvelope,
    lease: &PublisherLease,
    live: &ExecutionObservation,
) -> Result<()> {
    if live.incarnation_revision != lease.incarnation_revision
        || live.generation != lease.generation
        || live.state.closed
        || live.state.failure.is_some()
    {
        return Err(stale());
    }
    let (token, kind) = match &envelope.payload.command {
        Command::RespondInput { token, .. } => (token, 3),
        Command::RespondApproval { token, response } => (
            token,
            match response {
                ApprovalResponse::Command(_) => 0,
                ApprovalResponse::FileChange(_) => 1,
                ApprovalResponse::Permissions(_) => 2,
            },
        ),
        _ => return Err(invalid("volatile response command")),
    };
    if token.generation != lease.generation
        || !live.requests.iter().any(|request| {
            request.token == *token
                && request.conversation_id == envelope.payload.conversation_id
                && !request.responding
                && matches!(
                    (kind, request.request.as_ref()),
                    (0, ServerRequest::CommandApproval(_))
                        | (1, ServerRequest::FileChangeApproval(_))
                        | (2, ServerRequest::PermissionsApproval(_))
                        | (3, ServerRequest::UserInput(_))
                )
        })
    {
        return Err(stale());
    }
    Ok(())
}
