use aster_codex::{TurnTarget, protocol::TurnStatus};
use aster_core::conversation::{
    ConversationError, SourceEvent, TurnChange, TurnContent, TurnStatus as BodyStatus,
};

use super::{
    dispatch::Completion,
    worker::{Worker, conversation_error, own},
};
use crate::{
    command::*,
    persistence::{decode, receipt, session},
};

/// Only failures of supplied content are isolated. Schema, sequence, identity,
/// unavailable storage and uncertain writes retain the supervisor failure path.
pub(super) fn rejection(error: &ConversationError) -> Option<&'static str> {
    match error {
        ConversationError::Capacity => Some("ResourceExhausted"),
        ConversationError::Invalid(_) | ConversationError::Terminal => Some("InvalidArgument"),
        _ => None,
    }
}

impl Worker {
    pub(super) async fn publication_failed(&mut self, session: &session::Model) -> Result<bool> {
        let command = self
            .repository
            .get(session.active_command.as_deref().ok_or_else(schema)?)
            .await?
            .ok_or_else(schema)?;
        Ok(receipt(&command)?.failure == Some(CommandFailure::Publication))
    }

    pub(super) async fn fail_output(
        &mut self,
        session: &session::Model,
        reason: &'static str,
        terminal: bool,
    ) -> Result<()> {
        if self.publication_failed(session).await? {
            if terminal {
                self.output_terminal(session).await?;
            }
            return Ok(());
        }
        let mut session = session.clone();
        if session.assistant_item_id.is_none() {
            session.assistant_item_id = Some(self.ensure_assistant(&session).await?.key.item_id);
        }
        let item = session.assistant_item_id.as_deref().ok_or_else(schema)?;
        let snapshot = self
            .conversations
            .read_turn(item)
            .await
            .map_err(conversation_error)?;
        let TurnContent::Ready(current) = snapshot.content else {
            // An incomplete/uncertain body write cannot be discarded as if its
            // suffix were known not to have committed.
            return Err(schema());
        };
        if current.status.is_terminal() {
            return Err(schema());
        }
        let source = snapshot.record.source.ok_or_else(schema)?;
        let event = SourceEvent {
            event_id: format!("aster.failure:{}", current.next_sequence),
            source: source.clone(),
            sequence: current.next_sequence,
            changes: vec![TurnChange::Finish {
                status: BodyStatus::Failed,
                error: Some(reason.into()),
            }],
        };
        self.repository
            .fail_publication(&session, &event, terminal)
            .await?;
        if !terminal
            && !self.stopping
            && session.generation.as_deref().map(decode).transpose()?
                == Some(self.codex.generation())
            && self.calls.len() < aster_codex::MAX_PENDING_REQUESTS
        {
            // The durable Publication/Unknown fact precedes this single owned
            // interrupt. Recovery never automatically resends it.
            let pending = own(self.codex.turn_interrupt(TurnTarget {
                generation: self.codex.generation(),
                thread_id: source.thread_id,
                turn_id: source.turn_id,
            }));
            self.calls.push(Box::pin(async move {
                Completion::PublicationInterrupt {
                    result: pending.await.map(|_| ()),
                }
            }));
        }
        Ok(())
    }

    pub(super) async fn output_terminal(&mut self, session: &session::Model) -> Result<()> {
        self.repository
            .status(
                session.active_command.as_deref().ok_or_else(schema)?,
                CommandStatus::Failed,
                Some(CommandFailure::Publication),
                true,
            )
            .await?;
        self.resolve_turn_requests(session).await
    }

    pub(super) async fn failed_readback(
        &mut self,
        session: &session::Model,
        status: TurnStatus,
    ) -> Result<bool> {
        if !self.publication_failed(session).await? {
            return Ok(false);
        }
        if status != TurnStatus::InProgress {
            self.output_terminal(session).await?;
        }
        Ok(true)
    }
}
