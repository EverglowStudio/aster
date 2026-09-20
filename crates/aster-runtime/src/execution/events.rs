use aster_codex::{Event, protocol::*};
use aster_core::conversation::{SourceEvent, SourceTurn, TurnContent, TurnRecord};
use weft_core::ConnectError;

use super::{
    MAX_LIVE_REQUEST_BYTES, MAX_LIVE_REQUESTS, PendingRequest,
    worker::{LiveRequest, Worker, conversation_error, request_size},
};
use crate::{
    codex_events::normalize_event,
    command::*,
    persistence::{decode, receipt, session},
};

impl Worker {
    pub async fn event(&mut self, event: Event) -> Result<()> {
        if event.generation() != self.codex.generation() {
            return Ok(());
        }
        match &event {
            Event::ServerRequest { token, request, .. } => {
                let Some(session) = self
                    .source_session(&token.thread_id, &token.turn_id)
                    .await?
                else {
                    return Ok(());
                };
                if self.request_index(token).is_some() {
                    return Ok(());
                }
                let bytes = request_size(request)?;
                if self.requests.len() >= MAX_LIVE_REQUESTS
                    || self.requests.iter().map(|r| r.bytes).sum::<usize>() + bytes
                        > MAX_LIVE_REQUEST_BYTES
                {
                    return Err(capacity());
                }
                let kind = match request.as_ref() {
                    ServerRequest::CommandApproval(_) => "command",
                    ServerRequest::FileChangeApproval(_) => "file_change",
                    ServerRequest::PermissionsApproval(_) => "permissions",
                    ServerRequest::UserInput(_) => "input",
                };
                self.repository
                    .request(&session.conversation_id, token, kind)
                    .await?;
                if let Some(command) = &session.active_command {
                    self.repository
                        .status(command, CommandStatus::WaitingForUser, None, false)
                        .await?;
                }
                self.requests.push(LiveRequest {
                    view: PendingRequest {
                        conversation_id: session.conversation_id,
                        token: token.clone(),
                        request: request.clone(),
                        responding: false,
                    },
                    bytes,
                    response_command: None,
                    resolved: false,
                });
                return Ok(());
            }
            Event::Notification {
                notification: Notification::ServerRequestResolved(value),
                ..
            } => {
                let tokens: Vec<_> = self
                    .requests
                    .iter()
                    .filter(|r| {
                        r.view.token.thread_id == value.thread_id
                            && r.view.token.request_id == value.request_id
                    })
                    .map(|r| r.view.token.clone())
                    .collect();
                for token in tokens {
                    self.resolved(&token).await?;
                }
                return Ok(());
            }
            Event::UnsupportedRequest { .. } => return Ok(()),
            _ => {}
        }
        let Event::Notification { notification, .. } = &event else {
            return Ok(());
        };
        if let Notification::Other { method, params } = notification
            && method == "turn/plan/updated"
            && (params
                .get("threadId")
                .and_then(serde_json::Value::as_str)
                .is_none()
                || params
                    .get("turnId")
                    .and_then(serde_json::Value::as_str)
                    .is_none())
        {
            return Err(invalid("turn plan source"));
        }
        let Some((thread, turn)) = event_source(notification) else {
            return Ok(());
        };
        let Some(session) = self.source_session(thread, turn).await? else {
            return Ok(());
        };
        if let Notification::Error(error) = notification {
            if !error.will_retry
                && let Some(command) = &session.active_command
            {
                // A diagnostic alone is not turn/completed. Hold its slot until
                // a real terminal fact or public readback resolves the outcome.
                self.repository
                    .status(
                        command,
                        CommandStatus::OutcomeUnknown,
                        Some(CommandFailure::ProcessLost),
                        false,
                    )
                    .await?;
            }
            return Ok(());
        }
        let record = self.ensure_assistant(&session).await?;
        self.publish_event(&session, &record, &event, false).await?;
        if let Notification::ItemCompleted(item) = notification {
            let tokens: Vec<_> = self
                .requests
                .iter()
                .filter(|r| {
                    r.view.token.thread_id == item.thread_id
                        && r.view.token.turn_id == item.turn_id
                        && r.view.token.item_id == item.item.id
                })
                .map(|r| r.view.token.clone())
                .collect();
            for token in tokens {
                self.resolved(&token).await?;
            }
        }
        Ok(())
    }

    async fn source_session(&mut self, thread: &str, turn: &str) -> Result<Option<session::Model>> {
        let Some(session) = self.repository.by_thread(thread).await? else {
            return Ok(None);
        };
        if session.active_command.is_none()
            || session.turn_id.as_deref().is_some_and(|id| id != turn)
        {
            return Ok(None);
        }
        if session.turn_id.is_none() {
            // Only a live dispatch can acquire its first source turn. An old
            // ambiguous start cannot use resume notifications to guess an ID.
            let command = self
                .repository
                .get(session.active_command.as_deref().ok_or_else(schema)?)
                .await?
                .ok_or_else(schema)?;
            if !matches!(
                CommandStatus::parse(&command.status)?,
                CommandStatus::Dispatching | CommandStatus::OutcomeUnknown
            ) || command.generation.as_deref().map(decode).transpose()?
                != Some(self.codex.generation())
            {
                return Ok(None);
            }
            // A terminal RPC can overtake this queue. Its retained receipt
            // prevents the old source from acquiring the next active command.
            return self
                .repository
                .try_bind_turn(
                    &session.conversation_id,
                    turn.into(),
                    self.codex.generation(),
                )
                .await;
        }
        Ok(Some(session))
    }

    pub async fn ensure_assistant(&mut self, session: &session::Model) -> Result<TurnRecord> {
        if let Some(item) = &session.assistant_item_id {
            return self
                .conversations
                .turn(item)
                .await
                .map_err(conversation_error);
        }
        let turn = self
            .conversations
            .begin_assistant(
                &session.conversation_id,
                session.input_item_id.clone().ok_or_else(schema)?,
                SourceTurn {
                    thread_id: session.thread_id.clone().ok_or_else(schema)?,
                    turn_id: session.turn_id.clone().ok_or_else(schema)?,
                },
            )
            .await
            .map_err(conversation_error)?;
        let record = turn.snapshot.record;
        self.repository
            .assistant(&session.conversation_id, record.key.item_id.clone())
            .await?;
        Ok(record)
    }

    async fn publish_event(
        &mut self,
        session: &session::Model,
        record: &TurnRecord,
        event: &Event,
        readback: bool,
    ) -> Result<()> {
        // No newer event is normalized until every older saved intent is ACKed.
        // This also handles a crash after the body transaction committed but
        // before deletion of its outbox row.
        self.publish_pending().await?;
        let snapshot = self
            .conversations
            .read_turn(&record.key.item_id)
            .await
            .map_err(conversation_error)?;
        let TurnContent::Ready(current) = snapshot.content else {
            return Err(ConnectError::failed_precondition(
                "execution publication is not ready",
            ));
        };
        if current.status.is_terminal() {
            return Ok(());
        }
        let Some(mut source) = normalize_event(record, &current, current.next_sequence, event)
            .map_err(conversation_error)?
        else {
            return Ok(());
        };
        if readback {
            source.event_id = format!("readback:{}", uuid::Uuid::new_v4());
        }
        let terminal = terminal_status(event);
        let mut session = session.clone();
        session.assistant_item_id = Some(record.key.item_id.clone());
        self.repository
            .stage_event(&session, &source, terminal)
            .await?;
        self.publish_pending().await
    }

    pub async fn publish_pending(&mut self) -> Result<()> {
        // At most one bounded event body is materialized by each SQL read.
        // MutateItemBody owns a separate transaction from stage_event/published.
        for _ in 0..MAX_PUBLICATIONS {
            let Some(intent) = self.repository.publications().await?.into_iter().next() else {
                return Ok(());
            };
            let source: SourceEvent = decode(&intent.event)?;
            self.conversations
                .publish_events(&intent.item_id, std::slice::from_ref(&source))
                .await
                .map_err(conversation_error)?;
            self.repository.published(&intent.id).await?;
            if intent.terminal_status.is_some() {
                let tokens: Vec<_> = self
                    .requests
                    .iter()
                    .filter(|r| {
                        r.view.token.thread_id == source.source.thread_id
                            && r.view.token.turn_id == source.source.turn_id
                    })
                    .map(|r| r.view.token.clone())
                    .collect();
                for token in tokens {
                    self.resolved(&token).await?;
                }
            }
        }
        if !self.repository.publications().await?.is_empty() {
            return Err(capacity());
        }
        Ok(())
    }

    async fn resolved(&mut self, token: &ServerRequestToken) -> Result<()> {
        let Some(index) = self.request_index(token) else {
            return Ok(());
        };
        if self.requests[index].resolved {
            return Ok(());
        }
        let conversation = self.requests[index].view.conversation_id.clone();
        let response = self.requests[index].response_command.clone();
        self.repository.resolve_request(token).await?;
        let mut await_writer = false;
        if let Some(command) = response {
            let fact = self.repository.get(&command).await?.ok_or_else(schema)?;
            match CommandStatus::parse(&fact.status)? {
                CommandStatus::AwaitingResolution => {
                    self.repository
                        .status(&command, CommandStatus::Completed, None, false)
                        .await?
                }
                CommandStatus::Dispatching => await_writer = true,
                _ => {}
            }
        }
        // Resolution can overtake the owned write future. Keep the two facts
        // separate until that future says whether any response was written.
        if await_writer {
            self.requests[index].resolved = true;
        } else {
            self.requests.remove(index);
        }
        if !self
            .requests
            .iter()
            .any(|r| !r.resolved && r.view.conversation_id == conversation)
            && let Some(session) = self.repository.session(&conversation).await?
            && let Some(command) = session.active_command
        {
            self.repository
                .status(&command, CommandStatus::Running, None, false)
                .await?;
        }
        Ok(())
    }

    pub async fn reconciled(&mut self, conversation: &str, thread: Thread) -> Result<()> {
        let session = self
            .repository
            .session(conversation)
            .await?
            .ok_or_else(schema)?;
        if session.thread_id.as_ref() != Some(&thread.id) {
            return Err(conflict());
        }
        // An idle registry may be safely resumed, but an unknown start without
        // a durable turn identity remains unknown. Never guess the newest turn.
        if session.active_command.is_some()
            && let Some(turn_id) = &session.turn_id
            && let Some(turn) = thread.turns.into_iter().find(|turn| &turn.id == turn_id)
        {
            self.readback_turn(conversation, turn).await?;
        }
        Ok(())
    }

    pub async fn readback_turn(&mut self, conversation: &str, turn: Turn) -> Result<()> {
        let Some(session) = self.repository.session(conversation).await? else {
            return Ok(());
        };
        let Some(command) = session.active_command.as_deref() else {
            return Ok(());
        };
        if session.turn_id.as_ref() != Some(&turn.id) {
            return Err(conflict());
        }
        let Some(command) = self.repository.get(command).await? else {
            return Err(schema());
        };
        if receipt(&command)?.status.terminal() {
            return Ok(());
        }
        let record = self.ensure_assistant(&session).await?;
        let thread_id = session.thread_id.clone().ok_or_else(schema)?;
        if turn.status == TurnStatus::InProgress {
            for item in turn.items {
                let event = Event::Notification {
                    generation: self.codex.generation(),
                    sequence: 1,
                    notification: Notification::ItemStarted(ItemNotification {
                        thread_id: thread_id.clone(),
                        turn_id: turn.id.clone(),
                        item,
                        fields: Fields::new(),
                    }),
                };
                self.publish_event(&session, &record, &event, true).await?;
            }
            self.repository
                .bind_turn(conversation, turn.id, self.codex.generation())
                .await?;
        } else {
            let event = Event::Notification {
                generation: self.codex.generation(),
                sequence: 1,
                notification: Notification::TurnCompleted(TurnNotification { thread_id, turn }),
            };
            self.publish_event(&session, &record, &event, true).await?;
        }
        Ok(())
    }
}

fn terminal_status(event: &Event) -> Option<CommandStatus> {
    match event {
        Event::Notification {
            notification: Notification::TurnCompleted(value),
            ..
        } => match value.turn.status {
            TurnStatus::Completed => Some(CommandStatus::Completed),
            TurnStatus::Interrupted => Some(CommandStatus::Cancelled),
            TurnStatus::Failed => Some(CommandStatus::Failed),
            TurnStatus::InProgress => None,
        },
        _ => None,
    }
}

fn event_source(notification: &Notification) -> Option<(&str, &str)> {
    match notification {
        Notification::TurnStarted(value) | Notification::TurnCompleted(value) => {
            Some((&value.thread_id, &value.turn.id))
        }
        Notification::ItemStarted(value) | Notification::ItemCompleted(value) => {
            Some((&value.thread_id, &value.turn_id))
        }
        Notification::AgentMessageDelta(value)
        | Notification::ReasoningTextDelta(value)
        | Notification::ReasoningSummaryDelta(value)
        | Notification::PlanDelta(value)
        | Notification::CommandOutputDelta(value)
        | Notification::FileChangeOutputDelta(value) => {
            Some((&value.context.thread_id, &value.context.turn_id))
        }
        Notification::Error(value) => Some((&value.thread_id, &value.turn_id)),
        Notification::Other { method, params } if method == "turn/plan/updated" => Some((
            params.get("threadId")?.as_str()?,
            params.get("turnId")?.as_str()?,
        )),
        _ => None,
    }
}
