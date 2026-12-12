use aster_codex::{Event, protocol::*};
use aster_core::conversation::{
    MAX_EVENT_BATCH, MAX_PUBLICATION_STEPS, SourceEvent, SourceTurn, TurnChange, TurnContent,
    TurnProjection, TurnRecord,
};
use weft_core::ConnectError;

use super::{
    MAX_LIVE_REQUEST_BYTES, MAX_LIVE_REQUESTS, PendingRequest,
    publication_failure::rejection,
    worker::{LiveRequest, Worker, conversation_error, request_size},
};
use crate::{
    codex_events::normalize_event,
    command::*,
    persistence::{append_only, decode, receipt, session},
};

/// Only normalized appends are retained here, never raw adapter notifications.
/// Entry/block structure stays unchanged throughout this bounded batch, so the
/// original normalizer can use one committed projection without losing deltas.
pub(super) struct AppendBatch {
    session: session::Model,
    record: TurnRecord,
    current: TurnProjection,
    events: Vec<SourceEvent>,
    bytes: usize,
}

impl AppendBatch {
    fn accepts(&self, event: &Event) -> bool {
        let Event::Notification { notification, .. } = event else {
            return false;
        };
        matches!(
            notification,
            Notification::AgentMessageDelta(_)
                | Notification::ReasoningTextDelta(_)
                | Notification::ReasoningSummaryDelta(_)
                | Notification::PlanDelta(_)
                | Notification::CommandOutputDelta(_)
                | Notification::FileChangeOutputDelta(_)
        ) && event_source(notification)
            == self
                .record
                .source
                .as_ref()
                .map(|source| (source.thread_id.as_str(), source.turn_id.as_str()))
    }

    fn push(&mut self, source: SourceEvent) -> Result<bool> {
        let [
            TurnChange::AppendText {
                entry_id, block_id, ..
            },
        ] = source.changes.as_slice()
        else {
            return Ok(false);
        };
        if !self.current.entries.iter().any(|entry| {
            entry.entry_id == *entry_id
                && entry.blocks.iter().any(|block| block.block_id == *block_id)
        }) {
            return Ok(false);
        }
        let bytes =
            bounded_encode(&source, weft_core::items::MAX_ITEM_BODY_PROJECTION_BYTES)?.len();
        if self.full() || self.bytes + bytes > weft_core::items::MAX_ITEM_BODY_PROJECTION_BYTES {
            return Ok(false);
        }
        self.bytes += bytes;
        self.events.push(source);
        Ok(true)
    }

    fn full(&self) -> bool {
        self.events.len() >= MAX_EVENT_BATCH.min(MAX_PUBLICATION_STEPS)
    }
}

impl Worker {
    pub async fn event(&mut self, event: Event) -> Result<()> {
        if let Some(batch) = &mut self.append_batch {
            let appended = if event.generation() == self.codex.generation() && batch.accepts(&event)
            {
                let sequence = batch
                    .current
                    .next_sequence
                    .checked_add(batch.events.len() as u64)
                    .ok_or_else(capacity)?;
                normalize_event(&batch.record, &batch.current, sequence, &event)
                    .map_err(conversation_error)
                    .and_then(|source| source.map_or(Ok(false), |source| batch.push(source)))
            } else {
                Ok(false)
            };
            match appended {
                Ok(true) => {
                    if batch.full() {
                        self.flush_appends().await?;
                    }
                    return Ok(());
                }
                Ok(false) => self.flush_appends().await?,
                Err(error) => {
                    let session = batch.session.clone();
                    let reason = match error.code {
                        weft_core::ErrorCode::ResourceExhausted => "ResourceExhausted",
                        weft_core::ErrorCode::InvalidArgument => "InvalidArgument",
                        _ => return Err(error),
                    };
                    self.flush_appends().await?;
                    self.fail_output(&session, reason, false).await?;
                    return self.publish_pending().await;
                }
            }
        }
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
                if self.publication_failed(&session).await? {
                    return Ok(());
                }
                if self.request_index(token).is_some() {
                    return Ok(());
                }
                let bytes = match request_size(request) {
                    Ok(bytes) => bytes,
                    Err(error) if error.code == weft_core::ErrorCode::ResourceExhausted => {
                        self.fail_output(&session, "ResourceExhausted", false)
                            .await?;
                        return self.publish_pending().await;
                    }
                    Err(error) => return Err(error),
                };
                if self.requests.len() >= MAX_LIVE_REQUESTS
                    || self.requests.iter().map(|r| r.bytes).sum::<usize>() + bytes
                        > MAX_LIVE_REQUEST_BYTES
                {
                    self.fail_output(&session, "ResourceExhausted", false)
                        .await?;
                    return self.publish_pending().await;
                }
                let kind = match request.as_ref() {
                    ServerRequest::CommandApproval(_) => "command",
                    ServerRequest::FileChangeApproval(_) => "file_change",
                    ServerRequest::PermissionsApproval(_) => "permissions",
                    ServerRequest::UserInput(_) => "input",
                };
                if let Err(error) = self
                    .repository
                    .request(&session.conversation_id, token, kind)
                    .await
                {
                    if error.code != weft_core::ErrorCode::ResourceExhausted {
                        return Err(error);
                    }
                    self.fail_output(&session, "ResourceExhausted", false)
                        .await?;
                    return self.publish_pending().await;
                }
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
        if self.publication_failed(&session).await? {
            if terminal_status(&event).is_some() {
                self.output_terminal(&session).await?;
            }
            return Ok(());
        }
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
        self.flush_appends().await?;
        // A new batch starts only after every older saved intent is ACKed.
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
        let terminal = terminal_status(event);
        let mut session = session.clone();
        session.assistant_item_id = Some(record.key.item_id.clone());
        let mut source = match normalize_event(record, &current, current.next_sequence, event) {
            Ok(Some(source)) => source,
            Ok(None) => return Ok(()),
            Err(error) => {
                let Some(reason) = rejection(&error) else {
                    return Err(conversation_error(error));
                };
                self.fail_output(&session, reason, terminal.is_some())
                    .await?;
                return self.publish_pending().await;
            }
        };
        if readback {
            source.event_id = format!("readback:{}", uuid::Uuid::now_v7());
        }
        if !readback && append_only(&source) {
            let mut batch = AppendBatch {
                session,
                record: record.clone(),
                current,
                events: Vec::new(),
                bytes: 0,
            };
            if batch.accepts(event) {
                match batch.push(source.clone()) {
                    Ok(true) => {
                        self.append_batch = Some(batch);
                        return Ok(());
                    }
                    Ok(false) => {}
                    Err(error) if error.code == weft_core::ErrorCode::ResourceExhausted => {
                        self.fail_output(&batch.session, "ResourceExhausted", false)
                            .await?;
                        return self.publish_pending().await;
                    }
                    Err(error) => return Err(error),
                }
            }
            session = batch.session;
        }
        if let Err(error) = self
            .repository
            .stage_event(&session, &source, terminal)
            .await
        {
            if error.code != weft_core::ErrorCode::ResourceExhausted {
                return Err(error);
            }
            self.fail_output(&session, "ResourceExhausted", terminal.is_some())
                .await?;
        }
        self.publish_pending().await
    }

    pub(super) async fn flush_appends(&mut self) -> Result<()> {
        if let Some(batch) = &self.append_batch {
            // Retain the exact normalized events until the stage transaction
            // succeeds. On failure, owned finish retries these same identities;
            // once staged, the existing durable outbox owns every replay.
            if let Err(error) = self
                .repository
                .stage_events(&batch.session, &batch.events, None)
                .await
            {
                if error.code != weft_core::ErrorCode::ResourceExhausted {
                    return Err(error);
                }
                let session = batch.session.clone();
                self.fail_output(&session, "ResourceExhausted", false)
                    .await?;
            }
            self.append_batch = None;
            self.publish_pending().await?;
        }
        Ok(())
    }

    pub async fn publish_pending(&mut self) -> Result<()> {
        // SQL pages retain the original outbox count/byte limits. Only adjacent
        // appends for the same source share a bounded body publication and ACK.
        // Each original intent may additionally require one failure intent.
        for _ in 0..MAX_PUBLICATIONS * 2 {
            let intents = self.repository.publications().await?;
            let Some(intent) = intents.first() else {
                return Ok(());
            };
            let source: SourceEvent = decode(&intent.event)?;
            let mut sources = vec![source];
            let mut ids = vec![intent.id.clone()];
            let mut bytes = intent.event.len();
            if intent.terminal_status.is_none() && append_only(&sources[0]) {
                for next in intents.iter().skip(1) {
                    if next.item_id != intent.item_id
                        || next.command_key != intent.command_key
                        || next.conversation_id != intent.conversation_id
                        || next.terminal_status.is_some()
                        || sources.len() >= MAX_EVENT_BATCH.min(MAX_PUBLICATION_STEPS)
                        || bytes + next.event.len()
                            > weft_core::items::MAX_ITEM_BODY_PROJECTION_BYTES
                    {
                        break;
                    }
                    let next_source: SourceEvent = decode(&next.event)?;
                    let previous = sources.last().ok_or_else(schema)?;
                    if !append_only(&next_source)
                        || next_source.source != previous.source
                        || previous.sequence.checked_add(1) != Some(next_source.sequence)
                    {
                        break;
                    }
                    bytes += next.event.len();
                    sources.push(next_source);
                    ids.push(next.id.clone());
                }
            }
            if let Err(error) = self
                .conversations
                .publish_events(&intent.item_id, &sources)
                .await
            {
                let Some(reason) = rejection(&error) else {
                    return Err(conversation_error(error));
                };
                let session = self
                    .repository
                    .session(&intent.conversation_id)
                    .await?
                    .ok_or_else(schema)?;
                // The fallback must itself publish successfully. Corruption or
                // insufficient reserved space must remain a supervision error.
                if self.publication_failed(&session).await? {
                    return Err(conversation_error(error));
                }
                self.fail_output(&session, reason, intent.terminal_status.is_some())
                    .await?;
                continue;
            }
            if ids.len() == 1 {
                self.repository.published(&ids[0]).await?;
            } else {
                self.repository.published_events(&ids).await?;
            }
            if intent.terminal_status.is_some() {
                let source = &sources[0];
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

    pub(super) async fn resolve_turn_requests(&mut self, session: &session::Model) -> Result<()> {
        let tokens: Vec<_> = self
            .requests
            .iter()
            .filter(|request| {
                Some(&request.view.token.thread_id) == session.thread_id.as_ref()
                    && Some(&request.view.token.turn_id) == session.turn_id.as_ref()
            })
            .map(|request| request.view.token.clone())
            .collect();
        for token in tokens {
            self.resolved(&token).await?;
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
            && let Some(command) = &session.active_command
            && !self.publication_failed(&session).await?
        {
            self.repository
                .status(command, CommandStatus::Running, None, false)
                .await?;
        }
        Ok(())
    }

    pub async fn reconciled(
        &mut self,
        conversation: &str,
        thread: Thread,
    ) -> Result<Option<String>> {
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
            let running = turn.status == TurnStatus::InProgress;
            self.readback_turn(conversation, turn).await?;
            // Readback publishes content. Only a successful resume establishes
            // ownership of the running turn in this process generation.
            if running {
                return Ok(session.turn_id);
            }
        }
        Ok(None)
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
        if self.failed_readback(&session, turn.status).await? {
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
                if self.publication_failed(&session).await? {
                    return Ok(());
                }
            }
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
