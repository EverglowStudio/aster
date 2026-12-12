use std::path::PathBuf;

use aster_client::execution::input_not_ready;
use aster_codex::{CallError, Outcome, TurnTarget, protocol::*};
use aster_core::conversation::{
    BlockContent, Conversation, ConversationError, TurnContent, TurnRole, TurnStatus as BodyStatus,
};
use tokio::sync::oneshot;
use weft_core::{ConnectError, ErrorCode, items::SelectItemBody};

use super::{
    MAX_ACTIVE_CONVERSATIONS,
    worker::{Worker, conversation_error, own, storage_failure},
};
use crate::{
    command::*,
    persistence::{decode, receipt},
};

type RpcResult<T> = std::result::Result<T, CallError>;

pub(super) enum Reconcile {
    Explicit(oneshot::Sender<Result<()>>),
    BeforeDispatch(String),
}

impl Reconcile {
    fn reply(self, result: Result<()>) {
        if let Self::Explicit(reply) = self {
            let _ = reply.send(result);
        }
    }
}

pub(super) enum Completion {
    PublicationInterrupt {
        result: RpcResult<()>,
    },
    Created {
        command: String,
        conversation: String,
        result: RpcResult<ThreadResponse>,
    },
    Started {
        command: String,
        conversation: String,
        result: RpcResult<TurnResponse>,
    },
    Control {
        command: String,
        awaiting_resolution: bool,
        result: RpcResult<()>,
    },
    Read {
        conversation: String,
        root: String,
        request: Reconcile,
        result: RpcResult<ThreadReadResponse>,
    },
    Resumed {
        conversation: String,
        thread: String,
        running_turn: Option<String>,
        request: Reconcile,
        result: RpcResult<ThreadResponse>,
    },
}
enum Preflight {
    Ready(Ready),
    Wait(CommandStatus),
    Reject(CommandFailure),
}
struct Ready {
    root: PathBuf,
    input: Option<String>,
}

impl Worker {
    pub async fn accept(&mut self, envelope: CommandEnvelope) -> Result<CommandReceipt> {
        if let Some(existing) = self.repository.existing(&envelope.identity).await? {
            return Ok(existing);
        }
        if !envelope.payload.command.control() {
            return self.repository.accept(envelope, None).await;
        }
        if self.calls.len() >= aster_codex::MAX_PENDING_REQUESTS {
            return Err(capacity());
        }
        let target = control_target(&envelope.payload.command).ok_or_else(|| invalid("control"))?;
        if !self
            .valid_control(&envelope.payload.conversation_id, &target)
            .await?
            || !self.valid_response(&envelope.payload.command)
        {
            return self
                .repository
                .reject(envelope, CommandFailure::StaleControl)
                .await;
        }
        let input = if let Some(input) = envelope.payload.command.input() {
            match self.input(&envelope.payload.conversation_id, input).await? {
                Input::Ready(text) => Some(text),
                Input::Wait => return Err(input_not_ready()),
                Input::Invalid => {
                    return self
                        .repository
                        .reject(envelope, CommandFailure::InvalidInput)
                        .await;
                }
            }
        } else {
            None
        };
        let command_id = envelope.identity.command_id.clone();
        let command = envelope.payload.command.clone();
        let accepted = self.repository.accept(envelope, Some(target)).await?;
        // From this point the worker owns every external call, even if the
        // acceptance observer was dropped. No answer is retained in SQLite.
        let (awaiting_resolution, pending) = match command {
            Command::Steer { target, .. } => {
                let expected = target.turn_id.clone();
                let pending = own(self.codex.turn_steer(
                    target,
                    vec![UserInput::text(input.ok_or_else(schema)?)],
                    Some(command_id.clone()),
                ));
                let pending = Box::pin(async move {
                    let response = pending.await?;
                    if response.turn_id != expected {
                        return Err(protocol_failure());
                    }
                    Ok(())
                })
                    as futures::future::BoxFuture<'static, RpcResult<()>>;
                (false, pending)
            }
            Command::Interrupt { target } => {
                let pending = own(self.codex.turn_interrupt(target));
                (
                    false,
                    Box::pin(async move { pending.await.map(|_| ()) })
                        as futures::future::BoxFuture<'static, RpcResult<()>>,
                )
            }
            Command::RespondApproval { token, response } => {
                self.mark_responding(&token, &command_id)?;
                let pending = match response {
                    ApprovalResponse::Command(value) => self.codex.respond_command(token, value),
                    ApprovalResponse::FileChange(value) => {
                        self.codex.respond_file_change(token, value)
                    }
                    ApprovalResponse::Permissions(value) => {
                        self.codex.respond_permissions(token, value)
                    }
                };
                (true, own(pending))
            }
            Command::RespondInput { token, answers } => {
                self.mark_responding(&token, &command_id)?;
                (true, own(self.codex.respond_input(token, answers)))
            }
            _ => return Err(schema()),
        };
        self.calls.push(Box::pin(async move {
            Completion::Control {
                command: command_id,
                awaiting_resolution,
                result: pending.await,
            }
        }));
        Ok(accepted)
    }

    async fn valid_control(&mut self, conversation: &str, target: &TurnTarget) -> Result<bool> {
        if target.generation != self.codex.generation() {
            return Ok(false);
        }
        let Some(session) = self.repository.session(conversation).await? else {
            return Ok(false);
        };
        Ok(session.active_command.is_some()
            && session.thread_id.as_ref() == Some(&target.thread_id)
            && session.turn_id.as_ref() == Some(&target.turn_id)
            && session.generation.as_deref().map(decode).transpose()? == Some(target.generation))
    }
    fn valid_response(&self, command: &Command) -> bool {
        let (token, valid_kind) = match command {
            Command::RespondApproval { token, response } => (
                token,
                match response {
                    ApprovalResponse::Command(_) => 0,
                    ApprovalResponse::FileChange(_) => 1,
                    ApprovalResponse::Permissions(_) => 2,
                },
            ),
            Command::RespondInput { token, .. } => (token, 3),
            _ => return true,
        };
        self.request_index(token).is_some_and(|index| {
            let request = &self.requests[index];
            !request.view.responding
                && !request.resolved
                && matches!(
                    (valid_kind, request.view.request.as_ref()),
                    (0, ServerRequest::CommandApproval(_))
                        | (1, ServerRequest::FileChangeApproval(_))
                        | (2, ServerRequest::PermissionsApproval(_))
                        | (3, ServerRequest::UserInput(_))
                )
        })
    }
    fn mark_responding(&mut self, token: &ServerRequestToken, command: &str) -> Result<()> {
        let index = self.request_index(token).ok_or_else(schema)?;
        self.requests[index].view.responding = true;
        self.requests[index].response_command = Some(command.into());
        Ok(())
    }

    pub async fn schedule(&mut self) -> Result<()> {
        if self.repository.active_sessions().await? >= MAX_ACTIVE_CONVERSATIONS {
            return Ok(());
        }
        let rows = self.repository.candidates(self.cursor).await?;
        if rows.is_empty() {
            self.cursor = 0;
            return Ok(());
        }
        // Advance over blocked conversations rather than repeatedly selecting
        // the oldest busy one. The SQL claim still enforces each local FIFO.
        for row in rows {
            self.cursor = row.sequence as u64;
            if self.calls.len() >= aster_codex::MAX_PENDING_REQUESTS
                || self.repository.active_sessions().await? >= MAX_ACTIVE_CONVERSATIONS
            {
                break;
            }
            let payload: CommandPayload = decode(row.payload.as_deref().ok_or_else(schema)?)?;
            let conversation = &payload.conversation_id;
            let session = self.repository.session(conversation).await?;
            if self.reconciling.contains(conversation)
                || session.as_ref().is_some_and(|s| s.active_command.is_some())
                || !self.repository.is_head(&row).await?
            {
                continue;
            }
            let ready = match self.preflight(&payload).await? {
                Preflight::Wait(status) => {
                    self.repository
                        .status(&row.command_id, status, None, false)
                        .await?;
                    continue;
                }
                Preflight::Reject(reason) => {
                    self.repository
                        .status(&row.command_id, CommandStatus::Failed, Some(reason), false)
                        .await?;
                    continue;
                }
                Preflight::Ready(ready) => ready,
            };
            if let Some(session) = &session
                && session.thread_id.is_some()
                && session.generation.as_deref().map(decode).transpose()?
                    != Some(self.codex.generation())
            {
                self.start_reconcile(
                    conversation.clone(),
                    Reconcile::BeforeDispatch(row.command_id),
                )
                .await?;
                continue;
            }
            match &payload.command {
                Command::CreateTask { .. }
                    if session.as_ref().is_some_and(|s| s.thread_id.is_some()) =>
                {
                    self.repository
                        .status(
                            &row.command_id,
                            CommandStatus::Failed,
                            Some(CommandFailure::Rejected),
                            false,
                        )
                        .await?;
                    continue;
                }
                Command::Send { .. }
                    if session
                        .as_ref()
                        .and_then(|s| s.thread_id.as_ref())
                        .is_none() =>
                {
                    self.repository
                        .status(
                            &row.command_id,
                            CommandStatus::Failed,
                            Some(CommandFailure::UnknownTask),
                            false,
                        )
                        .await?;
                    continue;
                }
                _ => {}
            }
            let Some(session) = self.repository.claim(&row, self.codex.generation()).await? else {
                continue;
            };
            let conversation = conversation.clone();
            let command = row.command_id;
            match payload.command {
                Command::CreateTask { model } => {
                    let pending = own(self.codex.thread_start(ThreadStartParams {
                        cwd: Some(path_string(&ready.root)?),
                        model,
                        approval_policy: Some(ApprovalPolicy::OnRequest),
                        sandbox: Some(SandboxMode::WorkspaceWrite),
                        ephemeral: Some(false),
                        ..Default::default()
                    }));
                    self.calls.push(Box::pin(async move {
                        Completion::Created {
                            command,
                            conversation,
                            result: pending.await,
                        }
                    }));
                }
                Command::Send { .. } => {
                    let pending = own(self.codex.turn_start(TurnStartParams {
                        thread_id: session.thread_id.ok_or_else(schema)?,
                        input: vec![UserInput::text(ready.input.ok_or_else(schema)?)],
                        client_user_message_id: Some(command.clone()),
                        ..Default::default()
                    }));
                    self.calls.push(Box::pin(async move {
                        Completion::Started {
                            command,
                            conversation,
                            result: pending.await,
                        }
                    }));
                }
                _ => return Err(schema()),
            }
        }
        Ok(())
    }

    async fn preflight(&mut self, payload: &CommandPayload) -> Result<Preflight> {
        let conversation = match self
            .conversations
            .conversation(&payload.conversation_id)
            .await
        {
            Ok(value) => value,
            Err(ConversationError::Platform(error)) => return preflight_error(error),
            Err(_) => return Ok(Preflight::Reject(CommandFailure::InvalidProject)),
        };
        if conversation.execution_node_id != self.repository.node {
            return Ok(Preflight::Reject(CommandFailure::InvalidProject));
        }
        let root = match self
            .projects
            .resolve_project(&conversation.project_id)
            .await
        {
            Ok(value) => value,
            Err(error) => return preflight_error(error),
        };
        let mut input = match payload.command.input() {
            Some(reference) => match self.input(&payload.conversation_id, reference).await? {
                Input::Ready(text) => Some(text),
                Input::Wait => return Ok(Preflight::Wait(CommandStatus::WaitingForInput)),
                Input::Invalid => return Ok(Preflight::Reject(CommandFailure::InvalidInput)),
            },
            None => None,
        };
        if let Command::Send { document_ids, .. } = &payload.command
            && !document_ids.is_empty()
        {
            let mut paths = Vec::new();
            for id in document_ids {
                let path = match self
                    .projects
                    .resolve_document(&conversation.project_id, id)
                    .await
                {
                    Ok(value) => value,
                    Err(error) => return preflight_error(error),
                };
                let relative = path
                    .strip_prefix(&root)
                    .map_err(|_| invalid("document path"))?;
                paths.push(path_string(relative)?);
            }
            let text = input.as_mut().ok_or_else(schema)?;
            text.push_str("\n\nReferenced project documents (relative paths):\n");
            text.push_str(&serde_json::to_string(&paths).map_err(|_| schema())?);
        }
        Ok(Preflight::Ready(Ready { root, input }))
    }

    async fn input(&mut self, conversation: &str, reference: &InputReference) -> Result<Input> {
        let snapshot = match self.conversations.read_turn(&reference.item_id).await {
            Ok(value) => value,
            Err(error) => {
                let error = conversation_error(error);
                return if storage_failure(&error) {
                    Err(error)
                } else if error.code == ErrorCode::NotFound {
                    Ok(Input::Wait)
                } else {
                    Ok(Input::Invalid)
                };
            }
        };
        if snapshot.record.conversation_id != conversation
            || snapshot.record.role != TurnRole::User
            || snapshot.record.input_digest.as_ref() != Some(&reference.text_digest)
        {
            return Ok(Input::Invalid);
        }
        if !snapshot.state.selected {
            // Organization can arrive before this immutable user body. Select
            // only the validated input key so the existing body sync can fetch
            // it; readiness still requires the exact version and digest below.
            match self
                .repository
                .owner
                .item_body_select(SelectItemBody {
                    key: snapshot.record.key.clone(),
                    selected: true,
                })
                .await
            {
                Ok(_) => {}
                Err(error) if storage_failure(&error) => return Err(error),
                Err(error) if error.code == ErrorCode::NotFound => return Ok(Input::Wait),
                Err(_) => return Ok(Input::Invalid),
            }
        }
        let body = match snapshot.content {
            TurnContent::Ready(body) => body,
            _ => return Ok(Input::Wait),
        };
        if snapshot.state.applied_version != reference.version
            || body.status != BodyStatus::Completed
            || body.entries.len() != 1
        {
            return Ok(Input::Invalid);
        }
        let blocks = &body.entries[0].blocks;
        if blocks.len() != 1 {
            return Ok(Input::Invalid);
        }
        let BlockContent::Text { text } = &blocks[0].content else {
            return Ok(Input::Invalid);
        };
        if text.trim().is_empty()
            || blake3::hash(text.as_bytes()).to_hex().as_str() != reference.text_digest
        {
            return Ok(Input::Invalid);
        }
        Ok(Input::Ready(text.clone()))
    }

    pub async fn complete(&mut self, completion: Completion) -> Result<()> {
        match completion {
            Completion::PublicationInterrupt { result } => {
                // Neither an ACK nor a failed/ambiguous interrupt settles the
                // Send. Its persisted Unknown remains until terminal readback
                // or a matching turn/completed fact; never retry this call.
                drop(result);
            }
            Completion::Created {
                command,
                conversation,
                result,
            } => match result {
                Ok(response) => {
                    self.repository
                        .link_thread(
                            &conversation,
                            &command,
                            response.thread.id,
                            self.codex.generation(),
                        )
                        .await?
                }
                Err(error) => self.failed(&command, error, true).await?,
            },
            Completion::Started {
                command,
                conversation,
                result,
            } => match result {
                Ok(response) => {
                    let fact = self
                        .repository
                        .get(&command)
                        .await?
                        .as_ref()
                        .map(receipt)
                        .transpose()?
                        .ok_or_else(schema)?;
                    if fact.status.terminal() {
                        return Ok(());
                    }
                    if fact.failure == Some(CommandFailure::Publication) {
                        if fact.turn_id.as_deref() != Some(&response.turn.id) {
                            return Err(conflict());
                        }
                        self.readback_turn(&conversation, response.turn).await?;
                        return Ok(());
                    }
                    let session = self
                        .repository
                        .bind_turn(
                            &conversation,
                            response.turn.id.clone(),
                            self.codex.generation(),
                        )
                        .await?;
                    self.ensure_assistant(&session).await?;
                    if response.turn.status != TurnStatus::InProgress {
                        self.readback_turn(&conversation, response.turn).await?;
                    }
                }
                Err(error) => self.failed(&command, error, true).await?,
            },
            Completion::Control {
                command,
                awaiting_resolution,
                result,
            } => match result {
                Ok(()) => {
                    let resolved = self.requests.iter().position(|r| {
                        r.response_command.as_deref() == Some(&command) && r.resolved
                    });
                    let waiting = awaiting_resolution && resolved.is_none();
                    if let Some(index) = resolved {
                        self.requests.remove(index);
                    }
                    self.repository
                        .status(
                            &command,
                            if waiting {
                                CommandStatus::AwaitingResolution
                            } else {
                                CommandStatus::Completed
                            },
                            None,
                            false,
                        )
                        .await?
                }
                Err(error) => {
                    // A definite rejection permits a corrected new response. An
                    // ambiguous write holds the token until a real resolution.
                    self.requests.retain(|r| {
                        !(r.resolved && r.response_command.as_deref() == Some(&command))
                    });
                    if error.outcome != Outcome::OutcomeUnknown {
                        for request in &mut self.requests {
                            if request.response_command.as_deref() == Some(&command) {
                                request.response_command = None;
                                request.view.responding = false;
                            }
                        }
                    }
                    self.failed(&command, error, false).await?;
                }
            },
            Completion::Read {
                conversation,
                request,
                ..
            }
            | Completion::Resumed {
                conversation,
                request,
                ..
            } if self.stopping => {
                self.reconciling.remove(&conversation);
                request.reply(Err(super::closed()));
            }
            Completion::Read {
                conversation,
                request,
                result: Err(error),
                ..
            }
            | Completion::Resumed {
                conversation,
                request,
                result: Err(error),
                ..
            } => {
                self.reconciling.remove(&conversation);
                // Only a definite RPC rejection belongs to this conversation.
                // Protocol errors and adapter loss still stop the owner.
                if error.outcome != Outcome::Rejected {
                    let error = ConnectError::unavailable("owned thread reconciliation failed");
                    request.reply(Err(error.clone()));
                    return Err(error);
                }
                match request {
                    Reconcile::Explicit(reply) => {
                        let _ = reply.send(Err(ConnectError::failed_precondition(
                            "owned thread reconciliation was rejected",
                        )));
                    }
                    // The queued command has not been dispatched. Settle only
                    // that command so scheduler ticks cannot replay the refusal.
                    Reconcile::BeforeDispatch(command) => {
                        self.failed(&command, error, false).await?;
                    }
                }
            }
            Completion::Read {
                conversation,
                root,
                request,
                result: Ok(response),
            } => {
                let thread = response.thread.id.clone();
                let running_turn = match self.reconciled(&conversation, response.thread).await {
                    Ok(turn) => turn,
                    Err(error) => {
                        self.reconciling.remove(&conversation);
                        request.reply(Err(error.clone()));
                        return Err(error);
                    }
                };
                // Publish readback before resume can produce new deltas.
                let pending = own(self.codex.thread_resume(ThreadResumeParams {
                    thread_id: thread.clone(),
                    cwd: Some(root),
                    approval_policy: Some(ApprovalPolicy::OnRequest),
                    sandbox: Some(SandboxMode::WorkspaceWrite),
                    exclude_turns: true,
                    ..Default::default()
                }));
                self.calls.push(Box::pin(async move {
                    Completion::Resumed {
                        conversation,
                        thread,
                        running_turn,
                        request,
                        result: pending.await,
                    }
                }));
            }
            Completion::Resumed {
                conversation,
                thread,
                running_turn,
                request,
                result: Ok(response),
            } => {
                self.reconciling.remove(&conversation);
                let result = if response.thread.id == thread {
                    self.repository
                        .resumed(&conversation, running_turn, self.codex.generation())
                        .await
                } else {
                    Err(ConnectError::failed_precondition(
                        "resume returned another thread",
                    ))
                };
                request.reply(result.clone());
                return result;
            }
        }
        Ok(())
    }

    async fn failed(&mut self, command: &str, error: CallError, release: bool) -> Result<()> {
        if self
            .repository
            .get(command)
            .await?
            .as_ref()
            .map(receipt)
            .transpose()?
            .is_some_and(|fact| fact.failure == Some(CommandFailure::Publication))
        {
            return Ok(());
        }
        let (status, failure) = match error.outcome {
            Outcome::NotSent => (CommandStatus::Failed, CommandFailure::NotSent),
            Outcome::Rejected => (CommandStatus::Failed, CommandFailure::Rejected),
            Outcome::OutcomeUnknown => (CommandStatus::OutcomeUnknown, CommandFailure::ProcessLost),
        };
        self.repository
            .status(
                command,
                status,
                Some(failure),
                release && error.outcome != Outcome::OutcomeUnknown,
            )
            .await
    }

    pub async fn start_reconcile(
        &mut self,
        conversation: String,
        request: Reconcile,
    ) -> Result<()> {
        let (thread, root) = match self.prepare_reconcile(&conversation).await {
            Ok(value) => value,
            Err(error) if storage_failure(&error) => {
                request.reply(Err(error.clone()));
                return Err(error);
            }
            Err(error) => {
                if let Reconcile::BeforeDispatch(command) = request {
                    return self
                        .repository
                        .status(&command, CommandStatus::WaitingForProject, None, false)
                        .await;
                }
                request.reply(Err(error));
                return Ok(());
            }
        };
        self.reconciling.insert(conversation.clone());
        let pending = own(self.codex.thread_read(ThreadReadParams {
            thread_id: thread.clone(),
            include_turns: true,
        }));
        self.calls.push(Box::pin(async move {
            let result = pending.await.and_then(|read| {
                if read.thread.id == thread {
                    Ok(read)
                } else {
                    Err(protocol_failure())
                }
            });
            Completion::Read {
                conversation,
                root,
                request,
                result,
            }
        }));
        Ok(())
    }

    async fn prepare_reconcile(&mut self, conversation: &str) -> Result<(String, String)> {
        if self.reconciling.contains(conversation) {
            return Err(ConnectError::already_exists(
                "conversation reconciliation is pending",
            ));
        }
        if self.reconciling.len() >= MAX_ACTIVE_CONVERSATIONS as usize
            || self.calls.len() >= aster_codex::MAX_PENDING_REQUESTS
        {
            return Err(capacity());
        }
        let session = self
            .repository
            .session(conversation)
            .await?
            .ok_or_else(|| ConnectError::not_found("owned task was not found"))?;
        if session.active_command.is_some()
            && session.generation.as_deref().map(decode).transpose()?
                == Some(self.codex.generation())
        {
            return Err(ConnectError::failed_precondition(
                "reopen the execution owner before reconciling an active generation",
            ));
        }
        let thread = session.thread_id.ok_or_else(|| {
            ConnectError::failed_precondition("thread creation outcome is unknown")
        })?;
        let model: Conversation = self
            .conversations
            .conversation(conversation)
            .await
            .map_err(conversation_error)?;
        let root = self.projects.resolve_project(&model.project_id).await?;
        Ok((thread, path_string(&root)?))
    }
}

fn control_target(command: &Command) -> Option<TurnTarget> {
    match command {
        Command::Steer { target, .. } | Command::Interrupt { target } => Some(target.clone()),
        Command::RespondApproval { token, .. } | Command::RespondInput { token, .. } => {
            Some(TurnTarget {
                generation: token.generation,
                thread_id: token.thread_id.clone(),
                turn_id: token.turn_id.clone(),
            })
        }
        _ => None,
    }
}
enum Input {
    Ready(String),
    Wait,
    Invalid,
}
fn preflight_error(error: ConnectError) -> Result<Preflight> {
    if storage_failure(&error) {
        Err(error)
    } else if matches!(
        error.code,
        ErrorCode::NotFound | ErrorCode::FailedPrecondition
    ) {
        Ok(Preflight::Wait(CommandStatus::WaitingForProject))
    } else {
        Ok(Preflight::Reject(CommandFailure::InvalidProject))
    }
}
fn path_string(path: &std::path::Path) -> Result<String> {
    path.to_str()
        .map(str::to_owned)
        .ok_or_else(|| invalid("project path encoding"))
}
fn protocol_failure() -> CallError {
    CallError {
        request: None,
        outcome: Outcome::OutcomeUnknown,
        failure: aster_codex::Failure::Protocol("response belongs to another task"),
    }
}
