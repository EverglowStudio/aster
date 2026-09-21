use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::StreamExt;
use serde_json::{Value, json};
use tokio::io::AsyncWriteExt;
use tokio::process::{Child, ChildStdin};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, watch};
use tokio::time::Instant;
use tokio_util::codec::{FramedRead, LinesCodec, LinesCodecError};
use tokio_util::sync::CancellationToken;

use crate::client::{InFlight, Operation, Submission};
use crate::io::{DiagnosticBuffer, drain_diagnostics, encode};
use crate::protocol::*;
use crate::{
    CallError, Failure, MAX_LINE_BYTES, MAX_PENDING_REQUESTS, MAX_QUEUE_BYTES, Outcome, RpcError,
};

#[derive(Clone, Default)]
pub struct Diagnostics {
    /// Untrusted stderr tail. Never emitted to logs by the adapter.
    pub bytes: Vec<u8>,
    pub discarded_bytes: u64,
}

impl std::fmt::Debug for Diagnostics {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Diagnostics")
            .field("retained_bytes", &self.bytes.len())
            .field("discarded_bytes", &self.discarded_bytes)
            .finish()
    }
}

#[derive(Clone, Debug)]
pub struct CloseReport {
    pub generation: Generation,
    pub failure: Option<Failure>,
    pub cleanup_failure: Option<Failure>,
    pub exit_code: Option<i32>,
    pub forced: bool,
    pub reaped: bool,
    pub unresolved: Vec<CallError>,
    pub pending_server_requests: Vec<ServerRequestToken>,
    pub diagnostics: Diagnostics,
}

impl CloseReport {
    pub(crate) fn worker_failed(generation: Generation) -> Self {
        Self {
            generation,
            failure: Some(Failure::WorkerFailed),
            cleanup_failure: Some(Failure::WorkerFailed),
            exit_code: None,
            forced: true,
            reaped: false,
            unresolved: Vec::new(),
            pending_server_requests: Vec::new(),
            diagnostics: Diagnostics::default(),
        }
    }
}

#[derive(Clone, Debug)]
pub enum Lifecycle {
    Starting,
    Ready,
    Closed(Box<CloseReport>),
}

#[derive(Clone, Debug)]
pub enum Event {
    Notification {
        generation: Generation,
        sequence: u64,
        notification: Notification,
    },
    ServerRequest {
        sequence: u64,
        token: ServerRequestToken,
        request: Arc<ServerRequest>,
    },
    /// A JSON-RPC method-not-found response was queued for this unsupported
    /// request. It is never automatically approved or answered affirmatively.
    UnsupportedRequest {
        generation: Generation,
        sequence: u64,
        id: RequestId,
        method: String,
        params: Value,
    },
}

impl Event {
    pub fn generation(&self) -> Generation {
        match self {
            Self::Notification { generation, .. } | Self::UnsupportedRequest { generation, .. } => {
                *generation
            }
            Self::ServerRequest { token, .. } => token.generation,
        }
    }

    /// One-based order of delivered stdout events in this process generation.
    /// Codex supplies no universal event ID. This is not a durable replay cursor.
    pub fn sequence(&self) -> u64 {
        match self {
            Self::Notification { sequence, .. }
            | Self::ServerRequest { sequence, .. }
            | Self::UnsupportedRequest { sequence, .. } => *sequence,
        }
    }
}

pub(crate) struct QueuedEvent {
    pub event: Event,
    _bytes: Arc<OwnedSemaphorePermit>,
}

#[derive(Default)]
pub(crate) struct Signal {
    cancellation: CancellationToken,
    reason: Mutex<Option<Option<Failure>>>,
}

impl Signal {
    pub(crate) fn is_stopped(&self) -> bool {
        self.cancellation.is_cancelled()
    }
    pub(crate) fn close(&self) {
        self.stop(None);
    }
    pub(crate) fn fail(&self, error: Failure) {
        self.stop(Some(error));
    }
    fn stop(&self, error: Option<Failure>) {
        let mut reason = self
            .reason
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if reason.is_none() {
            *reason = Some(error);
        }
        self.cancellation.cancel();
    }
    fn failure(&self) -> Option<Failure> {
        self.reason
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone()
            .flatten()
    }
}

struct Incoming {
    token: ServerRequestToken,
    request: Arc<ServerRequest>,
    revoked: CancellationToken,
    claimed: bool,
    _bytes: Arc<OwnedSemaphorePermit>,
}

struct WriteJob {
    key: Option<RequestKey>,
    bytes: Vec<u8>,
    started: Arc<AtomicBool>,
    cancelled: Arc<AtomicBool>,
    revoked: Option<CancellationToken>,
    await_response: bool,
    _bytes: OwnedSemaphorePermit,
}

enum WriteResult {
    Written(RequestKey),
    Skipped(RequestKey, Failure),
}

async fn write_frames(
    mut stdin: ChildStdin,
    mut jobs: mpsc::Receiver<WriteJob>,
    results: mpsc::Sender<WriteResult>,
    signal: Arc<Signal>,
    timeout: Duration,
) -> Result<(), Failure> {
    loop {
        let job = tokio::select! {
            biased;
            _ = signal.cancellation.cancelled() => return Ok(()),
            job = jobs.recv() => match job { Some(job) => job, None => return Ok(()) },
        };
        let skipped = if job.await_response && job.cancelled.load(Ordering::Acquire) {
            Some(Failure::Closed)
        } else if job
            .revoked
            .as_ref()
            .is_some_and(CancellationToken::is_cancelled)
        {
            Some(Failure::StaleRequest)
        } else {
            None
        };
        if let Some(failure) = skipped {
            if let Some(key) = job.key {
                tokio::select! {
                    _ = signal.cancellation.cancelled() => return Ok(()),
                    _ = results.send(WriteResult::Skipped(key, failure)) => {},
                }
            }
            continue;
        }
        // The marker is conservative: even a partial write makes replay unsafe.
        job.started.store(true, Ordering::Release);
        let revoked = async {
            match &job.revoked {
                Some(revoked) => revoked.cancelled().await,
                None => std::future::pending::<()>().await,
            }
        };
        let written = tokio::select! {
            biased;
            _ = signal.cancellation.cancelled() => return Ok(()),
            // write_all may have emitted a frame prefix. Abandon this connection
            // rather than resume it after the server has reused the request ID.
            _ = revoked => return Err(Failure::StaleRequest),
            result = tokio::time::timeout(timeout, stdin.write_all(&job.bytes)) => result,
        };
        written
            .map_err(|_| Failure::Timeout)?
            .map_err(|error| Failure::Io {
                stream: "stdin",
                kind: error.kind(),
            })?;
        // Revocation can race the final write on another runtime thread. The
        // bytes cannot be recalled, so do not report an unambiguous write result.
        if job
            .revoked
            .as_ref()
            .is_some_and(CancellationToken::is_cancelled)
        {
            return Err(Failure::StaleRequest);
        }
        if !job.await_response
            && let Some(key) = job.key
        {
            tokio::select! {
                _ = signal.cancellation.cancelled() => return Ok(()),
                _ = results.send(WriteResult::Written(key)) => {},
            }
        }
    }
}

struct Session {
    generation: Generation,
    next_event_sequence: u64,
    next_server_ordinal: u64,
    pending: HashMap<RequestId, InFlight>,
    incoming: HashMap<RequestId, Incoming>,
    events: mpsc::Sender<QueuedEvent>,
    event_bytes: Arc<Semaphore>,
    output_bytes: Arc<Semaphore>,
    writes: mpsc::Sender<WriteJob>,
    initialized_key: Option<RequestId>,
    failed_responses: Vec<CallError>,
}

impl Session {
    fn bytes(&self, size: usize) -> Result<OwnedSemaphorePermit, Failure> {
        self.output_bytes
            .clone()
            .try_acquire_many_owned(size as u32)
            .map_err(|_| Failure::Capacity("outbound bytes"))
    }

    fn event_permit(&self, size: usize) -> Result<Arc<OwnedSemaphorePermit>, Failure> {
        self.event_bytes
            .clone()
            .try_acquire_many_owned(size as u32)
            .map(Arc::new)
            .map_err(|_| Failure::Capacity("event bytes"))
    }

    fn emit(
        &mut self,
        mut event: Event,
        bytes: Arc<OwnedSemaphorePermit>,
        permit: Option<mpsc::OwnedPermit<QueuedEvent>>,
    ) -> Result<(), Failure> {
        self.next_event_sequence = self
            .next_event_sequence
            .checked_add(1)
            .ok_or(Failure::Capacity("event sequence"))?;
        match &mut event {
            Event::Notification { sequence, .. }
            | Event::ServerRequest { sequence, .. }
            | Event::UnsupportedRequest { sequence, .. } => *sequence = self.next_event_sequence,
        }
        let event = QueuedEvent {
            event,
            _bytes: bytes,
        };
        if let Some(permit) = permit {
            // The slot was reserved before reading this frame. Do not retain
            // the sender returned by send beyond this synchronous handoff.
            drop(permit.send(event));
            Ok(())
        } else {
            // Starting has no external event consumer yet. Keep its bounded
            // failure rather than waiting for a consumer spawn cannot return.
            self.events
                .try_send(event)
                .map_err(|_| Failure::Capacity("event queue"))
        }
    }

    fn accept(&mut self, operation: Operation) -> Result<(), Failure> {
        let Operation {
            flight,
            submission,
            bytes_permit,
        } = operation;
        if flight.await_response && flight.cancelled.load(Ordering::Acquire) {
            complete_error(flight, Failure::Closed);
            return Ok(());
        }
        let mut revoked = None;
        let mut claim = None;
        let frame = match submission {
            Submission::Request { method, bytes } => {
                let params: Value = serde_json::from_slice(&bytes)
                    .map_err(|_| Failure::Protocol("invalid local params"))?;
                encode(&json!({"id": flight.key.id, "method": method, "params": params}))
            }
            Submission::Initialized { bytes } => {
                self.initialized_key = Some(flight.key.id.clone());
                Ok(bytes)
            }
            Submission::Response { token, response } => {
                let Some(incoming) = self
                    .incoming
                    .get_mut(&token.request_id)
                    .filter(|incoming| incoming.token == token && !incoming.claimed)
                else {
                    complete_error(flight, Failure::StaleRequest);
                    return Ok(());
                };
                let result = approval_result(&incoming.request, response);
                match result {
                    Ok(result) => {
                        claim = Some(token.request_id.clone());
                        revoked = Some(incoming.revoked.clone());
                        encode(&json!({"id": token.request_id, "result": result}))
                    }
                    Err(error) => {
                        complete_error(flight, error);
                        return Ok(());
                    }
                }
            }
        };
        let bytes = match frame {
            Ok(bytes) => bytes,
            Err(error) => {
                complete_error(flight, error);
                return Ok(());
            }
        };
        drop(bytes_permit);
        let budget = match self.bytes(bytes.len()) {
            Ok(budget) => budget,
            Err(error) => {
                complete_error(flight, error.clone());
                return Err(error);
            }
        };
        let job = WriteJob {
            key: Some(flight.key.clone()),
            bytes,
            started: flight.started.clone(),
            cancelled: flight.cancelled.clone(),
            revoked,
            await_response: flight.await_response,
            _bytes: budget,
        };
        if let Some(id) = claim
            && let Some(incoming) = self.incoming.get_mut(&id)
        {
            incoming.claimed = true;
        }
        self.pending.insert(flight.key.id.clone(), flight);
        self.writes
            .try_send(job)
            .map_err(|_| Failure::Capacity("stdin queue"))
    }

    fn frame(
        &mut self,
        line: &str,
        permit: Option<mpsc::OwnedPermit<QueuedEvent>>,
    ) -> Result<(), Failure> {
        let value: Value =
            serde_json::from_str(line).map_err(|_| Failure::Protocol("invalid JSON"))?;
        let Value::Object(mut object) = value else {
            return Err(Failure::Protocol("expected JSON-RPC object"));
        };
        let id = object.remove("id");
        let method = object.remove("method");
        let result = object.remove("result");
        let error = object.remove("error");
        match (id, method, result, error) {
            (Some(id), None, result, error) if result.is_some() != error.is_some() => {
                let id: RequestId = serde_json::from_value(id)
                    .map_err(|_| Failure::Protocol("invalid response ID"))?;
                let Some(flight) = self.pending.remove(&id) else {
                    return Err(Failure::Protocol("unmatched or duplicate response"));
                };
                if !flight.await_response || !flight.started.load(Ordering::Acquire) {
                    complete_error(flight, Failure::Protocol("response before request write"));
                    return Err(Failure::Protocol("response before request write"));
                }
                let decoded = match (result, error) {
                    (Some(result), None) => (flight.decode)(result),
                    (None, Some(error)) => match serde_json::from_value::<RpcError>(error) {
                        Ok(error) => Err(Failure::Remote(error)),
                        Err(_) => Err(Failure::Protocol("invalid RPC error")),
                    },
                    _ => unreachable!(),
                };
                match decoded {
                    Ok(result) => {
                        let _ = flight.completion.send(Ok(result));
                    }
                    Err(error) => {
                        let fatal = matches!(error, Failure::Protocol(_));
                        if fatal {
                            self.failed_responses
                                .push(call_error(&flight, error.clone()));
                        }
                        complete_error(flight, error.clone());
                        if fatal {
                            return Err(error);
                        }
                    }
                }
                Ok(())
            }
            (id, Some(Value::String(method)), None, None) => {
                let params = object.remove("params").unwrap_or_else(|| json!({}));
                if let Some(id) = id {
                    let id = serde_json::from_value(id)
                        .map_err(|_| Failure::Protocol("invalid server request ID"))?;
                    self.server_request(id, method, params, line.len(), permit)
                } else {
                    let notification = decode_notification(method, params)?;
                    self.expire_requests(&notification);
                    self.emit(
                        Event::Notification {
                            generation: self.generation,
                            sequence: 0,
                            notification,
                        },
                        self.event_permit(line.len())?,
                        permit,
                    )
                }
            }
            _ => Err(Failure::Protocol("invalid JSON-RPC envelope")),
        }
    }

    fn expire_requests(&mut self, notification: &Notification) {
        self.incoming.retain(|id, incoming| {
            let token = &incoming.token;
            let expired = match notification {
                Notification::ServerRequestResolved(n) => {
                    n.request_id == *id && n.thread_id == token.thread_id
                }
                Notification::TurnCompleted(n) => {
                    n.thread_id == token.thread_id && n.turn.id == token.turn_id
                }
                Notification::ItemCompleted(n) => {
                    n.thread_id == token.thread_id
                        && n.turn_id == token.turn_id
                        && n.item.id == token.item_id
                }
                _ => false,
            };
            if expired {
                incoming.revoked.cancel();
            }
            !expired
        });
    }

    fn server_request(
        &mut self,
        id: RequestId,
        method: String,
        params: Value,
        size: usize,
        permit: Option<mpsc::OwnedPermit<QueuedEvent>>,
    ) -> Result<(), Failure> {
        if self.incoming.contains_key(&id) {
            return Err(Failure::Protocol("duplicate pending server request"));
        }
        let request = match method.as_str() {
            "item/commandExecution/requestApproval" => serde_json::from_value(params).map(ServerRequest::CommandApproval),
            "item/fileChange/requestApproval" => serde_json::from_value(params).map(ServerRequest::FileChangeApproval),
            "item/tool/requestUserInput" => serde_json::from_value(params).map(ServerRequest::UserInput),
            "item/permissions/requestApproval" => serde_json::from_value(params).map(ServerRequest::PermissionsApproval),
            _ => {
                let bytes = encode(&json!({"id": id, "error": {"code": -32601, "message": "Unsupported by Aster"}}))?;
                let budget = self.bytes(bytes.len())?;
                self.writes.try_send(WriteJob {
                    key: None, bytes, started: Arc::new(AtomicBool::new(false)),
                    cancelled: Arc::new(AtomicBool::new(false)), revoked: None,
                    await_response: false, _bytes: budget,
                }).map_err(|_| Failure::Capacity("stdin queue"))?;
                return self.emit(Event::UnsupportedRequest { generation: self.generation, sequence: 0, id, method, params }, self.event_permit(size)?, permit);
            }
        }.map_err(|_| Failure::Protocol("invalid server request payload"))?;
        if self.incoming.len() >= MAX_PENDING_REQUESTS {
            return Err(Failure::Capacity("pending server requests"));
        }
        self.next_server_ordinal = self
            .next_server_ordinal
            .checked_add(1)
            .ok_or(Failure::Capacity("server request identities"))?;
        let context = request.context();
        let token = ServerRequestToken {
            generation: self.generation,
            request_id: id.clone(),
            thread_id: context.thread_id.clone(),
            turn_id: context.turn_id.clone(),
            item_id: context.item_id.clone(),
            ordinal: self.next_server_ordinal,
        };
        let request = Arc::new(request);
        let bytes = self.event_permit(size)?;
        self.incoming.insert(
            id,
            Incoming {
                token: token.clone(),
                request: request.clone(),
                revoked: CancellationToken::new(),
                claimed: false,
                _bytes: bytes.clone(),
            },
        );
        self.emit(
            Event::ServerRequest {
                sequence: 0,
                token,
                request,
            },
            bytes,
            permit,
        )
    }
}

fn approval_result(request: &ServerRequest, response: ServerResponse) -> Result<Value, Failure> {
    match (request, response) {
        (ServerRequest::CommandApproval(request), ServerResponse::Command(decision)) => {
            if request
                .available_decisions
                .as_ref()
                .is_some_and(|choices| !choices.contains(&decision))
            {
                return Err(Failure::InvalidResponse);
            }
            match &decision {
                CommandDecision::AcceptWithExecpolicyAmendment {
                    execpolicy_amendment,
                } if request.proposed_execpolicy_amendment.as_ref()
                    != Some(execpolicy_amendment) =>
                {
                    return Err(Failure::InvalidResponse);
                }
                CommandDecision::ApplyNetworkPolicyAmendment {
                    network_policy_amendment,
                } if !request
                    .proposed_network_policy_amendments
                    .as_ref()
                    .is_some_and(|p| p.contains(network_policy_amendment)) =>
                {
                    return Err(Failure::InvalidResponse);
                }
                _ => {}
            }
            Ok(json!({"decision": decision}))
        }
        (ServerRequest::FileChangeApproval(_), ServerResponse::FileChange(decision)) => {
            Ok(json!({"decision": decision}))
        }
        (ServerRequest::UserInput(request), ServerResponse::UserInput(answers)) => {
            if answers.len() != request.questions.len()
                || request
                    .questions
                    .iter()
                    .any(|q| !answers.contains_key(&q.id))
            {
                return Err(Failure::InvalidResponse);
            }
            Ok(json!({"answers": answers}))
        }
        (ServerRequest::PermissionsApproval(request), ServerResponse::Permissions(decision)) => {
            match decision {
                PermissionDecision::Decline => Ok(json!({"permissions": {}, "scope": "turn"})),
                PermissionDecision::Grant {
                    scope,
                    strict_auto_review,
                } => Ok(json!({
                    "permissions": request.permissions, "scope": scope, "strictAutoReview": strict_auto_review,
                })),
            }
        }
        _ => Err(Failure::InvalidResponse),
    }
}

fn call_error(flight: &InFlight, failure: Failure) -> CallError {
    let outcome = if matches!(failure, Failure::Remote(_)) {
        Outcome::Rejected
    } else if flight.started.load(Ordering::Acquire) {
        Outcome::OutcomeUnknown
    } else {
        Outcome::NotSent
    };
    CallError {
        request: Some(flight.key.clone()),
        outcome,
        failure,
    }
}

fn complete_error(flight: InFlight, failure: Failure) {
    let error = call_error(&flight, failure);
    let _ = flight.completion.send(Err(error));
}

pub(crate) struct Runtime {
    pub child: Child,
    pub operations: mpsc::Receiver<Operation>,
    pub events: mpsc::Sender<QueuedEvent>,
    pub state: watch::Sender<Lifecycle>,
    pub signal: Arc<Signal>,
    pub output_bytes: Arc<Semaphore>,
    pub diagnostics: Arc<Mutex<DiagnosticBuffer>>,
    pub generation: Generation,
    pub shutdown_timeout: Duration,
    pub write_timeout: Duration,
}

pub(crate) fn start(runtime: Runtime) {
    let Runtime {
        mut child,
        mut operations,
        events,
        state,
        signal,
        output_bytes,
        diagnostics,
        generation,
        shutdown_timeout,
        write_timeout,
    } = runtime;
    let final_state = state.clone();
    let final_signal = signal.clone();
    let task = tokio::spawn(async move {
        let (Some(stdin), Some(stdout), Some(stderr)) =
            (child.stdin.take(), child.stdout.take(), child.stderr.take())
        else {
            return CloseReport::worker_failed(generation);
        };
        let (writes, jobs) = mpsc::channel(MAX_PENDING_REQUESTS);
        let (written, mut written_rx) = mpsc::channel(MAX_PENDING_REQUESTS);
        let writer_signal = signal.clone();
        let mut writer = tokio::spawn(async move {
            let result =
                write_frames(stdin, jobs, written, writer_signal.clone(), write_timeout).await;
            if let Err(error) = &result {
                writer_signal.fail(error.clone());
            }
            result
        });
        let stderr_signal = signal.clone();
        let stderr_buffer = diagnostics.clone();
        let mut stderr_task = tokio::spawn(async move {
            let result = drain_diagnostics(stderr, stderr_buffer).await;
            if let Err(error) = &result {
                stderr_signal.fail(error.clone());
            }
            result
        });
        let mut session = Session {
            generation,
            next_event_sequence: 0,
            next_server_ordinal: 0,
            pending: HashMap::new(),
            incoming: HashMap::new(),
            events,
            event_bytes: Arc::new(Semaphore::new(MAX_QUEUE_BYTES)),
            output_bytes,
            writes,
            initialized_key: None,
            failed_responses: Vec::new(),
        };
        let mut lines = FramedRead::new(stdout, LinesCodec::new_with_max_length(MAX_LINE_BYTES));
        let mut writer_finished = false;
        let mut stderr_finished = false;
        let mut ready = false;
        let mut event_permit = None;
        let mut event_reservation = None;
        loop {
            if signal.is_stopped() {
                break;
            }
            if ready && event_permit.is_none() && event_reservation.is_none() {
                // Keep this future across select iterations. Its reservation
                // counts toward the existing channel capacity, not a new queue.
                event_reservation = Some(Box::pin(session.events.clone().reserve_owned()));
            }
            let deadline = session
                .pending
                .values()
                .map(|flight| flight.deadline)
                .min()
                .unwrap_or_else(|| Instant::now() + Duration::from_secs(3600));
            let result = tokio::select! {
                _ = signal.cancellation.cancelled() => break,
                permit = async {
                    event_reservation.as_mut().expect("active event reservation").await
                }, if event_reservation.is_some() => {
                    event_reservation = None;
                    match permit {
                        Ok(permit) => { event_permit = Some(permit); Ok(()) },
                        Err(_) => Err(Failure::Capacity("event queue")),
                    }
                },
                // A notification can precede an RPC response on this same pipe.
                // Consumers must drain concurrently; only stdout is paused here.
                // Cancellation, deadlines, writes and reaping remain selectable.
                line = lines.next(), if !ready || event_permit.is_some() => match line {
                    Some(Ok(line)) => session.frame(&line, event_permit.take()),
                    Some(Err(LinesCodecError::MaxLineLengthExceeded)) => Err(Failure::Capacity("stdout line")),
                    Some(Err(LinesCodecError::Io(error))) => Err(Failure::Io { stream: "stdout", kind: error.kind() }),
                    None => Err(Failure::StdoutClosed),
                },
                result = &mut writer => {
                    writer_finished = true;
                    match result { Ok(Err(error)) => Err(error), _ => Err(Failure::WorkerFailed) }
                },
                result = &mut stderr_task, if !stderr_finished => {
                    stderr_finished = true;
                    match result { Ok(result) => result, Err(_) => Err(Failure::WorkerFailed) }
                },
                result = written_rx.recv() => match result {
                    Some(WriteResult::Written(key)) => {
                        if let Some(flight) = session.pending.remove(&key.id) {
                            if session.initialized_key.as_ref() == Some(&key.id) {
                                ready = true;
                                state.send_replace(Lifecycle::Ready);
                                session.initialized_key = None;
                            }
                            let _ = flight.completion.send(Ok(Box::new(())));
                        }
                        Ok(())
                    }
                    Some(WriteResult::Skipped(key, error)) => {
                        if let Some(flight) = session.pending.remove(&key.id) { complete_error(flight, error); }
                        Ok(())
                    }
                    None => Err(Failure::WorkerFailed),
                },
                operation = operations.recv() => match operation {
                    Some(operation) => session.accept(operation),
                    None => { signal.close(); Ok(()) },
                },
                _ = tokio::time::sleep_until(deadline), if !session.pending.is_empty() => Err(Failure::Timeout),
                _ = child.wait() => Err(Failure::ProcessExited),
            };
            if let Err(error) = result {
                signal.fail(error);
                break;
            }
        }
        // Neither a pending reservation nor an unused permit may keep a sender
        // alive while the owner waits for close before draining admitted events.
        drop(event_reservation);
        drop(event_permit);
        signal.close();
        operations.close();
        // Stop and join the writer before classifying calls. This freezes every
        // first-write marker and closes stdin even if the child stopped reading.
        if !writer_finished && writer.await.is_err() {
            signal.fail(Failure::WorkerFailed);
        }
        let reason = signal.failure().unwrap_or(Failure::Closed);
        let mut unresolved = std::mem::take(&mut session.failed_responses);
        for (_, flight) in session.pending.drain() {
            let error = call_error(&flight, reason.clone());
            unresolved.push(error.clone());
            let _ = flight.completion.send(Err(error));
        }
        while let Some(operation) = operations.recv().await {
            let error = call_error(&operation.flight, reason.clone());
            unresolved.push(error.clone());
            let _ = operation.flight.completion.send(Err(error));
        }
        let pending_server_requests = session
            .incoming
            .values()
            .map(|incoming| incoming.token.clone())
            .collect();
        let mut forced = false;
        let mut cleanup_failure = None;
        let exit = match tokio::time::timeout(shutdown_timeout, child.wait()).await {
            Ok(result) => result,
            Err(_) => {
                forced = true;
                match child.start_kill() {
                    Ok(()) => child.wait().await,
                    Err(error) => Err(error),
                }
            }
        };
        let reaped = exit.is_ok();
        let exit_code = match exit {
            Ok(status) => status.code(),
            Err(error) => {
                cleanup_failure = Some(Failure::Io {
                    stream: "process reap",
                    kind: error.kind(),
                });
                None
            }
        };
        if !stderr_finished {
            match tokio::time::timeout(shutdown_timeout, &mut stderr_task).await {
                Ok(Ok(Ok(()))) => {}
                Ok(Ok(Err(error))) => {
                    cleanup_failure.get_or_insert(error);
                }
                Ok(Err(_)) => {
                    cleanup_failure.get_or_insert(Failure::WorkerFailed);
                }
                Err(_) => {
                    stderr_task.abort();
                    let _ = stderr_task.await;
                    cleanup_failure.get_or_insert(Failure::Timeout);
                }
            }
        }
        CloseReport {
            generation,
            failure: signal.failure(),
            cleanup_failure,
            exit_code,
            forced,
            reaped,
            unresolved,
            pending_server_requests,
            diagnostics: diagnostics
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .snapshot(),
        }
    });
    tokio::spawn(async move {
        let report = task.await.unwrap_or_else(|_| {
            final_signal.fail(Failure::WorkerFailed);
            CloseReport::worker_failed(generation)
        });
        final_state.send_replace(Lifecycle::Closed(Box::new(report)));
    });
}

fn decode_notification(method: String, params: Value) -> Result<Notification, crate::Failure> {
    use Notification::*;
    macro_rules! decode {
        ($variant:ident) => {
            serde_json::from_value(params)
                .map($variant)
                .map_err(|_| crate::Failure::Protocol("invalid notification payload"))
        };
    }
    match method.as_str() {
        "thread/started" => decode!(ThreadStarted),
        "turn/started" => decode!(TurnStarted),
        "turn/completed" => decode!(TurnCompleted),
        "item/started" => decode!(ItemStarted),
        "item/completed" => decode!(ItemCompleted),
        "item/agentMessage/delta" => decode!(AgentMessageDelta),
        "item/reasoning/textDelta" => decode!(ReasoningTextDelta),
        "item/reasoning/summaryTextDelta" => decode!(ReasoningSummaryDelta),
        "item/plan/delta" => decode!(PlanDelta),
        "item/commandExecution/outputDelta" => decode!(CommandOutputDelta),
        "item/fileChange/outputDelta" => decode!(FileChangeOutputDelta),
        "error" => decode!(Error),
        "serverRequest/resolved" => decode!(ServerRequestResolved),
        _ => Ok(Other { method, params }),
    }
}
