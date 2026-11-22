use std::any::Any;
use std::marker::PhantomData;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use tokio::process::Command;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch};
use tokio::time::Instant;
use uuid::Uuid;

use crate::io::{DiagnosticBuffer, bounded_read, encode};
use crate::protocol::*;
use crate::runtime::{self, CloseReport, Event, Lifecycle, QueuedEvent, Signal};
use crate::{
    CODEX_VERSION, CallError, Failure, MAX_EVENTS, MAX_PENDING_REQUESTS, MAX_QUEUE_BYTES, Outcome,
};

/// Only the executable and explicit local configuration are used. No daemon
/// control socket or existing desktop process is attached to this adapter.
#[derive(Clone)]
pub struct Options {
    pub executable: PathBuf,
    pub cwd: PathBuf,
    pub codex_home: Option<PathBuf>,
    pub config_overrides: Vec<String>,
    pub request_timeout: Duration,
    pub shutdown_timeout: Duration,
}

impl Options {
    pub fn new(cwd: impl Into<PathBuf>) -> Self {
        Self {
            executable: "codex".into(),
            cwd: cwd.into(),
            codex_home: None,
            config_overrides: Vec::new(),
            request_timeout: Duration::from_secs(60),
            shutdown_timeout: Duration::from_secs(3),
        }
    }

    fn validate(&self) -> Result<(), Failure> {
        if !self.cwd.is_absolute() || !self.cwd.is_dir() {
            return Err(Failure::Configuration(
                "cwd must be an existing absolute directory",
            ));
        }
        if self
            .codex_home
            .as_ref()
            .is_some_and(|path| !path.is_absolute())
        {
            return Err(Failure::Configuration("codex_home must be absolute"));
        }
        if self.request_timeout.is_zero()
            || self.request_timeout > Duration::from_secs(300)
            || self.shutdown_timeout.is_zero()
            || self.shutdown_timeout > Duration::from_secs(30)
        {
            return Err(Failure::Configuration("timeouts outside supported bounds"));
        }
        if self.config_overrides.len() > 128
            || self.config_overrides.iter().map(String::len).sum::<usize>() > 64 * 1024
        {
            return Err(Failure::Configuration("too many config overrides"));
        }
        Ok(())
    }

    fn command(&self) -> Command {
        let mut command = Command::new(&self.executable);
        command
            .current_dir(&self.cwd)
            .kill_on_drop(true)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        if let Some(home) = &self.codex_home {
            command.env("CODEX_HOME", home);
        }
        command
    }

    async fn verify_version(&self) -> Result<(), Failure> {
        let mut child = self
            .command()
            .arg("--version")
            .spawn()
            .map_err(|error| Failure::Spawn(error.kind()))?;
        let stdout = child.stdout.take().ok_or(Failure::WorkerFailed)?;
        let stderr = child.stderr.take().ok_or(Failure::WorkerFailed)?;
        let probe = async {
            let (out, _, status) = tokio::try_join!(
                bounded_read(stdout, 1024),
                bounded_read(stderr, 64 * 1024),
                async {
                    child.wait().await.map_err(|error| Failure::Io {
                        stream: "version wait",
                        kind: error.kind(),
                    })
                }
            )?;
            if !status.success() || out != format!("codex-cli {CODEX_VERSION}\n").as_bytes() {
                return Err(Failure::VersionMismatch);
            }
            Ok(())
        };
        match tokio::time::timeout(self.request_timeout, probe).await {
            Ok(Ok(())) => Ok(()),
            result => {
                child.kill().await.map_err(|error| Failure::Io {
                    stream: "version cleanup",
                    kind: error.kind(),
                })?;
                result.unwrap_or(Err(Failure::Timeout))
            }
        }
    }
}

pub(crate) type Payload = Box<dyn Any + Send>;
pub(crate) type Completion = oneshot::Sender<Result<Payload, CallError>>;

pub(crate) struct InFlight {
    pub key: RequestKey,
    pub completion: Completion,
    pub decode: fn(Value) -> Result<Payload, Failure>,
    pub started: Arc<AtomicBool>,
    pub cancelled: Arc<AtomicBool>,
    pub deadline: Instant,
    pub await_response: bool,
    pub _slot: OwnedSemaphorePermit,
}

pub(crate) enum Submission {
    Request {
        method: &'static str,
        bytes: Vec<u8>,
    },
    Initialized {
        bytes: Vec<u8>,
    },
    Response {
        token: ServerRequestToken,
        response: ServerResponse,
    },
}

pub(crate) struct Operation {
    pub flight: InFlight,
    pub submission: Submission,
    pub bytes_permit: OwnedSemaphorePermit,
}

struct Inner {
    generation: Generation,
    next_id: AtomicU64,
    operations: mpsc::Sender<Operation>,
    slots: Arc<Semaphore>,
    bytes: Arc<Semaphore>,
    signal: Arc<Signal>,
    state: watch::Receiver<Lifecycle>,
    timeout: Duration,
}

impl Drop for Inner {
    fn drop(&mut self) {
        self.signal.close();
    }
}

#[derive(Clone)]
pub struct Codex {
    inner: Arc<Inner>,
}

/// An owned pending RPC. Dropping it before its first write cancels that queued
/// RPC; after writing starts the adapter still correlates/drains the response.
/// Approval responses, once submitted to the owner, are not cancelled on drop.
pub struct Pending<T> {
    pub key: RequestKey,
    receiver: oneshot::Receiver<Result<Payload, CallError>>,
    cancelled: Arc<AtomicBool>,
    started: Arc<AtomicBool>,
    _result: PhantomData<T>,
}

impl<T: Send + 'static> Pending<T> {
    pub async fn result(mut self) -> Result<T, CallError> {
        let result = (&mut self.receiver).await.unwrap_or_else(|_| {
            Err(CallError {
                request: Some(self.key.clone()),
                outcome: if self.started.load(Ordering::Acquire) {
                    Outcome::OutcomeUnknown
                } else {
                    Outcome::NotSent
                },
                failure: Failure::WorkerFailed,
            })
        })?;
        result
            .downcast::<T>()
            .map(|result| *result)
            .map_err(|_| CallError {
                request: Some(self.key.clone()),
                outcome: Outcome::OutcomeUnknown,
                failure: Failure::WorkerFailed,
            })
    }
}

impl<T> Drop for Pending<T> {
    fn drop(&mut self) {
        self.cancelled.store(true, Ordering::Release);
    }
}

/// Single consumer of ordered events. Closing/dropping this stream terminates
/// the adapter so that approvals and terminal events cannot be lost silently.
pub struct Events {
    receiver: mpsc::Receiver<QueuedEvent>,
    signal: Arc<Signal>,
}

impl Events {
    pub async fn recv(&mut self) -> Option<Event> {
        self.receiver.recv().await.map(|event| event.event)
    }
}

impl Drop for Events {
    fn drop(&mut self) {
        self.signal.fail(Failure::Capacity("event consumer closed"));
    }
}

impl Codex {
    pub async fn spawn(options: Options) -> Result<(Self, Events), crate::StartupError> {
        options.validate()?;
        options.verify_version().await?;
        let mut command = options.command();
        command
            .arg("app-server")
            .arg("--listen")
            .arg("stdio://")
            .stdin(Stdio::piped());
        for config in &options.config_overrides {
            command.arg("-c").arg(config);
        }
        let child = command
            .spawn()
            .map_err(|error| Failure::Spawn(error.kind()))?;
        let generation = Generation(Uuid::now_v7());
        let signal = Arc::new(Signal::default());
        let (operations, receiver) = mpsc::channel(MAX_PENDING_REQUESTS);
        let (events_tx, events_rx) = mpsc::channel(MAX_EVENTS);
        let (state_tx, state) = watch::channel(Lifecycle::Starting);
        let bytes = Arc::new(Semaphore::new(MAX_QUEUE_BYTES));
        let adapter = Self {
            inner: Arc::new(Inner {
                generation,
                next_id: AtomicU64::new(0),
                operations,
                slots: Arc::new(Semaphore::new(MAX_PENDING_REQUESTS)),
                bytes: bytes.clone(),
                signal: signal.clone(),
                state,
                timeout: options.request_timeout,
            }),
        };
        let diagnostics = Arc::new(Mutex::new(DiagnosticBuffer::default()));
        runtime::start(runtime::Runtime {
            child,
            operations: receiver,
            events: events_tx,
            state: state_tx,
            signal: signal.clone(),
            output_bytes: bytes,
            diagnostics,
            generation,
            shutdown_timeout: options.shutdown_timeout,
            write_timeout: options.request_timeout,
        });
        let events = Events {
            receiver: events_rx,
            signal,
        };
        let initialize = adapter.call::<InitializeResponse>("initialize", &json!({
            "clientInfo": { "name": "aster", "title": "Aster", "version": env!("CARGO_PKG_VERSION") },
            "capabilities": { "experimentalApi": true }
        }));
        let initialized = async {
            initialize
                .map_err(|error| error.failure)?
                .result()
                .await
                .map_err(|error| error.failure)?;
            let bytes = encode(&json!({"method": "initialized"}))?;
            let size = bytes.len();
            adapter
                .submit::<()>(Submission::Initialized { bytes }, size, false)
                .map_err(|error| error.failure)?
                .result()
                .await
                .map_err(|error| error.failure)
        }
        .await;
        if let Err(error) = initialized {
            adapter.inner.signal.fail(error.clone());
            let close_report = adapter.close().await;
            return Err(crate::StartupError {
                failure: error,
                close_report: Some(Box::new(close_report)),
            });
        }
        Ok((adapter, events))
    }

    pub fn generation(&self) -> Generation {
        self.inner.generation
    }
    pub fn lifecycle(&self) -> Lifecycle {
        self.inner.state.borrow().clone()
    }

    /// Idempotently stop, close stdin, wait (then kill if needed), and reap the
    /// child. The report preserves a prior fatal error and all ambiguous calls.
    pub async fn close(&self) -> CloseReport {
        self.inner.signal.close();
        self.wait_closed().await
    }

    pub async fn wait_closed(&self) -> CloseReport {
        let mut state = self.inner.state.clone();
        loop {
            if let Lifecycle::Closed(report) = &*state.borrow() {
                return report.as_ref().clone();
            }
            if state.changed().await.is_err() {
                return CloseReport::worker_failed(self.generation());
            }
        }
    }

    pub fn thread_start(
        &self,
        params: ThreadStartParams,
    ) -> Result<Pending<ThreadResponse>, CallError> {
        self.call("thread/start", &params)
    }

    /// The execution owner supplies an ID from its durable Aster-owned registry.
    /// Do not pass arbitrary desktop thread IDs to this method.
    pub fn thread_resume(
        &self,
        params: ThreadResumeParams,
    ) -> Result<Pending<ThreadResponse>, CallError> {
        self.call("thread/resume", &params)
    }

    pub fn thread_read(
        &self,
        params: ThreadReadParams,
    ) -> Result<Pending<ThreadReadResponse>, CallError> {
        self.call("thread/read", &params)
    }

    pub fn turn_start(&self, params: TurnStartParams) -> Result<Pending<TurnResponse>, CallError> {
        self.call("turn/start", &params)
    }

    pub fn turn_steer(
        &self,
        target: TurnTarget,
        input: Vec<UserInput>,
        client_user_message_id: Option<String>,
    ) -> Result<Pending<TurnSteerResponse>, CallError> {
        self.check_generation(target.generation)?;
        self.call(
            "turn/steer",
            &TurnSteerParams {
                thread_id: target.thread_id,
                expected_turn_id: target.turn_id,
                input,
                client_user_message_id,
            },
        )
    }

    pub fn turn_interrupt(&self, target: TurnTarget) -> Result<Pending<Fields>, CallError> {
        self.check_generation(target.generation)?;
        self.call(
            "turn/interrupt",
            &TurnInterruptParams {
                thread_id: target.thread_id,
                turn_id: target.turn_id,
            },
        )
    }

    /// Completion confirms only that the response was written to stdin. Wait for
    /// serverRequest/resolved or subsequent turn events for remote progress.
    pub fn respond_command(
        &self,
        token: ServerRequestToken,
        decision: CommandDecision,
    ) -> Result<Pending<()>, CallError> {
        self.respond(token, ServerResponse::Command(decision))
    }

    pub fn respond_file_change(
        &self,
        token: ServerRequestToken,
        decision: FileChangeDecision,
    ) -> Result<Pending<()>, CallError> {
        self.respond(token, ServerResponse::FileChange(decision))
    }

    pub fn respond_input(
        &self,
        token: ServerRequestToken,
        answers: Answers,
    ) -> Result<Pending<()>, CallError> {
        self.respond(token, ServerResponse::UserInput(answers))
    }

    pub fn respond_permissions(
        &self,
        token: ServerRequestToken,
        decision: PermissionDecision,
    ) -> Result<Pending<()>, CallError> {
        self.respond(token, ServerResponse::Permissions(decision))
    }

    fn check_generation(&self, generation: Generation) -> Result<(), CallError> {
        if generation != self.generation() {
            return Err(CallError::not_sent(Failure::StaleGeneration));
        }
        Ok(())
    }

    fn respond(
        &self,
        token: ServerRequestToken,
        response: ServerResponse,
    ) -> Result<Pending<()>, CallError> {
        self.check_generation(token.generation)?;
        // Bound the retained proposal before moving it into the actor queue.
        let size = encode(&response).map_err(CallError::not_sent)?.len();
        self.submit(Submission::Response { token, response }, size, false)
    }

    fn call<T: DeserializeOwned + Send + 'static>(
        &self,
        method: &'static str,
        params: &impl Serialize,
    ) -> Result<Pending<T>, CallError> {
        let bytes = encode(params).map_err(CallError::not_sent)?;
        let size = bytes.len();
        self.submit(Submission::Request { method, bytes }, size, true)
    }

    fn submit<T: DeserializeOwned + Send + 'static>(
        &self,
        submission: Submission,
        size: usize,
        await_response: bool,
    ) -> Result<Pending<T>, CallError> {
        if self.inner.signal.is_stopped() {
            return Err(CallError::not_sent(Failure::Closed));
        }
        let slot = self
            .inner
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| CallError::not_sent(Failure::Capacity("pending requests")))?;
        let bytes_permit = self
            .inner
            .bytes
            .clone()
            .try_acquire_many_owned(size as u32)
            .map_err(|_| CallError::not_sent(Failure::Capacity("outbound bytes")))?;
        let number = self
            .inner
            .next_id
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
            .map_err(|_| CallError::not_sent(Failure::Capacity("request identities")))?;
        let key = RequestKey {
            generation: self.generation(),
            id: RequestId::String(format!("aster-{number}")),
        };
        let (completion, receiver) = oneshot::channel();
        let started = Arc::new(AtomicBool::new(false));
        let cancelled = Arc::new(AtomicBool::new(false));
        let flight = InFlight {
            key: key.clone(),
            completion,
            decode: |value| {
                serde_json::from_value::<T>(value)
                    .map(|result| Box::new(result) as Payload)
                    .map_err(|_| Failure::Protocol("invalid RPC result"))
            },
            started: started.clone(),
            cancelled: cancelled.clone(),
            deadline: Instant::now() + self.inner.timeout,
            await_response,
            _slot: slot,
        };
        self.inner
            .operations
            .try_send(Operation {
                flight,
                submission,
                bytes_permit,
            })
            .map_err(|error| {
                CallError::not_sent(match error {
                    mpsc::error::TrySendError::Closed(_) => Failure::Closed,
                    mpsc::error::TrySendError::Full(_) => Failure::Capacity("operation queue"),
                })
            })?;
        Ok(Pending {
            key,
            receiver,
            cancelled,
            started,
            _result: PhantomData,
        })
    }
}
