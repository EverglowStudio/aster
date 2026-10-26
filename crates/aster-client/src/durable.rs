//! Unix-only durable commands. Borrows the original verified DaemonClient;
//! owns no replica, database, preparation worker, or automatic write retry.
pub mod wire;
use crate::{
    DaemonClient, Result,
    execution::{
        EXECUTION_CALL_TIMEOUT, ExecutionClient, ExecutionObservation,
        MAX_EXECUTION_RESPONSE_BYTES, command::*, wire as execution,
    },
    outgoing::{
        MAX_OUTBOX_PAGE_BYTES, MAX_PREPARATION_JSON_BYTES, OutboxEntry, OutboxPage, Preparation,
    },
    proto::aster::execution::v1 as pb,
};
use futures::stream::BoxStream;
use weft_core::{ConnectError, relay::RelayTarget, transport::Transport};

pub const MAX_DURABLE_REQUEST_BYTES: usize = MAX_PREPARATION_JSON_BYTES * 2 + 4096;
pub const MAX_DURABLE_RESPONSE_BYTES: usize = MAX_EXECUTION_RESPONSE_BYTES + 4096;

#[derive(Clone, Debug)]
pub struct DurableFailure {
    pub code: String,
    pub message: String,
}
#[derive(Clone)]
pub struct DurableSnapshot {
    pub target: RelayTarget,
    pub sequence: u64,
    pub live: Option<ExecutionObservation>,
    pub observation_error: Option<DurableFailure>,
    pub failure: Option<DurableFailure>,
    pub closed: bool,
}

#[derive(Clone)]
pub struct DaemonCommands {
    daemon: DaemonClient,
    target: RelayTarget,
}
impl DaemonCommands {
    pub async fn open(daemon: DaemonClient) -> Result<Self> {
        let info = daemon.describe().await?;
        let this = Self {
            daemon,
            target: RelayTarget {
                app_id: "aster".into(),
                workspace_id: info.workspace,
                node_id: info.node_id,
            },
        };
        let target = this
            .call(async {
                Ok(this
                    .rpc()?
                    .describe(execution::scope(&this.target)?)
                    .await?
                    .into_owned())
            })
            .await?;
        if execution::target(target)? != this.target {
            return Err(ConnectError::permission_denied("durable target mismatch"));
        }
        Ok(this)
    }
    pub fn target(&self) -> RelayTarget {
        self.target.clone()
    }
    pub fn lifetime(&self) -> weft_core::CancellationToken {
        self.daemon.platform_client().lifetime()
    }
    fn execution(&self) -> Result<ExecutionClient> {
        ExecutionClient::connect(
            self.daemon.platform_client(),
            self.target.workspace_id.clone(),
            self.target.node_id.clone(),
        )
    }
    /// Owner receipts include commands admitted by other clients, without
    /// inventing entries in this daemon's outgoing store.
    pub async fn receipts(&self, after: u64, limit: u32) -> Result<CommandPage> {
        self.daemon.describe().await?;
        self.execution()?.page(after, limit).await
    }
    /// Explicitly read back the owner's original thread; never submit a command.
    pub async fn reconcile(&self, conversation_id: String) -> Result<()> {
        self.daemon.describe().await?;
        self.execution()?.reconcile(conversation_id).await
    }
    fn rpc(&self) -> Result<pb::DurableCommandsClient<Transport>> {
        let client = self.daemon.platform_client();
        let (transport, config) = client
            .connection()
            .ok_or_else(|| invalid("daemon connection"))?;
        Ok(pb::DurableCommandsClient::new(
            transport,
            config
                .with_default_max_message_size(
                    MAX_DURABLE_REQUEST_BYTES.max(MAX_DURABLE_RESPONSE_BYTES),
                )
                .with_default_element_memory_limit(
                    MAX_DURABLE_REQUEST_BYTES.max(MAX_DURABLE_RESPONSE_BYTES) * 2,
                ),
        ))
    }
    async fn call<T>(&self, future: impl std::future::Future<Output = Result<T>>) -> Result<T> {
        self.daemon
            .platform_client()
            .run(async { weft_core::timeout(EXECUTION_CALL_TIMEOUT, future).await? })
            .await
    }
    pub async fn prepare(
        &self,
        command_id: String,
        preparation: Preparation,
    ) -> Result<OutboxEntry> {
        identifier(&command_id)?;
        let preparation = wire::encode_preparation(&preparation)?;
        self.daemon.describe().await?;
        let value = self
            .call(async {
                Ok(self
                    .rpc()?
                    .prepare(pb::PrepareCommand {
                        scope: Some(execution::scope(&self.target)?).into(),
                        command_id,
                        preparation,
                        ..Default::default()
                    })
                    .await?
                    .into_owned())
            })
            .await?;
        wire::entry(value, &self.target)
    }
    pub async fn control(
        &self,
        command_id: String,
        conversation_id: String,
        command: Command,
    ) -> Result<OutboxEntry> {
        if !matches!(
            command,
            Command::Interrupt { .. }
                | Command::RespondApproval { .. }
                | Command::RespondInput { .. }
        ) {
            return Err(invalid("durable control"));
        }
        let envelope = CommandEnvelope::new(
            self.target.workspace_id.clone(),
            self.target.node_id.clone(),
            command_id,
            CommandPayload {
                conversation_id,
                command,
            },
        )?;
        self.daemon.describe().await?;
        let value = self
            .call(async {
                Ok(self
                    .rpc()?
                    .control(execution::submit(envelope)?)
                    .await?
                    .into_owned())
            })
            .await?;
        wire::entry(value, &self.target)
    }
    pub async fn query(&self, command_id: String) -> Result<Option<OutboxEntry>> {
        identifier(&command_id)?;
        self.call(async {
            self.rpc()?
                .query(pb::QueryCommand {
                    scope: Some(execution::scope(&self.target)?).into(),
                    command_id,
                    ..Default::default()
                })
                .await?
                .into_owned()
                .entry
                .into_option()
                .map(|v| wire::entry(v, &self.target))
                .transpose()
        })
        .await
    }
    pub async fn page(&self, after: u64, limit: u32) -> Result<OutboxPage> {
        if !(1..=MAX_PAGE).contains(&limit) {
            return Err(invalid("outgoing page limit"));
        }
        self.call(async {
            let value = self
                .rpc()?
                .page(pb::PageCommands {
                    scope: Some(execution::scope(&self.target)?).into(),
                    after,
                    limit,
                    ..Default::default()
                })
                .await?
                .into_owned();
            execution::check_size(&value, MAX_OUTBOX_PAGE_BYTES * 2)?;
            if value.entries.len() > limit as usize
                || value.through < after
                || (value.has_more && value.through <= after)
            {
                return Err(invalid("outgoing page cursor"));
            }
            let entries = value
                .entries
                .into_iter()
                .map(|v| wire::entry(v, &self.target))
                .collect::<Result<Vec<_>>>()?;
            let mut previous = after;
            for entry in &entries {
                if entry.sequence <= previous || entry.sequence > value.through {
                    return Err(invalid("outgoing page order"));
                }
                previous = entry.sequence;
            }
            Ok(OutboxPage {
                entries,
                through: value.through,
                has_more: value.has_more,
            })
        })
        .await
    }
    pub async fn withdraw(&self, command_id: String) -> Result<OutboxEntry> {
        identifier(&command_id)?;
        self.daemon.describe().await?;
        self.call(async {
            wire::entry(
                self.rpc()?
                    .withdraw(pb::QueryCommand {
                        scope: Some(execution::scope(&self.target)?).into(),
                        command_id,
                        ..Default::default()
                    })
                    .await?
                    .into_owned(),
                &self.target,
            )
        })
        .await
    }
    pub fn watch(&self) -> BoxStream<'static, Result<DurableSnapshot>> {
        let this = self.clone();
        self.daemon.platform_client().shared_watch(async move {
            this.daemon.describe().await?;
            let mut stream = this.rpc()?.watch(execution::scope(&this.target)?).await?;
            Ok(Box::pin(async_stream::try_stream! {
                while let Some(value) = stream.message().await? {
                    let value = wire::snapshot(value.to_owned_message(), &this.target)?;
                    let closed = value.closed;
                    yield value;
                    if closed { break; }
                }
            })
                as BoxStream<'static, Result<DurableSnapshot>>)
        })
    }
}
