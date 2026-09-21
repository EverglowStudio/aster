//! Portable execution commands and clients. No process, queue, or database owner.
pub mod command;
pub mod facts;
mod input;
mod observation;
pub mod wire;

pub use facts::{
    ExecutionFactsClient, FactsSignal, FactsSnapshot, OwnerDelivery, OwnerFact, OwnerFactChange,
    OwnerFactsPage, PublisherEvent, PublisherLease, VolatileResponse,
};
pub use input::{input_not_ready, is_input_not_ready};
pub use observation::{
    DeliveryAcceptance, ExecutionObservation, MAX_RECEIPT_PAGE_BYTES, ReceiptChanges, ReceiptCursor,
};

use crate::proto::aster::execution::v1 as pb;
use aster_codex_protocol::{ServerRequest, ServerRequestToken};
use command::*;
use futures::{future::BoxFuture, stream::BoxStream};
use std::sync::Arc;
use weft_core::{
    ConnectError,
    client::Client,
    relay::{RelayCommand, RelayTarget},
};

pub const MAX_EXECUTION_RESPONSE_BYTES: usize = 24 * 1024 * 1024;
pub const MAX_REQUESTS: usize = 128;
pub const EXECUTION_CALL_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

#[derive(Clone, Debug)]
pub struct ExecutionState {
    pub revision: u64,
    pub closed: bool,
    pub failure: Option<ConnectError>,
}

/// Only the complete token can answer this live request; observation grants no authority.
#[derive(Clone)]
pub struct PendingRequest {
    pub conversation_id: String,
    pub token: ServerRequestToken,
    pub request: Arc<ServerRequest>,
    pub responding: bool,
}

/// The real owner implements the same typed operations used by Connect.
/// Implementations retain accepted operations independently of a caller future.
pub trait ExecutionBackend: Send + Sync {
    fn target(&self) -> RelayTarget;
    fn accept(&self, command: CommandEnvelope) -> BoxFuture<'_, Result<CommandReceipt>>;
    fn withdraw(&self, command: RelayCommand) -> BoxFuture<'_, Result<Withdrawal>>;
    fn query(&self, command_id: String) -> BoxFuture<'_, Result<Option<CommandReceipt>>>;
    fn page(&self, after: u64, limit: u32) -> BoxFuture<'_, Result<CommandPage>>;
    fn receipt_changes(
        &self,
        after: Option<ReceiptCursor>,
        limit: u32,
    ) -> BoxFuture<'_, Result<ReceiptChanges>>;
    fn observation(&self) -> BoxFuture<'_, Result<ExecutionObservation>>;
    fn requests(&self) -> BoxFuture<'_, Result<Vec<PendingRequest>>>;
    fn reconcile(&self, conversation_id: String) -> BoxFuture<'_, Result<()>>;
    fn changes(&self) -> BoxStream<'static, Result<ExecutionState>>;
}

#[derive(Clone)]
enum Backend {
    Direct(Arc<dyn ExecutionBackend>),
    Connect(Client),
}

/// Borrows an existing owner or authenticated Weft connection. No automatic writes/retries.
#[derive(Clone)]
pub struct ExecutionClient {
    target: RelayTarget,
    backend: Backend,
}

impl ExecutionClient {
    pub fn direct(owner: Arc<dyn ExecutionBackend>) -> Result<Self> {
        let target = owner.target();
        wire::scope(&target)?;
        Ok(Self {
            target,
            backend: Backend::Direct(owner),
        })
    }
    pub fn connect(client: Client, workspace: String, node: String) -> Result<Self> {
        let target = RelayTarget {
            app_id: "aster".into(),
            workspace_id: workspace,
            node_id: node,
        };
        wire::scope(&target)?;
        if client.connection().is_none() {
            return Err(invalid("execution connection"));
        }
        Ok(Self {
            target,
            backend: Backend::Connect(client),
        })
    }
    pub fn target(&self) -> RelayTarget {
        self.target.clone()
    }
    fn rpc(
        &self,
        client: &Client,
    ) -> Result<pb::ExecutionControlClient<weft_core::transport::Transport>> {
        let (transport, config) = client
            .connection()
            .ok_or_else(|| invalid("execution connection"))?;
        Ok(pb::ExecutionControlClient::new(
            transport,
            config
                .with_default_max_message_size(MAX_EXECUTION_RESPONSE_BYTES)
                .with_default_element_memory_limit(MAX_EXECUTION_RESPONSE_BYTES * 2),
        ))
    }
    async fn call<T>(
        &self,
        client: &Client,
        future: impl std::future::Future<Output = Result<T>>,
    ) -> Result<T> {
        client
            .run(async { weft_core::timeout(EXECUTION_CALL_TIMEOUT, future).await? })
            .await
    }
    pub async fn describe(&self) -> Result<RelayTarget> {
        match &self.backend {
            Backend::Direct(_) => Ok(self.target()),
            Backend::Connect(client) => {
                let value = self
                    .call(client, async {
                        Ok(self
                            .rpc(client)?
                            .describe(wire::scope(&self.target)?)
                            .await?
                            .into_owned())
                    })
                    .await?;
                if wire::target(value)? != self.target {
                    return Err(ConnectError::permission_denied("execution target mismatch"));
                }
                Ok(self.target())
            }
        }
    }
    pub async fn accept(&self, command: CommandEnvelope) -> Result<CommandReceipt> {
        command.validate()?;
        self.check_target(&command.identity)?;
        match &self.backend {
            Backend::Direct(owner) => owner.accept(command).await,
            Backend::Connect(client) => {
                let request = wire::submit(command)?;
                self.call(client, async {
                    wire::receipt(self.rpc(client)?.accept(request).await?.into_owned())
                })
                .await
            }
        }
    }
    pub async fn withdraw(&self, command: RelayCommand) -> Result<Withdrawal> {
        self.check_target(&command)?;
        match &self.backend {
            Backend::Direct(owner) => owner.withdraw(command).await,
            Backend::Connect(client) => {
                self.call(client, async {
                    let value = self
                        .rpc(client)?
                        .withdraw(wire::identity(command)?)
                        .await?
                        .into_owned();
                    let receipt = wire::receipt(
                        value
                            .receipt
                            .into_option()
                            .ok_or_else(|| invalid("withdrawal receipt"))?,
                    )?;
                    Ok(if value.too_late {
                        Withdrawal::TooLate(receipt)
                    } else {
                        Withdrawal::Withdrawn(receipt)
                    })
                })
                .await
            }
        }
    }
    pub async fn query(&self, command_id: String) -> Result<Option<CommandReceipt>> {
        identifier(&command_id)?;
        match &self.backend {
            Backend::Direct(owner) => owner.query(command_id).await,
            Backend::Connect(client) => {
                self.call(client, async {
                    self.rpc(client)?
                        .query(pb::QueryCommand {
                            scope: Some(wire::scope(&self.target)?).into(),
                            command_id,
                            ..Default::default()
                        })
                        .await?
                        .into_owned()
                        .receipt
                        .into_option()
                        .map(wire::receipt)
                        .transpose()
                })
                .await
            }
        }
    }
    pub async fn page(&self, after: u64, limit: u32) -> Result<CommandPage> {
        if !(1..=MAX_PAGE).contains(&limit) {
            return Err(invalid("receipt page limit"));
        }
        match &self.backend {
            Backend::Direct(owner) => owner.page(after, limit).await,
            Backend::Connect(client) => {
                self.call(client, async {
                    let page = self
                        .rpc(client)?
                        .page(pb::PageCommands {
                            scope: Some(wire::scope(&self.target)?).into(),
                            after,
                            limit,
                            ..Default::default()
                        })
                        .await?
                        .into_owned();
                    if page.entries.len() > limit as usize {
                        return Err(capacity());
                    }
                    Ok(CommandPage {
                        entries: page
                            .entries
                            .into_iter()
                            .map(wire::receipt)
                            .collect::<Result<_>>()?,
                        through: page.through,
                        has_more: page.has_more,
                    })
                })
                .await
            }
        }
    }
    pub async fn receipt_changes(
        &self,
        after: Option<ReceiptCursor>,
        limit: u32,
    ) -> Result<ReceiptChanges> {
        wire::check_receipt_page(after.as_ref(), limit)?;
        match &self.backend {
            Backend::Direct(owner) => owner.receipt_changes(after, limit).await,
            Backend::Connect(client) => {
                self.call(client, async {
                    let page = self
                        .rpc(client)?
                        .receipt_changes(pb::ChangeReceipts {
                            scope: Some(wire::scope(&self.target)?).into(),
                            after: after.clone().map(wire::encode_cursor).into(),
                            limit,
                            ..Default::default()
                        })
                        .await?
                        .into_owned();
                    let page = wire::receipt_changes(page)?;
                    wire::check_changes(&page, after.as_ref(), limit)?;
                    Ok(page)
                })
                .await
            }
        }
    }

    pub async fn observation(&self) -> Result<ExecutionObservation> {
        match &self.backend {
            Backend::Direct(owner) => owner.observation().await,
            Backend::Connect(client) => {
                self.call(client, async {
                    wire::observation(
                        self.rpc(client)?
                            .observation(wire::scope(&self.target)?)
                            .await?
                            .into_owned(),
                    )
                })
                .await
            }
        }
    }

    pub async fn requests(&self) -> Result<Vec<PendingRequest>> {
        match &self.backend {
            Backend::Direct(owner) => owner.requests().await,
            Backend::Connect(client) => {
                self.call(client, async {
                    let page = self
                        .rpc(client)?
                        .requests(wire::scope(&self.target)?)
                        .await?
                        .into_owned();
                    if page.entries.len() > MAX_REQUESTS
                        || page.entries.iter().map(|v| v.request.len()).sum::<usize>()
                            > wire::MAX_REQUEST_CONTENT_BYTES
                                + MAX_REQUESTS * wire::REQUEST_TAG_BYTES
                    {
                        return Err(capacity());
                    }
                    page.entries.into_iter().map(wire::request).collect()
                })
                .await
            }
        }
    }
    pub async fn reconcile(&self, conversation_id: String) -> Result<()> {
        identifier(&conversation_id)?;
        match &self.backend {
            Backend::Direct(owner) => owner.reconcile(conversation_id).await,
            Backend::Connect(client) => {
                self.call(client, async {
                    self.rpc(client)?
                        .reconcile(pb::Conversation {
                            scope: Some(wire::scope(&self.target)?).into(),
                            conversation_id,
                            ..Default::default()
                        })
                        .await?;
                    Ok(())
                })
                .await
            }
        }
    }
    pub fn changes(&self) -> BoxStream<'static, Result<ExecutionState>> {
        match &self.backend {
            Backend::Direct(owner) => owner.changes(),
            Backend::Connect(client) => {
                let this = self.clone();
                let connection = client.clone();
                client.shared_watch(async move {
                    let mut response = weft_core::timeout(EXECUTION_CALL_TIMEOUT, this.rpc(&connection)?.watch(wire::scope(&this.target)?)).await??;
                    Ok(Box::pin(async_stream::try_stream! {
                        while let Some(value) = response.message().await? { yield wire::state(value.to_owned_message())?; }
                    }) as BoxStream<'static, Result<ExecutionState>>)
                })
            }
        }
    }
    fn check_target(&self, command: &RelayCommand) -> Result<()> {
        if command.target != self.target {
            return Err(ConnectError::permission_denied("execution target mismatch"));
        }
        command.validate().map_err(|_| invalid("command identity"))
    }
}
