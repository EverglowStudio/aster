//! Durable owner facts and volatile live capabilities over an existing route.
//! No route ownership, process supervision or durable command queue lives here.
pub mod wire;

use super::{
    DeliveryAcceptance, EXECUTION_CALL_TIMEOUT, ExecutionObservation, MAX_EXECUTION_RESPONSE_BYTES,
    ReceiptChanges, ReceiptCursor, command::*,
};
use crate::proto::aster::execution::v1 as pb;
use aster_codex_protocol::Generation;
use futures::stream::BoxStream;
use weft_core::{
    client::Client,
    relay::{RelayCommand, RelayTarget},
};

pub const PUBLISHER_HEADER: &str = "x-aster-execution-publisher";
pub const MAX_FACT_BYTES: usize = 1024 * 1024;

#[derive(Clone, Debug)]
pub struct OwnerDelivery {
    pub identity: RelayCommand,
    pub relay_revision: u64,
    pub result: DeliveryAcceptance,
}
#[derive(Clone, Debug)]
pub struct OwnerFact {
    pub receipt: CommandReceipt,
    pub withdrawal: Option<Withdrawal>,
}
#[derive(Clone, Debug)]
pub struct OwnerFactChange {
    /// Cloud projection position, distinct from the owner's receipt revision.
    pub revision: u64,
    pub fact: OwnerFact,
}
#[derive(Clone, Debug)]
pub struct OwnerFactsPage {
    pub entries: Vec<OwnerFactChange>,
    pub through: u64,
    pub has_more: bool,
}
#[derive(Clone)]
pub struct FactsSnapshot {
    pub revision: u64,
    pub source_cursor: Option<ReceiptCursor>,
    /// None means there is no current owner capability. It is not a closed receipt.
    pub live: Option<ExecutionObservation>,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FactsSignal {
    pub revision: u64,
    pub live_revision: u64,
}
#[derive(Clone)]
pub struct PublisherLease {
    pub token: String,
    pub incarnation_revision: u64,
    pub generation: Generation,
    pub source_cursor: Option<ReceiptCursor>,
}

#[derive(Clone)]
pub enum PublisherEvent {
    Lease(PublisherLease),
    Response(Box<VolatileResponse>),
}

#[derive(Clone)]
pub struct VolatileResponse {
    pub delivery_id: u64,
    pub envelope: CommandEnvelope,
}

/// Borrow a verified authenticated Client. Dropping a facts client does not close it.
#[derive(Clone)]
pub struct ExecutionFactsClient {
    client: Client,
    target: RelayTarget,
    publisher_token: Option<String>,
}
impl ExecutionFactsClient {
    pub fn connect(client: Client, target: RelayTarget) -> Result<Self> {
        super::wire::scope(&target)?;
        if client.connection().is_none() {
            return Err(invalid("facts connection"));
        }
        Ok(Self {
            client,
            target,
            publisher_token: None,
        })
    }
    /// Only native publisher composition supplies this independent configured secret.
    /// Reader, Owner and relay authentication are unchanged.
    pub fn with_publisher_token(mut self, token: String) -> Result<Self> {
        validate_publisher_token(&token)?;
        self.publisher_token = Some(token);
        Ok(self)
    }
    fn rpc(
        &self,
        writing: bool,
    ) -> Result<pb::ExecutionFactsClient<weft_core::transport::Transport>> {
        let (transport, mut config) = self
            .client
            .connection()
            .ok_or_else(|| invalid("facts connection"))?;
        let mut headers = config.default_headers().clone();
        headers.remove(PUBLISHER_HEADER);
        config = config.with_default_headers(headers);
        if writing && let Some(token) = &self.publisher_token {
            config = config.with_default_header(PUBLISHER_HEADER, token.as_str());
            let mut headers = config.default_headers().clone();
            if let Some(value) = headers.get_mut(PUBLISHER_HEADER) {
                value.set_sensitive(true);
            }
            config = config.with_default_headers(headers);
        }
        Ok(pb::ExecutionFactsClient::new(
            transport,
            config
                .with_default_max_message_size(MAX_EXECUTION_RESPONSE_BYTES)
                .with_default_element_memory_limit(MAX_EXECUTION_RESPONSE_BYTES * 2),
        ))
    }
    async fn call<T>(&self, future: impl std::future::Future<Output = Result<T>>) -> Result<T> {
        self.client
            .run(async { weft_core::timeout(EXECUTION_CALL_TIMEOUT, future).await? })
            .await
    }
    fn session(&self, lease: &PublisherLease) -> Result<pb::PublisherSession> {
        Ok(pb::PublisherSession {
            scope: Some(super::wire::scope(&self.target)?).into(),
            lease: Some(wire::encode_lease(lease.clone())?).into(),
            ..Default::default()
        })
    }
    pub async fn query(&self, command_id: String) -> Result<Option<OwnerFact>> {
        identifier(&command_id)?;
        self.call(async {
            self.rpc(false)?
                .query(pb::QueryCommand {
                    scope: Some(super::wire::scope(&self.target)?).into(),
                    command_id,
                    ..Default::default()
                })
                .await?
                .into_owned()
                .fact
                .into_option()
                .map(wire::fact)
                .transpose()
        })
        .await
    }
    /// Deliver one live answer without retaining its payload in relay or SQL.
    /// An error may follow owner acceptance. Query the original ID; never infer
    /// permission to resend from a missing receipt or a lost unary response.
    pub async fn respond(&self, envelope: CommandEnvelope) -> Result<CommandReceipt> {
        wire::validate_response(&envelope)?;
        if envelope.identity.target != self.target {
            return Err(weft_core::ConnectError::permission_denied(
                "response target mismatch",
            ));
        }
        let identity = envelope.identity.clone();
        let request = super::wire::submit(envelope)?;
        self.call(async {
            let receipt =
                super::wire::receipt(self.rpc(false)?.respond(request).await?.into_owned())?;
            wire::validate_receipt(&receipt)?;
            if receipt.command_id != identity.command_id || receipt.digest != identity.digest {
                return Err(conflict());
            }
            Ok(receipt)
        })
        .await
    }
    pub async fn facts_changes(&self, after: u64, limit: u32) -> Result<OwnerFactsPage> {
        wire::check_page(after, limit)?;
        self.call(async {
            wire::page(
                self.rpc(false)?
                    .facts_changes(pb::PageCommands {
                        scope: Some(super::wire::scope(&self.target)?).into(),
                        after,
                        limit,
                        ..Default::default()
                    })
                    .await?
                    .into_owned(),
                after,
                limit,
            )
        })
        .await
    }
    pub async fn snapshot(&self) -> Result<FactsSnapshot> {
        self.call(async {
            wire::snapshot(
                self.rpc(false)?
                    .snapshot(super::wire::scope(&self.target)?)
                    .await?
                    .into_owned(),
            )
        })
        .await
    }
    pub fn watch(&self) -> BoxStream<'static, Result<FactsSignal>> {
        let this = self.clone();
        self.client.shared_watch(async move {
            let mut response = weft_core::timeout(EXECUTION_CALL_TIMEOUT, this.rpc(false)?.watch(super::wire::scope(&this.target)?)).await??;
            Ok(Box::pin(async_stream::try_stream! {
                while let Some(value) = response.message().await? {
                    let value = value.to_owned_message();
                    yield FactsSignal { revision: value.revision, live_revision: value.live_revision };
                }
            }) as BoxStream<'static, Result<FactsSignal>>)
        })
    }
    /// Keep polling/holding this stream through publication. Drop releases the guard.
    /// SourceCursor must renew it before 30 seconds; renewal cannot revive expiration.
    pub fn publisher(
        &self,
        incarnation_revision: u64,
        generation: Generation,
    ) -> BoxStream<'static, Result<PublisherEvent>> {
        let this = self.clone();
        self.client.shared_watch(async move {
            wire::incarnation(incarnation_revision)?;
            let mut response = weft_core::timeout(EXECUTION_CALL_TIMEOUT, this.rpc(true)?.publisher(pb::OpenPublisher {
                scope: Some(super::wire::scope(&this.target)?).into(), incarnation_revision, generation: generation.to_string(), ..Default::default()
            })).await??;
            Ok(Box::pin(async_stream::try_stream! {
                while let Some(value) = response.message().await? { yield wire::publisher_event(value.to_owned_message())?; }
            }) as BoxStream<'static, Result<PublisherEvent>>)
        })
    }
    /// Complete a single delivery after publishing the actual owner receipt via
    /// normal facts. Failure carries only its code; no answer or arbitrary detail.
    pub async fn complete_response(
        &self,
        lease: &PublisherLease,
        delivery_id: u64,
        result: Result<CommandReceipt>,
    ) -> Result<()> {
        wire::incarnation(delivery_id)?;
        let request = pb::ResponseCompletion {
            session: Some(self.session(lease)?).into(),
            delivery_id,
            result: Some(wire::encode_response_result(result)?),
            ..Default::default()
        };
        self.call(async {
            self.rpc(true)?.complete_response(request).await?;
            Ok(())
        })
        .await
    }
    pub async fn source_cursor(&self, lease: &PublisherLease) -> Result<Option<ReceiptCursor>> {
        self.call(async {
            self.rpc(true)?
                .source_cursor(self.session(lease)?)
                .await?
                .into_owned()
                .cursor
                .into_option()
                .map(super::wire::cursor)
                .transpose()
        })
        .await
    }
    pub async fn publish(
        &self,
        lease: &PublisherLease,
        after: Option<ReceiptCursor>,
        page: ReceiptChanges,
        deliveries: Vec<OwnerDelivery>,
    ) -> Result<Option<ReceiptCursor>> {
        super::wire::check_changes(&page, after.as_ref(), MAX_PAGE)?;
        if deliveries.len() > MAX_PAGE as usize {
            return Err(capacity());
        }
        let request = pb::PublishFacts {
            session: Some(self.session(lease)?).into(),
            after: after.map(super::wire::encode_cursor).into(),
            page: Some(super::wire::encode_receipt_changes(page)?).into(),
            deliveries: deliveries
                .into_iter()
                .map(wire::encode_delivery)
                .collect::<Result<_>>()?,
            ..Default::default()
        };
        super::wire::check_size(&request, MAX_FACT_BYTES)?;
        self.call(async {
            self.rpc(true)?
                .publish(request)
                .await?
                .into_owned()
                .cursor
                .into_option()
                .map(super::wire::cursor)
                .transpose()
        })
        .await
    }
    pub async fn publish_observation(
        &self,
        lease: &PublisherLease,
        observation: ExecutionObservation,
    ) -> Result<()> {
        let request = pb::PublishLive {
            session: Some(self.session(lease)?).into(),
            observation: Some(super::wire::encode_observation(observation)?).into(),
            ..Default::default()
        };
        super::wire::check_size(&request, MAX_EXECUTION_RESPONSE_BYTES)?;
        self.call(async {
            self.rpc(true)?.publish_observation(request).await?;
            Ok(())
        })
        .await
    }
}

/// Same bounded opaque credential grammar as the platform's existing bearer auth.
pub fn validate_publisher_token(token: &str) -> Result<()> {
    if !(32..=512).contains(&token.len())
        || !token
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-._~+/=".contains(&b))
    {
        return Err(invalid("invalid publisher credential"));
    }
    Ok(())
}
