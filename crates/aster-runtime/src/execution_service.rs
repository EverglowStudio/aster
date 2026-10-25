//! Actual `aster-runtime` execution operations over the portable Connect contract.
//! Authentication/endpoint ownership belongs to the host; this service pins one scope.
use crate::execution::ExecutionHandle;
use aster_client::{
    execution::{
        ExecutionBackend, ExecutionObservation, ExecutionState, MAX_EXECUTION_RESPONSE_BYTES,
        PendingRequest, ReceiptChanges, ReceiptCursor, command::*, wire,
    },
    proto::aster::execution::v1 as pb,
};
use connectrpc::{RequestContext, Response, ServiceRequest, ServiceResult};
use futures::{future::BoxFuture, stream::BoxStream};
use std::sync::Arc;
use weft_core::{
    ConnectError,
    relay::{RelayCommand, RelayTarget},
};

impl ExecutionBackend for ExecutionHandle {
    fn target(&self) -> RelayTarget {
        self.target()
    }
    fn accept(&self, command: CommandEnvelope) -> BoxFuture<'_, Result<CommandReceipt>> {
        Box::pin(self.accept(command))
    }
    fn withdraw(&self, command: RelayCommand) -> BoxFuture<'_, Result<Withdrawal>> {
        Box::pin(self.withdraw(command))
    }
    fn query(&self, command_id: String) -> BoxFuture<'_, Result<Option<CommandReceipt>>> {
        Box::pin(async move { self.query(&command_id).await })
    }
    fn page(&self, after: u64, limit: u32) -> BoxFuture<'_, Result<CommandPage>> {
        Box::pin(self.page(after, limit))
    }
    fn requests(&self) -> BoxFuture<'_, Result<Vec<PendingRequest>>> {
        Box::pin(self.requests())
    }
    fn receipt_changes(
        &self,
        after: Option<ReceiptCursor>,
        limit: u32,
    ) -> BoxFuture<'_, Result<ReceiptChanges>> {
        Box::pin(self.receipt_changes(after, limit))
    }
    fn observation(&self) -> BoxFuture<'_, Result<ExecutionObservation>> {
        Box::pin(self.observation())
    }
    fn reconcile(&self, conversation_id: String) -> BoxFuture<'_, Result<()>> {
        Box::pin(self.reconcile(conversation_id))
    }
    fn changes(&self) -> BoxStream<'static, Result<ExecutionState>> {
        let mut changes = self.changes();
        Box::pin(async_stream::stream! {
            loop {
                let value = changes.borrow_and_update().clone();
                let closed = value.closed;
                yield Ok(value);
                if closed { break; }
                if changes.changed().await.is_err() {
                    yield Err(ConnectError::unavailable("execution owner ended without a close state"));
                    break;
                }
            }
        })
    }
}

#[derive(Clone)]
pub struct ExecutionService {
    handle: ExecutionHandle,
}

impl ExecutionService {
    pub fn new(handle: ExecutionHandle) -> Self {
        Self { handle }
    }
    /// The host must use its authenticated router. Registration never creates an owner.
    pub fn register(self, router: connectrpc::Router) -> connectrpc::Router {
        let mut router = pb::ExecutionControlExt::register(Arc::new(self), router);
        for name in [
            "Describe",
            "Accept",
            "Withdraw",
            "Query",
            "Page",
            "Requests",
            "Reconcile",
            "Watch",
            "ReceiptChanges",
            "Observation",
        ] {
            router = router.with_route_limits(
                &format!("/aster.execution.v1.ExecutionControl/{name}"),
                connectrpc::Limits::default()
                    .with_max_request_body_size(MAX_COMMAND_BYTES * 2)
                    .with_max_message_size(MAX_EXECUTION_RESPONSE_BYTES)
                    .with_element_memory_limit(MAX_EXECUTION_RESPONSE_BYTES * 2),
            );
        }
        router
    }
    fn check(&self, scope: Option<pb::Scope>) -> Result<()> {
        let target = wire::target(scope.ok_or_else(|| invalid("scope"))?)?;
        if target != self.handle.target() {
            return Err(ConnectError::permission_denied("execution target mismatch"));
        }
        Ok(())
    }
}

#[allow(refining_impl_trait)]
impl pb::ExecutionControl for ExecutionService {
    async fn describe(
        &self,
        _context: RequestContext,
        request: ServiceRequest<'_, pb::Scope>,
    ) -> ServiceResult<pb::Scope> {
        self.check(Some(request.to_owned_message()))?;
        Ok(Response::new(wire::scope(&self.handle.target())?))
    }
    async fn accept(
        &self,
        _context: RequestContext,
        request: ServiceRequest<'_, pb::SubmitCommand>,
    ) -> ServiceResult<pb::Receipt> {
        let command = wire::envelope(request.to_owned_message())?;
        self.check(Some(wire::scope(&command.identity.target)?))?;
        Ok(Response::new(wire::encode_receipt(
            self.handle.accept(command).await?,
        )?))
    }
    async fn withdraw(
        &self,
        _context: RequestContext,
        request: ServiceRequest<'_, pb::Identity>,
    ) -> ServiceResult<pb::Withdrawal> {
        let command = wire::command(request.to_owned_message())?;
        self.check(Some(wire::scope(&command.target)?))?;
        let (receipt, too_late) = match self.handle.withdraw(command).await? {
            Withdrawal::Withdrawn(receipt) => (receipt, false),
            Withdrawal::TooLate(receipt) => (receipt, true),
        };
        Ok(Response::new(pb::Withdrawal {
            receipt: Some(wire::encode_receipt(receipt)?).into(),
            too_late,
            ..Default::default()
        }))
    }
    async fn query(
        &self,
        _context: RequestContext,
        request: ServiceRequest<'_, pb::QueryCommand>,
    ) -> ServiceResult<pb::OptionalReceipt> {
        let request = request.to_owned_message();
        self.check(request.scope.into_option())?;
        identifier(&request.command_id)?;
        Ok(Response::new(pb::OptionalReceipt {
            receipt: self
                .handle
                .query(&request.command_id)
                .await?
                .map(wire::encode_receipt)
                .transpose()?
                .into(),
            ..Default::default()
        }))
    }
    async fn page(
        &self,
        _context: RequestContext,
        request: ServiceRequest<'_, pb::PageCommands>,
    ) -> ServiceResult<pb::ReceiptPage> {
        let request = request.to_owned_message();
        self.check(request.scope.into_option())?;
        let page = self.handle.page(request.after, request.limit).await?;
        Ok(Response::new(pb::ReceiptPage {
            entries: page
                .entries
                .into_iter()
                .map(wire::encode_receipt)
                .collect::<Result<_>>()?,
            through: page.through,
            has_more: page.has_more,
            ..Default::default()
        }))
    }
    async fn requests(
        &self,
        _context: RequestContext,
        request: ServiceRequest<'_, pb::Scope>,
    ) -> ServiceResult<pb::RequestsPage> {
        self.check(Some(request.to_owned_message()))?;
        Ok(Response::new(pb::RequestsPage {
            entries: self
                .handle
                .requests()
                .await?
                .into_iter()
                .map(wire::encode_request)
                .collect::<Result<_>>()?,
            ..Default::default()
        }))
    }
    async fn receipt_changes(
        &self,
        _context: RequestContext,
        request: ServiceRequest<'_, pb::ChangeReceipts>,
    ) -> ServiceResult<pb::ReceiptChangesPage> {
        let request = request.to_owned_message();
        self.check(request.scope.into_option())?;
        let after = request.after.into_option().map(wire::cursor).transpose()?;
        Ok(Response::new(wire::encode_receipt_changes(
            self.handle.receipt_changes(after, request.limit).await?,
        )?))
    }
    async fn observation(
        &self,
        _context: RequestContext,
        request: ServiceRequest<'_, pb::Scope>,
    ) -> ServiceResult<pb::ExecutionObservation> {
        self.check(Some(request.to_owned_message()))?;
        Ok(Response::new(wire::encode_observation(
            self.handle.observation().await?,
        )?))
    }
    async fn reconcile(
        &self,
        _context: RequestContext,
        request: ServiceRequest<'_, pb::Conversation>,
    ) -> ServiceResult<pb::Empty> {
        let request = request.to_owned_message();
        self.check(request.scope.into_option())?;
        self.handle.reconcile(request.conversation_id).await?;
        Ok(Response::new(pb::Empty::default()))
    }
    async fn watch(
        &self,
        _context: RequestContext,
        request: ServiceRequest<'_, pb::Scope>,
    ) -> ServiceResult<BoxStream<'static, Result<pb::State>>> {
        use futures::StreamExt;
        self.check(Some(request.to_owned_message()))?;
        Ok(Response::new(Box::pin(
            ExecutionBackend::changes(&self.handle).map(|v| v.map(wire::encode_state)),
        )))
    }
}
