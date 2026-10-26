//! Daemon-owned durable preparation, mounted only on the private Unix router.
use crate::Result;
use aster_client::{
    durable::{
        DurableFailure, DurableSnapshot, MAX_DURABLE_REQUEST_BYTES, MAX_DURABLE_RESPONSE_BYTES,
        wire,
    },
    execution::{
        command::{identifier, invalid},
        wire as execution,
    },
    outgoing::MAX_OUTBOX_PAGE_BYTES,
    proto::aster::execution::v1 as pb,
};
use aster_ui::{CommandRuntime, ConversationActions, RuntimeActions, RuntimeSnapshot, UiError};
use connectrpc::{RequestContext, Response, ServiceRequest, ServiceResult};
use futures::StreamExt;
use std::sync::Arc;
use weft_core::{ConnectError, ErrorCode};

#[derive(Clone)]
pub(crate) struct DurableService {
    actions: Arc<RuntimeActions>,
}
impl DurableService {
    pub fn new(runtime: Arc<CommandRuntime>) -> Result<Self> {
        Ok(Self {
            actions: ConversationActions::borrow_runtime(runtime).map_err(error)?,
        })
    }
    pub fn register(self, router: connectrpc::Router) -> connectrpc::Router {
        let mut router = pb::DurableCommandsExt::register(Arc::new(self), router);
        for method in [
            "Describe", "Prepare", "Control", "Query", "Page", "Withdraw", "Watch",
        ] {
            let request_limit = if method == "Prepare" {
                MAX_DURABLE_REQUEST_BYTES
            } else {
                aster_client::execution::command::MAX_COMMAND_BYTES * 2
            };
            router = router.with_route_limits(
                &format!("/aster.execution.v1.DurableCommands/{method}"),
                connectrpc::Limits::default()
                    .with_max_request_body_size(request_limit)
                    .with_max_message_size(MAX_DURABLE_RESPONSE_BYTES.max(request_limit))
                    .with_element_memory_limit(MAX_DURABLE_RESPONSE_BYTES.max(request_limit) * 2),
            );
        }
        router
    }
    fn check(&self, context: &RequestContext, scope: Option<pb::Scope>) -> Result<()> {
        if context.header("x-weft-pair").is_some() || context.header("x-weft-remote").is_some() {
            return Err(ConnectError::permission_denied(
                "durable commands cannot be forwarded",
            ));
        }
        if execution::target(scope.ok_or_else(|| invalid("scope"))?)? != self.actions.target() {
            return Err(ConnectError::permission_denied("durable target mismatch"));
        }
        let snapshot = self.actions.snapshot();
        if let Some(failure) = snapshot.failure {
            return Err(error(failure));
        }
        if snapshot.closed {
            return Err(ConnectError::unavailable("durable commands are closed"));
        }
        Ok(())
    }
}

// Preserve OutcomeUnknown as a transport uncertainty. The client applies the
// same UiError::write rule as local admission; it never retries a mutation.
pub(crate) fn error(value: UiError) -> ConnectError {
    let code = match value.code.as_str() {
        "InvalidArgument" => ErrorCode::InvalidArgument,
        "Conflict" => ErrorCode::Aborted,
        "ResourceExhausted" => ErrorCode::ResourceExhausted,
        "PermissionDenied" => ErrorCode::PermissionDenied,
        "Unauthenticated" => ErrorCode::Unauthenticated,
        "NotFound" => ErrorCode::NotFound,
        "FailedPrecondition" | "Closed" => ErrorCode::FailedPrecondition,
        "Cancelled" => ErrorCode::Canceled,
        "DeadlineExceeded" => ErrorCode::DeadlineExceeded,
        "OutcomeUnknown" | "Unavailable" => ErrorCode::Unavailable,
        _ => ErrorCode::Internal,
    };
    ConnectError::new(code, value.message.clone()).with_source(value)
}
fn snapshot(value: RuntimeSnapshot) -> Result<pb::DurableSnapshot> {
    let failure = |v: UiError| DurableFailure {
        code: v.code,
        message: v.message,
    };
    wire::encode_snapshot(DurableSnapshot {
        target: value.target,
        sequence: value.sequence,
        live: value.live.map(|v| v.observation),
        observation_error: value.observation_error.map(failure),
        failure: value.failure.map(failure),
        closed: value.closed,
    })
}

#[allow(refining_impl_trait)]
impl pb::DurableCommands for DurableService {
    async fn describe(
        &self,
        context: RequestContext,
        request: ServiceRequest<'_, pb::Scope>,
    ) -> ServiceResult<pb::Scope> {
        self.check(&context, Some(request.to_owned_message()))?;
        Ok(Response::new(execution::scope(&self.actions.target())?))
    }
    async fn prepare(
        &self,
        context: RequestContext,
        request: ServiceRequest<'_, pb::PrepareCommand>,
    ) -> ServiceResult<pb::OutboxEntry> {
        let request = request.to_owned_message();
        self.check(&context, request.scope.into_option())?;
        identifier(&request.command_id)?;
        let preparation = wire::preparation(&request.preparation)?;
        Ok(Response::new(wire::encode_entry(
            self.actions
                .prepare(request.command_id, preparation)
                .await
                .map_err(error)?,
        )?))
    }
    async fn control(
        &self,
        context: RequestContext,
        request: ServiceRequest<'_, pb::SubmitCommand>,
    ) -> ServiceResult<pb::OutboxEntry> {
        let envelope = execution::envelope(request.to_owned_message())?;
        self.check(&context, Some(execution::scope(&envelope.identity.target)?))?;
        Ok(Response::new(wire::encode_entry(
            self.actions
                .control(
                    envelope.identity.command_id,
                    envelope.payload.conversation_id,
                    envelope.payload.command,
                )
                .await
                .map_err(error)?,
        )?))
    }
    async fn query(
        &self,
        context: RequestContext,
        request: ServiceRequest<'_, pb::QueryCommand>,
    ) -> ServiceResult<pb::OptionalOutboxEntry> {
        let request = request.to_owned_message();
        self.check(&context, request.scope.into_option())?;
        Ok(Response::new(pb::OptionalOutboxEntry {
            entry: self
                .actions
                .query(request.command_id)
                .await
                .map_err(error)?
                .map(wire::encode_entry)
                .transpose()?
                .into(),
            ..Default::default()
        }))
    }
    async fn page(
        &self,
        context: RequestContext,
        request: ServiceRequest<'_, pb::PageCommands>,
    ) -> ServiceResult<pb::OutboxPage> {
        let request = request.to_owned_message();
        self.check(&context, request.scope.into_option())?;
        let page = self
            .actions
            .page(request.after, request.limit)
            .await
            .map_err(error)?;
        let page = pb::OutboxPage {
            entries: page
                .entries
                .into_iter()
                .map(wire::encode_entry)
                .collect::<Result<_>>()?,
            through: page.through,
            has_more: page.has_more,
            ..Default::default()
        };
        execution::check_size(&page, MAX_OUTBOX_PAGE_BYTES * 2)?;
        Ok(Response::new(page))
    }
    async fn withdraw(
        &self,
        context: RequestContext,
        request: ServiceRequest<'_, pb::QueryCommand>,
    ) -> ServiceResult<pb::OutboxEntry> {
        let request = request.to_owned_message();
        self.check(&context, request.scope.into_option())?;
        Ok(Response::new(wire::encode_entry(
            self.actions
                .withdraw(request.command_id)
                .await
                .map_err(error)?,
        )?))
    }
    async fn watch(
        &self,
        context: RequestContext,
        request: ServiceRequest<'_, pb::Scope>,
    ) -> ServiceResult<connectrpc::ServiceStream<pb::DurableSnapshot>> {
        self.check(&context, Some(request.to_owned_message()))?;
        Ok(Response::new(Box::pin(
            self.actions.watch().map(|v| snapshot(v.map_err(error)?)),
        )))
    }
}
