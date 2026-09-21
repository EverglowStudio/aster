use super::*;
use aster_client::{
    execution::facts::{MAX_FACT_BYTES, wire as facts_wire},
    proto::aster::execution::v1 as pb,
};
use connectrpc::{RequestContext, Response, ServiceRequest, ServiceResult};
use futures::stream::BoxStream;

impl Facts {
    pub fn register(&self, router: connectrpc::Router) -> connectrpc::Router {
        let mut router = pb::ExecutionFactsExt::register(Arc::new(self.clone()), router);
        for name in [
            "Query",
            "FactsChanges",
            "Snapshot",
            "Watch",
            "Respond",
            "Publisher",
            "SourceCursor",
            "Publish",
            "PublishObservation",
            "CompleteResponse",
        ] {
            router = router.with_route_limits(
                &format!("/aster.execution.v1.ExecutionFacts/{name}"),
                connectrpc::Limits::default()
                    .with_max_request_body_size(if name == "PublishObservation" {
                        MAX_EXECUTION_RESPONSE_BYTES
                    } else {
                        MAX_FACT_BYTES
                    })
                    .with_max_message_size(if matches!(name, "Snapshot" | "PublishObservation") {
                        MAX_EXECUTION_RESPONSE_BYTES
                    } else {
                        MAX_FACT_BYTES
                    })
                    .with_element_memory_limit(MAX_EXECUTION_RESPONSE_BYTES * 2),
            );
        }
        router
    }
    fn check(
        &self,
        context: &RequestContext,
        scope: Option<pb::Scope>,
        writing: bool,
    ) -> Result<()> {
        if context.header("x-weft-pair").is_some() || context.header("x-weft-remote").is_some() {
            return Err(ConnectError::permission_denied(
                "execution facts cannot be forwarded",
            ));
        }
        if wire::target(scope.ok_or_else(|| invalid("scope"))?)? != self.target {
            return Err(ConnectError::permission_denied(
                "facts execution target mismatch",
            ));
        }
        if writing {
            let token = context
                .header(PUBLISHER_HEADER)
                .and_then(|value| value.to_str().ok())
                .ok_or_else(publisher_denied)?;
            validate_publisher_token(token).map_err(|_| publisher_denied())?;
            // blake3::Hash equality uses constant_time_eq_32. Neither raw bytes
            // nor formatted hashes are compared or returned in diagnostics.
            if blake3::hash(token.as_bytes()) != self.publisher {
                return Err(publisher_denied());
            }
        }
        Ok(())
    }
    fn session(
        &self,
        context: &RequestContext,
        value: Option<pb::PublisherSession>,
    ) -> Result<PublisherLease> {
        let value = value.ok_or_else(|| invalid("publisher session"))?;
        self.check(context, value.scope.into_option(), true)?;
        facts_wire::lease(
            value
                .lease
                .into_option()
                .ok_or_else(|| invalid("publisher lease"))?,
        )
    }
}
fn publisher_denied() -> ConnectError {
    ConnectError::permission_denied("execution facts publisher credential required")
}
struct Guard(CancellationToken);
impl Drop for Guard {
    fn drop(&mut self) {
        self.0.cancel();
    }
}
fn cursor(value: Option<ReceiptCursor>) -> pb::SourceCursor {
    pb::SourceCursor {
        cursor: value.map(wire::encode_cursor).into(),
        ..Default::default()
    }
}

#[allow(refining_impl_trait)]
impl pb::ExecutionFacts for Facts {
    async fn query(
        &self,
        context: RequestContext,
        request: ServiceRequest<'_, pb::QueryCommand>,
    ) -> ServiceResult<pb::OptionalOwnerFact> {
        let request = request.to_owned_message();
        self.check(&context, request.scope.into_option(), false)?;
        let value = self
            .request(|reply| Operation::Query(request.command_id, reply))
            .await?;
        Ok(Response::new(pb::OptionalOwnerFact {
            fact: value.map(facts_wire::encode_fact).transpose()?.into(),
            ..Default::default()
        }))
    }
    async fn facts_changes(
        &self,
        context: RequestContext,
        request: ServiceRequest<'_, pb::PageCommands>,
    ) -> ServiceResult<pb::OwnerFactsPage> {
        let request = request.to_owned_message();
        self.check(&context, request.scope.into_option(), false)?;
        Ok(Response::new(facts_wire::encode_page(
            self.request(|reply| Operation::Page(request.after, request.limit, reply))
                .await?,
        )?))
    }
    async fn snapshot(
        &self,
        context: RequestContext,
        request: ServiceRequest<'_, pb::Scope>,
    ) -> ServiceResult<pb::FactsSnapshot> {
        self.check(&context, Some(request.to_owned_message()), false)?;
        Ok(Response::new(facts_wire::encode_snapshot(
            self.request(Operation::Snapshot).await?,
        )?))
    }
    async fn watch(
        &self,
        context: RequestContext,
        request: ServiceRequest<'_, pb::Scope>,
    ) -> ServiceResult<BoxStream<'static, Result<pb::FactsSignal>>> {
        self.check(&context, Some(request.to_owned_message()), false)?;
        self.request(Operation::Snapshot).await?;
        let mut signals = self.signals.clone();
        Ok(Response::new(Box::pin(async_stream::try_stream! {
            loop {
                let value = {
                    let signal = signals.borrow_and_update();
                    signal.clone()
                };
                let value = value?;
                yield pb::FactsSignal { revision: value.revision, live_revision: value.live_revision, ..Default::default() };
                if signals.changed().await.is_err() { break; }
            }
        })))
    }
    async fn publisher(
        &self,
        context: RequestContext,
        request: ServiceRequest<'_, pb::OpenPublisher>,
    ) -> ServiceResult<BoxStream<'static, Result<pb::PublisherEvent>>> {
        let request = request.to_owned_message();
        self.check(&context, request.scope.into_option(), true)?;
        facts_wire::incarnation(request.incarnation_revision)?;
        let generation = wire::generation(request.generation)?;
        // Construct before awaiting admission, so even a disconnected handshake
        // cannot leave a usable guard after its owned transaction completes.
        let guard = Guard(CancellationToken::new());
        let cancelled = guard.0.clone();
        let (responses, mut deliveries) = mpsc::channel(QUEUE_CAPACITY);
        let lease = self
            .request(|reply| {
                Operation::Acquire(
                    request.incarnation_revision,
                    generation,
                    cancelled.clone(),
                    responses,
                    reply,
                )
            })
            .await?;
        let facts = self.clone();
        Ok(Response::new(Box::pin(async_stream::try_stream! {
            let _guard = guard;
            yield facts_wire::encode_publisher_event(PublisherEvent::Lease(lease.clone()))?;
            loop {
                let next = tokio::select! { biased;
                    _ = cancelled.cancelled() => None,
                    value = deliveries.recv() => value,
                };
                let Some(delivery_id) = next else { break; };
                let Some(delivery) = facts.request(|reply| Operation::TakeResponse(lease.clone(), delivery_id, reply)).await? else { continue; };
                if delivery.cancelled.is_cancelled() { continue; }
                yield facts_wire::encode_publisher_event(PublisherEvent::Response(Box::new(delivery.value)))?;
            }
        })))
    }
    async fn respond(
        &self,
        context: RequestContext,
        request: ServiceRequest<'_, pb::SubmitCommand>,
    ) -> ServiceResult<pb::Receipt> {
        let request = request.to_owned_message();
        wire::check_size(&request, MAX_FACT_BYTES)?;
        self.check(
            &context,
            request
                .identity
                .as_option()
                .and_then(|identity| identity.scope.as_option())
                .cloned(),
            false,
        )?;
        let slot = Arc::new(
            self.responses
                .clone()
                .try_acquire_owned()
                .map_err(|_| capacity())?,
        );
        let envelope = wire::envelope(request)?;
        facts_wire::validate_response(&envelope)?;
        // Dropping the unary observer invalidates a not-yet-delivered payload.
        let guard = Guard(CancellationToken::new());
        let receipt = self
            .request(|reply| {
                Operation::Respond(Box::new(ResponseRequest {
                    envelope,
                    cancelled: guard.0.clone(),
                    slot,
                    reply,
                }))
            })
            .await?;
        Ok(Response::new(wire::encode_receipt(receipt)?))
    }
    async fn complete_response(
        &self,
        context: RequestContext,
        request: ServiceRequest<'_, pb::ResponseCompletion>,
    ) -> ServiceResult<pb::Empty> {
        let request = request.to_owned_message();
        wire::check_size(&request, MAX_FACT_BYTES)?;
        let lease = self.session(&context, request.session.into_option())?;
        facts_wire::incarnation(request.delivery_id)?;
        let result = facts_wire::response_result(request.result)?;
        self.request(|reply| Operation::Complete(lease, request.delivery_id, result, reply))
            .await?;
        Ok(Response::new(pb::Empty::default()))
    }
    async fn source_cursor(
        &self,
        context: RequestContext,
        request: ServiceRequest<'_, pb::PublisherSession>,
    ) -> ServiceResult<pb::SourceCursor> {
        let lease = self.session(&context, Some(request.to_owned_message()))?;
        Ok(Response::new(cursor(
            self.request(|reply| Operation::Cursor(lease, reply))
                .await?,
        )))
    }
    async fn publish(
        &self,
        context: RequestContext,
        request: ServiceRequest<'_, pb::PublishFacts>,
    ) -> ServiceResult<pb::SourceCursor> {
        let request = request.to_owned_message();
        wire::check_size(&request, MAX_FACT_BYTES)?;
        let lease = self.session(&context, request.session.into_option())?;
        let after = request.after.into_option().map(wire::cursor).transpose()?;
        let page = wire::receipt_changes(
            request
                .page
                .into_option()
                .ok_or_else(|| invalid("receipt changes"))?,
        )?;
        wire::check_changes(&page, after.as_ref(), MAX_PAGE)?;
        if request.deliveries.len() > MAX_PAGE as usize {
            return Err(capacity());
        }
        let deliveries = request
            .deliveries
            .into_iter()
            .map(facts_wire::delivery)
            .collect::<Result<_>>()?;
        Ok(Response::new(cursor(
            self.request(|reply| Operation::Publish(lease, after, page, deliveries, reply))
                .await?,
        )))
    }
    async fn publish_observation(
        &self,
        context: RequestContext,
        request: ServiceRequest<'_, pb::PublishLive>,
    ) -> ServiceResult<pb::Empty> {
        let request = request.to_owned_message();
        wire::check_size(&request, MAX_EXECUTION_RESPONSE_BYTES)?;
        let lease = self.session(&context, request.session.into_option())?;
        let observation = wire::observation(
            request
                .observation
                .into_option()
                .ok_or_else(|| invalid("observation"))?,
        )?;
        self.request(|reply| Operation::Live(lease, observation, reply))
            .await?;
        Ok(Response::new(pb::Empty::default()))
    }
}
