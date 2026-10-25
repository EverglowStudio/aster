//! Typed Connect projection of the single canonical execution contract.
use super::{
    ExecutionObservation, ExecutionState, MAX_EXECUTION_RESPONSE_BYTES, MAX_RECEIPT_PAGE_BYTES,
    MAX_REQUESTS, PendingRequest, ReceiptChanges, ReceiptCursor, command::*,
};
use crate::proto::aster::execution::v1 as pb;
use aster_codex_protocol::{Generation, RequestId, ServerRequest, ServerRequestToken};
use weft_core::{
    ConnectError,
    relay::{RelayCommand, RelayEnvelope, RelayTarget},
};

pub const MAX_REQUEST_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_REQUEST_CONTENT_BYTES: usize = 16 * 1024 * 1024;
// `aster-runtime` budgets the variant's content. The canonical enum adds at most 32 bytes.
pub const REQUEST_TAG_BYTES: usize = 32;

/// Enforce both supported encodings without allocating beyond the JSON budget.
pub fn check_size(value: &(impl buffa::Message + serde::Serialize), limit: usize) -> Result<()> {
    if buffa::Message::encoded_len(value) as usize > limit {
        return Err(capacity());
    }
    bounded_encode(value, limit)?;
    Ok(())
}

pub fn encode_cursor(value: ReceiptCursor) -> pb::ReceiptCursor {
    pb::ReceiptCursor {
        revision: value.revision,
        command_id: value.command_id,
        ..Default::default()
    }
}
pub fn cursor(value: pb::ReceiptCursor) -> Result<ReceiptCursor> {
    let value = ReceiptCursor {
        revision: value.revision,
        command_id: value.command_id,
    };
    value.validate()?;
    Ok(value)
}
pub fn check_receipt_page(after: Option<&ReceiptCursor>, limit: u32) -> Result<()> {
    if !(1..=MAX_PAGE).contains(&limit) {
        return Err(invalid("receipt page limit"));
    }
    if let Some(after) = after {
        after.validate()?;
    }
    Ok(())
}
pub fn check_changes(
    page: &ReceiptChanges,
    after: Option<&ReceiptCursor>,
    limit: u32,
) -> Result<()> {
    check_receipt_page(after, limit)?;
    if page.entries.len() > limit as usize {
        return Err(capacity());
    }
    let mut previous = after.cloned();
    for receipt in &page.entries {
        let next = ReceiptCursor::from_receipt(receipt);
        next.validate()?;
        if previous.as_ref().is_some_and(|old| old >= &next) {
            return Err(invalid("receipt page order"));
        }
        previous = Some(next);
    }
    if page.through != previous || (page.has_more && page.entries.is_empty()) {
        return Err(invalid("receipt page cursor"));
    }
    Ok(())
}
pub fn encode_receipt_changes(value: ReceiptChanges) -> Result<pb::ReceiptChangesPage> {
    let value = pb::ReceiptChangesPage {
        entries: value
            .entries
            .into_iter()
            .map(encode_receipt)
            .collect::<Result<_>>()?,
        through: value.through.map(encode_cursor).into(),
        has_more: value.has_more,
        ..Default::default()
    };
    check_size(&value, MAX_RECEIPT_PAGE_BYTES)?;
    Ok(value)
}
pub fn receipt_changes(value: pb::ReceiptChangesPage) -> Result<ReceiptChanges> {
    check_size(&value, MAX_RECEIPT_PAGE_BYTES)?;
    if value.entries.len() > MAX_PAGE as usize {
        return Err(capacity());
    }
    Ok(ReceiptChanges {
        entries: value
            .entries
            .into_iter()
            .map(receipt)
            .collect::<Result<_>>()?,
        through: value.through.into_option().map(cursor).transpose()?,
        has_more: value.has_more,
    })
}

pub fn encode_observation(value: ExecutionObservation) -> Result<pb::ExecutionObservation> {
    let value = pb::ExecutionObservation {
        incarnation_revision: value.incarnation_revision,
        generation: value.generation.to_string(),
        state: Some(encode_state(value.state)).into(),
        requests: value
            .requests
            .into_iter()
            .map(encode_request)
            .collect::<Result<_>>()?,
        ..Default::default()
    };
    check_observation(&value)?;
    Ok(value)
}
fn check_observation(value: &pb::ExecutionObservation) -> Result<()> {
    check_size(value, MAX_EXECUTION_RESPONSE_BYTES)?;
    let state = value
        .state
        .as_option()
        .ok_or_else(|| invalid("observation state"))?;
    if value.incarnation_revision == 0
        || value.incarnation_revision > i64::MAX as u64
        || state.revision < value.incarnation_revision
        || state.revision > i64::MAX as u64
        || (state.closed && !value.requests.is_empty())
    {
        return Err(invalid("observation revision or lifecycle"));
    }
    if value.requests.len() > MAX_REQUESTS
        || value
            .requests
            .iter()
            .map(|v| v.request.len())
            .sum::<usize>()
            > MAX_REQUEST_CONTENT_BYTES + MAX_REQUESTS * REQUEST_TAG_BYTES
    {
        return Err(capacity());
    }
    let mut tokens = std::collections::HashSet::new();
    for request in &value.requests {
        let token = request
            .token
            .as_option()
            .ok_or_else(|| invalid("request token"))?;
        if token.generation != value.generation || !tokens.insert(bounded_encode(token, 4096)?) {
            return Err(invalid("observation request generation or duplicate"));
        }
    }
    Ok(())
}
pub fn observation(value: pb::ExecutionObservation) -> Result<ExecutionObservation> {
    check_observation(&value)?;
    Ok(ExecutionObservation {
        incarnation_revision: value.incarnation_revision,
        generation: generation(value.generation)?,
        state: state(
            value
                .state
                .into_option()
                .ok_or_else(|| invalid("observation state"))?,
        )?,
        requests: value
            .requests
            .into_iter()
            .map(request)
            .collect::<Result<_>>()?,
    })
}

pub fn scope(value: &RelayTarget) -> Result<pb::Scope> {
    value.validate().map_err(|_| invalid("scope"))?;
    if value.app_id != "aster" {
        return Err(invalid("application"));
    }
    Ok(pb::Scope {
        workspace: value.workspace_id.clone(),
        node: value.node_id.clone(),
        ..Default::default()
    })
}
pub fn target(value: pb::Scope) -> Result<RelayTarget> {
    let value = RelayTarget {
        app_id: "aster".into(),
        workspace_id: value.workspace,
        node_id: value.node,
    };
    scope(&value)?;
    Ok(value)
}
pub fn identity(value: RelayCommand) -> Result<pb::Identity> {
    value.validate().map_err(|_| invalid("identity"))?;
    Ok(pb::Identity {
        scope: Some(scope(&value.target)?).into(),
        command_id: value.command_id,
        digest: value.digest,
        ..Default::default()
    })
}
pub fn command(value: pb::Identity) -> Result<RelayCommand> {
    let command = RelayCommand {
        target: target(value.scope.into_option().ok_or_else(|| invalid("scope"))?)?,
        command_id: value.command_id,
        digest: value.digest.to_vec(),
    };
    command.validate().map_err(|_| invalid("identity"))?;
    Ok(command)
}
pub fn submit(value: CommandEnvelope) -> Result<pb::SubmitCommand> {
    let value = value.to_relay()?;
    Ok(pb::SubmitCommand {
        identity: Some(identity(value.command)?).into(),
        payload: value.payload,
        ..Default::default()
    })
}
pub fn envelope(value: pb::SubmitCommand) -> Result<CommandEnvelope> {
    if value.payload.len() > MAX_COMMAND_BYTES {
        return Err(capacity());
    }
    CommandEnvelope::from_relay(RelayEnvelope {
        command: command(
            value
                .identity
                .into_option()
                .ok_or_else(|| invalid("identity"))?,
        )?,
        context: vec![],
        payload: value.payload.to_vec(),
    })
}
pub fn encode_receipt(value: CommandReceipt) -> Result<pb::Receipt> {
    Ok(pb::Receipt {
        command_id: value.command_id,
        digest: value.digest,
        conversation_id: value.conversation_id,
        accepted_sequence: value.accepted_sequence,
        revision: value.revision,
        status: value.status.name().into(),
        failure: value
            .failure
            .map(|v| {
                serde_json::to_value(v)
                    .map_err(|_| schema())
                    .and_then(|v| v.as_str().map(str::to_owned).ok_or_else(schema))
            })
            .transpose()?,
        thread_id: value.thread_id,
        turn_id: value.turn_id,
        generation: value.generation.map(|v| v.to_string()),
        publication_pending: value.publication_pending,
        ..Default::default()
    })
}
pub fn generation(value: String) -> Result<Generation> {
    serde_json::from_value(serde_json::Value::String(value)).map_err(|_| invalid("generation"))
}
pub fn receipt(value: pb::Receipt) -> Result<CommandReceipt> {
    identifier(&value.command_id)?;
    if value.digest.len() != 32 {
        return Err(invalid("receipt digest"));
    }
    for field in [&value.conversation_id, &value.thread_id, &value.turn_id]
        .into_iter()
        .flatten()
    {
        identifier(field)?;
    }
    Ok(CommandReceipt {
        command_id: value.command_id,
        digest: value.digest.to_vec(),
        conversation_id: value.conversation_id,
        accepted_sequence: value.accepted_sequence,
        revision: value.revision,
        status: CommandStatus::parse(&value.status)?,
        failure: value
            .failure
            .map(|v| serde_json::from_value(serde_json::Value::String(v)).map_err(|_| schema()))
            .transpose()?,
        thread_id: value.thread_id,
        turn_id: value.turn_id,
        generation: value.generation.map(generation).transpose()?,
        publication_pending: value.publication_pending,
    })
}
pub fn encode_state(value: ExecutionState) -> pb::State {
    pb::State {
        revision: value.revision,
        closed: value.closed,
        failure: value
            .failure
            .map(|error| pb::Failure {
                code: error.code.as_str().into(),
                message: error.message.unwrap_or_default(),
                ..Default::default()
            })
            .into(),
        ..Default::default()
    }
}
pub fn state(value: pb::State) -> Result<ExecutionState> {
    Ok(ExecutionState {
        revision: value.revision,
        closed: value.closed,
        failure: value
            .failure
            .into_option()
            .map(|error| {
                let code = serde_json::from_value(serde_json::Value::String(error.code))
                    .map_err(|_| invalid("failure code"))?;
                Ok::<_, ConnectError>(ConnectError::new(code, error.message))
            })
            .transpose()?,
    })
}
pub fn encode_token(value: ServerRequestToken) -> pb::RequestToken {
    pb::RequestToken {
        generation: value.generation.to_string(),
        request_id: Some(match value.request_id {
            RequestId::String(value) => pb::request_token::RequestId::StringId(value),
            RequestId::Integer(value) => pb::request_token::RequestId::IntegerId(value),
        }),
        thread_id: value.thread_id,
        turn_id: value.turn_id,
        item_id: value.item_id,
        ordinal: value.ordinal,
        ..Default::default()
    }
}
pub fn token(value: pb::RequestToken) -> Result<ServerRequestToken> {
    let token = ServerRequestToken {
        generation: generation(value.generation)?,
        request_id: match value.request_id.ok_or_else(|| invalid("request id"))? {
            pb::request_token::RequestId::StringId(value) => RequestId::String(value),
            pb::request_token::RequestId::IntegerId(value) => RequestId::Integer(value),
        },
        thread_id: value.thread_id,
        turn_id: value.turn_id,
        item_id: value.item_id,
        ordinal: value.ordinal,
    };
    validate_token(&token)?;
    Ok(token)
}
pub fn encode_request(value: PendingRequest) -> Result<pb::PendingRequest> {
    Ok(pb::PendingRequest {
        conversation_id: value.conversation_id,
        token: Some(encode_token(value.token)).into(),
        request: bounded_encode(
            value.request.as_ref(),
            MAX_REQUEST_BYTES + REQUEST_TAG_BYTES,
        )?,
        responding: value.responding,
        ..Default::default()
    })
}
pub fn request(value: pb::PendingRequest) -> Result<PendingRequest> {
    identifier(&value.conversation_id)?;
    if value.request.len() > MAX_REQUEST_BYTES + REQUEST_TAG_BYTES {
        return Err(capacity());
    }
    let token = token(
        value
            .token
            .into_option()
            .ok_or_else(|| invalid("request token"))?,
    )?;
    let request: ServerRequest =
        serde_json::from_slice(&value.request).map_err(|_| invalid("live request"))?;
    let context = request.context();
    if context.thread_id != token.thread_id
        || context.turn_id != token.turn_id
        || context.item_id != token.item_id
    {
        return Err(invalid("request context"));
    }
    Ok(PendingRequest {
        conversation_id: value.conversation_id,
        token,
        request: std::sync::Arc::new(request),
        responding: value.responding,
    })
}
