//! Execution metadata shares the existing Weft storage actor and connection.
//! Body publication is deliberately outside every transaction in this module.
mod changes;
mod entities;
mod publication_failure;
#[cfg(test)]
mod tests;
use crate::command::*;
use aster_codex::{Generation, ServerRequestToken, TurnTarget};
use aster_core::conversation::{MAX_EVENT_BATCH, MAX_PUBLICATION_STEPS, SourceEvent, TurnChange};
use entities::{command as row, request, schema as layout, scope};
pub(crate) use entities::{outbox, session};
use futures::future::BoxFuture;
use sea_orm::{
    ActiveModelTrait, ColumnTrait, ConnectionTrait, DatabaseTransaction, EntityTrait,
    IntoActiveModel, Iterable, QueryFilter, QueryOrder, QuerySelect, Schema, Set, TransactionTrait,
};
use std::sync::Arc;
use weft_core::{ConnectError, relay::RelayCommand, service::Owner};

fn db(_: sea_orm::DbErr) -> ConnectError {
    ConnectError::unavailable("execution database operation failed")
}
fn json<T: serde::Serialize>(v: &T) -> Result<String> {
    serde_json::to_string(v).map_err(|_| schema())
}
pub(crate) fn decode<T: serde::de::DeserializeOwned>(v: &str) -> Result<T> {
    serde_json::from_str(v).map_err(|_| schema())
}
pub(crate) fn append_only(event: &SourceEvent) -> bool {
    matches!(event.changes.as_slice(), [TurnChange::AppendText { .. }])
}

fn key(parts: &[&str]) -> String {
    blake3::hash(
        serde_json::to_string(parts)
            .expect("string tuple")
            .as_bytes(),
    )
    .to_hex()
    .to_string()
}
fn bump(s: &mut scope::Model) -> Result<i64> {
    s.revision = s.revision.checked_add(1).ok_or_else(capacity)?;
    Ok(s.revision)
}
fn release(s: &mut scope::Model, command: &mut row::Model) {
    if let Some(p) = command.payload.take() {
        s.pending_bytes -= p.len() as i64;
    }
}
pub(crate) fn receipt(row: &row::Model) -> Result<CommandReceipt> {
    Ok(CommandReceipt {
        command_id: row.command_id.clone(),
        digest: row.digest.clone(),
        conversation_id: row.conversation_id.clone(),
        accepted_sequence: row.sequence as u64,
        revision: row.revision as u64,
        status: CommandStatus::parse(&row.status)?,
        failure: row.failure.as_deref().map(decode).transpose()?,
        thread_id: row.thread_id.clone(),
        turn_id: row.turn_id.clone(),
        generation: row.generation.as_deref().map(decode).transpose()?,
        publication_pending: row.publication_pending,
    })
}

#[derive(Clone)]
pub(crate) struct Repository {
    pub owner: Arc<Owner>,
    pub workspace: String,
    pub node: String,
    scope: String,
}
impl Repository {
    pub async fn open(owner: Arc<Owner>, workspace: String) -> Result<Self> {
        identifier(&workspace)?;
        let node = owner.identity().to_owned();
        let scope_id = key(&[&workspace, &node]);
        let id = scope_id.clone();
        owner
            .storage_write(move |store| {
                Box::pin(async move {
                    let tx = store.connection().begin().await.map_err(db)?;
                    let builder = Schema::new(tx.get_database_backend());
                    for mut table in [
                        builder.create_table_from_entity(layout::Entity),
                        builder.create_table_from_entity(scope::Entity),
                        builder.create_table_from_entity(row::Entity),
                        builder.create_table_from_entity(session::Entity),
                        builder.create_table_from_entity(outbox::Entity),
                        builder.create_table_from_entity(request::Entity),
                    ] {
                        tx.execute(table.if_not_exists()).await.map_err(db)?;
                    }
                    for (name, table, columns) in [
                        (
                            "aster_execution_queue",
                            "aster_execution_command",
                            vec!["scope", "sequence"],
                        ),
                        (
                            "aster_execution_receipt_changes",
                            "aster_execution_command",
                            vec!["scope", "revision", "command_id"],
                        ),
                        (
                            "aster_execution_conversation_queue",
                            "aster_execution_command",
                            vec!["scope", "conversation_id", "sequence"],
                        ),
                        (
                            "aster_execution_turn_receipts",
                            "aster_execution_command",
                            vec!["scope", "thread_id", "turn_id"],
                        ),
                        (
                            "aster_execution_outbox_page",
                            "aster_execution_outbox",
                            vec!["scope", "sequence"],
                        ),
                        (
                            "aster_execution_thread",
                            "aster_execution_session",
                            vec!["scope", "thread_id"],
                        ),
                    ] {
                        use sea_orm::sea_query::{Alias, Index};
                        let mut index = Index::create();
                        index.name(name).table(Alias::new(table)).if_not_exists();
                        for column in columns {
                            index.col(Alias::new(column));
                        }
                        tx.execute(&index).await.map_err(db)?;
                    }
                    match layout::Entity::find_by_id(1).one(&tx).await.map_err(db)? {
                        Some(row) if row.version != 1 => return Err(schema()),
                        None => {
                            layout::ActiveModel {
                                id: Set(1),
                                version: Set(1),
                            }
                            .insert(&tx)
                            .await
                            .map_err(db)?;
                        }
                        _ => {}
                    }
                    if scope::Entity::find_by_id(&id)
                        .one(&tx)
                        .await
                        .map_err(db)?
                        .is_none()
                    {
                        scope::ActiveModel {
                            id: Set(id),
                            next_sequence: Set(1),
                            revision: Set(0),
                            command_count: Set(0),
                            pending_bytes: Set(0),
                            event_bytes: Set(0),
                            event_count: Set(0),
                        }
                        .insert(&tx)
                        .await
                        .map_err(db)?;
                    }
                    tx.commit().await.map_err(db)
                })
            })
            .await?;
        Ok(Self {
            owner,
            workspace,
            node,
            scope: scope_id,
        })
    }
    async fn write<T: Send + 'static, F>(&self, action: F) -> Result<T>
    where
        F: for<'a> FnOnce(
                &'a DatabaseTransaction,
                &'a mut scope::Model,
            ) -> BoxFuture<'a, Result<T>>
            + Send
            + 'static,
    {
        let scope_id = self.scope.clone();
        self.owner
            .storage_write(move |store| {
                Box::pin(async move {
                    let tx = store.connection().begin().await.map_err(db)?;
                    let mut scope = scope::Entity::find_by_id(scope_id)
                        .one(&tx)
                        .await
                        .map_err(db)?
                        .ok_or_else(schema)?;
                    let result = action(&tx, &mut scope).await?;
                    scope
                        .into_active_model()
                        .reset_all()
                        .update(&tx)
                        .await
                        .map_err(db)?;
                    tx.commit().await.map_err(db)?;
                    Ok(result)
                })
            })
            .await
    }
    fn command_key(&self, id: &str) -> String {
        key(&[&self.scope, "command", id])
    }
    fn session_key(&self, id: &str) -> String {
        key(&[&self.scope, "session", id])
    }
    pub fn check_target(&self, command: &RelayCommand) -> Result<()> {
        command
            .validate()
            .map_err(|_| invalid("command identity"))?;
        if command.target.app_id != "aster"
            || command.target.workspace_id != self.workspace
            || command.target.node_id != self.node
        {
            return Err(ConnectError::permission_denied(
                "command targets another execution owner",
            ));
        }
        Ok(())
    }
    pub async fn existing(&self, identity: &RelayCommand) -> Result<Option<CommandReceipt>> {
        self.check_target(identity)?;
        let row = self.get(&identity.command_id).await?;
        if let Some(row) = row {
            if row.digest != identity.digest {
                return Err(conflict());
            }
            Ok(Some(receipt(&row)?))
        } else {
            Ok(None)
        }
    }
    pub async fn accept(
        &self,
        envelope: CommandEnvelope,
        control: Option<TurnTarget>,
    ) -> Result<CommandReceipt> {
        self.accept_inner(envelope, control, None).await
    }
    pub async fn reject(
        &self,
        envelope: CommandEnvelope,
        failure: CommandFailure,
    ) -> Result<CommandReceipt> {
        self.accept_inner(envelope, None, Some(failure)).await
    }
    async fn accept_inner(
        &self,
        envelope: CommandEnvelope,
        control: Option<TurnTarget>,
        failure: Option<CommandFailure>,
    ) -> Result<CommandReceipt> {
        self.check_target(&envelope.identity)?;
        envelope.validate()?;
        let id = self.command_key(&envelope.identity.command_id);
        let retained =
            envelope.payload.command.retain_payload() && control.is_none() && failure.is_none();
        let payload = retained.then(|| json(&envelope.payload)).transpose()?;
        self.write(move |tx, s| {
            Box::pin(async move {
                if let Some(row) = row::Entity::find_by_id(&id).one(tx).await.map_err(db)? {
                    if row.digest != envelope.identity.digest {
                        return Err(conflict());
                    }
                    return receipt(&row);
                }
                let bytes = payload.as_ref().map_or(0, String::len) as i64;
                if s.command_count >= MAX_COMMANDS as i64
                    || s.pending_bytes + bytes > MAX_PENDING_COMMAND_BYTES as i64
                {
                    return Err(capacity());
                }
                let revision = bump(s)?;
                let sequence = s.next_sequence;
                s.next_sequence += 1;
                s.command_count += 1;
                s.pending_bytes += bytes;
                let input = envelope.payload.command.input().map(|i| i.item_id.clone());
                let value = row::Model {
                    id,
                    scope: s.id.clone(),
                    command_id: envelope.identity.command_id,
                    digest: envelope.identity.digest,
                    conversation_id: Some(envelope.payload.conversation_id),
                    sequence,
                    revision,
                    status: if failure.is_some() {
                        CommandStatus::Failed
                    } else if control.is_some() {
                        CommandStatus::Dispatching
                    } else {
                        CommandStatus::Queued
                    }
                    .name()
                    .into(),
                    failure: failure.map(|value| json(&value)).transpose()?,
                    payload,
                    input_item_id: input,
                    thread_id: control.as_ref().map(|t| t.thread_id.clone()),
                    turn_id: control.as_ref().map(|t| t.turn_id.clone()),
                    generation: control.as_ref().map(|t| json(&t.generation)).transpose()?,
                    publication_pending: false,
                };
                let result = receipt(&value)?;
                value.into_active_model().insert(tx).await.map_err(db)?;
                Ok(result)
            })
        })
        .await
    }
    pub async fn withdraw(&self, identity: RelayCommand) -> Result<Withdrawal> {
        self.check_target(&identity)?;
        let id = self.command_key(&identity.command_id);
        self.write(move |tx, s| {
            Box::pin(async move {
                let mut row =
                    if let Some(row) = row::Entity::find_by_id(&id).one(tx).await.map_err(db)? {
                        if row.digest != identity.digest {
                            return Err(conflict());
                        }
                        let status = CommandStatus::parse(&row.status)?;
                        if status == CommandStatus::Withdrawn {
                            return Ok(Withdrawal::Withdrawn(receipt(&row)?));
                        }
                        if !status.pending() {
                            return Ok(Withdrawal::TooLate(receipt(&row)?));
                        }
                        row
                    } else {
                        if s.command_count >= MAX_COMMANDS as i64 {
                            return Err(capacity());
                        }
                        let sequence = s.next_sequence;
                        s.next_sequence += 1;
                        s.command_count += 1;
                        let row = row::Model {
                            id,
                            scope: s.id.clone(),
                            command_id: identity.command_id,
                            digest: identity.digest,
                            conversation_id: None,
                            sequence,
                            revision: s.revision,
                            status: CommandStatus::Withdrawn.name().into(),
                            failure: None,
                            payload: None,
                            input_item_id: None,
                            thread_id: None,
                            turn_id: None,
                            generation: None,
                            publication_pending: false,
                        };
                        row.clone()
                            .into_active_model()
                            .insert(tx)
                            .await
                            .map_err(db)?;
                        row
                    };
                release(s, &mut row);
                row.status = CommandStatus::Withdrawn.name().into();
                row.revision = bump(s)?;
                let result = receipt(&row)?;
                row.into_active_model()
                    .reset_all()
                    .update(tx)
                    .await
                    .map_err(db)?;
                Ok(Withdrawal::Withdrawn(result))
            })
        })
        .await
    }
    pub async fn get(&self, id: &str) -> Result<Option<row::Model>> {
        identifier(id)?;
        let id = self.command_key(id);
        self.owner
            .storage(move |store| {
                Box::pin(async move {
                    headers()
                        .filter(row::Column::Id.eq(id))
                        .one(store.connection())
                        .await
                        .map_err(db)
                })
            })
            .await
    }
    pub async fn page(&self, after: u64, limit: u32) -> Result<CommandPage> {
        if limit == 0 || limit > MAX_PAGE || after > i64::MAX as u64 {
            return Err(invalid("command page"));
        }
        let scope = self.scope.clone();
        self.owner
            .storage(move |store| {
                Box::pin(async move {
                    let mut rows = headers()
                        .filter(row::Column::Scope.eq(scope))
                        .filter(row::Column::Sequence.gt(after as i64))
                        .order_by_asc(row::Column::Sequence)
                        .limit(u64::from(limit) + 1)
                        .all(store.connection())
                        .await
                        .map_err(db)?;
                    let has_more = rows.len() > limit as usize;
                    rows.truncate(limit as usize);
                    let through = rows.last().map_or(after, |r| r.sequence as u64);
                    Ok(CommandPage {
                        entries: rows.iter().map(receipt).collect::<Result<_>>()?,
                        through,
                        has_more,
                    })
                })
            })
            .await
    }
    pub async fn candidates(&self, after: u64) -> Result<Vec<row::Model>> {
        let scope = self.scope.clone();
        self.owner
            .storage(move |store| {
                Box::pin(async move {
                    row::Entity::find()
                        .filter(row::Column::Scope.eq(scope))
                        .filter(row::Column::Sequence.gt(after as i64))
                        .filter(row::Column::Status.is_in([
                            "queued",
                            "waiting_for_input",
                            "waiting_for_project",
                        ]))
                        .order_by_asc(row::Column::Sequence)
                        .limit(MAX_PAGE as u64)
                        .all(store.connection())
                        .await
                        .map_err(db)
                })
            })
            .await
    }
    pub async fn session(&self, conversation: &str) -> Result<Option<session::Model>> {
        let id = self.session_key(conversation);
        self.owner
            .storage(move |store| {
                Box::pin(async move {
                    session::Entity::find_by_id(id)
                        .one(store.connection())
                        .await
                        .map_err(db)
                })
            })
            .await
    }
    pub async fn active_sessions(&self) -> Result<u64> {
        use sea_orm::PaginatorTrait;
        let scope = self.scope.clone();
        self.owner
            .storage(move |store| {
                Box::pin(async move {
                    session::Entity::find()
                        .filter(session::Column::Scope.eq(scope))
                        .filter(session::Column::ActiveCommand.is_not_null())
                        .count(store.connection())
                        .await
                        .map_err(db)
                })
            })
            .await
    }
    pub async fn resumed(&self, conversation: &str, generation: Generation) -> Result<()> {
        let id = self.session_key(conversation);
        self.write(move |tx, _| {
            Box::pin(async move {
                let mut session = session::Entity::find_by_id(id)
                    .one(tx)
                    .await
                    .map_err(db)?
                    .ok_or_else(schema)?;
                session.generation = Some(json(&generation)?);
                save_session(tx, session).await
            })
        })
        .await
    }
    pub async fn by_thread(&self, thread: &str) -> Result<Option<session::Model>> {
        let scope = self.scope.clone();
        let thread = thread.to_owned();
        self.owner
            .storage(move |store| {
                Box::pin(async move {
                    session::Entity::find()
                        .filter(session::Column::Scope.eq(scope))
                        .filter(session::Column::ThreadId.eq(thread))
                        .one(store.connection())
                        .await
                        .map_err(db)
                })
            })
            .await
    }
    pub async fn is_head(&self, command: &row::Model) -> Result<bool> {
        let scope = self.scope.clone();
        let conversation = command.conversation_id.clone().ok_or_else(schema)?;
        let sequence = command.sequence;
        self.owner
            .storage(move |store| {
                Box::pin(async move {
                    Ok(headers()
                        .filter(row::Column::Scope.eq(scope))
                        .filter(row::Column::ConversationId.eq(conversation))
                        .filter(row::Column::Sequence.lt(sequence))
                        .filter(row::Column::Status.is_in([
                            "queued",
                            "waiting_for_input",
                            "waiting_for_project",
                        ]))
                        .one(store.connection())
                        .await
                        .map_err(db)?
                        .is_none())
                })
            })
            .await
    }
    pub async fn claim(
        &self,
        command: &row::Model,
        generation: Generation,
    ) -> Result<Option<session::Model>> {
        let id = command.id.clone();
        let conversation = command.conversation_id.clone().ok_or_else(schema)?;
        let session_id = self.session_key(&conversation);
        self.write(move |tx, s| {
            Box::pin(async move {
                let mut command = row::Entity::find_by_id(id)
                    .one(tx)
                    .await
                    .map_err(db)?
                    .ok_or_else(schema)?;
                if !CommandStatus::parse(&command.status)?.pending() {
                    return Ok(None);
                }
                let prior = row::Entity::find()
                    .filter(row::Column::Scope.eq(&s.id))
                    .filter(row::Column::ConversationId.eq(&conversation))
                    .filter(row::Column::Sequence.lt(command.sequence))
                    .filter(row::Column::Status.is_in([
                        "queued",
                        "waiting_for_input",
                        "waiting_for_project",
                    ]))
                    .one(tx)
                    .await
                    .map_err(db)?;
                if prior.is_some() {
                    return Ok(None);
                }
                let mut session = session::Entity::find_by_id(&session_id)
                    .one(tx)
                    .await
                    .map_err(db)?
                    .unwrap_or(session::Model {
                        id: session_id,
                        scope: s.id.clone(),
                        conversation_id: conversation,
                        thread_id: None,
                        generation: None,
                        active_command: None,
                        turn_id: None,
                        input_item_id: None,
                        assistant_item_id: None,
                        next_source_sequence: 1,
                    });
                if session.active_command.is_some() {
                    return Ok(None);
                }
                session.active_command = Some(command.command_id.clone());
                session.input_item_id = command.input_item_id.clone();
                session.turn_id = None;
                session.assistant_item_id = None;
                session.next_source_sequence = 1;
                session.generation = Some(json(&generation)?);
                command.status = CommandStatus::Dispatching.name().into();
                command.generation = session.generation.clone();
                command.thread_id = session.thread_id.clone();
                release(s, &mut command);
                command.revision = bump(s)?;
                command
                    .into_active_model()
                    .reset_all()
                    .update(tx)
                    .await
                    .map_err(db)?;
                save_session(tx, session.clone()).await?;
                Ok(Some(session))
            })
        })
        .await
    }
    pub async fn status(
        &self,
        command_id: &str,
        status: CommandStatus,
        failure: Option<CommandFailure>,
        release_session: bool,
    ) -> Result<()> {
        let id = self.command_key(command_id);
        self.write(move |tx, s| {
            Box::pin(async move {
                let mut command = row::Entity::find_by_id(id)
                    .one(tx)
                    .await
                    .map_err(db)?
                    .ok_or_else(schema)?;
                if CommandStatus::parse(&command.status)?.terminal() {
                    return Ok(());
                }
                if command.status == status.name()
                    && command.failure == failure.map(|v| json(&v)).transpose()?
                    && !release_session
                {
                    return Ok(());
                }
                command.status = status.name().into();
                command.failure = failure.map(|v| json(&v)).transpose()?;
                command.revision = bump(s)?;
                if status.terminal() || status == CommandStatus::OutcomeUnknown {
                    release(s, &mut command);
                }
                if release_session {
                    clear_active(tx, s, &command).await?;
                }
                command
                    .into_active_model()
                    .reset_all()
                    .update(tx)
                    .await
                    .map_err(db)?;
                Ok(())
            })
        })
        .await
    }
    pub async fn link_thread(
        &self,
        conversation: &str,
        command_id: &str,
        thread: String,
        generation: Generation,
    ) -> Result<()> {
        identifier(&thread)?;
        let session_id = self.session_key(conversation);
        let id = self.command_key(command_id);
        self.write(move |tx, s| {
            Box::pin(async move {
                let mut session = session::Entity::find_by_id(session_id)
                    .one(tx)
                    .await
                    .map_err(db)?
                    .ok_or_else(schema)?;
                let mut command = row::Entity::find_by_id(id)
                    .one(tx)
                    .await
                    .map_err(db)?
                    .ok_or_else(schema)?;
                if session.thread_id.as_ref().is_some_and(|old| old != &thread) {
                    return Err(conflict());
                }
                if let Some(other) = session::Entity::find()
                    .filter(session::Column::Scope.eq(&s.id))
                    .filter(session::Column::ThreadId.eq(&thread))
                    .one(tx)
                    .await
                    .map_err(db)?
                    && other.id != session.id
                {
                    return Err(conflict());
                }
                session.thread_id = Some(thread.clone());
                session.generation = Some(json(&generation)?);
                session.active_command = None;
                command.thread_id = Some(thread);
                command.generation = session.generation.clone();
                command.status = "completed".into();
                command.revision = bump(s)?;
                command
                    .into_active_model()
                    .reset_all()
                    .update(tx)
                    .await
                    .map_err(db)?;
                save_session(tx, session).await
            })
        })
        .await
    }
    pub async fn bind_turn(
        &self,
        conversation: &str,
        turn: String,
        generation: Generation,
    ) -> Result<session::Model> {
        self.try_bind_turn(conversation, turn, generation)
            .await?
            .ok_or_else(conflict)
    }
    /// A retained source belongs to its original Send even after the active
    /// session is cleared. Notifications for that source cannot acquire a new
    /// command; an RPC claiming it still conflicts through `bind_turn`.
    pub async fn try_bind_turn(
        &self,
        conversation: &str,
        turn: String,
        generation: Generation,
    ) -> Result<Option<session::Model>> {
        identifier(&turn)?;
        let id = self.session_key(conversation);
        self.write(move |tx, s| {
            Box::pin(async move {
                let mut session = session::Entity::find_by_id(id)
                    .one(tx)
                    .await
                    .map_err(db)?
                    .ok_or_else(schema)?;
                if session.turn_id.as_ref().is_some_and(|old| old != &turn) {
                    return Err(conflict());
                }
                let active = session.active_command.as_deref().ok_or_else(schema)?;
                let mut command = row::Entity::find_by_id(key(&[&s.id, "command", active]))
                    .one(tx)
                    .await
                    .map_err(db)?
                    .ok_or_else(schema)?;
                if command.turn_id.as_ref().is_some_and(|old| old != &turn) {
                    return Err(conflict());
                }
                if command.turn_id.is_none()
                    && headers()
                        .filter(row::Column::Scope.eq(&s.id))
                        .filter(
                            row::Column::ThreadId
                                .eq(session.thread_id.as_deref().ok_or_else(schema)?),
                        )
                        .filter(row::Column::TurnId.eq(&turn))
                        .one(tx)
                        .await
                        .map_err(db)?
                        .is_some()
                {
                    // Control receipts can reference the same turn, but only
                    // after its Send acquired it. Any retained match prevents
                    // a new acquisition; the check and binding share one tx.
                    return Ok(None);
                }
                if session.turn_id.as_ref() == Some(&turn)
                    && session.generation.as_deref().map(decode).transpose()? == Some(generation)
                    && matches!(
                        CommandStatus::parse(&command.status)?,
                        CommandStatus::Running | CommandStatus::WaitingForUser
                    )
                {
                    return Ok(Some(session));
                }
                session.turn_id = Some(turn.clone());
                session.generation = Some(json(&generation)?);
                command.turn_id = Some(turn);
                command.generation = session.generation.clone();
                command.status = "running".into();
                command.failure = None;
                command.revision = bump(s)?;
                command
                    .into_active_model()
                    .reset_all()
                    .update(tx)
                    .await
                    .map_err(db)?;
                save_session(tx, session.clone()).await?;
                Ok(Some(session))
            })
        })
        .await
    }
    pub async fn assistant(&self, conversation: &str, item_id: String) -> Result<()> {
        let id = self.session_key(conversation);
        self.write(move |tx, _| {
            Box::pin(async move {
                let mut row = session::Entity::find_by_id(id)
                    .one(tx)
                    .await
                    .map_err(db)?
                    .ok_or_else(schema)?;
                if row
                    .assistant_item_id
                    .as_ref()
                    .is_some_and(|id| id != &item_id)
                {
                    return Err(conflict());
                }
                row.assistant_item_id = Some(item_id);
                save_session(tx, row).await
            })
        })
        .await
    }
    pub async fn stage_event(
        &self,
        session: &session::Model,
        event: &SourceEvent,
        terminal: Option<CommandStatus>,
    ) -> Result<()> {
        self.stage_events(session, std::slice::from_ref(event), terminal)
            .await
    }

    pub async fn stage_events(
        &self,
        session: &session::Model,
        events: &[SourceEvent],
        terminal: Option<CommandStatus>,
    ) -> Result<()> {
        if events.is_empty() || events.len() > MAX_EVENT_BATCH.min(MAX_PUBLICATION_STEPS) {
            return Err(capacity());
        }
        if events.len() > 1
            && (terminal.is_some()
                || !events.iter().all(append_only)
                || events.windows(2).any(|pair| {
                    pair[0].source != pair[1].source
                        || pair[0].sequence.checked_add(1) != Some(pair[1].sequence)
                }))
        {
            return Err(conflict());
        }
        let item_id = session.assistant_item_id.clone().ok_or_else(schema)?;
        let mut encoded = Vec::with_capacity(events.len());
        let mut bytes = 0;
        for event in events {
            let event_json = String::from_utf8(bounded_encode(
                event,
                weft_core::items::MAX_ITEM_BODY_PROJECTION_BYTES,
            )?)
            .map_err(|_| schema())?;
            bytes += event_json.len();
            if bytes > weft_core::items::MAX_ITEM_BODY_PROJECTION_BYTES
                || event.sequence == 0
                || event.sequence >= i64::MAX as u64
            {
                return Err(capacity());
            }
            encoded.push((
                key(&[&self.scope, &item_id, &event.event_id]),
                event.source.clone(),
                event.sequence as i64,
                event_json,
            ));
        }
        let session = session.clone();
        self.write(move |tx, s| {
            Box::pin(async move {
                // All identities, sequence advancement, quotas and revisions
                // commit together. A failing suffix rolls back the whole batch.
                for (id, source, source_sequence, event_json) in encoded {
                    if let Some(old) = outbox::Entity::find_by_id(&id).one(tx).await.map_err(db)? {
                        if old.event != event_json
                            || old.terminal_status != terminal.map(|v| v.name().into())
                        {
                            return Err(conflict());
                        }
                        continue;
                    }
                    let mut saved = session::Entity::find_by_id(&session.id)
                        .one(tx)
                        .await
                        .map_err(db)?
                        .ok_or_else(schema)?;
                    if saved.active_command != session.active_command
                        || saved.assistant_item_id.as_ref() != Some(&item_id)
                        || saved.thread_id.as_ref() != Some(&source.thread_id)
                        || saved.turn_id.as_ref() != Some(&source.turn_id)
                        || saved.next_source_sequence != source_sequence
                    {
                        return Err(conflict());
                    }
                    saved.next_source_sequence += 1;
                    save_session(tx, saved).await?;
                    if s.event_count >= MAX_PUBLICATIONS as i64
                        || s.event_bytes + event_json.len() as i64 > MAX_PUBLICATION_BYTES as i64
                    {
                        return Err(capacity());
                    }
                    let command_key = key(&[
                        &s.id,
                        "command",
                        session.active_command.as_deref().ok_or_else(schema)?,
                    ]);
                    let mut command = row::Entity::find_by_id(&command_key)
                        .one(tx)
                        .await
                        .map_err(db)?
                        .ok_or_else(schema)?;
                    let revision = bump(s)?;
                    s.event_count += 1;
                    s.event_bytes += event_json.len() as i64;
                    command.publication_pending = true;
                    command.revision = revision;
                    outbox::Model {
                        id,
                        scope: s.id.clone(),
                        conversation_id: session.conversation_id.clone(),
                        command_key,
                        item_id: item_id.clone(),
                        sequence: revision,
                        event: event_json,
                        terminal_status: terminal.map(|v| v.name().into()),
                    }
                    .into_active_model()
                    .insert(tx)
                    .await
                    .map_err(db)?;
                    command
                        .into_active_model()
                        .reset_all()
                        .update(tx)
                        .await
                        .map_err(db)?;
                }
                Ok(())
            })
        })
        .await
    }
    pub async fn publications(&self) -> Result<Vec<outbox::Model>> {
        let scope = self.scope.clone();
        self.owner
            .storage(move |store| {
                Box::pin(async move {
                    outbox::Entity::find()
                        .filter(outbox::Column::Scope.eq(scope))
                        .order_by_asc(outbox::Column::Sequence)
                        .limit(MAX_EVENT_BATCH.min(MAX_PUBLICATION_STEPS) as u64)
                        .all(store.connection())
                        .await
                        .map_err(db)
                })
            })
            .await
    }
    pub async fn published(&self, id: &str) -> Result<()> {
        self.published_events(&[id.to_owned()]).await
    }

    pub async fn published_events(&self, ids: &[String]) -> Result<()> {
        if ids.is_empty() || ids.len() > MAX_EVENT_BATCH.min(MAX_PUBLICATION_STEPS) {
            return Err(capacity());
        }
        let ids = ids.to_vec();
        self.write(move |tx, s| {
            Box::pin(async move {
                for id in ids {
                    let Some(event) = outbox::Entity::find_by_id(&id).one(tx).await.map_err(db)?
                    else {
                        continue;
                    };
                    let mut command = row::Entity::find_by_id(event.command_key)
                        .one(tx)
                        .await
                        .map_err(db)?
                        .ok_or_else(schema)?;
                    outbox::Entity::delete_by_id(&id)
                        .exec(tx)
                        .await
                        .map_err(db)?;
                    s.event_count -= 1;
                    s.event_bytes -= event.event.len() as i64;
                    command.revision = bump(s)?;
                    command.publication_pending = outbox::Entity::find()
                        .filter(outbox::Column::CommandKey.eq(&command.id))
                        .one(tx)
                        .await
                        .map_err(db)?
                        .is_some();
                    if let Some(status) = event.terminal_status {
                        command.status = status;
                        // A locally failed publication stays failed even when
                        // its external turn later completes successfully.
                        if command.failure.as_deref().map(decode).transpose()?
                            != Some(CommandFailure::Publication)
                        {
                            command.failure = None;
                        }
                        release(s, &mut command);
                        clear_active(tx, s, &command).await?;
                    }
                    command
                        .into_active_model()
                        .reset_all()
                        .update(tx)
                        .await
                        .map_err(db)?;
                }
                Ok(())
            })
        })
        .await
    }
    pub async fn request(
        &self,
        conversation: &str,
        token: &ServerRequestToken,
        kind: &str,
    ) -> Result<()> {
        validate_token(token)?;
        let token = json(token)?;
        let conversation = conversation.to_owned();
        let kind = kind.to_owned();
        let id = key(&[&self.scope, &token]);
        self.write(move |tx, s| {
            Box::pin(async move {
                if request::Entity::find_by_id(&id)
                    .one(tx)
                    .await
                    .map_err(db)?
                    .is_some()
                {
                    return Ok(());
                }
                use sea_orm::PaginatorTrait;
                if request::Entity::find()
                    .filter(request::Column::Scope.eq(&s.id))
                    .count(tx)
                    .await
                    .map_err(db)?
                    >= 128
                {
                    return Err(capacity());
                }
                request::Model {
                    id,
                    scope: s.id.clone(),
                    conversation_id: conversation,
                    token,
                    kind,
                    status: "pending".into(),
                }
                .into_active_model()
                .insert(tx)
                .await
                .map_err(db)?;
                bump(s)?;
                Ok(())
            })
        })
        .await
    }
    pub async fn resolve_request(&self, token: &ServerRequestToken) -> Result<()> {
        let id = key(&[&self.scope, &json(token)?]);
        self.write(move |tx, s| {
            Box::pin(async move {
                request::Entity::delete_by_id(id)
                    .exec(tx)
                    .await
                    .map_err(db)?;
                bump(s)?;
                Ok(())
            })
        })
        .await
    }
    /// A restart/close never turns an ambiguous dispatch back into a queued send.
    pub async fn recover(&self) -> Result<()> {
        self.write(move |tx, s| {
            Box::pin(async move {
                use sea_orm::sea_query::Expr;
                let revision = bump(s)?;
                row::Entity::update_many()
                    .col_expr(row::Column::Status, Expr::value("outcome_unknown"))
                    .col_expr(
                        row::Column::Failure,
                        Expr::value(json(&CommandFailure::ProcessLost)?),
                    )
                    .col_expr(row::Column::Revision, Expr::value(revision))
                    .filter(row::Column::Scope.eq(&s.id))
                    .filter(row::Column::Status.is_in([
                        "dispatching",
                        "running",
                        "waiting_for_user",
                        "awaiting_resolution",
                    ]))
                    .exec(tx)
                    .await
                    .map_err(db)?;
                request::Entity::delete_many()
                    .filter(request::Column::Scope.eq(&s.id))
                    .exec(tx)
                    .await
                    .map_err(db)?;
                Ok(())
            })
        })
        .await
    }
    pub async fn revision(&self) -> Result<u64> {
        let scope = self.scope.clone();
        self.owner
            .storage(move |store| {
                Box::pin(async move {
                    Ok(scope::Entity::find_by_id(scope)
                        .one(store.connection())
                        .await
                        .map_err(db)?
                        .ok_or_else(schema)?
                        .revision as u64)
                })
            })
            .await
    }
}
async fn save_session(tx: &DatabaseTransaction, session: session::Model) -> Result<()> {
    if session::Entity::find_by_id(&session.id)
        .one(tx)
        .await
        .map_err(db)?
        .is_some()
    {
        session
            .into_active_model()
            .reset_all()
            .update(tx)
            .await
            .map_err(db)?;
    } else {
        session.into_active_model().insert(tx).await.map_err(db)?;
    }
    Ok(())
}
/// Receipt queries never fetch retained command payloads or transcript outbox.
fn headers() -> sea_orm::Select<row::Entity> {
    use sea_orm::sea_query::Expr;
    row::Entity::find()
        .select_only()
        .columns(row::Column::iter().filter(|column| !matches!(column, row::Column::Payload)))
        .expr_as(Expr::value(None::<String>), row::Column::Payload)
}
async fn clear_active(
    tx: &DatabaseTransaction,
    s: &scope::Model,
    command: &row::Model,
) -> Result<()> {
    let Some(conversation) = command.conversation_id.as_deref() else {
        return Ok(());
    };
    let id = key(&[&s.id, "session", conversation]);
    if let Some(mut session) = session::Entity::find_by_id(id).one(tx).await.map_err(db)?
        && session.active_command.as_deref() == Some(&command.command_id)
    {
        session.active_command = None;
        session.turn_id = None;
        session.input_item_id = None;
        session.assistant_item_id = None;
        save_session(tx, session).await?;
    }
    Ok(())
}
