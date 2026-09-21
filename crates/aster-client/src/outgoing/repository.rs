use std::sync::Arc;

use super::{
    database,
    entities::{content, metadata, record},
    schema::bump,
    *,
};
use crate::execution::command::{
    CommandEnvelope, MAX_COMMANDS, MAX_PAGE, MAX_PENDING_COMMAND_BYTES,
};
use weft_core::{
    relay::{RelayCommand, RelayEnvelope, RelayTarget},
    service::{Owner, StorageFuture},
};
use weft_storage::sea_orm::{
    ActiveModelTrait, ColumnTrait, ConnectionTrait, DatabaseTransaction, EntityTrait,
    IntoActiveModel, QueryFilter, QueryOrder, QuerySelect, SqliteTransactionMode,
    TransactionOptions, TransactionTrait, sea_query::Expr,
};

#[derive(Clone)]
pub struct OutgoingStore {
    pub(super) owner: Arc<Owner>,
    pub(super) workspace: String,
}

pub(super) fn key(workspace: &str, command_id: &str) -> String {
    let parts = serde_json::to_vec(&(workspace, command_id)).expect("string pair");
    blake3::hash(&parts).to_hex().to_string()
}

pub(super) fn json<T: serde::Serialize>(value: &T) -> Result<String> {
    serde_json::to_string(value).map_err(|_| schema_error())
}
pub(super) fn decode<T: serde::de::DeserializeOwned>(value: &str) -> Result<T> {
    serde_json::from_str(value).map_err(|_| schema_error())
}

impl OutgoingStore {
    /// Explicit initialization only. A partial, old, or altered layout is rejected.
    /// The caller still owns this Owner and must close it after its consumers drain.
    pub async fn initialize(owner: Arc<Owner>) -> Result<()> {
        let local_node = owner.identity().to_owned();
        owner
            .storage_write(move |store| {
                Box::pin(async move {
                    let tx =
                        sql!(store.connection().begin_with_options(options())).map_err(database)?;
                    let result = schema::initialize(&tx, local_node).await;
                    finish(tx, result).await
                })
            })
            .await
    }

    /// Read-only validation; opening neither creates tables nor repairs indexes.
    pub async fn open(owner: Arc<Owner>, workspace: String) -> Result<Self> {
        let local_node = owner.identity().to_owned();
        check_target(
            &workspace,
            &RelayTarget {
                app_id: "aster".into(),
                workspace_id: workspace.clone(),
                node_id: local_node.clone(),
            },
        )?;
        owner
            .storage(move |store| {
                Box::pin(async move { schema::validate(store.connection(), &local_node).await })
            })
            .await?;
        Ok(Self { owner, workspace })
    }

    pub(super) async fn write<T, F>(&self, action: F) -> Result<T>
    where
        T: Send + 'static,
        F: for<'a> FnOnce(
                &'a DatabaseTransaction,
                &'a mut metadata::Model,
            ) -> StorageFuture<'a, Result<T>>
            + Send
            + 'static,
    {
        self.owner
            .storage_write(move |store| {
                Box::pin(async move {
                    let tx =
                        sql!(store.connection().begin_with_options(options())).map_err(database)?;
                    let result = async {
                        // This is a database write lock, not a process-local mutex. Every
                        // outgoing mutation and both capacity counters share this lock.
                        let locked = sql!(
                            metadata::Entity::update_many()
                                .col_expr(metadata::Column::Id, Expr::value(1))
                                .filter(metadata::Column::Id.eq(1))
                                .filter(metadata::Column::Version.eq(1))
                                .exec(&tx)
                        )
                        .map_err(database)?;
                        if locked.rows_affected != 1 {
                            return Err(schema_error());
                        }
                        let mut meta = sql!(metadata::Entity::find_by_id(1).one(&tx))
                            .map_err(database)?
                            .ok_or_else(schema_error)?;
                        let value = action(&tx, &mut meta).await?;
                        sql!(meta.into_active_model().reset_all().update(&tx)).map_err(database)?;
                        Ok(value)
                    }
                    .await;
                    finish(tx, result).await
                })
            })
            .await
    }

    pub async fn query(&self, command_id: &str) -> Result<Option<OutboxEntry>> {
        identifier(command_id)?;
        let id = key(&self.workspace, command_id);
        self.owner
            .storage(move |store| {
                Box::pin(async move {
                    sql!(record::Entity::find_by_id(id).one(store.connection()))
                        .map_err(database)?
                        .as_ref()
                        .map(super::facts::snapshot)
                        .transpose()
                })
            })
            .await
    }

    pub async fn page(&self, after: u64, limit: u32) -> Result<OutboxPage> {
        self.page_inner(after, limit, false).await
    }

    /// Pending facts include uncertain delivery, missing live answers and
    /// withdrawals awaiting owner adjudication. This is not a resend queue.
    pub async fn pending_page(&self, after: u64, limit: u32) -> Result<OutboxPage> {
        self.page_inner(after, limit, true).await
    }

    async fn page_inner(&self, after: u64, limit: u32, pending: bool) -> Result<OutboxPage> {
        if !(1..=MAX_PAGE).contains(&limit) || after > i64::MAX as u64 {
            return Err(invalid("outgoing page"));
        }
        let workspace = self.workspace.clone();
        self.owner
            .storage(move |store| {
                Box::pin(async move {
                    let mut query = record::Entity::find()
                        .filter(record::Column::Workspace.eq(workspace))
                        .filter(record::Column::Sequence.gt(after as i64));
                    if pending {
                        query = query.filter(record::Column::Pending.eq(true));
                    }
                    let mut rows = sql!(
                        query
                            .order_by_asc(record::Column::Sequence)
                            .limit(u64::from(limit) + 1)
                            .all(store.connection())
                    )
                    .map_err(database)?;
                    let mut has_more = rows.len() > limit as usize;
                    rows.truncate(limit as usize);
                    let mut entries = Vec::with_capacity(rows.len());
                    let mut bytes = 128; // Page fields and JSON framing.
                    for row in rows {
                        let entry = super::facts::snapshot(&row)?;
                        let encoded =
                            crate::execution::command::bounded_encode(&row, MAX_OUTBOX_PAGE_BYTES)?;
                        // Measure the actual stored header encoding, plus bounded
                        // projection overhead for repeated relay identity and field names.
                        let size = encoded.len() + 4096;
                        if bytes + size > MAX_OUTBOX_PAGE_BYTES {
                            has_more = true;
                            break;
                        }
                        bytes += size;
                        entries.push(entry);
                    }
                    Ok(OutboxPage {
                        through: entries.last().map_or(after, |entry| entry.sequence),
                        entries,
                        has_more,
                    })
                })
            })
            .await
    }

    /// Loads at most one bounded preparation or original canonical envelope.
    /// Callers inspect query/pending_page first; Uncertain needs reconciliation.
    pub async fn load(&self, command_id: &str) -> Result<OutboxLoad> {
        identifier(command_id)?;
        let id = key(&self.workspace, command_id);
        self.owner
            .storage(move |store| {
                Box::pin(async move {
                    // Header and content must share a read snapshot even when
                    // another Owner uses a connection to this same SQLite file.
                    let tx = sql!(store.connection().begin()).map_err(database)?;
                    let result = load(&tx, id).await;
                    finish(tx, result).await
                })
            })
            .await
    }
}

async fn load(conn: &impl ConnectionTrait, id: String) -> Result<OutboxLoad> {
    let row = sql!(record::Entity::find_by_id(&id).one(conn))
        .map_err(database)?
        .ok_or_else(missing)?;
    let state = super::facts::snapshot(&row)?;
    if state.withdraw_requested {
        return Ok(OutboxLoad::WithdrawalRequested);
    }
    match state.payload {
        PayloadAvailability::NotRetained | PayloadAvailability::Released => {
            Ok(OutboxLoad::PayloadUnavailable)
        }
        PayloadAvailability::Preparing => {
            let content = content(conn, id).await?;
            let text = content.preparation.ok_or_else(schema_error)?;
            let preparation = super::preparation::from_stored(&text)?;
            if Some(blake3::hash(text.as_bytes()).as_bytes().to_vec()) != row.preparation_digest {
                return Err(schema_error());
            }
            Ok(OutboxLoad::Preparing(preparation))
        }
        PayloadAvailability::Retained => {
            let content = content(conn, id).await?;
            let envelope = CommandEnvelope::from_relay(RelayEnvelope {
                command: state.identity().ok_or_else(schema_error)?,
                context: vec![],
                payload: content.payload.ok_or_else(schema_error)?,
            })
            .map_err(|_| schema_error())?;
            if !envelope.payload.command.retain_payload() {
                return Err(schema_error());
            }
            Ok(OutboxLoad::Prepared(Box::new(envelope)))
        }
    }
}

fn options() -> TransactionOptions {
    TransactionOptions {
        sqlite_transaction_mode: Some(SqliteTransactionMode::Immediate),
        ..Default::default()
    }
}

async fn finish<T>(tx: DatabaseTransaction, result: Result<T>) -> Result<T> {
    match result {
        Ok(value) => {
            sql!(tx.commit()).map_err(database)?;
            Ok(value)
        }
        Err(error) => {
            sql!(tx.rollback()).map_err(database)?;
            Err(error)
        }
    }
}

pub(super) fn check_target(workspace: &str, target: &RelayTarget) -> Result<()> {
    target.validate().map_err(|_| invalid("outgoing target"))?;
    if target.app_id != "aster" || target.workspace_id != workspace {
        return Err(ConnectError::permission_denied(
            "outgoing workspace mismatch",
        ));
    }
    Ok(())
}

pub(super) fn matches(row: &record::Model, identity: &RelayCommand) -> Result<()> {
    identity
        .validate()
        .map_err(|_| invalid("outgoing identity"))?;
    if row.workspace != identity.target.workspace_id
        || identity.target.app_id != "aster"
        || row.node != identity.target.node_id
        || row.command_id != identity.command_id
        || row
            .digest
            .as_ref()
            .is_some_and(|digest| *digest != identity.digest)
    {
        return Err(conflict());
    }
    Ok(())
}

pub(super) async fn content(conn: &impl ConnectionTrait, id: String) -> Result<content::Model> {
    sql!(content::Entity::find_by_id(id).one(conn))
        .map_err(database)?
        .ok_or_else(schema_error)
}

pub(super) fn new_record(
    meta: &mut metadata::Model,
    target: RelayTarget,
    command_id: String,
) -> Result<record::Model> {
    if !(0..MAX_COMMANDS as i64).contains(&meta.command_count) {
        return Err(capacity());
    }
    let sequence = meta.next_sequence;
    meta.next_sequence = sequence.checked_add(1).ok_or_else(capacity)?;
    meta.command_count += 1;
    Ok(record::Model {
        id: key(&target.workspace_id, &command_id),
        workspace: target.workspace_id,
        node: target.node_id,
        command_id,
        sequence,
        revision: bump(meta)?,
        preparation_digest: None,
        digest: None,
        conversation_id: None,
        payload_state: json(&PayloadAvailability::Released)?,
        withdrawal_requested: false,
        pending: true,
        delivery: json(&DeliveryState::Pending)?,
        error_code: None,
        owner_receipt: None,
        withdrawal_kind: None,
        withdrawal_receipt: None,
        relay_sequence: None,
        relay_revision: None,
        relay_withdrawn: None,
        relay_acknowledged_revision: None,
    })
}

pub(super) async fn save(
    tx: &DatabaseTransaction,
    meta: &mut metadata::Model,
    mut row: record::Model,
) -> Result<OutboxEntry> {
    row.revision = bump(meta)?;
    let state = super::facts::snapshot(&row)?;
    sql!(row.into_active_model().reset_all().update(tx)).map_err(database)?;
    Ok(state)
}

pub(super) fn charge_payload(meta: &mut metadata::Model, bytes: usize) -> Result<()> {
    let next = meta
        .payload_bytes
        .checked_add(bytes as i64)
        .ok_or_else(capacity)?;
    if next > MAX_PENDING_COMMAND_BYTES as i64 {
        return Err(capacity());
    }
    meta.payload_bytes = next;
    Ok(())
}

pub(super) async fn release(
    tx: &DatabaseTransaction,
    meta: &mut metadata::Model,
    row: &mut record::Model,
) -> Result<()> {
    if let Some(content) = sql!(content::Entity::find_by_id(&row.id).one(tx)).map_err(database)? {
        meta.preparation_bytes = meta
            .preparation_bytes
            .checked_sub(content.preparation.as_ref().map_or(0, String::len) as i64)
            .filter(|n| *n >= 0)
            .ok_or_else(schema_error)?;
        meta.payload_bytes = meta
            .payload_bytes
            .checked_sub(content.payload.as_ref().map_or(0, Vec::len) as i64)
            .filter(|n| *n >= 0)
            .ok_or_else(schema_error)?;
        sql!(content::Entity::delete_by_id(&row.id).exec(tx)).map_err(database)?;
    }
    if decode::<PayloadAvailability>(&row.payload_state)? != PayloadAvailability::NotRetained {
        row.payload_state = json(&PayloadAvailability::Released)?;
    }
    Ok(())
}
