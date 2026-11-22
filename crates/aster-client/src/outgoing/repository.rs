use std::sync::Arc;
use weft_storage::ledger;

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
    IntoActiveModel, JoinType, QueryFilter, QuerySelect,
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
                    let tx = ledger::begin(store.connection()).await.map_err(database)?;
                    let result = schema::initialize(&tx, local_node).await;
                    ledger::finish(tx, result, database, rollback_error).await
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
                    ledger::write_scope(
                        store.connection(),
                        metadata::Entity,
                        metadata::Column::Id,
                        1,
                        ledger_error,
                        rollback_error,
                        action,
                    )
                    .await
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
                    let mut query =
                        record::Entity::find().filter(record::Column::Workspace.eq(workspace));
                    if pending {
                        query = query.filter(record::Column::Pending.eq(true));
                    }
                    let rows = sql!(
                        ledger::sequence_page(query, record::Column::Sequence, after, limit)
                            .all(store.connection())
                    )
                    .map_err(database)?;
                    let page = ledger::Page::collect(
                        rows,
                        after,
                        limit,
                        MAX_OUTBOX_PAGE_BYTES - 128,
                        schema_error,
                        |row| {
                            let entry = super::facts::snapshot(&row)?;
                            let encoded = crate::execution::command::bounded_encode(
                                &row,
                                MAX_OUTBOX_PAGE_BYTES,
                            )?;
                            // Reserve wire framing and the repeated relay identity in the projection.
                            Ok::<_, ConnectError>((entry.sequence, encoded.len() + 4096, entry))
                        },
                    )?;
                    Ok(OutboxPage {
                        through: page.through,
                        entries: page.entries,
                        has_more: page.has_more,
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
            .storage(move |store| Box::pin(async move { load(store.connection(), id).await }))
            .await
    }
}

async fn load(conn: &impl ConnectionTrait, id: String) -> Result<OutboxLoad> {
    // A single statement sees the same committed withdrawal for both tables.
    let relation = record::Entity::belongs_to(content::Entity)
        .from(record::Column::Id)
        .to(content::Column::Id)
        .into();
    let (row, content) = sql!(
        record::Entity::find_by_id(id)
            .join(JoinType::LeftJoin, relation)
            .select_also(content::Entity)
            .one(conn)
    )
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
            let content = content.ok_or_else(schema_error)?;
            let text = content.preparation.ok_or_else(schema_error)?;
            let preparation = super::preparation::from_stored(&text)?;
            if Some(blake3::hash(text.as_bytes()).as_bytes().to_vec()) != row.preparation_digest {
                return Err(schema_error());
            }
            Ok(OutboxLoad::Preparing(preparation))
        }
        PayloadAvailability::Retained => {
            let content = content.ok_or_else(schema_error)?;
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
    let sequence = ledger::allocate(
        &mut meta.next_sequence,
        &mut meta.command_count,
        MAX_COMMANDS as i64,
    )
    .map_err(ledger_error)?;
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
    meta.payload_bytes = ledger::charge(
        meta.payload_bytes,
        bytes as i64,
        MAX_PENDING_COMMAND_BYTES as i64,
    )
    .map_err(ledger_error)?;
    Ok(())
}

pub(super) async fn release(
    tx: &DatabaseTransaction,
    meta: &mut metadata::Model,
    row: &mut record::Model,
) -> Result<()> {
    if let Some(content) = sql!(content::Entity::find_by_id(&row.id).one(tx)).map_err(database)? {
        meta.preparation_bytes = ledger::charge(
            meta.preparation_bytes,
            -(content.preparation.as_ref().map_or(0, String::len) as i64),
            MAX_PREPARATION_BYTES as i64,
        )
        .map_err(ledger_error)?;
        meta.payload_bytes = ledger::charge(
            meta.payload_bytes,
            -(content.payload.as_ref().map_or(0, Vec::len) as i64),
            MAX_PENDING_COMMAND_BYTES as i64,
        )
        .map_err(ledger_error)?;
        sql!(content::Entity::delete_by_id(&row.id).exec(tx)).map_err(database)?;
    }
    if decode::<PayloadAvailability>(&row.payload_state)? != PayloadAvailability::NotRetained {
        row.payload_state = json(&PayloadAvailability::Released)?;
    }
    Ok(())
}
