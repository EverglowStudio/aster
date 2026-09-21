use super::entities::{fact, meta};
use crate::{Result, unavailable};
use aster_client::execution::{command::*, facts::wire as facts_wire, wire, *};
use sea_orm::{
    ActiveModelTrait, ColumnTrait, ConnectionTrait, DatabaseConnection, DatabaseTransaction,
    DbBackend, EntityTrait, IntoActiveModel, QueryFilter, QueryOrder, QuerySelect, Schema, Set,
    TransactionTrait,
};
use std::sync::Arc;
use weft_core::{ConnectError, relay::RelayTarget, service::Owner};

const MAX_FACTS: i64 = 100_000;
const MAX_METADATA: i64 = 64 * 1024 * 1024;

#[derive(Clone)]
pub(super) struct Repository {
    owner: Arc<Owner>,
    target: RelayTarget,
}
#[derive(Clone)]
pub(super) struct Head {
    pub revision: u64,
    pub cursor: Option<ReceiptCursor>,
    pub token: String,
}
impl Repository {
    /// Explicit creation only. Existing or partial layouts are never repaired.
    pub async fn initialize(owner: Arc<Owner>, target: RelayTarget) -> Result<()> {
        wire::scope(&target)?;
        owner
            .storage_write(move |store| {
                Box::pin(async move {
                    let tx = begin(store.connection()).await?;
                    let result = async {
                        let schema = Schema::new(tx.get_database_backend());
                        tx.execute(&schema.create_table_from_entity(meta::Entity))
                            .await
                            .map_err(db)?;
                        tx.execute(&schema.create_table_from_entity(fact::Entity))
                            .await
                            .map_err(db)?;
                        use sea_orm::sea_query::{Alias, Index};
                        tx.execute(
                            Index::create()
                                .name("aster_execution_fact_page")
                                .table(Alias::new("aster_execution_fact"))
                                .col(Alias::new("revision")),
                        )
                        .await
                        .map_err(db)?;
                        meta::ActiveModel {
                            id: Set(1),
                            version: Set(1),
                            workspace: Set(target.workspace_id),
                            node: Set(target.node_id),
                            incarnation: Set(0),
                            generation: Set(String::new()),
                            lease: Set(String::new()),
                            source_revision: Set(None),
                            source_command: Set(None),
                            revision: Set(0),
                            count: Set(0),
                            bytes: Set(0),
                        }
                        .insert(&tx)
                        .await
                        .map_err(db)?;
                        Ok(())
                    }
                    .await;
                    complete(tx, result).await
                })
            })
            .await
    }
    pub async fn open(owner: Arc<Owner>, target: RelayTarget) -> Result<Self> {
        wire::scope(&target)?;
        let expected = target.clone();
        owner
            .storage(move |store| {
                Box::pin(async move {
                    let row = meta::Entity::find_by_id(1)
                        .one(store.connection())
                        .await
                        .map_err(layout)?
                        .ok_or_else(unsupported)?;
                    check_scope(&row, &expected)?;
                    // Check the complete current projection even when it has no rows.
                    fact::Entity::find()
                        .limit(1)
                        .all(store.connection())
                        .await
                        .map_err(layout)?;
                    Ok(())
                })
            })
            .await?;
        Ok(Self { owner, target })
    }
    pub async fn head(&self) -> Result<Head> {
        self.owner
            .storage(|store| {
                Box::pin(async move {
                    head(
                        &meta::Entity::find_by_id(1)
                            .one(store.connection())
                            .await
                            .map_err(db)?
                            .ok_or_else(unsupported)?,
                    )
                })
            })
            .await
    }
    pub async fn acquire(&self, lease: PublisherLease) -> Result<Head> {
        facts_wire::encode_lease(lease.clone())?;
        let expected = self.target.clone();
        self.owner
            .storage_write(move |store| {
                Box::pin(async move {
                    let tx = begin(store.connection()).await?;
                    let result = async {
                        let row = lock(&tx, &expected).await?;
                        if lease.incarnation_revision < row.incarnation as u64
                            || (lease.incarnation_revision == row.incarnation as u64
                                && lease.generation.to_string() != row.generation)
                        {
                            return Err(stale());
                        }
                        let mut update = row.into_active_model();
                        update.incarnation = Set(lease.incarnation_revision as i64);
                        update.generation = Set(lease.generation.to_string());
                        update.lease = Set(lease.token);
                        head(&update.update(&tx).await.map_err(db)?)
                    }
                    .await;
                    complete(tx, result).await
                })
            })
            .await
    }
    pub async fn publish(
        &self,
        lease: PublisherLease,
        after: Option<ReceiptCursor>,
        page: ReceiptChanges,
        deliveries: Vec<OwnerDelivery>,
    ) -> Result<Head> {
        wire::check_changes(&page, after.as_ref(), MAX_PAGE)?;
        wire::encode_receipt_changes(page.clone())?;
        if deliveries.len() > MAX_PAGE as usize {
            return Err(capacity());
        }
        for receipt in &page.entries {
            facts_wire::validate_receipt(receipt)?;
        }
        for delivery in &deliveries {
            facts_wire::encode_delivery(delivery.clone())?;
            if delivery.identity.target != self.target {
                return Err(ConnectError::permission_denied(
                    "facts execution target mismatch",
                ));
            }
        }
        let expected = self.target.clone();
        self.owner
            .storage_write(move |store| {
                Box::pin(async move {
                    let tx = begin(store.connection()).await?;
                    let result = async {
                        let mut row = lock(&tx, &expected).await?;
                        if row.lease != lease.token
                            || row.incarnation as u64 != lease.incarnation_revision
                            || row.generation != lease.generation.to_string()
                        {
                            return Err(stale());
                        }
                        let current = head(&row)?.cursor;
                        let replay = after != current;
                        if replay && (after > current || page.through > current) {
                            return Err(ConnectError::failed_precondition(
                                "facts source cursor mismatch",
                            ));
                        }
                        for receipt in page.entries {
                            if replay {
                                let prior = fact::Entity::find_by_id(&receipt.command_id)
                                    .one(&tx)
                                    .await
                                    .map_err(db)?
                                    .ok_or_else(|| {
                                        ConnectError::failed_precondition(
                                            "facts replay is not committed",
                                        )
                                    })?;
                                let prior = decode(&prior)?.receipt;
                                if receipt.revision > prior.revision {
                                    return Err(ConnectError::failed_precondition(
                                        "facts replay is not committed",
                                    ));
                                }
                            }
                            put(&tx, &mut row, receipt, None, 0).await?;
                        }
                        for delivery in deliveries {
                            let (receipt, withdrawal) = match delivery.result {
                                DeliveryAcceptance::Command(receipt) => (receipt, None),
                                DeliveryAcceptance::Withdrawal(value) => {
                                    (facts_wire::withdrawal_receipt(&value).clone(), Some(value))
                                }
                            };
                            put(&tx, &mut row, receipt, withdrawal, delivery.relay_revision)
                                .await?;
                        }
                        if !replay {
                            row.source_revision = page.through.as_ref().map(|v| v.revision as i64);
                            row.source_command = page.through.map(|v| v.command_id);
                        }
                        let value = head(&row)?;
                        row.into_active_model()
                            .reset_all()
                            .update(&tx)
                            .await
                            .map_err(db)?;
                        Ok(value)
                    }
                    .await;
                    complete(tx, result).await
                })
            })
            .await
    }
    pub async fn query(&self, command_id: String) -> Result<Option<OwnerFact>> {
        identifier(&command_id)?;
        self.owner
            .storage(move |store| {
                Box::pin(async move {
                    fact::Entity::find_by_id(command_id)
                        .one(store.connection())
                        .await
                        .map_err(db)?
                        .as_ref()
                        .map(decode)
                        .transpose()
                })
            })
            .await
    }
    pub async fn page(&self, after: u64, limit: u32) -> Result<OwnerFactsPage> {
        facts_wire::check_page(after, limit)?;
        self.owner
            .storage(move |store| {
                Box::pin(async move {
                    let mut rows = fact::Entity::find()
                        .filter(fact::Column::Revision.gt(after as i64))
                        .order_by_asc(fact::Column::Revision)
                        .limit(u64::from(limit) + 1)
                        .all(store.connection())
                        .await
                        .map_err(db)?;
                    let has_more = rows.len() > limit as usize;
                    rows.truncate(limit as usize);
                    let through = rows.last().map_or(after, |row| row.revision as u64);
                    let page = OwnerFactsPage {
                        entries: rows
                            .iter()
                            .map(|row| {
                                Ok(OwnerFactChange {
                                    revision: row.revision as u64,
                                    fact: decode(row)?,
                                })
                            })
                            .collect::<Result<_>>()?,
                        through,
                        has_more,
                    };
                    facts_wire::encode_page(page.clone())?;
                    Ok(page)
                })
            })
            .await
    }
}

async fn put(
    tx: &DatabaseTransaction,
    meta: &mut meta::Model,
    receipt: CommandReceipt,
    withdrawal: Option<Withdrawal>,
    relay_revision: u64,
) -> Result<()> {
    let prior = fact::Entity::find_by_id(&receipt.command_id)
        .one(tx)
        .await
        .map_err(db)?;
    let mut row = match &prior {
        Some(prior) => prior.clone(),
        None => fact::Model {
            command_id: receipt.command_id.clone(),
            revision: 0,
            receipt: serialize(&receipt)?,
            withdrawal: None,
            too_late: false,
            relay_revision: 0,
            withdrawal_revision: 0,
        },
    };
    if let Some(prior) = &prior {
        let old = decode(prior)?.receipt;
        if old.digest != receipt.digest
            || old.accepted_sequence != receipt.accepted_sequence
            || (old.revision == receipt.revision && old != receipt)
        {
            return Err(conflict());
        }
        if receipt.revision > old.revision {
            row.receipt = serialize(&receipt)?;
        }
    }
    if let Some(withdrawal) = withdrawal {
        let too_late = matches!(&withdrawal, Withdrawal::TooLate(_));
        let incoming = facts_wire::withdrawal_receipt(&withdrawal);
        if row.withdrawal_revision <= relay_revision as i64 {
            if row.withdrawal_revision == relay_revision as i64
                && row.withdrawal.is_some()
                && row.too_late != too_late
            {
                return Err(conflict());
            }
            if let Some(old) = &row.withdrawal {
                let old: CommandReceipt = serde_json::from_str(old).map_err(|_| corrupt())?;
                if old.revision == incoming.revision && old != *incoming {
                    return Err(conflict());
                }
                if old.revision <= incoming.revision {
                    row.withdrawal = Some(serialize(incoming)?);
                }
            } else {
                row.withdrawal = Some(serialize(incoming)?);
            }
            row.too_late = too_late;
            row.withdrawal_revision = relay_revision as i64;
        }
    }
    row.relay_revision = row.relay_revision.max(relay_revision as i64);
    if prior.as_ref() == Some(&row) {
        return Ok(());
    }
    let previous_bytes = prior.as_ref().map_or(0, metadata_bytes);
    let next_bytes = meta.bytes - previous_bytes + metadata_bytes(&row);
    if (prior.is_none() && meta.count >= MAX_FACTS) || next_bytes > MAX_METADATA {
        return Err(capacity());
    }
    meta.revision = meta
        .revision
        .checked_add(1)
        .filter(|v| *v > 0)
        .ok_or_else(capacity)?;
    meta.count += i64::from(prior.is_none());
    meta.bytes = next_bytes;
    row.revision = meta.revision;
    if prior.is_some() {
        row.into_active_model()
            .reset_all()
            .update(tx)
            .await
            .map_err(db)?;
    } else {
        row.into_active_model()
            .reset_all()
            .insert(tx)
            .await
            .map_err(db)?;
    }
    Ok(())
}
fn metadata_bytes(row: &fact::Model) -> i64 {
    (row.command_id.len() + row.receipt.len() + row.withdrawal.as_ref().map_or(0, String::len) + 64)
        as i64
}
fn serialize(receipt: &CommandReceipt) -> Result<String> {
    String::from_utf8(bounded_encode(receipt, 16 * 1024)?).map_err(|_| corrupt())
}
fn decode(row: &fact::Model) -> Result<OwnerFact> {
    let receipt = serde_json::from_str(&row.receipt).map_err(|_| corrupt())?;
    let withdrawal = row
        .withdrawal
        .as_ref()
        .map(|value| -> Result<Withdrawal> {
            let receipt = serde_json::from_str(value).map_err(|_| corrupt())?;
            Ok(if row.too_late {
                Withdrawal::TooLate(receipt)
            } else {
                Withdrawal::Withdrawn(receipt)
            })
        })
        .transpose()?;
    let result = OwnerFact {
        receipt,
        withdrawal,
    };
    facts_wire::encode_fact(result.clone()).map_err(|_| corrupt())?;
    Ok(result)
}
fn head(row: &meta::Model) -> Result<Head> {
    let cursor = match (&row.source_revision, &row.source_command) {
        (Some(revision), Some(command_id)) => Some(ReceiptCursor {
            revision: *revision as u64,
            command_id: command_id.clone(),
        }),
        (None, None) => None,
        _ => return Err(corrupt()),
    };
    if let Some(cursor) = &cursor {
        cursor.validate().map_err(|_| corrupt())?;
    }
    Ok(Head {
        revision: row.revision as u64,
        cursor,
        token: row.lease.clone(),
    })
}
fn check_scope(row: &meta::Model, expected: &RelayTarget) -> Result<()> {
    if row.version != 1 {
        return Err(unsupported());
    }
    if row.workspace != expected.workspace_id || row.node != expected.node_id {
        return Err(ConnectError::permission_denied(
            "facts execution target mismatch",
        ));
    }
    Ok(())
}
async fn lock(tx: &DatabaseTransaction, expected: &RelayTarget) -> Result<meta::Model> {
    use sea_orm::sea_query::Expr;
    // The UPDATE acquires the same PostgreSQL row lock across independent pools.
    meta::Entity::update_many()
        .col_expr(meta::Column::Id, Expr::value(1))
        .filter(meta::Column::Id.eq(1))
        .exec(tx)
        .await
        .map_err(db)?;
    let row = meta::Entity::find_by_id(1)
        .one(tx)
        .await
        .map_err(db)?
        .ok_or_else(unsupported)?;
    check_scope(&row, expected)?;
    Ok(row)
}
async fn begin(db: &DatabaseConnection) -> Result<DatabaseTransaction> {
    db.begin_with_options(sea_orm::TransactionOptions {
        isolation_level: (db.get_database_backend() == DbBackend::Postgres)
            .then_some(sea_orm::IsolationLevel::ReadCommitted),
        sqlite_transaction_mode: (db.get_database_backend() == DbBackend::Sqlite)
            .then_some(sea_orm::SqliteTransactionMode::Immediate),
        ..Default::default()
    })
    .await
    .map_err(self::db)
}
async fn complete<T>(tx: DatabaseTransaction, result: Result<T>) -> Result<T> {
    match result {
        Ok(value) => {
            tx.commit().await.map_err(db)?;
            Ok(value)
        }
        Err(error) => {
            let _ = tx.rollback().await;
            Err(error)
        }
    }
}
pub(super) fn stale() -> ConnectError {
    ConnectError::failed_precondition("facts publisher is no longer current")
}
fn db(_: sea_orm::DbErr) -> ConnectError {
    unavailable("execution facts storage failed")
}
fn corrupt() -> ConnectError {
    ConnectError::data_loss("invalid execution facts storage")
}
fn unsupported() -> ConnectError {
    ConnectError::failed_precondition("execution facts require explicit initialization of schema 1")
}
fn layout(_: sea_orm::DbErr) -> ConnectError {
    unsupported()
}
