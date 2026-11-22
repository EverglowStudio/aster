use super::{Result, entities::*, ledger_error, schema_error, types::*};
use crate::execution::command::{MAX_COMMANDS, MAX_PENDING_COMMAND_BYTES};
use weft_storage::{
    schema::ProductSchema,
    sea_orm::{ConnectionTrait, DatabaseTransaction, EntityTrait, QuerySelect},
};

fn layout(conn: &impl ConnectionTrait) -> ProductSchema {
    ProductSchema::new(
        conn.get_database_backend(),
        "aster_outgoing_",
        1,
        metadata::Entity,
        "version",
    )
    .table(record::Entity)
    .table(content::Entity)
    .index(
        "aster_outgoing_command",
        "aster_outgoing_record",
        &["workspace", "command_id"],
        true,
    )
    .index(
        "aster_outgoing_page",
        "aster_outgoing_record",
        &["workspace", "sequence"],
        true,
    )
    .index(
        "aster_outgoing_pending",
        "aster_outgoing_record",
        &["workspace", "pending", "sequence"],
        false,
    )
}

pub(super) async fn initialize(tx: &DatabaseTransaction, local_node: String) -> Result<()> {
    layout(tx)
        .initialize(
            tx,
            &[
                ("local_node", local_node.clone().into()),
                ("next_sequence", 1i64.into()),
                ("revision", 0i64.into()),
                ("command_count", 0i64.into()),
                ("preparation_bytes", 0i64.into()),
                ("payload_bytes", 0i64.into()),
            ],
        )
        .await
        .map_err(weft_core::service::storage_error)?;
    validate_counters(tx, &local_node).await
}

pub(super) async fn validate(conn: &impl ConnectionTrait, local_node: &str) -> Result<()> {
    layout(conn)
        .validate(conn)
        .await
        .map_err(weft_core::service::storage_error)?;
    validate_counters(conn, local_node).await
}

async fn validate_counters(conn: &impl ConnectionTrait, local_node: &str) -> Result<()> {
    let rows = sql!(metadata::Entity::find().limit(2).all(conn)).map_err(|_| schema_error())?;
    let [row] = rows.as_slice() else {
        return Err(schema_error());
    };
    if row.local_node != local_node
        || Some(row.next_sequence) != row.command_count.checked_add(1)
        || row.revision < row.command_count
        || !(0..=MAX_COMMANDS as i64).contains(&row.command_count)
        || !(0..=MAX_PREPARATION_BYTES as i64).contains(&row.preparation_bytes)
        || !(0..=MAX_PENDING_COMMAND_BYTES as i64).contains(&row.payload_bytes)
    {
        return Err(schema_error());
    }
    Ok(())
}

pub(super) fn bump(metadata: &mut metadata::Model) -> Result<i64> {
    weft_storage::ledger::advance(&mut metadata.revision).map_err(ledger_error)
}
