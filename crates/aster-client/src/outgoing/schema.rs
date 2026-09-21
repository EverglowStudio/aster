use super::{Result, capacity, database, entities::*, schema_error, types::*};
use crate::execution::command::{MAX_COMMANDS, MAX_PENDING_COMMAND_BYTES};
use weft_storage::sea_orm::{
    ActiveModelTrait, ConnectionTrait, DbBackend, EntityTrait, QuerySelect, Schema, Set,
    sea_query::{
        Alias, Expr, ExprTrait, Index, IndexCreateStatement, Query, SqliteQueryBuilder,
        TableCreateStatement,
    },
};

fn tables() -> Vec<TableCreateStatement> {
    let builder = Schema::new(DbBackend::Sqlite);
    vec![
        builder.create_table_from_entity(metadata::Entity),
        builder.create_table_from_entity(record::Entity),
        builder.create_table_from_entity(content::Entity),
    ]
}
fn indexes() -> Vec<IndexCreateStatement> {
    let mut indexes: Vec<_> = [
        ("aster_outgoing_command", "command_id"),
        ("aster_outgoing_page", "sequence"),
    ]
    .into_iter()
    .map(|(name, column)| {
        Index::create()
            .name(name)
            .table(Alias::new("aster_outgoing_record"))
            .col(Alias::new("workspace"))
            .col(Alias::new(column))
            .unique()
            .to_owned()
    })
    .collect();
    indexes.push(
        Index::create()
            .name("aster_outgoing_pending")
            .table(Alias::new("aster_outgoing_record"))
            .col(Alias::new("workspace"))
            .col(Alias::new("pending"))
            .col(Alias::new("sequence"))
            .to_owned(),
    );
    indexes
}

async fn objects(conn: &impl ConnectionTrait) -> Result<Vec<String>> {
    if conn.get_database_backend() != DbBackend::Sqlite {
        return Err(schema_error());
    }
    let query = Query::select()
        .column(Alias::new("sql"))
        .from(Alias::new("sqlite_schema"))
        .and_where(Expr::col(Alias::new("name")).like("aster_outgoing_%"))
        .limit(7)
        .to_owned();
    sql!(conn.query_all(&query))
        .map_err(|_| schema_error())?
        .into_iter()
        .map(|row| row.try_get("", "sql").map_err(|_| schema_error()))
        .collect()
}

pub(super) async fn initialize(conn: &impl ConnectionTrait, local_node: String) -> Result<()> {
    if !objects(conn).await?.is_empty() {
        validate(conn, &local_node).await?;
        return Ok(());
    }
    for table in tables() {
        sql!(conn.execute(&table)).map_err(database)?;
    }
    for index in indexes() {
        sql!(conn.execute(&index)).map_err(database)?;
    }
    sql!(
        metadata::ActiveModel {
            id: Set(1),
            version: Set(1),
            local_node: Set(local_node),
            next_sequence: Set(1),
            revision: Set(0),
            command_count: Set(0),
            preparation_bytes: Set(0),
            payload_bytes: Set(0),
        }
        .insert(conn)
    )
    .map_err(database)?;
    Ok(())
}

pub(super) async fn validate(conn: &impl ConnectionTrait, local_node: &str) -> Result<()> {
    let mut actual = objects(conn).await?;
    let mut expected: Vec<_> = tables()
        .into_iter()
        .map(|table| table.to_string(SqliteQueryBuilder))
        .chain(
            indexes()
                .into_iter()
                .map(|index| index.to_string(SqliteQueryBuilder)),
        )
        .collect();
    actual.sort();
    expected.sort();
    if actual != expected {
        return Err(schema_error());
    }
    let rows = sql!(metadata::Entity::find().limit(2).all(conn)).map_err(|_| schema_error())?;
    let [row] = rows.as_slice() else {
        return Err(schema_error());
    };
    if row.id != 1
        || row.version != 1
        || row.local_node != local_node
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
    metadata.revision = metadata.revision.checked_add(1).ok_or_else(capacity)?;
    Ok(metadata.revision)
}
