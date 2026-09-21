use super::*;
use aster_client::execution::{ReceiptChanges, ReceiptCursor, wire};
use sea_orm::sea_query::{Alias, Condition, Expr, ExprTrait, Order};

impl Repository {
    pub async fn receipt_changes(
        &self,
        after: Option<ReceiptCursor>,
        limit: u32,
    ) -> Result<ReceiptChanges> {
        wire::check_receipt_page(after.as_ref(), limit)?;
        let scope = self.scope.clone();
        self.owner
            .storage(move |store| {
                Box::pin(async move {
                    // Binary comparison is identical to the portable cursor's ordering,
                    // including PostgreSQL databases with a non-C text collation.
                    let binary = if store.connection().get_database_backend()
                        == sea_orm::DbBackend::Postgres
                    {
                        "BYTEA"
                    } else {
                        "BLOB"
                    };
                    let key = Expr::col(row::Column::CommandId).cast_as(Alias::new(binary));
                    let mut query = headers().filter(row::Column::Scope.eq(scope));
                    if let Some(after) = &after {
                        query = query.filter(
                            Condition::any()
                                .add(row::Column::Revision.gt(after.revision as i64))
                                .add(
                                    Condition::all()
                                        .add(row::Column::Revision.eq(after.revision as i64))
                                        .add(
                                            key.clone().gt(Expr::value(after.command_id.clone())
                                                .cast_as(Alias::new(binary))),
                                        ),
                                ),
                        );
                    }
                    let mut rows = query
                        .order_by_asc(row::Column::Revision)
                        .order_by(key, Order::Asc)
                        .limit(u64::from(limit) + 1)
                        .all(store.connection())
                        .await
                        .map_err(db)?;
                    let has_more = rows.len() > limit as usize;
                    rows.truncate(limit as usize);
                    let entries: Vec<_> = rows.iter().map(receipt).collect::<Result<_>>()?;
                    let page = ReceiptChanges {
                        through: entries
                            .last()
                            .map(ReceiptCursor::from_receipt)
                            .or_else(|| after.clone()),
                        entries,
                        has_more,
                    };
                    wire::check_changes(&page, after.as_ref(), limit)?;
                    wire::encode_receipt_changes(page.clone())?;
                    Ok(page)
                })
            })
            .await
    }
}
