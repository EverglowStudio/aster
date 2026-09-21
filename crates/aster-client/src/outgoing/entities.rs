use weft_storage::sea_orm;

macro_rules! entity {
    ($module:ident, $table:literal, {$($fields:tt)*}) => {
        pub(super) mod $module {
            use super::sea_orm;
            use sea_orm::entity::prelude::*;
            #[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, DeriveEntityModel)]
            #[sea_orm(table_name = $table)]
            pub struct Model { $($fields)* }
            #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
            pub enum Relation {}
            impl ActiveModelBehavior for ActiveModel {}
        }
    };
}

entity!(metadata, "aster_outgoing_metadata", {
    #[sea_orm(primary_key, auto_increment = false)] pub id: i32,
    pub version: i32,
    pub local_node: String,
    pub next_sequence: i64,
    pub revision: i64,
    pub command_count: i64,
    pub preparation_bytes: i64,
    pub payload_bytes: i64,
});

// Large preparation text and envelopes have their own table. Header recovery
// never asks SQLite to materialize them, even for the lookahead row.
entity!(record, "aster_outgoing_record", {
    #[sea_orm(primary_key, auto_increment = false)] pub id: String,
    pub workspace: String,
    pub node: String,
    pub command_id: String,
    pub sequence: i64,
    pub revision: i64,
    pub preparation_digest: Option<Vec<u8>>,
    pub digest: Option<Vec<u8>>,
    pub conversation_id: Option<String>,
    pub payload_state: String,
    pub withdrawal_requested: bool,
    pub pending: bool,
    pub delivery: String,
    pub error_code: Option<String>,
    #[sea_orm(column_type = "Text")] pub owner_receipt: Option<String>,
    pub withdrawal_kind: Option<String>,
    #[sea_orm(column_type = "Text")] pub withdrawal_receipt: Option<String>,
    pub relay_sequence: Option<i64>,
    pub relay_revision: Option<i64>,
    pub relay_withdrawn: Option<bool>,
    pub relay_acknowledged_revision: Option<i64>,
});

entity!(content, "aster_outgoing_content", {
    #[sea_orm(primary_key, auto_increment = false)] pub id: String,
    #[sea_orm(column_type = "Text")] pub preparation: Option<String>,
    pub payload: Option<Vec<u8>>,
});
