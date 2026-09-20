macro_rules! entity {
    ($module:ident, $table:literal, {$($fields:tt)*}) => {
        pub(crate) mod $module {
            use sea_orm::entity::prelude::*;
            #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
            #[sea_orm(table_name = $table)]
            pub struct Model { $($fields)* }
            #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
            pub enum Relation {}
            impl ActiveModelBehavior for ActiveModel {}
        }
    };
}
entity!(schema, "aster_execution_schema", {
    #[sea_orm(primary_key, auto_increment = false)] pub id: i32,
    pub version: i32,
});
entity!(scope, "aster_execution_scope", {
    #[sea_orm(primary_key, auto_increment = false)] pub id: String,
    pub next_sequence: i64,
    pub revision: i64,
    pub command_count: i64,
    pub pending_bytes: i64,
    pub event_bytes: i64,
    pub event_count: i64,
});
entity!(command, "aster_execution_command", {
    #[sea_orm(primary_key, auto_increment = false)] pub id: String,
    pub scope: String,
    pub command_id: String,
    pub digest: Vec<u8>,
    pub conversation_id: Option<String>,
    pub sequence: i64,
    pub revision: i64,
    pub status: String,
    pub failure: Option<String>,
    #[sea_orm(column_type = "Text")] pub payload: Option<String>,
    pub input_item_id: Option<String>,
    pub thread_id: Option<String>,
    pub turn_id: Option<String>,
    pub generation: Option<String>,
    pub publication_pending: bool,
});
entity!(session, "aster_execution_session", {
    #[sea_orm(primary_key, auto_increment = false)] pub id: String,
    pub scope: String,
    pub conversation_id: String,
    pub thread_id: Option<String>,
    pub generation: Option<String>,
    pub active_command: Option<String>,
    pub turn_id: Option<String>,
    pub input_item_id: Option<String>,
    pub assistant_item_id: Option<String>,
    pub next_source_sequence: i64,
});
entity!(outbox, "aster_execution_outbox", {
    #[sea_orm(primary_key, auto_increment = false)] pub id: String,
    pub scope: String,
    pub conversation_id: String,
    pub command_key: String,
    pub item_id: String,
    pub sequence: i64,
    #[sea_orm(column_type = "Text")] pub event: String,
    pub terminal_status: Option<String>,
});
entity!(request, "aster_execution_request", {
    #[sea_orm(primary_key, auto_increment = false)] pub id: String,
    pub scope: String,
    pub conversation_id: String,
    pub token: String,
    pub kind: String,
    pub status: String,
});
