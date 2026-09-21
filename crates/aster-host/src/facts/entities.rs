macro_rules! entity {
    ($module:ident, $table:literal, {$($fields:tt)*}) => {
        pub(super) mod $module {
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
entity!(meta, "aster_execution_facts", {
    #[sea_orm(primary_key, auto_increment = false)] pub id: i32,
    pub version: i32,
    pub workspace: String,
    pub node: String,
    pub incarnation: i64,
    pub generation: String,
    // Random server identity plus a never-reused local counter, not a credential.
    pub lease: String,
    pub source_revision: Option<i64>,
    pub source_command: Option<String>,
    pub revision: i64,
    pub count: i64,
    pub bytes: i64,
});
entity!(fact, "aster_execution_fact", {
    #[sea_orm(primary_key, auto_increment = false)] pub command_id: String,
    pub revision: i64,
    #[sea_orm(column_type = "Text")] pub receipt: String,
    #[sea_orm(column_type = "Text")] pub withdrawal: Option<String>,
    pub too_late: bool,
    pub relay_revision: i64,
    pub withdrawal_revision: i64,
});
