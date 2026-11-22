//! Replicated query declarations owned by selected-source publication.

use weft_core::{
    ConnectError,
    items::{
        ApplyItems, ItemPropertyDefinition, ItemSchemaCardinality, ItemSchemaValueType,
        ItemSpaceKey, schema::SchemaSet,
    },
};

/// Declare the two top-level properties used by published-source catalog queries.
///
/// Writers apply this command before publishing projects or documents and check
/// its durable receipt. Resolving an unknown result replays the same command and
/// payload, including on a writer that received the original declaration through
/// synchronization. Read-only replicas consume those definitions without writing.
pub fn source_query_schema_command(space: ItemSpaceKey) -> Result<ApplyItems, ConnectError> {
    let mut schema = SchemaSet::new("aster.source-query-schema:1");
    for name in ["projectId", "sourceNodeId"] {
        schema.named_property(
            format!("source-query-{name}"),
            ItemPropertyDefinition {
                name: name.into(),
                value_type: ItemSchemaValueType::String,
                cardinality: ItemSchemaCardinality::One,
                ref_types: Vec::new(),
                value_index: true,
            },
        );
    }
    schema.command(space)
}
