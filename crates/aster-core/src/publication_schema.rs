//! Replicated query declarations owned by selected-source publication.

use weft_core::{
    ConnectError,
    items::{
        ApplyItems, ItemContentKind, ItemMutation, ItemPropertyDefinition, ItemPropertyMutation,
        ItemPropertyValue, ItemRef, ItemSchemaCardinality, ItemSchemaValueType, ItemSpaceKey,
        PROPERTY_SCHEMA_TYPE, SCHEMA_DEFINITION_PROPERTY,
    },
};

/// Declare the two top-level properties used by published-source catalog queries.
///
/// Writers apply this command before publishing projects or documents and check
/// its durable receipt. Resolving an unknown result replays the same command and
/// payload, including on a writer that received the original declaration through
/// synchronization. Read-only replicas consume those definitions without writing.
pub fn source_query_schema_command(space: ItemSpaceKey) -> Result<ApplyItems, ConnectError> {
    let mut mutations = Vec::new();
    for name in ["projectId", "sourceNodeId"] {
        let definition = serde_json::to_value(ItemPropertyDefinition {
            name: name.into(),
            value_type: ItemSchemaValueType::String,
            cardinality: ItemSchemaCardinality::One,
            ref_types: vec![],
            value_index: true,
        })
        .map_err(|_| ConnectError::internal("invalid source query schema"))?;
        let temp_id = format!("source-query-{name}");
        mutations.push(ItemMutation::Create {
            temp_id: temp_id.clone(),
            kind: ItemContentKind::Metadata,
            types: vec![PROPERTY_SCHEMA_TYPE.into()],
            title: name.into(),
            properties: [(SCHEMA_DEFINITION_PROPERTY.into(), definition.clone())].into(),
            file: None,
        });
        mutations.push(ItemMutation::EditProperties {
            item: ItemRef::Temp(temp_id),
            mutations: vec![ItemPropertyMutation::MapSet {
                path: vec![],
                key: SCHEMA_DEFINITION_PROPERTY.into(),
                value: ItemPropertyValue::Atomic(definition),
            }],
        });
    }
    Ok(ApplyItems {
        space,
        command_id: "aster.source-query-schema:1".into(),
        expected_version: None,
        mutations,
    })
}
