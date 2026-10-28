use crate::{Page, ProjectRef, Result, SourceDTO, types::*};
use futures::stream::BoxStream;
use weft_core::{
    ConnectError,
    client::Client,
    items::{
        DIRECTORY_RELATION, DIRECTORY_TYPE, GetItem, Item, ItemContentKind, ItemFilter,
        ItemPropertyFilter, ItemPropertyOperator, ItemQuery, ItemQueryOrder, ItemQueryScope,
        ItemScalar, ItemSpaceKey, ItemSpaceState, QueryItems,
    },
};

mod links;

/// Borrows a Client lifetime; closing the owning daemon/mobile library ends its watches.
#[derive(Clone)]
pub struct DocumentCatalog {
    client: Client,
    space: ItemSpaceKey,
}

impl DocumentCatalog {
    pub fn new(client: Client, workspace: String) -> Result<Self> {
        component(&workspace)?;
        Ok(Self {
            client,
            space: ItemSpaceKey {
                app_id: "aster".into(),
                workspace_id: workspace,
            },
        })
    }

    pub fn platform_client(&self) -> Client {
        self.client.clone()
    }
    pub fn space(&self) -> ItemSpaceKey {
        self.space.clone()
    }
    pub fn watch(&self) -> BoxStream<'static, Result<ItemSpaceState>> {
        self.client.item_watch(self.space())
    }

    pub async fn projects(&self, after: String, limit: u32) -> Result<Page<ProjectRef>> {
        page_limit(limit)?;
        let page = self
            .client
            .item_query(QueryItems {
                space: self.space(),
                query: ItemQuery {
                    scope: ItemQueryScope::Roots {
                        relation: DIRECTORY_RELATION.into(),
                    },
                    filter: ItemFilter {
                        types: vec![DIRECTORY_TYPE.into(), "aster:project".into()],
                        properties: vec![],
                    },
                    edge_filter: ItemFilter::default(),
                    relations: vec![],
                    order: ItemQueryOrder::ScopeDefault,
                },
                after,
                limit,
            })
            .await?;
        let mut entries = Vec::new();
        for entry in page.entries {
            if let Some(project) = project_from_item(&self.item(entry.item.id).await?)? {
                entries.push(project);
            }
        }
        Ok(Page {
            entries,
            next_cursor: page.has_more.then_some(page.through),
        })
    }

    pub async fn sources(
        &self,
        project_item_id: String,
        after: String,
        limit: u32,
    ) -> Result<Page<SourceDTO>> {
        page_limit(limit)?;
        let project = project_from_item(&self.item(project_item_id).await?)?
            .ok_or_else(|| ConnectError::not_found("project is unavailable"))?;
        self.source_page(&project, after, limit).await
    }

    async fn source_page(
        &self,
        project: &ProjectRef,
        after: String,
        limit: u32,
    ) -> Result<Page<SourceDTO>> {
        let page = self
            .client
            .item_query(QueryItems {
                space: self.space(),
                query: ItemQuery {
                    scope: ItemQueryScope::Children {
                        parent: project.item_id.clone(),
                        relation: DIRECTORY_RELATION.into(),
                    },
                    filter: ItemFilter {
                        types: vec!["aster:published_document".into()],
                        properties: vec![
                            equal_property("projectId", &project.project_id),
                            equal_property("sourceNodeId", &project.execution_node_id),
                        ],
                    },
                    edge_filter: ItemFilter::default(),
                    relations: vec![],
                    order: ItemQueryOrder::ScopeDefault,
                },
                after,
                limit,
            })
            .await?;
        let mut entries = Vec::new();
        for entry in page.entries {
            if let Some(source) = source_from_item(&self.item(entry.item.id).await?)?
                && source.project_id == project.project_id
                && source.source_node_id == project.execution_node_id
            {
                entries.push(source);
            }
        }
        Ok(Page {
            entries,
            next_cursor: page.has_more.then_some(page.through),
        })
    }

    async fn item(&self, item_id: String) -> Result<Item> {
        self.client
            .item_get(GetItem {
                space: self.space(),
                item_id,
            })
            .await
    }
}

fn metadata() -> ConnectError {
    ConnectError::failed_precondition("invalid published document metadata")
}
fn equal_property(key: &str, value: &str) -> ItemPropertyFilter {
    ItemPropertyFilter {
        path: vec![key.into()],
        operator: ItemPropertyOperator::Eq,
        value: ItemScalar::String(value.into()),
    }
}
fn field(item: &Item, key: &str) -> Result<String> {
    let value = item
        .properties
        .get(key)
        .and_then(|v| v.as_str())
        .ok_or_else(metadata)?;
    component(value).map_err(|_| metadata())?;
    Ok(value.to_owned())
}

pub fn project_from_item(item: &Item) -> Result<Option<ProjectRef>> {
    if !item.summary.alive
        || item.summary.kind != ItemContentKind::Metadata
        || !item
            .summary
            .types
            .iter()
            .any(|value| value == DIRECTORY_TYPE)
        || !item
            .summary
            .types
            .iter()
            .any(|value| value == "aster:project")
    {
        return Ok(None);
    }
    Ok(Some(ProjectRef {
        project_id: field(item, "projectId")?,
        execution_node_id: field(item, "executionNodeId")?,
        title: item.summary.title.clone(),
        item_id: item.summary.id.clone(),
    }))
}

pub fn source_from_item(item: &Item) -> Result<Option<SourceDTO>> {
    if !item.summary.alive
        || item.summary.kind != ItemContentKind::Text
        || !item
            .summary
            .types
            .iter()
            .any(|value| value == "aster:published_document")
    {
        return Ok(None);
    }
    // Publication first creates an identity, then commits body and metadata.
    // Incomplete metadata is not an empty/ready document; a later watch refreshes it.
    let (Some(path), Some(status)) = (
        item.properties.get("sourcePath"),
        item.properties.get("sourceStatus"),
    ) else {
        return Ok(None);
    };
    let path = path.as_str().ok_or_else(metadata)?;
    relative(path)?;
    Ok(Some(SourceDTO {
        source_id: field(item, "sourceId")?,
        project_id: field(item, "projectId")?,
        source_node_id: field(item, "sourceNodeId")?,
        item_id: item.summary.id.clone(),
        title: item.summary.title.clone(),
        relative_path: path.into(),
        status: serde_json::from_value(status.clone()).map_err(|_| metadata())?,
    }))
}

fn link_path(from: &str, href: &str) -> Result<Option<String>> {
    if href.len() > 4096 {
        return Err(ConnectError::invalid_argument("document link is too long"));
    }
    let href = href.split(['#', '?']).next().unwrap_or_default();
    let decoded = percent_encoding::percent_decode_str(href)
        .decode_utf8()
        .map_err(|_| ConnectError::invalid_argument("invalid document link encoding"))?;
    if decoded.is_empty()
        || decoded.starts_with('/')
        || decoded.contains([':', '\\'])
        || decoded.chars().any(char::is_control)
    {
        return Ok(None);
    }
    let mut components: Vec<_> = from.split('/').collect();
    components.pop();
    for part in decoded.split('/') {
        match part {
            "" | "." => {}
            ".." if components.pop().is_none() => return Ok(None),
            ".." => {}
            value => components.push(value),
        }
    }
    let value = components.join("/");
    if value.is_empty() {
        return Ok(None);
    }
    relative(&value)?;
    Ok(Some(value))
}
