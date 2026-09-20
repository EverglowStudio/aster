use super::{DocumentCatalog, link_path, project_from_item, source_from_item};
use crate::{Page, Result, SourceStatus, types::page_limit};
use serde::{Deserialize, Serialize};
use weft_core::{
    ConnectError,
    items::{GetItem, ItemBodyKey, ItemSpaceKey, ItemSpaceState, ListItems},
};

// This bounds one continuation, not the number of project/source entries. It
// covers escaped scope/path fields and both opaque Weft keyset cursors (2/4 KiB).
const MAX_LINK_CURSOR_BYTES: usize = 24 * 1024;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct LinkCursor {
    space: ItemSpaceKey,
    item_id: String,
    target: String,
    epoch: String,
    change_head: u64,
    // Resume before the current parent until its children have been exhausted.
    // Re-reading one parent validates membership without retaining a parent page.
    parents_after: String,
    children_after: String,
}

impl DocumentCatalog {
    /// Resolve one bounded step of a relative link search. Each call reads at
    /// most one parent row, one child page (1..128), and `limit + 5` platform
    /// queries in total. It never walks the remaining graph inside this future.
    ///
    /// A match returns one key and no continuation. An empty page with a cursor
    /// must be resumed; only an empty page without a cursor means no match.
    /// Cursors are opaque and scoped to the workspace, source, normalized link,
    /// database epoch and organization change position. An organization change
    /// returns Aborted: discard the cursor and restart, as for catalog watches.
    /// No local path is opened, no URL is fetched, and no total-item quota applies.
    pub async fn resolve_document_link(
        &self,
        item_id: String,
        relative_href: String,
        after: String,
        limit: u32,
    ) -> Result<Page<ItemBodyKey>> {
        page_limit(limit)?;
        let saved = LinkCursor::decode(&after)?;
        if let Some(cursor) = &saved
            && (cursor.space != self.space || cursor.item_id != item_id)
        {
            return Err(invalid_cursor());
        }
        let snapshot = self
            .client
            .item_snapshot(GetItem {
                space: self.space(),
                item_id: item_id.clone(),
            })
            .await?;
        if let Some(cursor) = &saved {
            cursor.check_state(&snapshot.state)?;
        }
        let Some(source) = source_from_item(&snapshot.item)? else {
            return Ok(empty());
        };
        if source.status == SourceStatus::Deselected {
            return Ok(empty());
        }
        let target = link_path(&source.relative_path, &relative_href)?;
        if let Some(cursor) = &saved
            && target.as_ref() != Some(&cursor.target)
        {
            return Err(invalid_cursor());
        }
        let Some(target) = target else {
            return Ok(empty());
        };
        let cursor = saved.unwrap_or_else(|| LinkCursor {
            space: self.space(),
            item_id,
            target,
            epoch: snapshot.state.epoch,
            change_head: snapshot.state.change_head,
            parents_after: String::new(),
            children_after: String::new(),
        });
        let parents = self
            .client
            .item_parents(ListItems {
                space: self.space(),
                item_id: Some(cursor.item_id.clone()),
                after: cursor.parents_after.clone(),
                limit: 1,
            })
            .await?;
        if parents.entries.len() > 1
            || (parents.has_more
                && (parents.entries.is_empty()
                    || parents.through.is_empty()
                    || parents.through == cursor.parents_after))
        {
            return Err(invalid_page());
        }
        let mut result = empty();
        let mut children_after = None;
        if let Some(parent) = parents.entries.into_iter().next()
            && let Some(project) = project_from_item(&self.item(parent.item.id).await?)?
            && project.project_id == source.project_id
            && project.execution_node_id == source.source_node_id
        {
            let page = self
                .source_page(&project, cursor.children_after.clone(), limit)
                .await?;
            if let Some(found) = page
                .entries
                .into_iter()
                .find(|s| s.relative_path == cursor.target && s.status != SourceStatus::Deselected)
            {
                result.entries.push(ItemBodyKey {
                    space: self.space(),
                    item_id: found.item_id,
                });
            } else {
                children_after = page.next_cursor;
                if let Some(next) = &children_after
                    && (next.is_empty() || next == &cursor.children_after)
                {
                    return Err(invalid_page());
                }
            }
        }
        // The parent's membership and child order must come from one unchanged
        // organization view. A concurrent rename/reorder is an explicit restart,
        // never a false negative or a cursor into a different database.
        cursor.check_state(&self.client.item_state(self.space()).await?)?;
        if result.entries.is_empty() {
            if let Some(next) = children_after {
                result.next_cursor = Some(
                    LinkCursor {
                        children_after: next,
                        ..cursor
                    }
                    .encode()?,
                );
            } else if parents.has_more {
                result.next_cursor = Some(
                    LinkCursor {
                        parents_after: parents.through,
                        children_after: String::new(),
                        ..cursor
                    }
                    .encode()?,
                );
            }
        }
        Ok(result)
    }
}

impl LinkCursor {
    fn decode(after: &str) -> Result<Option<Self>> {
        if after.is_empty() {
            return Ok(None);
        }
        if after.len() > MAX_LINK_CURSOR_BYTES {
            return Err(invalid_cursor());
        }
        serde_json::from_str(after)
            .map(Some)
            .map_err(|_| invalid_cursor())
    }

    fn encode(&self) -> Result<String> {
        let value = serde_json::to_string(self).map_err(|_| invalid_cursor())?;
        if value.len() > MAX_LINK_CURSOR_BYTES {
            return Err(invalid_cursor());
        }
        Ok(value)
    }

    fn check_state(&self, state: &ItemSpaceState) -> Result<()> {
        if self.epoch != state.epoch || self.change_head != state.change_head {
            return Err(ConnectError::aborted(
                "document catalog changed; restart link pagination",
            ));
        }
        Ok(())
    }
}

fn empty() -> Page<ItemBodyKey> {
    Page {
        entries: Vec::new(),
        next_cursor: None,
    }
}

fn invalid_cursor() -> ConnectError {
    ConnectError::invalid_argument("invalid document link cursor")
}

fn invalid_page() -> ConnectError {
    ConnectError::failed_precondition("document link page did not advance")
}
