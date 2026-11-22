use std::{collections::BTreeMap, sync::Arc};

use serde::{Deserialize, Serialize};
use weft_core::{
    client::Client,
    items::{
        ApplyItems, GetItem, Item, ItemBodyKey, ItemBodyMutation, ItemBodySnapshot,
        ItemContentKind, ItemFilter, ItemMutation, ItemOrderTarget, ItemPredicate,
        ItemPropertyMutation, ItemPropertyValue, ItemQuery, ItemQueryScope, ItemRef, ItemSpaceKey,
        MutateItemBody, QueryItems,
    },
    service::Owner,
};

use super::{schema::*, *};

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ConversationMetadata {
    schema_version: u32,
    project_id: String,
    execution_node_id: String,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct TurnMetadata {
    schema_version: u32,
    conversation_id: String,
    role: TurnRole,
    execution_node_id: String,
    cause_item_id: Option<String>,
    source: Option<SourceTurn>,
    input_digest: Option<String>,
}

/// A borrowed Client facade. It owns no storage, worker, cache, or shutdown.
/// Only `for_owner` enables assistant writes, using the actual Weft node identity.
#[derive(Clone)]
pub struct Conversations {
    client: Client,
    space: ItemSpaceKey,
    writer_node_id: Option<String>,
}

impl Conversations {
    pub fn new(client: Client, workspace_id: String) -> ConversationResult<Self> {
        id(&workspace_id)?;
        Ok(Self {
            client,
            space: ItemSpaceKey {
                app_id: "aster".into(),
                workspace_id,
            },
            writer_node_id: None,
        })
    }

    pub fn for_owner(owner: Arc<Owner>, workspace_id: String) -> ConversationResult<Self> {
        let writer_node_id = owner.identity().to_owned();
        let mut result = Self::new(Client::direct(owner), workspace_id)?;
        result.writer_node_id = Some(writer_node_id);
        Ok(result)
    }

    pub fn space(&self) -> &ItemSpaceKey {
        &self.space
    }

    /// A writer installs the graph declarations before its first mutation.
    /// Readers acquire them with the author's replicated organization.
    pub async fn install_schema(&self) -> ConversationResult<()> {
        let result = self
            .client
            .item_apply(graph_schema().command(self.space.clone())?)
            .await?;
        acknowledged(&result.receipt)
    }

    pub async fn create_conversation(
        &self,
        command_id: &str,
        title: String,
        project_id: String,
        execution_node_id: String,
    ) -> ConversationResult<CreatedConversation> {
        id(command_id)?;
        id(&project_id)?;
        id(&execution_node_id)?;
        // The execution node authors these workspace declarations. An offline
        // input writer must not mint a competing batch under their fixed ID.
        if self.writer_node_id.as_deref() == Some(execution_node_id.as_str()) {
            self.install_schema().await?;
        }
        let metadata = ConversationMetadata {
            schema_version: CONVERSATION_SCHEMA_VERSION,
            project_id,
            execution_node_id,
        };
        let result = self
            .client
            .item_apply(ApplyItems {
                space: self.space.clone(),
                command_id: command("conversation", command_id)?,
                expected_version: None,
                mutations: vec![
                    ItemMutation::Create {
                        temp_id: "conversation".into(),
                        kind: ItemContentKind::Metadata,
                        types: vec![CONVERSATION_TYPE.into()],
                        title,
                        properties: BTreeMap::new(),
                        file: None,
                    },
                    immutable_metadata("conversation", &metadata)?,
                ],
            })
            .await?;
        acknowledged(&result.receipt)?;
        let item_id = result
            .created_items
            .get("conversation")
            .ok_or(ConversationError::Unacknowledged)?;
        Ok(CreatedConversation {
            conversation: self.conversation(item_id).await?,
            receipt: result.receipt,
        })
    }

    pub async fn conversation(&self, item_id: &str) -> ConversationResult<Conversation> {
        let item = self.item(item_id).await?;
        self.decode_conversation(item)
    }

    /// One live page of conversation identities. The database filters business
    /// types before pagination, independently of directory or other relations.
    pub async fn conversations(
        &self,
        after: String,
        limit: u32,
    ) -> ConversationResult<Page<Conversation>> {
        page_limit(limit)?;
        let page = self
            .client
            .item_query(QueryItems {
                space: self.space.clone(),
                query: typed_query(ItemQueryScope::All, CONVERSATION_TYPE),
                after,
                limit,
            })
            .await?;
        let mut entries = Vec::new();
        for entry in page.entries {
            let item = self.item(&entry.item.id).await?;
            entries.push(self.decode_conversation(item)?);
        }
        Ok(Page {
            entries,
            through: page.through,
            has_more: page.has_more,
        })
    }

    pub async fn turn(&self, item_id: &str) -> ConversationResult<TurnRecord> {
        let item = self.item(item_id).await?;
        let record = self.decode_turn(item)?;
        self.validate_membership(&record).await?;
        let cause = self.single_parent(item_id, CAUSES_RELATION).await?;
        if cause != record.cause_item_id {
            return Err(ConversationError::Conflict);
        }
        if let Some(cause) = cause {
            if cause == item_id {
                return Err(ConversationError::Conflict);
            }
            // Validate this endpoint and its membership without recursively
            // walking causal history or loading any structured body.
            let previous = self.decode_turn(self.item(&cause).await?)?;
            self.validate_membership(&previous).await?;
            if previous.conversation_id != record.conversation_id
                || previous.execution_node_id != record.execution_node_id
                || (record.role == TurnRole::Assistant && previous.role != TurnRole::User)
            {
                return Err(ConversationError::Conflict);
            }
        }
        Ok(record)
    }

    fn decode_turn(&self, item: Item) -> ConversationResult<TurnRecord> {
        let item_id = &item.summary.id;
        if item.summary.kind != ItemContentKind::Structured
            || !item.summary.alive
            || item.body_ref.as_deref() != Some(item_id)
        {
            return Err(ConversationError::Schema);
        }
        let metadata: TurnMetadata = metadata(&item, TURN_TYPE)?;
        if metadata.schema_version != CONVERSATION_SCHEMA_VERSION {
            return Err(ConversationError::Schema);
        }
        id(&metadata.conversation_id).map_err(stored_validation)?;
        id(&metadata.execution_node_id).map_err(stored_validation)?;
        if let Some(cause) = &metadata.cause_item_id {
            id(cause).map_err(stored_validation)?;
        }
        match (metadata.role, &metadata.source) {
            (TurnRole::User, None) if metadata.input_digest.as_deref().is_some_and(is_digest) => {}
            (TurnRole::Assistant, Some(source)) if metadata.cause_item_id.is_some() => {
                if metadata.input_digest.is_some() {
                    return Err(ConversationError::Schema);
                }
                id(&source.thread_id).map_err(stored_validation)?;
                id(&source.turn_id).map_err(stored_validation)?;
            }
            _ => return Err(ConversationError::Schema),
        }
        Ok(TurnRecord {
            key: ItemBodyKey {
                space: self.space.clone(),
                item_id: item_id.clone(),
            },
            conversation_id: metadata.conversation_id,
            role: metadata.role,
            execution_node_id: metadata.execution_node_id,
            cause_item_id: metadata.cause_item_id,
            source: metadata.source,
            input_digest: metadata.input_digest,
        })
    }

    /// Read only a bounded organization page and its small immutable metadata.
    /// No body snapshot, checkpoint, or history is loaded by this operation.
    pub async fn turns(
        &self,
        conversation_id: &str,
        after: String,
        limit: u32,
    ) -> ConversationResult<Page<TurnSummary>> {
        page_limit(limit)?;
        self.conversation(conversation_id).await?;
        let page = self
            .client
            .item_query(QueryItems {
                space: self.space.clone(),
                query: typed_query(
                    ItemQueryScope::Children {
                        parent: conversation_id.into(),
                        relation: CONTAINS_RELATION.into(),
                    },
                    TURN_TYPE,
                ),
                after,
                limit,
            })
            .await?;
        let mut entries = Vec::new();
        for entry in page.entries {
            let edge = entry.edge.ok_or(ConversationError::Schema)?;
            let record = self.turn(&entry.item.id).await?;
            if record.conversation_id != conversation_id {
                return Err(ConversationError::Conflict);
            }
            entries.push(TurnSummary {
                record,
                edge_id: edge.id,
                position: edge.position,
            });
        }
        Ok(Page {
            entries,
            through: page.through,
            has_more: page.has_more,
        })
    }

    /// Submit immutable user input. A repeated command with different text fails.
    /// Organization creation and body initialization are separate acknowledged
    /// operations: callers persist the intent and retry it after a partial failure.
    pub async fn submit_input(
        &self,
        command_id: &str,
        conversation_id: &str,
        cause_item_id: Option<String>,
        text: String,
    ) -> ConversationResult<SubmittedInput> {
        let text_digest = blake3::hash(text.as_bytes()).to_hex().to_string();
        let entry = Entry {
            entry_id: "input".into(),
            source_item_id: None,
            role: EntryRole::User,
            tool_call_id: None,
            status: TurnStatus::Completed,
            blocks: vec![Block {
                block_id: "text".into(),
                content: BlockContent::Text { text },
            }],
        };
        validate_entry(&entry, TurnRole::User)?;
        let conversation = self.conversation(conversation_id).await?;
        let record = self
            .create_turn(
                command_id,
                &conversation,
                TurnRole::User,
                cause_item_id,
                None,
                Some(text_digest.clone()),
            )
            .await?;
        let turn = self
            .initialize(&record, vec![entry], TurnStatus::Completed)
            .await?;
        Ok(SubmittedInput { turn, text_digest })
    }

    /// Associate one external Codex turn with one assistant Message Item.
    /// The acknowledged input record must exist first, fixing causal display order.
    pub async fn begin_assistant(
        &self,
        conversation_id: &str,
        input_item_id: String,
        source: SourceTurn,
    ) -> ConversationResult<PublishedTurn> {
        id(&source.thread_id)?;
        id(&source.turn_id)?;
        let conversation = self.conversation(conversation_id).await?;
        self.check_writer(&conversation.execution_node_id)?;
        let input = self.read_turn(&input_item_id).await?;
        if input.record.conversation_id != conversation_id || input.record.role != TurnRole::User {
            return Err(ConversationError::Invalid("causal input"));
        }
        match input.content {
            TurnContent::Ready(body) if body.status == TurnStatus::Completed => {}
            TurnContent::Unavailable(availability) => {
                return Err(ConversationError::NotReady(availability));
            }
            TurnContent::Preparing => return Err(ConversationError::Preparing),
            _ => return Err(ConversationError::Invalid("uncommitted input")),
        }
        // A replay or a second transport cannot create another Item for the same
        // external turn. A different causal input for that identity conflicts.
        let source_command = format!("assistant.{}", digest(&(conversation_id, &source))?);
        let record = self
            .create_turn(
                &source_command,
                &conversation,
                TurnRole::Assistant,
                Some(input_item_id),
                Some(source),
                None,
            )
            .await?;
        self.initialize(&record, vec![], TurnStatus::Running).await
    }

    /// Publish a previously durable batch, continuing bounded commands until its
    /// final receipt. If interrupted or a write outcome is unknown, replay the
    /// same SourceEvents; the persisted cursor makes each acknowledged step safe.
    /// Call prepare_events directly when the owner needs one command per wakeup.
    pub async fn publish_events(
        &self,
        item_id: &str,
        events: &[SourceEvent],
    ) -> ConversationResult<PublishedTurn> {
        let record = self.turn(item_id).await?;
        self.check_writer(&record.execution_node_id)?;
        let mut snapshot = self.client.item_body_get(record.key.clone()).await?;
        loop {
            let plan = prepare_events(&record, &snapshot, &record.execution_node_id, events)?;
            let Some(request) = plan.request else {
                return Ok(PublishedTurn {
                    snapshot: snapshot_view(record, snapshot)?,
                    publication: Publication::AlreadyApplied,
                });
            };
            let result = self.client.item_body_mutate(request).await?;
            acknowledged(&result.receipt)?;
            if !plan.has_more {
                return Ok(PublishedTurn {
                    snapshot: snapshot_view(record, result.snapshot)?,
                    publication: Publication::Applied(result.receipt),
                });
            }
            snapshot = result.snapshot;
        }
    }

    pub async fn read_turn(&self, item_id: &str) -> ConversationResult<TurnSnapshot> {
        let record = self.turn(item_id).await?;
        let snapshot = self.client.item_body_get(record.key.clone()).await?;
        snapshot_view(record, snapshot)
    }

    /// Materializes at most one bounded turn body; pages never load sibling turns.
    /// Cursors are tied to its exact version, so streaming changes invalidate them.
    pub async fn entries(
        &self,
        item_id: &str,
        after: Option<EntryCursor>,
        limit: u32,
    ) -> ConversationResult<EntryPage> {
        page_limit(limit)?;
        let snapshot = self.read_turn(item_id).await?;
        let start = if let Some(cursor) = after {
            if cursor.key != snapshot.record.key || cursor.version != snapshot.state.applied_version
            {
                return Err(ConversationError::StaleCursor);
            }
            cursor.next_index as usize
        } else {
            0
        };
        let mut page = EntryPage {
            record: snapshot.record,
            state: snapshot.state,
            status: None,
            error: None,
            preparing: false,
            entries: vec![],
            next: None,
        };
        match snapshot.content {
            TurnContent::Unavailable(_) => {
                if start != 0 {
                    return Err(ConversationError::StaleCursor);
                }
            }
            TurnContent::Preparing => {
                if start != 0 {
                    return Err(ConversationError::StaleCursor);
                }
                page.preparing = true;
            }
            TurnContent::Ready(body) => {
                if start > body.entries.len() {
                    return Err(ConversationError::StaleCursor);
                }
                let end = (start + limit as usize).min(body.entries.len());
                if end < body.entries.len() {
                    page.next = Some(EntryCursor {
                        key: page.record.key.clone(),
                        version: page.state.applied_version.clone(),
                        next_index: end as u32,
                    });
                }
                page.entries = body
                    .entries
                    .into_iter()
                    .skip(start)
                    .take(limit as usize)
                    .collect();
                page.status = Some(body.status);
                page.error = body.error;
            }
        }
        Ok(page)
    }

    async fn item(&self, item_id: &str) -> ConversationResult<Item> {
        Ok(self
            .client
            .item_get(GetItem {
                space: self.space.clone(),
                item_id: item_id.into(),
            })
            .await?)
    }

    async fn validate_membership(&self, record: &TurnRecord) -> ConversationResult<()> {
        let parent = self
            .single_parent(&record.key.item_id, CONTAINS_RELATION)
            .await?;
        if parent.as_deref() != Some(record.conversation_id.as_str()) {
            return Err(ConversationError::Conflict);
        }
        let conversation = self.conversation(&record.conversation_id).await?;
        if conversation.execution_node_id != record.execution_node_id {
            return Err(ConversationError::Conflict);
        }
        Ok(())
    }

    /// The graph is authoritative. Do not type-filter parents: an invalid or
    /// second endpoint must conflict instead of disappearing from validation.
    async fn single_parent(
        &self,
        item_id: &str,
        relation: &str,
    ) -> ConversationResult<Option<String>> {
        let page = self
            .client
            .item_query(QueryItems {
                space: self.space.clone(),
                query: ItemQuery {
                    scope: ItemQueryScope::Parents {
                        child: item_id.into(),
                        relation: relation.into(),
                    },
                    predicate: ItemPredicate::default(),
                    order: vec![],
                },
                after: String::new(),
                limit: 2,
            })
            .await?;
        if page.has_more || page.entries.len() > 1 {
            return Err(ConversationError::Conflict);
        }
        Ok(page.entries.into_iter().next().map(|entry| entry.item.id))
    }

    fn decode_conversation(&self, item: Item) -> ConversationResult<Conversation> {
        if item.summary.kind != ItemContentKind::Metadata
            || !item.summary.alive
            || item.body_ref.is_some()
        {
            return Err(ConversationError::Schema);
        }
        let metadata: ConversationMetadata = metadata(&item, CONVERSATION_TYPE)?;
        if metadata.schema_version != CONVERSATION_SCHEMA_VERSION {
            return Err(ConversationError::Schema);
        }
        id(&metadata.project_id).map_err(stored_validation)?;
        id(&metadata.execution_node_id).map_err(stored_validation)?;
        Ok(Conversation {
            space: self.space.clone(),
            item_id: item.summary.id,
            title: item.summary.title,
            project_id: metadata.project_id,
            execution_node_id: metadata.execution_node_id,
        })
    }

    fn check_writer(&self, execution_node_id: &str) -> ConversationResult<()> {
        if self.writer_node_id.as_deref() == Some(execution_node_id) {
            Ok(())
        } else {
            Err(ConversationError::WrongWriter)
        }
    }

    async fn create_turn(
        &self,
        command_id: &str,
        conversation: &Conversation,
        role: TurnRole,
        cause_item_id: Option<String>,
        source: Option<SourceTurn>,
        input_digest: Option<String>,
    ) -> ConversationResult<TurnRecord> {
        id(command_id)?;
        if let Some(cause) = &cause_item_id {
            let previous = self.turn(cause).await?;
            if previous.conversation_id != conversation.item_id {
                return Err(ConversationError::Invalid("cross-conversation cause"));
            }
        }
        let metadata = TurnMetadata {
            schema_version: CONVERSATION_SCHEMA_VERSION,
            conversation_id: conversation.item_id.clone(),
            role,
            execution_node_id: conversation.execution_node_id.clone(),
            cause_item_id,
            source,
            input_digest,
        };
        let title = match role {
            TurnRole::User => "User",
            TurnRole::Assistant => "Assistant",
        };
        let mut mutations = vec![
            ItemMutation::Create {
                temp_id: "turn".into(),
                kind: ItemContentKind::Structured,
                types: vec![TURN_TYPE.into()],
                title: title.into(),
                properties: BTreeMap::new(),
                file: None,
            },
            immutable_metadata("turn", &metadata)?,
            ItemMutation::Link {
                temp_id: "membership".into(),
                parent: ItemRef::Id(conversation.item_id.clone()),
                child: ItemRef::Temp("turn".into()),
                relation: CONTAINS_RELATION.into(),
                types: vec![],
                name: title.into(),
                properties: BTreeMap::new(),
                order: ItemOrderTarget::End,
            },
        ];
        if let Some(cause) = &metadata.cause_item_id {
            mutations.push(ItemMutation::Link {
                temp_id: "causal".into(),
                parent: ItemRef::Id(cause.clone()),
                child: ItemRef::Temp("turn".into()),
                relation: CAUSES_RELATION.into(),
                types: vec![],
                name: title.into(),
                properties: BTreeMap::new(),
                order: ItemOrderTarget::End,
            });
        }
        let result = self
            .client
            .item_apply(ApplyItems {
                space: self.space.clone(),
                command_id: command("turn", command_id)?,
                expected_version: None,
                mutations,
            })
            .await?;
        acknowledged(&result.receipt)?;
        self.turn(
            result
                .created_items
                .get("turn")
                .ok_or(ConversationError::Unacknowledged)?,
        )
        .await
    }

    async fn initialize(
        &self,
        record: &TurnRecord,
        entries: Vec<Entry>,
        status: TurnStatus,
    ) -> ConversationResult<PublishedTurn> {
        let initial_digest = digest(&(record, &entries, status))?;
        let snapshot = self.client.item_body_get(record.key.clone()).await?;
        if let Some(previous) = decode_body(record, &snapshot)? {
            if previous.initial_digest != initial_digest {
                return Err(ConversationError::Conflict);
            }
            return Ok(PublishedTurn {
                snapshot: snapshot_view(record.clone(), snapshot)?,
                publication: Publication::AlreadyApplied,
            });
        }
        // An imported raw prefix is not a locally uninitialized empty Map.
        // Only the original initialization command may finish that publication.
        if !matches!(&snapshot.structured, Some(weft_core::items::ItemBodyValue::Map(fields)) if fields.is_empty())
        {
            return Err(ConversationError::Preparing);
        }
        let body = Body {
            initial_digest: initial_digest.clone(),
            events: BTreeMap::new(),
            pending_event: None,
            projection: TurnProjection {
                status,
                error: None,
                entries,
                next_sequence: 1,
            },
        };
        let tree = body.encode(record);
        tree.validate().map_err(structure_error)?;
        let weft_core::items::ItemBodyValue::Map(mut fields) = tree else {
            return Err(ConversationError::Schema);
        };
        fields.remove("publication_ready");
        let marker = |ready| ItemBodyMutation::MapSet {
            path: vec![],
            key: "publication_ready".into(),
            value: weft_core::items::ItemBodyValue::Bool(ready),
        };
        let mut mutations = vec![marker(false)];
        mutations.extend(
            fields
                .into_iter()
                .map(|(key, value)| ItemBodyMutation::MapSet {
                    path: vec![],
                    key,
                    value,
                }),
        );
        mutations.push(marker(true));
        let result = self
            .client
            .item_body_mutate(MutateItemBody {
                key: record.key.clone(),
                command_id: format!("aster.initialize.{initial_digest}"),
                expected_version: Some(snapshot.state.applied_version),
                mutations,
            })
            .await?;
        acknowledged(&result.receipt)?;
        Ok(PublishedTurn {
            snapshot: snapshot_view(record.clone(), result.snapshot)?,
            publication: Publication::Applied(result.receipt),
        })
    }
}

fn snapshot_view(
    record: TurnRecord,
    snapshot: ItemBodySnapshot,
) -> ConversationResult<TurnSnapshot> {
    let content = project_body(&record, &snapshot)?;
    Ok(TurnSnapshot {
        record,
        state: snapshot.state,
        content,
    })
}

fn command(kind: &str, value: &str) -> ConversationResult<String> {
    Ok(format!("aster.{kind}.{}", digest(&value)?))
}

fn typed_query(scope: ItemQueryScope, type_id: &str) -> ItemQuery {
    ItemQuery {
        scope,
        predicate: ItemPredicate::Filter {
            filter: ItemFilter {
                types: vec![type_id.into()],
                properties: vec![],
            },
        },
        order: vec![],
    }
}

fn immutable_metadata(
    temp_id: &str,
    metadata: &impl Serialize,
) -> ConversationResult<ItemMutation> {
    Ok(ItemMutation::EditProperties {
        item: ItemRef::Temp(temp_id.into()),
        mutations: vec![ItemPropertyMutation::MapSet {
            path: vec![],
            key: "aster".into(),
            value: ItemPropertyValue::Atomic(
                serde_json::to_value(metadata).map_err(|_| ConversationError::Schema)?,
            ),
        }],
    })
}

fn metadata<T: for<'de> Deserialize<'de>>(item: &Item, type_id: &str) -> ConversationResult<T> {
    if !item.summary.types.iter().any(|value| value == type_id) {
        return Err(ConversationError::Schema);
    }
    serde_json::from_value(
        item.properties
            .get("aster")
            .ok_or(ConversationError::Schema)?
            .clone(),
    )
    .map_err(|_| ConversationError::Schema)
}

fn page_limit(limit: u32) -> ConversationResult<()> {
    if !(1..=MAX_PAGE_SIZE).contains(&limit) {
        Err(ConversationError::Invalid("page size"))
    } else {
        Ok(())
    }
}

fn acknowledged(receipt: &weft_core::items::ItemBatchReceipt) -> ConversationResult<()> {
    if receipt.durable && receipt.applied {
        Ok(())
    } else {
        Err(ConversationError::Unacknowledged)
    }
}
