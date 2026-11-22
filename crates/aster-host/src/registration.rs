use crate::{Result, invalid, unavailable};
use aster_client::ProjectRef;
use aster_core::publisher::ProjectRepository;
use sea_orm::{
    ActiveModelTrait, ConnectionTrait, EntityTrait, IntoActiveModel, PaginatorTrait, Set,
    TransactionTrait,
};
use std::{path::PathBuf, sync::Arc};
use weft_core::{ConnectError, service::Owner};

mod schema {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "aster_host_schema")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub id: i32,
        pub version: i32,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}
mod command {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "aster_host_registration")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub id: String,
        pub digest: String,
        // Node-local intent only; these fields never enter replicated Items.
        pub root: String,
        pub title: String,
        pub result: Option<String>,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

#[derive(Clone)]
pub(crate) struct Registrations {
    owner: Arc<Owner>,
    workspace: String,
}

impl Registrations {
    pub async fn open(owner: Arc<Owner>, workspace: String) -> Result<Self> {
        owner
            .storage_write(|store| {
                Box::pin(async move {
                    let tx = store.connection().begin().await.map_err(database)?;
                    weft_storage::schema::ProductSchema::new(
                        tx.get_database_backend(),
                        "aster_host_",
                        1,
                        schema::Entity,
                        "version",
                    )
                    .table(command::Entity)
                    .initialize(&tx, &[])
                    .await
                    .map_err(weft_core::service::storage_error)?;
                    tx.commit().await.map_err(database)
                })
            })
            .await?;
        Ok(Self { owner, workspace })
    }

    pub async fn register(
        &self,
        repo: &ProjectRepository,
        command_id: String,
        title: String,
        root: String,
    ) -> Result<ProjectRef> {
        if command_id.is_empty()
            || command_id.len() > 128
            || !command_id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
        {
            return Err(invalid("invalid project command identity"));
        }
        if title.is_empty()
            || title.len() > 1024
            || title.chars().any(char::is_control)
            || root.is_empty()
            || root.len() > 4096
            || !PathBuf::from(&root).is_absolute()
            || root.chars().any(char::is_control)
        {
            return Err(invalid("invalid project registration"));
        }
        let id = format!("{}:{command_id}", self.workspace);
        let payload = serde_json::to_vec(&(&title, &root))
            .map_err(|_| invalid("invalid project registration"))?;
        let digest = blake3::hash(&payload).to_hex().to_string();
        let row = self
            .owner
            .storage_write(move |store| {
                Box::pin(async move {
                    let tx = store.connection().begin().await.map_err(database)?;
                    let row = match command::Entity::find_by_id(&id)
                        .one(&tx)
                        .await
                        .map_err(database)?
                    {
                        Some(row) if row.digest != digest => {
                            return Err(ConnectError::aborted("project command payload conflict"));
                        }
                        Some(row) => row,
                        None => {
                            if command::Entity::find().count(&tx).await.map_err(database)?
                                >= 100_000
                            {
                                return Err(ConnectError::resource_exhausted(
                                    "project command identity capacity reached",
                                ));
                            }
                            let canonical = std::fs::canonicalize(&root).map_err(|_| {
                                ConnectError::failed_precondition(
                                    "project directory is unavailable",
                                )
                            })?;
                            if !canonical.is_dir() {
                                return Err(invalid("project root must be a directory"));
                            }
                            let root = canonical
                                .to_str()
                                .filter(|s| s.len() <= 4096)
                                .ok_or_else(|| invalid("invalid project root"))?
                                .to_owned();
                            command::ActiveModel {
                                id: Set(id),
                                digest: Set(digest),
                                root: Set(root),
                                title: Set(title),
                                result: Set(None),
                            }
                            .insert(&tx)
                            .await
                            .map_err(database)?
                        }
                    };
                    tx.commit().await.map_err(database)?;
                    Ok(row)
                })
            })
            .await?;
        if let Some(result) = row.result.as_ref() {
            return serde_json::from_str(result)
                .map_err(|_| ConnectError::failed_precondition("invalid project receipt"));
        }
        // Each platform mutation commits its own transaction. A retry reuses the
        // immutable intent and Publisher's root/command identity after a crash.
        if std::fs::canonicalize(&row.root).ok().as_deref() != Some(std::path::Path::new(&row.root))
        {
            return Err(ConnectError::failed_precondition(
                "registered project root changed or is unavailable",
            ));
        }
        let project = repo
            .create_project(PathBuf::from(&row.root), row.title.clone())
            .await?;
        let result = ProjectRef {
            project_id: project.project_id,
            execution_node_id: project.execution_node_id,
            title: project.title,
            item_id: project.item_id,
        };
        let serialized =
            serde_json::to_string(&result).map_err(|_| invalid("invalid project receipt"))?;
        self.owner
            .storage_write(move |store| {
                Box::pin(async move {
                    let tx = store.connection().begin().await.map_err(database)?;
                    let mut update = row.into_active_model();
                    update.result = Set(Some(serialized));
                    update.update(&tx).await.map_err(database)?;
                    tx.commit().await.map_err(database)
                })
            })
            .await?;
        Ok(result)
    }
}
fn database(_: sea_orm::DbErr) -> ConnectError {
    unavailable("project intent storage failed")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn registration_replays_durable_intent_on_both_sides_of_project_publication() {
        for published in [false, true] {
            let directory = tempfile::tempdir().unwrap();
            let root = directory.path().join("root");
            std::fs::create_dir(&root).unwrap();
            let root = std::fs::canonicalize(root).unwrap();
            let url = format!("sqlite:{}", directory.path().join("node.db").display());
            let owner = Owner::open(&url).await.unwrap();
            Registrations::open(owner.clone(), "replay".into())
                .await
                .unwrap();
            let repo = ProjectRepository::open(owner.clone(), "replay".into())
                .await
                .unwrap();
            let title = "Durable".to_owned();
            let root = root.to_str().unwrap().to_owned();
            let original = if published {
                Some(
                    repo.create_project(root.clone().into(), title.clone())
                        .await
                        .unwrap(),
                )
            } else {
                None
            };
            let digest = blake3::hash(&serde_json::to_vec(&(&title, &root)).unwrap())
                .to_hex()
                .to_string();
            let pending = command::ActiveModel {
                id: Set("replay:command".into()),
                digest: Set(digest),
                root: Set(root.clone()),
                title: Set(title.clone()),
                result: Set(None),
            };
            owner
                .storage_write(move |store| {
                    Box::pin(async move {
                        let tx = store.connection().begin().await.map_err(database)?;
                        pending.insert(&tx).await.map_err(database)?;
                        tx.commit().await.map_err(database)
                    })
                })
                .await
                .unwrap();
            owner.close().await.unwrap();
            drop(repo);
            drop(owner);
            let owner = Owner::open(&url).await.unwrap();
            let repo = ProjectRepository::open(owner.clone(), "replay".into())
                .await
                .unwrap();
            let registrations = Registrations::open(owner.clone(), "replay".into())
                .await
                .unwrap();
            let result = registrations
                .register(&repo, "command".into(), title.clone(), root.clone())
                .await
                .unwrap();
            if let Some(original) = original {
                assert_eq!(result.project_id, original.project_id);
                assert_eq!(result.item_id, original.item_id);
            }
            assert_eq!(
                registrations
                    .register(&repo, "command".into(), title, root)
                    .await
                    .unwrap(),
                result
            );
            assert_eq!(repo.projects(String::new(), 128).await.unwrap().len(), 1);
            owner.close().await.unwrap();
        }
    }

    #[tokio::test]
    async fn old_host_schema_is_rejected_without_rewriting_it() {
        let owner = Owner::open("sqlite::memory:").await.unwrap();
        Registrations::open(owner.clone(), "schema".into())
            .await
            .unwrap();
        owner
            .storage_write(|store| {
                Box::pin(async move {
                    let tx = store.connection().begin().await.map_err(database)?;
                    schema::ActiveModel {
                        id: Set(1),
                        version: Set(99),
                    }
                    .update(&tx)
                    .await
                    .map_err(database)?;
                    tx.commit().await.map_err(database)
                })
            })
            .await
            .unwrap();
        assert!(
            Registrations::open(owner.clone(), "schema".into())
                .await
                .is_err()
        );
        let version = owner
            .storage(|store| {
                Box::pin(async move {
                    Ok(schema::Entity::find_by_id(1)
                        .one(store.connection())
                        .await
                        .map_err(database)?
                        .unwrap()
                        .version)
                })
            })
            .await
            .unwrap();
        assert_eq!(version, 99);
        owner.close().await.unwrap();
    }
}

#[cfg(test)]
mod schema_contract {
    use super::*;
    use aster_client::outgoing::OutgoingStore;
    use weft_core::relay::RelayTarget;

    async fn products(owner: Arc<Owner>) {
        let target = RelayTarget {
            app_id: "aster".into(),
            workspace_id: "schema-contract".into(),
            node_id: owner.identity().into(),
        };
        for _ in 0..2 {
            Registrations::open(owner.clone(), target.workspace_id.clone())
                .await
                .unwrap();
            ProjectRepository::open(owner.clone(), target.workspace_id.clone())
                .await
                .unwrap();
            OutgoingStore::initialize(owner.clone()).await.unwrap();
            OutgoingStore::open(owner.clone(), target.workspace_id.clone())
                .await
                .unwrap();
            crate::facts::Facts::initialize(owner.clone(), target.clone())
                .await
                .unwrap();
        }
        owner.close().await.unwrap();
    }

    #[tokio::test]
    async fn sqlite_product_layouts_coexist_and_reopen() {
        products(Owner::open("sqlite::memory:").await.unwrap()).await;
    }

    #[cfg(feature = "postgres")]
    #[tokio::test]
    #[ignore = "requires a dedicated WEFT_TEST_DATABASE_URL"]
    async fn postgres_product_layouts_coexist_and_reopen() {
        let url = std::env::var("WEFT_TEST_DATABASE_URL").unwrap();
        Owner::migrate(&url).await.unwrap();
        products(Owner::open(&url).await.unwrap()).await;
    }
}
