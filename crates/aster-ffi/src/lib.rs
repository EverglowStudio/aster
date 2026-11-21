//! Aster's product bindings. Persistence and document state remain in the shared Rust runtime.

#[cfg(not(target_arch = "wasm32"))]
pub mod conversation;
#[cfg(not(target_arch = "wasm32"))]
#[allow(ambiguous_glob_reexports)]
pub use conversation::*;
#[cfg(not(target_arch = "wasm32"))]
pub mod conversation_state;
#[cfg(not(target_arch = "wasm32"))]
#[allow(ambiguous_glob_reexports)]
pub use conversation_state::*;
#[cfg(not(target_arch = "wasm32"))]
pub mod conversation_requests;
#[cfg(not(target_arch = "wasm32"))]
pub use conversation_requests::*;

pub mod state;
pub use state::*;

#[cfg(not(target_arch = "wasm32"))]
pub mod library;
#[cfg(not(target_arch = "wasm32"))]
pub mod library_state;
#[cfg(not(target_arch = "wasm32"))]
pub mod library_watch;
#[cfg(not(target_arch = "wasm32"))]
pub mod mobile;
#[cfg(not(target_arch = "wasm32"))]
pub use library::*;
#[cfg(not(target_arch = "wasm32"))]
pub use library_state::*;

use futures::StreamExt;
use std::sync::Arc;
use uniffi::async_runtime::BoxStream;
use weft_core::{client::Client, service::Owner};

uniffi::setup_scaffolding!();

#[derive(Clone, Debug, thiserror::Error, uniffi::Error)]
pub enum AsterError {
    #[error("{code}: {message}")]
    Failure { code: String, message: String },
}

impl From<aster_core::UiError> for AsterError {
    fn from(value: aster_core::UiError) -> Self {
        Self::Failure {
            code: value.code,
            message: value.message,
        }
    }
}

impl From<weft_core::ConnectError> for AsterError {
    fn from(value: weft_core::ConnectError) -> Self {
        aster_core::UiError::from(value).into()
    }
}

/// One local SQLite owner and client. Closing a document does not close this store.
/// Rust-only document contract harness retained for the existing persistence tests.
/// The product bindings expose AsterLibrary and never export create/save operations.
pub struct AsterLocalStore {
    owner: Arc<Owner>,
    client: Client,
    workspace_id: String,
    close_result: tokio::sync::OnceCell<Result<(), AsterError>>,
}

impl AsterLocalStore {
    pub async fn open(database_url: String, workspace_id: String) -> Result<Arc<Self>, AsterError> {
        if !database_url.starts_with("sqlite:") || workspace_id.trim().is_empty() {
            return Err(aster_core::UiError::new(
                "InvalidArgument",
                "a SQLite URL and a nonempty workspace ID are required",
            )
            .into());
        }
        let owner = Owner::open(&database_url).await?;
        Ok(Arc::new(Self {
            client: Client::direct(owner.clone()),
            owner,
            workspace_id,
            close_result: tokio::sync::OnceCell::new(),
        }))
    }

    /// Creation is explicit and idempotent in the fixed Aster namespace.
    pub async fn create_document(
        &self,
        command_id: String,
        title: String,
    ) -> Result<CreatedDocument, AsterError> {
        let created = aster_core::create_document(
            self.client.clone(),
            self.workspace_id.clone(),
            command_id,
            title,
        )
        .await?;
        Ok(CreatedDocument {
            identity: created.key.into(),
            receipt: created.receipt.into(),
        })
    }

    /// Select and observe a local document body without creating or replacing it.
    pub async fn open_document(
        &self,
        item_id: String,
    ) -> Result<Arc<AsterDocumentSession>, AsterError> {
        Ok(Arc::new(AsterDocumentSession {
            inner: aster_core::ItemDocumentSession::open_selected(
                self.client.clone(),
                self.workspace_id.clone(),
                item_id,
            )
            .await?,
        }))
    }

    /// Drain the client before the database owner, retaining the first close result.
    /// Hosts close their document sessions first and still call this if a session close fails.
    pub async fn close(&self) -> Result<(), AsterError> {
        self.close_result
            .get_or_init(|| async {
                let drained = self.client.close().await;
                self.owner.close().await?;
                if !drained {
                    return Err(aster_core::UiError::new(
                        "Unavailable",
                        "local client cleanup did not complete",
                    )
                    .into());
                }
                Ok(())
            })
            .await
            .clone()
    }
}

pub struct AsterDocumentSession {
    inner: aster_core::ItemDocumentSession,
}

impl AsterDocumentSession {
    /// Independent, coalescing Rust snapshots; readers do not retain the session.
    pub fn states(&self) -> BoxStream<'static, Result<DocumentState, AsterError>> {
        Box::pin(self.inner.states().map(|state| Ok(state.into())))
    }

    pub async fn save_title(
        &self,
        command_id: String,
        expected_version: Vec<DocumentPeerVersion>,
        title: String,
    ) -> Result<DocumentReceipt, AsterError> {
        Ok(self
            .inner
            .save_title_expected(
                command_id,
                expected_version.into_iter().map(Into::into).collect(),
                title,
            )
            .await?
            .receipt
            .into())
    }

    pub async fn save_body(
        &self,
        command_id: String,
        expected_version: Vec<DocumentPeerVersion>,
        text: String,
    ) -> Result<DocumentReceipt, AsterError> {
        Ok(self
            .inner
            .save_body_expected(
                command_id,
                expected_version.into_iter().map(Into::into).collect(),
                text,
            )
            .await?
            .receipt
            .into())
    }

    pub async fn close(&self) -> Result<(), AsterError> {
        self.inner.close().await.map_err(Into::into)
    }
}
