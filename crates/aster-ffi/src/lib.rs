//! Aster's product bindings. Persistence and document state remain in the shared Rust runtime.

#[cfg(all(feature = "native-services", not(target_arch = "wasm32")))]
pub mod conversation;
#[cfg(all(feature = "native-services", not(target_arch = "wasm32")))]
#[allow(ambiguous_glob_reexports)]
pub use conversation::*;
#[cfg(all(feature = "native-services", not(target_arch = "wasm32")))]
pub mod conversation_state;
#[cfg(all(feature = "native-services", not(target_arch = "wasm32")))]
#[allow(ambiguous_glob_reexports)]
pub use conversation_state::*;
#[cfg(all(feature = "native-services", not(target_arch = "wasm32")))]
pub mod conversation_requests;
#[cfg(all(feature = "native-services", not(target_arch = "wasm32")))]
pub use conversation_requests::*;

pub mod state;
pub use state::*;

#[cfg(all(feature = "native-services", not(target_arch = "wasm32")))]
pub mod library;
#[cfg(all(feature = "native-services", not(target_arch = "wasm32")))]
pub mod library_state;
#[cfg(all(feature = "native-services", not(target_arch = "wasm32")))]
pub mod mobile;
#[cfg(all(feature = "native-services", not(target_arch = "wasm32")))]
pub use library::*;
#[cfg(all(feature = "native-services", not(target_arch = "wasm32")))]
pub use library_state::*;

use futures::StreamExt;
use rust_runtime::BoxStream;
use std::sync::Arc;
use weft_core::{
    client::Client,
    service::Owner,
    task::{Outcome, Owned},
};

uniffi::setup_scaffolding!();

#[derive(Clone, Debug, thiserror::Error, uniffi::Error)]
pub enum AsterError {
    #[error("{code}: {message}")]
    Failure {
        code: String,
        message: String,
        error_id: String,
    },
}

impl AsterError {
    fn failure(
        value: aster_core::UiError,
        diagnostic: weft_host_logging::diagnostic::Diagnostic,
    ) -> Self {
        let error_id = aster_core::ErrorId::new().to_string();
        tracing::warn!(target: "aster::ffi", %error_id, cause = %diagnostic.primary,
            cleanup = %diagnostic.cleanup, truncated = diagnostic.truncated, "Aster API request failed");
        Self::Failure {
            error_id,
            code: value.code,
            message: value.message,
        }
    }
}

impl From<aster_core::UiError> for AsterError {
    fn from(value: aster_core::UiError) -> Self {
        Self::failure(
            value,
            weft_host_logging::diagnostic::Diagnostic {
                primary: "ui".into(),
                ..Default::default()
            },
        )
    }
}

impl From<weft_core::ConnectError> for AsterError {
    fn from(value: weft_core::ConnectError) -> Self {
        let diagnostic = weft_host_logging::diagnostic::Diagnostic::classify(&value, &[]);
        Self::failure(aster_core::project_error(value), diagnostic)
    }
}

/// One local SQLite owner and client. Closing a document does not close this store.
/// This opt-in editor is independent of the read-only published-document library.
#[cfg_attr(feature = "local-documents", derive(uniffi::Object))]
pub struct AsterLocalStore {
    client: Client,
    workspace_id: String,
    closed: Owned<Result<(), AsterError>>,
}

impl AsterLocalStore {
    fn check_open(&self) -> Result<(), AsterError> {
        if self.client.lifetime().is_cancelled() {
            return Err(aster_core::UiError::closed().into());
        }
        Ok(())
    }
}

impl Drop for AsterLocalStore {
    fn drop(&mut self) {
        self.closed.shutdown();
    }
}

#[cfg_attr(feature = "local-documents", uniffi::export)]
impl AsterLocalStore {
    #[cfg_attr(feature = "local-documents", uniffi::constructor)]
    pub async fn open(database_url: String, workspace_id: String) -> Result<Arc<Self>, AsterError> {
        if !database_url.starts_with("sqlite:") || workspace_id.trim().is_empty() {
            return Err(aster_core::UiError::new(
                "InvalidArgument",
                "a SQLite URL and a nonempty workspace ID are required",
            )
            .into());
        }
        let owner = Owner::open(&database_url).await?;
        let client = Client::direct(owner.clone());
        let stop = client.lifetime();
        let closing = client.clone();
        // A cancelled foreign caller must not interrupt client drain or strand the OPFS lease.
        let closed = Owned::spawn(
            stop.clone(),
            async move {
                stop.cancelled().await;
                let business = closing.close().await.then_some(()).ok_or_else(|| {
                    weft_core::ConnectError::unavailable("local client cleanup did not complete")
                });
                Outcome {
                    business,
                    cleanup: owner.close().await,
                }
                .connect_result()
                .map_err(Into::into)
            },
            || {
                Err(aster_core::UiError::new(
                    "Internal",
                    "Local store cleanup ended without a result.",
                )
                .into())
            },
        );
        Ok(Arc::new(Self {
            client,
            workspace_id,
            closed,
        }))
    }

    /// Creation is explicit and idempotent in the fixed Aster namespace.
    pub async fn create_document(
        &self,
        command_id: String,
        title: String,
    ) -> Result<CreatedDocument, AsterError> {
        self.check_open()?;
        let created = aster_core::create_document(
            self.client.clone(),
            self.workspace_id.clone(),
            command_id,
            title,
        )
        .await?;
        Ok(CreatedDocument {
            identity: created.key.into(),
            receipt: created.receipt,
        })
    }

    /// Select and observe a local document body without creating or replacing it.
    pub async fn open_document(
        &self,
        item_id: String,
    ) -> Result<Arc<AsterDocumentSession>, AsterError> {
        self.check_open()?;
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
        self.closed.close().await
    }
}

#[cfg_attr(feature = "local-documents", derive(uniffi::Object))]
pub struct AsterDocumentSession {
    inner: aster_core::ItemDocumentSession,
}

#[cfg_attr(feature = "local-documents", uniffi::export)]
impl AsterDocumentSession {
    /// Independent, coalescing Rust snapshots; readers do not retain the session.
    pub fn states(&self) -> BoxStream<'static, Result<DocumentState, AsterError>> {
        Box::pin(self.inner.changes().map(|state| Ok(state.into())))
    }

    pub async fn save_title(
        &self,
        command_id: String,
        expected_version: Vec<DocumentPeerVersion>,
        title: String,
    ) -> Result<DocumentReceipt, AsterError> {
        Ok(self
            .inner
            .save_title_expected(command_id, expected_version, title)
            .await?
            .receipt)
    }

    pub async fn save_body(
        &self,
        command_id: String,
        expected_version: Vec<DocumentPeerVersion>,
        text: String,
    ) -> Result<DocumentReceipt, AsterError> {
        Ok(self
            .inner
            .save_body_expected(command_id, expected_version, text)
            .await?
            .receipt)
    }

    pub async fn close(&self) -> Result<(), AsterError> {
        self.inner.close().await.map_err(Into::into)
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod error_tests {
    use super::*;

    #[tokio::test]
    async fn one_ffi_error_id_logs_both_task_failures_without_private_messages() {
        let directory = tempfile::tempdir().unwrap();
        let logging = weft_host_logging::Logging::open(directory.path(), "warn").unwrap();
        let error = weft_core::task::TaskFailures::combine(
            weft_core::ConnectError::invalid_argument("private-business"),
            weft_core::ConnectError::unavailable("private-cleanup"),
        );
        let AsterError::Failure { code, error_id, .. } =
            tracing::dispatcher::with_default(&logging.dispatch(), || AsterError::from(error));
        assert_eq!(code, "InvalidArgument");
        logging.close().await.unwrap();
        let line =
            std::fs::read_to_string(directory.path().join(weft_host_logging::ACTIVE_FILE)).unwrap();
        assert!(!line.contains("private-business") && !line.contains("private-cleanup"));
        let record: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert_eq!(record["fields"]["error_id"], error_id);
        assert_eq!(record["fields"]["cause"], "connect/invalid_argument");
        assert_eq!(record["fields"]["cleanup"], "task=connect/unavailable");
    }

    #[tokio::test]
    async fn invalid_input_has_a_stable_category_and_correlatable_error_id() {
        let directory = tempfile::tempdir().unwrap();
        let logging = weft_host_logging::Logging::open(directory.path(), "warn").unwrap();
        let error = tracing::dispatcher::with_default(&logging.dispatch(), || {
            AsterError::from(weft_core::ConnectError::invalid_argument(
                "private-project-text",
            ))
        });
        let AsterError::Failure { code, error_id, .. } = &error;
        assert_eq!(code, "InvalidArgument");
        let AsterError::Failure {
            error_id: replay, ..
        } = error.clone();
        assert_eq!(&replay, error_id);
        assert_eq!(error_id.len(), 36);
        assert_eq!(error_id.as_bytes()[14], b'7');
        logging.close().await.unwrap();
        let record =
            std::fs::read_to_string(directory.path().join(weft_host_logging::ACTIVE_FILE)).unwrap();
        assert!(!record.contains("private-project-text"));
        let record: serde_json::Value = serde_json::from_str(&record).unwrap();
        assert_eq!(record["fields"]["error_id"], error_id.as_str());
        assert_eq!(record["fields"]["cause"], "connect/invalid_argument");
        assert!(
            error_id
                .bytes()
                .enumerate()
                .all(|(i, c)| if [8, 13, 18, 23].contains(&i) {
                    c == b'-'
                } else {
                    c.is_ascii_hexdigit()
                })
        );
    }
}
