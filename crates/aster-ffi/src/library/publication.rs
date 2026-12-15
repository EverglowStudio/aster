use super::*;

#[derive(Default, uniffi::Object)]
pub struct AsterSourceDraft {
    inner: aster_ui::SourceDraft,
}

#[uniffi::export]
impl AsterSourceDraft {
    #[uniffi::constructor]
    pub fn new() -> Arc<Self> {
        Arc::default()
    }
}

impl AsterDaemonControl {
    // Keep the parent open across an admitted mutation even if the foreign
    // waiter is cancelled before it receives the response.
    async fn source_change<T, F>(
        &self,
        operation: impl FnOnce(DaemonClient, Arc<AsterWorkspace>) -> F + Send + 'static,
    ) -> Result<T, AsterError>
    where
        T: Clone + Send + Sync + 'static,
        F: Future<Output = aster_ui::Result<T>> + Send + 'static,
    {
        let permit = self.library.opening.clone().read_owned().await;
        let workspace = self.library.clone().workspace()?;
        let daemon = self.daemon()?.clone();
        weft_core::task::Owned::observe(
            async move {
                let _permit = permit;
                operation(daemon, workspace).await
            },
            || {
                Err(aster_ui::UiError::new(
                    "OutcomeUnknown",
                    "Source change ended without a result.",
                ))
            },
        )
        .wait()
        .await
        .map_err(Into::into)
    }
}

#[uniffi::export]
impl AsterDaemonControl {
    pub async fn publish(
        &self,
        draft: Arc<AsterSourceDraft>,
        title: String,
        root: String,
        relative_path: String,
        kind: LibrarySelectionKind,
    ) -> Result<LibraryProject, AsterError> {
        let request = aster_ui::SourceRequest {
            title,
            root,
            relative_path,
            kind,
        };
        self.source_change(move |daemon, workspace| async move {
            draft
                .inner
                .publish(&daemon, &workspace.inner, request)
                .await
        })
        .await
    }

    pub async fn stop_publishing(&self, selection_id: String) -> Result<(), AsterError> {
        self.source_change(move |daemon, workspace| async move {
            workspace.inner.deselect(&daemon, selection_id).await
        })
        .await
    }
}
