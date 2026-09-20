//! Explicit single-file fixture/publication client, using the same real IPC API as Apple.
use aster_client::{DaemonClient, SelectionKind, SourceStatus};
use futures::StreamExt;
use std::{process::ExitCode, time::Duration};
use weft_core::ConnectError;

#[tokio::main(worker_threads = 2)]
async fn main() -> ExitCode {
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("Aster publication failed ({:?})", error.code);
            ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<(), ConnectError> {
    let arguments: Vec<_> = std::env::args_os().skip(1).collect();
    if arguments.len() != 6 {
        eprintln!("Usage: publish_source SOCKET WORKSPACE COMMAND_ID ROOT RELATIVE_FILE TITLE");
        return Err(ConnectError::invalid_argument(
            "six explicit arguments are required",
        ));
    }
    let arguments = arguments
        .iter()
        .map(|v| {
            v.to_str()
                .ok_or_else(|| ConnectError::invalid_argument("arguments must be UTF-8"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let client = DaemonClient::connect_ipc(arguments[0], arguments[1].into()).await?;
    let result = async {
        let project = client
            .register_project(
                arguments[2].into(),
                arguments[5].into(),
                arguments[3].into(),
            )
            .await?;
        let selection = client
            .select(
                project.project_id.clone(),
                arguments[4].into(),
                SelectionKind::File,
            )
            .await?;
        let source = weft_core::timeout(Duration::from_secs(60), async {
            let mut changes = client.source_changes();
            loop {
                changes
                    .next()
                    .await
                    .ok_or_else(|| ConnectError::unavailable("source subscription ended"))??;
                let mut cursor = String::new();
                loop {
                    let page = client
                        .local_sources(project.project_id.clone(), cursor, 128)
                        .await?;
                    if let Some(source) = page
                        .entries
                        .into_iter()
                        .find(|s| s.selection_id == selection.id)
                    {
                        match source.status {
                            SourceStatus::Ready if source.item_id.is_some() => return Ok(source),
                            SourceStatus::Failed(_) | SourceStatus::Deselected => {
                                return Err(ConnectError::failed_precondition(
                                    "selected source could not be published",
                                ));
                            }
                            // A first observation starts as Missing until the
                            // separately committed body/metadata intent finishes.
                            _ => {}
                        }
                    }
                    match page.next_cursor {
                        Some(next) => cursor = next,
                        None => break,
                    }
                }
            }
        })
        .await??;
        println!("ASTER_PROJECT_ID={}", project.project_id);
        println!("ASTER_PROJECT_ITEM_ID={}", project.item_id);
        println!("ASTER_DOCUMENT_ID={}", source.item_id.unwrap_or_default());
        println!("ASTER_SOURCE_ID={}", source.source_id);
        Ok(())
    }
    .await;
    let closed = client.close().await;
    result.and(closed)
}
