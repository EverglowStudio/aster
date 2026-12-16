//! Reconnect read-only IPC subscriptions. No source command is retried here.
use futures::{
    StreamExt,
    future::{self, Either},
    stream::BoxStream,
};
use std::time::Duration;
use weft_core::{CancellationToken, ConnectError};

pub fn reconnect<T: Send + 'static>(
    stop: CancellationToken,
    open: impl Fn() -> BoxStream<'static, Result<T, ConnectError>> + Send + 'static,
    heartbeat: bool,
) -> BoxStream<'static, Result<T, ConnectError>> {
    Box::pin(async_stream::stream! {
        while !stop.is_cancelled() {
            let mut stream = open();
            loop {
                let next = async {
                    if heartbeat {
                        match weft_core::timeout(Duration::from_secs(6), stream.next()).await {
                            Ok(value) => value,
                            Err(error) => Some(Err(error)),
                        }
                    } else { stream.next().await }
                };
                let value = match future::select(Box::pin(stop.cancelled()), Box::pin(next)).await {
                    Either::Left(_) => return,
                    Either::Right((value, _)) => value,
                };
                let value = value.unwrap_or_else(|| Err(ConnectError::unavailable("document subscription ended")));
                let failed = value.is_err();
                yield value;
                if failed { break; }
            }
            drop(stream);
            if let Either::Left(_) = future::select(Box::pin(stop.cancelled()),
                Box::pin(weft_core::sleep(Duration::from_secs(1)))).await { return; }
        }
    })
}

use aster_client::{DaemonClient, DocumentCatalog, SourceChange};
use weft_core::items::ItemSpaceState;

/// A socket path may be reused by another database between subscriptions.
pub(crate) fn verified_watch<T: Send + 'static>(
    daemon: Option<DaemonClient>,
    open: impl FnOnce() -> BoxStream<'static, Result<T, ConnectError>> + Send + 'static,
) -> BoxStream<'static, Result<T, ConnectError>> {
    let Some(daemon) = daemon else { return open() };
    Box::pin(async_stream::try_stream! {
        daemon.describe().await?;
        let mut stream = open();
        while let Some(value) = stream.next().await { yield value?; }
    })
}

pub fn catalog(
    catalog: DocumentCatalog,
    daemon: Option<DaemonClient>,
) -> BoxStream<'static, Result<ItemSpaceState, ConnectError>> {
    reconnect(
        catalog.platform_client().lifetime(),
        move || {
            let catalog = catalog.clone();
            verified_watch(daemon.clone(), move || catalog.watch())
        },
        true,
    )
}

pub fn sources(daemon: DaemonClient) -> BoxStream<'static, Result<SourceChange, ConnectError>> {
    reconnect(
        daemon.platform_client().lifetime(),
        move || {
            let daemon = daemon.clone();
            verified_watch(Some(daemon.clone()), move || daemon.source_changes())
        },
        false,
    )
}
