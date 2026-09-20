//! Reconnect read-only IPC subscriptions. No source command is retried here.
use futures::{
    StreamExt,
    future::{self, Either},
    stream::BoxStream,
};
use std::time::Duration;
use weft_core::{CancellationToken, ConnectError};

pub(crate) fn reconnect<T: Send + 'static>(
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
