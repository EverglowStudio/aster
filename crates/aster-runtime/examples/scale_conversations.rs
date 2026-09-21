//! Synthetic conversation scale driver over public storage and typed reader APIs.
#[cfg(all(unix, not(target_arch = "wasm32")))]
#[path = "scale_conversations/mod.rs"]
mod driver;

#[cfg(all(unix, not(target_arch = "wasm32")))]
fn main() -> std::process::ExitCode {
    // Keep the ordinary process stack and Tokio defaults. Build separately in release mode.
    let result = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| -> driver::Error { error.into() })
        .and_then(|runtime| runtime.block_on(Box::pin(driver::run())));
    match result {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("scale_conversations: {error}");
            std::process::ExitCode::FAILURE
        }
    }
}

#[cfg(not(all(unix, not(target_arch = "wasm32"))))]
fn main() -> std::process::ExitCode {
    eprintln!("scale_conversations 需要原生 Unix SQLite 宿主。");
    std::process::ExitCode::FAILURE
}
