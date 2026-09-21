//! Real selected-file publication and strict SQLite reopen measurements.

#[cfg(unix)]
#[path = "scale_documents/mod.rs"]
mod scale_documents;

#[cfg(unix)]
#[tokio::main(flavor = "current_thread")]
async fn main() -> std::process::ExitCode {
    scale_documents::main().await
}

#[cfg(not(unix))]
fn main() -> std::process::ExitCode {
    eprintln!("文档规模驱动仅支持 Unix。");
    std::process::ExitCode::FAILURE
}
