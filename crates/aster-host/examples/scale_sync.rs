//! Source-only synchronization scale driver; run separately from compilation and other workloads.
#[cfg(all(
    feature = "postgres",
    unix,
    not(target_os = "ios"),
    not(target_arch = "wasm32")
))]
#[path = "scale_sync/mod.rs"]
mod driver;

#[cfg(all(
    feature = "postgres",
    unix,
    not(target_os = "ios"),
    not(target_arch = "wasm32")
))]
#[tokio::main]
async fn main() -> std::process::ExitCode {
    driver::main().await
}

#[cfg(not(all(
    feature = "postgres",
    unix,
    not(target_os = "ios"),
    not(target_arch = "wasm32")
)))]
fn main() -> std::process::ExitCode {
    eprintln!("scale_sync 需要 native Unix 和 aster-host/postgres feature");
    std::process::ExitCode::FAILURE
}
