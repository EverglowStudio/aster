//! Native, single-document caller for an independently deployed cloud.
#[cfg(all(unix, not(target_os = "ios"), not(target_arch = "wasm32")))]
#[path = "cloud_product/mod.rs"]
mod driver;

#[cfg(all(unix, not(target_os = "ios"), not(target_arch = "wasm32")))]
#[tokio::main]
async fn main() -> std::process::ExitCode {
    driver::main().await
}

#[cfg(not(all(unix, not(target_os = "ios"), not(target_arch = "wasm32"))))]
fn main() -> std::process::ExitCode {
    eprintln!("cloud_product 需要 native Unix");
    std::process::ExitCode::FAILURE
}
