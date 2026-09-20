#[cfg(all(unix, not(target_os = "ios"), not(target_arch = "wasm32")))]
#[tokio::main(worker_threads = 2)]
async fn main() -> std::process::ExitCode {
    aster_host::cli::server_main().await
}

#[cfg(not(all(unix, not(target_os = "ios"), not(target_arch = "wasm32"))))]
fn main() -> std::process::ExitCode {
    eprintln!("aster-server requires a native Unix host");
    std::process::ExitCode::FAILURE
}
