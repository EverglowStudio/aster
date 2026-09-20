#[tokio::main(worker_threads = 2)]
async fn main() -> std::process::ExitCode {
    aster_host::cli::server_main().await
}
