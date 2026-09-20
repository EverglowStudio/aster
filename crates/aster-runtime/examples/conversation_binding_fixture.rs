//! A synthetic Unix endpoint for the generated Swift consumer contract.
#[cfg(unix)]
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    use aster_core::publisher::ProjectRepository;
    use aster_runtime::{execution::ExecutionOwner, execution_service::ExecutionService};
    use std::{os::unix::fs::PermissionsExt, time::Duration};
    use weft_core::{CancellationToken, rpc::Handler, service::Owner};

    let temp = tempfile::tempdir()?;
    let root = temp.path().join("project");
    std::fs::create_dir(&root)?;
    let owner = Owner::open(&format!(
        "sqlite:{}",
        temp.path().join("owner.db").display()
    ))
    .await?;
    let workspace = "swift-conversation-contract";
    let project = ProjectRepository::open(owner.clone(), workspace.into())
        .await?
        .create_project(root, "Synthetic Swift project".into())
        .await?
        .project_id;
    let executable = temp.path().join("codex-fixture");
    std::fs::write(
        &executable,
        include_str!("../tests/fixtures/execution_server.py"),
    )?;
    std::fs::set_permissions(&executable, std::fs::Permissions::from_mode(0o700))?;
    let mut options = aster_codex::Options::new(temp.path().canonicalize()?);
    options.executable = executable;
    options.request_timeout = Duration::from_secs(5);
    options.shutdown_timeout = Duration::from_millis(200);
    let execution = ExecutionOwner::open(owner.clone(), workspace.into(), options).await?;
    let socket = temp.path().join("execution.sock");
    let listener = tokio::net::UnixListener::bind(&socket)?;
    let router = weft_core::rpc::router(Handler::Owner {
        owner: owner.clone(),
        allow_proxy: false,
    });
    let service = weft_core::rpc::configured_service(
        ExecutionService::new(execution.handle()).register(router),
    );
    let stop = CancellationToken::new();
    let server = tokio::spawn(weft_core::server::serve_unix_service(
        listener,
        service,
        stop.clone(),
    ));
    let finish = temp.path().join("finish");
    // The single startup line contains only synthetic fixture identities and paths.
    println!(
        "{}",
        serde_json::json!({"socket":socket,"workspace":workspace,"node":owner.identity(),"project":project,"finish":finish})
    );
    let completed = tokio::time::timeout(Duration::from_secs(120), async {
        while !finish.exists() {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .is_ok();
    let report = execution.close().await?;
    stop.cancel();
    tokio::time::timeout(Duration::from_secs(10), server).await???;
    owner.close().await?;
    if !completed
        || !report.adapter.reaped
        || report.failure.is_some()
        || report.recovery_failure.is_some()
    {
        return Err(
            std::io::Error::other("synthetic conversation fixture did not close cleanly").into(),
        );
    }
    println!("{}", serde_json::json!({"reaped":true,"failure":false}));
    Ok(())
}

#[cfg(not(unix))]
fn main() -> std::process::ExitCode {
    eprintln!("The synthetic conversation endpoint requires Unix.");
    std::process::ExitCode::FAILURE
}
