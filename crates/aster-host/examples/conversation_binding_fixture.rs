//! The actual daemon/Unix durable API for generated Swift consumer contracts.
#[cfg(all(unix, not(target_os = "ios")))]
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    use aster_client::DaemonClient;
    use aster_host::{
        Daemon, DaemonConfig, EndpointConfig, ExecutionConfig, LoggingConfig, NetworkAccess,
    };
    use std::{os::unix::fs::PermissionsExt, time::Duration};

    let temp = tempfile::tempdir()?;
    std::fs::set_permissions(temp.path(), std::fs::Permissions::from_mode(0o700))?;
    let root = temp.path().join("project");
    std::fs::create_dir(&root)?;
    let codex_home = temp.path().join("codex-home");
    std::fs::create_dir(&codex_home)?;
    let executable = temp.path().join("codex-fixture");
    std::fs::write(
        &executable,
        include_str!("../../aster-runtime/tests/fixtures/execution_server.py"),
    )?;
    std::fs::set_permissions(&executable, std::fs::Permissions::from_mode(0o700))?;
    let workspace = "swift-conversation-contract";
    let socket = temp.path().join("execution.sock");
    let owner_contracts = std::env::var("ASTER_CONVERSATION_OWNER_CONTRACTS").as_deref() == Ok("1");
    let mut config = DaemonConfig {
        database: temp.path().join("owner.db"),
        socket: socket.clone(),
        workspace: workspace.into(),
        lan: None,
        cloud: None,
        execution: Some(ExecutionConfig {
            executable,
            codex_home,
            cwd: temp.path().canonicalize()?,
            config_overrides: vec![],
            request_timeout_ms: 5_000,
            shutdown_timeout_ms: 200,
        }),
        logging: LoggingConfig {
            directory: temp.path().join("logs"),
            filter: "info".into(),
        },
    };
    let mobile_configuration = temp.path().join("mobile-connection.json");
    let token = "synthetic-owner-contract-01234567890123456789";
    let certificate = if owner_contracts {
        let rcgen::CertifiedKey { cert, signing_key } =
            rcgen::generate_simple_self_signed(vec!["localhost".into(), "127.0.0.1".into()])?;
        for (name, content) in [
            ("certificate", cert.pem()),
            ("key", signing_key.serialize_pem()),
            ("token", token.into()),
        ] {
            let path = temp.path().join(name);
            std::fs::write(&path, content)?;
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))?;
        }
        config.lan = Some(EndpointConfig {
            listen: "127.0.0.1:0".parse()?,
            access: NetworkAccess::Tls {
                certificate_file: temp.path().join("certificate"),
                private_key_file: temp.path().join("key"),
                token_file: temp.path().join("token"),
            },
        });
        Some(cert.pem())
    } else {
        None
    };
    Daemon::initialize(&config).await?;
    let mut daemon = Daemon::open(config.clone()).await?;
    if let Some(certificate) = certificate {
        std::fs::write(
            &mobile_configuration,
            serde_json::to_vec(&serde_json::json!({
                "workspace_id": workspace,
                "lan": {"node_id": daemon.address().node_id,
                    "origin": format!("https://{}", daemon.address().lan.ok_or("LAN fixture missing")?),
                    "trusted_cert_pem": certificate, "bearer_token": token},
                "cloud": null,
            }))?,
        )?;
        std::fs::set_permissions(
            &mobile_configuration,
            std::fs::Permissions::from_mode(0o600),
        )?;
        // Reopen the same endpoint so the mobile fixture descriptor remains valid.
        config.lan.as_mut().ok_or("LAN config missing")?.listen =
            daemon.address().lan.ok_or("LAN fixture missing")?;
    }
    let ipc =
        DaemonClient::connect_ipc(socket.to_str().ok_or("socket path")?, workspace.into()).await?;
    let project = ipc
        .register_project(
            "project".into(),
            "Synthetic Swift project".into(),
            root.to_str().ok_or("project path")?.into(),
        )
        .await?
        .project_id;
    let finish = temp.path().join("finish");
    let stopped = temp.path().join("execution-stopped");
    let restart_request = temp.path().join("restart-request");
    let restarted = temp.path().join("execution-restarted");
    println!(
        "{}",
        serde_json::json!({"socket":socket,"workspace":workspace,"node":daemon.address().node_id,"project":project,"finish":finish,
            "mobileConfiguration": mobile_configuration, "calls": temp.path().join("calls.jsonl"),
            "stopped": stopped, "restartRequest": restart_request, "restarted": restarted})
    );
    let node = daemon.address().node_id;
    let mut restarts = 0_u32;
    let completed = tokio::time::timeout(Duration::from_secs(120), async {
        loop {
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_millis(25)) => {
                    if finish.exists() { return Ok::<_, Box<dyn std::error::Error>>(()); }
                }
                result = daemon.wait_stopped() => {
                    // Only the opt-in recovery contracts may request a restart
                    // after observing the actual failed owner and full host drain.
                    if !owner_contracts { result?; return Err("fixture daemon stopped".into()); }
                    if result.is_ok() { return Err("expected a failed execution process".into()); }
                    restarts += 1;
                    let checkpoint = restarts.to_string();
                    std::fs::write(&stopped, &checkpoint)?;
                    while std::fs::read_to_string(&restart_request).ok().as_deref() != Some(checkpoint.as_str()) {
                        if finish.exists() { return Err("failed fixture was not explicitly restarted".into()); }
                        tokio::time::sleep(Duration::from_millis(25)).await;
                    }
                    // wait_stopped has joined runtime, execution, listener and Owner.
                    daemon = Daemon::open(config.clone()).await?;
                    if daemon.address().node_id != node { return Err("fixture owner identity changed".into()); }
                    std::fs::write(&restarted, &checkpoint)?;
                }
            }
        }
    }).await;
    let ipc_close = ipc.close().await;
    let daemon_close = daemon.close().await;
    ipc_close?;
    daemon_close?;
    completed.map_err(|_| std::io::Error::other("synthetic conversation fixture timed out"))??;
    // Daemon close verifies the real adapter reap/recovery result.
    println!(
        "{}",
        serde_json::json!({"reaped":true,"failure":false,"expected_execution_failures":restarts})
    );
    Ok(())
}
#[cfg(not(all(unix, not(target_os = "ios"))))]
fn main() -> std::process::ExitCode {
    eprintln!("The synthetic conversation endpoint requires a native Unix daemon.");
    std::process::ExitCode::FAILURE
}
