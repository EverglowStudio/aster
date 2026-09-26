use super::{Failure, Result, ensure, input, io};
use serde::Serialize;
use serde_json::{Value, json};
use std::{
    fs::{File, OpenOptions},
    future::Future,
    io::{Read, Write},
    os::unix::fs::OpenOptionsExt,
    path::Path,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use weft_core::CancellationToken;

#[derive(Serialize)]
pub struct CleanupError {
    step: String,
    error: Failure,
}

pub struct Report {
    file: File,
    started: Instant,
    pub stop: CancellationToken,
    pub phase: &'static str,
    pub cleanup_errors: Vec<CleanupError>,
}

impl Report {
    pub fn create(directory: &Path, stop: CancellationToken) -> Result<Self> {
        Ok(Self {
            file: io(OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(directory.join("events.ndjson")))?,
            started: Instant::now(),
            stop,
            phase: "setup",
            cleanup_errors: Vec::new(),
        })
    }

    pub fn event(&mut self, kind: &str, data: Value) -> Result<()> {
        let row = json!({"kind": kind, "phase": self.phase,
            "elapsed_ms": self.started.elapsed().as_secs_f64() * 1000.0,
            "unix_ms": unix_ms()?, "data": data});
        let bytes =
            serde_json::to_vec(&row).map_err(|_| Failure::new("report_serialization_failed"))?;
        ensure(
            bytes.len() <= input::MAX_CHECKPOINT,
            "report_row_exceeds_metadata_budget",
        )?;
        io(self.file.write_all(&bytes))?;
        io(self.file.write_all(b"\n"))?;
        io(self.file.flush())
    }

    pub fn begin(&mut self, phase: &'static str) -> Result<Instant> {
        ensure(!self.stop.is_cancelled(), "interrupted")?;
        self.phase = phase;
        eprintln!("cloud_product 阶段: {phase}");
        self.event("begin", json!({}))?;
        Ok(Instant::now())
    }

    pub fn timing(&mut self, label: &str, started: Instant) -> Result<()> {
        self.event(
            "timing",
            json!({"label": label, "wall_ms": started.elapsed().as_secs_f64() * 1000.0}),
        )
    }

    // Observation budgets apply only to business calls/waits, never resource
    // acquisition or owned close. Client/Owner close subsequently drains work.
    pub async fn wait<T>(
        &mut self,
        label: &str,
        seconds: u64,
        future: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        let started = Instant::now();
        let result = tokio::select! {
            biased;
            _ = self.stop.cancelled() => Err(Failure::new("interrupted")),
            result = tokio::time::timeout(Duration::from_secs(seconds), future) =>
                result.map_err(|_| Failure::new(&format!("deadline_{label}_{seconds}s"))).and_then(|v| v),
        };
        let logged = self.event(
            "wait",
            json!({"label": label, "budget_seconds": seconds,
            "wall_ms": started.elapsed().as_secs_f64() * 1000.0, "error": result.as_ref().err()}),
        );
        // Preserve the first business error if recording also failed.
        if let Err(error) = logged {
            self.cleanup_errors.push(CleanupError {
                step: "report_wait".into(),
                error: error.clone(),
            });
            return result.and(Err(error));
        }
        result
    }

    pub fn cleanup_event(&mut self, kind: &str, data: Value) {
        if let Err(error) = self.event(kind, data) {
            self.cleanup_errors.push(CleanupError {
                step: "report_cleanup".into(),
                error,
            });
        }
    }

    pub fn cleanup_check(&mut self, label: &str, result: Result<()>) {
        if let Err(error) = result {
            self.cleanup_errors.push(CleanupError {
                step: label.into(),
                error,
            });
        }
    }

    pub fn cleanup_ok(&self) -> Result<()> {
        ensure(self.cleanup_errors.is_empty(), "owned_cleanup_failed")
    }

    // Poll the SAME pinned close future after the 10s observation deadline. A
    // timeout remains a failure even if cleanup later succeeds. No abort/drop,
    // detached close task, second deadline, or signal can abandon this future.
    pub async fn close(&mut self, label: &str, future: impl Future<Output = Result<Value>>) {
        let started = Instant::now();
        tokio::pin!(future);
        let (late, result) = match tokio::time::timeout(Duration::from_secs(10), &mut future).await
        {
            Ok(result) => (false, result),
            Err(_) => {
                self.cleanup_check(label, Err(Failure::new("close_deadline_10s")));
                self.cleanup_event(
                    "close_deadline",
                    json!({"step": label, "awaiting_owned_completion": true}),
                );
                eprintln!("cloud_product close 超过10秒: {label}；继续等待已持有的关闭任务");
                (true, future.await)
            }
        };
        self.cleanup_event(
            "close_completed",
            json!({"step": label, "deadline_exceeded": late,
            "wall_ms": started.elapsed().as_secs_f64() * 1000.0,
            "result": result.as_ref().ok(), "error": result.as_ref().err()}),
        );
        self.cleanup_check(label, result.map(|_| ()));
    }

    pub fn sync(&self) -> Result<()> {
        io(self.file.sync_all())
    }
}

pub fn unix_ms() -> Result<u128> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis())
        .map_err(|_| Failure::new("system_clock_before_epoch"))
}

pub fn write_json(path: &Path, value: &impl Serialize) -> Result<Vec<u8>> {
    let bytes = serde_json::to_vec_pretty(value)
        .map_err(|_| Failure::new("metadata_serialization_failed"))?;
    ensure(
        bytes.len() <= input::MAX_CHECKPOINT,
        "metadata_exceeds_checkpoint_budget",
    )?;
    input::private_file(path, &bytes)?;
    Ok(bytes)
}

pub fn provenance() -> Result<Value> {
    let files: &[(&str, &[u8])] = &[
        (
            "examples/cloud_product.rs",
            include_bytes!("../cloud_product.rs"),
        ),
        ("examples/cloud_product/mod.rs", include_bytes!("mod.rs")),
        (
            "examples/cloud_product/input.rs",
            include_bytes!("input.rs"),
        ),
        (
            "examples/cloud_product/hosts.rs",
            include_bytes!("hosts.rs"),
        ),
        (
            "examples/cloud_product/proof.rs",
            include_bytes!("proof.rs"),
        ),
        (
            "examples/cloud_product/report.rs",
            include_bytes!("report.rs"),
        ),
        ("Cargo.toml", include_bytes!("../../../../Cargo.toml")),
        ("Cargo.lock", include_bytes!("../../../../Cargo.lock")),
        (
            "crates/aster-host/Cargo.toml",
            include_bytes!("../../Cargo.toml"),
        ),
    ];
    let sources: Vec<_> = files
        .iter()
        .map(|(path, bytes)| {
            json!({"path": path,
        "blake3": blake3::hash(bytes).to_hex().to_string()})
        })
        .collect();
    let mut executable = io(File::open(io(std::env::current_exe())?))?;
    let mut hash = blake3::Hasher::new();
    let mut buffer = [0_u8; 64 * 1024];
    loop {
        let count = io(executable.read(&mut buffer))?;
        if count == 0 {
            break;
        }
        hash.update(&buffer[..count]);
    }
    Ok(
        json!({"baseline_aster": super::BASE_ASTER, "fixed_weft": super::FIXED_WEFT,
        "compiled_source_blake3": sources, "executable_blake3": hash.finalize().to_hex().to_string(),
        "debug_assertions": cfg!(debug_assertions), "os": std::env::consts::OS, "arch": std::env::consts::ARCH,
        "scope": "one native Publisher SQLite -> independently deployed cloud through operator SSH tunnel -> independent reader SQLite",
        "receipt_contract": "receiver's own raw batches replayed only to itself; duplicate/durable/applied receipts, not hidden original background ACKs",
        "sqlite_open_contract": "separate Store::open_existing and awaited close before each host open; subsequent host APIs still bootstrap SQLite",
        "close_contract": "10s failure detection, then await the same owned future to completion; no remote HTTP/Unix cleanup ACK",
        "budgets_seconds": {"route": 20, "organization": 40, "body": 40, "close_detection": 10}, "poll_ms": 25,
        "not_measured": ["1000_documents", "20_cycles", "Apple_UI", "route_switching", "physical_network_outage", "network_bytes", "remote_CPU_RSS", "total_tasks", "database_handles", "internal_queue_high_water", "OS_cache_cold"]}),
    )
}
