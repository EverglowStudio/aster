use super::{Result, io};
use serde_json::{Value, json};
use std::{
    fs::{File, OpenOptions},
    io::Write,
    os::unix::fs::OpenOptionsExt,
    path::Path,
    time::{Instant, SystemTime, UNIX_EPOCH},
};

pub struct Report {
    file: File,
    started: Instant,
    pub phase: &'static str,
}

impl Report {
    pub fn create(output: &Path) -> Result<Self> {
        Ok(Self {
            file: io(OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(output.join("events.ndjson")))?,
            started: Instant::now(),
            phase: "setup",
        })
    }

    pub fn event(&mut self, kind: &str, value: Value) -> Result<()> {
        let row = json!({"kind": kind, "phase": self.phase, "elapsed_ms": self.started.elapsed().as_secs_f64() * 1000.0, "unix_ms": SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis(), "data": value});
        let bytes = serde_json::to_vec(&row)
            .map_err(|_| super::Failure::new("report_serialization_failed"))?;
        io(self.file.write_all(&bytes))?;
        io(self.file.write_all(b"\n"))?;
        io(self.file.flush())
    }

    pub fn begin(&mut self, phase: &'static str) -> Result<Instant> {
        self.phase = phase;
        eprintln!("scale_sync 阶段: {phase}");
        self.event("begin", json!({}))?;
        Ok(Instant::now())
    }

    pub fn timing(&mut self, name: &str, started: Instant) -> Result<()> {
        self.event(
            "timing",
            json!({"name": name, "wall_ms": started.elapsed().as_secs_f64() * 1000.0}),
        )
    }
}

pub fn provenance() -> Result<Value> {
    let files: &[(&str, &[u8])] = &[
        ("examples/scale_sync.rs", include_bytes!("../scale_sync.rs")),
        ("examples/scale_sync/mod.rs", include_bytes!("mod.rs")),
        ("examples/scale_sync/input.rs", include_bytes!("input.rs")),
        ("examples/scale_sync/report.rs", include_bytes!("report.rs")),
        ("examples/scale_sync/hosts.rs", include_bytes!("hosts.rs")),
        ("examples/scale_sync/proof.rs", include_bytes!("proof.rs")),
        ("Cargo.toml", include_bytes!("../../../../Cargo.toml")),
        ("Cargo.lock", include_bytes!("../../../../Cargo.lock")),
        (
            "crates/aster-host/Cargo.toml",
            include_bytes!("../../Cargo.toml"),
        ),
    ];
    let hashes: Vec<_> = files.iter().map(|(path, bytes)| json!({"path": path, "blake3": blake3::hash(bytes).to_hex().to_string()})).collect();
    Ok(json!({
        "schema_version": 1,
        "driver": "s17-scale-sync",
        "baseline_aster": "02ef28461175dd063cacf2ee35c8f7d8335e4208",
        "fixed_weft": "41b89feaa5a25210f28bd6b370872f059426ab0d",
        "compiled_source_blake3": hashes,
        "executable_blake3": super::input::file_hash(&io(std::env::current_exe())?)?,
        "os": std::env::consts::OS,
        "arch": std::env::consts::ARCH,
        "debug_assertions": cfg!(debug_assertions),
        "scope": "in-process native Rust daemon SQLite -> authenticated TLS Connect -> locally served independent PostgreSQL -> authenticated TLS Connect -> native Rust consumer SQLite",
        "not_measured": ["deployed_cloud", "Apple_UI", "network_bytes", "SQL_bytes", "Loro_internal_allocation_bytes", "database_handle_count", "total_task_count", "internal_queue_high_water", "OS_page_cache_cold"],
        "stats_contract": "calls/watches are public guard counts, not all tasks or queued actor operations; sent/received/stale are MessagePort message counters and buffered is port buffering, not TLS traffic",
        "operation_counters_contract": "process-wide best-effort attempts across all three nodes, including proof replays; not durable ACKs or per-link counters",
        "receipt_contract": "after exact content/version/raw-batch comparison, replay the receiver's own already persisted raw batch; duplicate+durable+applied and unchanged local sequence/version are required; this audits a durable duplicate receipt, not the hidden original sync-loop ACK",
        "sqlite_open_contract": "before every consumer/daemon open, a separate Store::open_existing validates without DDL/missing-file creation and explicitly closes; subsequent Owner::open_with_route/Daemon::open still bootstrap SQLite; this does not prove no DDL during the whole host startup",
        "sqlite_open_timing": "sqlite_existing_validation records open/validate and close separately; sqlite_bootstrap_host_open measures the subsequent real host entry; outer reopen/lifecycle totals include both stages",
        "lifecycle_cycles": super::CYCLES,
        "consumer_selection_window": super::WINDOW,
        "timeouts_seconds": {"catalog_publication_progress": 15, "route": 20, "body_transfer_progress": 40, "close": 10},
    }))
}
