use serde::Serialize;
use serde_json::{Value, json};
use std::{io::Write, sync::atomic::Ordering, time::Instant};
use weft_core::{
    ConnectError,
    diagnostics::{self, OperationSnapshot},
    service::Owner,
};

pub const SCHEMA: &str = "aster.scale_documents.v1";
pub type Result<T> = std::result::Result<T, Failure>;

/// Only fixed classifications cross the reporting boundary, never error messages.
#[derive(Debug, Serialize)]
pub struct Failure {
    pub phase: &'static str,
    pub category: &'static str,
    pub code: Option<String>,
    pub cleanup: Vec<Failure>,
}

impl Failure {
    pub fn check(phase: &'static str, category: &'static str) -> Self {
        Self {
            phase,
            category,
            code: None,
            cleanup: Vec::new(),
        }
    }

    pub fn attach(&mut self, result: Result<()>) {
        if let Err(error) = result {
            self.cleanup.push(error);
        }
    }
}

impl From<std::io::Error> for Failure {
    fn from(value: std::io::Error) -> Self {
        Self {
            code: Some(format!("{:?}", value.kind())),
            ..Self::check("io", "io")
        }
    }
}
impl From<serde_json::Error> for Failure {
    fn from(value: serde_json::Error) -> Self {
        Self {
            code: Some(format!("{:?}", value.classify())),
            ..Self::check("json", "json")
        }
    }
}
impl From<ConnectError> for Failure {
    fn from(value: ConnectError) -> Self {
        Self {
            code: Some(format!("{:?}", value.code)),
            ..Self::check("api", "api")
        }
    }
}
impl From<weft_core::items::ItemError> for Failure {
    fn from(value: weft_core::items::ItemError) -> Self {
        use weft_core::items::ItemError;
        let code = match value {
            ItemError::InvalidKey => "InvalidKey",
            ItemError::InvalidMutation => "InvalidMutation",
            ItemError::InvalidVersion => "InvalidVersion",
            ItemError::InvalidBatch => "InvalidBatch",
            ItemError::InvalidPage => "InvalidPage",
            ItemError::NotFound => "NotFound",
            ItemError::Conflict => "Conflict",
            ItemError::BodyNotReady => "BodyNotReady",
            ItemError::Fenced => "Fenced",
            ItemError::StaleVersion => "StaleVersion",
            ItemError::Capacity => "Capacity",
            ItemError::Schema => "Schema",
            ItemError::SchemaViolation => "SchemaViolation",
            ItemError::PropertyNotIndexed { .. } => "PropertyNotIndexed",
            ItemError::RebuildRequired => "RebuildRequired",
            ItemError::Crdt => "Crdt",
            ItemError::Database(_) => "Database",
        };
        Self {
            code: Some(code.into()),
            ..Self::check("store", "item_store")
        }
    }
}

pub trait Context<T> {
    fn at(self, phase: &'static str) -> Result<T>;
}
impl<T, E: Into<Failure>> Context<T> for std::result::Result<T, E> {
    fn at(self, phase: &'static str) -> Result<T> {
        self.map_err(|error| {
            let mut error = error.into();
            error.phase = phase;
            error
        })
    }
}

pub fn require(condition: bool, phase: &'static str, category: &'static str) -> Result<()> {
    if condition {
        Ok(())
    } else {
        Err(Failure::check(phase, category))
    }
}

pub fn emit(event: &'static str, phase: &'static str, mut value: Value) -> Result<()> {
    value["schema"] = json!(SCHEMA);
    value["event"] = json!(event);
    value["phase"] = json!(phase);
    let mut out = std::io::stdout().lock();
    serde_json::to_writer(&mut out, &value).at(phase)?;
    out.write_all(b"\n").at(phase)?;
    out.flush().at(phase)
}

pub fn failure(error: &Failure) {
    // A reporting failure must not replace the original failed operation.
    let mut out = std::io::stderr().lock();
    let _ = serde_json::to_writer(
        &mut out,
        &json!({
            "schema": SCHEMA, "event": "failure", "phase": error.phase,
            "error": error, "passed": false,
        }),
    );
    let _ = out.write_all(b"\n");
}

pub fn elapsed(start: Instant) -> u64 {
    u64::try_from(start.elapsed().as_nanos()).unwrap_or(u64::MAX)
}

pub fn resources(owner: &Owner) -> Value {
    json!({
        "calls": owner.stats.calls.load(Ordering::Relaxed),
        "watches": owner.stats.watches.load(Ordering::Relaxed),
        "buffered": owner.stats.buffered.load(Ordering::Relaxed),
        "sent": owner.stats.sent.load(Ordering::Relaxed),
        "received": owner.stats.received.load(Ordering::Relaxed),
        "stale": owner.stats.stale.load(Ordering::Relaxed),
        "closed": owner.stats.closed.load(Ordering::Relaxed),
        "owner_lifetime_cancelled": owner.lifetime().is_cancelled(),
    })
}

pub fn closed_resources(owner: &Owner) -> bool {
    owner.stats.calls.load(Ordering::Relaxed) == 0
        && owner.stats.watches.load(Ordering::Relaxed) == 0
        && owner.stats.buffered.load(Ordering::Relaxed) == 0
        && owner.stats.closed.load(Ordering::Relaxed)
        && owner.lifetime().is_cancelled()
}

pub fn operations_since(before: &[OperationSnapshot]) -> Result<Vec<OperationSnapshot>> {
    let mut after = diagnostics::snapshot();
    require(
        before.len() == after.len(),
        "observables",
        "operation_set_changed",
    )?;
    for (old, new) in before.iter().zip(&mut after) {
        require(
            old.operation == new.operation,
            "observables",
            "operation_set_changed",
        )?;
        let subtract = |value: u64, previous: u64| {
            value
                .checked_sub(previous)
                .ok_or_else(|| Failure::check("observables", "counter_regressed"))
        };
        new.started = subtract(new.started, old.started)?;
        new.succeeded = subtract(new.succeeded, old.succeeded)?;
        new.failed = subtract(new.failed, old.failed)?;
        new.interrupted = subtract(new.interrupted, old.interrupted)?;
        // in_flight is an end gauge, not a cumulative counter.
        for (new, old) in new.latency_buckets.iter_mut().zip(old.latency_buckets) {
            *new = subtract(*new, old)?;
        }
    }
    Ok(after)
}

pub fn not_measured() -> Value {
    json!({
        "body_read_rpc_count": "not_measured: no public read-call counter; driver performs no body reads during rescan",
        "network_bytes": "not_measured: direct local owner, no transport",
        "sql_bytes": "not_measured: no public byte counter",
        "loro_bytes": "not_measured: no public byte counter",
        "publisher_queue_occupancy": "not_measured: only configured capacity and overflow flag are public",
        "publisher_task_and_watch_count": "not_measured: explicit close result only",
        "database_handles": "not_measured: owner close result is not a handle count",
        "body_cache_occupancy": "not_measured: no public body cache gauge",
        "process_cpu_rss": "not_measured: collect externally with tools/perf_process.py",
        "postgresql": "not_measured", "apple_rendering": "not_measured",
        "multi_endpoint_sync": "not_measured", "os_page_cache_cold": "not_measured",
        "long_term_leaks": "not_measured: bounded open/close experiment only",
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use weft_core::items::ItemError;

    #[test]
    fn item_error_reports_keep_only_fixed_categories() {
        for (code, error) in [
            (
                "PropertyNotIndexed",
                ItemError::PropertyNotIndexed {
                    property: "private-property-name".into(),
                },
            ),
            (
                "Database",
                sea_orm::DbErr::Custom("private-database-detail".into()).into(),
            ),
            ("SchemaViolation", ItemError::SchemaViolation),
            ("RebuildRequired", ItemError::RebuildRequired),
        ] {
            assert_eq!(
                serde_json::to_value(Failure::from(error)).unwrap(),
                json!({
                    "phase": "store",
                    "category": "item_store",
                    "code": code,
                    "cleanup": [],
                })
            );
        }
    }
}
