mod input;
mod measure;
mod prepare;

use aster_ui::{ConversationUi, TurnReader};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::{
    fs::{File, OpenOptions},
    io::{BufReader, Write},
    path::{Path, PathBuf},
    sync::{Arc, atomic::Ordering},
    time::Instant,
};
use weft_core::{client::Client, service::Owner, stats::Stats};

pub type Error = Box<dyn std::error::Error>;
type Result<T> = std::result::Result<T, Error>;
const WORKSPACE: &str = "s17-conversation-scale";
const TITLE: &str = "scale synthetic conversation";
const DIRECTORY_PAGE: u32 = 64;
const ENTRY_PAGE: u32 = 1;
const LIFECYCLES: usize = 20;

fn require(condition: bool, message: &'static str) -> Result<()> {
    if condition {
        Ok(())
    } else {
        Err(std::io::Error::other(message).into())
    }
}

fn ui_error(error: aster_ui::UiError) -> Error {
    // UI messages may originate outside this driver; keep only the typed code.
    std::io::Error::other(format!("typed reader: {}", error.code)).into()
}

struct Args {
    mode: String,
    input: PathBuf,
    output: PathBuf,
    turns: usize,
}

impl Args {
    fn parse() -> Result<Option<Self>> {
        let mut args = std::env::args_os().skip(1);
        let mode = args
            .next()
            .and_then(|v| v.into_string().ok())
            .unwrap_or_default();
        if mode == "--help" || mode == "-h" {
            println!(
                "用法：scale_conversations prepare|measure --input-root PATH --output NEW_DIR --turns N\nprepare 输入为夹具目录；measure 输入为已 prepare 的库目录。输出目录必须不存在。\nN 为 2..10000 的偶数；正式规模为 100/1000/10000。measure 仅严格重开既有库，向最后一个助手回合追加一次固定事件，再关闭重开验证；每个样本需要新 prepare 的库。\n结果写入 NEW_DIR/report.json；正文不会打印。CPU/RSS 由外部 perf_process.py 采集。"
            );
            return Ok(None);
        }
        require(
            matches!(mode.as_str(), "prepare" | "measure"),
            "expected prepare or measure; use --help",
        )?;
        let (mut input, mut output, mut turns) = (None, None, None);
        while let Some(flag) = args.next() {
            let value = args.next().ok_or("missing option value")?;
            match flag.to_str() {
                Some("--input-root") if input.is_none() => input = Some(PathBuf::from(value)),
                Some("--output") if output.is_none() => output = Some(PathBuf::from(value)),
                Some("--turns") if turns.is_none() => {
                    turns = Some(
                        value
                            .to_str()
                            .ok_or("invalid turn count")?
                            .parse::<usize>()?,
                    );
                }
                _ => return Err("unknown or repeated option".into()),
            }
        }
        let turns = turns.ok_or("--turns is required")?;
        require(
            (2..=10_000).contains(&turns) && turns.is_multiple_of(2),
            "turn count must be even and in 2..10000",
        )?;
        Ok(Some(Self {
            mode,
            input: input.ok_or("--input-root is required")?.canonicalize()?,
            output: output.ok_or("--output is required")?,
            turns,
        }))
    }
}

#[derive(Serialize)]
struct Stage {
    name: String,
    elapsed_ns: u64,
    observations: Value,
}

#[derive(Serialize)]
struct Report {
    schema_version: u32,
    mode: String,
    turns: usize,
    transport: &'static str,
    status: &'static str,
    stages: Vec<Stage>,
    checks: Vec<&'static str>,
    limitations: Value,
    error: Option<String>,
    cleanup_errors: Vec<String>,
}

impl Report {
    fn new(args: &Args) -> Self {
        Self {
            schema_version: 1,
            mode: args.mode.clone(),
            turns: args.turns,
            transport: "direct",
            status: "failed",
            stages: vec![],
            checks: vec![],
            limitations: json!({
                "network_bytes": "not_measured", "sql_write_io_bytes": "not_measured",
                "loro_memory_bytes": "not_measured", "process_cpu_rss": "external_perf_process.py",
                "os_cache_cold": false, "apple_rendering": "not_measured",
                "codex_execution": "not_measured", "task_and_database_handle_counts": "not_measured",
                "reader_scope": "one selected turn projection; directory pages are metadata and headers only",
                "resources_scope": "public Owner/Client active calls and watches, not all runtime resources"
            }),
            error: None,
            cleanup_errors: vec![],
        }
    }
    fn stage(&mut self, name: &str, start: Instant, observations: Value) {
        self.stages.push(Stage {
            name: name.into(),
            elapsed_ns: start.elapsed().as_nanos().min(u64::MAX as u128) as u64,
            observations,
        });
    }
}

fn write_json(path: &Path, value: &impl Serialize) -> Result<()> {
    let mut file = OpenOptions::new().write(true).create_new(true).open(path)?;
    serde_json::to_writer_pretty(&mut file, value)?;
    file.write_all(b"\n")?;
    file.sync_all()?;
    Ok(())
}

fn private_dir(path: &Path) -> Result<()> {
    use std::os::unix::fs::DirBuilderExt;
    std::fs::DirBuilder::new().mode(0o700).create(path)?;
    Ok(())
}

fn read_json<T: DeserializeOwned>(path: &Path) -> Result<T> {
    serde_json::from_reader(BufReader::new(File::open(path)?))
        .map_err(|_| std::io::Error::other("invalid driver JSON file").into())
}

fn resources(stats: &Stats) -> Value {
    json!({"calls": stats.calls.load(Ordering::Acquire),
        "watches": stats.watches.load(Ordering::Acquire),
        "buffered": stats.buffered.load(Ordering::Acquire),
        "sent": stats.sent.load(Ordering::Acquire),
        "received": stats.received.load(Ordering::Acquire),
        "stale": stats.stale.load(Ordering::Acquire),
        "closed": stats.closed.load(Ordering::Acquire)})
}

fn drained(stats: &Stats) -> bool {
    stats.calls.load(Ordering::Acquire) == 0
        && stats.watches.load(Ordering::Acquire) == 0
        && stats.buffered.load(Ordering::Acquire) == 0
}

fn sql_files(root: &Path) -> Result<Value> {
    let mut result = serde_json::Map::new();
    for name in ["owner.sqlite", "owner.sqlite-wal", "owner.sqlite-shm"] {
        let value = match std::fs::metadata(root.join(name)) {
            Ok(metadata) => json!({"present": true, "bytes": metadata.len()}),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                json!({"present": false, "bytes": null})
            }
            Err(error) => return Err(error.into()),
        };
        result.insert(name.into(), value);
    }
    Ok(Value::Object(result))
}

/// Own every opened reader/view so all error exits can still await their shutdown.
struct Owned {
    owner: Arc<Owner>,
    client: Client,
    ui: Option<Arc<ConversationUi>>,
    reader: Option<Arc<TurnReader>>,
}

impl Owned {
    async fn open(root: &Path, existing: bool) -> Result<Self> {
        let path = root.join("owner.sqlite");
        if existing {
            require(path.is_file(), "existing SQLite database is missing")?;
        }
        let path = path.to_str().ok_or("SQLite path must be UTF-8")?;
        require(
            !path.contains(['?', '#']),
            "SQLite path must not contain URL delimiters",
        )?;
        let url = format!("sqlite:{path}");
        let owner = if existing {
            Owner::open_existing(&url).await?
        } else {
            Owner::open(&url).await?
        };
        let client = Client::direct(owner.clone());
        Ok(Self {
            owner,
            client,
            ui: None,
            reader: None,
        })
    }
    fn view(&mut self) -> Result<Arc<ConversationUi>> {
        if let Some(ui) = &self.ui {
            return Ok(ui.clone());
        }
        let ui = ConversationUi::new(self.client.clone(), WORKSPACE.into()).map_err(ui_error)?;
        self.ui = Some(ui.clone());
        Ok(ui)
    }
    async fn reader(&mut self, item: &str) -> Result<Arc<TurnReader>> {
        require(self.reader.is_none(), "driver reader window exceeded")?;
        let reader = self
            .view()?
            .open_turn(item.into(), false, ENTRY_PAGE)
            .await
            .map_err(ui_error)?;
        self.reader = Some(reader.clone());
        Ok(reader)
    }
    async fn close_reader(&mut self) -> Result<()> {
        if let Some(reader) = self.reader.take() {
            reader.close().await.map_err(ui_error)?;
        }
        Ok(())
    }
    async fn close_view(&mut self) -> Result<()> {
        let first = self.close_reader().await;
        let second = if let Some(ui) = self.ui.take() {
            ui.close().await.map_err(ui_error)
        } else {
            Ok(())
        };
        first.and(second)
    }
    async fn finish<T>(
        &mut self,
        mut result: Result<T>,
        report: &mut Report,
        label: &str,
    ) -> Result<T> {
        let start = Instant::now();
        let view = self.close_view().await;
        let client_acknowledged = self.client.close().await;
        let client = require(
            client_acknowledged,
            "direct client close was not acknowledged",
        );
        let owner = self.owner.close().await.map_err(|e| -> Error { e.into() });
        let counts = require(
            drained(&self.client.stats)
                && drained(&self.owner.stats)
                && self.client.stats.closed.load(Ordering::Acquire)
                && self.owner.stats.closed.load(Ordering::Acquire),
            "public active resources did not drain/close",
        );
        for cleanup in [view, client, owner, counts] {
            if let Err(error) = cleanup {
                report.cleanup_errors.push(error.to_string());
                if result.is_ok() {
                    result = Err(error);
                }
            }
        }
        report.stage(
            label,
            start,
            json!({"owner": resources(&self.owner.stats), "client": resources(&self.client.stats), "client_close_acknowledged": client_acknowledged}),
        );
        result
    }
}

pub async fn run() -> Result<()> {
    let Some(mut args) = Args::parse()? else {
        return Ok(());
    };
    // Atomic refusal includes empty directories and symlinks; never remove partial output.
    private_dir(&args.output)?;
    args.output = args.output.canonicalize()?;
    let mut report = Report::new(&args);
    let result = if args.mode == "prepare" {
        Box::pin(prepare::run(&args, &mut report)).await
    } else {
        Box::pin(measure::run(&args, &mut report)).await
    };
    report.status = if result.is_ok() { "passed" } else { "failed" };
    report.error = result.as_ref().err().map(ToString::to_string);
    let saved = write_json(&args.output.join("report.json"), &report);
    if result.is_ok() {
        saved?;
    } else if saved.is_err() {
        eprintln!("failed to write report after primary failure");
    }
    result?;
    println!(
        "{}",
        json!({"schema_version": 1, "mode": args.mode, "turns": args.turns, "status": "passed", "report": "report.json"})
    );
    Ok(())
}
