use super::report::{Failure, Result, require};
use std::{collections::BTreeMap, path::PathBuf};

pub const MAX_DOCUMENTS: usize = 1_000;
pub const MIN_CYCLES: usize = 20;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Command {
    Prepare,
    Measure,
    Run,
}

pub struct Args {
    pub command: Command,
    pub input_root: Option<PathBuf>,
    pub output: PathBuf,
    pub documents: usize,
    pub cycles: usize,
}

impl Args {
    pub fn parse() -> Result<Option<Self>> {
        let mut args = std::env::args_os().skip(1);
        let command = args.next().ok_or_else(|| Failure::check("cli", "usage"))?;
        if command == "--help" || command == "-h" {
            eprintln!(
                "文档规模驱动（真实 Publisher / SQLite）\n\
                 prepare --input-root PATH --output PATH --documents N\n\
                 measure --output PATH [--cycles N]\n\
                 run --input-root PATH --output PATH --documents N [--cycles N]\n\
                 N 篇数为 1..1000；cycles 默认 20，范围 20..1000。\n\
                 output 必须是新独立目录；measure 仅接受未测量的 prepare 目录。\n\
                 prepare 需要已安装的 shasum 校验输入 SHA-256；stdout 输出 NDJSON。"
            );
            return Ok(None);
        }
        let command = match command.to_str() {
            Some("prepare") => Command::Prepare,
            Some("measure") => Command::Measure,
            Some("run") => Command::Run,
            _ => return Err(Failure::check("cli", "unknown_command")),
        };
        let mut options = BTreeMap::new();
        while let Some(key) = args.next() {
            let key = key
                .to_str()
                .filter(|key| {
                    matches!(
                        *key,
                        "--input-root" | "--output" | "--documents" | "--cycles"
                    )
                })
                .ok_or_else(|| Failure::check("cli", "unknown_option"))?
                .to_owned();
            let value = args
                .next()
                .ok_or_else(|| Failure::check("cli", "missing_value"))?;
            require(
                options.insert(key, value).is_none(),
                "cli",
                "duplicate_option",
            )?;
        }
        let output = options
            .remove("--output")
            .filter(|value| !value.is_empty())
            .map(PathBuf::from)
            .ok_or_else(|| Failure::check("cli", "output_required"))?;
        let input_root = options.remove("--input-root").map(PathBuf::from);
        let documents = options.remove("--documents");
        let cycles = options.remove("--cycles");
        let number = |value: std::ffi::OsString| {
            value
                .to_str()
                .and_then(|v| v.parse::<usize>().ok())
                .ok_or_else(|| Failure::check("cli", "invalid_number"))
        };
        if command == Command::Measure {
            require(
                input_root.is_none() && documents.is_none(),
                "cli",
                "measure_options",
            )?;
        } else {
            require(
                input_root
                    .as_ref()
                    .is_some_and(|p| !p.as_os_str().is_empty()),
                "cli",
                "input_required",
            )?;
            require(documents.is_some(), "cli", "documents_required")?;
        }
        require(
            command != Command::Prepare || cycles.is_none(),
            "cli",
            "prepare_options",
        )?;
        let documents = documents.map(number).transpose()?.unwrap_or(0);
        let cycles = cycles.map(number).transpose()?.unwrap_or(MIN_CYCLES);
        require(
            command == Command::Measure || (1..=MAX_DOCUMENTS).contains(&documents),
            "cli",
            "documents_range",
        )?;
        require(
            (MIN_CYCLES..=1_000).contains(&cycles),
            "cli",
            "cycles_range",
        )?;
        Ok(Some(Self {
            command,
            input_root,
            output,
            documents,
            cycles,
        }))
    }
}
