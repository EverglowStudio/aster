mod cli;
mod corpus;
mod measure;
mod owned;
mod report;
mod verify;

use std::process::ExitCode;

pub async fn main() -> ExitCode {
    let result = async {
        let Some(args) = cli::Args::parse()? else {
            return Ok(());
        };
        if args.command != cli::Command::Measure {
            corpus::prepare(&args)?;
        }
        if args.command != cli::Command::Prepare {
            measure::run(&args).await?;
        }
        Ok::<(), report::Failure>(())
    }
    .await;
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            report::failure(&error);
            ExitCode::FAILURE
        }
    }
}
