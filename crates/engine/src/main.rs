#![forbid(unsafe_code)]

//! Point d'entrée binaire du moteur d'exécution Phase 2 (`--replay | --dry-run | --live-micro`).
//!
//! Zéro `unsafe`, zéro `.unwrap()`/`.expect()`/`panic!()`, zéro secret journalisé.

use std::process::ExitCode;

use engine::cli::{CliAction, parse_env_args};
use engine::runtime::run_engine;
use engine::startup::StartupOptions;

#[tokio::main]
async fn main() -> ExitCode {
    let args = match parse_env_args() {
        Ok(CliAction::Help(text)) => {
            println!("{text}");
            return ExitCode::SUCCESS;
        }
        Ok(CliAction::Run(parsed)) => *parsed,
        Err(err) => {
            eprintln!("error: {err}");
            return ExitCode::from(2);
        }
    };

    match run_engine(args, StartupOptions::default(), None).await {
        Ok(summary) => {
            println!("{}", summary.format_stdout());
            ExitCode::from(summary.exit_code())
        }
        Err(err) => {
            eprintln!("fatal: {err}");
            ExitCode::from(1)
        }
    }
}
