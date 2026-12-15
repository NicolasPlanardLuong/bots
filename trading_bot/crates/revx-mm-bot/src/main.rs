//! Binary entrypoint for `revx-mm-bot` (`sim` offline replay and `live` Revolut X execution).
//!
//! Traceability: `REQ-CFG-005`, `REQ-CFG-006`, `REQ-SIM-001`, `REQ-EXEC-001..005`.

use std::io::ErrorKind;
use std::process::ExitCode;

use revx_mm_bot::config::{
    DEFAULT_DOTENV_FILENAME, ENV_TARGET_BASE_CURRENCY, ENV_TARGET_FIAT_CURRENCY, RunMode,
    parse_cli_args, resolve_trading_pair,
};

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.is_empty() {
        return ExitCode::SUCCESS;
    }

    let process_base = std::env::var(ENV_TARGET_BASE_CURRENCY).ok();
    let process_quote = std::env::var(ENV_TARGET_FIAT_CURRENCY).ok();
    let dotenv_raw = match std::fs::read_to_string(DEFAULT_DOTENV_FILENAME) {
        Ok(contents) => Some(contents),
        Err(err) if err.kind() == ErrorKind::NotFound => None,
        Err(err) => {
            eprintln!("failed to read `{DEFAULT_DOTENV_FILENAME}`: {err}");
            return ExitCode::FAILURE;
        }
    };

    let pair = match resolve_trading_pair(
        process_base.as_deref(),
        process_quote.as_deref(),
        dotenv_raw.as_deref(),
    ) {
        Ok(pair) => pair,
        Err(err) => {
            eprintln!("configuration error: {err}");
            return ExitCode::FAILURE;
        }
    };

    match parse_cli_args(&args, pair) {
        Ok(RunMode::Sim(_sim_cfg)) => {
            todo!("Phase 3: REQ-SIM-001..003, REQ-EVAL-001..003")
        }
        Ok(RunMode::Live(_live_cfg)) => {
            todo!("Phase 4: REQ-EXEC-001..005")
        }
        Err(err) => {
            eprintln!("configuration error: {err}");
            ExitCode::FAILURE
        }
    }
}
