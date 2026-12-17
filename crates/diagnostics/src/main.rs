#![forbid(unsafe_code)]

//! Point d'entrée CLI de `diagnostics` (`REQ-DIA-001`..`012`, `REQ-OPS-001`, `REQ-OPS-002`).

use std::process::ExitCode;

use diagnostics::cli::{CliAction, parse_env_args};
use diagnostics::run_diagnostics;

fn main() -> ExitCode {
    let config = match parse_env_args() {
        Ok(CliAction::Help(text)) => {
            println!("{text}");
            return ExitCode::SUCCESS;
        }
        Ok(CliAction::Run(cfg)) => cfg,
        Err(err) => {
            eprintln!("diagnostics CLI error: {err}");
            return ExitCode::FAILURE;
        }
    };

    match run_diagnostics(&config) {
        Ok(report) => {
            println!(
                "diagnostics completed: valid_envelopes={}, malformed_lines={}, out_md={}, out_json={}",
                report.volet_1_transport.valid_envelopes,
                report.volet_1_transport.malformed_lines,
                config.out_md.display(),
                config.out_json.display()
            );
            ExitCode::SUCCESS
        }
        Err(err) => {
            eprintln!("diagnostics error: {err}");
            ExitCode::FAILURE
        }
    }
}
