#![forbid(unsafe_code)]

//! Point d'entrée Tokio de `observer`, validation pré-réseau, signaux et arrêt `<= 5 s` (`REQ-OBS-002`, `REQ-OBS-003`, `REQ-OBS-005`, `REQ-OBS-006`, `REQ-OBS-012`, `REQ-OPS-002`).

use std::process::ExitCode;
use std::time::Duration;

use domain::ShutdownReason;
use observer::cli::{CliAction, parse_env_args};
use observer::disk::ensure_out_dir_and_check_free_space;
use observer::writer::trigger_shutdown;
use observer::{PreparedFeed, run_with_clients};
use revx_client::{Client, ClientConfig};
use tokio::sync::watch;

#[tokio::main]
async fn main() -> ExitCode {
    let config = match parse_env_args() {
        Ok(CliAction::Help(usage)) => {
            println!("{usage}");
            return ExitCode::SUCCESS;
        }
        Ok(CliAction::Run(cfg)) => cfg,
        Err(err) => {
            eprintln!("observer configuration error: {err}");
            return ExitCode::FAILURE;
        }
    };

    if let Err(err) = config.validate_env_files() {
        eprintln!("observer startup validation failed: {err}");
        return ExitCode::FAILURE;
    }

    if let Err(err) = ensure_out_dir_and_check_free_space(&config.out_dir, config.min_free_mib) {
        eprintln!("observer disk check failed: {err}");
        return ExitCode::FAILURE;
    }

    let client_config = ClientConfig {
        connect_timeout: Duration::from_secs(3),
        request_timeout: Duration::from_secs(5),
        tcp_nodelay: true,
        ..Default::default()
    };

    let mut prepared_feeds = Vec::with_capacity(config.feeds.len());
    for feed in &config.feeds {
        match Client::from_env_file_with_config(&feed.env_file, client_config) {
            Ok(client) => prepared_feeds.push(PreparedFeed {
                label: feed.label.clone(),
                symbol: feed.symbol.clone(),
                client,
            }),
            Err(_) => {
                eprintln!(
                    "observer failed to initialize isolated client for feed '{}'",
                    feed.label
                );
                return ExitCode::FAILURE;
            }
        }
    }

    let (shutdown_tx, _) = watch::channel::<Option<ShutdownReason>>(None);
    let signal_tx = shutdown_tx.clone();
    let signal_handle = tokio::spawn(async move {
        wait_for_termination_signal().await;
        trigger_shutdown(&signal_tx, ShutdownReason::SignalInterrupt);
    });

    let report = match run_with_clients(config, prepared_feeds, shutdown_tx).await {
        Ok(rep) => rep,
        Err(err) => {
            signal_handle.abort();
            eprintln!("observer failed to start writer: {err}");
            return ExitCode::FAILURE;
        }
    };

    signal_handle.abort();
    let _ = signal_handle.await;

    if report.fatal_feeds_count == 0 && report.shutdown_reason != ShutdownReason::WriterIoError {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

#[cfg(unix)]
async fn wait_for_termination_signal() {
    use tokio::signal::unix::{SignalKind, signal};

    let mut sigint = signal(SignalKind::interrupt()).ok();
    let mut sigterm = signal(SignalKind::terminate()).ok();

    tokio::select! {
        () = async {
            match sigint.as_mut() {
                Some(s) => {
                    let _ = s.recv().await;
                }
                None => std::future::pending::<()>().await,
            }
        } => {}
        () = async {
            match sigterm.as_mut() {
                Some(s) => {
                    let _ = s.recv().await;
                }
                None => std::future::pending::<()>().await,
            }
        } => {}
    }
}

#[cfg(not(unix))]
async fn wait_for_termination_signal() {
    let _ = tokio::signal::ctrl_c().await;
}
