//! Binary entrypoint for `revx-mm-bot` (`sim` offline replay and `live` Revolut X execution).
//!
//! Traceability: `REQ-CFG-005`, `REQ-CFG-006`, `REQ-SIM-001`, `REQ-EXEC-001..005`.

#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]

use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::OnceLock;

use revx_client::Client;
use revx_mm_bot::config::{
    DEFAULT_DOTENV_FILENAME, ENV_TARGET_BASE_CURRENCY, ENV_TARGET_FIAT_CURRENCY, LiveRunConfig,
    RunMode, parse_cli_args, resolve_trading_pair,
};
use revx_mm_bot::live::{LiveRunner, RandomV4CidSource, RevxVenueAdapter};
use revx_mm_bot::sim::{EvaluationReport, run_simulation};

fn find_dotenv_path(explicit: Option<&Path>) -> Option<PathBuf> {
    if let Some(p) = explicit {
        return Some(p.to_path_buf());
    }
    let mut dir = std::env::current_dir().ok()?;
    loop {
        let candidate = dir.join(DEFAULT_DOTENV_FILENAME);
        if candidate.is_file() {
            return Some(candidate);
        }
        if !dir.pop() {
            return None;
        }
    }
}

fn extract_explicit_env_file(args: &[String]) -> Option<PathBuf> {
    let mut iter = args.iter();
    while let Some(arg) = iter.next() {
        if let Some(val) = arg.strip_prefix("--env-file=") {
            if !val.is_empty() {
                return Some(PathBuf::from(val));
            }
        } else if arg == "--env-file"
            && let Some(val) = iter.next()
            && !val.is_empty()
        {
            return Some(PathBuf::from(val));
        }
    }
    None
}

fn main() -> ExitCode {
    init_stderr_tracing();

    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.is_empty() {
        eprintln!(
            "usage: revx-mm-bot <sim|live> [options]\nerror: missing subcommand (expected `sim` or `live`)"
        );
        return ExitCode::FAILURE;
    }

    let explicit_env = extract_explicit_env_file(&args);
    let dotenv_path = find_dotenv_path(explicit_env.as_deref());

    let process_base = std::env::var(ENV_TARGET_BASE_CURRENCY).ok();
    let process_quote = std::env::var(ENV_TARGET_FIAT_CURRENCY).ok();
    let dotenv_raw = match dotenv_path.as_deref() {
        Some(path) => match std::fs::read_to_string(path) {
            Ok(contents) => Some(contents),
            Err(err) if err.kind() == ErrorKind::NotFound && explicit_env.is_none() => None,
            Err(err) => {
                eprintln!("failed to read `{}`: {err}", path.display());
                return ExitCode::FAILURE;
            }
        },
        None => None,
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
        Ok(RunMode::Sim(sim_cfg)) => match run_simulation(&sim_cfg) {
            Ok(report) => {
                print_sim_report(&sim_cfg.pair.symbol_dash(), &report);
                ExitCode::SUCCESS
            }
            Err(err) => {
                eprintln!("simulation error: {err}");
                ExitCode::FAILURE
            }
        },
        Ok(RunMode::Live(live_cfg)) => run_live_mode(live_cfg),
        Err(err) => {
            eprintln!("configuration error: {err}");
            ExitCode::FAILURE
        }
    }
}

fn print_sim_report(symbol: &str, r: &EvaluationReport) {
    println!("=== revx-mm-bot v2 StrictCross Replay Report ({symbol}) ===");
    println!("ticks_audited             : {}", r.audit.ticks_audited);
    println!("initial_equity_quote      : {:.8}", r.initial_equity_quote);
    println!(
        "final_strategy_equity     : {:.8}",
        r.final_strategy_equity_quote
    );
    println!(
        "final_benchmark_equity    : {:.8}",
        r.final_benchmark_equity_quote
    );
    println!("R_strat                   : {:+.8}", r.strategy_return);
    println!("R_bench                   : {:+.8}", r.benchmark_return);
    println!("R_excess                  : {:+.8}", r.excess_return);
    println!("MDD_strat                 : {:.8}", r.strategy_max_drawdown);
    println!(
        "MDD_bench                 : {:.8}",
        r.benchmark_max_drawdown
    );
    println!(
        "Delta_MDD                 : {:+.8}",
        r.relative_drawdown_diff
    );
    println!(
        "MDD_ratio                 : {:.8}",
        r.relative_drawdown_ratio
    );
    println!("total_fills               : {}", r.total_fills);
    println!("net_skip_shift_steps      : {}", r.net_skip_shift_steps);
    println!(
        "audit.bijection_preserved : {}",
        r.audit.bijection_preserved
    );
    println!(
        "audit.max_active_per_side : {}",
        r.audit.max_active_orders_per_side
    );
    println!(
        "audit.non_neg_balances    : {}",
        r.audit.non_negative_balances_preserved
    );
    println!(
        "audit.post_only_bounds    : {}",
        r.audit.post_only_bounds_preserved
    );
    let _ = std::io::stdout().flush();
}

fn run_live_mode(live_cfg: LiveRunConfig) -> ExitCode {
    let client_res = match &live_cfg.env_file {
        Some(path) => Client::from_env_file(path),
        None => Client::from_env(),
    };
    let client = match client_res {
        Ok(c) => c,
        Err(err) => {
            tracing::error!(%err, "failed to initialize Revolut X client");
            return ExitCode::FAILURE;
        }
    };

    let rt = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(err) => {
            tracing::error!(%err, "failed to build tokio runtime");
            return ExitCode::FAILURE;
        }
    };

    let adapter = RevxVenueAdapter::new(client, live_cfg.pair.clone());
    let mut runner = LiveRunner::new(live_cfg, adapter, RandomV4CidSource);

    let outcome = rt.block_on(async {
        let shutdown = wait_for_shutdown_flag();
        runner.run_until_shutdown(shutdown).await
    });

    let _ = std::io::stderr().flush();
    match outcome {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            tracing::error!(%err, "live runner exited with error");
            let _ = std::io::stderr().flush();
            ExitCode::FAILURE
        }
    }
}

async fn wait_for_shutdown_flag() {
    #[cfg(unix)]
    {
        let mut sigterm =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok();
        match &mut sigterm {
            Some(term) => {
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => {}
                    _ = term.recv() => {}
                }
            }
            None => {
                let _ = tokio::signal::ctrl_c().await;
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

/// Minimal pure-`std` `tracing::Subscriber` emitting structured key-value lines to `stderr`
/// without requiring any external `tracing-subscriber` crate (preserving `Cargo.lock` anti-bloat).
struct StderrJsonSubscriber;

struct KvVisitor {
    buf: String,
}

impl KvVisitor {
    fn new() -> Self {
        Self {
            buf: String::with_capacity(128),
        }
    }
}

impl tracing::field::Visit for KvVisitor {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        use std::fmt::Write as _;
        if !self.buf.is_empty() {
            self.buf.push(' ');
        }
        let _ = write!(&mut self.buf, "{}={:?}", field.name(), value);
    }

    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        use std::fmt::Write as _;
        if !self.buf.is_empty() {
            self.buf.push(' ');
        }
        let _ = write!(&mut self.buf, "{}={:?}", field.name(), value);
    }
}

impl tracing::Subscriber for StderrJsonSubscriber {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        metadata.level() <= &tracing::Level::INFO
    }

    fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        if !self.enabled(event.metadata()) {
            return;
        }
        let mut visitor = KvVisitor::new();
        event.record(&mut visitor);
        let ts_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0u128, |d| d.as_millis());
        let mut stderr = std::io::stderr().lock();
        let _ = writeln!(
            stderr,
            "ts_ms={ts_ms} level={} target={} {}",
            event.metadata().level(),
            event.metadata().target(),
            visitor.buf
        );
    }

    fn enter(&self, _span: &tracing::span::Id) {}

    fn exit(&self, _span: &tracing::span::Id) {}
}

fn init_stderr_tracing() {
    static INIT: OnceLock<()> = OnceLock::new();
    INIT.get_or_init(|| {
        let _ = tracing::subscriber::set_global_default(StderrJsonSubscriber);
    });
}
