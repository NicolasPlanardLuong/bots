//! Compile-time locked v2 strategy constants, pure-`std` `.env` parser, and runtime configuration.
//!
//! Traceability:
//! - `REQ-CFG-001`: `ACTIVE_ORDERS_PER_SIDE = 2`, `MAX_STRATEGY_ACTIVE_ORDERS = 4`.
//! - `REQ-CFG-002`: `NB_BARS = 200`, `GRID_STEP_LN = 1e-4`, `GRID_HALF_RANGE_LN = 1e-2`, `TRIANGULAR_DENOM = 20_100`.
//! - `REQ-CFG-003`: `EMA_HORIZON_SECS = 86_400`.
//! - `REQ-CFG-004`: `DEADBAND_WINDOW_SECS = 60` (`DEADBAND_WINDOW_MS = 60_000`).
//! - `REQ-CFG-005`: Pure-`std` `.env` parsing and `TradingPair` resolution (`TARGET_BASE_CURRENCY`, `TARGET_FIAT_CURRENCY`).
//! - `REQ-CFG-006`: Zero runtime overrides for locked strategy parameters; pure-`std` anti-bloat enforcement.
//! - `REQ-VEN-001`, `REQ-VEN-005`, `REQ-VEN-006`, `REQ-VEN-007`, `REQ-STR-007`, `REQ-STR-010`, `REQ-EXEC-002`, `REQ-EXEC-004`.

use std::fmt;
use std::path::PathBuf;

pub use crate::domain::{ACTIVE_ORDERS_PER_SIDE, NB_BARS, TRIANGULAR_DENOM, TradingPair};
use crate::domain::{BaseQty, PairRules, QuoteAmount};

/// Process/dotenv variable key specifying the spot base asset ticker (`REQ-CFG-005`).
pub const ENV_TARGET_BASE_CURRENCY: &str = "TARGET_BASE_CURRENCY";

/// Process/dotenv variable key specifying the spot quote/fiat currency ticker (`REQ-CFG-005`).
pub const ENV_TARGET_FIAT_CURRENCY: &str = "TARGET_FIAT_CURRENCY";

/// Default local dotenv file name read by the binary shell (`REQ-CFG-005`).
pub const DEFAULT_DOTENV_FILENAME: &str = ".env";

/// Locked post-only execution instruction string sent on `LimitOrder` (`REQ-VEN-001`).
pub const POST_ONLY_INSTRUCTION: &str = "POST_ONLY";

/// Hard strategy ceiling across both sides (`2 * 2 = 4`) (`REQ-CFG-001`).
pub const MAX_STRATEGY_ACTIVE_ORDERS: usize = ACTIVE_ORDERS_PER_SIDE * 2;

/// Fixed log-space grid step $\Delta = 1\text{ bp} = 10^{-4}$ (`REQ-CFG-002`, `REQ-STR-004`).
pub const GRID_STEP_LN: f64 = 1e-4;

/// Fixed log-space grid half-range $W = 100\text{ bp} = 1\% = 10^{-2}$ (`REQ-CFG-002`, `REQ-STR-007`).
pub const GRID_HALF_RANGE_LN: f64 = 1e-2;

/// Locked 24-hour continuous-time EMA decay horizon in seconds (`REQ-CFG-003`, `REQ-STR-003`).
pub const EMA_HORIZON_SECS: u64 = 86_400;

/// Locked sliding-window spread deadband horizon in seconds (`REQ-CFG-004`, `REQ-STR-002`).
pub const DEADBAND_WINDOW_SECS: u64 = 60;

/// Locked sliding-window spread deadband horizon in milliseconds (`REQ-CFG-004`, `REQ-STR-002`).
pub const DEADBAND_WINDOW_MS: u64 = DEADBAND_WINDOW_SECS * 1_000;

/// Locked EMA-shift penalty weight (`0.20`) in startup objective $J(K_{\text{sell}})$ (`REQ-STR-007`).
pub const STARTUP_SHIFT_PENALTY_WEIGHT: f64 = 0.20;

/// Hard per-tick iteration cap on skipped-order shifts (`REQ-STR-010`).
pub const MAX_SKIP_SHIFT_STEPS_PER_TICK: usize = 10_000;

/// Hard venue open-order limit per account (`REQ-VEN-005`).
pub const VENUE_HARD_OPEN_ORDER_CAP: usize = 300;

/// Account-wide active-order safety ceiling (`296 < 300`) (`REQ-VEN-005`).
pub const MAX_TOTAL_ACTIVE_ORDERS: usize = 296;

/// Client per-endpoint-family pacing cap (`9 req/s < ~10 req/s`) (`REQ-VEN-006`, `REQ-EXEC-002`).
pub const CLIENT_PACING_RPS: u64 = 9;

/// Minimum inter-request spacing per endpoint family (`ceil(1000 / 9) = 112 ms`) (`REQ-VEN-006`, `REQ-EXEC-002`).
pub const CLIENT_MIN_INTERVAL_MS: u64 = 112;

/// Fallback rate-limit backoff duration when `HTTP 429` omits `Retry-After` (`REQ-VEN-006`, `REQ-EXEC-002`).
pub const DEFAULT_RETRY_AFTER_MS: u64 = 250;

/// Post-placement / post-replace `GET /orders/{id}` indexing visibility grace window (`REQ-VEN-007`, `REQ-EXEC-004`).
pub const VISIBILITY_GRACE_MS: u64 = 600;

/// Default canonical offline benchmark starting total quote equity (`10,000` whole quote units) (`REQ-EVAL-002`).
pub const DEFAULT_SIM_INITIAL_EQUITY_QUOTE: u128 = 10_000;

/// CLI, dotenv, and trading-pair validation errors (`REQ-CFG-005`, `REQ-CFG-006`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfigError {
    /// Expected `sim` or `live` subcommand.
    MissingSubcommand,
    /// Unrecognized subcommand token.
    UnknownSubcommand(String),
    /// Attempted to override a locked compile-time strategy parameter (`REQ-CFG-006`).
    UnsupportedTuningOverride(String),
    /// Missing or invalid filesystem/CLI argument value.
    InvalidArgument(String),
    /// Required environment/dotenv variable was not provided (`REQ-CFG-005`).
    MissingEnvVar(&'static str),
    /// Currency code syntax/length invalid or `base == quote` (`REQ-CFG-005`).
    InvalidTradingPair(String),
    /// Non-empty, non-comment `.env` line lacks a valid `KEY=VALUE` assignment (`REQ-CFG-005`).
    MalformedDotEnv {
        /// 1-based line number in the `.env` text.
        line: usize,
    },
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingSubcommand => f.write_str("missing subcommand (expected `sim` or `live`)"),
            Self::UnknownSubcommand(cmd) => write!(f, "unknown subcommand `{cmd}`"),
            Self::UnsupportedTuningOverride(flag) => {
                write!(
                    f,
                    "locked v2 strategy parameter override `{flag}` is forbidden (REQ-CFG-006)"
                )
            }
            Self::InvalidArgument(msg) => write!(f, "invalid CLI argument: {msg}"),
            Self::MissingEnvVar(key) => {
                write!(f, "missing required configuration variable `{key}`")
            }
            Self::InvalidTradingPair(msg) => write!(f, "invalid trading pair: {msg}"),
            Self::MalformedDotEnv { line } => {
                write!(f, "malformed `.env` assignment at line {line}")
            }
        }
    }
}

impl std::error::Error for ConfigError {}

/// Pure-`std` `.env` parser extracting `(key, value)` pairs while rejecting malformed lines (`REQ-CFG-005`).
pub fn parse_dotenv(contents: &str) -> Result<Vec<(String, String)>, ConfigError> {
    let mut entries = Vec::new();
    for (idx, raw_line) in contents.lines().enumerate() {
        let line_no = idx + 1;
        let trimmed = raw_line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let Some((raw_key, raw_val)) = trimmed.split_once('=') else {
            return Err(ConfigError::MalformedDotEnv { line: line_no });
        };
        let key = raw_key.trim();
        let key = key.strip_prefix("export ").map(str::trim).unwrap_or(key);
        if key.is_empty() || !key.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
            return Err(ConfigError::MalformedDotEnv { line: line_no });
        }

        let val_trimmed = raw_val.trim();
        let value = if val_trimmed.len() >= 2
            && ((val_trimmed.starts_with('"') && val_trimmed.ends_with('"'))
                || (val_trimmed.starts_with('\'') && val_trimmed.ends_with('\'')))
        {
            &val_trimmed[1..val_trimmed.len() - 1]
        } else {
            val_trimmed
                .split_once(" #")
                .or_else(|| val_trimmed.split_once("\t#"))
                .map_or(val_trimmed, |(head, _)| head.trim_end())
        };
        entries.push((key.to_string(), value.to_string()));
    }
    Ok(entries)
}

/// Resolves and validates `TradingPair` from process environment values with `.env` text fallback (`REQ-CFG-005`).
pub fn resolve_trading_pair(
    process_base: Option<&str>,
    process_quote: Option<&str>,
    dotenv_contents: Option<&str>,
) -> Result<TradingPair, ConfigError> {
    let mut dotenv_base: Option<String> = None;
    let mut dotenv_quote: Option<String> = None;

    if let Some(raw) = dotenv_contents {
        for (k, v) in parse_dotenv(raw)? {
            if k == ENV_TARGET_BASE_CURRENCY {
                dotenv_base = Some(v);
            } else if k == ENV_TARGET_FIAT_CURRENCY {
                dotenv_quote = Some(v);
            }
        }
    }

    let base = process_base
        .or(dotenv_base.as_deref())
        .ok_or(ConfigError::MissingEnvVar(ENV_TARGET_BASE_CURRENCY))?;
    let quote = process_quote
        .or(dotenv_quote.as_deref())
        .ok_or(ConfigError::MissingEnvVar(ENV_TARGET_FIAT_CURRENCY))?;

    TradingPair::try_new(base, quote).map_err(ConfigError::InvalidTradingPair)
}

/// Runtime input paths, pair rules, and initial portfolio allocation for offline `StrictCross` replay (`REQ-SIM-002`, `REQ-EVAL-002`).
#[derive(Debug, Clone, PartialEq)]
pub struct SimRunConfig {
    /// Active spot trading pair resolved from `TARGET_BASE_CURRENCY` / `TARGET_FIAT_CURRENCY`.
    pub pair: TradingPair,
    /// Validated tick, settlement, lot, and minimum notional rules for `pair` (`REQ-VEN-002`).
    pub rules: PairRules,
    /// Path to `market_data/MANIFEST.json`.
    pub manifest_path: PathBuf,
    /// Optional explicit starting free quote cash (when `None`, derived from 50/50 split of default benchmark equity at $P_0$).
    pub initial_quote: Option<QuoteAmount>,
    /// Optional explicit starting free base inventory (when `None`, derived from 50/50 split of default benchmark equity at $P_0$).
    pub initial_base: Option<BaseQty>,
    /// Optional warmup 24h EMA anchor seed $M_0 > 0$.
    pub ema_seed: Option<f64>,
}

/// Runtime connection and polling settings for live Revolut X execution (`REQ-CFG-005`, `REQ-CFG-006`, `REQ-VEN-006`).
#[derive(Debug, Clone, PartialEq)]
pub struct LiveRunConfig {
    /// Active spot trading pair resolved from `TARGET_BASE_CURRENCY` / `TARGET_FIAT_CURRENCY`.
    pub pair: TradingPair,
    /// Optional isolated `.env` path passed to the venue client loader.
    pub env_file: Option<PathBuf>,
    /// Order-book polling interval in milliseconds (`>= CLIENT_MIN_INTERVAL_MS`).
    pub poll_interval_ms: u64,
    /// Optional warmup 24h EMA anchor seed $M_0 > 0$.
    pub ema_seed: Option<f64>,
}

/// Top-level execution mode parsed from CLI arguments (`REQ-CFG-006`).
#[derive(Debug, Clone, PartialEq)]
pub enum RunMode {
    /// Offline deterministic historical replay and 50/50 benchmark evaluation.
    Sim(Box<SimRunConfig>),
    /// Live non-blocking Revolut X market-making runner on the configured `TradingPair`.
    Live(LiveRunConfig),
}

/// Parses process arguments and resolved `TradingPair` into `RunMode`, rejecting any attempt to tune locked constants (`REQ-CFG-006`).
pub fn parse_cli_args<I, S>(args: I, pair: TradingPair) -> Result<RunMode, ConfigError>
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    let _ = (args, pair);
    todo!("Phase 3/4: REQ-CFG-006")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolve_pair_prefers_process_vars_over_dotenv() {
        let dotenv = "TARGET_BASE_CURRENCY=SOL\nTARGET_FIAT_CURRENCY=USD\n";
        let pair = resolve_trading_pair(Some("AVAX"), None, Some(dotenv));
        assert!(pair.is_ok());
        if let Ok(p) = pair {
            assert_eq!(p.base(), "AVAX");
            assert_eq!(p.quote(), "USD");
            assert_eq!(p.symbol_dash(), "AVAX-USD");
            assert_eq!(p.symbol_slash(), "AVAX/USD");
        }
    }

    #[test]
    fn resolve_pair_falls_back_to_quoted_and_commented_dotenv() {
        let dotenv = "\n# Active pair\nexport TARGET_BASE_CURRENCY=\"SOL\"\nTARGET_FIAT_CURRENCY=USD # fiat quote\n";
        let pair = resolve_trading_pair(None, None, Some(dotenv));
        assert!(pair.is_ok());
        if let Ok(p) = pair {
            assert_eq!(p.symbol_dash(), "SOL-USD");
        }
    }

    #[test]
    fn resolve_pair_rejects_missing_vars() {
        assert_eq!(
            resolve_trading_pair(None, Some("USD"), None),
            Err(ConfigError::MissingEnvVar(ENV_TARGET_BASE_CURRENCY))
        );
        assert_eq!(
            resolve_trading_pair(Some("SOL"), None, Some("# empty dotenv\n")),
            Err(ConfigError::MissingEnvVar(ENV_TARGET_FIAT_CURRENCY))
        );
    }

    #[test]
    fn resolve_pair_rejects_malformed_dotenv_line() {
        let bad =
            "TARGET_BASE_CURRENCY=SOL\nBROKEN_LINE_WITHOUT_EQUALS\nTARGET_FIAT_CURRENCY=USD\n";
        assert_eq!(
            resolve_trading_pair(Some("SOL"), Some("USD"), Some(bad)),
            Err(ConfigError::MalformedDotEnv { line: 2 })
        );
    }

    #[test]
    fn resolve_pair_rejects_invalid_or_identical_codes() {
        assert!(matches!(
            resolve_trading_pair(Some(""), Some("USD"), None),
            Err(ConfigError::InvalidTradingPair(_))
        ));
        assert!(matches!(
            resolve_trading_pair(Some("S"), Some("USD"), None),
            Err(ConfigError::InvalidTradingPair(_))
        ));
        assert!(matches!(
            resolve_trading_pair(Some("ABCDEFGHIJKLMNOPQ"), Some("USD"), None),
            Err(ConfigError::InvalidTradingPair(_))
        ));
        assert!(matches!(
            resolve_trading_pair(Some("sol"), Some("USD"), None),
            Err(ConfigError::InvalidTradingPair(_))
        ));
        assert!(matches!(
            resolve_trading_pair(Some("SOL-1"), Some("USD"), None),
            Err(ConfigError::InvalidTradingPair(_))
        ));
        assert!(matches!(
            resolve_trading_pair(Some("USD"), Some("USD"), None),
            Err(ConfigError::InvalidTradingPair(_))
        ));
    }
}
