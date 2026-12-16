//! Compile-time locked v2.1 strategy constants, pure-`std` `.env` parser, and runtime configuration.
//!
//! Traceability:
//! - `REQ-CFG-001`: `ACTIVE_ORDERS_PER_SIDE = 2`, `MAX_STRATEGY_ACTIVE_ORDERS = 4`.
//! - `REQ-CFG-002`: `NB_BARS = 200`, `GRID_STEP_LN = 1e-4`, `ADAPTIVE_STEP_SPREAD_ALPHA = 0.25`, `GRID_HALF_RANGE_LN = 1e-2`, `TRIANGULAR_DENOM = 20_100`.
//! - `REQ-CFG-003`: `EMA_HORIZON_SECS = 86_400`.
//! - `REQ-CFG-004`: `DEADBAND_WINDOW_SECS = 60` (`DEADBAND_WINDOW_MS = 60_000`).
//! - `REQ-CFG-005`: Pure-`std` `.env` parsing, `MIN_NOTIONAL_SAFETY_FACTOR_BPS = 10_500`, and `TradingPair` resolution (`TARGET_BASE_CURRENCY`, `TARGET_FIAT_CURRENCY`).
//! - `REQ-CFG-006`: Zero runtime overrides for locked strategy parameters; pure-`std` anti-bloat enforcement.
//! - `REQ-VEN-001`, `REQ-VEN-005..007`, `REQ-STR-004`, `REQ-STR-007..010`, `REQ-EXEC-001..005`.

use std::fmt;
use std::path::PathBuf;

pub use crate::domain::{ACTIVE_ORDERS_PER_SIDE, NB_BARS, TRIANGULAR_DENOM, TradingPair};
use crate::domain::{BaseQty, FixedDecimal, PairRules, Price, QuoteAmount};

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

/// Fixed log-space grid step floor $\Delta = 1\text{ bp} = 10^{-4}$ (`REQ-CFG-002`, `REQ-STR-004`).
pub const GRID_STEP_LN: f64 = 1e-4;

/// Spread-adaptive grid step multiplier $\alpha = 0.25$ (`\Delta_eff(t) = max(\Delta, \alpha * \delta_t)`) (`REQ-CFG-002`, `REQ-STR-004`).
pub const ADAPTIVE_STEP_SPREAD_ALPHA: f64 = 0.25;

/// Continuous bounded inventory skew slope $\kappa = 0.0040$ (`±20 bps` max at $f_{\text{base}} \in \{0, 1\}$) (`REQ-STR-004`).
pub const INVENTORY_SKEW_KAPPA: f64 = 0.0040;

/// Minimum notional safety multiplier in basis points (`10_500 bps = 1.05x min_quote_size`) (`REQ-CFG-005`, `REQ-STR-008`).
pub const MIN_NOTIONAL_SAFETY_FACTOR_BPS: u128 = 10_500;

/// Maximum log-distance stall (`150 bps = 0.015`) before `pending_rearm` / `last_fill_price` yields to skip-shift (`REQ-STR-009`, `REQ-STR-010`).
pub const DEADLOCK_MAX_MID_DRIFT_LN: f64 = 0.015;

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

/// Minimum price difference in `price_step` ticks required (alongside bps threshold) to issue a non-urgent `PUT` replace (`REQ-EXEC-001`).
pub const MIN_REPLACE_PRICE_DIFF_TICKS: u64 = 2;

/// Minimum relative price difference in basis points required (alongside tick threshold) to issue a non-urgent `PUT` replace (`REQ-EXEC-001`).
pub const MIN_REPLACE_PRICE_DIFF_BPS: f64 = 1.0;

/// Minimum resting dwell duration in milliseconds before issuing a non-urgent `PUT` replace (`REQ-EXEC-001`).
pub const MIN_QUOTE_DWELL_MS: u64 = 2_000;

/// Post-placement / post-replace `GET /orders/{id}` indexing visibility grace window (`REQ-VEN-007`, `REQ-EXEC-004`).
pub const VISIBILITY_GRACE_MS: u64 = 1_500;

/// Post-entry reconciliation grace window in `PendingReconcile` (`REQ-EXEC-004`, `REQ-EXEC-005`).
pub const PENDING_RECONCILE_GRACE_MS: u64 = 2_000;

/// Default canonical offline benchmark starting total quote equity (`10,000` whole quote units) (`REQ-EVAL-002`).
pub const DEFAULT_SIM_INITIAL_EQUITY_QUOTE: u128 = 10_000;

/// Default relative path to `market_data/MANIFEST.json` (`REQ-SIM-002`).
pub const DEFAULT_MANIFEST_REL_PATH: &str = "market_data/MANIFEST.json";

/// Default live order-book polling interval (`250 ms >= CLIENT_MIN_INTERVAL_MS = 112 ms`) (`REQ-VEN-006`).
pub const DEFAULT_LIVE_POLL_INTERVAL_MS: u64 = 250;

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
        let value = if let Some(first_byte) = val_trimmed.as_bytes().first().copied()
            && (first_byte == b'"' || first_byte == b'\'')
        {
            let quote = first_byte as char;
            let rest = &val_trimmed[1..];
            let Some(end_offset) = rest.find(quote) else {
                return Err(ConfigError::MalformedDotEnv { line: line_no });
            };
            let trailing = rest[end_offset + 1..].trim();
            if !trailing.is_empty() && !trailing.starts_with('#') {
                return Err(ConfigError::MalformedDotEnv { line: line_no });
            }
            &rest[..end_offset]
        } else if val_trimmed.starts_with('#') {
            ""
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
    let tokens: Vec<String> = args.into_iter().map(|s| s.as_ref().to_string()).collect();
    let Some(subcmd) = tokens.first() else {
        return Err(ConfigError::MissingSubcommand);
    };

    match subcmd.as_str() {
        "sim" => parse_sim_args(&tokens[1..], pair),
        "live" => parse_live_args(&tokens[1..], pair),
        other if is_forbidden_tuning_flag(other) => {
            Err(ConfigError::UnsupportedTuningOverride(other.to_string()))
        }
        other => Err(ConfigError::UnknownSubcommand(other.to_string())),
    }
}

fn is_forbidden_tuning_flag(flag: &str) -> bool {
    let key = flag.split('=').next().unwrap_or(flag);
    matches!(
        key,
        "--nb-bars"
            | "--bars"
            | "--grid-step"
            | "--grid-step-ln"
            | "--grid-half-range"
            | "--grid-half-range-ln"
            | "--active-orders"
            | "--active-orders-per-side"
            | "--max-active-orders"
            | "--ema-horizon"
            | "--ema-horizon-secs"
            | "--deadband-window"
            | "--deadband-window-secs"
            | "--deadband-window-ms"
            | "--startup-shift-penalty"
            | "--shift-penalty-weight"
            | "--max-skip-shift-steps"
            | "--pacing-rps"
            | "--client-pacing-rps"
            | "--client-min-interval-ms"
            | "--visibility-grace-ms"
            | "--pending-reconcile-grace-ms"
            | "--adaptive-step-spread-alpha"
            | "--inventory-skew-kappa"
            | "--min-notional-safety-factor-bps"
            | "--deadlock-max-mid-drift-ln"
            | "--min-replace-price-diff-ticks"
            | "--min-replace-price-diff-bps"
            | "--min-quote-dwell-ms"
            | "--retry-after-ms"
            | "--triangular-denom"
    )
}

fn next_flag_value<'a>(
    flag: &str,
    inline_val: Option<&'a str>,
    iter: &mut std::slice::Iter<'a, String>,
) -> Result<&'a str, ConfigError> {
    if let Some(v) = inline_val {
        if v.is_empty() {
            return Err(ConfigError::InvalidArgument(format!(
                "`{flag}` requires a non-empty value"
            )));
        }
        return Ok(v);
    }
    match iter.next() {
        Some(v) if !v.is_empty() => Ok(v.as_str()),
        _ => Err(ConfigError::InvalidArgument(format!(
            "`{flag}` requires a value"
        ))),
    }
}

fn parse_positive_f64(flag: &str, raw: &str) -> Result<f64, ConfigError> {
    let val = raw.parse::<f64>().map_err(|_| {
        ConfigError::InvalidArgument(format!("invalid numeric value `{raw}` for `{flag}`"))
    })?;
    if !val.is_finite() || val <= 0.0 {
        return Err(ConfigError::InvalidArgument(format!(
            "`{flag}` must be finite and > 0 (got `{raw}`)"
        )));
    }
    Ok(val)
}

fn default_sim_pair_rules(pair: TradingPair) -> Result<PairRules, ConfigError> {
    let price_step = Price::from_raw(1, 2)
        .map_err(|e| ConfigError::InvalidArgument(format!("default price_step: {e}")))?;
    let quote_settle_step = QuoteAmount::from_raw(1, 2)
        .map_err(|e| ConfigError::InvalidArgument(format!("default quote_settle_step: {e}")))?;
    let base_step = BaseQty::from_raw(1, 8)
        .map_err(|e| ConfigError::InvalidArgument(format!("default base_step: {e}")))?;
    let min_base_size = BaseQty::from_raw(1, 5)
        .map_err(|e| ConfigError::InvalidArgument(format!("default min_base_size: {e}")))?;
    let min_quote_size = QuoteAmount::from_raw(1, 0)
        .map_err(|e| ConfigError::InvalidArgument(format!("default min_quote_size: {e}")))?;
    PairRules::try_new(
        pair,
        price_step,
        quote_settle_step,
        base_step,
        min_base_size,
        min_quote_size,
    )
    .map_err(|e| ConfigError::InvalidArgument(e.to_string()))
}

fn parse_sim_args(args: &[String], pair: TradingPair) -> Result<RunMode, ConfigError> {
    let mut manifest_path = PathBuf::from(DEFAULT_MANIFEST_REL_PATH);
    let mut initial_quote: Option<QuoteAmount> = None;
    let mut initial_base: Option<BaseQty> = None;
    let mut ema_seed: Option<f64> = None;

    let mut price_step_opt: Option<Price> = None;
    let mut quote_settle_step_opt: Option<QuoteAmount> = None;
    let mut base_step_opt: Option<BaseQty> = None;
    let mut min_base_opt: Option<BaseQty> = None;
    let mut min_quote_opt: Option<QuoteAmount> = None;

    let mut iter = args.iter();
    while let Some(arg) = iter.next() {
        if is_forbidden_tuning_flag(arg) {
            return Err(ConfigError::UnsupportedTuningOverride(arg.clone()));
        }
        let (flag, inline) = match arg.split_once('=') {
            Some((k, v)) => (k, Some(v)),
            None => (arg.as_str(), None),
        };
        match flag {
            "--manifest" => {
                let v = next_flag_value(flag, inline, &mut iter)?;
                manifest_path = PathBuf::from(v);
            }
            "--initial-quote" => {
                let v = next_flag_value(flag, inline, &mut iter)?;
                let dec = FixedDecimal::parse_strict(v).map_err(|e| {
                    ConfigError::InvalidArgument(format!("`{flag}` invalid decimal `{v}`: {e}"))
                })?;
                initial_quote = Some(QuoteAmount::new(dec));
            }
            "--initial-base" => {
                let v = next_flag_value(flag, inline, &mut iter)?;
                let dec = FixedDecimal::parse_strict(v).map_err(|e| {
                    ConfigError::InvalidArgument(format!("`{flag}` invalid decimal `{v}`: {e}"))
                })?;
                initial_base = Some(BaseQty::new(dec));
            }
            "--ema-seed" => {
                let v = next_flag_value(flag, inline, &mut iter)?;
                ema_seed = Some(parse_positive_f64(flag, v)?);
            }
            "--price-step" => {
                let v = next_flag_value(flag, inline, &mut iter)?;
                let p = Price::parse_wire(v).map_err(|e| {
                    ConfigError::InvalidArgument(format!("`{flag}` invalid price step `{v}`: {e}"))
                })?;
                price_step_opt = Some(p);
            }
            "--quote-settle-step" => {
                let v = next_flag_value(flag, inline, &mut iter)?;
                let q = QuoteAmount::parse_wire(v).map_err(|e| {
                    ConfigError::InvalidArgument(format!("`{flag}` invalid quote step `{v}`: {e}"))
                })?;
                quote_settle_step_opt = Some(q);
            }
            "--base-step" => {
                let v = next_flag_value(flag, inline, &mut iter)?;
                let b = BaseQty::parse_wire(v).map_err(|e| {
                    ConfigError::InvalidArgument(format!("`{flag}` invalid base step `{v}`: {e}"))
                })?;
                base_step_opt = Some(b);
            }
            "--min-base-size" => {
                let v = next_flag_value(flag, inline, &mut iter)?;
                let b = BaseQty::parse_wire(v).map_err(|e| {
                    ConfigError::InvalidArgument(format!(
                        "`{flag}` invalid min base size `{v}`: {e}"
                    ))
                })?;
                min_base_opt = Some(b);
            }
            "--min-quote-size" => {
                let v = next_flag_value(flag, inline, &mut iter)?;
                let q = QuoteAmount::parse_wire(v).map_err(|e| {
                    ConfigError::InvalidArgument(format!(
                        "`{flag}` invalid min quote size `{v}`: {e}"
                    ))
                })?;
                min_quote_opt = Some(q);
            }
            other => {
                return Err(ConfigError::InvalidArgument(format!(
                    "unrecognized `sim` flag `{other}`"
                )));
            }
        }
    }

    let defaults = default_sim_pair_rules(pair.clone())?;
    let rules = PairRules::try_new(
        pair.clone(),
        price_step_opt.unwrap_or(defaults.price_step),
        quote_settle_step_opt.unwrap_or(defaults.quote_settle_step),
        base_step_opt.unwrap_or(defaults.base_step),
        min_base_opt.unwrap_or(defaults.min_base_size),
        min_quote_opt.unwrap_or(defaults.min_quote_size),
    )
    .map_err(|e| ConfigError::InvalidArgument(e.to_string()))?;

    Ok(RunMode::Sim(Box::new(SimRunConfig {
        pair,
        rules,
        manifest_path,
        initial_quote,
        initial_base,
        ema_seed,
    })))
}

fn parse_live_args(args: &[String], pair: TradingPair) -> Result<RunMode, ConfigError> {
    let mut env_file: Option<PathBuf> = None;
    let mut poll_interval_ms: u64 = DEFAULT_LIVE_POLL_INTERVAL_MS;
    let mut ema_seed: Option<f64> = None;

    let mut iter = args.iter();
    while let Some(arg) = iter.next() {
        if is_forbidden_tuning_flag(arg) {
            return Err(ConfigError::UnsupportedTuningOverride(arg.clone()));
        }
        let (flag, inline) = match arg.split_once('=') {
            Some((k, v)) => (k, Some(v)),
            None => (arg.as_str(), None),
        };
        match flag {
            "--env-file" => {
                let v = next_flag_value(flag, inline, &mut iter)?;
                env_file = Some(PathBuf::from(v));
            }
            "--poll-interval-ms" => {
                let v = next_flag_value(flag, inline, &mut iter)?;
                let ms = v.parse::<u64>().map_err(|_| {
                    ConfigError::InvalidArgument(format!("invalid integer `{v}` for `{flag}`"))
                })?;
                if ms < CLIENT_MIN_INTERVAL_MS {
                    return Err(ConfigError::InvalidArgument(format!(
                        "`{flag}` ({ms} ms) must be >= CLIENT_MIN_INTERVAL_MS ({CLIENT_MIN_INTERVAL_MS} ms)"
                    )));
                }
                poll_interval_ms = ms;
            }
            "--ema-seed" => {
                let v = next_flag_value(flag, inline, &mut iter)?;
                ema_seed = Some(parse_positive_f64(flag, v)?);
            }
            other => {
                return Err(ConfigError::InvalidArgument(format!(
                    "unrecognized `live` flag `{other}`"
                )));
            }
        }
    }

    Ok(RunMode::Live(LiveRunConfig {
        pair,
        env_file,
        poll_interval_ms,
        ema_seed,
    }))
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
        let dotenv = "\n# Active pair\nexport TARGET_BASE_CURRENCY=\"SOL\" # base asset\nTARGET_FIAT_CURRENCY='USD' # fiat quote\n";
        let pair = resolve_trading_pair(None, None, Some(dotenv));
        assert!(pair.is_ok());
        if let Ok(p) = pair {
            assert_eq!(p.symbol_dash(), "SOL-USD");
        }

        // Quoted value containing '#' inside quotes + trailing comment (`AUD-013`)
        let inner_hash =
            "KEY_A=\"val#inside\" # trailing comment\nKEY_B='single # inner'\t# tab comment\n";
        let parsed = parse_dotenv(inner_hash).unwrap();
        assert_eq!(
            parsed,
            vec![
                ("KEY_A".to_string(), "val#inside".to_string()),
                ("KEY_B".to_string(), "single # inner".to_string()),
            ]
        );

        // Unclosed quote must fail deterministically (`AUD-013`)
        let unclosed = "TARGET_BASE_CURRENCY=\"SOL\nTARGET_FIAT_CURRENCY=USD\n";
        assert_eq!(
            parse_dotenv(unclosed),
            Err(ConfigError::MalformedDotEnv { line: 1 })
        );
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

    #[test]
    fn parse_cli_args_rejects_locked_strategy_tuning_overrides() {
        let pair = TradingPair::try_new("SOL", "USD").unwrap();
        assert_eq!(
            parse_cli_args(["--nb-bars=100"], pair.clone()),
            Err(ConfigError::UnsupportedTuningOverride(
                "--nb-bars=100".into()
            ))
        );
        assert_eq!(
            parse_cli_args(["sim", "--grid-step-ln", "0.001"], pair.clone()),
            Err(ConfigError::UnsupportedTuningOverride(
                "--grid-step-ln".into()
            ))
        );
        assert_eq!(
            parse_cli_args(["live", "--ema-horizon-secs=3600"], pair.clone()),
            Err(ConfigError::UnsupportedTuningOverride(
                "--ema-horizon-secs=3600".into()
            ))
        );
        assert!(matches!(
            parse_cli_args(["live", "--poll-interval-ms=50"], pair.clone()),
            Err(ConfigError::InvalidArgument(_))
        ));

        let sim = parse_cli_args(
            [
                "sim",
                "--manifest=market_data/MANIFEST.json",
                "--initial-quote=5000",
                "--initial-base=0.1",
                "--ema-seed=50000",
            ],
            pair.clone(),
        )
        .unwrap();
        assert!(matches!(sim, RunMode::Sim(_)));

        let live = parse_cli_args(["live", "--poll-interval-ms=250"], pair).unwrap();
        assert!(matches!(live, RunMode::Live(_)));
    }
}
