//! Offline deterministic `StrictCross` replay simulator and 50/50 benchmark evaluation runner.
//!
//! Traceability: `REQ-SIM-001`, `REQ-SIM-002`, `REQ-SIM-003`, `REQ-EVAL-001`, `REQ-EVAL-002`, `REQ-EVAL-003`.

pub mod exchange;
pub mod metrics;
pub mod reader;

pub use exchange::{RestingSimOrder, SimExchange};
pub use metrics::{BenchmarkTracker, EvaluationReport, InvariantAuditSummary, MetricsCollector};
pub use reader::{DatasetManifest, ManifestFileEntry, ManifestReader, RawJsonlTick};

use std::fmt;

use crate::config::{DEFAULT_SIM_INITIAL_EQUITY_QUOTE, SimRunConfig, TRIANGULAR_DENOM};
use crate::core::{EngineError, StrategyEngine, TickStepInput};
use crate::domain::{BaseQty, BookTick, PairRules, QuoteAmount, RoundMode};

/// Offline replay execution and dataset integrity errors (`REQ-SIM-002`, `REQ-SIM-003`).
#[derive(Debug)]
pub enum SimError {
    /// Filesystem I/O failure reading `MANIFEST.json` or daily `.jsonl` files.
    Io(std::io::Error),
    /// Manifest schema mismatch, SHA-256 digest mismatch, or tick-count discrepancy (`REQ-SIM-002`).
    ManifestIntegrity(String),
    /// Dataset or JSONL record `symbol` does not match `pair.symbol_dash()` (`REQ-SIM-002`).
    SymbolMismatch {
        /// Expected `pair.symbol_dash()`.
        expected: String,
        /// Observed dataset `symbol`.
        actual: String,
    },
    /// Malformed JSONL record or unparseable raw decimal lexeme (`REQ-SIM-002`).
    MalformedRecord {
        path: String,
        line: usize,
        reason: String,
    },
    /// Core strategy or decimal accounting error (`REQ-SIM-001`, `REQ-SIM-003`).
    Engine(EngineError),
    /// Replay invariant assertion violated during simulation (`REQ-EVAL-003`).
    InvariantViolation(String),
}

impl fmt::Display for SimError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => write!(f, "simulation file I/O error: {e}"),
            Self::ManifestIntegrity(msg) => {
                write!(f, "market_data manifest integrity failure: {msg}")
            }
            Self::SymbolMismatch { expected, actual } => {
                write!(
                    f,
                    "dataset symbol mismatch: expected `{expected}`, observed `{actual}`"
                )
            }
            Self::MalformedRecord { path, line, reason } => {
                write!(f, "malformed JSONL record at {path}:{line}: {reason}")
            }
            Self::Engine(e) => write!(f, "strategy engine error during replay: {e}"),
            Self::InvariantViolation(msg) => write!(f, "replay invariant violation: {msg}"),
        }
    }
}

impl std::error::Error for SimError {}

impl From<std::io::Error> for SimError {
    fn from(value: std::io::Error) -> Self {
        Self::Io(value)
    }
}

impl From<EngineError> for SimError {
    fn from(value: EngineError) -> Self {
        Self::Engine(value)
    }
}

/// Computes canonical default 50/50 starting portfolio `(initial_quote, initial_base)` in the natural
/// capital regime $c_0 > 20\,100 \cdot \text{min\_quote\_size}$ at first valid mid $P_0$ (`REQ-EVAL-002`, `REQ-CFG-005`).
pub fn resolve_initial_portfolio(
    config: &SimRunConfig,
    first_valid_tick: &BookTick,
) -> Result<(QuoteAmount, BaseQty), EngineError> {
    if config.initial_quote.is_some() || config.initial_base.is_some() {
        let q0 = config.initial_quote.unwrap_or(QuoteAmount::ZERO);
        let b0 = config.initial_base.unwrap_or(BaseQty::ZERO);
        return Ok((q0, b0));
    }

    default_50_50_portfolio(&config.rules, first_valid_tick)
}

/// Constructs a 50/50 initial portfolio (`f_base = 0.5`) in the natural capital regime (`REQ-EVAL-002`).
pub fn default_50_50_portfolio(
    rules: &PairRules,
    first_valid_tick: &BookTick,
) -> Result<(QuoteAmount, BaseQty), EngineError> {
    // Natural regime floor: 2 * 20_100 * min_quote_size (`> 20_100 * min_quote_size`), or DEFAULT_SIM_INITIAL_EQUITY_QUOTE (10,000), whichever is larger.
    let min_q_dec = rules.min_quote_size.as_decimal();
    let natural_floor_factor = crate::domain::FixedDecimal::from_raw(TRIANGULAR_DENOM * 2, 0)?;
    let natural_c0 = min_q_dec.checked_mul(natural_floor_factor)?;
    let default_c0 = crate::domain::FixedDecimal::from_raw(DEFAULT_SIM_INITIAL_EQUITY_QUOTE, 0)?;
    let c0_dec = if natural_c0 > default_c0 {
        natural_c0
    } else {
        default_c0
    };

    // Half equity in quote cash (quantized down to quote_settle_step):
    let half_scale = c0_dec
        .scale()
        .max(rules.quote_settle_step.as_decimal().scale())
        .max(8);
    let half_c0 = c0_dec.mul_ratio_floor_at_scale(1, 2, half_scale)?;
    let quote_0 = QuoteAmount::new(half_c0).quantize(rules.quote_settle_step, RoundMode::Down)?;

    // Half equity in base asset at P_0 = (B_0 + A_0) / 2:
    // base_0 = floor(half_c0 / (P_0 * base_step)) * base_step = floor((2 * half_c0) / ((B_0 + A_0) * base_step)) * base_step
    let two = crate::domain::FixedDecimal::from_raw(2, 0)?;
    let two_half_c0 = half_c0.checked_mul(two)?;
    let bid_plus_ask = first_valid_tick
        .best_bid()
        .as_decimal()
        .checked_add(first_valid_tick.best_ask().as_decimal())?;
    let denom_step = bid_plus_ask.checked_mul(rules.base_step.as_decimal())?;
    let (base_steps, _) = two_half_c0.step_div_rem(denom_step)?;
    let base_m = base_steps
        .checked_mul(rules.base_step.as_decimal().mantissa())
        .ok_or(crate::domain::MoneyError::Overflow)?;
    let base_0 = BaseQty::from_raw(base_m, rules.base_step.as_decimal().scale())?;

    Ok((quote_0, base_0))
}

/// Runs a deterministic offline replay over `market_data/MANIFEST.json` using the shared
/// `StrategyEngine` (`REQ-SIM-001..003`, `REQ-EVAL-001..003`).
pub fn run_simulation(config: &SimRunConfig) -> Result<EvaluationReport, SimError> {
    let manifest = ManifestReader::load_and_verify(&config.manifest_path, &config.pair)?;
    let mut engine = StrategyEngine::new(config.rules.clone(), config.ema_seed)?;
    let mut exchange: Option<SimExchange> = None;
    let mut metrics = MetricsCollector::new();

    ManifestReader::stream_ticks(&config.manifest_path, &manifest, &config.pair, |raw_tick| {
        // Validate book tick before matching on SimExchange (`REQ-STR-001`):
        let valid_tick = match (raw_tick.best_bid, raw_tick.best_ask) {
            (Some(bid), Some(ask)) => BookTick::try_new(raw_tick.ts, bid, ask).ok(),
            _ => None,
        };

        let Some(tick) = valid_tick else {
            // Delegate degenerate tick to StrategyEngine to preserve exact no-op path (`REQ-STR-001`, `REQ-SIM-001`).
            let dummy_balances = exchange
                .as_ref()
                .map_or_else(Default::default, |ex| *ex.balances());
            let mask = exchange
                .as_ref()
                .map_or_else(Default::default, SimExchange::active_slot_mask);
            let out = engine.step(TickStepInput {
                raw_ts: raw_tick.ts,
                raw_bid: raw_tick.best_bid,
                raw_ask: raw_tick.best_ask,
                confirmed_fills: &[],
                active_mask: &mask,
                balances: &dummy_balances,
            })?;
            if out.tick_accepted {
                return Err(SimError::InvariantViolation(String::from(
                    "degenerate book tick unexpectedly accepted",
                )));
            }
            return Ok(());
        };

        // Initialize virtual exchange ledger on the first valid tick (`REQ-EVAL-002`).
        if exchange.is_none() {
            let (q0, b0) = resolve_initial_portfolio(config, &tick)?;
            exchange = Some(SimExchange::new(q0, b0, config.rules.clone()));
        }
        let Some(sim_ex) = exchange.as_mut() else {
            return Err(SimError::InvariantViolation(String::from(
                "SimExchange missing after initialization",
            )));
        };

        // 1. Evaluate StrictCross fills on orders placed at t-1 (`REQ-EVAL-001`).
        let fills = sim_ex.step_strict_cross(&tick)?;
        let fills_count = fills.len();

        // 2. Capture active_mask of remaining resting orders and updated balances (`REQ-STR-010`).
        let active_mask = sim_ex.active_slot_mask();
        let balances = *sim_ex.balances();

        // 3. Step shared StrategyEngine (`REQ-SIM-001`).
        let out = engine.step(TickStepInput {
            raw_ts: tick.ts(),
            raw_bid: Some(tick.best_bid()),
            raw_ask: Some(tick.best_ask()),
            confirmed_fills: &fills,
            active_mask: &active_mask,
            balances: &balances,
        })?;

        // 4. Apply desired passive quotes onto virtual book for tick t+1 (`REQ-EVAL-001`, `REQ-SIM-003`).
        sim_ex.apply_desired_book(tick.ts(), &out.desired_book)?;

        // 5. Audit 100%-tick invariants and record strategy + 50/50 benchmark metrics (`REQ-EVAL-002..003`).
        let Some(slots) = engine.slots() else {
            return Err(SimError::InvariantViolation(String::from(
                "StrategyEngine slots uninitialized after valid tick",
            )));
        };
        metrics.record_tick(
            &tick,
            sim_ex.balances(),
            slots,
            &out.desired_book,
            fills_count,
            out.skip_shift_steps,
        )?;

        Ok(())
    })?;

    metrics.finalize()
}
