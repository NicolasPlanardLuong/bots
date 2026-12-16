//! Unified pure Sans-I/O `StrategyEngine` shared identically by offline simulation and live runner.
//!
//! Traceability:
//! - `REQ-SIM-001`: Single shared pure strategy + virtual-bar state machine invoked by `sim` and `live`.
//! - `REQ-STR-001..010`: Deterministic 6-step per-tick pipeline (`SPEC.md` §5.1).

use std::fmt;

use crate::core::anchor::EmaAnchor;
use crate::core::deadband::DeadbandWindow;
use crate::core::grid::{GridSlots, compute_skip_shift, select_desired_book};
use crate::core::startup::{StartupInputs, StartupOptimizer};
use crate::domain::{
    ActiveSlotMask, BalanceSnapshot, BookTick, ConfirmedFill, DesiredBook, DomainTypeError,
    MoneyError, PairRules, Price, TsMs,
};

/// Typed strategy core errors (`REQ-STR-001..010`, `REQ-SIM-001`).
#[derive(Debug, Clone, PartialEq)]
pub enum EngineError {
    /// Supplied warmup 24h EMA seed $M_0$ is non-positive or non-finite (`REQ-STR-003`).
    InvalidAnchorSeed(f64),
    /// Initial portfolio quote equity $c_0 = Q_0^{\text{quote}} + Q_0^{\text{base}} \cdot P_0 \le 0$ (`REQ-STR-005`).
    NonPositiveInitialEquity,
    /// Fixed-point decimal overflow, underflow, or quantization failure (`REQ-VEN-003`, `REQ-VEN-004`).
    Money(MoneyError),
    /// Domain index, permutation bijection, or book-tick invariant violation (`REQ-STR-004`).
    Domain(DomainTypeError),
}

impl fmt::Display for EngineError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidAnchorSeed(v) => write!(f, "invalid warmup EMA seed: {v}"),
            Self::NonPositiveInitialEquity => {
                f.write_str("initial total equity c_0 must be strictly positive")
            }
            Self::Money(e) => write!(f, "money math error: {e}"),
            Self::Domain(e) => write!(f, "domain invariant error: {e}"),
        }
    }
}

impl std::error::Error for EngineError {}

impl From<MoneyError> for EngineError {
    fn from(value: MoneyError) -> Self {
        Self::Money(value)
    }
}

impl From<DomainTypeError> for EngineError {
    fn from(value: DomainTypeError) -> Self {
        Self::Domain(value)
    }
}

/// Per-tick pure value inputs passed into `StrategyEngine::step` (`REQ-SIM-001`, `REQ-STR-001..010`).
#[derive(Debug, Clone, Copy)]
pub struct TickStepInput<'a> {
    /// Observed event timestamp in milliseconds.
    pub raw_ts: TsMs,
    /// Top-of-book bid (`None` if bid side of book is empty) (`REQ-STR-001`).
    pub raw_bid: Option<Price>,
    /// Top-of-book ask (`None` if ask side of book is empty) (`REQ-STR-001`).
    pub raw_ask: Option<Price>,
    /// Confirmed full fills settled since the previous engine step (`REQ-STR-009`).
    pub confirmed_fills: &'a [ConfirmedFill],
    /// Slots currently holding active or pending-reconciliation venue orders (`REQ-STR-010`).
    pub active_mask: &'a ActiveSlotMask,
    /// Current strategy-allocatable quote and base balances (`REQ-STR-008`).
    pub balances: &'a BalanceSnapshot,
}

/// Deterministic state snapshot and target quotes returned by `StrategyEngine::step` (`REQ-SIM-001`).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct TickStepOutput {
    /// `false` when the book tick was degenerate and skipped as a no-op (`REQ-STR-001`).
    pub tick_accepted: bool,
    /// Current 24h EMA anchor $M_t$ (`REQ-STR-003`).
    pub anchor_m: Option<f64>,
    /// Current 60s log-spread deadband $\delta_t$ (`REQ-STR-002`).
    pub deadband_ln: Option<f64>,
    /// Current cumulative log-shift $\text{shift}_t$ (`REQ-STR-004`, `REQ-STR-010`).
    pub shift_ln: f64,
    /// Signed skip-shift steps applied on this tick (`REQ-STR-010`).
    pub skip_shift_steps: i32,
    /// Desired passive quotes (`<= 2` buys, `<= 2` sells) (`REQ-CFG-001`, `REQ-STR-008`).
    pub desired_book: DesiredBook,
}

/// Pure Sans-I/O strategy state machine shared by offline simulator and live runner (`REQ-SIM-001`).
#[derive(Debug, Clone)]
pub struct StrategyEngine {
    rules: PairRules,
    deadband: DeadbandWindow,
    anchor: EmaAnchor,
    slots: Option<GridSlots>,
    shift_ln: f64,
}

impl StrategyEngine {
    /// Constructs an uninitialized `StrategyEngine` that runs `StartupOptimizer` on the first valid tick (`REQ-SIM-001`, `REQ-STR-003..007`).
    pub fn new(rules: PairRules, ema_seed: Option<f64>) -> Result<Self, EngineError> {
        Ok(Self {
            rules,
            deadband: DeadbandWindow::new(),
            anchor: EmaAnchor::new(ema_seed)?,
            slots: None,
            shift_ln: 0.0,
        })
    }

    /// Executes the locked 6-step per-tick pipeline (`SPEC.md` §5.1) (`REQ-SIM-001`, `REQ-STR-001..010`).
    pub fn step(&mut self, input: TickStepInput<'_>) -> Result<TickStepOutput, EngineError> {
        // Step 1: Validate top-of-book tick (`0 < B_t < A_t` and finite) (`REQ-STR-001`).
        let (Some(bid), Some(ask)) = (input.raw_bid, input.raw_ask) else {
            return Ok(self.noop_output());
        };
        let Ok(tick) = BookTick::try_new(input.raw_ts, bid, ask) else {
            return Ok(self.noop_output());
        };

        let mid_px = tick.mid_f64();
        let ln_spread = tick.ln_spread();

        // Step 2: Update 60s sliding-window deadband delta_t (`REQ-STR-002`) and 24h EMA M_t (`REQ-STR-003`).
        let delta_t = self.deadband.observe(tick.ts(), ln_spread);
        let anchor_m = self.anchor.update(tick.ts(), mid_px, delta_t);

        // Cold/warm startup initialization on first valid tick (`REQ-STR-005..007`).
        if self.slots.is_none() {
            let quote_0 = input.balances.total_quote()?;
            let base_0 = input.balances.total_base()?;
            let plan = StartupOptimizer::optimize(StartupInputs {
                mid_p0: mid_px,
                anchor_m0: anchor_m,
                deadband_0_ln: delta_t,
                quote_0,
                base_0,
            })?;
            self.shift_ln = plan.shift_0;
            self.slots = Some(plan.slots);
        }

        let Some(slots) = self.slots.as_mut() else {
            return Err(EngineError::NonPositiveInitialEquity);
        };

        // Step 3: Apply confirmed full fills, flip slot sides, latch pending_rearm=true, and reorder side pools (`REQ-STR-009`).
        if !input.confirmed_fills.is_empty() {
            let eff_center_pre = anchor_m * self.shift_ln.exp();
            slots.apply_fills_and_reorder(input.confirmed_fills, mid_px, eff_center_pre, delta_t);
        }

        // Step 4: Skipped-order grid shift excluding active_mask and pending_rearm slots (`REQ-STR-010`).
        let skip_outcome = compute_skip_shift(
            slots,
            input.active_mask,
            anchor_m,
            self.shift_ln,
            delta_t,
            &tick,
        );
        self.shift_ln = skip_outcome.new_shift_ln;
        let eff_center = anchor_m * self.shift_ln.exp();

        // Step 5: Clear pending_rearm gates satisfying half-deadband + POST_ONLY BBO + non-losing fill gate (`REQ-STR-009`).
        slots.update_rearm_gates(&tick, mid_px, delta_t, eff_center, &self.rules);

        // Step 6: Emit capital-safe top-2 passive quotes per side (`REQ-STR-008`, `REQ-VEN-004`).
        let desired_book = select_desired_book(
            slots,
            eff_center,
            delta_t,
            &tick,
            input.balances,
            &self.rules,
        )?;

        Ok(TickStepOutput {
            tick_accepted: true,
            anchor_m: Some(anchor_m),
            deadband_ln: Some(delta_t),
            shift_ln: self.shift_ln,
            skip_shift_steps: skip_outcome.steps_applied,
            desired_book,
        })
    }

    fn noop_output(&self) -> TickStepOutput {
        TickStepOutput {
            tick_accepted: false,
            anchor_m: self.anchor.current(),
            deadband_ln: self.deadband.current(),
            shift_ln: self.shift_ln,
            skip_shift_steps: 0,
            desired_book: DesiredBook::empty(),
        }
    }

    /// Active pair precision and minimum order rules (`REQ-VEN-002`).
    pub const fn rules(&self) -> &PairRules {
        &self.rules
    }

    /// Read-only access to the 60s deadband window (`REQ-STR-002`).
    pub const fn deadband(&self) -> &DeadbandWindow {
        &self.deadband
    }

    /// Read-only access to the 24h EMA anchor (`REQ-STR-003`).
    pub const fn anchor(&self) -> &EmaAnchor {
        &self.anchor
    }

    /// Read-only access to the 200-slot virtual grid once initialized (`REQ-STR-004`).
    pub const fn slots(&self) -> Option<&GridSlots> {
        self.slots.as_ref()
    }

    /// Current unbounded grid log-shift $\text{shift}_t$ (`REQ-STR-004`, `REQ-STR-010`).
    pub const fn shift_ln(&self) -> f64 {
        self.shift_ln
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::{BaseQty, QuoteAmount, TradingPair};

    #[test]
    fn strategy_engine_skips_degenerate_ticks_without_mutating_state() {
        let pair = TradingPair::try_new("SOL", "USD").unwrap();
        let rules = PairRules::try_new(
            pair,
            Price::parse_wire("0.01").unwrap(),
            QuoteAmount::parse_wire("0.01").unwrap(),
            BaseQty::parse_wire("0.001").unwrap(),
            BaseQty::parse_wire("0.01").unwrap(),
            QuoteAmount::parse_wire("1").unwrap(),
        )
        .unwrap();

        let mut engine = StrategyEngine::new(rules, None).unwrap();
        let mask = ActiveSlotMask::empty();
        let balances = BalanceSnapshot {
            free_quote: QuoteAmount::parse_wire("25000").unwrap(),
            reserved_quote: QuoteAmount::ZERO,
            free_base: BaseQty::parse_wire("250").unwrap(),
            reserved_base: BaseQty::ZERO,
        };

        // Degenerate before startup: missing ask
        let deg0 = engine
            .step(TickStepInput {
                raw_ts: TsMs::from_millis(1_000),
                raw_bid: Some(Price::parse_wire("100").unwrap()),
                raw_ask: None,
                confirmed_fills: &[],
                active_mask: &mask,
                balances: &balances,
            })
            .unwrap();
        assert!(!deg0.tick_accepted);
        assert!(engine.slots().is_none());

        // Valid tick initializes grid
        let ok1 = engine
            .step(TickStepInput {
                raw_ts: TsMs::from_millis(2_000),
                raw_bid: Some(Price::parse_wire("99.95").unwrap()),
                raw_ask: Some(Price::parse_wire("100.05").unwrap()),
                confirmed_fills: &[],
                active_mask: &mask,
                balances: &balances,
            })
            .unwrap();
        assert!(ok1.tick_accepted);
        assert!(engine.slots().unwrap().verify_bijection());

        // Crossed book tick after init -> pure no-op preserving anchor/deadband/shift
        let deg1 = engine
            .step(TickStepInput {
                raw_ts: TsMs::from_millis(3_000),
                raw_bid: Some(Price::parse_wire("101").unwrap()),
                raw_ask: Some(Price::parse_wire("100").unwrap()),
                confirmed_fills: &[],
                active_mask: &mask,
                balances: &balances,
            })
            .unwrap();
        assert!(!deg1.tick_accepted);
        assert_eq!(deg1.anchor_m, ok1.anchor_m);
        assert_eq!(deg1.deadband_ln, ok1.deadband_ln);
    }
}
