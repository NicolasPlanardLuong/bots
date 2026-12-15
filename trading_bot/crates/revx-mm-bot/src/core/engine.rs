//! Unified pure Sans-I/O `StrategyEngine` shared identically by offline simulation and live runner.
//!
//! Traceability:
//! - `REQ-SIM-001`: Single shared pure strategy + virtual-bar state machine invoked by `sim` and `live`.
//! - `REQ-STR-001..010`: Deterministic 6-step per-tick pipeline (`SPEC.md` §5.1).

use std::fmt;

use crate::core::anchor::EmaAnchor;
use crate::core::deadband::DeadbandWindow;
use crate::core::grid::GridSlots;
use crate::domain::{
    ActiveSlotMask, BalanceSnapshot, ConfirmedFill, DesiredBook, DomainTypeError, MoneyError,
    PairRules, Price, TsMs,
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
        let _ = (self, input);
        todo!("Phase 3: REQ-SIM-001, REQ-STR-001..010")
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
