//! Fee-free 50/50 static buy-and-hold benchmark, primary acceptance metrics, and 100%-tick invariant audit.
//!
//! Traceability:
//! - `REQ-CFG-001`, `REQ-STR-004`: Audits `<= 2` active orders/side and `{1..=200}` permutation sum `20,100`.
//! - `REQ-EVAL-002`: Fee-free 50/50 static buy-and-hold benchmark $V_t^{\text{bench}} = \frac{1}{2}c_0 + \frac{c_0}{2P_0}P_t$.
//! - `REQ-EVAL-003`: Excess return $R_{\text{excess}}$, relative max drawdown ($\Delta\text{MDD}$, $\text{MDD}_{\text{ratio}}$), and audit report.

use crate::core::GridSlots;
use crate::domain::{BalanceSnapshot, BookTick, DesiredBook};
use crate::sim::SimError;

/// Running quote equity and peak-to-trough drawdown state for the 50/50 static buy-and-hold benchmark (`REQ-EVAL-002`).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct BenchmarkTracker {
    initial_equity_quote: f64,
    initial_mid_p0: f64,
    peak_equity_quote: f64,
    max_drawdown: f64,
    latest_equity_quote: f64,
}

impl BenchmarkTracker {
    /// Initializes the 50/50 static benchmark from initial quote equity $c_0 > 0$ and initial mid $P_0 > 0$ (`REQ-EVAL-002`).
    pub fn new(initial_equity_quote: f64, initial_mid_p0: f64) -> Self {
        Self {
            initial_equity_quote,
            initial_mid_p0,
            peak_equity_quote: initial_equity_quote,
            max_drawdown: 0.0,
            latest_equity_quote: initial_equity_quote,
        }
    }

    /// Evaluates $V_t^{\text{bench}} = c_0 (0.5 + 0.5 \cdot P_t / P_0)$ and updates running drawdown (`REQ-EVAL-002`).
    pub fn observe_mid(&mut self, mid_px: f64) -> f64 {
        let _ = (self, mid_px);
        todo!("Phase 3: REQ-EVAL-002")
    }

    /// Initial quote equity $c_0$.
    pub const fn initial_equity_quote(&self) -> f64 {
        self.initial_equity_quote
    }

    /// Initial mid $P_0$.
    pub const fn initial_mid_p0(&self) -> f64 {
        self.initial_mid_p0
    }

    /// Running peak benchmark quote equity.
    pub const fn peak_equity_quote(&self) -> f64 {
        self.peak_equity_quote
    }

    /// Maximum fractional benchmark drawdown $\text{MDD}_{\text{bench}} \in [0, 1]$.
    pub const fn max_drawdown(&self) -> f64 {
        self.max_drawdown
    }

    /// Most recent mark-to-mid benchmark quote equity.
    pub const fn latest_equity_quote(&self) -> f64 {
        self.latest_equity_quote
    }
}

/// Summary of 100%-tick invariant assertions verified across an offline replay (`REQ-EVAL-003`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InvariantAuditSummary {
    /// Total valid ticks audited.
    pub ticks_audited: u64,
    /// `true` iff `{bar_num}` formed an exact permutation of `1..=200` (`sum == 20_100`) on all ticks (`REQ-STR-004`).
    pub bijection_preserved: bool,
    /// Observed maximum simultaneous active orders on either side (`<= 2`) (`REQ-CFG-001`).
    pub max_active_orders_per_side: usize,
    /// `true` iff `free_quote >= 0` and `free_base >= 0` held on every tick (`REQ-VEN-004`).
    pub non_negative_balances_preserved: bool,
    /// `true` iff every placed order satisfied $p_{\text{buy}} < A_t$ and $p_{\text{sell}} > B_t$ (`REQ-STR-008`).
    pub post_only_bounds_preserved: bool,
}

/// Terminal strategy vs. 50/50 benchmark evaluation report (`REQ-EVAL-002`, `REQ-EVAL-003`).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct EvaluationReport {
    /// Starting mark-to-mid quote equity $c_0$.
    pub initial_equity_quote: f64,
    /// Terminal strategy mark-to-mid quote equity $V_{t_{\text{end}}}^{\text{strat}}$.
    pub final_strategy_equity_quote: f64,
    /// Terminal 50/50 benchmark quote equity $V_{t_{\text{end}}}^{\text{bench}}$.
    pub final_benchmark_equity_quote: f64,
    /// Fractional strategy return $R_{\text{strat}}$.
    pub strategy_return: f64,
    /// Fractional benchmark return $R_{\text{bench}}$.
    pub benchmark_return: f64,
    /// Primary metric 1: excess return $R_{\text{excess}} = R_{\text{strat}} - R_{\text{bench}}$ (`REQ-EVAL-003`).
    pub excess_return: f64,
    /// Maximum strategy drawdown $\text{MDD}_{\text{strat}} \in [0, 1]$.
    pub strategy_max_drawdown: f64,
    /// Maximum benchmark drawdown $\text{MDD}_{\text{bench}} \in [0, 1]$.
    pub benchmark_max_drawdown: f64,
    /// Primary metric 2a: $\Delta\text{MDD} = \text{MDD}_{\text{strat}} - \text{MDD}_{\text{bench}}$ (`REQ-EVAL-003`).
    pub relative_drawdown_diff: f64,
    /// Primary metric 2b: $\text{MDD}_{\text{ratio}} = \text{MDD}_{\text{strat}} / \max(\text{MDD}_{\text{bench}}, 10^{-12})$ (`REQ-EVAL-003`).
    pub relative_drawdown_ratio: f64,
    /// Total executed `StrictCross` maker fills.
    pub total_fills: u64,
    /// Net cumulative signed skip-shift steps (`REQ-STR-010`).
    pub net_skip_shift_steps: i64,
    /// Invariant audit verification summary (`REQ-EVAL-003`).
    pub audit: InvariantAuditSummary,
}

/// Streaming collector tracking strategy quote equity, 50/50 benchmark equity, and per-tick invariants (`REQ-EVAL-002`, `REQ-EVAL-003`).
#[derive(Debug, Clone)]
pub struct MetricsCollector {
    #[allow(dead_code)] // Phase 2 stub
    benchmark: Option<BenchmarkTracker>,
    #[allow(dead_code)] // Phase 2 stub
    strategy_peak_quote: f64,
    #[allow(dead_code)] // Phase 2 stub
    strategy_mdd: f64,
    #[allow(dead_code)] // Phase 2 stub
    total_fills: u64,
    #[allow(dead_code)] // Phase 2 stub
    net_skip_shift_steps: i64,
    #[allow(dead_code)] // Phase 2 stub
    ticks_audited: u64,
    #[allow(dead_code)] // Phase 2 stub
    max_active_per_side: usize,
}

impl MetricsCollector {
    /// Constructs a fresh `MetricsCollector`.
    pub const fn new() -> Self {
        Self {
            benchmark: None,
            strategy_peak_quote: 0.0,
            strategy_mdd: 0.0,
            total_fills: 0,
            net_skip_shift_steps: 0,
            ticks_audited: 0,
            max_active_per_side: 0,
        }
    }

    /// Audits tick invariants and updates strategy + 50/50 benchmark curves (`REQ-EVAL-002`, `REQ-EVAL-003`).
    pub fn record_tick(
        &mut self,
        tick: &BookTick,
        balances: &BalanceSnapshot,
        slots: &GridSlots,
        desired: &DesiredBook,
        fills_on_tick: usize,
        skip_shift_steps: i32,
    ) -> Result<(), SimError> {
        let _ = (
            self,
            tick,
            balances,
            slots,
            desired,
            fills_on_tick,
            skip_shift_steps,
        );
        todo!("Phase 3: REQ-EVAL-002, REQ-EVAL-003")
    }

    /// Finalizes the `EvaluationReport` at the end of the replay window (`REQ-EVAL-003`).
    pub fn finalize(self) -> Result<EvaluationReport, SimError> {
        let _ = self;
        todo!("Phase 3: REQ-EVAL-003")
    }
}

impl Default for MetricsCollector {
    fn default() -> Self {
        Self::new()
    }
}
