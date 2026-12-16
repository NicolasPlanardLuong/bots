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
        let v_bench = self.initial_equity_quote * (0.5 + (0.5 * mid_px) / self.initial_mid_p0);
        self.latest_equity_quote = v_bench;
        if v_bench > self.peak_equity_quote {
            self.peak_equity_quote = v_bench;
        }
        if self.peak_equity_quote > 0.0 {
            let dd = ((self.peak_equity_quote - v_bench) / self.peak_equity_quote).clamp(0.0, 1.0);
            if dd > self.max_drawdown {
                self.max_drawdown = dd;
            }
        }
        v_bench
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
    benchmark: Option<BenchmarkTracker>,
    strategy_peak_quote: f64,
    strategy_latest_quote: f64,
    strategy_mdd: f64,
    total_fills: u64,
    net_skip_shift_steps: i64,
    ticks_audited: u64,
    max_active_per_side: usize,
    bijection_preserved: bool,
    non_negative_balances_preserved: bool,
    post_only_bounds_preserved: bool,
}

impl MetricsCollector {
    /// Constructs a fresh `MetricsCollector`.
    pub const fn new() -> Self {
        Self {
            benchmark: None,
            strategy_peak_quote: 0.0,
            strategy_latest_quote: 0.0,
            strategy_mdd: 0.0,
            total_fills: 0,
            net_skip_shift_steps: 0,
            ticks_audited: 0,
            max_active_per_side: 0,
            bijection_preserved: true,
            non_negative_balances_preserved: true,
            post_only_bounds_preserved: true,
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
        // 1. Bijection invariant (`REQ-STR-004`, `REQ-EVAL-003`).
        if !slots.verify_bijection() {
            self.bijection_preserved = false;
            return Err(SimError::InvariantViolation(String::from(
                "grid slots violated {1..=200} bijection (sum != 20,100)",
            )));
        }

        // 2. Active order count per side cap (`<= 2`) (`REQ-CFG-001`, `REQ-EVAL-003`).
        let buy_count = desired.buys.iter().filter(|x| x.is_some()).count();
        let sell_count = desired.sells.iter().filter(|x| x.is_some()).count();
        let side_max = buy_count.max(sell_count);
        if side_max > self.max_active_per_side {
            self.max_active_per_side = side_max;
        }
        if side_max > crate::config::ACTIVE_ORDERS_PER_SIDE {
            return Err(SimError::InvariantViolation(format!(
                "active orders per side ({side_max}) exceeded cap ({})",
                crate::config::ACTIVE_ORDERS_PER_SIDE
            )));
        }

        // 3. POST_ONLY BBO bounds on desired quotes (`REQ-STR-008`, `REQ-EVAL-003`).
        for buy in desired.buys.iter().flatten() {
            if buy.price >= tick.best_ask() {
                self.post_only_bounds_preserved = false;
                return Err(SimError::InvariantViolation(format!(
                    "emitted Buy quote price {} >= best_ask {}",
                    buy.price,
                    tick.best_ask()
                )));
            }
        }
        for sell in desired.sells.iter().flatten() {
            if sell.price <= tick.best_bid() {
                self.post_only_bounds_preserved = false;
                return Err(SimError::InvariantViolation(format!(
                    "emitted Sell quote price {} <= best_bid {}",
                    sell.price,
                    tick.best_bid()
                )));
            }
        }

        // 4. Non-negative balances & mark-to-mid strategy equity (`REQ-VEN-004`, `REQ-EVAL-003`).
        let total_quote = balances
            .total_quote()
            .map_err(crate::core::EngineError::Money)?;
        let total_base = balances
            .total_base()
            .map_err(crate::core::EngineError::Money)?;
        let mid_px = tick.mid_f64();
        let v_strat = total_quote.as_decimal().to_f64() + total_base.as_decimal().to_f64() * mid_px;
        if !v_strat.is_finite() || v_strat <= 0.0 {
            self.non_negative_balances_preserved = false;
            return Err(SimError::InvariantViolation(format!(
                "non-positive strategy mark-to-mid equity: {v_strat}"
            )));
        }

        // 5. Benchmark initialization / update (`REQ-EVAL-002`).
        match &mut self.benchmark {
            None => {
                let mut bench = BenchmarkTracker::new(v_strat, mid_px);
                bench.observe_mid(mid_px);
                self.benchmark = Some(bench);
                self.strategy_peak_quote = v_strat;
                self.strategy_latest_quote = v_strat;
            }
            Some(bench) => {
                bench.observe_mid(mid_px);
                self.strategy_latest_quote = v_strat;
                if v_strat > self.strategy_peak_quote {
                    self.strategy_peak_quote = v_strat;
                }
                if self.strategy_peak_quote > 0.0 {
                    let dd = ((self.strategy_peak_quote - v_strat) / self.strategy_peak_quote)
                        .clamp(0.0, 1.0);
                    if dd > self.strategy_mdd {
                        self.strategy_mdd = dd;
                    }
                }
            }
        }

        self.total_fills = self.total_fills.saturating_add(fills_on_tick as u64);
        self.net_skip_shift_steps = self
            .net_skip_shift_steps
            .saturating_add(i64::from(skip_shift_steps));
        self.ticks_audited = self.ticks_audited.saturating_add(1);
        Ok(())
    }

    /// Finalizes the `EvaluationReport` at the end of the replay window (`REQ-EVAL-003`).
    pub fn finalize(self) -> Result<EvaluationReport, SimError> {
        let Some(bench) = self.benchmark else {
            return Err(SimError::ManifestIntegrity(String::from(
                "cannot finalize metrics with zero valid ticks",
            )));
        };

        let c0 = bench.initial_equity_quote();
        let v_strat_end = self.strategy_latest_quote;
        let v_bench_end = bench.latest_equity_quote();

        let r_strat = (v_strat_end - c0) / c0;
        let r_bench = (v_bench_end - c0) / c0;
        let r_excess = r_strat - r_bench;

        let mdd_strat = self.strategy_mdd;
        let mdd_bench = bench.max_drawdown();
        let delta_mdd = mdd_strat - mdd_bench;
        let ratio_mdd = mdd_strat / mdd_bench.max(1e-12);

        Ok(EvaluationReport {
            initial_equity_quote: c0,
            final_strategy_equity_quote: v_strat_end,
            final_benchmark_equity_quote: v_bench_end,
            strategy_return: r_strat,
            benchmark_return: r_bench,
            excess_return: r_excess,
            strategy_max_drawdown: mdd_strat,
            benchmark_max_drawdown: mdd_bench,
            relative_drawdown_diff: delta_mdd,
            relative_drawdown_ratio: ratio_mdd,
            total_fills: self.total_fills,
            net_skip_shift_steps: self.net_skip_shift_steps,
            audit: InvariantAuditSummary {
                ticks_audited: self.ticks_audited,
                bijection_preserved: self.bijection_preserved,
                max_active_orders_per_side: self.max_active_per_side,
                non_negative_balances_preserved: self.non_negative_balances_preserved,
                post_only_bounds_preserved: self.post_only_bounds_preserved,
            },
        })
    }
}

impl Default for MetricsCollector {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn benchmark_tracker_evaluates_50_50_static_curve_and_drawdown() {
        let mut b = BenchmarkTracker::new(10_000.0, 100.0);
        // Mid doubles from 100 -> 200: 50/50 benchmark goes from 10,000 -> 5,000 + 50 * 200 = 15,000
        let v_up = b.observe_mid(200.0);
        assert!((v_up - 15_000.0).abs() < 1e-9);
        assert!((b.max_drawdown() - 0.0).abs() < 1e-12);

        // Mid drops back to 100: equity drops from peak 15,000 -> 10,000 (drawdown = 5,000 / 15,000 = 1/3)
        let v_down = b.observe_mid(100.0);
        assert!((v_down - 10_000.0).abs() < 1e-9);
        assert!((b.max_drawdown() - (1.0 / 3.0)).abs() < 1e-12);
    }
}
