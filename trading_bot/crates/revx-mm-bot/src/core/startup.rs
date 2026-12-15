//! Inventory- and EMA-aware startup split sweep and exact Lagrangian Rearrangement $L_2$ solver.
//!
//! Traceability:
//! - `REQ-CFG-002`: `NB_BARS = 200`, `TRIANGULAR_DENOM = 20_100`, `GRID_STEP_LN = 1e-4`, `GRID_HALF_RANGE_LN = 1e-2`.
//! - `REQ-STR-005`: Split sweep $K_{\text{sell}} \in \{0..=200\}$, $\text{shift}_0(K_{\text{sell}})$, and exact integer distance ranks $r_k$.
//! - `REQ-STR-006`: Rearrangement-Inequality Lagrangian $L_2$-optimal permutation solver ($q_k(m) = r_k + m \cdot \mathbf{1}_{k \in \text{Sell}}$).
//! - `REQ-STR-007`: Lexicographic minimization of $|S_{\text{sell}} - S_{\text{sell}}^*|$ then $J(K_{\text{sell}})$ (`0.20` shift weight).

use crate::config::{GRID_HALF_RANGE_LN, GRID_STEP_LN, NB_BARS, STARTUP_SHIFT_PENALTY_WEIGHT};
use crate::core::engine::EngineError;
use crate::core::grid::GridSlots;
use crate::domain::{BarNum, BaseQty, QuoteAmount};

/// Initial portfolio and price coordinates supplied to `StartupOptimizer` (`REQ-STR-005`).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct StartupInputs {
    /// Initial valid mid price $P_0 = (B_0 + A_0)/2 > 0$.
    pub mid_p0: f64,
    /// Initial 24h EMA anchor $M_0 > 0$.
    pub anchor_m0: f64,
    /// Initial strategy quote cash $Q_0^{\text{quote}} \ge 0$.
    pub quote_0: QuoteAmount,
    /// Initial strategy base inventory $Q_0^{\text{base}} \ge 0$.
    pub base_0: BaseQty,
}

/// Optimal initial grid configuration selected across $K_{\text{sell}} \in \{0..=200\}$ (`REQ-STR-005..007`).
#[derive(Debug, Clone, PartialEq)]
pub struct StartupPlan {
    /// Selected number of `Sell` slots above $P_0$ (`0..=200`).
    pub k_sell: u16,
    /// Rounded target Sell bar-number sum $S_{\text{sell}}^* \in \{0..=20\,100\}$.
    pub target_sell_sum: u32,
    /// Achieved Sell bar-number sum $\sum_{k \in \text{Sell}} n_k$.
    pub achieved_sell_sum: u32,
    /// Secondary objective value $J(K_{\text{sell}}^*)$ (`REQ-STR-007`).
    pub objective_j: f64,
    /// Initial cumulative log-shift $\text{shift}_0(K_{\text{sell}}^*)$ (`REQ-STR-005`).
    pub shift_0: f64,
    /// Validated 200-slot `{1..=200}` bijection with `pending_rearm = false` (`REQ-STR-004`).
    pub slots: GridSlots,
}

/// Pure deterministic startup grid optimizer (`REQ-STR-005`, `REQ-STR-006`, `REQ-STR-007`).
pub struct StartupOptimizer;

impl StartupOptimizer {
    /// Shift penalty weight (`0.20`) normalized against `GRID_HALF_RANGE_LN` (`REQ-STR-007`).
    pub const SHIFT_PENALTY_WEIGHT: f64 = STARTUP_SHIFT_PENALTY_WEIGHT;

    /// Grid step $\Delta = 10^{-4}$ (`REQ-CFG-002`).
    pub const STEP_LN: f64 = GRID_STEP_LN;

    /// Grid half-range $W = 10^{-2}$ (`REQ-CFG-002`).
    pub const HALF_RANGE_LN: f64 = GRID_HALF_RANGE_LN;

    /// Computes $\text{shift}_0(K_{\text{sell}}) = \ln(P_0 / M_0) + (K_{\text{sell}} - 100)\Delta$ (`REQ-STR-005`).
    pub fn shift_for_split(mid_p0: f64, anchor_m0: f64, k_sell: u16) -> f64 {
        let _ = (mid_p0, anchor_m0, k_sell);
        todo!("Phase 3: REQ-STR-005")
    }

    /// Returns feasible Sell sum bounds `(S_min, S_max)` for split `k_sell` (`REQ-STR-006`).
    pub const fn feasible_sell_sum_bounds(k_sell: u16) -> (u32, u32) {
        let k = k_sell as u32;
        let s_min = (k * (k + 1)) / 2;
        let s_max = (k * (401 - k)) / 2;
        (s_min, s_max)
    }

    /// Computes 1-based canonical distance ranks $r_k \in \{1..=200\}$ sorted by `(|2k + 1 - 2K_buy|, k)` (`REQ-STR-005`).
    pub fn canonical_distance_ranks(k_sell: u16) -> [u16; NB_BARS] {
        let _ = k_sell;
        todo!("Phase 3: REQ-STR-005")
    }

    /// Solves the exact $L_2$-optimal `{1..=200}` permutation achieving `clamped_target_sell_sum`
    /// via integer Lagrangian binary search and deterministic adjacent tie swaps (`REQ-STR-006`).
    pub fn solve_l2_permutation(
        k_sell: u16,
        ranks: &[u16; NB_BARS],
        target_sell_sum: u32,
    ) -> [BarNum; NB_BARS] {
        let _ = (k_sell, ranks, target_sell_sum);
        todo!("Phase 3: REQ-STR-006")
    }

    /// Evaluates all 201 splits $K_{\text{sell}} \in \{0..=200\}$ and returns the optimal `StartupPlan` (`REQ-STR-005..007`).
    pub fn optimize(inputs: StartupInputs) -> Result<StartupPlan, EngineError> {
        let _ = inputs;
        todo!("Phase 3: REQ-STR-005, REQ-STR-006, REQ-STR-007")
    }
}
