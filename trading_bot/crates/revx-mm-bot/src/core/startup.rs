//! Inventory- and EMA-aware startup split sweep and exact Lagrangian Rearrangement $L_2$ solver.
//!
//! Traceability:
//! - `REQ-CFG-002`: `NB_BARS = 200`, `TRIANGULAR_DENOM = 20_100`, `GRID_STEP_LN = 1e-4`, `GRID_HALF_RANGE_LN = 1e-2`.
//! - `REQ-STR-005`: Split sweep $K_{\text{sell}} \in \{0..=200\}$, $\text{shift}_0(K_{\text{sell}})$, and exact integer distance ranks $r_k$.
//! - `REQ-STR-006`: Rearrangement-Inequality Lagrangian $L_2$-optimal permutation solver ($q_k(m) = r_k + m \cdot \mathbf{1}_{k \in \text{Sell}}$).
//! - `REQ-STR-007`: Lexicographic minimization of $|S_{\text{sell}} - S_{\text{sell}}^*|$ then $J(K_{\text{sell}})$ (`0.20` shift weight).

use crate::config::{
    GRID_HALF_RANGE_LN, GRID_STEP_LN, NB_BARS, STARTUP_SHIFT_PENALTY_WEIGHT, TRIANGULAR_DENOM,
};
use crate::core::engine::EngineError;
use crate::core::grid::{GridSlots, deadband_half_gap_ln};
use crate::domain::{BarNum, BarSide, BaseQty, GridSlot, QuoteAmount};

/// Initial portfolio and price coordinates supplied to `StartupOptimizer` (`REQ-STR-005`).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct StartupInputs {
    /// Initial valid mid price $P_0 = (B_0 + A_0)/2 > 0$.
    pub mid_p0: f64,
    /// Initial 24h EMA anchor $M_0 > 0$.
    pub anchor_m0: f64,
    /// Initial log-spread deadband $\delta_0 = \ln(A_0 / B_0) > 0$ (`REQ-STR-002`, `REQ-STR-005`).
    pub deadband_0_ln: f64,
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
    /// Initial deadband half-spacing $g_0 = \max(0, \frac{1}{2}\delta_0 - \frac{1}{2}\Delta)$ (`REQ-STR-004`, `REQ-STR-005`).
    pub gap_0_ln: f64,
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
        (mid_p0 / anchor_m0).ln() + (f64::from(k_sell) - 100.0) * Self::STEP_LN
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
        let k_sell_clamped = k_sell.min(NB_BARS as u16) as i32;
        let k_buy = (NB_BARS as i32) - k_sell_clamped;

        let mut order: [(i32, usize); NB_BARS] = [(0, 0); NB_BARS];
        for (k, slot) in order.iter_mut().enumerate() {
            let d_int = (2 * (k as i32) + 1 - 2 * k_buy).abs();
            *slot = (d_int, k);
        }
        order.sort_unstable();

        let mut ranks = [0u16; NB_BARS];
        for (pos, &(_, k)) in order.iter().enumerate() {
            ranks[k] = (pos as u16) + 1;
        }
        ranks
    }

    /// Solves the exact $L_2$-optimal `{1..=200}` permutation achieving `clamped_target_sell_sum`
    /// via integer Lagrangian binary search and deterministic adjacent tie swaps (`REQ-STR-006`).
    pub fn solve_l2_permutation(
        k_sell: u16,
        ranks: &[u16; NB_BARS],
        target_sell_sum: u32,
    ) -> [BarNum; NB_BARS] {
        let k_sell_clamped = k_sell.min(NB_BARS as u16);
        let k_buy = NB_BARS - (k_sell_clamped as usize);
        let (s_min, s_max) = Self::feasible_sell_sum_bounds(k_sell_clamped);
        let s_target = target_sell_sum.clamp(s_min, s_max);

        // Fallback valid BarNum(1) initializer (never exposed; every index 0..200 is overwritten).
        let default_bn = match BarNum::new(1) {
            Ok(b) => b,
            Err(_) => unreachable!(),
        };
        let mut out = [default_bn; NB_BARS];

        // Boundary branch 1: S_target == S_min (includes k_sell == 0 and k_sell == 200)
        if s_target == s_min {
            let mut sell_slots: [(u16, usize); NB_BARS] = [(0, 0); NB_BARS];
            let mut buy_slots: [(u16, usize); NB_BARS] = [(0, 0); NB_BARS];
            let mut n_sell = 0usize;
            let mut n_buy = 0usize;
            for (k, &rk) in ranks.iter().enumerate() {
                if k >= k_buy {
                    sell_slots[n_sell] = (rk, k);
                    n_sell += 1;
                } else {
                    buy_slots[n_buy] = (rk, k);
                    n_buy += 1;
                }
            }
            sell_slots[..n_sell].sort_unstable();
            buy_slots[..n_buy].sort_unstable();

            for (i, &(_, k)) in sell_slots[..n_sell].iter().enumerate() {
                if let Ok(bn) = BarNum::new((i + 1) as u16) {
                    out[k] = bn;
                }
            }
            for (i, &(_, k)) in buy_slots[..n_buy].iter().enumerate() {
                if let Ok(bn) = BarNum::new((n_sell + i + 1) as u16) {
                    out[k] = bn;
                }
            }
            return out;
        }

        // Boundary branch 2: S_target == S_max
        if s_target == s_max {
            let mut sell_slots: [(u16, usize); NB_BARS] = [(0, 0); NB_BARS];
            let mut buy_slots: [(u16, usize); NB_BARS] = [(0, 0); NB_BARS];
            let mut n_sell = 0usize;
            let mut n_buy = 0usize;
            for (k, &rk) in ranks.iter().enumerate() {
                if k >= k_buy {
                    sell_slots[n_sell] = (rk, k);
                    n_sell += 1;
                } else {
                    buy_slots[n_buy] = (rk, k);
                    n_buy += 1;
                }
            }
            sell_slots[..n_sell].sort_unstable();
            buy_slots[..n_buy].sort_unstable();

            for (i, &(_, k)) in buy_slots[..n_buy].iter().enumerate() {
                if let Ok(bn) = BarNum::new((i + 1) as u16) {
                    out[k] = bn;
                }
            }
            for (i, &(_, k)) in sell_slots[..n_sell].iter().enumerate() {
                if let Ok(bn) = BarNum::new((n_buy + i + 1) as u16) {
                    out[k] = bn;
                }
            }
            return out;
        }

        // Interior branch: S_min < S_target < S_max (0 < k_sell < 200)
        // Helper evaluating (S^-(m), S^+(m)) for integer m in [-200, 200].
        let eval_bounds_at_m = |m: i32| -> (u32, u32) {
            // Sort by (2 * q_k(m) - 1_{k in Sell}, k) so Sell comes strictly before tied Buy
            let mut items: [(i32, bool, usize); NB_BARS] = [(0, false, 0); NB_BARS];
            for (k, &rk) in ranks.iter().enumerate() {
                let is_sell = k >= k_buy;
                let q = (rk as i32) + if is_sell { m } else { 0 };
                let key = 2 * q - i32::from(is_sell);
                items[k] = (key, is_sell, k);
            }
            items.sort_unstable();

            let mut s_minus: u32 = 0;
            let mut tau: u32 = 0;
            let mut idx = 0usize;
            while idx < NB_BARS {
                let (_, is_sell, k) = items[idx];
                if is_sell {
                    s_minus += (idx as u32) + 1;
                    // Check if immediately followed by a tied Buy with r_b == r_s + m
                    if idx + 1 < NB_BARS {
                        let (_, next_is_sell, k_next) = items[idx + 1];
                        if !next_is_sell && (ranks[k_next] as i32) == (ranks[k] as i32) + m {
                            tau += 1;
                        }
                    }
                }
                idx += 1;
            }
            (s_minus, s_minus + tau)
        };

        let mut lo: i32 = -(NB_BARS as i32);
        let mut hi: i32 = NB_BARS as i32;
        let mut m_star: i32 = 0;

        while lo <= hi {
            let mid = lo + (hi - lo) / 2;
            let (s_minus, s_plus) = eval_bounds_at_m(mid);
            if s_target < s_minus {
                hi = mid - 1;
            } else if s_target > s_plus {
                lo = mid + 1;
            } else {
                m_star = mid;
                break;
            }
        }

        // Build base ordering at m_star with Sell placed before tied Buy:
        // Sorting by (q_k(m_star), !is_sell, r_k, k) naturally orders tied (Sell, Buy) pairs ascending by q = r_s + m_star (i.e. ascending by r_s)!
        let mut ordered: [(i32, u8, u16, usize); NB_BARS] = [(0, 0, 0, 0); NB_BARS];
        for (k, &rk) in ranks.iter().enumerate() {
            let is_sell = k >= k_buy;
            let q = (rk as i32) + if is_sell { m_star } else { 0 };
            let sell_first_tag = if is_sell { 0u8 } else { 1u8 };
            ordered[k] = (q, sell_first_tag, rk, k);
        }
        ordered.sort_unstable();

        let (s_minus_star, _) = eval_bounds_at_m(m_star);
        let mut swaps_remaining = s_target.saturating_sub(s_minus_star);

        let mut i = 0usize;
        while i + 1 < NB_BARS && swaps_remaining > 0 {
            let (q_curr, tag_curr, _, _) = ordered[i];
            let (q_next, tag_next, _, _) = ordered[i + 1];
            if q_curr == q_next && tag_curr == 0 && tag_next == 1 {
                ordered.swap(i, i + 1);
                swaps_remaining -= 1;
                i += 2;
            } else {
                i += 1;
            }
        }

        for (pos, &(_, _, _, k)) in ordered.iter().enumerate() {
            if let Ok(bn) = BarNum::new((pos + 1) as u16) {
                out[k] = bn;
            }
        }
        out
    }

    /// Evaluates all 201 splits $K_{\text{sell}} \in \{0..=200\}$ and returns the optimal `StartupPlan` (`REQ-STR-005..007`).
    pub fn optimize(inputs: StartupInputs) -> Result<StartupPlan, EngineError> {
        if !inputs.anchor_m0.is_finite() || inputs.anchor_m0 <= 0.0 {
            return Err(EngineError::InvalidAnchorSeed(inputs.anchor_m0));
        }
        if !inputs.mid_p0.is_finite() || inputs.mid_p0 <= 0.0 {
            return Err(EngineError::NonPositiveInitialEquity);
        }

        let quote_f = inputs.quote_0.as_decimal().to_f64();
        let base_val_f = inputs.base_0.as_decimal().to_f64() * inputs.mid_p0;
        let c0 = quote_f + base_val_f;
        if !c0.is_finite() || c0 <= 0.0 {
            return Err(EngineError::NonPositiveInitialEquity);
        }

        let f_base = (base_val_f / c0).clamp(0.0, 1.0);
        let denom_f = TRIANGULAR_DENOM as f64;
        let raw_target = (f_base * denom_f + 0.5).floor();
        let target_sell_sum = if raw_target <= 0.0 {
            0u32
        } else if raw_target >= denom_f {
            TRIANGULAR_DENOM as u32
        } else {
            raw_target as u32
        };

        let gap_0_ln = deadband_half_gap_ln(inputs.deadband_0_ln);
        let n_f64 = NB_BARS as f64;
        let mut best_plan: Option<(u32, f64, u16, StartupPlan)> = None;

        for k_sell in 0..=(NB_BARS as u16) {
            let k_buy = NB_BARS - (k_sell as usize);
            let shift_0 = Self::shift_for_split(inputs.mid_p0, inputs.anchor_m0, k_sell);
            let ranks = Self::canonical_distance_ranks(k_sell);
            let bar_nums = Self::solve_l2_permutation(k_sell, &ranks, target_sell_sum);

            let mut achieved_sell_sum: u32 = 0;
            let mut sum_sq_norm: f64 = 0.0;
            let default_bn = bar_nums[0];
            let mut raw_slots = [GridSlot {
                side: BarSide::Buy,
                bar_num: default_bn,
                pending_rearm: false,
                last_fill_price: None,
            }; NB_BARS];

            for k in 0..NB_BARS {
                let side = if k < k_buy {
                    BarSide::Buy
                } else {
                    achieved_sell_sum += u32::from(bar_nums[k].get());
                    BarSide::Sell
                };
                let diff = (f64::from(bar_nums[k].get()) - f64::from(ranks[k])) / n_f64;
                sum_sq_norm += diff * diff;
                raw_slots[k] = GridSlot {
                    side,
                    bar_num: bar_nums[k],
                    pending_rearm: false,
                    last_fill_price: None,
                };
            }

            let inv_err = achieved_sell_sum.abs_diff(target_sell_sum);
            let objective_j = (sum_sq_norm / n_f64)
                + Self::SHIFT_PENALTY_WEIGHT * (shift_0.abs() / Self::HALF_RANGE_LN);
            let center_dist = k_sell.abs_diff(100);
            let slots = GridSlots::try_from_array(raw_slots)?;

            let candidate = StartupPlan {
                k_sell,
                target_sell_sum,
                achieved_sell_sum,
                objective_j,
                shift_0,
                gap_0_ln,
                slots,
            };

            let is_better = match &best_plan {
                None => true,
                Some((best_err, best_j, best_center_dist, best_p)) => {
                    if inv_err != *best_err {
                        inv_err < *best_err
                    } else if (objective_j - *best_j).abs() > 1e-15 {
                        objective_j < *best_j
                    } else if center_dist != *best_center_dist {
                        center_dist < *best_center_dist
                    } else {
                        k_sell < best_p.k_sell
                    }
                }
            };

            if is_better {
                best_plan = Some((inv_err, objective_j, center_dist, candidate));
            }
        }

        match best_plan {
            Some((_, _, _, plan)) => Ok(plan),
            None => Err(EngineError::NonPositiveInitialEquity),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn startup_optimizer_50_50_and_asymmetric_inventories_satisfy_bijection_and_zero_error() {
        // 1. Canonical 50/50 split with M_0 == P_0 (`REQ-STR-007`):
        let plan_50 = StartupOptimizer::optimize(StartupInputs {
            mid_p0: 50_000.0,
            anchor_m0: 50_000.0,
            deadband_0_ln: 0.0005,
            quote_0: QuoteAmount::parse_wire("5000").unwrap(),
            base_0: BaseQty::parse_wire("0.1").unwrap(),
        })
        .unwrap();
        assert_eq!(plan_50.k_sell, 100);
        assert_eq!(plan_50.target_sell_sum, 10_050);
        assert_eq!(plan_50.achieved_sell_sum, 10_050);
        assert!(plan_50.shift_0.abs() < 1e-15);
        assert!((plan_50.gap_0_ln - 0.0002).abs() < 1e-15);
        assert!(plan_50.slots.verify_bijection());
        assert!(plan_50.slots.as_array().iter().all(|s| !s.pending_rearm));

        // 2. Asymmetric stress splits f_base in {0.0, 0.25, 0.75, 1.0} (`REQ-STR-005..007`):
        for (q_str, b_str, expected_target) in [
            ("10000", "0", 0u32),
            ("7500", "0.05", 5_025u32),
            ("2500", "0.15", 15_075u32),
            ("0", "0.2", 20_100u32),
        ] {
            let plan = StartupOptimizer::optimize(StartupInputs {
                mid_p0: 50_000.0,
                anchor_m0: 50_000.0,
                deadband_0_ln: 0.0004,
                quote_0: QuoteAmount::parse_wire(q_str).unwrap(),
                base_0: BaseQty::parse_wire(b_str).unwrap(),
            })
            .unwrap();
            assert_eq!(plan.target_sell_sum, expected_target);
            assert_eq!(plan.achieved_sell_sum, expected_target);
            assert!(plan.slots.verify_bijection());
            let (buy_sum, sell_sum) = plan.slots.side_sums();
            assert_eq!(sell_sum, expected_target);
            assert_eq!(buy_sum + sell_sum, 20_100);
        }

        // Extreme f_base == 0 => K_sell == 0; f_base == 1 => K_sell == 200
        let p0 = StartupOptimizer::optimize(StartupInputs {
            mid_p0: 1000.0,
            anchor_m0: 1000.0,
            deadband_0_ln: 0.0004,
            quote_0: QuoteAmount::parse_wire("1000").unwrap(),
            base_0: BaseQty::ZERO,
        })
        .unwrap();
        assert_eq!(p0.k_sell, 0);

        let p1 = StartupOptimizer::optimize(StartupInputs {
            mid_p0: 1000.0,
            anchor_m0: 1000.0,
            deadband_0_ln: 0.0004,
            quote_0: QuoteAmount::ZERO,
            base_0: BaseQty::parse_wire("1").unwrap(),
        })
        .unwrap();
        assert_eq!(p1.k_sell, 200);
    }

    #[test]
    fn solve_l2_permutation_achieves_exact_target_across_interior_and_boundary_sums() {
        for k_sell in [0u16, 1, 50, 100, 150, 199, 200] {
            let ranks = StartupOptimizer::canonical_distance_ranks(k_sell);
            let (s_min, s_max) = StartupOptimizer::feasible_sell_sum_bounds(k_sell);
            let mid_sum = u32::midpoint(s_min, s_max);
            for target in [s_min, s_min.saturating_add(1).min(s_max), mid_sum, s_max] {
                let perm = StartupOptimizer::solve_l2_permutation(k_sell, &ranks, target);
                let k_buy = NB_BARS - (k_sell as usize);
                let mut seen = [false; NB_BARS];
                let mut sell_sum = 0u32;
                for (k, bn) in perm.iter().enumerate() {
                    let idx = (bn.get() - 1) as usize;
                    assert!(!seen[idx]);
                    seen[idx] = true;
                    if k >= k_buy {
                        sell_sum += u32::from(bn.get());
                    }
                }
                assert_eq!(sell_sum, target);
            }
        }
    }
}
