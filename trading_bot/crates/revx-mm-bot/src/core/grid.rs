//! Bijection-enforcing 200-bar virtual grid container, sizing, fill reordering, and skip shift.
//!
//! Traceability:
//! - `REQ-CFG-001`: Maximum `2` desired orders per side (`DesiredBook`).
//! - `REQ-CFG-002`, `REQ-STR-004`: Private `[GridSlot; 200]` array enforcing `{1..=200}` bijection (`sum == 20_100`).
//! - `REQ-CFG-005`, `REQ-VEN-004`, `REQ-STR-008`: Triangular sizing, `quote_settle_step`-floored buy alignment, zero redistribution.
//! - `REQ-STR-009`: Same-node fill flip, $\frac{1}{2}\delta_t$ + BBO `pending_rearm` gate, per-side monotonic pool re-sort.
//! - `REQ-STR-010`: Skipped-order grid shift ($\pm 1\text{ bp}$) excluding active slots with non-contiguous lag guard.

use crate::core::engine::EngineError;
use crate::domain::{
    ActiveSlotMask, BalanceSnapshot, BookTick, ConfirmedFill, DesiredBook, DomainTypeError,
    GridSlot, NB_BARS, PairRules, SlotIdx, TRIANGULAR_DENOM,
};

/// Bijection-verified 200-slot virtual grid (`{bar_num}` is always a permutation of `1..=200`) (`REQ-STR-004`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GridSlots([GridSlot; NB_BARS]);

impl GridSlots {
    /// Validates that `raw` forms an exact bijection of `BarNum` onto `1..=200` summing to `20,100` (`REQ-STR-004`).
    pub fn try_from_array(raw: [GridSlot; NB_BARS]) -> Result<Self, DomainTypeError> {
        let mut seen = [false; NB_BARS];
        let mut sum: u128 = 0;
        let mut i = 0;
        while i < NB_BARS {
            let n = raw[i].bar_num.get() as usize;
            if n == 0 || n > NB_BARS || seen[n - 1] {
                return Err(DomainTypeError::NonBijectiveGridSlots);
            }
            seen[n - 1] = true;
            sum += n as u128;
            i += 1;
        }
        if sum != TRIANGULAR_DENOM {
            return Err(DomainTypeError::NonBijectiveGridSlots);
        }
        Ok(Self(raw))
    }

    /// Borrows slot $k$ (`REQ-STR-004`).
    pub const fn get(&self, idx: SlotIdx) -> &GridSlot {
        &self.0[idx.as_usize()]
    }

    /// Borrows the underlying fixed 200-slot array immutably (`REQ-STR-004`).
    pub const fn as_array(&self) -> &[GridSlot; NB_BARS] {
        &self.0
    }

    /// Re-verifies the `{1..=200}` permutation invariant for audit telemetry (`REQ-STR-004`, `REQ-EVAL-003`).
    pub fn verify_bijection(&self) -> bool {
        let _ = self;
        todo!("Phase 3: REQ-STR-004, REQ-EVAL-003")
    }

    /// Returns `(buy_bar_sum, sell_bar_sum)` across all 200 slots (`REQ-STR-009`).
    pub fn side_sums(&self) -> (u32, u32) {
        let _ = self;
        todo!("Phase 3: REQ-STR-009")
    }

    /// Flips each filled slot's `BarSide` in-place, latches `pending_rearm = true`, and re-sorts
    /// `Buy` and `Sell` bar-number pools ascending by log-distance from $P_t$ (`REQ-STR-009`).
    pub fn apply_fills_and_reorder(
        &mut self,
        fills: &[ConfirmedFill],
        mid_px: f64,
        eff_center: f64,
    ) {
        let _ = (self, fills, mid_px, eff_center);
        todo!("Phase 3: REQ-STR-009")
    }

    /// Clears `pending_rearm` on slots whose raw price clears $P_t$ by $\frac{1}{2}\delta_t$ on the passive
    /// side and whose snapped price satisfies `POST_ONLY` BBO bounds (`REQ-STR-009`).
    pub fn update_rearm_gates(
        &mut self,
        tick: &BookTick,
        mid_px: f64,
        deadband_ln: f64,
        eff_center: f64,
        rules: &PairRules,
    ) {
        let _ = (self, tick, mid_px, deadband_ln, eff_center, rules);
        todo!("Phase 3: REQ-STR-009")
    }
}

/// Telemetry and result of the per-tick skipped-order grid shift (`REQ-STR-010`).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct SkipShiftOutcome {
    /// Signed `+1 bp` / `-1 bp` step count applied on this tick.
    pub steps_applied: i32,
    /// Updated unbounded cumulative log-shift $\text{shift}_t$.
    pub new_shift_ln: f64,
    /// `true` iff simultaneous inverted non-active `Buy`/`Sell` triggers were suppressed due to live lag.
    pub suppressed_non_contiguous: bool,
    /// `true` iff `MAX_SKIP_SHIFT_STEPS_PER_TICK` terminated the loop.
    pub hit_step_cap: bool,
}

/// Shifts $\text{shift}_t$ by $+\Delta$ while any non-active `Sell` bar has $p_k^{\text{raw}} < B_t$
/// and by $-\Delta$ while any non-active `Buy` bar has $p_k^{\text{raw}} > A_t$ (`REQ-STR-010`).
pub fn compute_skip_shift(
    slots: &GridSlots,
    active_mask: &ActiveSlotMask,
    anchor_m: f64,
    current_shift_ln: f64,
    tick: &BookTick,
) -> SkipShiftOutcome {
    let _ = (slots, active_mask, anchor_m, current_shift_ln, tick);
    todo!("Phase 3: REQ-STR-010")
}

/// Computes up to `2` nearest eligible passive `QuoteIntent`s per side using triangular weights,
/// downward `base_step` sizing, and `quote_settle_step`-floored buy budget alignment
/// (`REQ-CFG-001`, `REQ-CFG-005`, `REQ-VEN-004`, `REQ-STR-008`).
pub fn select_desired_book(
    slots: &GridSlots,
    eff_center: f64,
    tick: &BookTick,
    balances: &BalanceSnapshot,
    rules: &PairRules,
) -> Result<DesiredBook, EngineError> {
    let _ = (slots, eff_center, tick, balances, rules);
    todo!("Phase 3: REQ-CFG-001, REQ-CFG-005, REQ-VEN-004, REQ-STR-008")
}
