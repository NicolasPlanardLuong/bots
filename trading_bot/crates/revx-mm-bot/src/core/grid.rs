//! Bijection-enforcing 200-bar virtual grid container, sizing, fill reordering, and skip shift.
//!
//! Traceability:
//! - `REQ-CFG-001`: Maximum `2` desired orders per side (`DesiredBook`).
//! - `REQ-CFG-002`, `REQ-STR-004`: Private `[GridSlot; 200]` array enforcing `{1..=200}` bijection (`sum == 20_100`).
//! - `REQ-CFG-005`, `REQ-VEN-004`, `REQ-STR-008`: Triangular sizing, `quote_settle_step`-floored buy alignment, zero redistribution.
//! - `REQ-STR-009`: Same-node fill flip, $\frac{1}{2}\delta_t$ + BBO `pending_rearm` gate, per-side monotonic pool re-sort.
//! - `REQ-STR-010`: Skipped-order grid shift ($\pm 1\text{ bp}$) excluding active slots with non-contiguous lag guard.

use crate::config::{ACTIVE_ORDERS_PER_SIDE, GRID_STEP_LN, MAX_SKIP_SHIFT_STEPS_PER_TICK};
use crate::core::engine::EngineError;
use crate::domain::{
    ActiveSlotMask, BalanceSnapshot, BarNum, BarSide, BookTick, ConfirmedFill, DesiredBook,
    DomainTypeError, FixedDecimal, GridSlot, NB_BARS, PairRules, Price, QuoteAmount, QuoteIntent,
    RoundMode, SlotIdx, TRIANGULAR_DENOM,
};

/// Dynamic half-deadband grid spacing $g_t = \max(0.0,\; \frac{1}{2}\delta_t - \frac{1}{2}\Delta)$ (`REQ-STR-004`).
#[inline]
pub fn deadband_half_gap_ln(deadband_ln: f64) -> f64 {
    if !deadband_ln.is_finite() || deadband_ln <= 0.0 {
        return 0.0;
    }
    (0.5 * deadband_ln - 0.5 * GRID_STEP_LN).max(0.0)
}

/// Computes raw analytical grid price $p_k^{\text{raw}}(t)$ including dynamic deadband half-spacing $g_t$:
/// `Buy`: $M_t^{\text{eff}} \exp(u_k - g_t)$, `Sell`: $M_t^{\text{eff}} \exp(u_k + g_t)$ (`REQ-STR-004`).
#[inline]
pub fn raw_slot_price(eff_center: f64, slot_k: usize, side: BarSide, gap_ln: f64) -> f64 {
    let u_k = ((slot_k as f64) - 99.5) * GRID_STEP_LN;
    let offset = match side {
        BarSide::Buy => u_k - gap_ln,
        BarSide::Sell => u_k + gap_ln,
    };
    eff_center * offset.exp()
}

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
        let mut seen = [false; NB_BARS];
        let mut sum: u128 = 0;
        for slot in &self.0 {
            let n = slot.bar_num.get() as usize;
            if n == 0 || n > NB_BARS || seen[n - 1] {
                return false;
            }
            seen[n - 1] = true;
            sum += n as u128;
        }
        sum == TRIANGULAR_DENOM
    }

    /// Returns `(buy_bar_sum, sell_bar_sum)` across all 200 slots (`REQ-STR-009`).
    pub fn side_sums(&self) -> (u32, u32) {
        let mut buy_sum: u32 = 0;
        let mut sell_sum: u32 = 0;
        for slot in &self.0 {
            let n = u32::from(slot.bar_num.get());
            match slot.side {
                BarSide::Buy => buy_sum += n,
                BarSide::Sell => sell_sum += n,
            }
        }
        (buy_sum, sell_sum)
    }

    /// Flips each filled slot's `BarSide` in-place, latches `pending_rearm = true`, records `last_fill_price`,
    /// and re-sorts `Buy` and `Sell` bar-number pools ascending by log-distance from $P_t$ (`REQ-STR-009`).
    pub fn apply_fills_and_reorder(
        &mut self,
        fills: &[ConfirmedFill],
        mid_px: f64,
        eff_center: f64,
        deadband_ln: f64,
    ) {
        if fills.is_empty() {
            return;
        }
        for fill in fills {
            let k = fill.slot.as_usize();
            self.0[k].side = self.0[k].side.flip();
            self.0[k].pending_rearm = true;
            self.0[k].last_fill_price = Some(fill.price);
        }

        let g_t = deadband_half_gap_ln(deadband_ln);
        let ln_center_over_mid = (eff_center / mid_px).ln();
        let default_bn = self.0[0].bar_num;

        let mut buy_nums = [default_bn; NB_BARS];
        let mut buy_indices = [(0.0f64, 0usize); NB_BARS];
        let mut n_buy = 0usize;

        let mut sell_nums = [default_bn; NB_BARS];
        let mut sell_indices = [(0.0f64, 0usize); NB_BARS];
        let mut n_sell = 0usize;

        for (k, slot) in self.0.iter().enumerate() {
            let u_k = ((k as f64) - 99.5) * GRID_STEP_LN;
            match slot.side {
                BarSide::Buy => {
                    let dist = (ln_center_over_mid + u_k - g_t).abs();
                    buy_nums[n_buy] = slot.bar_num;
                    buy_indices[n_buy] = (dist, k);
                    n_buy += 1;
                }
                BarSide::Sell => {
                    let dist = (ln_center_over_mid + u_k + g_t).abs();
                    sell_nums[n_sell] = slot.bar_num;
                    sell_indices[n_sell] = (dist, k);
                    n_sell += 1;
                }
            }
        }

        buy_nums[..n_buy].sort_unstable();
        buy_indices[..n_buy]
            .sort_unstable_by(|a, b| a.0.total_cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        for i in 0..n_buy {
            let k = buy_indices[i].1;
            self.0[k].bar_num = buy_nums[i];
        }

        sell_nums[..n_sell].sort_unstable();
        sell_indices[..n_sell]
            .sort_unstable_by(|a, b| a.0.total_cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        for i in 0..n_sell {
            let k = sell_indices[i].1;
            self.0[k].bar_num = sell_nums[i];
        }
    }

    /// Clears `pending_rearm` on slots whose raw price clears $P_t$ by $\frac{1}{2}\delta_t$ on the passive
    /// side, whose snapped price satisfies `POST_ONLY` BBO bounds, and whose snapped price is strictly
    /// non-losing vs `last_fill_price` (`p_sell > last_buy_fill` / `p_buy < last_sell_fill`) (`REQ-STR-009`).
    pub fn update_rearm_gates(
        &mut self,
        tick: &BookTick,
        mid_px: f64,
        deadband_ln: f64,
        eff_center: f64,
        rules: &PairRules,
    ) {
        let g_t = deadband_half_gap_ln(deadband_ln);
        let half_delta = 0.5 * deadband_ln;
        let buy_raw_ceil = mid_px * (-half_delta).exp();
        let sell_raw_floor = mid_px * half_delta.exp();

        for (k, slot) in self.0.iter_mut().enumerate() {
            if !slot.pending_rearm {
                continue;
            }
            let raw_px = raw_slot_price(eff_center, k, slot.side, g_t);
            match slot.side {
                BarSide::Buy => {
                    if raw_px <= buy_raw_ceil
                        && let Ok(snap_px) =
                            Price::snap_from_raw_f64(raw_px, rules.price_step, RoundMode::Down)
                        && snap_px < tick.best_ask()
                        && slot.last_fill_price.is_none_or(|last_px| snap_px < last_px)
                    {
                        slot.pending_rearm = false;
                    }
                }
                BarSide::Sell => {
                    if raw_px >= sell_raw_floor
                        && let Ok(snap_px) =
                            Price::snap_from_raw_f64(raw_px, rules.price_step, RoundMode::Up)
                        && snap_px > tick.best_bid()
                        && slot.last_fill_price.is_none_or(|last_px| snap_px > last_px)
                    {
                        slot.pending_rearm = false;
                    }
                }
            }
        }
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

/// Shifts $\text{shift}_t$ by $+\Delta$ while any non-active, non-rearming `Sell` bar has $p_k^{\text{raw}} < B_t$
/// and by $-\Delta$ while any non-active, non-rearming `Buy` bar has $p_k^{\text{raw}} > A_t$ (`REQ-STR-010`).
pub fn compute_skip_shift(
    slots: &GridSlots,
    active_mask: &ActiveSlotMask,
    anchor_m: f64,
    current_shift_ln: f64,
    deadband_ln: f64,
    tick: &BookTick,
) -> SkipShiftOutcome {
    let bid_f = tick.best_bid().as_decimal().to_f64();
    let ask_f = tick.best_ask().as_decimal().to_f64();
    let g_t = deadband_half_gap_ln(deadband_ln);

    let mut min_inactive_sell_k: Option<usize> = None;
    let mut max_inactive_buy_k: Option<usize> = None;

    for (k, slot) in slots.as_array().iter().enumerate() {
        let Ok(idx) = SlotIdx::from_usize(k) else {
            continue;
        };
        // Exclude both active venue orders and freshly-flipped `pending_rearm` slots (`REQ-STR-010`).
        if active_mask.is_active(idx) || slot.pending_rearm {
            continue;
        }
        match slot.side {
            BarSide::Sell => {
                if min_inactive_sell_k.is_none() {
                    min_inactive_sell_k = Some(k);
                }
            }
            BarSide::Buy => {
                max_inactive_buy_k = Some(k);
            }
        }
    }

    let raw_price_at = |k: usize, side: BarSide, shift: f64| -> f64 {
        let u_k = ((k as f64) - 99.5) * GRID_STEP_LN;
        let offset = match side {
            BarSide::Buy => shift + u_k - g_t,
            BarSide::Sell => shift + u_k + g_t,
        };
        anchor_m * offset.exp()
    };

    // Non-contiguous lag conflict guard (`REQ-STR-010`):
    if let (Some(k_s), Some(k_b)) = (min_inactive_sell_k, max_inactive_buy_k)
        && k_b > k_s
        && raw_price_at(k_s, BarSide::Sell, current_shift_ln) < bid_f
        && raw_price_at(k_b, BarSide::Buy, current_shift_ln) > ask_f
    {
        return SkipShiftOutcome {
            steps_applied: 0,
            new_shift_ln: current_shift_ln,
            suppressed_non_contiguous: true,
            hit_step_cap: false,
        };
    }

    let mut shift = current_shift_ln;
    let mut steps: i32 = 0;
    let mut total_iters: usize = 0;
    let mut hit_cap = false;

    if let Some(k_s) = min_inactive_sell_k {
        while raw_price_at(k_s, BarSide::Sell, shift) < bid_f {
            if total_iters >= MAX_SKIP_SHIFT_STEPS_PER_TICK {
                hit_cap = true;
                break;
            }
            total_iters += 1;
            steps += 1;
            shift = current_shift_ln + (steps as f64) * GRID_STEP_LN;
        }
    }

    if steps == 0
        && !hit_cap
        && let Some(k_b) = max_inactive_buy_k
    {
        while raw_price_at(k_b, BarSide::Buy, shift) > ask_f {
            if total_iters >= MAX_SKIP_SHIFT_STEPS_PER_TICK {
                hit_cap = true;
                break;
            }
            total_iters += 1;
            steps -= 1;
            shift = current_shift_ln + (steps as f64) * GRID_STEP_LN;
        }
    }

    SkipShiftOutcome {
        steps_applied: steps,
        new_shift_ln: shift,
        suppressed_non_contiguous: false,
        hit_step_cap: hit_cap,
    }
}

/// Computes exact `FixedDecimal` mark-to-mid quote equity $c_t = Q_t^{\text{quote}} + Q_t^{\text{base}} \cdot \frac{B_t + A_t}{2}$ (`REQ-STR-008`).
pub fn compute_total_equity_quote(
    balances: &BalanceSnapshot,
    tick: &BookTick,
) -> Result<QuoteAmount, EngineError> {
    let total_quote = balances.total_quote()?;
    let total_base = balances.total_base()?;
    if total_base.is_zero() {
        return Ok(total_quote);
    }
    let bid_plus_ask = tick
        .best_bid()
        .as_decimal()
        .checked_add(tick.best_ask().as_decimal())?;
    let base_times_sum = total_base.as_decimal().checked_mul(bid_plus_ask)?;
    // Floor or exact division by 2 at scale max(base_times_sum.scale + 1, 8) <= 28
    let target_scale = (base_times_sum.scale().saturating_add(1)).clamp(8, FixedDecimal::MAX_SCALE);
    let base_quote_val = base_times_sum.mul_ratio_floor_at_scale(1, 2, target_scale)?;
    Ok(QuoteAmount::new(
        total_quote.as_decimal().checked_add(base_quote_val)?,
    ))
}

/// Computes target quote notional $s_n = \max(\text{min\_quote\_size},\; \lfloor n \cdot c_t / 20\,100 \rfloor)$ at internal scale $\ge 8$ (`REQ-STR-008`).
pub fn target_bar_quote_notional(
    bar_num: BarNum,
    equity_c: QuoteAmount,
    min_quote_size: QuoteAmount,
) -> Result<QuoteAmount, EngineError> {
    let internal_scale = equity_c
        .as_decimal()
        .scale()
        .max(min_quote_size.as_decimal().scale())
        .clamp(12, FixedDecimal::MAX_SCALE);
    let raw_target = equity_c.as_decimal().mul_ratio_floor_at_scale(
        u128::from(bar_num.get()),
        TRIANGULAR_DENOM,
        internal_scale,
    )?;
    let target = QuoteAmount::new(raw_target);
    if target < min_quote_size {
        Ok(min_quote_size)
    } else {
        Ok(target)
    }
}

/// Computes up to `2` nearest eligible passive `QuoteIntent`s per side using triangular weights,
/// downward `base_step` sizing, `quote_settle_step`-floored buy budget alignment (with `+1 base_step`
/// eligibility lift for `min_quote_size` truncation), and dynamic deadband spacing $g_t$
/// (`REQ-CFG-001`, `REQ-CFG-005`, `REQ-VEN-004`, `REQ-STR-004`, `REQ-STR-008`).
pub fn select_desired_book(
    slots: &GridSlots,
    eff_center: f64,
    deadband_ln: f64,
    tick: &BookTick,
    balances: &BalanceSnapshot,
    rules: &PairRules,
) -> Result<DesiredBook, EngineError> {
    let g_t = deadband_half_gap_ln(deadband_ln);
    let mid_px = tick.mid_f64();
    let ln_center_over_mid = (eff_center / mid_px).ln();
    let equity_c = compute_total_equity_quote(balances, tick)?;

    let default_idx = match SlotIdx::from_usize(0) {
        Ok(i) => i,
        Err(e) => return Err(EngineError::Domain(e)),
    };
    let default_price = rules.price_step;
    let default_bn = slots.as_array()[0].bar_num;

    let mut buy_cands = [(0.0f64, default_idx, default_bn, default_price); NB_BARS];
    let mut n_buy_cands = 0usize;

    let mut sell_cands = [(0.0f64, default_idx, default_bn, default_price); NB_BARS];
    let mut n_sell_cands = 0usize;

    for (k, slot) in slots.as_array().iter().enumerate() {
        if slot.pending_rearm {
            continue;
        }
        let slot_idx = SlotIdx::from_usize(k)?;
        let u_k = ((k as f64) - 99.5) * GRID_STEP_LN;
        let raw_px = raw_slot_price(eff_center, k, slot.side, g_t);

        match slot.side {
            BarSide::Buy => {
                let dist = (ln_center_over_mid + u_k - g_t).abs();
                if let Ok(snap_px) =
                    Price::snap_from_raw_f64(raw_px, rules.price_step, RoundMode::Down)
                    && snap_px < tick.best_ask()
                {
                    buy_cands[n_buy_cands] = (dist, slot_idx, slot.bar_num, snap_px);
                    n_buy_cands += 1;
                }
            }
            BarSide::Sell => {
                let dist = (ln_center_over_mid + u_k + g_t).abs();
                if let Ok(snap_px) =
                    Price::snap_from_raw_f64(raw_px, rules.price_step, RoundMode::Up)
                    && snap_px > tick.best_bid()
                {
                    sell_cands[n_sell_cands] = (dist, slot_idx, slot.bar_num, snap_px);
                    n_sell_cands += 1;
                }
            }
        }
    }

    // Buy ordering: distance ascending, tie-break by k descending (`REQ-STR-008`).
    buy_cands[..n_buy_cands].sort_unstable_by(|a, b| {
        a.0.total_cmp(&b.0)
            .then_with(|| b.1.as_usize().cmp(&a.1.as_usize()))
    });

    // Sell ordering: distance ascending, tie-break by k ascending (`REQ-STR-008`).
    sell_cands[..n_sell_cands].sort_unstable_by(|a, b| {
        a.0.total_cmp(&b.0)
            .then_with(|| a.1.as_usize().cmp(&b.1.as_usize()))
    });

    let mut desired = DesiredBook::empty();

    // Buy side capital-safe allocation (`REQ-STR-008`, `REQ-VEN-004`):
    let mut rem_quote = balances.total_quote()?;
    let mut emitted_buys = 0usize;
    for &(_, slot_idx, bar_num, snap_px) in &buy_cands[..n_buy_cands] {
        if emitted_buys >= ACTIVE_ORDERS_PER_SIDE {
            break;
        }
        let s_n = target_bar_quote_notional(bar_num, equity_c, rules.min_quote_size)?;
        let budget = if s_n <= rem_quote { s_n } else { rem_quote };
        let mut q_buy = QuoteAmount::align_buy_base_down(
            budget,
            snap_px,
            rules.base_step,
            rules.quote_settle_step,
        )?;
        let mut notional = QuoteAmount::raw_notional(snap_px, q_buy)?;
        if notional < rules.min_quote_size && s_n >= rules.min_quote_size {
            let s_n_plus_tol = s_n.checked_add(rules.quote_settle_step)?;
            if let Ok(q_lifted) = q_buy.checked_add(rules.base_step) {
                let lifted_notional = QuoteAmount::raw_notional(snap_px, q_lifted)?;
                let lifted_settled =
                    QuoteAmount::settle_buy_ceil(snap_px, q_lifted, rules.quote_settle_step)?;
                if lifted_notional >= rules.min_quote_size
                    && lifted_settled <= rem_quote
                    && lifted_settled <= s_n_plus_tol
                {
                    q_buy = q_lifted;
                    notional = lifted_notional;
                }
            }
        }
        if q_buy < rules.min_base_size {
            continue;
        }
        if notional < rules.min_quote_size {
            continue;
        }
        let settled_debit = QuoteAmount::settle_buy_ceil(snap_px, q_buy, rules.quote_settle_step)?;
        if settled_debit > rem_quote {
            continue;
        }
        rem_quote = rem_quote.checked_sub(settled_debit)?;
        desired.buys[emitted_buys] = Some(QuoteIntent {
            slot: slot_idx,
            bar_num,
            side: BarSide::Buy,
            price: snap_px,
            base_size: q_buy,
        });
        emitted_buys += 1;
    }

    // Sell side base inventory allocation (`REQ-STR-008`):
    let mut rem_base = balances.total_base()?;
    let mut emitted_sells = 0usize;
    for &(_, slot_idx, bar_num, snap_px) in &sell_cands[..n_sell_cands] {
        if emitted_sells >= ACTIVE_ORDERS_PER_SIDE {
            break;
        }
        let s_n = target_bar_quote_notional(bar_num, equity_c, rules.min_quote_size)?;
        // q_raw = floor(s_n / (snap_px * base_step)) * base_step
        let step_notional = snap_px
            .as_decimal()
            .checked_mul(rules.base_step.as_decimal())?;
        let (raw_steps, _) = s_n.as_decimal().step_div_rem(step_notional)?;
        let q_raw = if raw_steps == 0 {
            crate::domain::BaseQty::ZERO
        } else {
            let raw_m = raw_steps
                .checked_mul(rules.base_step.as_decimal().mantissa())
                .ok_or(crate::domain::MoneyError::Overflow)?;
            crate::domain::BaseQty::from_raw(raw_m, rules.base_step.as_decimal().scale())?
        };

        let avail_floored = rem_base.quantize_down(rules.base_step)?;
        let mut q_sell = if q_raw <= avail_floored {
            q_raw
        } else {
            avail_floored
        };
        let mut notional = QuoteAmount::raw_notional(snap_px, q_sell)?;
        if notional < rules.min_quote_size
            && s_n >= rules.min_quote_size
            && let Ok(q_lifted) = q_sell.checked_add(rules.base_step)
            && q_lifted <= avail_floored
        {
            let lifted_notional = QuoteAmount::raw_notional(snap_px, q_lifted)?;
            if lifted_notional >= rules.min_quote_size {
                q_sell = q_lifted;
                notional = lifted_notional;
            }
        }
        if q_sell < rules.min_base_size {
            continue;
        }
        if notional < rules.min_quote_size {
            continue;
        }
        rem_base = rem_base.checked_sub(q_sell)?;
        desired.sells[emitted_sells] = Some(QuoteIntent {
            slot: slot_idx,
            bar_num,
            side: BarSide::Sell,
            price: snap_px,
            base_size: q_sell,
        });
        emitted_sells += 1;
    }

    Ok(desired)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::startup::{StartupInputs, StartupOptimizer};
    use crate::domain::{BaseQty, TradingPair, TsMs};

    fn sample_rules() -> PairRules {
        let pair = TradingPair::try_new("SOL", "USD").unwrap();
        PairRules::try_new(
            pair,
            Price::parse_wire("0.01").unwrap(),
            QuoteAmount::parse_wire("0.01").unwrap(),
            BaseQty::parse_wire("0.001").unwrap(),
            BaseQty::parse_wire("0.01").unwrap(),
            QuoteAmount::parse_wire("1").unwrap(),
        )
        .unwrap()
    }

    #[test]
    fn fill_flip_and_pool_reorder_conserves_bijection_and_side_sums() {
        let mut plan = StartupOptimizer::optimize(StartupInputs {
            mid_p0: 100.0,
            anchor_m0: 100.0,
            deadband_0_ln: 0.0004,
            quote_0: QuoteAmount::parse_wire("15000").unwrap(),
            base_0: BaseQty::parse_wire("150").unwrap(),
        })
        .unwrap();

        let (buy_before, sell_before) = plan.slots.side_sums();
        let filled_slot = SlotIdx::from_usize(99).unwrap();
        let moved_weight = u32::from(plan.slots.get(filled_slot).bar_num.get());
        assert_eq!(plan.slots.get(filled_slot).side, BarSide::Buy);

        let fill = ConfirmedFill {
            slot: filled_slot,
            side: BarSide::Buy,
            price: Price::parse_wire("99.99").unwrap(),
            base_size: BaseQty::parse_wire("0.1").unwrap(),
            ts: TsMs::from_millis(1_000),
        };
        plan.slots
            .apply_fills_and_reorder(&[fill], 100.0, 100.0, 0.0004);

        assert!(plan.slots.verify_bijection());
        assert_eq!(plan.slots.get(filled_slot).side, BarSide::Sell);
        assert!(plan.slots.get(filled_slot).pending_rearm);
        assert_eq!(
            plan.slots.get(filled_slot).last_fill_price,
            Some(Price::parse_wire("99.99").unwrap())
        );

        let (buy_after, sell_after) = plan.slots.side_sums();
        assert_eq!(buy_after, buy_before - moved_weight);
        assert_eq!(sell_after, sell_before + moved_weight);
    }

    #[test]
    fn skip_shift_respects_active_mask_pending_rearm_non_contiguity_and_step_cap() {
        let mut plan = StartupOptimizer::optimize(StartupInputs {
            mid_p0: 100.0,
            anchor_m0: 100.0,
            deadband_0_ln: 0.0004,
            quote_0: QuoteAmount::parse_wire("15000").unwrap(),
            base_0: BaseQty::parse_wire("150").unwrap(),
        })
        .unwrap();

        // Contiguous jump upward: B_t = 100.50 > lowest Sell slots -> shifts upward cleanly and cannot oscillate
        let tick_up = BookTick::try_new(
            TsMs::from_millis(2_000),
            Price::parse_wire("100.50").unwrap(),
            Price::parse_wire("100.55").unwrap(),
        )
        .unwrap();
        let mask = ActiveSlotMask::empty();
        let out1 = compute_skip_shift(&plan.slots, &mask, 100.0, plan.shift_0, 0.0004, &tick_up);
        assert!(out1.steps_applied > 0);
        assert!(!out1.suppressed_non_contiguous);

        // Re-running on exact same tick produces 0 steps (non-oscillation):
        let out2 = compute_skip_shift(
            &plan.slots,
            &mask,
            100.0,
            out1.new_shift_ln,
            0.0004,
            &tick_up,
        );
        assert_eq!(out2.steps_applied, 0);

        // Freshly filled & flipped slot with `pending_rearm = true` MUST NOT trigger skip_shift (`REQ-STR-010`)
        let mut plan_rearm = StartupOptimizer::optimize(StartupInputs {
            mid_p0: 100.0,
            anchor_m0: 100.0,
            deadband_0_ln: 0.0004,
            quote_0: QuoteAmount::parse_wire("15000").unwrap(),
            base_0: BaseQty::parse_wire("150").unwrap(),
        })
        .unwrap();
        let fill_inner_buy = ConfirmedFill {
            slot: SlotIdx::from_usize(99).unwrap(),
            side: BarSide::Buy,
            price: Price::parse_wire("99.98").unwrap(),
            base_size: BaseQty::parse_wire("0.1").unwrap(),
            ts: TsMs::from_millis(2_500),
        };
        plan_rearm
            .slots
            .apply_fills_and_reorder(&[fill_inner_buy], 100.0, 100.0, 0.0004);
        // Slot 99 is now Sell + pending_rearm=true with raw price ~99.995 < best_bid=100.00!
        // Because pending_rearm is excluded, compute_skip_shift MUST return 0 steps:
        let tick_tight = BookTick::try_new(
            TsMs::from_millis(2_600),
            Price::parse_wire("100.00").unwrap(),
            Price::parse_wire("100.04").unwrap(),
        )
        .unwrap();
        let rearm_shift =
            compute_skip_shift(&plan_rearm.slots, &mask, 100.0, 0.0, 0.0004, &tick_tight);
        assert_eq!(rearm_shift.steps_applied, 0);

        // Non-losing rearm gate: slot 99 (Sell, last_fill=99.98) cannot clear pending_rearm if snapped sell <= 99.98
        let rules = sample_rules();
        let tick_low = BookTick::try_new(
            TsMs::from_millis(2_700),
            Price::parse_wire("99.90").unwrap(),
            Price::parse_wire("99.95").unwrap(),
        )
        .unwrap();
        // eff_center=99.92 puts slot 99 raw_px below 99.98 -> non-losing gate blocks rearm even though > half_delta!
        plan_rearm
            .slots
            .update_rearm_gates(&tick_low, 99.925, 0.0004, 99.92, &rules);
        assert!(
            plan_rearm
                .slots
                .get(SlotIdx::from_usize(99).unwrap())
                .pending_rearm
        );

        // Non-contiguous conflict guard: flip slot 50 to Sell and slot 150 to Buy (inverted),
        // clear pending_rearm on those slots to simulate live venue lag on eligible slots, while BBO is tight
        let fill_low = ConfirmedFill {
            slot: SlotIdx::from_usize(50).unwrap(),
            side: BarSide::Buy,
            price: Price::parse_wire("99.50").unwrap(),
            base_size: BaseQty::parse_wire("0.1").unwrap(),
            ts: TsMs::from_millis(3_000),
        };
        let fill_high = ConfirmedFill {
            slot: SlotIdx::from_usize(150).unwrap(),
            side: BarSide::Sell,
            price: Price::parse_wire("100.50").unwrap(),
            base_size: BaseQty::parse_wire("0.1").unwrap(),
            ts: TsMs::from_millis(3_000),
        };
        plan.slots
            .apply_fills_and_reorder(&[fill_low, fill_high], 100.0, 100.0, 0.0004);
        plan.slots.0[50].pending_rearm = false;
        plan.slots.0[150].pending_rearm = false;
        let tick_mid = BookTick::try_new(
            TsMs::from_millis(3_000),
            Price::parse_wire("99.99").unwrap(),
            Price::parse_wire("100.01").unwrap(),
        )
        .unwrap();
        let conflict = compute_skip_shift(&plan.slots, &mask, 100.0, 0.0, 0.0004, &tick_mid);
        assert!(conflict.suppressed_non_contiguous);
        assert_eq!(conflict.steps_applied, 0);
    }

    #[test]
    fn select_desired_book_enforces_top_2_cap_deadband_gap_and_bar1_eligibility() {
        let rules = sample_rules();
        let delta_ln = 0.0010; // 10 bps
        let plan = StartupOptimizer::optimize(StartupInputs {
            mid_p0: 100.0,
            anchor_m0: 100.0,
            deadband_0_ln: delta_ln,
            quote_0: QuoteAmount::parse_wire("25000").unwrap(),
            base_0: BaseQty::parse_wire("250").unwrap(),
        })
        .unwrap();
        let tick = BookTick::try_new(
            TsMs::from_millis(1_000),
            Price::parse_wire("99.95").unwrap(),
            Price::parse_wire("100.05").unwrap(),
        )
        .unwrap();
        let balances = BalanceSnapshot {
            free_quote: QuoteAmount::parse_wire("25000").unwrap(),
            reserved_quote: QuoteAmount::ZERO,
            free_base: BaseQty::parse_wire("250").unwrap(),
            reserved_base: BaseQty::ZERO,
        };
        let desired =
            select_desired_book(&plan.slots, 100.0, delta_ln, &tick, &balances, &rules).unwrap();
        assert_eq!(desired.buys.iter().flatten().count(), 2);
        assert_eq!(desired.sells.iter().flatten().count(), 2);

        // Verify raw log spread between nearest Sell and nearest Buy >= max(Delta, delta_t) (`REQ-STR-004`):
        let g_t = deadband_half_gap_ln(delta_ln);
        let buy_raw_max = raw_slot_price(100.0, 99, BarSide::Buy, g_t);
        let sell_raw_min = raw_slot_price(100.0, 100, BarSide::Sell, g_t);
        assert!((sell_raw_min / buy_raw_max).ln() >= delta_ln.max(GRID_STEP_LN) - 1e-12);

        for b in desired.buys.iter().flatten() {
            assert!(b.price < tick.best_ask());
            assert!(b.base_size >= rules.min_base_size);
        }
        for s in desired.sells.iter().flatten() {
            assert!(s.price > tick.best_bid());
            assert!(s.base_size >= rules.min_base_size);
        }

        // Depleted side balance -> emits 0 orders on depleted side without panicking
        let zero_quote_bal = BalanceSnapshot {
            free_quote: QuoteAmount::parse_wire("0.20").unwrap(),
            reserved_quote: QuoteAmount::ZERO,
            free_base: BaseQty::parse_wire("250").unwrap(),
            reserved_base: BaseQty::ZERO,
        };
        let desired_low =
            select_desired_book(&plan.slots, 100.0, delta_ln, &tick, &zero_quote_bal, &rules)
                .unwrap();
        assert_eq!(desired_low.buys.iter().flatten().count(), 0);
        assert_eq!(desired_low.sells.iter().flatten().count(), 2);

        // BarNum(1) eligibility regression test (`c_0 = 2120.50`, `min_quote_size = 0.10`, `quote_settle_step = 0.01`, `base_step = 1e-8`):
        let pair_test = TradingPair::try_new("AVAX", "USD").unwrap();
        let avax_rules = PairRules::try_new(
            pair_test,
            Price::parse_wire("0.01").unwrap(),
            QuoteAmount::parse_wire("0.01").unwrap(),
            BaseQty::parse_wire("0.00000001").unwrap(),
            BaseQty::parse_wire("0.00001").unwrap(),
            QuoteAmount::parse_wire("0.10").unwrap(),
        )
        .unwrap();
        // Scenario A (`50/50` at `c_0 = 2120.50`): BarNum(1) sits on Buy side (nearest bar) and is emitted!
        // Scenario B (slightly quote-heavy so S_target = 10_000): BarNum(1) sits on Sell side and is emitted!
        for (q_str, b_str, expect_buy_bar1, expect_sell_bar1) in [
            ("1060.25", "0.82405838", true, false),
            ("1065.54", "0.81994684", false, true),
        ] {
            let bal_test = BalanceSnapshot {
                free_quote: QuoteAmount::parse_wire(q_str).unwrap(),
                reserved_quote: QuoteAmount::ZERO,
                free_base: BaseQty::parse_wire(b_str).unwrap(),
                reserved_base: BaseQty::ZERO,
            };
            let tick_test = BookTick::try_new(
                TsMs::from_millis(5_000),
                Price::parse_wire("1286.50").unwrap(),
                Price::parse_wire("1286.74").unwrap(),
            )
            .unwrap();
            let plan_test = StartupOptimizer::optimize(StartupInputs {
                mid_p0: tick_test.mid_f64(),
                anchor_m0: tick_test.mid_f64(),
                deadband_0_ln: tick_test.ln_spread(),
                quote_0: bal_test.free_quote,
                base_0: bal_test.free_base,
            })
            .unwrap();
            let desired_test = select_desired_book(
                &plan_test.slots,
                tick_test.mid_f64() * plan_test.shift_0.exp(),
                tick_test.ln_spread(),
                &tick_test,
                &bal_test,
                &avax_rules,
            )
            .unwrap();
            let buy_has_bar1 = desired_test
                .buys
                .iter()
                .flatten()
                .any(|i| i.bar_num.get() == 1);
            let sell_has_bar1 = desired_test
                .sells
                .iter()
                .flatten()
                .any(|i| i.bar_num.get() == 1);
            if expect_buy_bar1 {
                assert!(buy_has_bar1, "BarNum(1) missing on Buy side for {q_str}");
            }
            if expect_sell_bar1 {
                assert!(sell_has_bar1, "BarNum(1) missing on Sell side for {b_str}");
            }
            for intent in desired_test
                .buys
                .iter()
                .flatten()
                .chain(desired_test.sells.iter().flatten())
            {
                let not = QuoteAmount::raw_notional(intent.price, intent.base_size).unwrap();
                assert!(not >= avax_rules.min_quote_size);
            }
        }
    }
}
