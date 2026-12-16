//! Bijection-enforcing 200-bar virtual grid container, adaptive sizing, skew, fill reordering, and skip shift.
//!
//! Traceability:
//! - `REQ-CFG-001`: Maximum `2` desired orders per side (`DesiredBook`).
//! - `REQ-CFG-002`, `REQ-STR-004`: Private `[GridSlot; 200]` array enforcing `{1..=200}` bijection (`sum == 20_100`), spread-adaptive $\Delta_{\text{eff}}(t)$, continuous inventory skew $\text{skew}_t$, and non-contiguous ordinal protection.
//! - `REQ-CFG-005`, `REQ-VEN-004`, `REQ-STR-008`: Triangular sizing with `1.05x` safety floor, `quote_settle_step`-floored buy alignment, exhausted-side slot rebalancing, zero redistribution.
//! - `REQ-STR-009`: Same-node fill flip, $\frac{1}{2}\delta_t$ + BBO + `150 bps`-bounded `last_fill_price` `pending_rearm` gate, post-shift per-side monotonic pool re-sort.
//! - `REQ-STR-010`: Deadlock-free skipped-order grid shift ($\pm 1\text{ bp}$) excluding active slots with non-contiguous resilience.

use crate::config::{
    ACTIVE_ORDERS_PER_SIDE, ADAPTIVE_STEP_SPREAD_ALPHA, DEADLOCK_MAX_MID_DRIFT_LN, GRID_STEP_LN,
    INVENTORY_SKEW_KAPPA, MAX_SKIP_SHIFT_STEPS_PER_TICK, MIN_NOTIONAL_SAFETY_FACTOR_BPS,
};
use crate::core::engine::EngineError;
use crate::domain::{
    ActiveSlotMask, BalanceSnapshot, BarNum, BarSide, BookTick, ConfirmedFill, DesiredBook,
    DomainTypeError, FixedDecimal, GridSlot, NB_BARS, PairRules, Price, QuoteAmount, QuoteIntent,
    RoundMode, SlotIdx, TRIANGULAR_DENOM,
};

/// Spread-adaptive effective log-space grid step $\Delta_{\text{eff}}(t) = \max(\Delta, \alpha \cdot \delta_t)$ (`REQ-CFG-002`, `REQ-STR-004`).
#[inline]
pub fn effective_grid_step_ln(deadband_ln: f64) -> f64 {
    if !deadband_ln.is_finite() || deadband_ln <= 0.0 {
        return GRID_STEP_LN;
    }
    GRID_STEP_LN.max(ADAPTIVE_STEP_SPREAD_ALPHA * deadband_ln)
}

/// Dynamic half-deadband grid spacing $g_t = \max(0.0,\; \frac{1}{2}\delta_t - \frac{1}{2}\Delta)$ (`REQ-STR-004`).
#[inline]
pub fn deadband_half_gap_ln(deadband_ln: f64) -> f64 {
    deadband_half_gap_ln_with_step(deadband_ln, GRID_STEP_LN)
}

/// Dynamic half-deadband grid spacing $g_t = \max(0.0,\; \frac{1}{2}\delta_t - \frac{1}{2}\Delta_{\text{eff}})$ (`REQ-STR-004`).
#[inline]
pub fn deadband_half_gap_ln_with_step(deadband_ln: f64, step_ln: f64) -> f64 {
    if !deadband_ln.is_finite() || deadband_ln <= 0.0 {
        return 0.0;
    }
    (0.5 * deadband_ln - 0.5 * step_ln).max(0.0)
}

/// Computes instantaneous mark-to-mid base inventory fraction $f_{\text{base}}(t) \in [0, 1]$ (`REQ-STR-004`).
#[inline]
pub fn compute_base_inventory_fraction(balances: &BalanceSnapshot, mid_px: f64) -> f64 {
    if !mid_px.is_finite() || mid_px <= 0.0 {
        return 0.5;
    }
    let q_val = balances
        .total_quote()
        .map(|q| q.as_decimal().to_f64())
        .unwrap_or(0.0);
    let b_val = balances
        .total_base()
        .map(|b| b.as_decimal().to_f64() * mid_px)
        .unwrap_or(0.0);
    let total = q_val + b_val;
    if !total.is_finite() || total <= 0.0 {
        0.5
    } else {
        (b_val / total).clamp(0.0, 1.0)
    }
}

/// Continuous bounded inventory skew $\text{skew}_t = -\kappa \cdot (f_{\text{base}}(t) - 0.5)$ (`REQ-STR-004`).
#[inline]
pub fn inventory_skew_ln(f_base: f64) -> f64 {
    if !f_base.is_finite() {
        return 0.0;
    }
    -INVENTORY_SKEW_KAPPA * (f_base.clamp(0.0, 1.0) - 0.5)
}

/// Computes raw analytical grid price $p_k^{\text{raw}}(t)$ using an explicit step $\Delta_{\text{eff}}$ and gap $g_t$ (`REQ-STR-004`).
#[inline]
pub fn raw_slot_price_with_step(
    eff_center: f64,
    slot_k: usize,
    side: BarSide,
    gap_ln: f64,
    step_ln: f64,
) -> f64 {
    let u_k = ((slot_k as f64) - 99.5) * step_ln;
    let offset = match side {
        BarSide::Buy => u_k - gap_ln,
        BarSide::Sell => u_k + gap_ln,
    };
    eff_center * offset.exp()
}

/// Computes raw analytical grid price $p_k^{\text{raw}}(t)$ including dynamic deadband half-spacing $g_t$:
/// `Buy`: $M_t^{\text{eff}} \exp(u_k - g_t)$, `Sell`: $M_t^{\text{eff}} \exp(u_k + g_t)$ (`REQ-STR-004`).
#[inline]
pub fn raw_slot_price(eff_center: f64, slot_k: usize, side: BarSide, gap_ln: f64) -> f64 {
    raw_slot_price_with_step(eff_center, slot_k, side, gap_ln, GRID_STEP_LN)
}

/// Contiguity-resilient raw prices for all 200 slots (`REQ-STR-004`, `AUD-008`).
#[derive(Debug, Clone, Copy)]
pub struct GridRawPrices {
    /// Target raw analytical price per slot $k \in 0..200$.
    pub prices: [f64; NB_BARS],
    /// `true` iff $\exists\, k_b > k_s$ (`Buy` slot index above `Sell` slot index).
    pub is_non_contiguous: bool,
    /// Spread-adaptive effective step $\Delta_{\text{eff}}(t)$ used for pricing.
    pub delta_eff_ln: f64,
}

/// Computes protected raw slot prices across all 200 slots, enforcing ordinal spread-safe bounds
/// strictly below $\min(B_t, P_t e^{-\frac{1}{2}\delta_t})$ for `Buy` and strictly above
/// $\max(A_t, P_t e^{+\frac{1}{2}\delta_t})$ for `Sell` whenever $k_b > k_s$ (`REQ-STR-004`, `AUD-008`).
pub fn compute_grid_raw_prices(
    slots: &GridSlots,
    eff_center: f64,
    deadband_ln: f64,
    tick: &BookTick,
) -> GridRawPrices {
    let delta_eff_ln = effective_grid_step_ln(deadband_ln);
    let g_t = deadband_half_gap_ln_with_step(deadband_ln, delta_eff_ln);
    let mut prices = [0.0f64; NB_BARS];

    let mut min_sell_k: Option<usize> = None;
    let mut max_buy_k: Option<usize> = None;
    for (k, slot) in slots.as_array().iter().enumerate() {
        prices[k] = raw_slot_price_with_step(eff_center, k, slot.side, g_t, delta_eff_ln);
        match slot.side {
            BarSide::Sell => {
                if min_sell_k.is_none() {
                    min_sell_k = Some(k);
                }
            }
            BarSide::Buy => {
                max_buy_k = Some(k);
            }
        }
    }

    let is_non_contiguous = matches!((min_sell_k, max_buy_k), (Some(ks), Some(kb)) if kb > ks);
    if is_non_contiguous {
        let mid_px = tick.mid_f64();
        let bid_f = tick.best_bid().as_decimal().to_f64();
        let ask_f = tick.best_ask().as_decimal().to_f64();
        let half_delta = if deadband_ln.is_finite() && deadband_ln > 0.0 {
            0.5 * deadband_ln
        } else {
            0.0
        };
        let buy_outer_ceil = bid_f.min(mid_px * (-half_delta).exp());
        let sell_outer_floor = ask_f.max(mid_px * half_delta.exp());

        let mut r_buy = 0usize;
        for k in (0..NB_BARS).rev() {
            if slots.as_array()[k].side == BarSide::Buy {
                let cap = buy_outer_ceil * (-((r_buy as f64) + 0.5) * delta_eff_ln).exp();
                prices[k] = prices[k].min(cap);
                r_buy += 1;
            }
        }

        let mut r_sell = 0usize;
        for (k, slot) in slots.as_array().iter().enumerate() {
            if slot.side == BarSide::Sell {
                let floor = sell_outer_floor * (((r_sell as f64) + 0.5) * delta_eff_ln).exp();
                prices[k] = prices[k].max(floor);
                r_sell += 1;
            }
        }
    }

    GridRawPrices {
        prices,
        is_non_contiguous,
        delta_eff_ln,
    }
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

    /// Flips each filled slot's `BarSide` in-place, latches `pending_rearm = true`, and records `last_fill_price` (`REQ-STR-009`).
    pub fn apply_fills_flip_only(&mut self, fills: &[ConfirmedFill]) {
        for fill in fills {
            let k = fill.slot.as_usize();
            self.0[k].side = self.0[k].side.flip();
            self.0[k].pending_rearm = true;
            self.0[k].last_fill_price = Some(fill.price);
        }
    }

    /// Re-sorts `Buy` and `Sell` bar-number pools ascending by log-distance from $P_t$ using
    /// protected raw prices (`REQ-STR-009`, `AUD-013`).
    pub fn reorder_side_pools_for_tick(
        &mut self,
        tick: &BookTick,
        eff_center: f64,
        deadband_ln: f64,
    ) {
        let mid_px = tick.mid_f64();
        let grid_prices = compute_grid_raw_prices(self, eff_center, deadband_ln, tick);
        self.reorder_pools_from_prices(mid_px, &grid_prices.prices);
    }

    fn reorder_pools_from_prices(&mut self, mid_px: f64, raw_prices: &[f64; NB_BARS]) {
        let default_bn = self.0[0].bar_num;

        let mut buy_nums = [default_bn; NB_BARS];
        let mut buy_indices = [(0.0f64, 0usize); NB_BARS];
        let mut n_buy = 0usize;

        let mut sell_nums = [default_bn; NB_BARS];
        let mut sell_indices = [(0.0f64, 0usize); NB_BARS];
        let mut n_sell = 0usize;

        for (k, slot) in self.0.iter().enumerate() {
            let dist = (raw_prices[k] / mid_px).ln().abs();
            match slot.side {
                BarSide::Buy => {
                    buy_nums[n_buy] = slot.bar_num;
                    buy_indices[n_buy] = (dist, k);
                    n_buy += 1;
                }
                BarSide::Sell => {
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

    /// Rebalances exhausted side slots (`AUD-009`) when one side has zero slots while its exploitable
    /// balance exceeds `2 * min_quote_size`: reassigns the farthest non-active slot from the opposite
    /// side without modifying `{1..=200}` bijection (`REQ-STR-008`, `REQ-STR-004`).
    pub fn rebalance_exhausted_side(
        &mut self,
        active_mask: &ActiveSlotMask,
        balances: &BalanceSnapshot,
        tick: &BookTick,
        rules: &PairRules,
    ) -> Result<bool, EngineError> {
        let mut buy_count = 0usize;
        let mut sell_count = 0usize;
        for slot in &self.0 {
            match slot.side {
                BarSide::Buy => buy_count += 1,
                BarSide::Sell => sell_count += 1,
            }
        }

        let two_min_quote = rules.min_quote_size.checked_add(rules.min_quote_size)?;
        let total_quote = balances.total_quote()?;
        let total_base = balances.total_base()?;
        let base_quote_val = QuoteAmount::raw_notional(tick.best_bid(), total_base)?;

        if sell_count == 0 && total_base >= rules.min_base_size && base_quote_val > two_min_quote {
            // Reassign farthest inactive Buy slot (lowest slot index k) to Sell:
            for (k, slot) in self.0.iter_mut().enumerate() {
                let idx = SlotIdx::from_usize(k)?;
                if slot.side == BarSide::Buy && !active_mask.is_active(idx) {
                    slot.side = BarSide::Sell;
                    slot.pending_rearm = false;
                    slot.last_fill_price = None;
                    return Ok(true);
                }
            }
        } else if buy_count == 0 && total_quote > two_min_quote {
            // Reassign farthest inactive Sell slot (highest slot index k) to Buy:
            for k in (0..NB_BARS).rev() {
                let idx = SlotIdx::from_usize(k)?;
                if self.0[k].side == BarSide::Sell && !active_mask.is_active(idx) {
                    self.0[k].side = BarSide::Buy;
                    self.0[k].pending_rearm = false;
                    self.0[k].last_fill_price = None;
                    return Ok(true);
                }
            }
        }

        Ok(false)
    }

    /// Test helper to latch `pending_rearm` and `last_fill_price` on all `Sell` slots (`AUD-001`).
    #[cfg(test)]
    pub(crate) fn latch_all_sells_pending_rearm_for_test(&mut self, last_fill: Price) {
        for slot in &mut self.0 {
            if slot.side == BarSide::Sell {
                slot.pending_rearm = true;
                slot.last_fill_price = Some(last_fill);
            }
        }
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
        self.apply_fills_flip_only(fills);

        let delta_eff = effective_grid_step_ln(deadband_ln);
        let g_t = deadband_half_gap_ln_with_step(deadband_ln, delta_eff);
        let mut raw_prices = [0.0f64; NB_BARS];
        for (k, slot) in self.0.iter().enumerate() {
            raw_prices[k] = raw_slot_price_with_step(eff_center, k, slot.side, g_t, delta_eff);
        }
        self.reorder_pools_from_prices(mid_px, &raw_prices);
    }

    /// Clears `pending_rearm` on slots whose raw price clears $P_t$ by $\frac{1}{2}\delta_t$ on the passive
    /// side, whose snapped price satisfies `POST_ONLY` BBO bounds, and whose snapped price is strictly
    /// non-losing vs `last_fill_price` (`p_sell > last_buy_fill` / `p_buy < last_sell_fill`) unless
    /// deadlock recovery `unlock_buy` / `unlock_sell` (`> DEADLOCK_MAX_MID_DRIFT_LN`) is active (`REQ-STR-009`, `AUD-001`).
    pub fn update_rearm_gates(
        &mut self,
        tick: &BookTick,
        mid_px: f64,
        deadband_ln: f64,
        eff_center: f64,
        rules: &PairRules,
    ) {
        self.update_rearm_gates_with_unlock(
            tick,
            mid_px,
            deadband_ln,
            eff_center,
            rules,
            false,
            false,
        );
    }

    /// Clears `pending_rearm` with explicit deadlock-unlock flags from `compute_skip_shift_with_context` (`REQ-STR-009`, `AUD-001`).
    #[allow(clippy::too_many_arguments)]
    pub fn update_rearm_gates_with_unlock(
        &mut self,
        tick: &BookTick,
        mid_px: f64,
        deadband_ln: f64,
        eff_center: f64,
        rules: &PairRules,
        unlock_buy: bool,
        unlock_sell: bool,
    ) {
        let grid_prices = compute_grid_raw_prices(self, eff_center, deadband_ln, tick);
        let half_delta = 0.5 * deadband_ln;
        let buy_raw_ceil = mid_px * (-half_delta).exp();
        let sell_raw_floor = mid_px * half_delta.exp();

        let mut has_non_rearm_buy = false;
        let mut has_non_rearm_sell = false;
        for slot in &self.0 {
            if !slot.pending_rearm {
                match slot.side {
                    BarSide::Buy => has_non_rearm_buy = true,
                    BarSide::Sell => has_non_rearm_sell = true,
                }
            }
        }

        for (k, slot) in self.0.iter_mut().enumerate() {
            if !slot.pending_rearm {
                continue;
            }
            let raw_px = grid_prices.prices[k];
            match slot.side {
                BarSide::Buy => {
                    let bypass_last_fill = unlock_buy
                        && (!has_non_rearm_buy
                            || slot.last_fill_price.is_some_and(|last_px| {
                                (last_px.as_decimal().to_f64() / mid_px).ln().abs()
                                    > DEADLOCK_MAX_MID_DRIFT_LN
                            }));
                    if raw_px <= buy_raw_ceil
                        && let Ok(snap_px) =
                            Price::snap_from_raw_f64(raw_px, rules.price_step, RoundMode::Down)
                        && snap_px < tick.best_ask()
                        && (!grid_prices.is_non_contiguous || snap_px < tick.best_bid())
                        && (bypass_last_fill
                            || slot.last_fill_price.is_none_or(|last_px| snap_px < last_px))
                    {
                        slot.pending_rearm = false;
                    }
                }
                BarSide::Sell => {
                    let bypass_last_fill = unlock_sell
                        && (!has_non_rearm_sell
                            || slot.last_fill_price.is_some_and(|last_px| {
                                (last_px.as_decimal().to_f64() / mid_px).ln().abs()
                                    > DEADLOCK_MAX_MID_DRIFT_LN
                            }));
                    if raw_px >= sell_raw_floor
                        && let Ok(snap_px) =
                            Price::snap_from_raw_f64(raw_px, rules.price_step, RoundMode::Up)
                        && snap_px > tick.best_bid()
                        && (!grid_prices.is_non_contiguous || snap_px > tick.best_ask())
                        && (bypass_last_fill
                            || slot.last_fill_price.is_none_or(|last_px| snap_px > last_px))
                    {
                        slot.pending_rearm = false;
                    }
                }
            }
        }
    }
}

/// Inventory availability flags guiding bounded `pending_rearm` deadlock recovery (`REQ-STR-010`, `AUD-001`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct SideInventoryContext {
    /// `true` iff available quote balance can fund at least one minimum order.
    pub can_quote_buy: bool,
    /// `true` iff available base inventory can fund at least one minimum order.
    pub can_quote_sell: bool,
}

impl SideInventoryContext {
    /// Derives side inventory eligibility from `balances`, `tick`, and `rules` (`REQ-STR-008`, `REQ-STR-010`).
    pub fn from_balances(
        balances: &BalanceSnapshot,
        tick: &BookTick,
        rules: &PairRules,
    ) -> Result<Self, EngineError> {
        let total_quote = balances.total_quote()?;
        let total_base = balances.total_base()?;
        let base_quote_val = QuoteAmount::raw_notional(tick.best_bid(), total_base)?;
        Ok(Self {
            can_quote_buy: total_quote >= rules.min_quote_size,
            can_quote_sell: total_base >= rules.min_base_size
                && base_quote_val >= rules.min_quote_size,
        })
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
    /// `true` iff `Buy` deadlock stall recovery (`> DEADLOCK_MAX_MID_DRIFT_LN`) triggered.
    pub deadlock_unlocked_buy: bool,
    /// `true` iff `Sell` deadlock stall recovery (`> DEADLOCK_MAX_MID_DRIFT_LN`) triggered.
    pub deadlock_unlocked_sell: bool,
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
    compute_skip_shift_with_context(
        slots,
        active_mask,
        anchor_m,
        current_shift_ln,
        deadband_ln,
        tick,
        SideInventoryContext::default(),
    )
}

/// Deadlock-free skipped-order grid shift with inventory-aware `pending_rearm` unlock (`REQ-STR-010`, `AUD-001`, `AUD-008`).
pub fn compute_skip_shift_with_context(
    slots: &GridSlots,
    active_mask: &ActiveSlotMask,
    anchor_m: f64,
    current_shift_ln: f64,
    deadband_ln: f64,
    tick: &BookTick,
    inv_ctx: SideInventoryContext,
) -> SkipShiftOutcome {
    let bid_f = tick.best_bid().as_decimal().to_f64();
    let ask_f = tick.best_ask().as_decimal().to_f64();
    let mid_px = tick.mid_f64();
    let delta_eff = effective_grid_step_ln(deadband_ln);
    let g_t = deadband_half_gap_ln_with_step(deadband_ln, delta_eff);

    let mut min_inactive_sell_k: Option<usize> = None;
    let mut max_inactive_buy_k: Option<usize> = None;
    let mut min_any_inactive_sell_k: Option<usize> = None;
    let mut max_any_inactive_buy_k: Option<usize> = None;
    let mut min_any_sell_k: Option<usize> = None;
    let mut max_any_buy_k: Option<usize> = None;

    for (k, slot) in slots.as_array().iter().enumerate() {
        match slot.side {
            BarSide::Sell => {
                if min_any_sell_k.is_none() {
                    min_any_sell_k = Some(k);
                }
            }
            BarSide::Buy => {
                max_any_buy_k = Some(k);
            }
        }
        let Ok(idx) = SlotIdx::from_usize(k) else {
            continue;
        };
        if active_mask.is_active(idx) {
            continue;
        }
        match slot.side {
            BarSide::Sell => {
                if min_any_inactive_sell_k.is_none() {
                    min_any_inactive_sell_k = Some(k);
                }
                if !slot.pending_rearm && min_inactive_sell_k.is_none() {
                    min_inactive_sell_k = Some(k);
                }
            }
            BarSide::Buy => {
                max_any_inactive_buy_k = Some(k);
                if !slot.pending_rearm {
                    max_inactive_buy_k = Some(k);
                }
            }
        }
    }

    let raw_price_at = |k: usize, side: BarSide, shift: f64| -> f64 {
        let u_k = ((k as f64) - 99.5) * delta_eff;
        let offset = match side {
            BarSide::Buy => shift + u_k - g_t,
            BarSide::Sell => shift + u_k + g_t,
        };
        anchor_m * offset.exp()
    };

    let eff_center_cur = anchor_m * current_shift_ln.exp();
    let center_drift = (mid_px / eff_center_cur).ln().abs();

    // Determine whether either side is stalled on `pending_rearm` beyond `DEADLOCK_MAX_MID_DRIFT_LN` (`AUD-001`):
    let deadlock_unlocked_sell = inv_ctx.can_quote_sell
        && min_any_inactive_sell_k.is_some_and(|k_s| {
            let best_sell_px = raw_price_at(k_s, BarSide::Sell, current_shift_ln);
            let sell_lag_ln = (mid_px / best_sell_px).ln();
            let non_rearm_missing_or_far = min_inactive_sell_k.is_none_or(|k_nr| {
                (mid_px / raw_price_at(k_nr, BarSide::Sell, current_shift_ln)).ln()
                    > DEADLOCK_MAX_MID_DRIFT_LN
            });
            non_rearm_missing_or_far
                && (sell_lag_ln > DEADLOCK_MAX_MID_DRIFT_LN
                    || center_drift > DEADLOCK_MAX_MID_DRIFT_LN)
        });

    let deadlock_unlocked_buy = inv_ctx.can_quote_buy
        && max_any_inactive_buy_k.is_some_and(|k_b| {
            let best_buy_px = raw_price_at(k_b, BarSide::Buy, current_shift_ln);
            let buy_lag_ln = (best_buy_px / mid_px).ln();
            let buy_below_lag_ln = (mid_px / best_buy_px).ln();
            let non_rearm_missing_or_far = max_inactive_buy_k.is_none_or(|k_nr| {
                (raw_price_at(k_nr, BarSide::Buy, current_shift_ln) / mid_px).ln()
                    > DEADLOCK_MAX_MID_DRIFT_LN
            });
            non_rearm_missing_or_far
                && (buy_lag_ln > DEADLOCK_MAX_MID_DRIFT_LN
                    || buy_below_lag_ln > DEADLOCK_MAX_MID_DRIFT_LN
                    || center_drift > DEADLOCK_MAX_MID_DRIFT_LN)
        });

    let eff_sell_k = if deadlock_unlocked_sell {
        min_any_inactive_sell_k
    } else {
        min_inactive_sell_k
    };
    let eff_buy_k = if deadlock_unlocked_buy {
        max_any_inactive_buy_k
    } else {
        max_inactive_buy_k
    };

    // Non-contiguous lag conflict guard (`REQ-STR-010`, `AUD-008`):
    // When inverted slots cross BBO simultaneously, suppress if grid center is within deadlock bound;
    // if center has drifted > DEADLOCK_MAX_MID_DRIFT_LN away from mid, shift unidirectionally toward mid.
    let mut forced_dir: i8 = 0;
    if let (Some(k_s), Some(k_b)) = (eff_sell_k, eff_buy_k)
        && k_b > k_s
        && raw_price_at(k_s, BarSide::Sell, current_shift_ln) < bid_f
        && raw_price_at(k_b, BarSide::Buy, current_shift_ln) > ask_f
    {
        if center_drift <= DEADLOCK_MAX_MID_DRIFT_LN {
            return SkipShiftOutcome {
                steps_applied: 0,
                new_shift_ln: current_shift_ln,
                suppressed_non_contiguous: true,
                hit_step_cap: false,
                deadlock_unlocked_buy,
                deadlock_unlocked_sell,
            };
        }
        forced_dir = if eff_center_cur < mid_px { 1 } else { -1 };
    }

    let mut shift = current_shift_ln;
    let mut steps: i32 = 0;
    let mut total_iters: usize = 0;
    let mut hit_cap = false;

    if forced_dir >= 0
        && let Some(k_s) = eff_sell_k
    {
        while raw_price_at(k_s, BarSide::Sell, shift) < bid_f
            && (forced_dir == 0 || anchor_m * shift.exp() < mid_px)
        {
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
        && forced_dir <= 0
        && let Some(k_b) = eff_buy_k
    {
        while raw_price_at(k_b, BarSide::Buy, shift) > ask_f
            && (forced_dir == 0 || anchor_m * shift.exp() > mid_px)
        {
            if total_iters >= MAX_SKIP_SHIFT_STEPS_PER_TICK {
                hit_cap = true;
                break;
            }
            total_iters += 1;
            steps -= 1;
            shift = current_shift_ln + (steps as f64) * GRID_STEP_LN;
        }
    }

    // If all slots are on one side (no eff_sell_k / eff_buy_k) or both sides are stuck behind mid
    // beyond DEADLOCK_MAX_MID_DRIFT_LN, track grid boundary toward mid if center drifted > 150 bps.
    if steps == 0 && !hit_cap && (deadlock_unlocked_sell || deadlock_unlocked_buy) {
        if deadlock_unlocked_sell
            && let Some(k_b) = max_any_buy_k
            && (mid_px / raw_price_at(k_b, BarSide::Buy, shift)).ln() > DEADLOCK_MAX_MID_DRIFT_LN
        {
            while raw_price_at(k_b, BarSide::Buy, shift) < bid_f * (-delta_eff).exp() {
                if total_iters >= MAX_SKIP_SHIFT_STEPS_PER_TICK {
                    hit_cap = true;
                    break;
                }
                total_iters += 1;
                steps += 1;
                shift = current_shift_ln + (steps as f64) * GRID_STEP_LN;
            }
        } else if deadlock_unlocked_buy
            && let Some(k_s) = min_any_sell_k
            && (raw_price_at(k_s, BarSide::Sell, shift) / mid_px).ln() > DEADLOCK_MAX_MID_DRIFT_LN
        {
            while raw_price_at(k_s, BarSide::Sell, shift) > ask_f * delta_eff.exp() {
                if total_iters >= MAX_SKIP_SHIFT_STEPS_PER_TICK {
                    hit_cap = true;
                    break;
                }
                total_iters += 1;
                steps -= 1;
                shift = current_shift_ln + (steps as f64) * GRID_STEP_LN;
            }
        }
    }

    SkipShiftOutcome {
        steps_applied: steps,
        new_shift_ln: shift,
        suppressed_non_contiguous: false,
        hit_step_cap: hit_cap,
        deadlock_unlocked_buy,
        deadlock_unlocked_sell,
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

/// Computes target quote notional $s_n = \max(\text{ceil\_step}(1.05 \cdot \text{min\_quote\_size}),\; \lfloor n \cdot c_t / 20\,100 \rfloor)$ at internal scale $\ge 12$ (`REQ-STR-008`, `AUD-009`).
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
/// `1.05x` head notional floor, downward `base_step` sizing, `quote_settle_step`-floored buy budget
/// alignment (with `+1 base_step` eligibility lift), adaptive step $\Delta_{\text{eff}}(t)$, and
/// non-contiguity ordinal rank bounds (`REQ-CFG-001`, `REQ-CFG-005`, `REQ-VEN-004`, `REQ-STR-004`, `REQ-STR-008`).
pub fn select_desired_book(
    slots: &GridSlots,
    eff_center: f64,
    deadband_ln: f64,
    tick: &BookTick,
    balances: &BalanceSnapshot,
    rules: &PairRules,
) -> Result<DesiredBook, EngineError> {
    let grid_prices = compute_grid_raw_prices(slots, eff_center, deadband_ln, tick);
    let mid_px = tick.mid_f64();
    let equity_c = compute_total_equity_quote(balances, tick)?;
    let floor_quote = rules
        .min_quote_size
        .scale_bps_ceil_to_step(MIN_NOTIONAL_SAFETY_FACTOR_BPS, rules.quote_settle_step)?;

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
        let raw_px = grid_prices.prices[k];
        let dist = (raw_px / mid_px).ln().abs();

        match slot.side {
            BarSide::Buy => {
                if let Ok(snap_px) =
                    Price::snap_from_raw_f64(raw_px, rules.price_step, RoundMode::Down)
                    && snap_px < tick.best_ask()
                    && (!grid_prices.is_non_contiguous || snap_px < tick.best_bid())
                {
                    buy_cands[n_buy_cands] = (dist, slot_idx, slot.bar_num, snap_px);
                    n_buy_cands += 1;
                }
            }
            BarSide::Sell => {
                if let Ok(snap_px) =
                    Price::snap_from_raw_f64(raw_px, rules.price_step, RoundMode::Up)
                    && snap_px > tick.best_bid()
                    && (!grid_prices.is_non_contiguous || snap_px > tick.best_ask())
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
    let min_quote_ceil = rules
        .min_quote_size
        .quantize(rules.quote_settle_step, RoundMode::Up)?;
    let mut emitted_buys = 0usize;
    for &(_, slot_idx, bar_num, snap_px) in &buy_cands[..n_buy_cands] {
        if emitted_buys >= ACTIVE_ORDERS_PER_SIDE {
            break;
        }
        let s_n = target_bar_quote_notional(bar_num, equity_c, floor_quote)?;
        let budget = if s_n <= rem_quote { s_n } else { rem_quote };
        let mut q_buy = QuoteAmount::align_buy_base_down(
            budget,
            snap_px,
            rules.base_step,
            rules.quote_settle_step,
        )?;
        let mut notional = QuoteAmount::raw_notional(snap_px, q_buy)?;
        if notional < rules.min_quote_size
            && s_n >= rules.min_quote_size
            && rem_quote >= min_quote_ceil
        {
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
        let s_n = target_bar_quote_notional(bar_num, equity_c, floor_quote)?;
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
        // BarNum(1) boundary regression tests at c_0 = 2095 and c_0 = 2120.50 (`AUD-009`):
        for (q_str, b_str, expect_buy_bar1, expect_sell_bar1) in [
            ("1060.25", "0.82405838", true, false),
            ("1065.54", "0.81994684", false, true),
            ("1047.50", "0.81414870", true, false),
            ("1052.74", "0.81007601", false, true),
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

    #[test]
    fn non_contiguous_grid_protects_bbo_and_prevents_self_crossing() {
        let pair = TradingPair::try_new("SOL", "USD").unwrap();
        let rules = PairRules::try_new(
            pair,
            Price::parse_wire("0.01").unwrap(),
            QuoteAmount::parse_wire("0.01").unwrap(),
            BaseQty::parse_wire("0.00000001").unwrap(),
            BaseQty::parse_wire("0.00001").unwrap(),
            QuoteAmount::parse_wire("0.10").unwrap(),
        )
        .unwrap();

        let mut plan = StartupOptimizer::optimize(StartupInputs {
            mid_p0: 1254.15,
            anchor_m0: 1254.15,
            deadband_0_ln: 0.00075,
            quote_0: QuoteAmount::parse_wire("1500").unwrap(),
            base_0: BaseQty::parse_wire("1.2").unwrap(),
        })
        .unwrap();

        // Create non-contiguous hole like live 153408: k_b = 111 (Buy) > k_s = 107 (Sell)
        plan.slots.0[107].side = BarSide::Sell;
        plan.slots.0[107].pending_rearm = false;
        plan.slots.0[111].side = BarSide::Buy;
        plan.slots.0[111].pending_rearm = false;

        let tick = BookTick::try_new(
            TsMs::from_millis(10_000),
            Price::parse_wire("1253.68").unwrap(),
            Price::parse_wire("1254.62").unwrap(),
        )
        .unwrap(); // 7.5 bps spread
        let deadband_ln = 0.00075;
        assert!((effective_grid_step_ln(deadband_ln) - 0.0001875).abs() < 1e-12);

        let raw = compute_grid_raw_prices(&plan.slots, 1254.15, deadband_ln, &tick);
        assert!(raw.is_non_contiguous);

        let balances = BalanceSnapshot {
            free_quote: QuoteAmount::parse_wire("1500").unwrap(),
            reserved_quote: QuoteAmount::ZERO,
            free_base: BaseQty::parse_wire("1.2").unwrap(),
            reserved_base: BaseQty::ZERO,
        };
        let desired =
            select_desired_book(&plan.slots, 1254.15, deadband_ln, &tick, &balances, &rules)
                .unwrap();

        assert_eq!(desired.buys.iter().flatten().count(), 2);
        assert_eq!(desired.sells.iter().flatten().count(), 2);

        let max_buy = desired
            .buys
            .iter()
            .flatten()
            .map(|q| q.price)
            .max()
            .unwrap();
        let min_sell = desired
            .sells
            .iter()
            .flatten()
            .map(|q| q.price)
            .min()
            .unwrap();
        assert!(
            max_buy < tick.best_bid(),
            "buy {max_buy} >= bid {}",
            tick.best_bid()
        );
        assert!(
            min_sell > tick.best_ask(),
            "sell {min_sell} <= ask {}",
            tick.best_ask()
        );
        assert!(max_buy < min_sell);
    }

    #[test]
    fn rebalance_exhausted_side_restores_quoting_and_preserves_bijection() {
        let pair = TradingPair::try_new("SOL", "USD").unwrap();
        let rules = PairRules::try_new(
            pair,
            Price::parse_wire("0.01").unwrap(),
            QuoteAmount::parse_wire("0.01").unwrap(),
            BaseQty::parse_wire("0.00000001").unwrap(),
            BaseQty::parse_wire("0.00001").unwrap(),
            QuoteAmount::parse_wire("0.10").unwrap(),
        )
        .unwrap();

        let mut plan = StartupOptimizer::optimize(StartupInputs {
            mid_p0: 1222.0,
            anchor_m0: 1222.0,
            deadband_0_ln: 0.0006,
            quote_0: QuoteAmount::parse_wire("2044.25").unwrap(),
            base_0: BaseQty::parse_wire("0.03753905").unwrap(),
        })
        .unwrap();

        // Force all slots to Buy (0 Sell slots) while base inventory > 2 * min_quote_size
        for s in &mut plan.slots.0 {
            s.side = BarSide::Buy;
            s.pending_rearm = false;
        }
        let tick = BookTick::try_new(
            TsMs::from_millis(20_000),
            Price::parse_wire("1221.90").unwrap(),
            Price::parse_wire("1222.60").unwrap(),
        )
        .unwrap();
        let bal = BalanceSnapshot {
            free_quote: QuoteAmount::parse_wire("2044.25").unwrap(),
            reserved_quote: QuoteAmount::ZERO,
            free_base: BaseQty::parse_wire("0.03753905").unwrap(),
            reserved_base: BaseQty::ZERO,
        };
        let mask = ActiveSlotMask::empty();
        assert!(
            plan.slots
                .rebalance_exhausted_side(&mask, &bal, &tick, &rules)
                .unwrap()
        );
        assert!(plan.slots.verify_bijection());
        assert_eq!(
            plan.slots
                .as_array()
                .iter()
                .filter(|s| s.side == BarSide::Sell)
                .count(),
            1
        );

        let desired =
            select_desired_book(&plan.slots, 1222.25, 0.0006, &tick, &bal, &rules).unwrap();
        assert_eq!(desired.sells.iter().flatten().count(), 1);
        assert!(desired.sells[0].unwrap().price > tick.best_ask());
    }
}
