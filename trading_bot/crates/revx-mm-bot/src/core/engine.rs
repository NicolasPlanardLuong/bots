//! Unified pure Sans-I/O `StrategyEngine` shared identically by offline simulation and live runner.
//!
//! Traceability:
//! - `REQ-SIM-001`: Single shared pure strategy + virtual-bar state machine invoked by `sim` and `live`.
//! - `REQ-STR-001..010`: Deterministic 6-step per-tick pipeline (`SPEC.md` §5.1).

use std::fmt;

use crate::core::anchor::EmaAnchor;
use crate::core::deadband::DeadbandWindow;
use crate::core::grid::{
    GridSlots, SideInventoryContext, compute_base_inventory_fraction,
    compute_skip_shift_with_context, inventory_skew_ln, select_desired_book,
};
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

        // Compute continuous bounded inventory skew (`REQ-STR-004`, `AUD-010`).
        let f_base = compute_base_inventory_fraction(input.balances, mid_px);
        let skew_ln = inventory_skew_ln(f_base);
        let effective_anchor = anchor_m * skew_ln.exp();
        let inv_ctx = SideInventoryContext::from_balances(input.balances, &tick, &self.rules)?;

        // Step 3: Apply confirmed full fills (flip side, latch pending_rearm=true, record last_fill_price) (`REQ-STR-009`).
        if !input.confirmed_fills.is_empty() {
            slots.apply_fills_flip_only(input.confirmed_fills);
        }

        // Rebalance exhausted side if one side has 0 slots while holding > 2*min_quote_size (`AUD-009`).
        let rebalanced = slots.rebalance_exhausted_side(
            input.active_mask,
            input.balances,
            &tick,
            &self.rules,
        )?;

        // Step 4: Skipped-order grid shift with deadlock-escape & non-contiguous resilience (`REQ-STR-010`, `AUD-001`, `AUD-008`),
        // followed by post-shift pool re-sort when fills or rebalancing occurred (`AUD-013`).
        let skip_outcome = compute_skip_shift_with_context(
            slots,
            input.active_mask,
            effective_anchor,
            self.shift_ln,
            delta_t,
            &tick,
            inv_ctx,
        );
        self.shift_ln = skip_outcome.new_shift_ln;
        let eff_center = effective_anchor * self.shift_ln.exp();

        if !input.confirmed_fills.is_empty() || rebalanced {
            slots.reorder_side_pools_for_tick(&tick, eff_center, delta_t);
        }

        // Step 5: Clear pending_rearm gates satisfying half-deadband + POST_ONLY BBO + bounded non-losing fill gate (`REQ-STR-009`, `AUD-001`).
        slots.update_rearm_gates_with_unlock(
            &tick,
            mid_px,
            delta_t,
            eff_center,
            &self.rules,
            skip_outcome.deadlock_unlocked_buy,
            skip_outcome.deadlock_unlocked_sell,
        );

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
    use crate::domain::{BaseQty, QuoteAmount, RoundMode, TradingPair};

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

        let mut engine = StrategyEngine::new(rules.clone(), None).unwrap();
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

    #[test]
    fn engine_breaks_pending_rearm_deadlock_after_3pct_drop_and_2pct_rebound() {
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

        let mut engine = StrategyEngine::new(rules.clone(), None).unwrap();
        let mask = ActiveSlotMask::empty();
        // Start slightly base-light so K_sell is small (20 Sell slots, 180 Buy slots), then drop -3%
        // and simulate fills flipping all Sell slots into pending_rearm=true, then rebound +2%.
        let mut bal = BalanceSnapshot {
            free_quote: QuoteAmount::parse_wire("1900").unwrap(),
            reserved_quote: QuoteAmount::ZERO,
            free_base: BaseQty::parse_wire("0.16").unwrap(),
            reserved_base: BaseQty::ZERO,
        };

        let out0 = engine
            .step(TickStepInput {
                raw_ts: TsMs::from_millis(1_000),
                raw_bid: Some(Price::parse_wire("1250.00").unwrap()),
                raw_ask: Some(Price::parse_wire("1250.80").unwrap()),
                confirmed_fills: &[],
                active_mask: &mask,
                balances: &bal,
            })
            .unwrap();
        assert!(out0.tick_accepted);

        // Simulate -3% drop (1250 -> 1212.50) in 10 steps while filling any resting Sell slot so every
        // Sell slot ends up with pending_rearm = true (`last_fill_price` around 1250) and shift_ln drops ~ -300 bps:
        let mut ts = 2_000u64;
        for step_i in 1..=10 {
            let mid = 1250.0 * (1.0 - 0.003 * (step_i as f64));
            let bid =
                Price::snap_from_raw_f64(mid - 0.40, rules.price_step, RoundMode::Down).unwrap();
            let ask =
                Price::snap_from_raw_f64(mid + 0.40, rules.price_step, RoundMode::Up).unwrap();

            // Collect all current Sell slots to flip them into pending_rearm Buy or flip Buy into pending_rearm Sell
            let mut fills = Vec::new();
            if let Some(slots) = engine.slots() {
                for (k, s) in slots.as_array().iter().enumerate() {
                    if s.side == crate::domain::BarSide::Buy && k >= 180 && !s.pending_rearm {
                        fills.push(ConfirmedFill {
                            slot: crate::domain::SlotIdx::from_usize(k).unwrap(),
                            side: crate::domain::BarSide::Buy,
                            price: Price::parse_wire("1248.00").unwrap(),
                            base_size: BaseQty::parse_wire("0.001").unwrap(),
                            ts: TsMs::from_millis(ts),
                        });
                    }
                }
            }
            let _ = engine
                .step(TickStepInput {
                    raw_ts: TsMs::from_millis(ts),
                    raw_bid: Some(bid),
                    raw_ask: Some(ask),
                    confirmed_fills: &fills,
                    active_mask: &mask,
                    balances: &bal,
                })
                .unwrap();
            ts += 1_000;
        }

        // Now force all Sell slots to pending_rearm = true with high last_fill_price=1248.00 while
        // holding free_base=0.05 (enough to quote Sell), replicating the AUD-001 stall state at ~1212.50.
        if let Some(slots) = engine.slots.as_mut() {
            slots.latch_all_sells_pending_rearm_for_test(Price::parse_wire("1248.00").unwrap());
        }
        bal.free_base = BaseQty::parse_wire("0.05").unwrap();

        // First verify anti-losing-flip protection for small < 150 bps move (1212.50 -> 1218.00 = +45 bps):
        let small_rebound = engine
            .step(TickStepInput {
                raw_ts: TsMs::from_millis(ts),
                raw_bid: Some(Price::parse_wire("1217.60").unwrap()),
                raw_ask: Some(Price::parse_wire("1218.40").unwrap()),
                confirmed_fills: &[],
                active_mask: &mask,
                balances: &bal,
            })
            .unwrap();
        assert_eq!(small_rebound.desired_book.sells.iter().flatten().count(), 0);

        // Now rebound +2.0% from 1212.50 -> 1236.75 (> 150 bps drift above stalled grid):
        // Deadlock breaker MUST unlock skip-shift and rearm Sell quotes!
        ts += 1_000;
        let rebound = engine
            .step(TickStepInput {
                raw_ts: TsMs::from_millis(ts),
                raw_bid: Some(Price::parse_wire("1236.35").unwrap()),
                raw_ask: Some(Price::parse_wire("1237.15").unwrap()),
                confirmed_fills: &[],
                active_mask: &mask,
                balances: &bal,
            })
            .unwrap();
        assert!(
            rebound.skip_shift_steps > 0,
            "expected upward skip-shift recovery"
        );
        assert!(
            rebound.desired_book.sells.iter().flatten().count() >= 1,
            "Sell side must recover from pending_rearm deadlock after >150 bps rebound"
        );
        assert!(engine.slots().unwrap().verify_bijection());
    }

    #[test]
    fn continuous_inventory_skew_brakes_directional_accumulation_and_post_shift_reorder_tracks_center()
     {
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

        let tick = (
            Some(Price::parse_wire("999.60").unwrap()),
            Some(Price::parse_wire("1000.40").unwrap()),
        );
        let mask = ActiveSlotMask::empty();

        // Engine A & Engine B both start 50/50 at 1000.0 so K_sell=100, shift_0=0 identically
        let mut eng_neutral = StrategyEngine::new(rules.clone(), Some(1000.0)).unwrap();
        let mut eng_heavy_base = StrategyEngine::new(rules, Some(1000.0)).unwrap();
        let bal_neutral = BalanceSnapshot {
            free_quote: QuoteAmount::parse_wire("1000").unwrap(),
            reserved_quote: QuoteAmount::ZERO,
            free_base: BaseQty::parse_wire("1.0").unwrap(),
            reserved_base: BaseQty::ZERO,
        };
        let out_n = eng_neutral
            .step(TickStepInput {
                raw_ts: TsMs::from_millis(1_000),
                raw_bid: tick.0,
                raw_ask: tick.1,
                confirmed_fills: &[],
                active_mask: &mask,
                balances: &bal_neutral,
            })
            .unwrap();
        let _ = eng_heavy_base
            .step(TickStepInput {
                raw_ts: TsMs::from_millis(1_000),
                raw_bid: tick.0,
                raw_ask: tick.1,
                confirmed_fills: &[],
                active_mask: &mask,
                balances: &bal_neutral,
            })
            .unwrap();

        // On tick 2, Engine B holds heavy base (f_base = 0.90 => skew = -16 bps) while Engine A stays 50/50.
        // Heavy-base skew MUST push Buy quotes lower (braking accumulation) and pull Sell quotes closer to ask.
        let bal_heavy_base = BalanceSnapshot {
            free_quote: QuoteAmount::parse_wire("200").unwrap(),
            reserved_quote: QuoteAmount::ZERO,
            free_base: BaseQty::parse_wire("1.8").unwrap(),
            reserved_base: BaseQty::ZERO,
        };
        let out_n2 = eng_neutral
            .step(TickStepInput {
                raw_ts: TsMs::from_millis(2_000),
                raw_bid: tick.0,
                raw_ask: tick.1,
                confirmed_fills: &[],
                active_mask: &mask,
                balances: &bal_neutral,
            })
            .unwrap();
        let out_hb2 = eng_heavy_base
            .step(TickStepInput {
                raw_ts: TsMs::from_millis(2_000),
                raw_bid: tick.0,
                raw_ask: tick.1,
                confirmed_fills: &[],
                active_mask: &mask,
                balances: &bal_heavy_base,
            })
            .unwrap();
        assert!(out_n.tick_accepted && out_n2.tick_accepted && out_hb2.tick_accepted);
        let buy_n = out_n2.desired_book.buys[0].unwrap().price;
        let buy_hb = out_hb2.desired_book.buys[0].unwrap().price;
        assert!(
            buy_hb < buy_n,
            "heavy-base skew should quote buys strictly below neutral ({buy_hb} < {buy_n})"
        );

        // Post-shift pool re-sort test (`AUD-013`): simultaneous fill + +80 bps jump
        let fill_slot = out_n2.desired_book.sells[0].unwrap().slot;
        let out_jump = eng_neutral
            .step(TickStepInput {
                raw_ts: TsMs::from_millis(3_000),
                raw_bid: Some(Price::parse_wire("1002.60").unwrap()),
                raw_ask: Some(Price::parse_wire("1003.40").unwrap()),
                confirmed_fills: &[ConfirmedFill {
                    slot: fill_slot,
                    side: crate::domain::BarSide::Sell,
                    price: out_n2.desired_book.sells[0].unwrap().price,
                    base_size: out_n2.desired_book.sells[0].unwrap().base_size,
                    ts: TsMs::from_millis(3_000),
                }],
                active_mask: &mask,
                balances: &bal_neutral,
            })
            .unwrap();
        assert!(out_jump.skip_shift_steps > 0);
        assert!(eng_neutral.slots().unwrap().verify_bijection());
        // Verify Sell bar_num=1 (or minimum Sell bar_num) sits on the Sell slot emitted nearest mid
        let sells: Vec<_> = out_jump.desired_book.sells.iter().flatten().collect();
        if sells.len() == 2 {
            assert!(sells[0].bar_num <= sells[1].bar_num);
        }
    }
}
