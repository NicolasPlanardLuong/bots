//! Virtual `StrictCross` matching engine and `FixedDecimal` settlement ledger.
//!
//! Traceability:
//! - `REQ-VEN-004`: `CEIL` (`quote_settle_step`) buy debit and `FLOOR` (`quote_settle_step`) sell credit at `0%` maker fee.
//! - `REQ-SIM-003`: Deterministic `FixedDecimal` (`u128`) virtual accounting across `x86_64` and `riscv64`.
//! - `REQ-EVAL-001`: `StrictCross` fill rule (`A_t < p_buy`, `B_t > p_sell`, zero touch fills, next-tick activation).

use crate::config::ACTIVE_ORDERS_PER_SIDE;
use crate::core::EngineError;
use crate::domain::{
    ActiveSlotMask, BalanceSnapshot, BarSide, BaseQty, BookTick, ConfirmedFill, DesiredBook,
    PairRules, Price, QuoteAmount, SlotIdx, TsMs,
};

/// Resting passive order held on the simulated exchange book (`REQ-EVAL-001`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RestingSimOrder {
    /// Virtual grid slot index $k$.
    pub slot: SlotIdx,
    /// Passive order side (`Buy` or `Sell`).
    pub side: BarSide,
    /// Resting quantized maker limit price $p_{\text{order}}$.
    pub price: Price,
    /// Resting base asset size.
    pub base_size: BaseQty,
    /// Tick timestamp when placed or last price/size-modified (eligible starting next tick) (`REQ-EVAL-001`).
    pub placed_ts: TsMs,
}

/// Deterministic virtual exchange enforcing `StrictCross` matching and asymmetric `quote_settle_step` settlement
/// (`REQ-SIM-003`, `REQ-EVAL-001`, `REQ-VEN-004`).
#[derive(Debug, Clone)]
pub struct SimExchange {
    rules: PairRules,
    balances: BalanceSnapshot,
    resting_buys: [Option<RestingSimOrder>; ACTIVE_ORDERS_PER_SIDE],
    resting_sells: [Option<RestingSimOrder>; ACTIVE_ORDERS_PER_SIDE],
}

impl SimExchange {
    /// Initializes virtual exchange ledger with unencumbered starting quote and base balances (`REQ-SIM-003`).
    pub const fn new(initial_quote: QuoteAmount, initial_base: BaseQty, rules: PairRules) -> Self {
        Self {
            rules,
            balances: BalanceSnapshot {
                free_quote: initial_quote,
                reserved_quote: QuoteAmount::ZERO,
                free_base: initial_base,
                reserved_base: BaseQty::ZERO,
            },
            resting_buys: [None; ACTIVE_ORDERS_PER_SIDE],
            resting_sells: [None; ACTIVE_ORDERS_PER_SIDE],
        }
    }

    /// Evaluates `StrictCross` fills ($A_t < p_{\text{buy}}$, $B_t > p_{\text{sell}}$) in price-priority order
    /// and settles virtual quote/base balances (`REQ-EVAL-001`, `REQ-VEN-004`, `REQ-SIM-003`).
    pub fn step_strict_cross(
        &mut self,
        tick: &BookTick,
    ) -> Result<Vec<ConfirmedFill>, EngineError> {
        let mut fills = Vec::new();
        let best_ask = tick.best_ask();
        let best_bid = tick.best_bid();

        // Buy side: price priority highest p_order first (`REQ-EVAL-001`).
        let mut buy_indices = [0usize, 1usize];
        if let (Some(b0), Some(b1)) = (self.resting_buys[0], self.resting_buys[1])
            && b1.price > b0.price
        {
            buy_indices.swap(0, 1);
        }
        for &idx in &buy_indices {
            if let Some(order) = self.resting_buys[idx]
                && best_ask < order.price
            {
                let debit = QuoteAmount::settle_buy_ceil(
                    order.price,
                    order.base_size,
                    self.rules.quote_settle_step,
                )?;
                self.balances.reserved_quote = self.balances.reserved_quote.checked_sub(debit)?;
                self.balances.free_base = self.balances.free_base.checked_add(order.base_size)?;
                self.resting_buys[idx] = None;
                fills.push(ConfirmedFill {
                    slot: order.slot,
                    side: BarSide::Buy,
                    price: order.price,
                    base_size: order.base_size,
                    ts: tick.ts(),
                });
            }
        }

        // Sell side: price priority lowest p_order first (`REQ-EVAL-001`).
        let mut sell_indices = [0usize, 1usize];
        if let (Some(s0), Some(s1)) = (self.resting_sells[0], self.resting_sells[1])
            && s1.price < s0.price
        {
            sell_indices.swap(0, 1);
        }
        for &idx in &sell_indices {
            if let Some(order) = self.resting_sells[idx]
                && best_bid > order.price
            {
                let credit = QuoteAmount::settle_sell_floor(
                    order.price,
                    order.base_size,
                    self.rules.quote_settle_step,
                )?;
                self.balances.reserved_base =
                    self.balances.reserved_base.checked_sub(order.base_size)?;
                self.balances.free_quote = self.balances.free_quote.checked_add(credit)?;
                self.resting_sells[idx] = None;
                fills.push(ConfirmedFill {
                    slot: order.slot,
                    side: BarSide::Sell,
                    price: order.price,
                    base_size: order.base_size,
                    ts: tick.ts(),
                });
            }
        }

        Ok(fills)
    }

    /// Reconciles resting virtual orders against `desired`, reserving free quote (`CEIL`) and free base
    /// for tick $t + 1$ matching (`REQ-SIM-003`, `REQ-EVAL-001`, `REQ-VEN-004`).
    pub fn apply_desired_book(
        &mut self,
        ts: TsMs,
        desired: &DesiredBook,
    ) -> Result<(), EngineError> {
        let prev_buys = self.resting_buys;
        let prev_sells = self.resting_sells;

        // Release all currently reserved quote/base back to free before re-reserving `desired`.
        for entry in self.resting_buys.iter_mut() {
            if let Some(order) = entry.take() {
                let reserved = QuoteAmount::settle_buy_ceil(
                    order.price,
                    order.base_size,
                    self.rules.quote_settle_step,
                )?;
                self.balances.reserved_quote =
                    self.balances.reserved_quote.checked_sub(reserved)?;
                self.balances.free_quote = self.balances.free_quote.checked_add(reserved)?;
            }
        }
        for entry in self.resting_sells.iter_mut() {
            if let Some(order) = entry.take() {
                self.balances.reserved_base =
                    self.balances.reserved_base.checked_sub(order.base_size)?;
                self.balances.free_base = self.balances.free_base.checked_add(order.base_size)?;
            }
        }

        // Apply up to 2 desired Buy intents, preserving placed_ts if idempotent match.
        for (i, maybe_intent) in desired.buys.iter().enumerate() {
            if let Some(intent) = maybe_intent {
                let debit = QuoteAmount::settle_buy_ceil(
                    intent.price,
                    intent.base_size,
                    self.rules.quote_settle_step,
                )?;
                self.balances.free_quote = self.balances.free_quote.checked_sub(debit)?;
                self.balances.reserved_quote = self.balances.reserved_quote.checked_add(debit)?;

                let placed_ts = prev_buys
                    .iter()
                    .flatten()
                    .find(|old| {
                        old.slot == intent.slot
                            && old.side == intent.side
                            && old.price == intent.price
                            && old.base_size == intent.base_size
                    })
                    .map_or(ts, |old| old.placed_ts);

                self.resting_buys[i] = Some(RestingSimOrder {
                    slot: intent.slot,
                    side: BarSide::Buy,
                    price: intent.price,
                    base_size: intent.base_size,
                    placed_ts,
                });
            }
        }

        // Apply up to 2 desired Sell intents, preserving placed_ts if idempotent match.
        for (i, maybe_intent) in desired.sells.iter().enumerate() {
            if let Some(intent) = maybe_intent {
                self.balances.free_base = self.balances.free_base.checked_sub(intent.base_size)?;
                self.balances.reserved_base =
                    self.balances.reserved_base.checked_add(intent.base_size)?;

                let placed_ts = prev_sells
                    .iter()
                    .flatten()
                    .find(|old| {
                        old.slot == intent.slot
                            && old.side == intent.side
                            && old.price == intent.price
                            && old.base_size == intent.base_size
                    })
                    .map_or(ts, |old| old.placed_ts);

                self.resting_sells[i] = Some(RestingSimOrder {
                    slot: intent.slot,
                    side: BarSide::Sell,
                    price: intent.price,
                    base_size: intent.base_size,
                    placed_ts,
                });
            }
        }

        Ok(())
    }

    /// Returns the bitmap of currently resting virtual slots excluded from skip shifts (`REQ-STR-010`).
    pub fn active_slot_mask(&self) -> ActiveSlotMask {
        let mut mask = ActiveSlotMask::empty();
        for order in self.resting_buys.iter().flatten() {
            mask.set(order.slot, true);
        }
        for order in self.resting_sells.iter().flatten() {
            mask.set(order.slot, true);
        }
        mask
    }

    /// Current virtual quote and base balances (`free` + `reserved`) (`REQ-SIM-003`).
    pub const fn balances(&self) -> &BalanceSnapshot {
        &self.balances
    }

    /// Active pair rules on the simulated venue.
    pub const fn rules(&self) -> &PairRules {
        &self.rules
    }

    /// Resting buy orders (`<= 2`).
    pub const fn resting_buys(&self) -> &[Option<RestingSimOrder>; ACTIVE_ORDERS_PER_SIDE] {
        &self.resting_buys
    }

    /// Resting sell orders (`<= 2`).
    pub const fn resting_sells(&self) -> &[Option<RestingSimOrder>; ACTIVE_ORDERS_PER_SIDE] {
        &self.resting_sells
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::{BarNum, QuoteIntent, TradingPair};

    #[test]
    fn strict_cross_ignores_touch_fills_and_executes_strict_cross_in_price_priority() {
        let pair = TradingPair::try_new("SOL", "USD").unwrap();
        let rules = PairRules::try_new(
            pair,
            Price::parse_wire("0.01").unwrap(),
            QuoteAmount::parse_wire("0.01").unwrap(),
            BaseQty::parse_wire("0.01").unwrap(),
            BaseQty::parse_wire("0.01").unwrap(),
            QuoteAmount::parse_wire("1").unwrap(),
        )
        .unwrap();

        let mut ex = SimExchange::new(
            QuoteAmount::parse_wire("1000").unwrap(),
            BaseQty::parse_wire("10").unwrap(),
            rules,
        );

        let desired = DesiredBook {
            buys: [
                Some(QuoteIntent {
                    slot: SlotIdx::from_usize(98).unwrap(),
                    bar_num: BarNum::new(2).unwrap(),
                    side: BarSide::Buy,
                    price: Price::parse_wire("99.00").unwrap(),
                    base_size: BaseQty::parse_wire("1").unwrap(),
                }),
                Some(QuoteIntent {
                    slot: SlotIdx::from_usize(99).unwrap(),
                    bar_num: BarNum::new(1).unwrap(),
                    side: BarSide::Buy,
                    price: Price::parse_wire("99.50").unwrap(),
                    base_size: BaseQty::parse_wire("1").unwrap(),
                }),
            ],
            sells: [
                Some(QuoteIntent {
                    slot: SlotIdx::from_usize(101).unwrap(),
                    bar_num: BarNum::new(2).unwrap(),
                    side: BarSide::Sell,
                    price: Price::parse_wire("101.00").unwrap(),
                    base_size: BaseQty::parse_wire("1").unwrap(),
                }),
                Some(QuoteIntent {
                    slot: SlotIdx::from_usize(100).unwrap(),
                    bar_num: BarNum::new(1).unwrap(),
                    side: BarSide::Sell,
                    price: Price::parse_wire("100.50").unwrap(),
                    base_size: BaseQty::parse_wire("1").unwrap(),
                }),
            ],
        };
        ex.apply_desired_book(TsMs::from_millis(1_000), &desired)
            .unwrap();

        // Exact touch: A_t == 99.50 -> MUST NOT fill (`REQ-EVAL-001`)
        let touch_buy = BookTick::try_new(
            TsMs::from_millis(2_000),
            Price::parse_wire("99.40").unwrap(),
            Price::parse_wire("99.50").unwrap(),
        )
        .unwrap();
        assert!(ex.step_strict_cross(&touch_buy).unwrap().is_empty());

        // Exact touch on sell: B_t == 100.50 -> MUST NOT fill
        let touch_sell = BookTick::try_new(
            TsMs::from_millis(3_000),
            Price::parse_wire("100.50").unwrap(),
            Price::parse_wire("100.60").unwrap(),
        )
        .unwrap();
        assert!(ex.step_strict_cross(&touch_sell).unwrap().is_empty());

        // Jump downward crossing BOTH buys (A_t = 98.90 < 99.00 < 99.50): fills highest price 99.50 first!
        let cross_buys = BookTick::try_new(
            TsMs::from_millis(4_000),
            Price::parse_wire("98.80").unwrap(),
            Price::parse_wire("98.90").unwrap(),
        )
        .unwrap();
        let buy_fills = ex.step_strict_cross(&cross_buys).unwrap();
        assert_eq!(buy_fills.len(), 2);
        assert_eq!(buy_fills[0].price, Price::parse_wire("99.50").unwrap());
        assert_eq!(buy_fills[1].price, Price::parse_wire("99.00").unwrap());

        // Jump upward crossing BOTH sells (B_t = 101.10 > 101.00 > 100.50): fills lowest price 100.50 first!
        let cross_sells = BookTick::try_new(
            TsMs::from_millis(5_000),
            Price::parse_wire("101.10").unwrap(),
            Price::parse_wire("101.20").unwrap(),
        )
        .unwrap();
        let sell_fills = ex.step_strict_cross(&cross_sells).unwrap();
        assert_eq!(sell_fills.len(), 2);
        assert_eq!(sell_fills[0].price, Price::parse_wire("100.50").unwrap());
        assert_eq!(sell_fills[1].price, Price::parse_wire("101.00").unwrap());
    }
}
