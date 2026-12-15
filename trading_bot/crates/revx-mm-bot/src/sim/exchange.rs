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
        let _ = (self, tick);
        todo!("Phase 3: REQ-EVAL-001, REQ-VEN-004, REQ-SIM-003")
    }

    /// Reconciles resting virtual orders against `desired`, reserving free quote (`CEIL`) and free base
    /// for tick $t + 1$ matching (`REQ-SIM-003`, `REQ-EVAL-001`, `REQ-VEN-004`).
    pub fn apply_desired_book(
        &mut self,
        ts: TsMs,
        desired: &DesiredBook,
    ) -> Result<(), EngineError> {
        let _ = (self, ts, desired);
        todo!("Phase 3: REQ-SIM-003, REQ-EVAL-001, REQ-VEN-004")
    }

    /// Returns the bitmap of currently resting virtual slots excluded from skip shifts (`REQ-STR-010`).
    pub fn active_slot_mask(&self) -> ActiveSlotMask {
        let _ = self;
        todo!("Phase 3: REQ-STR-010, REQ-SIM-003")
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
