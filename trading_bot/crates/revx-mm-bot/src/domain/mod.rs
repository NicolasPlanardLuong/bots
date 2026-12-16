//! Pure `std` domain primitives, pair-agnostic fixed-point money types, and compile-time grid invariants.
//!
//! Traceability: `REQ-CFG-001`, `REQ-CFG-002`, `REQ-CFG-005`, `REQ-VEN-001`, `REQ-VEN-002`,
//! `REQ-VEN-003`, `REQ-VEN-004`, `REQ-VEN-006`, `REQ-VEN-007`, `REQ-STR-001`, `REQ-STR-004`,
//! `REQ-STR-008`, `REQ-STR-009`, `REQ-STR-010`, `REQ-EXEC-001`.

pub mod money;
pub mod types;

pub use money::{
    BalanceSnapshot, BaseQty, FixedDecimal, MoneyError, PairRules, Price, QuoteAmount, RoundMode,
    TradingPair,
};
pub use types::{
    ACTIVE_ORDERS_PER_SIDE, ActiveSlotMask, BarNum, BarSide, BookTick, ClientCid, ConfirmedFill,
    DesiredBook, DomainTypeError, EndpointFamily, GridSlot, MutationOp, NB_BARS,
    ObservedOrderSnapshot, QuoteIntent, SlotIdx, TRIANGULAR_DENOM, TsMs, VenueCommand, VenueEvent,
    VenueOrderId,
};
