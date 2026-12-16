//! `revx-mm-bot` v2 — Pair-Agnostic Dual Sans-I/O Revolut X Market-Making Bot (`v2-reboot`).
//!
//! Architecture & Traceability (`SPEC.md` & `ARCHITECTURE.md`):
//! - `domain`: Pure `std` `TradingPair`, fixed-point money (`Price`, `BaseQty`, `QuoteAmount`, `PairRules`),
//!   and grid invariants (`TsMs`, `BarSide`, `BarNum`, `SlotIdx`, `GridSlot`, `QuoteIntent`, `DesiredBook`,
//!   `VenueCommand`, `VenueEvent`).
//! - `config`: Compile-time locked v2 strategy constants (`REQ-CFG-001..006`), pure-`std` `.env` parser,
//!   `TradingPair` resolution, and `ConfigError`.
//! - `core`: Pure Sans-I/O 60s deadband, 24h EMA anchor, $L_2$ startup optimizer, `GridSlots`, and `StrategyEngine`
//!   (`REQ-STR-001..010`, `REQ-SIM-001`).
//! - `reconciler`: Pure Sans-I/O `ShadowOrderState`, `ShadowBook`, `DiffPlan`, `FamilyPacer`, and `OrderReconciler`
//!   (`REQ-VEN-005..007`, `REQ-EXEC-001..005`).
//! - `sim`: Offline `market_data_v1` `StrictCross` replay simulator and 50/50 static benchmark (`REQ-SIM-001..003`, `REQ-EVAL-001..003`).
//! - `live`: `VenuePort`, `RevxVenueAdapter`, and non-blocking `LiveRunner` (`REQ-VEN-001..007`, `REQ-EXEC-001..005`).

#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]

pub mod config;
pub mod core;
pub mod domain;
pub mod live;
pub mod reconciler;
pub mod sim;

pub use config::ConfigError;
pub use core::{EngineError, GridSlots, StrategyEngine};
pub use domain::{
    BarNum, BarSide, BaseQty, DesiredBook, GridSlot, PairRules, Price, QuoteAmount, SlotIdx,
    TradingPair, TsMs, VenueCommand, VenueEvent,
};
pub use live::VenuePort;
pub use reconciler::{OrderReconciler, ShadowOrderState};
