//! Pure Sans-I/O strategy indicators, startup $L_2$ optimizer, and 200-bar virtual grid engine.
//!
//! Traceability: `REQ-CFG-001..005`, `REQ-VEN-004`, `REQ-STR-001..010`, `REQ-SIM-001`.

pub mod anchor;
pub mod deadband;
pub mod engine;
pub mod grid;
pub mod startup;

pub use anchor::EmaAnchor;
pub use deadband::DeadbandWindow;
pub use engine::{EngineError, StrategyEngine, TickStepInput, TickStepOutput};
pub use grid::{
    GridSlots, SkipShiftOutcome, compute_skip_shift, deadband_half_gap_ln, raw_slot_price,
    select_desired_book,
};
pub use startup::{StartupInputs, StartupOptimizer, StartupPlan};
