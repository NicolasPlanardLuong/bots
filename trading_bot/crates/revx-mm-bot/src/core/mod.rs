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
    GridRawPrices, GridSlots, SideInventoryContext, SkipShiftOutcome,
    compute_base_inventory_fraction, compute_grid_raw_prices, compute_skip_shift,
    compute_skip_shift_with_context, deadband_half_gap_ln, deadband_half_gap_ln_with_step,
    effective_grid_step_ln, inventory_skew_ln, raw_slot_price, raw_slot_price_with_step,
    select_desired_book,
};
pub use startup::{StartupInputs, StartupOptimizer, StartupPlan};
