//! Thin async Revolut X venue adapter (`VenuePort`) and non-blocking live event-loop runner.
//!
//! Traceability: `REQ-VEN-001`, `REQ-VEN-002`, `REQ-VEN-005..007`, `REQ-SIM-001`, `REQ-EXEC-001..005`.

pub mod adapter;
pub mod runner;

pub use adapter::{LiveAdapterError, RevxVenueAdapter, VenuePort};
pub use runner::{LiveRunError, LiveRunner, RandomV4CidSource};
