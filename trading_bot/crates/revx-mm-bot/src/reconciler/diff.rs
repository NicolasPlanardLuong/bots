//! Non-blocking order diff planner reconciling `DesiredBook` against `ShadowBook`.
//!
//! Traceability:
//! - `REQ-CFG-001`, `REQ-VEN-005`: Hard ceiling `<= 2` per side (`<= 4` total) and `< 296` account open orders.
//! - `REQ-VEN-001`, `REQ-EXEC-001`: Cancel-first ordering, idempotent keep, `PUT` replace, `POST` place, fresh UUID v4 `ClientCid`.
//! - `REQ-EXEC-003`, `REQ-EXEC-005`: Suppresses duplicate mutations on `CancelingForRepost` and `PendingReconcile` slots.

use crate::config::{MAX_STRATEGY_ACTIVE_ORDERS, MAX_TOTAL_ACTIVE_ORDERS};
use crate::domain::{ClientCid, DesiredBook, TsMs, VenueCommand};
use crate::reconciler::shadow::ShadowBook;

/// Pure source of fresh RFC 4122 UUID v4 `ClientCid` identifiers (`REQ-EXEC-001`).
pub trait CidSource {
    /// Generates a fresh, never-reused UUID v4 `ClientCid` for a `POST` or `PUT` command (`REQ-EXEC-001`).
    fn next_cid(&mut self) -> ClientCid;
}

/// Ordered non-blocking reconciliation command plan for a single tick (`REQ-EXEC-001`).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct DiffPlan {
    /// Outbound commands ordered `CancelOrder` -> `ReplaceLimit` -> `PlaceLimit` (`REQ-EXEC-001`).
    pub commands: Vec<VenueCommand>,
}

impl DiffPlan {
    /// Strategy active-order cap (`4`) (`REQ-CFG-001`).
    pub const STRATEGY_CAP: usize = MAX_STRATEGY_ACTIVE_ORDERS;

    /// Account-wide open-order safety cap (`296`) (`REQ-VEN-005`).
    pub const ACCOUNT_CAP: usize = MAX_TOTAL_ACTIVE_ORDERS;
}

/// Computes the pure non-blocking `DiffPlan` reconciling `desired` against `shadow` (`REQ-VEN-001`, `REQ-VEN-005`, `REQ-EXEC-001`).
pub fn compute_reconcile_diff(
    now: TsMs,
    desired: &DesiredBook,
    shadow: &ShadowBook,
    account_active_orders: usize,
    cid_source: &mut dyn CidSource,
) -> DiffPlan {
    let _ = (now, desired, shadow, account_active_orders, cid_source);
    todo!("Phase 4: REQ-VEN-001, REQ-VEN-005, REQ-EXEC-001")
}
