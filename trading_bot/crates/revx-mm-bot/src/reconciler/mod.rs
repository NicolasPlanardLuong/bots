//! Pure Sans-I/O venue order reconciler, shadow order book, diff planner, and rate-limit pacer.
//!
//! Traceability: `REQ-VEN-001`, `REQ-VEN-005`, `REQ-VEN-006`, `REQ-VEN-007`, `REQ-EXEC-001..005`.

pub mod diff;
pub mod pacing;
pub mod shadow;

pub use diff::{CidSource, DiffPlan, compute_reconcile_diff};
pub use pacing::FamilyPacer;
pub use shadow::{ShadowBook, ShadowEventEffect, ShadowOrder, ShadowOrderState};

use crate::domain::{
    ActiveSlotMask, BalanceSnapshot, ConfirmedFill, DesiredBook, TsMs, VenueCommand, VenueEvent,
};

/// Top-level pure Sans-I/O live order reconciler combining `ShadowBook`, `DiffPlan`, and `FamilyPacer`
/// (`REQ-VEN-005..007`, `REQ-EXEC-001..005`).
#[derive(Debug, Clone)]
pub struct OrderReconciler {
    shadow: ShadowBook,
    pacer: FamilyPacer,
    account_active_orders: usize,
    fatal_halt_reason: Option<String>,
}

impl OrderReconciler {
    /// Creates an idle `OrderReconciler` (`REQ-EXEC-001..005`).
    pub fn new() -> Self {
        Self {
            shadow: ShadowBook::new(),
            pacer: FamilyPacer::new(),
            account_active_orders: 0,
            fatal_halt_reason: None,
        }
    }

    /// Processes an inbound `VenueEvent`, updating shadow order lifecycles, `FamilyPacer` backoffs,
    /// fatal halt flags, and returning any newly confirmed full fills (`REQ-EXEC-002..005`).
    pub fn on_venue_event(&mut self, event: VenueEvent) -> Vec<ConfirmedFill> {
        let _ = (self, event);
        todo!("Phase 4: REQ-VEN-006..007, REQ-EXEC-002..005")
    }

    /// Plans the next paced batch of outbound `VenueCommand`s to converge `ShadowBook` onto `desired`
    /// (`REQ-VEN-001`, `REQ-VEN-005..006`, `REQ-EXEC-001..005`).
    pub fn plan_commands(
        &mut self,
        now: TsMs,
        desired: &DesiredBook,
        cid_source: &mut dyn CidSource,
    ) -> Vec<VenueCommand> {
        let _ = (self, now, desired, cid_source);
        todo!("Phase 4: REQ-VEN-001, REQ-VEN-005..006, REQ-EXEC-001..005")
    }

    /// Returns the active/in-flight slot bitmap excluded from skipped-order shifts (`REQ-STR-010`).
    pub fn active_slot_mask(&self) -> ActiveSlotMask {
        self.shadow.active_slot_mask()
    }

    /// Computes quote and base balances currently reserved in tracked bot orders (`REQ-STR-008`).
    pub fn reserved_bot_balances(&self) -> BalanceSnapshot {
        self.shadow.reserved_bot_balances()
    }

    /// Returns `Some(reason)` when a `FatalError` has latched the emergency kill-switch (`REQ-EXEC-005`).
    pub fn fatal_halt_reason(&self) -> Option<&str> {
        self.fatal_halt_reason.as_deref()
    }

    /// Read-only view of the tracked `ShadowBook`.
    pub const fn shadow(&self) -> &ShadowBook {
        &self.shadow
    }

    /// Read-only view of the per-family `FamilyPacer`.
    pub const fn pacer(&self) -> &FamilyPacer {
        &self.pacer
    }

    /// Most recently observed total account open-order count (`REQ-VEN-005`).
    pub const fn account_active_orders(&self) -> usize {
        self.account_active_orders
    }
}

impl Default for OrderReconciler {
    fn default() -> Self {
        Self::new()
    }
}
