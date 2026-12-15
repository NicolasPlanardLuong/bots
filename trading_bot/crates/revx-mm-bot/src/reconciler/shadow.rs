//! Local shadow-order lifecycle state machine, `PUT` ID remapping, `422` fallback, and `600 ms` grace.
//!
//! Traceability:
//! - `REQ-VEN-005`: Account open-order count tracking (`MAX_TOTAL_ACTIVE_ORDERS = 296`).
//! - `REQ-VEN-007`: `PUT` new `venue_order_id` minting, `HTTP 422` partial-fill reject, `~600 ms` visibility lag.
//! - `REQ-EXEC-003`: Atomic new-ID overwrite on `ReplaceAccepted` and `CancelingForRepost` on `HTTP 422`.
//! - `REQ-EXEC-004`: `600 ms` `PendingVisibility` grace window absorbing transient `404` / missing list entries.
//! - `REQ-EXEC-005`: `PendingReconcile` state preventing duplicate orders after ambiguous mutations.

use crate::config::VISIBILITY_GRACE_MS;
use crate::domain::{
    ActiveSlotMask, BalanceSnapshot, BarSide, BaseQty, ClientCid, ConfirmedFill, NB_BARS, Price,
    SlotIdx, TsMs, VenueCommand, VenueEvent, VenueOrderId,
};

/// Explicit per-slot live venue order lifecycle state (`REQ-VEN-007`, `REQ-EXEC-003..005`).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum ShadowOrderState {
    /// No active, pending, or ambiguous venue order on this virtual grid slot.
    #[default]
    Idle,
    /// Newly placed or `PUT`-replaced order within its `600 ms` indexing grace window (`REQ-EXEC-004`).
    PendingVisibility {
        venue_order_id: VenueOrderId,
        client_order_id: ClientCid,
        mutated_at: TsMs,
    },
    /// Confirmed resting passive maker order on the venue book (`REQ-EXEC-001`).
    RestingActive {
        venue_order_id: VenueOrderId,
        client_order_id: ClientCid,
        last_seen_at: TsMs,
    },
    /// `DELETE` in flight because slot left the desired top-2 passive set (`REQ-EXEC-001`).
    Canceling {
        venue_order_id: VenueOrderId,
        client_order_id: ClientCid,
        requested_at: TsMs,
    },
    /// `DELETE` in flight after `PUT` returned `HTTP 422` (partial fill or book cross) (`REQ-EXEC-003`).
    CancelingForRepost {
        venue_order_id: VenueOrderId,
        client_order_id: ClientCid,
        requested_at: TsMs,
    },
    /// Ambiguous mutation outcome (`502..=504`, timeout, decode error); awaiting `ClientCid` lookup (`REQ-EXEC-005`).
    PendingReconcile {
        client_order_id: ClientCid,
        last_known_venue_order_id: Option<VenueOrderId>,
        since: TsMs,
    },
}

impl ShadowOrderState {
    /// Returns `true` iff this slot is non-idle and must be excluded from skipped-order shift (`REQ-STR-010`).
    pub const fn is_occupied(&self) -> bool {
        !matches!(self, Self::Idle)
    }
}

/// Shadow record for a slot's resting or in-flight venue order (`REQ-EXEC-001..005`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShadowOrder {
    /// Virtual grid slot index $k \in \{0..200\}$.
    pub slot: SlotIdx,
    /// Submitted order side.
    pub side: BarSide,
    /// Submitted quantized limit price.
    pub price: Price,
    /// Submitted base asset order size.
    pub base_size: BaseQty,
    /// Cumulative filled base quantity observed so far.
    pub filled_base: BaseQty,
    /// Current lifecycle state.
    pub state: ShadowOrderState,
}

/// Side effects produced when `ShadowBook` processes a `VenueEvent` (`REQ-EXEC-003..005`).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ShadowEventEffect {
    /// Confirmed full fills ready for `StrategyEngine` ingestion (`REQ-STR-009`).
    pub confirmed_fills: Vec<ConfirmedFill>,
    /// Immediate follow-up reconciliation/cancel commands (e.g., `CancelOrder` after `422`) (`REQ-EXEC-003`).
    pub follow_up_commands: Vec<VenueCommand>,
}

/// Fixed 200-slot shadow venue book tracking all active and in-flight orders (`REQ-VEN-005`, `REQ-EXEC-001..005`).
#[derive(Debug, Clone)]
pub struct ShadowBook {
    slots: [Option<ShadowOrder>; NB_BARS],
}

impl ShadowBook {
    /// Post-mutation indexing visibility grace duration in milliseconds (`600 ms`) (`REQ-EXEC-004`).
    pub const GRACE_MS: u64 = VISIBILITY_GRACE_MS;

    /// Initializes an empty `ShadowBook` with all 200 slots idle.
    pub const fn new() -> Self {
        Self {
            slots: [const { None }; NB_BARS],
        }
    }

    /// Returns `true` iff `now` lies strictly within `600 ms` of `mutated_at` (`REQ-EXEC-004`).
    pub const fn is_within_visibility_grace(now: TsMs, mutated_at: TsMs) -> bool {
        let delta = now.signed_delta_ms(mutated_at);
        delta < (Self::GRACE_MS as i128)
    }

    /// Borrows the shadow order tracked at `slot`, if non-idle.
    pub const fn get(&self, slot: SlotIdx) -> Option<&ShadowOrder> {
        self.slots[slot.as_usize()].as_ref()
    }

    /// Counts non-idle tracked strategy orders (`<= 4` invariant check) (`REQ-CFG-001`, `REQ-VEN-005`).
    pub fn occupied_count(&self) -> usize {
        self.slots.iter().filter(|entry| entry.is_some()).count()
    }

    /// Builds the `ActiveSlotMask` passed to `StrategyEngine` to exclude live orders from skip shifts (`REQ-STR-010`).
    pub fn active_slot_mask(&self) -> ActiveSlotMask {
        let _ = self;
        todo!("Phase 4: REQ-STR-010, REQ-EXEC-001")
    }

    /// Aggregates quote and base amounts reserved across currently open bot orders (`REQ-STR-008`).
    pub fn reserved_bot_balances(&self) -> BalanceSnapshot {
        let _ = self;
        todo!("Phase 4: REQ-STR-008, REQ-VEN-004")
    }

    /// Applies an inbound `VenueEvent` to the shadow state machine (`REQ-VEN-007`, `REQ-EXEC-003..005`).
    pub fn apply_event(&mut self, event: &VenueEvent) -> ShadowEventEffect {
        let _ = (self, event);
        todo!("Phase 4: REQ-VEN-007, REQ-EXEC-003, REQ-EXEC-004, REQ-EXEC-005")
    }
}

impl Default for ShadowBook {
    fn default() -> Self {
        Self::new()
    }
}
