//! Local shadow-order lifecycle state machine, `PUT` ID remapping, `422` fallback, `404` fill-verify,
//! `429`/`Transient` recovery, strict `OrderFound` ID match, and `1500 ms` / `2000 ms` grace windows.
//!
//! Traceability:
//! - `REQ-VEN-005`: Account open-order count tracking (`MAX_TOTAL_ACTIVE_ORDERS = 296`).
//! - `REQ-VEN-007`: `PUT` new `venue_order_id` minting, `HTTP 422` partial-fill reject, `1_500 ms` visibility lag.
//! - `REQ-EXEC-001`: `OrderFound` strict `(venue_order_id | client_order_id)` identity match and `404` cancel verify.
//! - `REQ-EXEC-002`: Deterministic `OrdersMutate` recovery on `HTTP 429` / `Transient` (`NeedsCancelForRepost`).
//! - `REQ-EXEC-003`: Atomic new-ID overwrite on `ReplaceAccepted` and `CancelingForRepost` on `HTTP 422`.
//! - `REQ-EXEC-004`: `1_500 ms` `PendingVisibility` & `2_000 ms` `PendingReconcile` grace windows.
//! - `REQ-EXEC-005`: `PendingReconcile` state preventing duplicate orders after ambiguous mutations.

use std::collections::VecDeque;

use crate::config::{PENDING_RECONCILE_GRACE_MS, VISIBILITY_GRACE_MS};
use crate::domain::{
    ActiveSlotMask, BalanceSnapshot, BarSide, BaseQty, ClientCid, ConfirmedFill, MutationOp,
    NB_BARS, ObservedOrderSnapshot, Price, QuoteAmount, SlotIdx, TsMs, VenueCommand, VenueEvent,
    VenueOrderId,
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
    /// `DELETE` after `HTTP 422` encountered `429`/`Transient`; blocks side re-`POST` and retries cancel (`AUD-005`).
    NeedsCancelForRepost {
        venue_order_id: VenueOrderId,
        client_order_id: ClientCid,
        failed_at: TsMs,
    },
    /// Ambiguous mutation outcome (`502..=504`, timeout, decode error); awaiting `ClientCid` lookup (`REQ-EXEC-005`).
    PendingReconcile {
        client_order_id: ClientCid,
        last_known_venue_order_id: Option<VenueOrderId>,
        since: TsMs,
        absent_from_active_after_grace: bool,
        absent_from_historical_after_grace: bool,
    },
}

impl ShadowOrderState {
    /// Returns `true` iff this slot is non-idle (`PendingVisibility`, `RestingActive`, `Canceling`,
    /// `CancelingForRepost`, `PendingReconcile`) and occupies the slot (`REQ-EXEC-001`, `REQ-EXEC-004`).
    pub const fn is_occupying_slot(&self) -> bool {
        !matches!(self, Self::Idle)
    }

    /// Returns `true` iff this slot is non-idle and must be excluded from skipped-order shift (`REQ-STR-010`).
    pub const fn is_occupied(&self) -> bool {
        self.is_occupying_slot()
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
    /// Logical timestamp when this order was placed or last successfully `PUT`-replaced (`AUD-004`).
    pub mutated_at: TsMs,
    /// Pending `ReplaceLimit` parameters `(new_price, new_base_size, old_client_order_id)` awaiting `PUT` receipt (`AUD-005`).
    pub pending_replace: Option<(Price, BaseQty, ClientCid)>,
    /// Current lifecycle state.
    pub state: ShadowOrderState,
}

/// Terminal partial fill canceled prior to completion (`0 < filled < original`) (`AUD-014`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartialFillCancelled {
    /// Virtual grid slot index.
    pub slot: SlotIdx,
    /// Venue order ID of the closed partially-filled order.
    pub venue_order_id: VenueOrderId,
    /// Order side.
    pub side: BarSide,
    /// Limit price.
    pub price: Price,
    /// Original submitted base quantity.
    pub original_base_size: BaseQty,
    /// Executed base quantity prior to cancellation.
    pub filled_base_size: BaseQty,
    /// Event timestamp.
    pub ts: TsMs,
}

/// Side effects produced when `ShadowBook` processes a `VenueEvent` (`REQ-EXEC-003..005`).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ShadowEventEffect {
    /// Confirmed full fills ready for `StrategyEngine` ingestion (`REQ-STR-009`).
    pub confirmed_fills: Vec<ConfirmedFill>,
    /// Closed orders with partial execution (`0 < filled < original`) requiring balance resync (`AUD-014`).
    pub partial_fill_cancels: Vec<PartialFillCancelled>,
    /// Immediate follow-up reconciliation/cancel commands (e.g., `CancelOrder` after `422`) (`REQ-EXEC-003`).
    pub follow_up_commands: Vec<VenueCommand>,
}

/// Fixed 200-slot shadow venue book tracking all active and in-flight orders (`REQ-VEN-005`, `REQ-EXEC-001..005`).
#[derive(Debug, Clone)]
pub struct ShadowBook {
    slots: [Option<ShadowOrder>; NB_BARS],
    seen_terminal_order_ids: VecDeque<VenueOrderId>,
}

impl ShadowBook {
    /// Post-mutation indexing visibility grace duration in milliseconds (`1_500 ms`) (`REQ-EXEC-004`).
    pub const GRACE_MS: u64 = VISIBILITY_GRACE_MS;

    /// Post-entry `PendingReconcile` grace duration in milliseconds (`2_000 ms`) (`REQ-EXEC-004`, `AUD-007`).
    pub const RECONCILE_GRACE_MS: u64 = PENDING_RECONCILE_GRACE_MS;

    /// Capacity of bounded terminal-ID deduplication buffer (`AUD-003`).
    pub const MAX_SEEN_TERMINAL_IDS: usize = 256;

    /// Initializes an empty `ShadowBook` with all 200 slots idle.
    pub const fn new() -> Self {
        Self {
            slots: [const { None }; NB_BARS],
            seen_terminal_order_ids: VecDeque::new(),
        }
    }

    /// Returns `true` iff `now` lies strictly within `VISIBILITY_GRACE_MS` (`1_500 ms`) of `mutated_at` (`REQ-EXEC-004`).
    pub const fn is_within_visibility_grace(now: TsMs, mutated_at: TsMs) -> bool {
        let delta = now.signed_delta_ms(mutated_at);
        delta < (Self::GRACE_MS as i128)
    }

    /// Returns `true` iff `now` lies strictly within `PENDING_RECONCILE_GRACE_MS` (`2_000 ms`) of `reconcile_since` (`AUD-007`).
    pub const fn is_within_reconcile_grace(now: TsMs, reconcile_since: TsMs) -> bool {
        let delta = now.signed_delta_ms(reconcile_since);
        delta < (Self::RECONCILE_GRACE_MS as i128)
    }

    fn mark_terminal_seen(&mut self, vid: &VenueOrderId) -> bool {
        if self.seen_terminal_order_ids.iter().any(|seen| seen == vid) {
            return false;
        }
        if self.seen_terminal_order_ids.len() >= Self::MAX_SEEN_TERMINAL_IDS {
            let _ = self.seen_terminal_order_ids.pop_front();
        }
        self.seen_terminal_order_ids.push_back(vid.clone());
        true
    }

    /// Borrows the shadow order tracked at `slot`, if non-idle.
    pub const fn get(&self, slot: SlotIdx) -> Option<&ShadowOrder> {
        self.slots[slot.as_usize()].as_ref()
    }

    /// Borrows the entire 200-slot shadow array immutably.
    pub const fn slots(&self) -> &[Option<ShadowOrder>; NB_BARS] {
        &self.slots
    }

    /// Records an outbound command immediately prior to I/O dispatch so shadow state knows
    /// which `(slot, side, price, base_size, client_order_id)` is in flight (`REQ-EXEC-001..005`).
    pub fn record_outbound(&mut self, cmd: &VenueCommand, now: TsMs) {
        match cmd {
            VenueCommand::PlaceLimit {
                slot,
                client_order_id,
                side,
                price,
                base_size,
            } => {
                self.slots[slot.as_usize()] = Some(ShadowOrder {
                    slot: *slot,
                    side: *side,
                    price: *price,
                    base_size: *base_size,
                    filled_base: BaseQty::ZERO,
                    mutated_at: now,
                    pending_replace: None,
                    state: ShadowOrderState::PendingReconcile {
                        client_order_id: *client_order_id,
                        last_known_venue_order_id: None,
                        since: now,
                        absent_from_active_after_grace: false,
                        absent_from_historical_after_grace: false,
                    },
                });
            }
            VenueCommand::ReplaceLimit {
                slot,
                target_venue_order_id,
                new_client_order_id,
                price,
                base_size,
            } => {
                if let Some(order) = self.slots[slot.as_usize()].as_mut() {
                    let old_cid = Self::extract_cid(&order.state)
                        .unwrap_or_else(|| ClientCid::stamp_random_v4([0u8; 16]));
                    order.pending_replace = Some((*price, *base_size, old_cid));
                    order.state = ShadowOrderState::PendingReconcile {
                        client_order_id: *new_client_order_id,
                        last_known_venue_order_id: Some(target_venue_order_id.clone()),
                        since: now,
                        absent_from_active_after_grace: false,
                        absent_from_historical_after_grace: false,
                    };
                }
            }
            VenueCommand::CancelOrder {
                slot: Some(slot_idx),
                venue_order_id,
            } => {
                if let Some(order) = self.slots[slot_idx.as_usize()].as_mut() {
                    let cid = Self::extract_cid(&order.state)
                        .unwrap_or_else(|| ClientCid::stamp_random_v4([0u8; 16]));
                    match order.state {
                        ShadowOrderState::CancelingForRepost { .. } => {}
                        ShadowOrderState::NeedsCancelForRepost { .. } => {
                            order.state = ShadowOrderState::CancelingForRepost {
                                venue_order_id: venue_order_id.clone(),
                                client_order_id: cid,
                                requested_at: now,
                            };
                        }
                        _ => {
                            order.state = ShadowOrderState::Canceling {
                                venue_order_id: venue_order_id.clone(),
                                client_order_id: cid,
                                requested_at: now,
                            };
                        }
                    }
                }
            }
            _ => {}
        }
    }

    fn extract_cid(state: &ShadowOrderState) -> Option<ClientCid> {
        match state {
            ShadowOrderState::Idle => None,
            ShadowOrderState::PendingVisibility {
                client_order_id, ..
            }
            | ShadowOrderState::RestingActive {
                client_order_id, ..
            }
            | ShadowOrderState::Canceling {
                client_order_id, ..
            }
            | ShadowOrderState::CancelingForRepost {
                client_order_id, ..
            }
            | ShadowOrderState::NeedsCancelForRepost {
                client_order_id, ..
            }
            | ShadowOrderState::PendingReconcile {
                client_order_id, ..
            } => Some(*client_order_id),
        }
    }

    fn extract_venue_id(state: &ShadowOrderState) -> Option<&VenueOrderId> {
        match state {
            ShadowOrderState::Idle => None,
            ShadowOrderState::PendingVisibility { venue_order_id, .. }
            | ShadowOrderState::RestingActive { venue_order_id, .. }
            | ShadowOrderState::Canceling { venue_order_id, .. }
            | ShadowOrderState::CancelingForRepost { venue_order_id, .. }
            | ShadowOrderState::NeedsCancelForRepost { venue_order_id, .. } => Some(venue_order_id),
            ShadowOrderState::PendingReconcile {
                last_known_venue_order_id,
                ..
            } => last_known_venue_order_id.as_ref(),
        }
    }

    fn find_slot_by_venue_id(&self, vid: &VenueOrderId) -> Option<SlotIdx> {
        for (k, entry) in self.slots.iter().enumerate() {
            if let Some(order) = entry
                && Self::extract_venue_id(&order.state) == Some(vid)
            {
                return SlotIdx::from_usize(k).ok();
            }
        }
        None
    }

    fn find_slot_by_cid(&self, cid: ClientCid) -> Option<SlotIdx> {
        for (k, entry) in self.slots.iter().enumerate() {
            if let Some(order) = entry
                && (Self::extract_cid(&order.state) == Some(cid)
                    || order
                        .pending_replace
                        .is_some_and(|(_, _, old_cid)| old_cid == cid))
            {
                return SlotIdx::from_usize(k).ok();
            }
        }
        None
    }

    /// Counts non-idle tracked strategy orders (`<= 4` invariant check) (`REQ-CFG-001`, `REQ-VEN-005`).
    pub fn occupied_count(&self) -> usize {
        self.slots
            .iter()
            .filter(|entry| entry.as_ref().is_some_and(|o| o.state.is_occupying_slot()))
            .count()
    }

    /// Counts non-idle tracked strategy orders on `side` (`<= 2` per-side invariant check) (`REQ-CFG-001`, `REQ-EXEC-003`).
    pub fn occupied_count_for_side(&self, side: BarSide) -> usize {
        self.slots
            .iter()
            .filter(|entry| {
                entry
                    .as_ref()
                    .is_some_and(|o| o.side == side && o.state.is_occupying_slot())
            })
            .count()
    }

    /// Returns `true` iff any slot on `side` is currently awaiting `CancelingForRepost` or
    /// `NeedsCancelForRepost` closure (`REQ-EXEC-003`, `AUD-005`).
    pub fn has_canceling_for_repost_on_side(&self, side: BarSide) -> bool {
        self.slots.iter().any(|entry| {
            entry.as_ref().is_some_and(|o| {
                o.side == side
                    && matches!(
                        o.state,
                        ShadowOrderState::CancelingForRepost { .. }
                            | ShadowOrderState::NeedsCancelForRepost { .. }
                    )
            })
        })
    }

    /// Builds the `ActiveSlotMask` passed to `StrategyEngine` to exclude live orders from skip shifts (`REQ-STR-010`).
    pub fn active_slot_mask(&self) -> ActiveSlotMask {
        let mut mask = ActiveSlotMask::empty();
        for (k, entry) in self.slots.iter().enumerate() {
            if let Some(order) = entry
                && order.state.is_occupying_slot()
                && let Ok(idx) = SlotIdx::from_usize(k)
            {
                mask.set(idx, true);
            }
        }
        mask
    }

    /// Aggregates quote and base amounts reserved across currently open bot orders (`REQ-STR-008`).
    pub fn reserved_bot_balances(&self) -> BalanceSnapshot {
        let mut reserved_quote = QuoteAmount::ZERO;
        let mut reserved_base = BaseQty::ZERO;

        for order in self.slots.iter().flatten() {
            if !order.state.is_occupied() {
                continue;
            }
            let remaining_base = order
                .base_size
                .checked_sub(order.filled_base)
                .unwrap_or(BaseQty::ZERO);
            if remaining_base.is_zero() {
                continue;
            }
            match order.side {
                BarSide::Buy => {
                    if let Ok(notional) = QuoteAmount::raw_notional(order.price, remaining_base)
                        && let Ok(sum) = reserved_quote.checked_add(notional)
                    {
                        reserved_quote = sum;
                    }
                }
                BarSide::Sell => {
                    if let Ok(sum) = reserved_base.checked_add(remaining_base) {
                        reserved_base = sum;
                    }
                }
            }
        }

        BalanceSnapshot {
            free_quote: QuoteAmount::ZERO,
            reserved_quote,
            free_base: BaseQty::ZERO,
            reserved_base,
        }
    }

    fn apply_snapshot_to_slot(
        &mut self,
        slot_idx: SlotIdx,
        snap: &ObservedOrderSnapshot,
        at: TsMs,
        effect: &mut ShadowEventEffect,
    ) {
        let k = slot_idx.as_usize();
        let Some(order) = self.slots[k].as_mut() else {
            return;
        };

        // Update observed fill progress and emit ConfirmedFill only when completely filled (`REQ-STR-009`).
        if snap.filled_base_size > order.filled_base {
            order.filled_base = snap.filled_base_size;
        }
        order.price = snap.price;
        order.base_size = snap.original_base_size;
        order.side = snap.side;
        order.pending_replace = None;

        let is_full_fill =
            !snap.original_base_size.is_zero() && snap.filled_base_size >= snap.original_base_size;

        if is_full_fill {
            self.slots[k] = None;
            if self.mark_terminal_seen(&snap.venue_order_id) {
                effect.confirmed_fills.push(ConfirmedFill {
                    slot: slot_idx,
                    side: snap.side,
                    price: snap.price,
                    base_size: snap.filled_base_size,
                    ts: at,
                });
            }
            return;
        }

        if snap.is_active {
            let cid = snap
                .client_order_id
                .or_else(|| Self::extract_cid(&order.state))
                .unwrap_or_else(|| ClientCid::stamp_random_v4([0u8; 16]));
            match &order.state {
                ShadowOrderState::Canceling { .. }
                | ShadowOrderState::CancelingForRepost { .. }
                | ShadowOrderState::NeedsCancelForRepost { .. } => {
                    // Still awaiting cancel confirmation; keep canceling state.
                }
                _ => {
                    order.state = ShadowOrderState::RestingActive {
                        venue_order_id: snap.venue_order_id.clone(),
                        client_order_id: cid,
                        last_seen_at: at,
                    };
                }
            }
        } else {
            // Closed (canceled or expired without full fill); emit PartialFillCancelled + QueryBalances if partially filled (`AUD-014`).
            let filled = order.filled_base;
            self.slots[k] = None;
            if !filled.is_zero() {
                if self.mark_terminal_seen(&snap.venue_order_id) {
                    effect.partial_fill_cancels.push(PartialFillCancelled {
                        slot: slot_idx,
                        venue_order_id: snap.venue_order_id.clone(),
                        side: snap.side,
                        price: snap.price,
                        original_base_size: snap.original_base_size,
                        filled_base_size: filled,
                        ts: at,
                    });
                }
                effect.follow_up_commands.push(VenueCommand::QueryBalances);
            }
        }
    }

    /// Applies an inbound `VenueEvent` to the shadow state machine (`REQ-VEN-007`, `REQ-EXEC-001..005`).
    pub fn apply_event(&mut self, event: &VenueEvent) -> ShadowEventEffect {
        let mut effect = ShadowEventEffect::default();

        match event {
            VenueEvent::PlaceAccepted {
                slot,
                client_order_id,
                venue_order_id,
                at,
            } => {
                let k = slot.as_usize();
                if let Some(order) = self.slots[k].as_mut() {
                    order.mutated_at = *at;
                    order.pending_replace = None;
                    order.state = ShadowOrderState::PendingVisibility {
                        venue_order_id: venue_order_id.clone(),
                        client_order_id: *client_order_id,
                        mutated_at: *at,
                    };
                }
            }

            VenueEvent::ReplaceAccepted {
                slot,
                new_client_order_id,
                old_venue_order_id: _,
                new_venue_order_id,
                at,
            } => {
                let k = slot.as_usize();
                if let Some(order) = self.slots[k].as_mut() {
                    if let Some((new_px, new_qty, _)) = order.pending_replace.take() {
                        order.price = new_px;
                        order.base_size = new_qty;
                    }
                    order.mutated_at = *at;
                    // Atomic overwrite with newly minted `new_venue_order_id` and `new_client_order_id` (`REQ-VEN-007`, `REQ-EXEC-003`).
                    order.state = ShadowOrderState::PendingVisibility {
                        venue_order_id: new_venue_order_id.clone(),
                        client_order_id: *new_client_order_id,
                        mutated_at: *at,
                    };
                }
            }

            VenueEvent::ReplaceRejected422 {
                slot,
                venue_order_id,
                insufficient_funds,
                at,
            } => {
                let k = slot.as_usize();
                if let Some(order) = self.slots[k].as_mut() {
                    let cid = order
                        .pending_replace
                        .take()
                        .map(|(_, _, old_cid)| old_cid)
                        .or_else(|| Self::extract_cid(&order.state))
                        .unwrap_or_else(|| ClientCid::stamp_random_v4([0u8; 16]));
                    order.state = ShadowOrderState::CancelingForRepost {
                        venue_order_id: venue_order_id.clone(),
                        client_order_id: cid,
                        requested_at: *at,
                    };
                    effect.follow_up_commands.push(VenueCommand::CancelOrder {
                        slot: Some(*slot),
                        venue_order_id: venue_order_id.clone(),
                    });
                    effect.follow_up_commands.push(VenueCommand::QueryOrder {
                        slot: *slot,
                        venue_order_id: venue_order_id.clone(),
                    });
                    effect.follow_up_commands.push(VenueCommand::QueryBalances);
                } else if *insufficient_funds {
                    effect.follow_up_commands.push(VenueCommand::QueryBalances);
                }
            }

            VenueEvent::PlaceRejected {
                slot,
                client_order_id: _,
                insufficient_funds,
                at: _,
            } => {
                self.slots[slot.as_usize()] = None;
                if *insufficient_funds {
                    effect.follow_up_commands.push(VenueCommand::QueryBalances);
                }
            }

            VenueEvent::CancelAccepted {
                slot,
                venue_order_id,
                was_not_found_404,
                at,
            } => {
                let resolved_slot = self.find_slot_by_venue_id(venue_order_id).or_else(|| {
                    (*slot).filter(|s| {
                        self.slots[s.as_usize()].as_ref().is_some_and(|o| {
                            Self::extract_venue_id(&o.state) == Some(venue_order_id)
                        })
                    })
                });
                if let Some(slot_idx) = resolved_slot {
                    let k = slot_idx.as_usize();
                    if let Some(order) = self.slots[k].as_mut() {
                        let was_repost = matches!(
                            order.state,
                            ShadowOrderState::CancelingForRepost { .. }
                                | ShadowOrderState::NeedsCancelForRepost { .. }
                        );
                        let has_partial = !order.filled_base.is_zero();
                        if *was_not_found_404 || was_repost || has_partial {
                            // Never silently drop a potential fill on 404/repost cancel (`AUD-002`):
                            // transition to PendingReconcile and verify via QueryOrder + QueryBalances.
                            let cid = Self::extract_cid(&order.state)
                                .unwrap_or_else(|| ClientCid::stamp_random_v4([0u8; 16]));
                            order.state = ShadowOrderState::PendingReconcile {
                                client_order_id: cid,
                                last_known_venue_order_id: Some(venue_order_id.clone()),
                                since: *at,
                                absent_from_active_after_grace: false,
                                absent_from_historical_after_grace: false,
                            };
                            effect.follow_up_commands.push(VenueCommand::QueryOrder {
                                slot: slot_idx,
                                venue_order_id: venue_order_id.clone(),
                            });
                            effect.follow_up_commands.push(VenueCommand::QueryBalances);
                        } else {
                            self.slots[k] = None;
                        }
                    }
                } else if *was_not_found_404 {
                    effect.follow_up_commands.push(VenueCommand::QueryBalances);
                }
            }

            VenueEvent::CancelAllAccepted { at: _ } => {
                self.slots = [const { None }; NB_BARS];
            }

            VenueEvent::OrderFound { slot, snapshot, at } => {
                // Strictly identity-based lookup (`venue_order_id` then `client_order_id`).
                // NEVER clobber `self.slots[*slot]` when its tracked IDs differ (`AUD-003`)!
                let resolved = self
                    .find_slot_by_venue_id(&snapshot.venue_order_id)
                    .or_else(|| {
                        snapshot
                            .client_order_id
                            .and_then(|c| self.find_slot_by_cid(c))
                    });
                if let Some(slot_idx) = resolved {
                    self.apply_snapshot_to_slot(slot_idx, snapshot, *at, &mut effect);
                } else if !snapshot.original_base_size.is_zero()
                    && snapshot.filled_base_size >= snapshot.original_base_size
                {
                    if self.mark_terminal_seen(&snapshot.venue_order_id) {
                        if let Some(explicit_slot) = *slot {
                            effect.confirmed_fills.push(ConfirmedFill {
                                slot: explicit_slot,
                                side: snapshot.side,
                                price: snapshot.price,
                                base_size: snapshot.filled_base_size,
                                ts: *at,
                            });
                        }
                        effect.follow_up_commands.push(VenueCommand::QueryBalances);
                    }
                } else if !snapshot.is_active
                    && !snapshot.filled_base_size.is_zero()
                    && snapshot.filled_base_size < snapshot.original_base_size
                    && self.mark_terminal_seen(&snapshot.venue_order_id)
                {
                    if let Some(explicit_slot) = *slot {
                        effect.partial_fill_cancels.push(PartialFillCancelled {
                            slot: explicit_slot,
                            venue_order_id: snapshot.venue_order_id.clone(),
                            side: snapshot.side,
                            price: snapshot.price,
                            original_base_size: snapshot.original_base_size,
                            filled_base_size: snapshot.filled_base_size,
                            ts: *at,
                        });
                    }
                    effect.follow_up_commands.push(VenueCommand::QueryBalances);
                }
            }

            VenueEvent::OrderNotFound404 {
                slot,
                venue_order_id,
                at,
            } => {
                // Strictly verify identity before mutating any slot (`AUD-003`).
                let resolved = self.find_slot_by_venue_id(venue_order_id).or_else(|| {
                    (*slot).filter(|s| {
                        self.slots[s.as_usize()].as_ref().is_some_and(|o| {
                            Self::extract_venue_id(&o.state) == Some(venue_order_id)
                        })
                    })
                });
                if let Some(slot_idx) = resolved {
                    let k = slot_idx.as_usize();
                    if let Some(order) = self.slots[k].as_mut() {
                        match &order.state {
                            ShadowOrderState::PendingVisibility { mutated_at, .. }
                                if Self::is_within_visibility_grace(*at, *mutated_at) =>
                            {
                                // Ignore transient 404 within `VISIBILITY_GRACE_MS` (`1_500 ms`) (`REQ-EXEC-004`).
                            }
                            ShadowOrderState::PendingReconcile {
                                client_order_id,
                                since,
                                ..
                            } => {
                                let cid = *client_order_id;
                                if !Self::is_within_reconcile_grace(*at, *since) {
                                    effect
                                        .follow_up_commands
                                        .push(VenueCommand::QueryActiveOrders);
                                    effect.follow_up_commands.push(
                                        VenueCommand::QueryHistoricalOrders {
                                            slot: slot_idx,
                                            client_order_id: cid,
                                        },
                                    );
                                } else {
                                    // Before PENDING_RECONCILE_GRACE_MS elapses: keep PendingReconcile and re-schedule verification (`failure_matrix`).
                                    effect.follow_up_commands.push(
                                        VenueCommand::QueryHistoricalOrders {
                                            slot: slot_idx,
                                            client_order_id: cid,
                                        },
                                    );
                                }
                            }
                            ShadowOrderState::PendingVisibility {
                                client_order_id,
                                venue_order_id: vid,
                                ..
                            } => {
                                // Record reconcile_started_at = *at (NOT stale mutated_at!) (`AUD-007`).
                                let cid = *client_order_id;
                                let last_vid = vid.clone();
                                order.state = ShadowOrderState::PendingReconcile {
                                    client_order_id: cid,
                                    last_known_venue_order_id: Some(last_vid),
                                    since: *at,
                                    absent_from_active_after_grace: false,
                                    absent_from_historical_after_grace: false,
                                };
                                effect
                                    .follow_up_commands
                                    .push(VenueCommand::QueryActiveOrders);
                                effect.follow_up_commands.push(
                                    VenueCommand::QueryHistoricalOrders {
                                        slot: slot_idx,
                                        client_order_id: cid,
                                    },
                                );
                            }
                            ShadowOrderState::RestingActive {
                                client_order_id,
                                venue_order_id: vid,
                                ..
                            } => {
                                let cid = *client_order_id;
                                let last_vid = vid.clone();
                                order.state = ShadowOrderState::PendingReconcile {
                                    client_order_id: cid,
                                    last_known_venue_order_id: Some(last_vid),
                                    since: *at,
                                    absent_from_active_after_grace: false,
                                    absent_from_historical_after_grace: false,
                                };
                                effect
                                    .follow_up_commands
                                    .push(VenueCommand::QueryActiveOrders);
                                effect.follow_up_commands.push(
                                    VenueCommand::QueryHistoricalOrders {
                                        slot: slot_idx,
                                        client_order_id: cid,
                                    },
                                );
                            }
                            ShadowOrderState::Canceling {
                                client_order_id,
                                venue_order_id: vid,
                                ..
                            }
                            | ShadowOrderState::CancelingForRepost {
                                client_order_id,
                                venue_order_id: vid,
                                ..
                            }
                            | ShadowOrderState::NeedsCancelForRepost {
                                client_order_id,
                                venue_order_id: vid,
                                ..
                            } => {
                                // Verify historical fill status before clearing (`AUD-002`).
                                let cid = *client_order_id;
                                let last_vid = vid.clone();
                                order.state = ShadowOrderState::PendingReconcile {
                                    client_order_id: cid,
                                    last_known_venue_order_id: Some(last_vid),
                                    since: *at,
                                    absent_from_active_after_grace: false,
                                    absent_from_historical_after_grace: false,
                                };
                                effect.follow_up_commands.push(
                                    VenueCommand::QueryHistoricalOrders {
                                        slot: slot_idx,
                                        client_order_id: cid,
                                    },
                                );
                                effect.follow_up_commands.push(VenueCommand::QueryBalances);
                            }
                            ShadowOrderState::Idle => {
                                self.slots[k] = None;
                            }
                        }
                    }
                }
            }

            VenueEvent::ActiveOrdersReport {
                orders,
                total_account_active: _,
                at,
            } => {
                // 1. Update every slot whose order appears in `orders`, and purge untracked active orphans!
                for snap in orders {
                    let resolved = self
                        .find_slot_by_venue_id(&snap.venue_order_id)
                        .or_else(|| snap.client_order_id.and_then(|c| self.find_slot_by_cid(c)));
                    if let Some(slot_idx) = resolved {
                        self.apply_snapshot_to_slot(slot_idx, snap, *at, &mut effect);
                    } else if snap.is_active {
                        // Guard against canceling an un-receipted in-flight POST within grace when `client_order_id` is omitted (`AUD-007`).
                        let matches_inflight_unreceipted = snap.client_order_id.is_none()
                            && self.slots.iter().flatten().any(|order| {
                                matches!(
                                    order.state,
                                    ShadowOrderState::PendingReconcile {
                                        last_known_venue_order_id: None,
                                        since,
                                        ..
                                    } if Self::is_within_visibility_grace(*at, since)
                                ) && order.side == snap.side
                                    && order.price == snap.price
                                    && order.base_size == snap.original_base_size
                            });
                        if !matches_inflight_unreceipted {
                            // Active order on `pair.symbol_dash()` untracked by `ShadowBook`: cancel orphan!
                            effect.follow_up_commands.push(VenueCommand::CancelOrder {
                                slot: None,
                                venue_order_id: snap.venue_order_id.clone(),
                            });
                        }
                    }
                }

                // 2. Check tracked slots absent from `orders`:
                for (k, maybe_order) in self.slots.iter_mut().enumerate() {
                    let Ok(slot_idx) = SlotIdx::from_usize(k) else {
                        continue;
                    };
                    let Some(order) = maybe_order.as_mut() else {
                        continue;
                    };
                    let seen_in_active = orders.iter().any(|snap| {
                        Self::extract_venue_id(&order.state) == Some(&snap.venue_order_id)
                            || (snap.client_order_id.is_some()
                                && (snap.client_order_id == Self::extract_cid(&order.state)
                                    || order.pending_replace.is_some_and(|(_, _, old_cid)| {
                                        snap.client_order_id == Some(old_cid)
                                    })))
                    });
                    if seen_in_active {
                        continue;
                    }
                    let mut clear_slot = false;
                    match &mut order.state {
                        ShadowOrderState::PendingVisibility { mutated_at, .. }
                            if Self::is_within_visibility_grace(*at, *mutated_at) =>
                        {
                            // Still within `VISIBILITY_GRACE_MS` (`1_500 ms`) (`REQ-EXEC-004`): ignore absence from ActiveOrdersReport.
                        }
                        ShadowOrderState::PendingVisibility { venue_order_id, .. }
                        | ShadowOrderState::RestingActive { venue_order_id, .. } => {
                            effect.follow_up_commands.push(VenueCommand::QueryOrder {
                                slot: slot_idx,
                                venue_order_id: venue_order_id.clone(),
                            });
                        }
                        ShadowOrderState::PendingReconcile {
                            client_order_id,
                            since,
                            absent_from_active_after_grace,
                            absent_from_historical_after_grace,
                            ..
                        } if !Self::is_within_reconcile_grace(*at, *since) => {
                            *absent_from_active_after_grace = true;
                            if *absent_from_historical_after_grace {
                                clear_slot = true;
                            } else {
                                effect.follow_up_commands.push(
                                    VenueCommand::QueryHistoricalOrders {
                                        slot: slot_idx,
                                        client_order_id: *client_order_id,
                                    },
                                );
                            }
                        }
                        _ => {}
                    }
                    if clear_slot {
                        *maybe_order = None;
                    }
                }
            }

            VenueEvent::HistoricalLookupReport {
                slot,
                client_order_id,
                found,
                at,
            } => {
                let k = slot.as_usize();
                match found {
                    Some(snap) => {
                        let matches_slot = self.slots[k].as_ref().is_some_and(|o| {
                            Self::extract_cid(&o.state) == Some(*client_order_id)
                                || Self::extract_venue_id(&o.state) == Some(&snap.venue_order_id)
                                || o.pending_replace
                                    .is_some_and(|(_, _, old_cid)| old_cid == *client_order_id)
                        });
                        if matches_slot {
                            self.apply_snapshot_to_slot(*slot, snap, *at, &mut effect);
                        } else if !snap.original_base_size.is_zero()
                            && snapshot_is_full_fill(snap)
                            && self.mark_terminal_seen(&snap.venue_order_id)
                        {
                            effect.confirmed_fills.push(ConfirmedFill {
                                slot: *slot,
                                side: snap.side,
                                price: snap.price,
                                base_size: snap.filled_base_size,
                                ts: *at,
                            });
                            effect.follow_up_commands.push(VenueCommand::QueryBalances);
                        } else if !snap.is_active
                            && !snap.filled_base_size.is_zero()
                            && snap.filled_base_size < snap.original_base_size
                            && self.mark_terminal_seen(&snap.venue_order_id)
                        {
                            effect.partial_fill_cancels.push(PartialFillCancelled {
                                slot: *slot,
                                venue_order_id: snap.venue_order_id.clone(),
                                side: snap.side,
                                price: snap.price,
                                original_base_size: snap.original_base_size,
                                filled_base_size: snap.filled_base_size,
                                ts: *at,
                            });
                            effect.follow_up_commands.push(VenueCommand::QueryBalances);
                        }
                    }
                    None => {
                        // Only clear `PendingReconcile` after BOTH `PENDING_RECONCILE_GRACE_MS` elapsed AND absence
                        // confirmed in BOTH `active_orders` and `historical_orders` (`REQ-EXEC-004`, `REQ-EXEC-005`, `AUD-007`).
                        let mut clear_slot = false;
                        if let Some(order) = self.slots[k].as_mut()
                            && let ShadowOrderState::PendingReconcile {
                                client_order_id: cid,
                                since,
                                absent_from_active_after_grace,
                                absent_from_historical_after_grace,
                                ..
                            } = &mut order.state
                            && *cid == *client_order_id
                            && !Self::is_within_reconcile_grace(*at, *since)
                        {
                            *absent_from_historical_after_grace = true;
                            if *absent_from_active_after_grace {
                                clear_slot = true;
                            } else {
                                effect
                                    .follow_up_commands
                                    .push(VenueCommand::QueryActiveOrders);
                            }
                        }
                        if clear_slot {
                            self.slots[k] = None;
                        }
                    }
                }
            }

            VenueEvent::AmbiguousMutation {
                slot,
                family: _,
                client_order_id,
                venue_order_id,
                at,
            } => {
                let resolved = (*slot)
                    .or_else(|| {
                        venue_order_id
                            .as_ref()
                            .and_then(|v| self.find_slot_by_venue_id(v))
                    })
                    .or_else(|| client_order_id.and_then(|c| self.find_slot_by_cid(c)));
                if let Some(slot_idx) = resolved {
                    let k = slot_idx.as_usize();
                    if let Some(order) = self.slots[k].as_mut() {
                        let cid = (*client_order_id)
                            .or_else(|| Self::extract_cid(&order.state))
                            .unwrap_or_else(|| ClientCid::stamp_random_v4([0u8; 16]));
                        let last_vid = venue_order_id
                            .clone()
                            .or_else(|| Self::extract_venue_id(&order.state).cloned());
                        order.state = ShadowOrderState::PendingReconcile {
                            client_order_id: cid,
                            last_known_venue_order_id: last_vid,
                            since: *at,
                            absent_from_active_after_grace: false,
                            absent_from_historical_after_grace: false,
                        };
                        effect
                            .follow_up_commands
                            .push(VenueCommand::QueryActiveOrders);
                        effect
                            .follow_up_commands
                            .push(VenueCommand::QueryHistoricalOrders {
                                slot: slot_idx,
                                client_order_id: cid,
                            });
                    }
                }
            }

            VenueEvent::MutationTransientFailure {
                slot,
                op,
                client_order_id,
                venue_order_id,
                is_rate_limited,
                retry_after_ms: _,
                message: _,
                at,
            } => match op {
                MutationOp::Cancel => {
                    let resolved = venue_order_id
                        .as_ref()
                        .and_then(|v| self.find_slot_by_venue_id(v))
                        .or_else(|| {
                            (*slot).filter(|s| {
                                self.slots[s.as_usize()].as_ref().is_some_and(|o| {
                                    venue_order_id
                                        .as_ref()
                                        .is_none_or(|v| Self::extract_venue_id(&o.state) == Some(v))
                                })
                            })
                        });
                    if let Some(slot_idx) = resolved
                        && let Some(order) = self.slots[slot_idx.as_usize()].as_mut()
                    {
                        match &order.state {
                            ShadowOrderState::Canceling {
                                venue_order_id: vid,
                                client_order_id: cid,
                                ..
                            } => {
                                order.state = ShadowOrderState::RestingActive {
                                    venue_order_id: vid.clone(),
                                    client_order_id: *cid,
                                    last_seen_at: *at,
                                };
                            }
                            ShadowOrderState::CancelingForRepost {
                                venue_order_id: vid,
                                client_order_id: cid,
                                ..
                            } => {
                                order.state = ShadowOrderState::NeedsCancelForRepost {
                                    venue_order_id: vid.clone(),
                                    client_order_id: *cid,
                                    failed_at: *at,
                                };
                            }
                            _ => {}
                        }
                    }
                }
                MutationOp::Place => {
                    let resolved = (*slot)
                        .filter(|s| {
                            self.slots[s.as_usize()].as_ref().is_some_and(|o| {
                                (*client_order_id)
                                    .is_none_or(|c| Self::extract_cid(&o.state) == Some(c))
                            })
                        })
                        .or_else(|| client_order_id.and_then(|c| self.find_slot_by_cid(c)));
                    if let Some(slot_idx) = resolved {
                        let k = slot_idx.as_usize();
                        if *is_rate_limited {
                            // Rejected prior to matching engine (`429`): release slot immediately (`AUD-005`).
                            self.slots[k] = None;
                        } else if let Some(order) = self.slots[k].as_mut() {
                            let cid = (*client_order_id)
                                .or_else(|| Self::extract_cid(&order.state))
                                .unwrap_or_else(|| ClientCid::stamp_random_v4([0u8; 16]));
                            order.state = ShadowOrderState::PendingReconcile {
                                client_order_id: cid,
                                last_known_venue_order_id: None,
                                since: *at,
                                absent_from_active_after_grace: false,
                                absent_from_historical_after_grace: false,
                            };
                            effect
                                .follow_up_commands
                                .push(VenueCommand::QueryActiveOrders);
                            effect
                                .follow_up_commands
                                .push(VenueCommand::QueryHistoricalOrders {
                                    slot: slot_idx,
                                    client_order_id: cid,
                                });
                        }
                    }
                }
                MutationOp::Replace => {
                    let resolved = (*slot)
                        .or_else(|| {
                            venue_order_id
                                .as_ref()
                                .and_then(|v| self.find_slot_by_venue_id(v))
                        })
                        .or_else(|| client_order_id.and_then(|c| self.find_slot_by_cid(c)));
                    if let Some(slot_idx) = resolved
                        && let Some(order) = self.slots[slot_idx.as_usize()].as_mut()
                    {
                        if *is_rate_limited {
                            let old_cid = order
                                .pending_replace
                                .take()
                                .map(|(_, _, c)| c)
                                .or_else(|| Self::extract_cid(&order.state))
                                .unwrap_or_else(|| ClientCid::stamp_random_v4([0u8; 16]));
                            if let Some(vid) = venue_order_id
                                .clone()
                                .or_else(|| Self::extract_venue_id(&order.state).cloned())
                            {
                                order.state = ShadowOrderState::RestingActive {
                                    venue_order_id: vid,
                                    client_order_id: old_cid,
                                    last_seen_at: *at,
                                };
                            }
                        } else {
                            let cid = (*client_order_id)
                                .or_else(|| Self::extract_cid(&order.state))
                                .unwrap_or_else(|| ClientCid::stamp_random_v4([0u8; 16]));
                            let last_vid = venue_order_id
                                .clone()
                                .or_else(|| Self::extract_venue_id(&order.state).cloned());
                            order.state = ShadowOrderState::PendingReconcile {
                                client_order_id: cid,
                                last_known_venue_order_id: last_vid,
                                since: *at,
                                absent_from_active_after_grace: false,
                                absent_from_historical_after_grace: false,
                            };
                            effect
                                .follow_up_commands
                                .push(VenueCommand::QueryActiveOrders);
                            effect
                                .follow_up_commands
                                .push(VenueCommand::QueryHistoricalOrders {
                                    slot: slot_idx,
                                    client_order_id: cid,
                                });
                        }
                    }
                }
                MutationOp::CancelAll => {}
            },

            VenueEvent::BalancesReport { .. }
            | VenueEvent::RateLimited429 { .. }
            | VenueEvent::TransientReadError { .. }
            | VenueEvent::FatalError { .. } => {}
        }

        effect
    }
}

#[inline]
fn snapshot_is_full_fill(snap: &ObservedOrderSnapshot) -> bool {
    !snap.original_base_size.is_zero() && snap.filled_base_size >= snap.original_base_size
}

impl Default for ShadowBook {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shadow_book_remaps_put_id_handles_422_cancel_fallback_and_600ms_grace() {
        let mut book = ShadowBook::new();
        let slot = SlotIdx::from_usize(99).unwrap();
        let cid1 = ClientCid::stamp_random_v4([1u8; 16]);
        let cid2 = ClientCid::stamp_random_v4([2u8; 16]);
        let vid1 = VenueOrderId::new("order-1").unwrap();
        let vid2 = VenueOrderId::new("order-2").unwrap();
        let px1 = Price::parse_wire("100").unwrap();
        let px2 = Price::parse_wire("101").unwrap();
        let qty = BaseQty::parse_wire("0.5").unwrap();

        book.record_outbound(
            &VenueCommand::PlaceLimit {
                slot,
                client_order_id: cid1,
                side: BarSide::Buy,
                price: px1,
                base_size: qty,
            },
            TsMs::from_millis(1_000),
        );
        book.apply_event(&VenueEvent::PlaceAccepted {
            slot,
            client_order_id: cid1,
            venue_order_id: vid1.clone(),
            at: TsMs::from_millis(1_000),
        });

        // 1. 404 within 600 ms (< 1_600) MUST be ignored (`REQ-EXEC-004`):
        let eff_early = book.apply_event(&VenueEvent::OrderNotFound404 {
            slot: Some(slot),
            venue_order_id: vid1.clone(),
            at: TsMs::from_millis(1_599),
        });
        assert!(eff_early.follow_up_commands.is_empty());
        assert!(matches!(
            book.get(slot).unwrap().state,
            ShadowOrderState::PendingVisibility { .. }
        ));

        // 2. PUT ReplaceAccepted atomically swaps to vid2 and cid2 and resets 600 ms grace (`REQ-VEN-007`, `REQ-EXEC-003`):
        book.record_outbound(
            &VenueCommand::ReplaceLimit {
                slot,
                target_venue_order_id: vid1.clone(),
                new_client_order_id: cid2,
                price: px2,
                base_size: qty,
            },
            TsMs::from_millis(2_000),
        );
        book.apply_event(&VenueEvent::ReplaceAccepted {
            slot,
            new_client_order_id: cid2,
            old_venue_order_id: vid1,
            new_venue_order_id: vid2.clone(),
            at: TsMs::from_millis(2_000),
        });
        assert_eq!(
            book.get(slot).unwrap().state,
            ShadowOrderState::PendingVisibility {
                venue_order_id: vid2.clone(),
                client_order_id: cid2,
                mutated_at: TsMs::from_millis(2_000),
            }
        );

        // 3. 404 at >= VISIBILITY_GRACE_MS (2_000 + 1_500 = 3_500) triggers historical reconciliation (`REQ-EXEC-004`):
        let eff_late = book.apply_event(&VenueEvent::OrderNotFound404 {
            slot: Some(slot),
            venue_order_id: vid2.clone(),
            at: TsMs::from_millis(2_000 + VISIBILITY_GRACE_MS),
        });
        assert!(
            eff_late
                .follow_up_commands
                .contains(&VenueCommand::QueryHistoricalOrders {
                    slot,
                    client_order_id: cid2,
                })
        );

        // 4. HTTP 422 on PUT transitions to CancelingForRepost and emits CancelOrder + QueryOrder + QueryBalances (`REQ-EXEC-003`):
        let eff_422 = book.apply_event(&VenueEvent::ReplaceRejected422 {
            slot,
            venue_order_id: vid2.clone(),
            insufficient_funds: false,
            at: TsMs::from_millis(3_600),
        });
        assert!(matches!(
            book.get(slot).unwrap().state,
            ShadowOrderState::CancelingForRepost { .. }
        ));
        assert!(
            eff_422
                .follow_up_commands
                .contains(&VenueCommand::CancelOrder {
                    slot: Some(slot),
                    venue_order_id: vid2.clone(),
                })
        );
        assert!(
            eff_422
                .follow_up_commands
                .contains(&VenueCommand::QueryBalances)
        );

        // 5. AmbiguousMutation latches PendingReconcile (`REQ-EXEC-005`):
        let slot2 = SlotIdx::from_usize(100).unwrap();
        let cid3 = ClientCid::stamp_random_v4([3u8; 16]);
        book.record_outbound(
            &VenueCommand::PlaceLimit {
                slot: slot2,
                client_order_id: cid3,
                side: BarSide::Sell,
                price: px2,
                base_size: qty,
            },
            TsMs::from_millis(3_700),
        );
        let eff_amb = book.apply_event(&VenueEvent::AmbiguousMutation {
            slot: Some(slot2),
            family: crate::domain::EndpointFamily::OrdersMutate,
            client_order_id: Some(cid3),
            venue_order_id: None,
            at: TsMs::from_millis(3_700),
        });
        assert!(matches!(
            book.get(slot2).unwrap().state,
            ShadowOrderState::PendingReconcile { .. }
        ));
        assert!(
            eff_amb
                .follow_up_commands
                .contains(&VenueCommand::QueryActiveOrders)
        );
    }

    #[test]
    fn pending_visibility_under_600ms_ignores_omission_and_active_report_purges_orphans() {
        let mut book = ShadowBook::new();
        let slot = SlotIdx::from_usize(99).unwrap();
        let cid1 = ClientCid::stamp_random_v4([7u8; 16]);
        let vid1 = VenueOrderId::new("tracked-1").unwrap();
        let orphan_vid = VenueOrderId::new("orphan-999").unwrap();
        let px = Price::parse_wire("1200.00").unwrap();
        let qty = BaseQty::parse_wire("0.01").unwrap();

        book.record_outbound(
            &VenueCommand::PlaceLimit {
                slot,
                client_order_id: cid1,
                side: BarSide::Buy,
                price: px,
                base_size: qty,
            },
            TsMs::from_millis(1_000),
        );
        book.apply_event(&VenueEvent::PlaceAccepted {
            slot,
            client_order_id: cid1,
            venue_order_id: vid1.clone(),
            at: TsMs::from_millis(1_000),
        });
        assert!(book.get(slot).unwrap().state.is_occupying_slot());
        assert!(book.active_slot_mask().is_active(slot));

        // Within 600 ms grace: ActiveOrdersReport omits `tracked-1` AND includes untracked `orphan-999`
        let eff = book.apply_event(&VenueEvent::ActiveOrdersReport {
            orders: vec![ObservedOrderSnapshot {
                venue_order_id: orphan_vid.clone(),
                client_order_id: None,
                side: BarSide::Buy,
                price: px,
                original_base_size: qty,
                filled_base_size: BaseQty::ZERO,
                is_active: true,
            }],
            total_account_active: 1,
            at: TsMs::from_millis(1_450),
        });
        // `tracked-1` MUST remain in PendingVisibility (no QueryOrder, no Idle reset!)
        assert!(matches!(
            book.get(slot).unwrap().state,
            ShadowOrderState::PendingVisibility { .. }
        ));
        assert!(
            !eff.follow_up_commands
                .iter()
                .any(|c| matches!(c, VenueCommand::QueryOrder { .. }))
        );
        // `orphan-999` MUST trigger immediate CancelOrder
        assert_eq!(
            eff.follow_up_commands,
            vec![VenueCommand::CancelOrder {
                slot: None,
                venue_order_id: orphan_vid,
            }]
        );
    }

    #[test]
    fn aud_002_cancel_accepted_404_on_canceling_verifies_and_recovers_fill_at_most_once() {
        let mut book = ShadowBook::new();
        let slot = SlotIdx::from_usize(95).unwrap();
        let cid = ClientCid::stamp_random_v4([11u8; 16]);
        let vid = VenueOrderId::new("v-filled-before-del").unwrap();
        let px = Price::parse_wire("1250.00").unwrap();
        let qty = BaseQty::parse_wire("0.01").unwrap();

        book.record_outbound(
            &VenueCommand::PlaceLimit {
                slot,
                client_order_id: cid,
                side: BarSide::Buy,
                price: px,
                base_size: qty,
            },
            TsMs::from_millis(1_000),
        );
        book.apply_event(&VenueEvent::PlaceAccepted {
            slot,
            client_order_id: cid,
            venue_order_id: vid.clone(),
            at: TsMs::from_millis(1_050),
        });
        book.record_outbound(
            &VenueCommand::CancelOrder {
                slot: Some(slot),
                venue_order_id: vid.clone(),
            },
            TsMs::from_millis(2_000),
        );
        assert!(matches!(
            book.get(slot).unwrap().state,
            ShadowOrderState::Canceling { .. }
        ));

        // DELETE returns HTTP 404 -> MUST NOT clear to Idle; MUST transition to PendingReconcile + emit QueryOrder & QueryBalances
        let eff_404 = book.apply_event(&VenueEvent::CancelAccepted {
            slot: Some(slot),
            venue_order_id: vid.clone(),
            was_not_found_404: true,
            at: TsMs::from_millis(2_100),
        });
        assert!(matches!(
            book.get(slot).unwrap().state,
            ShadowOrderState::PendingReconcile { .. }
        ));
        assert!(
            eff_404
                .follow_up_commands
                .contains(&VenueCommand::QueryOrder {
                    slot,
                    venue_order_id: vid.clone(),
                })
        );
        assert!(
            eff_404
                .follow_up_commands
                .contains(&VenueCommand::QueryBalances)
        );

        // QueryOrder returns filled snapshot -> emits ConfirmedFill once and frees slot
        let fill_snap = ObservedOrderSnapshot {
            venue_order_id: vid.clone(),
            client_order_id: Some(cid),
            side: BarSide::Buy,
            price: px,
            original_base_size: qty,
            filled_base_size: qty,
            is_active: false,
        };
        let eff_fill = book.apply_event(&VenueEvent::OrderFound {
            slot: Some(slot),
            snapshot: fill_snap.clone(),
            at: TsMs::from_millis(2_200),
        });
        assert_eq!(eff_fill.confirmed_fills.len(), 1);
        assert_eq!(eff_fill.confirmed_fills[0].slot, slot);
        assert!(book.get(slot).is_none());

        // Duplicate OrderFound / HistoricalLookupReport MUST NOT emit a second ConfirmedFill (`at-most-once`)
        let eff_dup = book.apply_event(&VenueEvent::OrderFound {
            slot: Some(slot),
            snapshot: fill_snap.clone(),
            at: TsMs::from_millis(2_300),
        });
        assert!(eff_dup.confirmed_fills.is_empty());

        // Partial fill canceled (`0 < filled < original`) emits PartialFillCancelled + QueryBalances (zero ConfirmedFill)
        let slot_p = SlotIdx::from_usize(96).unwrap();
        let cid_p = ClientCid::stamp_random_v4([12u8; 16]);
        let vid_p = VenueOrderId::new("v-partial-cancel").unwrap();
        book.record_outbound(
            &VenueCommand::PlaceLimit {
                slot: slot_p,
                client_order_id: cid_p,
                side: BarSide::Sell,
                price: px,
                base_size: qty,
            },
            TsMs::from_millis(3_000),
        );
        book.apply_event(&VenueEvent::PlaceAccepted {
            slot: slot_p,
            client_order_id: cid_p,
            venue_order_id: vid_p.clone(),
            at: TsMs::from_millis(3_050),
        });
        let eff_partial = book.apply_event(&VenueEvent::OrderFound {
            slot: Some(slot_p),
            snapshot: ObservedOrderSnapshot {
                venue_order_id: vid_p,
                client_order_id: Some(cid_p),
                side: BarSide::Sell,
                price: px,
                original_base_size: qty,
                filled_base_size: BaseQty::parse_wire("0.004").unwrap(),
                is_active: false,
            },
            at: TsMs::from_millis(3_200),
        });
        assert!(eff_partial.confirmed_fills.is_empty());
        assert_eq!(eff_partial.partial_fill_cancels.len(), 1);
        assert!(
            eff_partial
                .follow_up_commands
                .contains(&VenueCommand::QueryBalances)
        );
        assert!(book.get(slot_p).is_none());
    }

    #[test]
    fn aud_003_stale_order_found_does_not_clobber_reused_slot_or_cause_orphan_cleanup() {
        let mut book = ShadowBook::new();
        let slot = SlotIdx::from_usize(112).unwrap();
        let old_cid = ClientCid::stamp_random_v4([21u8; 16]);
        let old_vid = VenueOrderId::new("old-vid-112").unwrap();
        let new_cid = ClientCid::stamp_random_v4([22u8; 16]);
        let new_vid = VenueOrderId::new("new-vid-112").unwrap();
        let px = Price::parse_wire("1255.00").unwrap();
        let qty = BaseQty::parse_wire("0.01").unwrap();

        // Place & cancel old order cleanly
        book.record_outbound(
            &VenueCommand::PlaceLimit {
                slot,
                client_order_id: old_cid,
                side: BarSide::Buy,
                price: px,
                base_size: qty,
            },
            TsMs::from_millis(1_000),
        );
        book.apply_event(&VenueEvent::PlaceAccepted {
            slot,
            client_order_id: old_cid,
            venue_order_id: old_vid.clone(),
            at: TsMs::from_millis(1_050),
        });
        book.apply_event(&VenueEvent::CancelAccepted {
            slot: Some(slot),
            venue_order_id: old_vid.clone(),
            was_not_found_404: false,
            at: TsMs::from_millis(1_100),
        });
        assert!(book.get(slot).is_none());

        // Slot is reused for new active order
        book.record_outbound(
            &VenueCommand::PlaceLimit {
                slot,
                client_order_id: new_cid,
                side: BarSide::Buy,
                price: px,
                base_size: qty,
            },
            TsMs::from_millis(1_200),
        );
        book.apply_event(&VenueEvent::PlaceAccepted {
            slot,
            client_order_id: new_cid,
            venue_order_id: new_vid.clone(),
            at: TsMs::from_millis(1_250),
        });

        // Late OrderFound for old closed order arrives carrying `slot: Some(112)` -> MUST NOT clobber new_vid!
        let eff_stale = book.apply_event(&VenueEvent::OrderFound {
            slot: Some(slot),
            snapshot: ObservedOrderSnapshot {
                venue_order_id: old_vid,
                client_order_id: Some(old_cid),
                side: BarSide::Buy,
                price: px,
                original_base_size: qty,
                filled_base_size: BaseQty::ZERO,
                is_active: false,
            },
            at: TsMs::from_millis(1_300),
        });
        assert!(eff_stale.follow_up_commands.is_empty());
        assert_eq!(
            ShadowBook::extract_venue_id(&book.get(slot).unwrap().state),
            Some(&new_vid)
        );

        // ActiveOrdersReport sees `new_vid` -> MUST NOT emit orphan_cleanup CancelOrder!
        let eff_active = book.apply_event(&VenueEvent::ActiveOrdersReport {
            orders: vec![ObservedOrderSnapshot {
                venue_order_id: new_vid,
                client_order_id: Some(new_cid),
                side: BarSide::Buy,
                price: px,
                original_base_size: qty,
                filled_base_size: BaseQty::ZERO,
                is_active: true,
            }],
            total_account_active: 1,
            at: TsMs::from_millis(1_400),
        });
        assert!(
            !eff_active
                .follow_up_commands
                .iter()
                .any(|c| matches!(c, VenueCommand::CancelOrder { .. }))
        );
        assert!(matches!(
            book.get(slot).unwrap().state,
            ShadowOrderState::RestingActive { .. }
        ));
    }

    #[test]
    fn aud_005_429_and_500_on_orders_mutate_recover_without_deadlocking_sides() {
        use crate::reconciler::{CidSource, OrderReconciler};
        struct TestCid(u8);
        impl CidSource for TestCid {
            fn next_cid(&mut self) -> ClientCid {
                self.0 = self.0.wrapping_add(1);
                ClientCid::stamp_random_v4([self.0; 16])
            }
        }

        let mut rec = OrderReconciler::new();
        let mut cids = TestCid(40);
        let slot_b = SlotIdx::from_usize(98).unwrap();
        let slot_s = SlotIdx::from_usize(102).unwrap();
        let px_b = Price::parse_wire("1240.00").unwrap();
        let px_s = Price::parse_wire("1260.00").unwrap();
        let qty = BaseQty::parse_wire("0.01").unwrap();

        // 1. PlaceLimit -> 429 -> immediately frees slot to Idle after pacer backoff
        let cid_place = cids.next_cid();
        rec.shadow.record_outbound(
            &VenueCommand::PlaceLimit {
                slot: slot_b,
                client_order_id: cid_place,
                side: BarSide::Buy,
                price: px_b,
                base_size: qty,
            },
            TsMs::from_millis(1_000),
        );
        rec.on_venue_event(VenueEvent::MutationTransientFailure {
            slot: Some(slot_b),
            op: MutationOp::Place,
            client_order_id: Some(cid_place),
            venue_order_id: None,
            is_rate_limited: true,
            retry_after_ms: Some(250),
            message: "429".into(),
            at: TsMs::from_millis(1_020),
        });
        assert!(rec.shadow().get(slot_b).is_none());

        // 2. Canceling -> 500 -> restores RestingActive
        let cid_b = cids.next_cid();
        let vid_b = VenueOrderId::new("v-buy-cancel-500").unwrap();
        rec.shadow.record_outbound(
            &VenueCommand::PlaceLimit {
                slot: slot_b,
                client_order_id: cid_b,
                side: BarSide::Buy,
                price: px_b,
                base_size: qty,
            },
            TsMs::from_millis(2_000),
        );
        rec.on_venue_event(VenueEvent::PlaceAccepted {
            slot: slot_b,
            client_order_id: cid_b,
            venue_order_id: vid_b.clone(),
            at: TsMs::from_millis(2_020),
        });
        rec.shadow.record_outbound(
            &VenueCommand::CancelOrder {
                slot: Some(slot_b),
                venue_order_id: vid_b.clone(),
            },
            TsMs::from_millis(2_500),
        );
        assert!(matches!(
            rec.shadow().get(slot_b).unwrap().state,
            ShadowOrderState::Canceling { .. }
        ));
        rec.on_venue_event(VenueEvent::MutationTransientFailure {
            slot: Some(slot_b),
            op: MutationOp::Cancel,
            client_order_id: None,
            venue_order_id: Some(vid_b),
            is_rate_limited: false,
            retry_after_ms: None,
            message: "500".into(),
            at: TsMs::from_millis(2_550),
        });
        assert!(matches!(
            rec.shadow().get(slot_b).unwrap().state,
            ShadowOrderState::RestingActive { .. }
        ));

        // 3. ReplaceRejected422 -> CancelingForRepost -> CancelOrder 429 -> NeedsCancelForRepost ->
        //    blocks new PlaceLimit on Sell side AND re-emits CancelOrder after retry_after_ms!
        let cid_s = cids.next_cid();
        let vid_s = VenueOrderId::new("v-sell-422-429").unwrap();
        rec.shadow.record_outbound(
            &VenueCommand::PlaceLimit {
                slot: slot_s,
                client_order_id: cid_s,
                side: BarSide::Sell,
                price: px_s,
                base_size: qty,
            },
            TsMs::from_millis(3_000),
        );
        rec.on_venue_event(VenueEvent::PlaceAccepted {
            slot: slot_s,
            client_order_id: cid_s,
            venue_order_id: vid_s.clone(),
            at: TsMs::from_millis(3_010),
        });
        rec.on_venue_event(VenueEvent::ReplaceRejected422 {
            slot: slot_s,
            venue_order_id: vid_s.clone(),
            insufficient_funds: false,
            at: TsMs::from_millis(3_100),
        });
        rec.clear_pending_follow_ups();
        rec.on_venue_event(VenueEvent::MutationTransientFailure {
            slot: Some(slot_s),
            op: MutationOp::Cancel,
            client_order_id: None,
            venue_order_id: Some(vid_s.clone()),
            is_rate_limited: true,
            retry_after_ms: Some(300),
            message: "429".into(),
            at: TsMs::from_millis(3_200),
        });
        assert!(matches!(
            rec.shadow().get(slot_s).unwrap().state,
            ShadowOrderState::NeedsCancelForRepost { .. }
        ));
        assert!(rec.shadow().has_canceling_for_repost_on_side(BarSide::Sell));

        let other_sell = SlotIdx::from_usize(103).unwrap();
        let desired = crate::domain::DesiredBook {
            buys: [None, None],
            sells: [
                Some(crate::domain::QuoteIntent {
                    slot: other_sell,
                    bar_num: crate::domain::BarNum::new(1).unwrap(),
                    side: BarSide::Sell,
                    price: px_s,
                    base_size: qty,
                }),
                None,
            ],
        };
        // Before 3_200 + 300 = 3_500, OrdersMutate is paced off (0 mutations emitted):
        let cmds_early = rec.plan_commands(TsMs::from_millis(3_400), &desired, &mut cids);
        assert!(!cmds_early.iter().any(|c| matches!(
            c,
            VenueCommand::PlaceLimit { .. } | VenueCommand::CancelOrder { .. }
        )));
        let cmds_retry = rec.plan_commands(TsMs::from_millis(3_500), &desired, &mut cids);
        // slot_b (98) was restored from Canceling -> RestingActive on 500 and is now undesired, so it cancels first:
        assert!(matches!(
            cmds_retry.as_slice(),
            [VenueCommand::CancelOrder { slot: Some(s), .. }] if *s == slot_b
        ));
        rec.on_venue_event(VenueEvent::CancelAccepted {
            slot: Some(slot_b),
            venue_order_id: VenueOrderId::new("v-buy-cancel-500").unwrap(),
            was_not_found_404: false,
            at: TsMs::from_millis(3_520),
        });
        // Next paced tick (>= 3_500 + 112 = 3_612) emits CancelOrder for slot_s (NeedsCancelForRepost), NOT PlaceLimit on other_sell:
        let cmds_retry2 = rec.plan_commands(TsMs::from_millis(3_620), &desired, &mut cids);
        assert!(cmds_retry2.contains(&VenueCommand::CancelOrder {
            slot: Some(slot_s),
            venue_order_id: vid_s,
        }));
        assert!(
            !cmds_retry2
                .iter()
                .any(|c| matches!(c, VenueCommand::PlaceLimit { .. }))
        );
    }

    #[test]
    fn aud_007_1200ms_indexing_lag_produces_zero_duplicate_post_and_respects_reconcile_grace() {
        use crate::reconciler::{CidSource, OrderReconciler};
        struct Seq(u8);
        impl CidSource for Seq {
            fn next_cid(&mut self) -> ClientCid {
                self.0 = self.0.wrapping_add(1);
                ClientCid::stamp_random_v4([self.0; 16])
            }
        }

        let mut rec = OrderReconciler::new();
        let mut cids = Seq(70);
        let slot = SlotIdx::from_usize(99).unwrap();
        let px = Price::parse_wire("1250.00").unwrap();
        let qty = BaseQty::parse_wire("0.01").unwrap();
        let desired = crate::domain::DesiredBook {
            buys: [
                Some(crate::domain::QuoteIntent {
                    slot,
                    bar_num: crate::domain::BarNum::new(1).unwrap(),
                    side: BarSide::Buy,
                    price: px,
                    base_size: qty,
                }),
                None,
            ],
            sells: [None, None],
        };

        // Tick 1 at t=1_000 emits QueryActiveOrders + single PlaceLimit
        let cmds1 = rec.plan_commands(TsMs::from_millis(1_000), &desired, &mut cids);
        let cid1 = cmds1
            .iter()
            .find_map(|c| match c {
                VenueCommand::PlaceLimit {
                    client_order_id, ..
                } => Some(*client_order_id),
                _ => None,
            })
            .expect("expected PlaceLimit in tick 1 commands");
        let vid1 = VenueOrderId::new("v-lag-1200").unwrap();
        rec.on_venue_event(VenueEvent::PlaceAccepted {
            slot,
            client_order_id: cid1,
            venue_order_id: vid1.clone(),
            at: TsMs::from_millis(1_050),
        });

        // At t=2_250 (1_200 ms after PlaceAccepted < VISIBILITY_GRACE_MS = 1_500):
        // ActiveOrdersReport omits vid1 AND OrderNotFound404 arrives -> MUST remain PendingVisibility & emit 0 duplicate POST!
        let eff_omit = rec.on_venue_event_effect(VenueEvent::ActiveOrdersReport {
            orders: vec![],
            total_account_active: 0,
            at: TsMs::from_millis(2_250),
        });
        assert!(eff_omit.follow_up_commands.is_empty());
        let eff_404 = rec.on_venue_event_effect(VenueEvent::OrderNotFound404 {
            slot: Some(slot),
            venue_order_id: vid1.clone(),
            at: TsMs::from_millis(2_250),
        });
        assert!(eff_404.follow_up_commands.is_empty());
        let cmds_1200 = rec.plan_commands(TsMs::from_millis(2_250), &desired, &mut cids);
        assert!(
            !cmds_1200
                .iter()
                .any(|c| matches!(c, VenueCommand::PlaceLimit { .. }))
        );

        // At t=2_600 (>= 1_500 ms after 1_050), 404 transitions to PendingReconcile with since = 2_600 (NOT 1_050!)
        rec.on_venue_event(VenueEvent::OrderNotFound404 {
            slot: Some(slot),
            venue_order_id: vid1,
            at: TsMs::from_millis(2_600),
        });
        assert!(matches!(
            rec.shadow().get(slot).unwrap().state,
            ShadowOrderState::PendingReconcile { since, .. } if since == TsMs::from_millis(2_600)
        ));

        // Even after negative ActiveOrders + Historical(None) at t=3_500 (< 2_600 + 2_000), slot MUST stay PendingReconcile!
        rec.on_venue_event(VenueEvent::ActiveOrdersReport {
            orders: vec![],
            total_account_active: 0,
            at: TsMs::from_millis(3_500),
        });
        rec.on_venue_event(VenueEvent::HistoricalLookupReport {
            slot,
            client_order_id: cid1,
            found: None,
            at: TsMs::from_millis(3_500),
        });
        assert!(matches!(
            rec.shadow().get(slot).unwrap().state,
            ShadowOrderState::PendingReconcile { .. }
        ));

        // Only after >= PENDING_RECONCILE_GRACE_MS (t=4_600) with both negative reports does slot clear to Idle
        rec.on_venue_event(VenueEvent::ActiveOrdersReport {
            orders: vec![],
            total_account_active: 0,
            at: TsMs::from_millis(4_600),
        });
        rec.on_venue_event(VenueEvent::HistoricalLookupReport {
            slot,
            client_order_id: cid1,
            found: None,
            at: TsMs::from_millis(4_600),
        });
        assert!(rec.shadow().get(slot).is_none());
    }
}
