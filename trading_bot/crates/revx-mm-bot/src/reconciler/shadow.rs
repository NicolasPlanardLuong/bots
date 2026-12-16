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
    ActiveSlotMask, BalanceSnapshot, BarSide, BaseQty, ClientCid, ConfirmedFill, NB_BARS,
    ObservedOrderSnapshot, Price, QuoteAmount, SlotIdx, TsMs, VenueCommand, VenueEvent,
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
                    order.price = *price;
                    order.base_size = *base_size;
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
                    if !matches!(order.state, ShadowOrderState::CancelingForRepost { .. }) {
                        order.state = ShadowOrderState::Canceling {
                            venue_order_id: venue_order_id.clone(),
                            client_order_id: cid,
                            requested_at: now,
                        };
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
            | ShadowOrderState::CancelingForRepost { venue_order_id, .. } => Some(venue_order_id),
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
                && Self::extract_cid(&order.state) == Some(cid)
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

    /// Returns `true` iff any slot on `side` is currently awaiting `CancelingForRepost` closure (`REQ-EXEC-003`).
    pub fn has_canceling_for_repost_on_side(&self, side: BarSide) -> bool {
        self.slots.iter().any(|entry| {
            entry.as_ref().is_some_and(|o| {
                o.side == side && matches!(o.state, ShadowOrderState::CancelingForRepost { .. })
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

        let is_full_fill =
            !snap.original_base_size.is_zero() && snap.filled_base_size >= snap.original_base_size;

        if is_full_fill {
            effect.confirmed_fills.push(ConfirmedFill {
                slot: slot_idx,
                side: snap.side,
                price: snap.price,
                base_size: snap.filled_base_size,
                ts: at,
            });
            self.slots[k] = None;
            return;
        }

        if snap.is_active {
            let cid = snap
                .client_order_id
                .or_else(|| Self::extract_cid(&order.state))
                .unwrap_or_else(|| ClientCid::stamp_random_v4([0u8; 16]));
            match &order.state {
                ShadowOrderState::Canceling { .. }
                | ShadowOrderState::CancelingForRepost { .. } => {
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
            // Closed (canceled or expired without full fill); clear slot to Idle and refresh balances if partially filled.
            if !order.filled_base.is_zero() {
                effect.follow_up_commands.push(VenueCommand::QueryBalances);
            }
            self.slots[k] = None;
        }
    }

    /// Applies an inbound `VenueEvent` to the shadow state machine (`REQ-VEN-007`, `REQ-EXEC-003..005`).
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
                    let cid = Self::extract_cid(&order.state)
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
                at: _,
            } => {
                let resolved_slot = (*slot).or_else(|| self.find_slot_by_venue_id(venue_order_id));
                if let Some(slot_idx) = resolved_slot {
                    let k = slot_idx.as_usize();
                    if let Some(order) = &self.slots[k] {
                        let was_repost =
                            matches!(order.state, ShadowOrderState::CancelingForRepost { .. });
                        if was_repost {
                            // Query final order state before clearing if not yet queried, or query balances to sync fill delta.
                            effect.follow_up_commands.push(VenueCommand::QueryOrder {
                                slot: slot_idx,
                                venue_order_id: venue_order_id.clone(),
                            });
                            effect.follow_up_commands.push(VenueCommand::QueryBalances);
                        }
                    }
                    self.slots[k] = None;
                }
            }

            VenueEvent::CancelAllAccepted { at: _ } => {
                self.slots = [const { None }; NB_BARS];
            }

            VenueEvent::OrderFound { slot, snapshot, at } => {
                let resolved = (*slot)
                    .or_else(|| self.find_slot_by_venue_id(&snapshot.venue_order_id))
                    .or_else(|| {
                        snapshot
                            .client_order_id
                            .and_then(|c| self.find_slot_by_cid(c))
                    });
                if let Some(slot_idx) = resolved {
                    self.apply_snapshot_to_slot(slot_idx, snapshot, *at, &mut effect);
                } else if !snapshot.original_base_size.is_zero()
                    && snapshot.filled_base_size >= snapshot.original_base_size
                    && let Some(explicit_slot) = *slot
                {
                    // Order already cleared by CancelAccepted (e.g. 404 on DELETE after full fill): emit ConfirmedFill!
                    effect.confirmed_fills.push(ConfirmedFill {
                        slot: explicit_slot,
                        side: snapshot.side,
                        price: snapshot.price,
                        base_size: snapshot.filled_base_size,
                        ts: *at,
                    });
                }
            }

            VenueEvent::OrderNotFound404 {
                slot,
                venue_order_id,
                at,
            } => {
                let resolved = (*slot).or_else(|| self.find_slot_by_venue_id(venue_order_id));
                if let Some(slot_idx) = resolved {
                    let k = slot_idx.as_usize();
                    if let Some(order) = self.slots[k].as_mut() {
                        match &order.state {
                            ShadowOrderState::PendingVisibility { mutated_at, .. }
                                if Self::is_within_visibility_grace(*at, *mutated_at) =>
                            {
                                // Ignore transient 404 within 600 ms visibility grace window (`REQ-EXEC-004`).
                            }
                            ShadowOrderState::PendingReconcile {
                                client_order_id,
                                since,
                                ..
                            } => {
                                if !Self::is_within_visibility_grace(*at, *since) {
                                    let cid = *client_order_id;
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
                            }
                            ShadowOrderState::PendingVisibility {
                                client_order_id,
                                venue_order_id: vid,
                                mutated_at,
                            } => {
                                let cid = *client_order_id;
                                let last_vid = vid.clone();
                                let since = *mutated_at;
                                order.state = ShadowOrderState::PendingReconcile {
                                    client_order_id: cid,
                                    last_known_venue_order_id: Some(last_vid),
                                    since,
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
                            ShadowOrderState::Canceling { .. }
                            | ShadowOrderState::CancelingForRepost { .. } => {
                                self.slots[k] = None;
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
                        // Active order on `pair.symbol_dash()` untracked by `ShadowBook`: immediately cancel orphan!
                        effect.follow_up_commands.push(VenueCommand::CancelOrder {
                            slot: None,
                            venue_order_id: snap.venue_order_id.clone(),
                        });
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
                                && snap.client_order_id == Self::extract_cid(&order.state))
                    });
                    if seen_in_active {
                        continue;
                    }
                    let mut clear_slot = false;
                    match &mut order.state {
                        ShadowOrderState::PendingVisibility { mutated_at, .. }
                            if Self::is_within_visibility_grace(*at, *mutated_at) =>
                        {
                            // Still within 600 ms grace (`REQ-EXEC-004`): ignore absence from ActiveOrdersReport.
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
                        } if !Self::is_within_visibility_grace(*at, *since) => {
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
                        if self.slots[k].is_some() {
                            self.apply_snapshot_to_slot(*slot, snap, *at, &mut effect);
                        } else if !snap.original_base_size.is_zero()
                            && snap.filled_base_size >= snap.original_base_size
                        {
                            effect.confirmed_fills.push(ConfirmedFill {
                                slot: *slot,
                                side: snap.side,
                                price: snap.price,
                                base_size: snap.filled_base_size,
                                ts: *at,
                            });
                        }
                    }
                    None => {
                        // Only clear `PendingReconcile` after BOTH 600 ms grace elapsed AND absence confirmed
                        // in BOTH `active_orders` and `historical_orders` (`REQ-EXEC-004`, `REQ-EXEC-005`).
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
                            && !Self::is_within_visibility_grace(*at, *since)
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

            VenueEvent::BalancesReport { .. }
            | VenueEvent::RateLimited429 { .. }
            | VenueEvent::TransientReadError { .. }
            | VenueEvent::FatalError { .. } => {}
        }

        effect
    }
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
}
