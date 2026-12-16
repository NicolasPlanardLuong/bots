//! Pure Sans-I/O venue order reconciler, shadow order book, diff planner, and rate-limit pacer.
//!
//! Traceability: `REQ-VEN-001`, `REQ-VEN-005`, `REQ-VEN-006`, `REQ-VEN-007`, `REQ-EXEC-001..005`.

pub mod diff;
pub mod pacing;
pub mod shadow;

pub use diff::{
    CidSource, DiffPlan, ReconcileMarketContext, compute_reconcile_diff,
    compute_reconcile_diff_with_context,
};
pub use pacing::FamilyPacer;
pub use shadow::{
    PartialFillCancelled, ShadowBook, ShadowEventEffect, ShadowOrder, ShadowOrderState,
};

use std::collections::VecDeque;

use crate::domain::{
    ActiveSlotMask, BalanceSnapshot, BarSide, ConfirmedFill, DesiredBook, EndpointFamily, NB_BARS,
    SlotIdx, TsMs, VenueCommand, VenueEvent,
};

/// Top-level pure Sans-I/O live order reconciler combining `ShadowBook`, `DiffPlan`, and `FamilyPacer`
/// (`REQ-VEN-005..007`, `REQ-EXEC-001..005`).
#[derive(Debug, Clone)]
pub struct OrderReconciler {
    shadow: ShadowBook,
    pacer: FamilyPacer,
    account_active_orders: usize,
    fatal_halt_reason: Option<String>,
    pending_follow_ups: VecDeque<VenueCommand>,
    buy_suspended_on_tick: bool,
    sell_suspended_on_tick: bool,
    last_active_sync_at: Option<TsMs>,
}

impl OrderReconciler {
    /// Periodic active-order + orphan purge sync interval in milliseconds (`5,000 ms`).
    pub const ACTIVE_SYNC_INTERVAL_MS: u64 = 5_000;

    /// Creates an idle `OrderReconciler` (`REQ-EXEC-001..005`).
    pub fn new() -> Self {
        Self {
            shadow: ShadowBook::new(),
            pacer: FamilyPacer::new(),
            account_active_orders: 0,
            fatal_halt_reason: None,
            pending_follow_ups: VecDeque::new(),
            buy_suspended_on_tick: false,
            sell_suspended_on_tick: false,
            last_active_sync_at: None,
        }
    }

    fn enqueue_unique_follow_up(&mut self, cmd: VenueCommand) {
        if !self.pending_follow_ups.contains(&cmd) {
            self.pending_follow_ups.push_back(cmd);
        }
    }

    /// Processes an inbound `VenueEvent`, updating shadow order lifecycles, `FamilyPacer` backoffs,
    /// fatal halt flags, and returning full `ShadowEventEffect` (`REQ-EXEC-002..005`, `AUD-014`).
    pub fn on_venue_event_effect(&mut self, event: VenueEvent) -> ShadowEventEffect {
        match &event {
            VenueEvent::RateLimited429 {
                family,
                retry_after_ms,
                at,
            } => {
                self.pacer
                    .record_rate_limited(*family, *at, *retry_after_ms);
            }
            VenueEvent::MutationTransientFailure {
                is_rate_limited,
                retry_after_ms,
                at,
                ..
            } => {
                if *is_rate_limited {
                    self.pacer.record_rate_limited(
                        EndpointFamily::OrdersMutate,
                        *at,
                        *retry_after_ms,
                    );
                }
            }
            VenueEvent::ActiveOrdersReport {
                total_account_active,
                at,
                ..
            } => {
                self.account_active_orders = *total_account_active;
                self.last_active_sync_at = Some(*at);
            }
            VenueEvent::PlaceAccepted { .. } => {
                self.account_active_orders = self.account_active_orders.saturating_add(1);
            }
            VenueEvent::CancelAccepted { .. } => {
                self.account_active_orders = self.account_active_orders.saturating_sub(1);
            }
            VenueEvent::CancelAllAccepted { .. } => {
                self.account_active_orders = 0;
            }
            VenueEvent::PlaceRejected {
                slot,
                insufficient_funds,
                ..
            }
            | VenueEvent::ReplaceRejected422 {
                slot,
                insufficient_funds,
                ..
            } => {
                if *insufficient_funds && let Some(order) = self.shadow.get(*slot) {
                    match order.side {
                        BarSide::Buy => self.buy_suspended_on_tick = true,
                        BarSide::Sell => self.sell_suspended_on_tick = true,
                    }
                }
            }
            VenueEvent::BalancesReport { .. } => {
                self.buy_suspended_on_tick = false;
                self.sell_suspended_on_tick = false;
            }
            VenueEvent::FatalError { reason, .. } if self.fatal_halt_reason.is_none() => {
                self.fatal_halt_reason = Some(reason.clone());
                self.pending_follow_ups.clear();
                self.pending_follow_ups
                    .push_back(VenueCommand::CancelAllOrders);
            }
            _ => {}
        }

        let mut effect = self.shadow.apply_event(&event);
        for cmd in effect.follow_up_commands.drain(..) {
            self.enqueue_unique_follow_up(cmd);
        }
        effect
    }

    /// Processes an inbound `VenueEvent` and returns newly confirmed full fills (`REQ-EXEC-002..005`).
    pub fn on_venue_event(&mut self, event: VenueEvent) -> Vec<ConfirmedFill> {
        self.on_venue_event_effect(event).confirmed_fills
    }

    /// Plans the next paced batch of outbound `VenueCommand`s to converge `ShadowBook` onto `desired`
    /// (`REQ-VEN-001`, `REQ-VEN-005..006`, `REQ-EXEC-001..005`).
    pub fn plan_commands(
        &mut self,
        now: TsMs,
        desired: &DesiredBook,
        cid_source: &mut dyn CidSource,
    ) -> Vec<VenueCommand> {
        self.plan_commands_with_context(now, desired, ReconcileMarketContext::default(), cid_source)
    }

    /// Plans the next paced batch of outbound `VenueCommand`s with explicit `ReconcileMarketContext` (`AUD-004`).
    pub fn plan_commands_with_context(
        &mut self,
        now: TsMs,
        desired: &DesiredBook,
        market_ctx: ReconcileMarketContext,
        cid_source: &mut dyn CidSource,
    ) -> Vec<VenueCommand> {
        let mut dispatched = Vec::new();

        // 0. On FatalHalt, halt all new placements/replacements and emit emergency CancelAllOrders (`REQ-EXEC-005`).
        if self.fatal_halt_reason.is_some() {
            if let Some(cmd) = self.pending_follow_ups.pop_front() {
                self.pacer.record_sent(cmd.endpoint_family(), now);
                dispatched.push(cmd);
            }
            return dispatched;
        }

        // 1. Check if any slot in `PendingReconcile` (past `PENDING_RECONCILE_GRACE_MS`) or
        //    `PendingVisibility` (past `VISIBILITY_GRACE_MS`) needs polling (`AUD-007`).
        let mut has_pending_reconcile = false;
        for k in 0..NB_BARS {
            let Ok(slot_idx) = SlotIdx::from_usize(k) else {
                continue;
            };
            let Some(order) = self.shadow.get(slot_idx) else {
                continue;
            };
            match &order.state {
                ShadowOrderState::PendingReconcile {
                    client_order_id,
                    since,
                    ..
                } => {
                    has_pending_reconcile = true;
                    if !ShadowBook::is_within_reconcile_grace(now, *since) {
                        let cid = *client_order_id;
                        self.enqueue_unique_follow_up(VenueCommand::QueryActiveOrders);
                        self.enqueue_unique_follow_up(VenueCommand::QueryHistoricalOrders {
                            slot: slot_idx,
                            client_order_id: cid,
                        });
                    }
                }
                ShadowOrderState::PendingVisibility {
                    venue_order_id,
                    mutated_at,
                    ..
                } if !ShadowBook::is_within_visibility_grace(now, *mutated_at) => {
                    let vid = venue_order_id.clone();
                    self.enqueue_unique_follow_up(VenueCommand::QueryOrder {
                        slot: slot_idx,
                        venue_order_id: vid,
                    });
                }
                _ => {}
            }
        }

        // Periodic active-order / fill / orphan purge sync every `5_000 ms`:
        if !has_pending_reconcile {
            let sync_due = match self.last_active_sync_at {
                None => true,
                Some(last_ts) => {
                    now.signed_delta_ms(last_ts) >= (Self::ACTIVE_SYNC_INTERVAL_MS as i128)
                }
            };
            if sync_due {
                self.enqueue_unique_follow_up(VenueCommand::QueryActiveOrders);
            }
        }

        // 2. Drain paced follow-up commands first (at most 1 command per ready EndpointFamily per tick
        //    so `FamilyPacer` enforces `>= 112 ms` spacing across every HTTP request!).
        let mut deferred = VecDeque::new();
        while let Some(cmd) = self.pending_follow_ups.pop_front() {
            let fam = cmd.endpoint_family();
            if self.pacer.can_send(fam, now) {
                self.pacer.record_sent(fam, now);
                self.shadow.record_outbound(&cmd, now);
                if matches!(cmd, VenueCommand::QueryActiveOrders) {
                    self.last_active_sync_at = Some(now);
                }
                dispatched.push(cmd);
            } else {
                deferred.push_back(cmd);
            }
        }
        self.pending_follow_ups = deferred;

        // 3. Apply per-tick `insufficient_funds` side suspension if latched (`failure_matrix`).
        let mut effective_desired = *desired;
        if self.buy_suspended_on_tick {
            effective_desired.buys = [None; crate::config::ACTIVE_ORDERS_PER_SIDE];
            self.buy_suspended_on_tick = false;
        }
        if self.sell_suspended_on_tick {
            effective_desired.sells = [None; crate::config::ACTIVE_ORDERS_PER_SIDE];
            self.sell_suspended_on_tick = false;
        }

        // 4. Compute pure reconcile diff (`CancelOrder` -> `ReplaceLimit` -> `PlaceLimit`) and
        //    dispatch paced mutation if `OrdersMutate` family is ready (`REQ-EXEC-001`, `REQ-EXEC-002`).
        if self.pacer.can_send(EndpointFamily::OrdersMutate, now) {
            let diff = compute_reconcile_diff_with_context(
                now,
                &effective_desired,
                &self.shadow,
                self.account_active_orders,
                market_ctx,
                cid_source,
            );
            if let Some(first_mut) = diff.commands.into_iter().next() {
                self.pacer.record_sent(first_mut.endpoint_family(), now);
                self.shadow.record_outbound(&first_mut, now);
                dispatched.push(first_mut);
            }
        }

        dispatched
    }

    /// Records a paced `MarketData` poll on the internal `FamilyPacer` (`REQ-VEN-006`, `REQ-EXEC-002`).
    pub fn can_poll_market_data(&self, now: TsMs) -> bool {
        self.pacer.can_send(EndpointFamily::MarketData, now)
    }

    /// Marks `MarketData` family as sent at `now` (`REQ-VEN-006`, `REQ-EXEC-002`).
    pub fn record_market_data_polled(&mut self, now: TsMs) {
        self.pacer.record_sent(EndpointFamily::MarketData, now);
    }

    /// Clears any queued follow-up commands (used after `startup_preflight` residual cleanup).
    pub fn clear_pending_follow_ups(&mut self) {
        self.pending_follow_ups.clear();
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
