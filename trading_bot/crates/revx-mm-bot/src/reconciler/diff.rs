//! Non-blocking order diff planner reconciling `DesiredBook` against `ShadowBook`.
//!
//! Traceability:
//! - `REQ-CFG-001`, `REQ-VEN-005`: Hard ceiling `<= 2` per side (`<= 4` total) and `< 296` account open orders.
//! - `REQ-VEN-001`, `REQ-EXEC-001`: Cancel-first ordering, idempotent keep, `PUT` replace, `POST` place, fresh UUID v4 `ClientCid`.
//! - `REQ-EXEC-003`, `REQ-EXEC-005`: Suppresses duplicate mutations on `CancelingForRepost` and `PendingReconcile` slots.

use crate::config::{ACTIVE_ORDERS_PER_SIDE, MAX_STRATEGY_ACTIVE_ORDERS, MAX_TOTAL_ACTIVE_ORDERS};
use crate::domain::{
    BarSide, BaseQty, ClientCid, DesiredBook, FixedDecimal, NB_BARS, QuoteIntent, SlotIdx, TsMs,
    VenueCommand,
};
use crate::reconciler::shadow::{ShadowBook, ShadowOrderState};

/// Returns `true` iff `new_qty` differs from `old_qty` by less than `1%` (`|q_new - q_old| / q_old < 0.01`)
/// using checked `FixedDecimal` comparison (`REQ-EXEC-001` anti-churn guard).
pub fn is_sub_1pct_size_change(old_qty: BaseQty, new_qty: BaseQty) -> bool {
    if old_qty.is_zero() {
        return new_qty.is_zero();
    }
    let diff = if new_qty >= old_qty {
        new_qty.checked_sub(old_qty)
    } else {
        old_qty.checked_sub(new_qty)
    };
    let Ok(diff_qty) = diff else {
        return false;
    };
    if let Ok(one_pct) = FixedDecimal::from_raw(1, 2)
        && let Ok(threshold) = old_qty.as_decimal().checked_mul(one_pct)
    {
        return diff_qty.as_decimal() < threshold;
    }
    let old_f = old_qty.as_decimal().to_f64();
    let diff_f = diff_qty.as_decimal().to_f64();
    old_f > 0.0 && (diff_f / old_f) < 0.01
}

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
    _now: TsMs,
    desired: &DesiredBook,
    shadow: &ShadowBook,
    account_active_orders: usize,
    cid_source: &mut dyn CidSource,
) -> DiffPlan {
    // Build fast O(1) lookup table of desired intents by slot index.
    let mut desired_by_slot: [Option<QuoteIntent>; NB_BARS] = [None; NB_BARS];
    let mut desired_list: [Option<QuoteIntent>; 4] = [None; 4];
    let mut n_desired = 0usize;

    for intent in desired.buys.iter().flatten() {
        desired_by_slot[intent.slot.as_usize()] = Some(*intent);
        if n_desired < 4 {
            desired_list[n_desired] = Some(*intent);
            n_desired += 1;
        }
    }
    for intent in desired.sells.iter().flatten() {
        desired_by_slot[intent.slot.as_usize()] = Some(*intent);
        if n_desired < 4 {
            desired_list[n_desired] = Some(*intent);
            n_desired += 1;
        }
    }

    let mut cancel_cmds = Vec::new();
    let mut replace_cmds = Vec::new();
    let mut place_cmds = Vec::new();

    // 1. Scan all currently occupied shadow slots:
    //    - Cancel stale slots (or side-flipped slots) first (`REQ-EXEC-001`).
    //    - Keep idempotent `RestingActive` / `PendingVisibility` slots (`0` REST calls).
    //    - Replace (`PUT`) `RestingActive` slots with same side, `filled_base == 0`, and changed price/size.
    for (k, maybe_order) in shadow.slots().iter().enumerate() {
        let Some(order) = maybe_order else {
            continue;
        };
        let Ok(slot_idx) = SlotIdx::from_usize(k) else {
            continue;
        };

        let target = desired_by_slot[k];
        match &order.state {
            ShadowOrderState::Idle => {}
            ShadowOrderState::Canceling { .. }
            | ShadowOrderState::CancelingForRepost { .. }
            | ShadowOrderState::PendingReconcile { .. } => {
                // Already in flight; never emit duplicate cancel/replace/place (`REQ-EXEC-003`, `REQ-EXEC-005`).
            }
            ShadowOrderState::PendingVisibility { venue_order_id, .. } => {
                match target {
                    None => {
                        cancel_cmds.push(VenueCommand::CancelOrder {
                            slot: Some(slot_idx),
                            venue_order_id: venue_order_id.clone(),
                        });
                    }
                    Some(intent) if intent.side != order.side => {
                        cancel_cmds.push(VenueCommand::CancelOrder {
                            slot: Some(slot_idx),
                            venue_order_id: venue_order_id.clone(),
                        });
                    }
                    Some(_) => {
                        // Keep while in `600 ms` `PendingVisibility` (wait until `RestingActive` before `PUT`).
                    }
                }
            }
            ShadowOrderState::RestingActive { venue_order_id, .. } => match target {
                None => {
                    cancel_cmds.push(VenueCommand::CancelOrder {
                        slot: Some(slot_idx),
                        venue_order_id: venue_order_id.clone(),
                    });
                }
                Some(intent) if intent.side != order.side => {
                    cancel_cmds.push(VenueCommand::CancelOrder {
                        slot: Some(slot_idx),
                        venue_order_id: venue_order_id.clone(),
                    });
                }
                Some(intent) => {
                    let size_unchanged_or_sub_1pct = intent.base_size == order.base_size
                        || (intent.price == order.price
                            && is_sub_1pct_size_change(order.base_size, intent.base_size));
                    if intent.price == order.price && size_unchanged_or_sub_1pct {
                        // Idempotent Keep (`0` REST calls; suppresses PUT churn on < 1% size noise) (`REQ-EXEC-001`).
                    } else if order.filled_base.is_zero() {
                        // In-place `PUT /1.0/orders/{id}` with fresh UUID v4 `ClientCid` (`REQ-EXEC-001`, `REQ-EXEC-003`).
                        replace_cmds.push(VenueCommand::ReplaceLimit {
                            slot: slot_idx,
                            target_venue_order_id: venue_order_id.clone(),
                            new_client_order_id: cid_source.next_cid(),
                            price: intent.price,
                            base_size: intent.base_size,
                        });
                    } else {
                        // Known partial fill (`filled_base > 0`): `PUT` would fail with `422`, so cancel directly (`REQ-VEN-007`).
                        cancel_cmds.push(VenueCommand::CancelOrder {
                            slot: Some(slot_idx),
                            venue_order_id: venue_order_id.clone(),
                        });
                    }
                }
            },
        }
    }

    // 2. Plan new `PlaceLimit` (`POST /1.0/orders`) on `Idle` desired slots respecting:
    //    - `<= 2` non-Idle orders per side (counting PendingVisibility, RestingActive, Canceling, CancelingForRepost, PendingReconcile),
    //    - Zero `PlaceLimit` on a side while any `CancelingForRepost` on that side has not confirmed closure,
    //    - `< 4` strategy orders total and `< 296` account active orders (`REQ-CFG-001`, `REQ-VEN-005`, `REQ-EXEC-001`, `REQ-EXEC-003`).
    let mut projected_buy = shadow.occupied_count_for_side(BarSide::Buy);
    let mut projected_sell = shadow.occupied_count_for_side(BarSide::Sell);
    let mut projected_occupied = shadow.occupied_count();
    let mut projected_account = account_active_orders;
    let buy_repost_blocking = shadow.has_canceling_for_repost_on_side(BarSide::Buy);
    let sell_repost_blocking = shadow.has_canceling_for_repost_on_side(BarSide::Sell);

    for intent in desired_list.iter().flatten() {
        let is_idle = match shadow.get(intent.slot) {
            None => true,
            Some(o) => !o.state.is_occupying_slot(),
        };
        if !is_idle {
            continue;
        }
        let side_blocked = match intent.side {
            BarSide::Buy => buy_repost_blocking || projected_buy >= ACTIVE_ORDERS_PER_SIDE,
            BarSide::Sell => sell_repost_blocking || projected_sell >= ACTIVE_ORDERS_PER_SIDE,
        };
        if side_blocked {
            continue;
        }
        if projected_occupied >= DiffPlan::STRATEGY_CAP
            || projected_account >= DiffPlan::ACCOUNT_CAP
        {
            break;
        }
        place_cmds.push(VenueCommand::PlaceLimit {
            slot: intent.slot,
            client_order_id: cid_source.next_cid(),
            side: intent.side,
            price: intent.price,
            base_size: intent.base_size,
        });
        match intent.side {
            BarSide::Buy => projected_buy += 1,
            BarSide::Sell => projected_sell += 1,
        }
        projected_occupied += 1;
        projected_account += 1;
    }

    let mut commands =
        Vec::with_capacity(cancel_cmds.len() + replace_cmds.len() + place_cmds.len());
    commands.extend(cancel_cmds);
    commands.extend(replace_cmds);
    commands.extend(place_cmds);

    DiffPlan { commands }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::{
        BarNum, BarSide, BaseQty, ObservedOrderSnapshot, Price, VenueEvent, VenueOrderId,
    };

    struct SeqCid(u8);
    impl CidSource for SeqCid {
        fn next_cid(&mut self) -> ClientCid {
            self.0 = self.0.wrapping_add(1);
            ClientCid::stamp_random_v4([self.0; 16])
        }
    }

    #[test]
    fn reconcile_diff_orders_cancels_before_replaces_before_places_and_enforces_296_cap() {
        let mut shadow = ShadowBook::new();
        let mut cids = SeqCid(0);

        let stale_slot = SlotIdx::from_usize(50).unwrap();
        let keep_slot = SlotIdx::from_usize(99).unwrap();
        let replace_slot = SlotIdx::from_usize(100).unwrap();
        let new_slot = SlotIdx::from_usize(101).unwrap();

        // Populate 3 resting active orders: stale(50), keep(99), replace(100)
        for (s, vid_str, px_str, side) in [
            (stale_slot, "v-stale", "95", BarSide::Buy),
            (keep_slot, "v-keep", "99", BarSide::Buy),
            (replace_slot, "v-rep", "101", BarSide::Sell),
        ] {
            let cid = cids.next_cid();
            let vid = VenueOrderId::new(vid_str).unwrap();
            let px = Price::parse_wire(px_str).unwrap();
            let qty = BaseQty::parse_wire("1").unwrap();
            shadow.record_outbound(
                &VenueCommand::PlaceLimit {
                    slot: s,
                    client_order_id: cid,
                    side,
                    price: px,
                    base_size: qty,
                },
                TsMs::from_millis(1_000),
            );
            shadow.apply_event(&VenueEvent::OrderFound {
                slot: Some(s),
                snapshot: ObservedOrderSnapshot {
                    venue_order_id: vid,
                    client_order_id: Some(cid),
                    side,
                    price: px,
                    original_base_size: qty,
                    filled_base_size: BaseQty::ZERO,
                    is_active: true,
                },
                at: TsMs::from_millis(2_000),
            });
        }

        let desired = DesiredBook {
            buys: [
                Some(QuoteIntent {
                    slot: keep_slot,
                    bar_num: BarNum::new(1).unwrap(),
                    side: BarSide::Buy,
                    price: Price::parse_wire("99").unwrap(),
                    base_size: BaseQty::parse_wire("1").unwrap(),
                }),
                None,
            ],
            sells: [
                Some(QuoteIntent {
                    slot: replace_slot,
                    bar_num: BarNum::new(2).unwrap(),
                    side: BarSide::Sell,
                    price: Price::parse_wire("102").unwrap(),
                    base_size: BaseQty::parse_wire("1").unwrap(),
                }),
                Some(QuoteIntent {
                    slot: new_slot,
                    bar_num: BarNum::new(3).unwrap(),
                    side: BarSide::Sell,
                    price: Price::parse_wire("103").unwrap(),
                    base_size: BaseQty::parse_wire("1").unwrap(),
                }),
            ],
        };

        let plan =
            compute_reconcile_diff(TsMs::from_millis(3_000), &desired, &shadow, 10, &mut cids);
        // keep_slot emits 0 REST calls; remaining 3 are ordered Cancel -> Replace -> Place (`REQ-EXEC-001`):
        assert_eq!(plan.commands.len(), 3);
        assert!(matches!(plan.commands[0], VenueCommand::CancelOrder { .. }));
        assert!(matches!(
            plan.commands[1],
            VenueCommand::ReplaceLimit { .. }
        ));
        assert!(matches!(plan.commands[2], VenueCommand::PlaceLimit { .. }));

        // At account open order cap >= 296, new POST placements are blocked (`REQ-VEN-005`):
        let capped =
            compute_reconcile_diff(TsMs::from_millis(3_000), &desired, &shadow, 296, &mut cids);
        assert!(
            !capped
                .commands
                .iter()
                .any(|c| matches!(c, VenueCommand::PlaceLimit { .. }))
        );
    }

    #[test]
    fn anti_churn_sub_1pct_put_and_canceling_for_repost_blocks_side_place() {
        let mut shadow = ShadowBook::new();
        let mut cids = SeqCid(10);

        let buy_slot = SlotIdx::from_usize(99).unwrap();
        let buy_slot_2 = SlotIdx::from_usize(98).unwrap();
        let sell_slot = SlotIdx::from_usize(100).unwrap();

        let cid_b = cids.next_cid();
        let vid_b = VenueOrderId::new("v-buy").unwrap();
        let px_b = Price::parse_wire("1250.00").unwrap();
        let qty_b = BaseQty::parse_wire("0.01000000").unwrap();
        shadow.record_outbound(
            &VenueCommand::PlaceLimit {
                slot: buy_slot,
                client_order_id: cid_b,
                side: BarSide::Buy,
                price: px_b,
                base_size: qty_b,
            },
            TsMs::from_millis(1_000),
        );
        shadow.apply_event(&VenueEvent::OrderFound {
            slot: Some(buy_slot),
            snapshot: ObservedOrderSnapshot {
                venue_order_id: vid_b,
                client_order_id: Some(cid_b),
                side: BarSide::Buy,
                price: px_b,
                original_base_size: qty_b,
                filled_base_size: BaseQty::ZERO,
                is_active: true,
            },
            at: TsMs::from_millis(1_100),
        });

        let cid_s = cids.next_cid();
        let vid_s = VenueOrderId::new("v-sell").unwrap();
        let px_s = Price::parse_wire("1260.00").unwrap();
        let qty_s = BaseQty::parse_wire("0.01000000").unwrap();
        shadow.record_outbound(
            &VenueCommand::PlaceLimit {
                slot: sell_slot,
                client_order_id: cid_s,
                side: BarSide::Sell,
                price: px_s,
                base_size: qty_s,
            },
            TsMs::from_millis(1_000),
        );
        shadow.apply_event(&VenueEvent::PlaceAccepted {
            slot: sell_slot,
            client_order_id: cid_s,
            venue_order_id: vid_s.clone(),
            at: TsMs::from_millis(1_050),
        });
        // Put Sell slot into CancelingForRepost via 422
        shadow.apply_event(&VenueEvent::ReplaceRejected422 {
            slot: sell_slot,
            venue_order_id: vid_s,
            insufficient_funds: false,
            at: TsMs::from_millis(1_200),
        });

        // 1. Buy slot has same price and +0.5% size change -> MUST emit 0 ReplaceLimit!
        // 2. Sell side has CancelingForRepost on slot 100 -> MUST emit 0 PlaceLimit on slot 101!
        let sell_slot_2 = SlotIdx::from_usize(101).unwrap();
        let desired = DesiredBook {
            buys: [
                Some(QuoteIntent {
                    slot: buy_slot,
                    bar_num: BarNum::new(1).unwrap(),
                    side: BarSide::Buy,
                    price: px_b,
                    base_size: BaseQty::parse_wire("0.01005000").unwrap(), // +0.5% < 1%
                }),
                Some(QuoteIntent {
                    slot: buy_slot_2,
                    bar_num: BarNum::new(2).unwrap(),
                    side: BarSide::Buy,
                    price: Price::parse_wire("1249.00").unwrap(),
                    base_size: qty_b,
                }),
            ],
            sells: [
                Some(QuoteIntent {
                    slot: sell_slot_2,
                    bar_num: BarNum::new(1).unwrap(),
                    side: BarSide::Sell,
                    price: px_s,
                    base_size: qty_s,
                }),
                None,
            ],
        };

        let plan =
            compute_reconcile_diff(TsMs::from_millis(1_300), &desired, &shadow, 2, &mut cids);
        // Only buy_slot_2 PlaceLimit should be emitted (no PUT on buy_slot, no POST on sell_slot_2!)
        assert_eq!(plan.commands.len(), 1);
        assert!(matches!(
            plan.commands[0],
            VenueCommand::PlaceLimit { slot, .. } if slot == buy_slot_2
        ));
    }
}
