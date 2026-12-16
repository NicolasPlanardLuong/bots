//! Non-blocking order diff planner reconciling `DesiredBook` against `ShadowBook`.
//!
//! Traceability:
//! - `REQ-CFG-001`, `REQ-VEN-005`: Hard ceiling `<= 2` per side (`<= 4` total) and `< 296` account open orders.
//! - `REQ-VEN-001`, `REQ-EXEC-001`: Cancel-first ordering, idempotent keep, `PUT` price hysteresis (`>= 2` ticks & `>= 1.0 bps`) + `2_000 ms` dwell, `POST` place, fresh UUID v4 `ClientCid`.
//! - `REQ-EXEC-002`, `REQ-EXEC-003`, `REQ-EXEC-005`: Re-emits `CancelOrder` on `NeedsCancelForRepost`, suppresses duplicate mutations on `Canceling`/`CancelingForRepost`/`PendingReconcile`.

use crate::config::{
    ACTIVE_ORDERS_PER_SIDE, MAX_STRATEGY_ACTIVE_ORDERS, MAX_TOTAL_ACTIVE_ORDERS,
    MIN_QUOTE_DWELL_MS, MIN_REPLACE_PRICE_DIFF_BPS, MIN_REPLACE_PRICE_DIFF_TICKS,
};
use crate::domain::{
    BarSide, BaseQty, ClientCid, DesiredBook, FixedDecimal, NB_BARS, Price, QuoteIntent, SlotIdx,
    TsMs, VenueCommand,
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

/// Optional market BBO and tick precision context enabling price-tick hysteresis and BBO-cross bypass (`AUD-004`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ReconcileMarketContext {
    /// Venue `price_step` for `MIN_REPLACE_PRICE_DIFF_TICKS` hysteresis.
    pub price_step: Option<Price>,
    /// Current best bid for `Sell` BBO-cross safety bypass.
    pub best_bid: Option<Price>,
    /// Current best ask for `Buy` BBO-cross safety bypass.
    pub best_ask: Option<Price>,
}

/// Returns `true` iff `new_price` differs from `old_price` by at least BOTH `MIN_REPLACE_PRICE_DIFF_TICKS * price_step`
/// (when `price_step` is known) AND `MIN_REPLACE_PRICE_DIFF_BPS` (`1.0 bp`) (`REQ-EXEC-001`, `AUD-004`).
pub fn is_significant_price_change(
    old_price: Price,
    new_price: Price,
    price_step: Option<Price>,
) -> bool {
    if old_price == new_price {
        return false;
    }
    let old_dec = old_price.as_decimal();
    let new_dec = new_price.as_decimal();
    let diff_dec = if new_dec >= old_dec {
        new_dec.checked_sub(old_dec)
    } else {
        old_dec.checked_sub(new_dec)
    };
    let Ok(diff) = diff_dec else {
        return false;
    };
    if let Some(step) = price_step {
        let ticks_factor = FixedDecimal::from_raw(u128::from(MIN_REPLACE_PRICE_DIFF_TICKS), 0)
            .unwrap_or(FixedDecimal::ZERO);
        if let Ok(min_tick_diff) = step.as_decimal().checked_mul(ticks_factor)
            && diff < min_tick_diff
        {
            return false;
        }
    }
    let old_f = old_dec.to_f64();
    let diff_f = diff.to_f64();
    old_f > 0.0 && ((diff_f / old_f) * 10_000.0) >= MIN_REPLACE_PRICE_DIFF_BPS
}

/// Computes the pure non-blocking `DiffPlan` reconciling `desired` against `shadow` (`REQ-VEN-001`, `REQ-VEN-005`, `REQ-EXEC-001`).
pub fn compute_reconcile_diff(
    now: TsMs,
    desired: &DesiredBook,
    shadow: &ShadowBook,
    account_active_orders: usize,
    cid_source: &mut dyn CidSource,
) -> DiffPlan {
    compute_reconcile_diff_with_context(
        now,
        desired,
        shadow,
        account_active_orders,
        ReconcileMarketContext::default(),
        cid_source,
    )
}

/// Computes the pure non-blocking `DiffPlan` with explicit `price_step` and BBO hysteresis context (`AUD-004`).
pub fn compute_reconcile_diff_with_context(
    now: TsMs,
    desired: &DesiredBook,
    shadow: &ShadowBook,
    account_active_orders: usize,
    market_ctx: ReconcileMarketContext,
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
            ShadowOrderState::NeedsCancelForRepost { venue_order_id, .. } => {
                // Retry cancel after 429/Transient recovery (`AUD-005`).
                cancel_cmds.push(VenueCommand::CancelOrder {
                    slot: Some(slot_idx),
                    venue_order_id: venue_order_id.clone(),
                });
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
                        // Keep while in `1_500 ms` `PendingVisibility` (wait until `RestingActive` before `PUT`).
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
                    let touches_or_crosses_bbo = match order.side {
                        BarSide::Buy => market_ctx.best_ask.is_some_and(|ask| order.price >= ask),
                        BarSide::Sell => market_ctx.best_bid.is_some_and(|bid| order.price <= bid),
                    };
                    let dwell_satisfied =
                        now.signed_delta_ms(order.mutated_at) >= (MIN_QUOTE_DWELL_MS as i128);
                    let price_changed_sig = is_significant_price_change(
                        order.price,
                        intent.price,
                        market_ctx.price_step,
                    );
                    let size_changed_sig =
                        !is_sub_1pct_size_change(order.base_size, intent.base_size);

                    let should_mutate = if touches_or_crosses_bbo {
                        intent.price != order.price || intent.base_size != order.base_size
                    } else {
                        dwell_satisfied && (price_changed_sig || size_changed_sig)
                    };

                    if !should_mutate {
                        // Idempotent Keep (`0` REST calls; dwell + price/size hysteresis suppresses PUT churn, `AUD-004`).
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

    #[test]
    fn aud_004_1cent_oscillation_emits_zero_puts_and_dwell_blocks_early_replace_except_bbo_cross() {
        let mut shadow = ShadowBook::new();
        let mut cids = SeqCid(90);
        let slot = SlotIdx::from_usize(198).unwrap();
        let cid = cids.next_cid();
        let vid = VenueOrderId::new("v-churn-test").unwrap();
        let px_init = Price::parse_wire("1220.00").unwrap();
        let qty = BaseQty::parse_wire("0.01000000").unwrap();
        let step = Price::parse_wire("0.01").unwrap();

        shadow.record_outbound(
            &VenueCommand::PlaceLimit {
                slot,
                client_order_id: cid,
                side: BarSide::Buy,
                price: px_init,
                base_size: qty,
            },
            TsMs::from_millis(1_000),
        );
        shadow.apply_event(&VenueEvent::OrderFound {
            slot: Some(slot),
            snapshot: ObservedOrderSnapshot {
                venue_order_id: vid,
                client_order_id: Some(cid),
                side: BarSide::Buy,
                price: px_init,
                original_base_size: qty,
                filled_base_size: BaseQty::ZERO,
                is_active: true,
            },
            at: TsMs::from_millis(1_100),
        });

        let market_ctx = ReconcileMarketContext {
            price_step: Some(step),
            best_bid: Some(Price::parse_wire("1240.00").unwrap()),
            best_ask: Some(Price::parse_wire("1241.00").unwrap()),
        };

        // 1. 100 ticks of +/- 0.01 (1 tick < 2 ticks & ~0.08 bps < 1.0 bps) -> MUST emit ZERO ReplaceLimit!
        for i in 0..100u64 {
            let p_str = if i % 2 == 0 { "1220.01" } else { "1219.99" };
            let desired = DesiredBook {
                buys: [
                    Some(QuoteIntent {
                        slot,
                        bar_num: BarNum::new(2).unwrap(),
                        side: BarSide::Buy,
                        price: Price::parse_wire(p_str).unwrap(),
                        base_size: qty,
                    }),
                    None,
                ],
                sells: [None, None],
            };
            let plan = compute_reconcile_diff_with_context(
                TsMs::from_millis(5_000 + i * 250),
                &desired,
                &shadow,
                1,
                market_ctx,
                &mut cids,
            );
            assert!(
                plan.commands.is_empty(),
                "expected 0 PUTs on 1-cent noise at tick {i}, got {:?}",
                plan.commands
            );
        }

        // 2. Large price move (1220.00 -> 1225.00) BEFORE dwell (1_999 ms after 1_000) -> 0 PUTs
        let desired_big = DesiredBook {
            buys: [
                Some(QuoteIntent {
                    slot,
                    bar_num: BarNum::new(2).unwrap(),
                    side: BarSide::Buy,
                    price: Price::parse_wire("1225.00").unwrap(),
                    base_size: qty,
                }),
                None,
            ],
            sells: [None, None],
        };
        let early_plan = compute_reconcile_diff_with_context(
            TsMs::from_millis(2_999),
            &desired_big,
            &shadow,
            1,
            market_ctx,
            &mut cids,
        );
        assert!(early_plan.commands.is_empty());

        // 3. After dwell (>= 3_000 ms), significant move (>= 2 ticks AND >= 1.0 bps) emits ReplaceLimit
        let late_plan = compute_reconcile_diff_with_context(
            TsMs::from_millis(3_000),
            &desired_big,
            &shadow,
            1,
            market_ctx,
            &mut cids,
        );
        assert!(matches!(
            late_plan.commands.as_slice(),
            [VenueCommand::ReplaceLimit { .. }]
        ));

        // 4. BBO cross risk bypasses dwell immediately (resting 1220.00 >= ask 1220.00)
        let cross_ctx = ReconcileMarketContext {
            price_step: Some(step),
            best_bid: Some(Price::parse_wire("1219.50").unwrap()),
            best_ask: Some(Price::parse_wire("1220.00").unwrap()),
        };
        let desired_safe = DesiredBook {
            buys: [
                Some(QuoteIntent {
                    slot,
                    bar_num: BarNum::new(2).unwrap(),
                    side: BarSide::Buy,
                    price: Price::parse_wire("1219.00").unwrap(),
                    base_size: qty,
                }),
                None,
            ],
            sells: [None, None],
        };
        let urgent_plan = compute_reconcile_diff_with_context(
            TsMs::from_millis(1_500),
            &desired_safe,
            &shadow,
            1,
            cross_ctx,
            &mut cids,
        );
        assert!(matches!(
            urgent_plan.commands.as_slice(),
            [VenueCommand::ReplaceLimit { .. }]
        ));
    }
}
