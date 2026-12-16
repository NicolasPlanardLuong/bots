//! Non-blocking live orchestration shell driving `StrategyEngine` + `OrderReconciler` over `VenuePort`.
//!
//! Traceability:
//! - `REQ-SIM-001`: Invokes the exact shared `StrategyEngine` from `crate::core::engine`.
//! - `REQ-VEN-005..007`, `REQ-EXEC-001..005`: Startup open-order preflight (`< 296`), `9 req/s` paced
//!   command execution, `422` cancel-fallback, `429` per-family backoff, `600 ms` visibility grace,
//!   `AmbiguousExecution` deduplication, and `Fatal` `cancel_all_orders()` kill-switch.

use std::fmt;
use std::future::Future;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use revx_client::ClientOrderId;
use tracing::{error, info, warn};

use crate::config::{
    CLIENT_MIN_INTERVAL_MS, DEFAULT_RETRY_AFTER_MS, LiveRunConfig, MAX_TOTAL_ACTIVE_ORDERS,
};
use crate::core::{
    EngineError, StrategyEngine, TickStepInput, compute_base_inventory_fraction,
    effective_grid_step_ln, inventory_skew_ln,
};
use crate::domain::{
    BalanceSnapshot, BarSide, BaseQty, BookTick, ClientCid, ConfirmedFill, DesiredBook,
    EndpointFamily, QuoteAmount, QuoteIntent, SlotIdx, TsMs, VenueCommand, VenueEvent,
    VenueOrderId,
};
use crate::live::adapter::{LiveAdapterError, VenuePort};
use crate::reconciler::{CidSource, OrderReconciler, ShadowOrderState};

/// Production UUID v4 `ClientCid` generator backed by `revx_client::ClientOrderId::new()` (`REQ-EXEC-001`).
#[derive(Debug, Default, Clone, Copy)]
pub struct RandomV4CidSource;

impl CidSource for RandomV4CidSource {
    fn next_cid(&mut self) -> ClientCid {
        let uuid = ClientOrderId::new().0;
        ClientCid::stamp_random_v4(*uuid.as_bytes())
    }
}

/// Terminal errors surfaced when `LiveRunner` halts (`REQ-VEN-002`, `REQ-VEN-005`, `REQ-EXEC-005`).
#[derive(Debug)]
pub enum LiveRunError {
    /// Startup pair or client configuration failure (`REQ-VEN-002`).
    Adapter(LiveAdapterError),
    /// Strategy engine invariant or seed validation error (`REQ-SIM-001`).
    Engine(EngineError),
    /// Account active orders at startup already meet or exceed `MAX_TOTAL_ACTIVE_ORDERS = 296` (`REQ-VEN-005`).
    AccountOrderCapExceeded(usize),
    /// Fatal exchange/auth/clock failure triggered emergency `cancel_all_orders()` kill-switch (`REQ-EXEC-005`).
    FatalHalt(String),
}

impl fmt::Display for LiveRunError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Adapter(e) => write!(f, "live venue adapter error: {e}"),
            Self::Engine(e) => write!(f, "live strategy engine error: {e}"),
            Self::AccountOrderCapExceeded(n) => {
                write!(
                    f,
                    "account open orders ({n}) >= MAX_TOTAL_ACTIVE_ORDERS (296)"
                )
            }
            Self::FatalHalt(reason) => write!(f, "fatal venue error triggered halt: {reason}"),
        }
    }
}

impl std::error::Error for LiveRunError {}

impl From<LiveAdapterError> for LiveRunError {
    fn from(value: LiveAdapterError) -> Self {
        Self::Adapter(value)
    }
}

impl From<EngineError> for LiveRunError {
    fn from(value: EngineError) -> Self {
        Self::Engine(value)
    }
}

/// Imperative I/O driver coupling pure `StrategyEngine` and pure `OrderReconciler` to `P: VenuePort`
/// (`REQ-SIM-001`, `REQ-EXEC-001..005`).
pub struct LiveRunner<P: VenuePort, C: CidSource = RandomV4CidSource> {
    config: LiveRunConfig,
    port: P,
    cid_source: C,
    engine: Option<StrategyEngine>,
    reconciler: OrderReconciler,
    latest_balances: BalanceSnapshot,
    pending_fills: Vec<ConfirmedFill>,
    last_desired: DesiredBook,
    last_book_tick: Option<BookTick>,
    initial_equity_quote: Option<f64>,
    retry_attempts: [u32; EndpointFamily::COUNT],
    next_backoff_until: [TsMs; EndpointFamily::COUNT],
    balances_sync_needed: bool,
    last_balances_sync_at: Option<TsMs>,
    last_account_read_at: Option<TsMs>,
    last_heartbeat_at: Option<TsMs>,
    fills_total: u64,
    put_422_total: u64,
    post_rejected_total: u64,
    orphan_cancel_total: u64,
    unreconciled_partial_fills: u64,
    use_wall_clock: bool,
}

impl<P: VenuePort, C: CidSource> LiveRunner<P, C> {
    /// Operational heartbeat logging interval in milliseconds (`15,000 ms`).
    pub const HEARTBEAT_INTERVAL_MS: u64 = 15_000;

    /// Periodic authoritative venue balance synchronization interval in milliseconds (`15,000 ms`).
    pub const BALANCE_SYNC_INTERVAL_MS: u64 = 15_000;

    /// Constructs a `LiveRunner` prior to `startup_preflight` (`REQ-SIM-001`, `REQ-EXEC-001..005`).
    pub fn new(config: LiveRunConfig, port: P, cid_source: C) -> Self {
        Self {
            config,
            port,
            cid_source,
            engine: None,
            reconciler: OrderReconciler::new(),
            latest_balances: BalanceSnapshot::default(),
            pending_fills: Vec::new(),
            last_desired: DesiredBook::empty(),
            last_book_tick: None,
            initial_equity_quote: None,
            retry_attempts: [0; EndpointFamily::COUNT],
            next_backoff_until: [TsMs::from_millis(0); EndpointFamily::COUNT],
            balances_sync_needed: false,
            last_balances_sync_at: None,
            last_account_read_at: None,
            last_heartbeat_at: None,
            fills_total: 0,
            put_422_total: 0,
            post_rejected_total: 0,
            orphan_cancel_total: 0,
            unreconciled_partial_fills: 0,
            use_wall_clock: false,
        }
    }

    fn post_await_ts(&self, pre_ts: TsMs, started: Instant) -> TsMs {
        if self.use_wall_clock {
            TsMs::from_millis(wall_clock_ms()).max(pre_ts)
        } else {
            let elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
            pre_ts.saturating_add_ms(elapsed_ms)
        }
    }

    const fn is_family_backoff_ready(&self, family: EndpointFamily, now: TsMs) -> bool {
        now.as_millis() >= self.next_backoff_until[family as usize].as_millis()
    }

    fn record_family_transient_backoff(&mut self, family: EndpointFamily, at: TsMs) -> u64 {
        let idx = family as usize;
        self.retry_attempts[idx] = self.retry_attempts[idx].saturating_add(1).min(6);
        let base_backoff = 100u64.saturating_mul(1u64 << self.retry_attempts[idx]);
        // Deterministic pseudo-jitter from logical timestamp bits (`0..63 ms`):
        let jitter_ms = at.as_millis() & 0x3f;
        let wait_ms = (base_backoff + jitter_ms).min(5_000);
        let target = at.saturating_add_ms(wait_ms);
        if target > self.next_backoff_until[idx] {
            self.next_backoff_until[idx] = target;
        }
        wait_ms
    }

    fn record_family_rate_limit_backoff(
        &mut self,
        family: EndpointFamily,
        at: TsMs,
        retry_after_ms: Option<u64>,
    ) {
        let wait_ms = retry_after_ms.unwrap_or(DEFAULT_RETRY_AFTER_MS);
        let idx = family as usize;
        let target = at.saturating_add_ms(wait_ms);
        if target > self.next_backoff_until[idx] {
            self.next_backoff_until[idx] = target;
        }
    }

    fn reset_family_backoff(&mut self, family: EndpointFamily) {
        let idx = family as usize;
        self.retry_attempts[idx] = 0;
        self.next_backoff_until[idx] = TsMs::from_millis(0);
    }

    fn release_local_cancel_reserve(
        &mut self,
        slot: Option<SlotIdx>,
        venue_order_id: &VenueOrderId,
    ) {
        let shadow = self.reconciler.shadow();
        let matched_order = shadow
            .slots()
            .iter()
            .flatten()
            .find(|o| shadow_order_venue_id(&o.state) == Some(venue_order_id))
            .or_else(|| {
                slot.and_then(|s| shadow.get(s))
                    .filter(|o| shadow_order_venue_id(&o.state) == Some(venue_order_id))
            });
        let Some(order) = matched_order else {
            return;
        };
        let was_repost = matches!(
            order.state,
            ShadowOrderState::CancelingForRepost { .. }
                | ShadowOrderState::NeedsCancelForRepost { .. }
        );
        if was_repost || !order.filled_base.is_zero() {
            return;
        }
        match order.side {
            BarSide::Buy => {
                let reserve_res = match &self.engine {
                    Some(engine) => QuoteAmount::settle_buy_ceil(
                        order.price,
                        order.base_size,
                        engine.rules().quote_settle_step,
                    ),
                    None => QuoteAmount::raw_notional(order.price, order.base_size),
                };
                if let Ok(reserve) = reserve_res {
                    let released = reserve.min(self.latest_balances.reserved_quote);
                    if let Ok(rem) = self.latest_balances.reserved_quote.checked_sub(released) {
                        self.latest_balances.reserved_quote = rem;
                    }
                    if let Ok(sum) = self.latest_balances.free_quote.checked_add(released) {
                        self.latest_balances.free_quote = sum;
                    }
                }
            }
            BarSide::Sell => {
                let released = order.base_size.min(self.latest_balances.reserved_base);
                if let Ok(rem) = self.latest_balances.reserved_base.checked_sub(released) {
                    self.latest_balances.reserved_base = rem;
                }
                if let Ok(sum) = self.latest_balances.free_base.checked_add(released) {
                    self.latest_balances.free_base = sum;
                }
            }
        }
    }

    fn apply_inbound_event(&mut self, event: VenueEvent) {
        let mut pacer_backoff: Option<(EndpointFamily, u64, TsMs)> = None;
        match &event {
            VenueEvent::BalancesReport { balances, at } => {
                self.latest_balances = *balances;
                self.balances_sync_needed = false;
                self.last_balances_sync_at = Some(*at);
                self.unreconciled_partial_fills = 0;
                self.reset_family_backoff(EndpointFamily::AccountRead);
            }
            VenueEvent::PlaceAccepted {
                slot,
                venue_order_id,
                client_order_id,
                ..
            } => {
                self.reset_family_backoff(EndpointFamily::OrdersMutate);
                info!(
                    pair = %self.config.pair,
                    slot = slot.get(),
                    venue_order_id = venue_order_id.as_str(),
                    client_order_id = %client_order_id.to_hyphenated_string(),
                    "live maker limit order accepted"
                );
            }
            VenueEvent::ReplaceAccepted {
                slot,
                old_venue_order_id,
                new_venue_order_id,
                new_client_order_id,
                ..
            } => {
                self.reset_family_backoff(EndpointFamily::OrdersMutate);
                info!(
                    pair = %self.config.pair,
                    slot = slot.get(),
                    old_venue_order_id = old_venue_order_id.as_str(),
                    new_venue_order_id = new_venue_order_id.as_str(),
                    client_order_id = %new_client_order_id.to_hyphenated_string(),
                    "live order replaced with new venue_order_id"
                );
            }
            VenueEvent::CancelAccepted {
                slot,
                venue_order_id,
                was_not_found_404,
                ..
            } => {
                self.reset_family_backoff(EndpointFamily::OrdersMutate);
                if !*was_not_found_404 {
                    self.release_local_cancel_reserve(*slot, venue_order_id);
                    if slot.is_none() {
                        self.balances_sync_needed = true;
                    }
                }
            }
            VenueEvent::CancelAllAccepted { .. } => {
                self.reset_family_backoff(EndpointFamily::OrdersMutate);
                self.balances_sync_needed = true;
            }
            VenueEvent::ReplaceRejected422 {
                slot,
                venue_order_id,
                insufficient_funds,
                ..
            } => {
                self.reset_family_backoff(EndpointFamily::OrdersMutate);
                self.put_422_total = self.put_422_total.saturating_add(1);
                warn!(
                    pair = %self.config.pair,
                    slot = slot.get(),
                    venue_order_id = venue_order_id.as_str(),
                    insufficient_funds = *insufficient_funds,
                    "PUT replace rejected (HTTP 422); transitioning to CancelingForRepost"
                );
            }
            VenueEvent::PlaceRejected {
                slot,
                client_order_id,
                insufficient_funds,
                ..
            } => {
                self.reset_family_backoff(EndpointFamily::OrdersMutate);
                self.post_rejected_total = self.post_rejected_total.saturating_add(1);
                let tracked = self
                    .reconciler
                    .shadow()
                    .get(*slot)
                    .map(|o| (o.side, o.price, o.base_size));
                warn!(
                    pair = %self.config.pair,
                    slot = slot.get(),
                    client_order_id = %client_order_id.to_hyphenated_string(),
                    side = ?tracked.map(|t| t.0),
                    price = ?tracked.map(|t| t.1.to_string()),
                    base_size = ?tracked.map(|t| t.2.to_string()),
                    insufficient_funds = *insufficient_funds,
                    "POST place_order rejected"
                );
            }
            VenueEvent::OrderFound { .. }
            | VenueEvent::OrderNotFound404 { .. }
            | VenueEvent::ActiveOrdersReport { .. }
            | VenueEvent::HistoricalLookupReport { .. } => {
                self.reset_family_backoff(EndpointFamily::OrdersRead);
            }
            VenueEvent::RateLimited429 {
                family,
                retry_after_ms,
                at,
            } => {
                self.record_family_rate_limit_backoff(*family, *at, *retry_after_ms);
                warn!(
                    pair = %self.config.pair,
                    ?family,
                    ?retry_after_ms,
                    "HTTP 429 rate limited; advancing non-blocking family pacer"
                );
            }
            VenueEvent::MutationTransientFailure {
                slot,
                op,
                venue_order_id,
                is_rate_limited,
                retry_after_ms,
                message,
                at,
                ..
            } => {
                if *is_rate_limited {
                    self.record_family_rate_limit_backoff(
                        EndpointFamily::OrdersMutate,
                        *at,
                        *retry_after_ms,
                    );
                } else {
                    let wait_ms =
                        self.record_family_transient_backoff(EndpointFamily::OrdersMutate, *at);
                    pacer_backoff = Some((EndpointFamily::OrdersMutate, wait_ms, *at));
                }
                warn!(
                    pair = %self.config.pair,
                    ?slot,
                    ?op,
                    ?venue_order_id,
                    is_rate_limited = *is_rate_limited,
                    ?retry_after_ms,
                    error = %message,
                    "OrdersMutate transient/429 failure; recovering shadow state"
                );
            }
            VenueEvent::AmbiguousMutation {
                slot,
                family,
                client_order_id,
                venue_order_id,
                at,
            } => {
                let wait_ms = self.record_family_transient_backoff(*family, *at);
                pacer_backoff = Some((*family, wait_ms, *at));
                warn!(
                    pair = %self.config.pair,
                    ?slot,
                    ?family,
                    ?client_order_id,
                    ?venue_order_id,
                    wait_ms,
                    "ambiguous execution on mutation; latching PendingReconcile"
                );
            }
            VenueEvent::TransientReadError {
                family,
                message,
                at,
            } => {
                let wait_ms = self.record_family_transient_backoff(*family, *at);
                pacer_backoff = Some((*family, wait_ms, *at));
                warn!(
                    pair = %self.config.pair,
                    ?family,
                    wait_ms,
                    error = %message,
                    "transient read failure; scheduled non-blocking exponential backoff"
                );
            }
            VenueEvent::FatalError { reason, .. } => {
                error!(
                    pair = %self.config.pair,
                    reason = %reason,
                    "CRITICAL: fatal venue/auth/clock error; engaging emergency kill-switch"
                );
            }
        }

        let effect = self.reconciler.on_venue_event_effect(event);
        if let Some((family, wait_ms, at)) = pacer_backoff {
            let _ = self
                .reconciler
                .on_venue_event_effect(VenueEvent::RateLimited429 {
                    family,
                    retry_after_ms: Some(wait_ms),
                    at,
                });
        }
        for partial in effect.partial_fill_cancels {
            self.unreconciled_partial_fills = self.unreconciled_partial_fills.saturating_add(1);
            self.balances_sync_needed = true;
            warn!(
                pair = %self.config.pair,
                slot = partial.slot.get(),
                venue_order_id = partial.venue_order_id.as_str(),
                side = ?partial.side,
                price = %partial.price,
                original_base_size = %partial.original_base_size,
                filled_base_size = %partial.filled_base_size,
                "canceled order closed with partial fill; awaiting QueryBalances resync"
            );
        }
        for fill in effect.confirmed_fills {
            self.fills_total = self.fills_total.saturating_add(1);
            self.settle_local_fill(&fill);
            self.balances_sync_needed = true;
            info!(
                pair = %self.config.pair,
                slot = fill.slot.get(),
                side = ?fill.side,
                price = %fill.price,
                base_size = %fill.base_size,
                "confirmed full maker fill"
            );
            self.pending_fills.push(fill);
        }
    }

    fn settle_local_fill(&mut self, fill: &ConfirmedFill) {
        let Some(engine) = &self.engine else {
            return;
        };
        let step_q = engine.rules().quote_settle_step;
        match fill.side {
            BarSide::Buy => {
                if let Ok(debit) = QuoteAmount::settle_buy_ceil(fill.price, fill.base_size, step_q)
                {
                    let from_reserved = debit.min(self.latest_balances.reserved_quote);
                    if let Ok(rem) = self
                        .latest_balances
                        .reserved_quote
                        .checked_sub(from_reserved)
                    {
                        self.latest_balances.reserved_quote = rem;
                    }
                    if let Ok(rem_debit) = debit.checked_sub(from_reserved)
                        && !rem_debit.is_zero()
                    {
                        let from_free = rem_debit.min(self.latest_balances.free_quote);
                        if let Ok(rem) = self.latest_balances.free_quote.checked_sub(from_free) {
                            self.latest_balances.free_quote = rem;
                        }
                    }
                }
                if let Ok(sum) = self.latest_balances.free_base.checked_add(fill.base_size) {
                    self.latest_balances.free_base = sum;
                }
            }
            BarSide::Sell => {
                let from_reserved = fill.base_size.min(self.latest_balances.reserved_base);
                if let Ok(rem) = self
                    .latest_balances
                    .reserved_base
                    .checked_sub(from_reserved)
                {
                    self.latest_balances.reserved_base = rem;
                }
                if let Ok(rem_qty) = fill.base_size.checked_sub(from_reserved)
                    && !rem_qty.is_zero()
                {
                    let from_free = rem_qty.min(self.latest_balances.free_base);
                    if let Ok(rem) = self.latest_balances.free_base.checked_sub(from_free) {
                        self.latest_balances.free_base = rem;
                    }
                }
                if let Ok(credit) =
                    QuoteAmount::settle_sell_floor(fill.price, fill.base_size, step_q)
                    && let Ok(sum) = self.latest_balances.free_quote.checked_add(credit)
                {
                    self.latest_balances.free_quote = sum;
                }
            }
        }
    }

    fn bot_settled_reserves(&self) -> (QuoteAmount, BaseQty) {
        let Some(engine) = &self.engine else {
            let fallback = self.reconciler.reserved_bot_balances();
            return (fallback.reserved_quote, fallback.reserved_base);
        };
        let step_q = engine.rules().quote_settle_step;
        let mut reserved_quote = QuoteAmount::ZERO;
        let mut reserved_base = BaseQty::ZERO;

        for order in self.reconciler.shadow().slots().iter().flatten() {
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
                    if let Ok(settled) =
                        QuoteAmount::settle_buy_ceil(order.price, remaining_base, step_q)
                        && let Ok(sum) = reserved_quote.checked_add(settled)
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
        (reserved_quote, reserved_base)
    }

    fn strategy_allocatable_balances(&self) -> BalanceSnapshot {
        let (bot_res_q, bot_res_b) = self.bot_settled_reserves();
        // Never add `bot_reserved_*` when venue-reported `reserved_* == 0`, and clamp to
        // `min(venue_reserved, bot_reserved)` so un-refreshed POST reserves are never double-counted (`AUD-006`).
        let res_q = bot_res_q.min(self.latest_balances.reserved_quote);
        let res_b = bot_res_b.min(self.latest_balances.reserved_base);
        BalanceSnapshot {
            free_quote: self.latest_balances.free_quote,
            reserved_quote: res_q,
            free_base: self.latest_balances.free_base,
            reserved_base: res_b,
        }
    }

    /// Validates `config.pair` `PairRules`, verifies account open orders `< 296`, cancels any pre-existing
    /// residual orders on `pair.symbol_dash()`, loads initial balances, and initializes `StrategyEngine`
    /// (`REQ-VEN-002`, `REQ-VEN-005`, `REQ-SIM-001`).
    pub async fn startup_preflight(&mut self, now: TsMs) -> Result<(), LiveRunError> {
        let rules = self.port.load_pair_rules(&self.config.pair).await?;

        // 1. Check account-wide open orders `< MAX_TOTAL_ACTIVE_ORDERS = 296` (`REQ-VEN-005`) and cancel
        //    any residual open orders on `pair.symbol_dash()` before starting clean grid quoting.
        let t_active = Instant::now();
        let mut active_evt = self
            .port
            .execute_command(now, VenueCommand::QueryActiveOrders)
            .await;
        let mut logical_ts = self.post_await_ts(now, t_active);
        restamp_event_ts(&mut active_evt, logical_ts);
        let mut residual_pair_ids = Vec::new();
        match &active_evt {
            VenueEvent::ActiveOrdersReport {
                orders,
                total_account_active,
                ..
            } => {
                if *total_account_active >= MAX_TOTAL_ACTIVE_ORDERS {
                    return Err(LiveRunError::AccountOrderCapExceeded(*total_account_active));
                }
                for snap in orders {
                    if snap.is_active {
                        residual_pair_ids.push(snap.venue_order_id.clone());
                    }
                }
            }
            VenueEvent::FatalError { reason, .. } => {
                let msg = reason.clone();
                self.apply_inbound_event(active_evt);
                self.shutdown_kill_switch(logical_ts).await;
                return Err(LiveRunError::FatalHalt(msg));
            }
            _ => {}
        }
        self.apply_inbound_event(active_evt);

        for (idx, vid) in residual_pair_ids.into_iter().enumerate() {
            if idx > 0 {
                tokio::time::sleep(Duration::from_millis(CLIENT_MIN_INTERVAL_MS)).await;
                logical_ts = logical_ts.saturating_add_ms(CLIENT_MIN_INTERVAL_MS);
            }
            info!(
                pair = %self.config.pair,
                venue_order_id = vid.as_str(),
                "canceling residual pre-existing order on configured pair during startup preflight"
            );
            let t_cancel = Instant::now();
            let mut cancel_evt = self
                .port
                .execute_command(
                    logical_ts,
                    VenueCommand::CancelOrder {
                        slot: None,
                        venue_order_id: vid,
                    },
                )
                .await;
            let post_cancel_ts = self.post_await_ts(logical_ts, t_cancel);
            restamp_event_ts(&mut cancel_evt, post_cancel_ts);
            logical_ts = post_cancel_ts;
            if let VenueEvent::FatalError { reason, .. } = &cancel_evt {
                let msg = reason.clone();
                self.apply_inbound_event(cancel_evt);
                self.shutdown_kill_switch(logical_ts).await;
                return Err(LiveRunError::FatalHalt(msg));
            }
            self.apply_inbound_event(cancel_evt);
        }
        // Residual pre-existing orders were canceled directly above; clear duplicate follow-up cancels.
        self.reconciler.clear_pending_follow_ups();

        // 2. Load initial account balances (`QueryBalances`).
        let t_bal = Instant::now();
        let mut bal_evt = self
            .port
            .execute_command(logical_ts, VenueCommand::QueryBalances)
            .await;
        let post_bal_ts = self.post_await_ts(logical_ts, t_bal);
        restamp_event_ts(&mut bal_evt, post_bal_ts);
        self.last_account_read_at = Some(post_bal_ts);
        if let VenueEvent::FatalError { reason, .. } = &bal_evt {
            let msg = reason.clone();
            self.apply_inbound_event(bal_evt);
            self.shutdown_kill_switch(post_bal_ts).await;
            return Err(LiveRunError::FatalHalt(msg));
        }
        self.apply_inbound_event(bal_evt);

        // 3. Instantiate the exact shared Sans-I/O `StrategyEngine` (`REQ-SIM-001`).
        let engine = StrategyEngine::new(rules, self.config.ema_seed)?;
        self.engine = Some(engine);

        info!(
            pair = %self.config.pair,
            free_quote = %self.latest_balances.free_quote,
            free_base = %self.latest_balances.free_base,
            "live startup preflight succeeded"
        );
        Ok(())
    }

    /// Executes one non-blocking market-data + strategy + reconciliation cycle at timestamp `now`
    /// (`REQ-SIM-001`, `REQ-EXEC-001..005`).
    pub async fn tick_once(&mut self, now: TsMs) -> Result<(), LiveRunError> {
        if let Some(reason) = self.reconciler.fatal_halt_reason() {
            let msg = reason.to_string();
            self.shutdown_kill_switch(now).await;
            return Err(LiveRunError::FatalHalt(msg));
        }

        let mut current_ts = now;

        // 1. Poll top-of-book if `MarketData` pacer & per-family backoff permit (`REQ-EXEC-002`).
        let mut polled_tick: Option<BookTick> = None;
        let mut received_book_response = false;
        if self.is_family_backoff_ready(EndpointFamily::MarketData, current_ts)
            && self.reconciler.can_poll_market_data(current_ts)
        {
            let t0 = Instant::now();
            match self
                .port
                .poll_book_tick(&self.config.pair, current_ts)
                .await
            {
                Ok(maybe_tick) => {
                    let post_ts = self.post_await_ts(current_ts, t0);
                    self.reconciler.record_market_data_polled(post_ts);
                    current_ts = post_ts;
                    received_book_response = true;
                    self.reset_family_backoff(EndpointFamily::MarketData);
                    polled_tick = maybe_tick;
                    if let Some(bt) = maybe_tick {
                        self.last_book_tick = Some(bt);
                        let latency_us = t0.elapsed().as_micros() as u64;
                        tracing::debug!(
                            pair = %self.config.pair,
                            bid = %bt.best_bid(),
                            ask = %bt.best_ask(),
                            latency_us,
                            "polled valid top-of-book"
                        );
                    }
                }
                Err(mut evt) => {
                    let post_ts = self.post_await_ts(current_ts, t0);
                    self.reconciler.record_market_data_polled(post_ts);
                    current_ts = post_ts;
                    restamp_event_ts(&mut evt, post_ts);
                    self.apply_inbound_event(evt);
                    if let Some(reason) = self.reconciler.fatal_halt_reason() {
                        let msg = reason.to_string();
                        self.shutdown_kill_switch(current_ts).await;
                        return Err(LiveRunError::FatalHalt(msg));
                    }
                }
            }
        }

        // 2. Step shared `StrategyEngine` when a book response arrived or confirmed fills are pending (`REQ-SIM-001`).
        let effective_tick = polled_tick.or(if !self.pending_fills.is_empty() {
            self.last_book_tick
        } else {
            None
        });

        if received_book_response || !self.pending_fills.is_empty() {
            let alloc_balances = self.strategy_allocatable_balances();
            let active_mask = self.reconciler.active_slot_mask();
            let fills_to_apply: Vec<ConfirmedFill> = if effective_tick.is_some() {
                std::mem::take(&mut self.pending_fills)
            } else {
                Vec::new()
            };

            if let Some(engine) = self.engine.as_mut() {
                let (raw_ts, raw_bid, raw_ask) = match effective_tick {
                    Some(bt) => {
                        // Only advance timestamp when a fresh book tick was polled; when re-evaluating
                        // pending fills against stale `last_book_tick`, preserve `bt.ts()` so
                        // `DeadbandWindow` and `EmaAnchor` stay frozen (`AUD-011`).
                        let step_ts = if polled_tick.is_some() {
                            bt.ts().max(current_ts)
                        } else {
                            bt.ts()
                        };
                        (step_ts, Some(bt.best_bid()), Some(bt.best_ask()))
                    }
                    None => (current_ts, None, None),
                };

                let out = engine.step(TickStepInput {
                    raw_ts,
                    raw_bid,
                    raw_ask,
                    confirmed_fills: &fills_to_apply,
                    active_mask: &active_mask,
                    balances: &alloc_balances,
                })?;

                if out.tick_accepted {
                    self.last_desired = out.desired_book;
                    if let Some(bt) = effective_tick {
                        let mid = bt.mid_f64();
                        let q_tot = alloc_balances
                            .total_quote()
                            .map_or(0.0, |q| q.as_decimal().to_f64());
                        let b_tot = alloc_balances
                            .total_base()
                            .map_or(0.0, |b| b.as_decimal().to_f64());
                        let equity = q_tot + b_tot * mid;
                        let c0 = *self.initial_equity_quote.get_or_insert(equity);
                        let pnl = equity - c0;
                        tracing::debug!(
                            pair = %self.config.pair,
                            mid,
                            equity,
                            pnl_quote = pnl,
                            quote_total = q_tot,
                            base_total = b_tot,
                            shift_ln = out.shift_ln,
                            "strategy tick evaluated"
                        );
                    }
                }
            }
        }

        // 3. Plan and execute non-blocking paced reconciliation commands (`REQ-EXEC-001..005`).
        let market_ctx = crate::reconciler::ReconcileMarketContext {
            price_step: self.engine.as_ref().map(|e| e.rules().price_step),
            best_bid: self.last_book_tick.as_ref().map(|t| t.best_bid()),
            best_ask: self.last_book_tick.as_ref().map(|t| t.best_ask()),
        };
        let cmds = self.reconciler.plan_commands_with_context(
            current_ts,
            &self.last_desired,
            market_ctx,
            &mut self.cid_source,
        );

        for cmd in cmds {
            if let VenueCommand::CancelOrder {
                slot,
                venue_order_id,
            } = &cmd
            {
                let reason = match slot {
                    None => {
                        self.orphan_cancel_total = self.orphan_cancel_total.saturating_add(1);
                        "orphan_cleanup"
                    }
                    Some(s) => match self.reconciler.shadow().get(*s) {
                        Some(order)
                            if matches!(
                                order.state,
                                ShadowOrderState::CancelingForRepost { .. }
                            ) =>
                        {
                            "422_repost_cancel"
                        }
                        _ => "stale_or_out_of_top2",
                    },
                };
                info!(
                    pair = %self.config.pair,
                    slot = ?slot.map(|s| s.get()),
                    venue_order_id = venue_order_id.as_str(),
                    reason,
                    "emitting CancelOrder"
                );
            }
            let fam = cmd.endpoint_family();
            let t0 = Instant::now();
            let mut evt = self.port.execute_command(current_ts, cmd).await;
            let post_ts = self.post_await_ts(current_ts, t0);
            restamp_event_ts(&mut evt, post_ts);
            if fam == EndpointFamily::AccountRead {
                self.last_account_read_at = Some(post_ts);
            }
            current_ts = post_ts;
            let latency_us = t0.elapsed().as_micros() as u64;
            tracing::debug!(
                pair = %self.config.pair,
                ?fam,
                latency_us,
                "executed venue command"
            );
            self.apply_inbound_event(evt);

            if let Some(reason) = self.reconciler.fatal_halt_reason() {
                let msg = reason.to_string();
                self.shutdown_kill_switch(current_ts).await;
                return Err(LiveRunError::FatalHalt(msg));
            }
        }

        current_ts = self.sync_balances_if_due(current_ts).await?;
        self.maybe_emit_heartbeat(current_ts);

        Ok(())
    }

    async fn sync_balances_if_due(&mut self, current_ts: TsMs) -> Result<TsMs, LiveRunError> {
        let periodic_due = match self.last_balances_sync_at {
            None => true,
            Some(prev) => {
                current_ts.signed_delta_ms(prev) >= (Self::BALANCE_SYNC_INTERVAL_MS as i128)
            }
        };
        if !self.balances_sync_needed && !periodic_due {
            return Ok(current_ts);
        }
        let account_ready = self.is_family_backoff_ready(EndpointFamily::AccountRead, current_ts)
            && self
                .reconciler
                .pacer()
                .can_send(EndpointFamily::AccountRead, current_ts)
            && self.last_account_read_at.is_none_or(|prev| {
                current_ts.signed_delta_ms(prev) >= (CLIENT_MIN_INTERVAL_MS as i128)
            });
        if !account_ready {
            return Ok(current_ts);
        }

        let t0 = Instant::now();
        let mut evt = self
            .port
            .execute_command(current_ts, VenueCommand::QueryBalances)
            .await;
        let post_ts = self.post_await_ts(current_ts, t0);
        restamp_event_ts(&mut evt, post_ts);
        self.last_account_read_at = Some(post_ts);
        self.apply_inbound_event(evt);

        if let Some(reason) = self.reconciler.fatal_halt_reason() {
            let msg = reason.to_string();
            self.shutdown_kill_switch(post_ts).await;
            return Err(LiveRunError::FatalHalt(msg));
        }
        Ok(post_ts)
    }

    fn maybe_emit_heartbeat(&mut self, now: TsMs) {
        let due = match self.last_heartbeat_at {
            None => true,
            Some(prev) => now.signed_delta_ms(prev) >= (Self::HEARTBEAT_INTERVAL_MS as i128),
        };
        if !due {
            return;
        }
        let Some(engine) = &self.engine else {
            return;
        };
        let Some(bt) = &self.last_book_tick else {
            return;
        };
        self.last_heartbeat_at = Some(now);

        let mid = bt.mid_f64();
        let ema_anchor = engine.anchor().current().unwrap_or(mid);
        let deadband_ln = engine.deadband().current().unwrap_or(0.0);
        let deadband_bps = deadband_ln * 10_000.0;
        let effective_step_bps = effective_grid_step_ln(deadband_ln) * 10_000.0;
        let grid_shift_bps = engine.shift_ln() * 10_000.0;

        let buy_bars = format_desired_bars(&self.last_desired.buys);
        let sell_bars = format_desired_bars(&self.last_desired.sells);
        let tracked_orders = self.reconciler.shadow().occupied_count();

        let alloc = self.strategy_allocatable_balances();
        let f_base = compute_base_inventory_fraction(&alloc, mid);
        let inventory_skew_bps = inventory_skew_ln(f_base) * 10_000.0;
        let q_tot = alloc.total_quote().map_or(0.0, |q| q.as_decimal().to_f64());
        let b_tot = alloc.total_base().map_or(0.0, |b| b.as_decimal().to_f64());
        let equity_quote = q_tot + b_tot * mid;

        info!(
            pair = %self.config.pair,
            mid = format_args!("{mid:.4}"),
            ema_anchor = format_args!("{ema_anchor:.4}"),
            deadband_bps = format_args!("{deadband_bps:.3}"),
            effective_step_bps = format_args!("{effective_step_bps:.3}"),
            inventory_skew_bps = format_args!("{inventory_skew_bps:.3}"),
            grid_shift_bps = format_args!("{grid_shift_bps:.2}"),
            buy_bars = %buy_bars,
            sell_bars = %sell_bars,
            tracked_orders,
            free_quote = %self.latest_balances.free_quote,
            free_base = %self.latest_balances.free_base,
            equity_quote = format_args!("{equity_quote:.4}"),
            fills_total = self.fills_total,
            put_422_total = self.put_422_total,
            post_rejected_total = self.post_rejected_total,
            orphan_cancel_total = self.orphan_cancel_total,
            unreconciled_partial_fills = self.unreconciled_partial_fills,
            "heartbeat"
        );
    }

    /// Runs the continuous non-blocking polling loop until `shutdown_signal` resolves or a fatal error occurs.
    pub async fn run_until_shutdown<F>(&mut self, shutdown_signal: F) -> Result<(), LiveRunError>
    where
        F: Future<Output = ()>,
    {
        self.use_wall_clock = true;
        let start_ms = wall_clock_ms();
        self.startup_preflight(TsMs::from_millis(start_ms)).await?;

        let poll_dur =
            Duration::from_millis(self.config.poll_interval_ms.max(CLIENT_MIN_INTERVAL_MS));
        let mut interval = tokio::time::interval(poll_dur);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        tokio::pin!(shutdown_signal);

        loop {
            tokio::select! {
                _ = &mut shutdown_signal => {
                    info!(
                        pair = %self.config.pair,
                        "operator shutdown signal received; canceling open orders before exit"
                    );
                    self.shutdown_kill_switch(TsMs::from_millis(wall_clock_ms())).await;
                    return Ok(());
                }
                _ = interval.tick() => {
                    let now = TsMs::from_millis(wall_clock_ms());
                    self.tick_once(now).await?;
                }
            }
        }
    }

    /// Issues best-effort `CancelAllOrders` emergency cleanup on fatal halt or operator shutdown (`REQ-EXEC-005`).
    pub async fn shutdown_kill_switch(&mut self, now: TsMs) {
        let t_cancel_all = Instant::now();
        let mut evt = self
            .port
            .execute_command(now, VenueCommand::CancelAllOrders)
            .await;
        let mut current_ts = self.post_await_ts(now, t_cancel_all);
        restamp_event_ts(&mut evt, current_ts);
        let mut last_mutate_inst = Instant::now();

        match &evt {
            VenueEvent::CancelAllAccepted { .. } => {
                info!(
                    pair = %self.config.pair,
                    "shutdown kill-switch: cancel_all_orders succeeded"
                );
            }
            other => {
                warn!(
                    pair = %self.config.pair,
                    ?other,
                    "shutdown kill-switch: cancel_all_orders returned non-terminal event; verifying active orders"
                );
                // Best-effort verification if cancel_all_orders was ambiguous or transient:
                let t_verify = Instant::now();
                let mut verify = self
                    .port
                    .execute_command(current_ts, VenueCommand::QueryActiveOrders)
                    .await;
                current_ts = self.post_await_ts(current_ts, t_verify);
                restamp_event_ts(&mut verify, current_ts);
                if let VenueEvent::ActiveOrdersReport { orders, .. } = &verify {
                    let min_gap = Duration::from_millis(CLIENT_MIN_INTERVAL_MS);
                    for snap in orders {
                        if snap.is_active {
                            let elapsed = last_mutate_inst.elapsed();
                            if elapsed < min_gap {
                                tokio::time::sleep(min_gap - elapsed).await;
                            }
                            current_ts = current_ts.saturating_add_ms(CLIENT_MIN_INTERVAL_MS);
                            let t_del = Instant::now();
                            let _ = self
                                .port
                                .execute_command(
                                    current_ts,
                                    VenueCommand::CancelOrder {
                                        slot: None,
                                        venue_order_id: snap.venue_order_id.clone(),
                                    },
                                )
                                .await;
                            current_ts = self.post_await_ts(current_ts, t_del);
                            last_mutate_inst = Instant::now();
                        }
                    }
                }
            }
        }
        let _ = self.reconciler.on_venue_event(evt);
    }

    /// Read-only view of the runtime config.
    pub const fn config(&self) -> &LiveRunConfig {
        &self.config
    }

    /// Read-only view of the `OrderReconciler`.
    pub const fn reconciler(&self) -> &OrderReconciler {
        &self.reconciler
    }

    /// Read-only view of the `StrategyEngine`, once initialized by `startup_preflight`.
    pub const fn engine(&self) -> Option<&StrategyEngine> {
        self.engine.as_ref()
    }

    /// Read-only view of the latest tracked balances.
    pub const fn latest_balances(&self) -> &BalanceSnapshot {
        &self.latest_balances
    }

    /// Total confirmed full maker fills processed by this runner.
    pub const fn fills_total(&self) -> u64 {
        self.fills_total
    }

    /// Total `PUT /1.0/orders/{id}` HTTP 422 rejections observed.
    pub const fn put_422_total(&self) -> u64 {
        self.put_422_total
    }

    /// Total `POST /1.0/orders` rejections observed.
    pub const fn post_rejected_total(&self) -> u64 {
        self.post_rejected_total
    }

    /// Total orphan order cancellations emitted during live operation.
    pub const fn orphan_cancel_total(&self) -> u64 {
        self.orphan_cancel_total
    }

    /// Number of canceled partial fills currently awaiting authoritative `BalancesReport` resync.
    pub const fn unreconciled_partial_fills(&self) -> u64 {
        self.unreconciled_partial_fills
    }

    /// Current exponential backoff retry counter for `family`.
    pub const fn retry_attempt(&self, family: EndpointFamily) -> u32 {
        self.retry_attempts[family as usize]
    }

    /// Current backoff deadline for `family`.
    pub const fn next_backoff_until(&self, family: EndpointFamily) -> TsMs {
        self.next_backoff_until[family as usize]
    }
}

fn shadow_order_venue_id(state: &ShadowOrderState) -> Option<&VenueOrderId> {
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

fn restamp_event_ts(event: &mut VenueEvent, ts: TsMs) {
    match event {
        VenueEvent::PlaceAccepted { at, .. }
        | VenueEvent::ReplaceAccepted { at, .. }
        | VenueEvent::CancelAccepted { at, .. }
        | VenueEvent::CancelAllAccepted { at }
        | VenueEvent::ReplaceRejected422 { at, .. }
        | VenueEvent::PlaceRejected { at, .. }
        | VenueEvent::OrderFound { at, .. }
        | VenueEvent::OrderNotFound404 { at, .. }
        | VenueEvent::ActiveOrdersReport { at, .. }
        | VenueEvent::HistoricalLookupReport { at, .. }
        | VenueEvent::BalancesReport { at, .. }
        | VenueEvent::RateLimited429 { at, .. }
        | VenueEvent::AmbiguousMutation { at, .. }
        | VenueEvent::MutationTransientFailure { at, .. }
        | VenueEvent::TransientReadError { at, .. }
        | VenueEvent::FatalError { at, .. } => {
            *at = ts;
        }
    }
}

fn wall_clock_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

fn format_desired_bars(intents: &[Option<QuoteIntent>]) -> String {
    let mut out = String::new();
    for intent in intents.iter().flatten() {
        if !out.is_empty() {
            out.push(',');
        }
        use std::fmt::Write as _;
        let _ = write!(
            &mut out,
            "s{}:b{}@{}",
            intent.slot.get(),
            intent.bar_num.get(),
            intent.price
        );
    }
    if out.is_empty() {
        String::from("none")
    } else {
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{
        DEFAULT_DOTENV_FILENAME, ENV_TARGET_BASE_CURRENCY, ENV_TARGET_FIAT_CURRENCY,
        resolve_trading_pair,
    };
    use crate::domain::{BaseQty, PairRules, Price, QuoteAmount, RoundMode, TradingPair};
    use crate::live::adapter::RevxVenueAdapter;
    use ed25519_dalek::SigningKey;
    use revx_client::Client;
    use serde_json::json;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    #[tokio::test]
    async fn live_runner_preflight_cancels_residual_orders_quotes_and_triggers_kill_switch_on_fatal()
     {
        let server = MockServer::start().await;
        let signing_key = SigningKey::from_bytes(&[5u8; 32]);
        let client = Client::with_base_url(
            "test-runner-key",
            signing_key,
            &format!("{}/api/", server.uri()),
        )
        .unwrap();
        let pair = TradingPair::try_new("SOL", "USD").unwrap();

        Mock::given(method("GET"))
            .and(path("/api/1.0/configuration/pairs"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "SOL-USD": {
                    "status": "active",
                    "quote_step": "0.01",
                    "base_step": "0.01",
                    "min_order_size": "0.05",
                    "min_order_size_quote": "1"
                }
            })))
            .mount(&server)
            .await;

        Mock::given(method("GET"))
            .and(path("/api/1.0/configuration/currencies"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data": []})))
            .mount(&server)
            .await;

        // Pre-existing residual order on SOL-USD should be canceled during startup_preflight:
        Mock::given(method("GET"))
            .and(path("/api/1.0/orders/active"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "data": [{
                    "venue_order_id": "residual-99",
                    "symbol": "SOL-USD",
                    "side": "buy",
                    "price": "90.00",
                    "base_size": "0.10",
                    "state": "active"
                }]
            })))
            .mount(&server)
            .await;

        Mock::given(method("DELETE"))
            .and(path("/api/1.0/orders/residual-99"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({})))
            .expect(1)
            .mount(&server)
            .await;

        Mock::given(method("GET"))
            .and(path("/api/1.0/balances"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "data": [
                    {"currency": "USD", "available": "25000", "reserved": "0"},
                    {"currency": "SOL", "available": "250", "reserved": "0"}
                ]
            })))
            .mount(&server)
            .await;

        let cfg = LiveRunConfig {
            pair: pair.clone(),
            env_file: None,
            poll_interval_ms: 250,
            ema_seed: None,
        };
        let adapter = RevxVenueAdapter::new(client, pair.clone());
        let mut runner = LiveRunner::new(cfg, adapter, RandomV4CidSource);

        runner
            .startup_preflight(TsMs::from_millis(10_000))
            .await
            .unwrap();
        assert!(runner.engine().is_some());

        // Mount book tick + POST /1.0/orders acceptance:
        Mock::given(method("GET"))
            .and(path("/api/1.0/order-book/SOL-USD"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "data": {
                    "bids": [{"p": "99.95", "q": "10"}],
                    "asks": [{"p": "100.05", "q": "10"}]
                },
                "metadata": {"timestamp": 10200}
            })))
            .mount(&server)
            .await;

        Mock::given(method("POST"))
            .and(path("/api/1.0/orders"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "data": {
                    "venue_order_id": "live-ord-1",
                    "client_order_id": "550e8400-e29b-41d4-a716-446655440123",
                    "state": "new"
                }
            })))
            .expect(1)
            .mount(&server)
            .await;

        runner.tick_once(TsMs::from_millis(10_200)).await.unwrap();
        assert_eq!(runner.reconciler().shadow().occupied_count(), 1);

        // Inject HTTP 401 Fatal on next book poll -> MUST invoke DELETE /1.0/orders kill-switch and return Err(FatalHalt):
        server.reset().await;
        Mock::given(method("GET"))
            .and(path("/api/1.0/order-book/SOL-USD"))
            .respond_with(ResponseTemplate::new(401).set_body_string("expired key"))
            .mount(&server)
            .await;
        Mock::given(method("DELETE"))
            .and(path("/api/1.0/orders"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({})))
            .expect(1)
            .mount(&server)
            .await;

        let res = runner.tick_once(TsMs::from_millis(10_500)).await;
        assert!(matches!(res, Err(LiveRunError::FatalHalt(_))));
    }

    async fn setup_runner_with_balances(
        server: &MockServer,
        quote_avail: &str,
        base_avail: &str,
    ) -> LiveRunner<RevxVenueAdapter, RandomV4CidSource> {
        let signing_key = SigningKey::from_bytes(&[7u8; 32]);
        let client = Client::with_base_url(
            "test-runner-key",
            signing_key,
            &format!("{}/api/", server.uri()),
        )
        .unwrap();
        let pair = TradingPair::try_new("SOL", "USD").unwrap();

        Mock::given(method("GET"))
            .and(path("/api/1.0/configuration/pairs"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "SOL-USD": {
                    "status": "active",
                    "quote_step": "0.01",
                    "base_step": "0.01",
                    "min_order_size": "0.05",
                    "min_order_size_quote": "1"
                }
            })))
            .mount(server)
            .await;

        Mock::given(method("GET"))
            .and(path("/api/1.0/configuration/currencies"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data": []})))
            .mount(server)
            .await;

        Mock::given(method("GET"))
            .and(path("/api/1.0/orders/active"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data": []})))
            .mount(server)
            .await;

        Mock::given(method("GET"))
            .and(path("/api/1.0/balances"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "data": [
                    {"currency": "USD", "available": quote_avail, "reserved": "0"},
                    {"currency": "SOL", "available": base_avail, "reserved": "0"}
                ]
            })))
            .mount(server)
            .await;

        let cfg = LiveRunConfig {
            pair: pair.clone(),
            env_file: None,
            poll_interval_ms: 250,
            ema_seed: None,
        };
        let adapter = RevxVenueAdapter::new(client, pair);
        let mut runner = LiveRunner::new(cfg, adapter, RandomV4CidSource);
        runner
            .startup_preflight(TsMs::from_millis(10_000))
            .await
            .unwrap();
        runner
    }

    async fn mount_book(server: &MockServer, bid: &str, ask: &str, ts_ms: u64) {
        Mock::given(method("GET"))
            .and(path("/api/1.0/order-book/SOL-USD"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "data": {
                    "bids": [{"p": bid, "q": "10"}],
                    "asks": [{"p": ask, "q": "10"}]
                },
                "metadata": {"timestamp": ts_ms}
            })))
            .mount(server)
            .await;
    }

    #[tokio::test]
    async fn wiremock_cancel_404_verifies_order_filled_emits_confirmed_fill_and_queries_balances() {
        let server = MockServer::start().await;
        let mut runner = setup_runner_with_balances(&server, "1000.00", "0").await;

        // Tick 1: place initial Buy order (`ord-404-fill`).
        server.reset().await;
        mount_book(&server, "9.99", "10.01", 10_200).await;
        Mock::given(method("POST"))
            .and(path("/api/1.0/orders"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "data": {
                    "venue_order_id": "ord-404-fill",
                    "client_order_id": "550e8400-e29b-41d4-a716-446655440001",
                    "state": "new"
                }
            })))
            .expect(1)
            .mount(&server)
            .await;
        runner.tick_once(TsMs::from_millis(10_200)).await.unwrap();

        let tracked = runner
            .reconciler()
            .shadow()
            .slots()
            .iter()
            .flatten()
            .next()
            .cloned()
            .unwrap();

        // Tick 2 (10_400 ms): promote order to RestingActive via ActiveOrdersReport.
        runner.apply_inbound_event(VenueEvent::ActiveOrdersReport {
            orders: vec![crate::domain::ObservedOrderSnapshot {
                venue_order_id: VenueOrderId::new("ord-404-fill").unwrap(),
                client_order_id: None,
                side: BarSide::Buy,
                price: tracked.price,
                original_base_size: tracked.base_size,
                filled_base_size: BaseQty::ZERO,
                is_active: true,
            }],
            total_account_active: 1,
            at: TsMs::from_millis(10_400),
        });
        assert!(matches!(
            runner
                .reconciler()
                .shadow()
                .get(tracked.slot)
                .map(|o| &o.state),
            Some(ShadowOrderState::RestingActive { .. })
        ));

        // Drop available quote below min_quote_size so DesiredBook.buys becomes empty -> triggers CancelOrder.
        runner.apply_inbound_event(VenueEvent::BalancesReport {
            balances: BalanceSnapshot {
                free_quote: QuoteAmount::parse_wire("0.10").unwrap(),
                reserved_quote: QuoteAmount::ZERO,
                free_base: BaseQty::ZERO,
                reserved_base: BaseQty::ZERO,
            },
            at: TsMs::from_millis(10_500),
        });

        // Tick 3 (10_600 ms): DELETE returns 404 (order raced to fill on venue!).
        server.reset().await;
        mount_book(&server, "9.99", "10.01", 10_600).await;
        Mock::given(method("DELETE"))
            .and(path("/api/1.0/orders/ord-404-fill"))
            .respond_with(ResponseTemplate::new(404).set_body_string("already closed"))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/api/1.0/orders/ord-404-fill"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "data": {
                    "venue_order_id": "ord-404-fill",
                    "symbol": "SOL-USD",
                    "side": "buy",
                    "price": tracked.price.to_string(),
                    "base_size": tracked.base_size.to_string(),
                    "filled_size": tracked.base_size.to_string(),
                    "state": "filled"
                }
            })))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/api/1.0/balances"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "data": [
                    {"currency": "USD", "available": "990.00", "reserved": "0"},
                    {"currency": "SOL", "available": tracked.base_size.to_string(), "reserved": "0"}
                ]
            })))
            .expect(1)
            .mount(&server)
            .await;

        // Tick 3 triggers DELETE -> 404 -> PendingReconcile + enqueues QueryOrder + QueryBalances.
        runner.tick_once(TsMs::from_millis(10_600)).await.unwrap();
        // Tick 4 (10_800 ms, > 112 ms after Tick 3): executes QueryOrder (FILLED) + QueryBalances!
        runner.tick_once(TsMs::from_millis(10_800)).await.unwrap();

        assert_eq!(runner.fills_total(), 1);
        assert_eq!(
            runner.latest_balances().free_quote,
            QuoteAmount::parse_wire("990.00").unwrap()
        );
        assert_eq!(runner.latest_balances().free_base, tracked.base_size);
    }

    #[tokio::test]
    async fn wiremock_post_500_enters_pending_reconcile_by_cid_with_zero_duplicate_post() {
        let server = MockServer::start().await;
        let mut runner = setup_runner_with_balances(&server, "25000", "250").await;

        // Tick 1: POST /1.0/orders returns HTTP 500 -> MUST enter PendingReconcile (ZERO duplicate POST!).
        server.reset().await;
        mount_book(&server, "99.95", "100.05", 10_200).await;
        Mock::given(method("POST"))
            .and(path("/api/1.0/orders"))
            .respond_with(ResponseTemplate::new(500).set_body_string("internal server error"))
            .expect(1)
            .mount(&server)
            .await;
        runner.tick_once(TsMs::from_millis(10_200)).await.unwrap();

        let tracked = runner
            .reconciler()
            .shadow()
            .slots()
            .iter()
            .flatten()
            .next()
            .cloned()
            .unwrap();
        let ShadowOrderState::PendingReconcile {
            client_order_id: cid,
            ..
        } = tracked.state
        else {
            panic!(
                "expected PendingReconcile after POST 500, got {:?}",
                tracked.state
            );
        };
        // OrdersMutate backoff MUST NOT block MarketData (`AUD-011`)!
        assert_eq!(runner.retry_attempt(EndpointFamily::MarketData), 0);
        assert!(runner.retry_attempt(EndpointFamily::OrdersMutate) >= 1);

        // Tick 2 (10_400 ms, within PENDING_RECONCILE_GRACE_MS = 2000ms):
        // ActiveOrders returns the order matched by `client_order_id` -> recovers to RestingActive with ZERO extra POST!
        server.reset().await;
        mount_book(&server, "99.95", "100.05", 10_400).await;
        Mock::given(method("GET"))
            .and(path("/api/1.0/orders/active"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "data": [{
                    "venue_order_id": "ord-recovered-500",
                    "client_order_id": cid.to_hyphenated_string(),
                    "symbol": "SOL-USD",
                    "side": match tracked.side { BarSide::Buy => "buy", BarSide::Sell => "sell" },
                    "price": tracked.price.to_string(),
                    "base_size": tracked.base_size.to_string(),
                    "filled_size": "0",
                    "state": "active"
                }]
            })))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/api/1.0/orders"))
            .respond_with(ResponseTemplate::new(200))
            .expect(0)
            .mount(&server)
            .await;

        runner.tick_once(TsMs::from_millis(10_400)).await.unwrap();
        let recovered = runner.reconciler().shadow().get(tracked.slot).unwrap();
        assert!(matches!(
            recovered.state,
            ShadowOrderState::RestingActive {
                ref venue_order_id,
                ..
            } if venue_order_id.as_str() == "ord-recovered-500"
        ));
    }

    #[tokio::test]
    async fn wiremock_delete_429_retries_after_retry_after_without_deadlock() {
        let server = MockServer::start().await;
        let mut runner = setup_runner_with_balances(&server, "1000.00", "0").await;

        // Tick 1: place order `ord-429-del`.
        server.reset().await;
        mount_book(&server, "9.99", "10.01", 10_200).await;
        Mock::given(method("POST"))
            .and(path("/api/1.0/orders"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "data": {
                    "venue_order_id": "ord-429-del",
                    "client_order_id": "550e8400-e29b-41d4-a716-446655440010",
                    "state": "new"
                }
            })))
            .expect(1)
            .mount(&server)
            .await;
        runner.tick_once(TsMs::from_millis(10_200)).await.unwrap();

        let tracked = runner
            .reconciler()
            .shadow()
            .slots()
            .iter()
            .flatten()
            .next()
            .cloned()
            .unwrap();

        // Promote to RestingActive, then drop available quote so DesiredBook.buys becomes empty.
        runner.apply_inbound_event(VenueEvent::ActiveOrdersReport {
            orders: vec![crate::domain::ObservedOrderSnapshot {
                venue_order_id: VenueOrderId::new("ord-429-del").unwrap(),
                client_order_id: None,
                side: BarSide::Buy,
                price: tracked.price,
                original_base_size: tracked.base_size,
                filled_base_size: BaseQty::ZERO,
                is_active: true,
            }],
            total_account_active: 1,
            at: TsMs::from_millis(10_400),
        });
        runner.apply_inbound_event(VenueEvent::BalancesReport {
            balances: BalanceSnapshot {
                free_quote: QuoteAmount::parse_wire("0.10").unwrap(),
                reserved_quote: QuoteAmount::ZERO,
                free_base: BaseQty::ZERO,
                reserved_base: BaseQty::ZERO,
            },
            at: TsMs::from_millis(10_500),
        });

        // Tick 2 (10_600 ms): CancelOrder fires and receives HTTP 429 + Retry-After: 300 (ms).
        server.reset().await;
        mount_book(&server, "9.99", "10.01", 10_600).await;
        Mock::given(method("DELETE"))
            .and(path("/api/1.0/orders/ord-429-del"))
            .respond_with(
                ResponseTemplate::new(429)
                    .insert_header("Retry-After", "300")
                    .set_body_string("rate limited"),
            )
            .expect(1)
            .mount(&server)
            .await;

        runner.tick_once(TsMs::from_millis(10_600)).await.unwrap();
        // Order MUST revert to RestingActive (NOT deadlocked in Canceling!).
        assert!(matches!(
            runner
                .reconciler()
                .shadow()
                .get(tracked.slot)
                .map(|o| &o.state),
            Some(ShadowOrderState::RestingActive { .. })
        ));

        // Tick 3 (10_750 ms < 10_600 + 300 ms): pacer holds DELETE until Retry-After expires.
        server.reset().await;
        mount_book(&server, "9.99", "10.01", 10_750).await;
        Mock::given(method("DELETE"))
            .and(path("/api/1.0/orders/ord-429-del"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({})))
            .expect(0)
            .mount(&server)
            .await;
        runner.tick_once(TsMs::from_millis(10_750)).await.unwrap();

        // Tick 4 (11_000 ms >= 10_600 + 300 ms): DELETE retries automatically and succeeds -> slot Idle!
        server.reset().await;
        mount_book(&server, "9.99", "10.01", 11_000).await;
        Mock::given(method("DELETE"))
            .and(path("/api/1.0/orders/ord-429-del"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({})))
            .expect(1)
            .mount(&server)
            .await;
        runner.tick_once(TsMs::from_millis(11_000)).await.unwrap();
        assert!(runner.reconciler().shadow().get(tracked.slot).is_none());
    }

    #[tokio::test]
    async fn wiremock_strategy_allocatable_balances_has_zero_double_count_on_hb0_and_releases_on_cancel()
     {
        let server = MockServer::start().await;
        let mut runner = setup_runner_with_balances(&server, "100.00", "10.00").await;

        // Tick 1 (hb[0]): POST Buy order accepted at ~10.00, while latest_balances still has reserved_quote = 0.
        server.reset().await;
        mount_book(&server, "9.99", "10.01", 10_200).await;
        Mock::given(method("POST"))
            .and(path("/api/1.0/orders"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "data": {
                    "venue_order_id": "ord-hb0",
                    "client_order_id": "550e8400-e29b-41d4-a716-446655440020",
                    "state": "new"
                }
            })))
            .expect(1)
            .mount(&server)
            .await;
        runner.tick_once(TsMs::from_millis(10_200)).await.unwrap();

        let bot_res = runner.reconciler().reserved_bot_balances();
        assert!(bot_res.reserved_quote > QuoteAmount::ZERO);
        assert_eq!(runner.latest_balances().reserved_quote, QuoteAmount::ZERO);

        // Zero double-counting: total_quote MUST be exactly 100.00 (NOT 100.00 + bot_res!).
        let alloc_hb0 = runner.strategy_allocatable_balances();
        assert_eq!(
            alloc_hb0.total_quote().unwrap(),
            QuoteAmount::parse_wire("100.00").unwrap()
        );
        assert_eq!(
            alloc_hb0.total_base().unwrap(),
            BaseQty::parse_wire("10.00").unwrap()
        );

        // After QueryBalances reports venue reserved_quote = order_reserve, total_quote stays 100.00,
        // and clean CancelAccepted(200) moves reserve back to free_quote without double-counting!
        let tracked = runner
            .reconciler()
            .shadow()
            .slots()
            .iter()
            .flatten()
            .next()
            .cloned()
            .unwrap();
        let step_q = runner.engine().unwrap().rules().quote_settle_step;
        let order_reserve =
            QuoteAmount::settle_buy_ceil(tracked.price, tracked.base_size, step_q).unwrap();
        let venue_free = QuoteAmount::parse_wire("100.00")
            .unwrap()
            .checked_sub(order_reserve)
            .unwrap();
        runner.apply_inbound_event(VenueEvent::BalancesReport {
            balances: BalanceSnapshot {
                free_quote: venue_free,
                reserved_quote: order_reserve,
                free_base: BaseQty::parse_wire("10.00").unwrap(),
                reserved_base: BaseQty::ZERO,
            },
            at: TsMs::from_millis(10_300),
        });
        assert_eq!(
            runner
                .strategy_allocatable_balances()
                .total_quote()
                .unwrap(),
            QuoteAmount::parse_wire("100.00").unwrap()
        );

        runner.apply_inbound_event(VenueEvent::CancelAccepted {
            slot: Some(tracked.slot),
            venue_order_id: VenueOrderId::new("ord-hb0").unwrap(),
            was_not_found_404: false,
            at: TsMs::from_millis(10_400),
        });
        assert_eq!(
            runner.latest_balances().free_quote,
            QuoteAmount::parse_wire("100.00").unwrap()
        );
        assert_eq!(runner.latest_balances().reserved_quote, QuoteAmount::ZERO);
        assert_eq!(
            runner
                .strategy_allocatable_balances()
                .total_quote()
                .unwrap(),
            QuoteAmount::parse_wire("100.00").unwrap()
        );
    }

    #[tokio::test]
    async fn wiremock_shutdown_kill_switch_enforces_112ms_pacing_between_fallback_cancels() {
        let server = MockServer::start().await;
        let mut runner = setup_runner_with_balances(&server, "25000", "250").await;

        server.reset().await;
        // CancelAllOrders fails with 500 -> triggers QueryActiveOrders + paced per-order DELETE fallback.
        Mock::given(method("DELETE"))
            .and(path("/api/1.0/orders"))
            .respond_with(ResponseTemplate::new(500).set_body_string("cancel all failed"))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/api/1.0/orders/active"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "data": [
                    {
                        "venue_order_id": "ks-1",
                        "symbol": "SOL-USD",
                        "side": "buy",
                        "price": "99.00",
                        "base_size": "0.10",
                        "state": "active"
                    },
                    {
                        "venue_order_id": "ks-2",
                        "symbol": "SOL-USD",
                        "side": "buy",
                        "price": "98.00",
                        "base_size": "0.10",
                        "state": "active"
                    },
                    {
                        "venue_order_id": "ks-3",
                        "symbol": "SOL-USD",
                        "side": "sell",
                        "price": "101.00",
                        "base_size": "0.10",
                        "state": "active"
                    }
                ]
            })))
            .expect(1)
            .mount(&server)
            .await;
        for vid in ["ks-1", "ks-2", "ks-3"] {
            Mock::given(method("DELETE"))
                .and(path(format!("/api/1.0/orders/{vid}")))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!({})))
                .expect(1)
                .mount(&server)
                .await;
        }

        let t0 = Instant::now();
        runner.shutdown_kill_switch(TsMs::from_millis(20_000)).await;
        let elapsed = t0.elapsed();

        // 1 CancelAllOrders + 3 fallback CancelOrders => at least 3 * 112 ms spacing (`336 ms`).
        assert!(
            elapsed >= Duration::from_millis(3 * CLIENT_MIN_INTERVAL_MS),
            "expected >= {} ms pacing in shutdown_kill_switch, got {:?}",
            3 * CLIENT_MIN_INTERVAL_MS,
            elapsed
        );
    }

    #[tokio::test]
    async fn wiremock_decoupled_backoffs_and_stale_book_freezes_deadband_on_pending_fill() {
        let server = MockServer::start().await;
        let mut runner = setup_runner_with_balances(&server, "25000", "250").await;

        // Tick 1: valid book establishes DeadbandWindow and EMA anchor at post-await timestamp >= 10_200.
        server.reset().await;
        mount_book(&server, "99.95", "100.05", 10_200).await;
        Mock::given(method("POST"))
            .and(path("/api/1.0/orders"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "data": {
                    "venue_order_id": "ord-freeze",
                    "client_order_id": "550e8400-e29b-41d4-a716-446655440030",
                    "state": "new"
                }
            })))
            .mount(&server)
            .await;
        runner.tick_once(TsMs::from_millis(10_200)).await.unwrap();

        let anchor_before = runner.engine().unwrap().anchor().last_max_ts().unwrap();
        let db_before = runner.engine().unwrap().deadband().max_ts().unwrap();
        assert!(anchor_before >= TsMs::from_millis(10_200));
        assert!(db_before >= TsMs::from_millis(10_200));

        // Trigger OrdersRead transient backoff (does NOT affect MarketData or OrdersMutate)
        // AND then OrdersMutate PlaceAccepted MUST NOT reset OrdersRead backoff!
        runner.apply_inbound_event(VenueEvent::TransientReadError {
            family: EndpointFamily::OrdersRead,
            message: String::from("read 500"),
            at: TsMs::from_millis(10_300),
        });
        assert_eq!(runner.retry_attempt(EndpointFamily::OrdersRead), 1);
        assert_eq!(runner.retry_attempt(EndpointFamily::MarketData), 0);

        runner.apply_inbound_event(VenueEvent::PlaceAccepted {
            slot: SlotIdx::from_usize(10).unwrap(),
            client_order_id: ClientCid::stamp_random_v4([0x55; 16]),
            venue_order_id: VenueOrderId::new("ord-other").unwrap(),
            at: TsMs::from_millis(10_350),
        });
        // Successful OrdersMutate MUST NOT clear OrdersRead backoff (`AUD-011`)!
        assert_eq!(runner.retry_attempt(EndpointFamily::OrdersRead), 1);

        // Queue a pending fill and run tick_once at t=20_000 while MarketData returns 500:
        // DeadbandWindow & EMA anchor MUST stay frozen at original tick timestamp (`AUD-011`).
        server.reset().await;
        Mock::given(method("GET"))
            .and(path("/api/1.0/order-book/SOL-USD"))
            .respond_with(ResponseTemplate::new(500).set_body_string("book error"))
            .mount(&server)
            .await;
        runner.pending_fills.push(ConfirmedFill {
            slot: SlotIdx::from_usize(99).unwrap(),
            side: BarSide::Buy,
            price: Price::parse_wire("99.95").unwrap(),
            base_size: BaseQty::parse_wire("0.10").unwrap(),
            ts: TsMs::from_millis(20_000),
        });
        runner.tick_once(TsMs::from_millis(20_000)).await.unwrap();

        assert_eq!(
            runner.engine().unwrap().anchor().last_max_ts(),
            Some(anchor_before)
        );
        assert_eq!(
            runner.engine().unwrap().deadband().max_ts(),
            Some(db_before)
        );
    }

    #[tokio::test]
    #[ignore = "requires live REVX_API_KEY and SIGNING_KEY_PATH"]
    async fn live_strategy_smoke_test() -> Result<(), revx_client::Error> {
        let client = Client::from_env()?;

        // Resolve pair from process env or local `.env` without hardcoding any currency ticker:
        let proc_base = std::env::var(ENV_TARGET_BASE_CURRENCY).ok();
        let proc_quote = std::env::var(ENV_TARGET_FIAT_CURRENCY).ok();
        let dotenv_raw = std::fs::read_to_string(DEFAULT_DOTENV_FILENAME).ok();
        let pair = resolve_trading_pair(
            proc_base.as_deref(),
            proc_quote.as_deref(),
            dotenv_raw.as_deref(),
        )
        .map_err(|e| revx_client::Error::InvalidRequest(e.to_string()))?;

        let mut adapter = RevxVenueAdapter::new(client.clone(), pair.clone());
        let rules: PairRules = adapter
            .load_pair_rules(&pair)
            .await
            .map_err(|e| revx_client::Error::InvalidRequest(e.to_string()))?;

        let balances_val = client.balances().await?;
        let balances = RevxVenueAdapter::parse_balances_json(&pair, &balances_val)
            .map_err(|e| revx_client::Error::InvalidRequest(e.to_string()))?;

        let book_resp = client.order_book(&pair.symbol_dash(), Some(5)).await?;
        let (Some(best_bid_lvl), Some(best_ask_lvl)) =
            (book_resp.data.bids.first(), book_resp.data.asks.first())
        else {
            eprintln!(
                "[live-smoke] WARN: empty order book for {}; skipping passive placement",
                pair.symbol_dash()
            );
            return Ok(());
        };
        let (Ok(bid_px), Ok(ask_px)) = (
            Price::parse_wire(&best_bid_lvl.price),
            Price::parse_wire(&best_ask_lvl.price),
        ) else {
            return Err(revx_client::Error::InvalidRequest(
                "invalid BBO decimal strings".into(),
            ));
        };
        if bid_px >= ask_px {
            eprintln!("[live-smoke] WARN: crossed/locked book; skipping passive placement");
            return Ok(());
        }

        // Place deep passive Buy order 5% below best bid (well outside spread):
        let deep_raw = bid_px.as_decimal().to_f64() * 0.95;
        let passive_buy_px = Price::snap_from_raw_f64(deep_raw, rules.price_step, RoundMode::Down)
            .map_err(|e| revx_client::Error::InvalidRequest(e.to_string()))?;

        // Compute minimum valid base_size >= max(min_base_size, ceil(min_quote_size / passive_buy_px)):
        let step_notional = passive_buy_px
            .as_decimal()
            .checked_mul(rules.base_step.as_decimal())
            .map_err(|e| revx_client::Error::InvalidRequest(e.to_string()))?;
        let (mut steps_for_quote, rem_nz) = rules
            .min_quote_size
            .as_decimal()
            .step_div_rem(step_notional)
            .map_err(|e| revx_client::Error::InvalidRequest(e.to_string()))?;
        if rem_nz {
            steps_for_quote = steps_for_quote.saturating_add(1);
        }
        let min_from_quote_m = steps_for_quote
            .checked_mul(rules.base_step.as_decimal().mantissa())
            .ok_or_else(|| revx_client::Error::InvalidRequest("base size overflow".into()))?;
        let min_from_quote =
            BaseQty::from_raw(min_from_quote_m, rules.base_step.as_decimal().scale())
                .map_err(|e| revx_client::Error::InvalidRequest(e.to_string()))?;
        let order_size = if min_from_quote > rules.min_base_size {
            min_from_quote
        } else {
            rules.min_base_size
        };

        let required_quote =
            QuoteAmount::settle_buy_ceil(passive_buy_px, order_size, rules.quote_settle_step)
                .map_err(|e| revx_client::Error::InvalidRequest(e.to_string()))?;
        if balances.free_quote < required_quote {
            eprintln!(
                "[live-smoke] WARN: free quote balance ({}) < required test notional ({}); skipping placement",
                balances.free_quote, required_quote
            );
            return Ok(());
        }

        let cid = RandomV4CidSource.next_cid();
        let place_req = RevxVenueAdapter::build_post_only_limit_order(
            &pair,
            cid,
            BarSide::Buy,
            passive_buy_px,
            order_size,
        )
        .map_err(|e| revx_client::Error::InvalidRequest(e.to_string()))?;

        match client.place_order(place_req).await {
            Ok(receipt) => {
                let vid = receipt.data.venue_order_id;
                if let Err(cancel_err) = client.cancel_order(&vid).await {
                    if cancel_err.is_ambiguous_execution() || !cancel_err.is_order_rejected() {
                        let _ = client.cancel_all_orders().await;
                    }
                    if !cancel_err.is_order_rejected() {
                        return Err(cancel_err);
                    }
                }
            }
            Err(err) if err.is_ambiguous_execution() => {
                let _ = client.cancel_all_orders().await;
                return Err(err);
            }
            Err(err) if err.is_order_rejected() => {
                eprintln!("[live-smoke] WARN: venue rejected test order ({err}); skipping");
            }
            Err(err) => return Err(err),
        }

        Ok(())
    }
}
