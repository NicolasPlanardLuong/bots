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

use crate::config::{CLIENT_MIN_INTERVAL_MS, LiveRunConfig, MAX_TOTAL_ACTIVE_ORDERS};
use crate::core::{EngineError, StrategyEngine, TickStepInput};
use crate::domain::{
    BalanceSnapshot, BarSide, BookTick, ClientCid, ConfirmedFill, DesiredBook, QuoteAmount,
    QuoteIntent, TsMs, VenueCommand, VenueEvent,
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
    read_retry_attempt: u32,
    next_read_backoff_until: TsMs,
    last_heartbeat_at: Option<TsMs>,
    fills_total: u64,
    put_422_total: u64,
}

impl<P: VenuePort, C: CidSource> LiveRunner<P, C> {
    /// Operational heartbeat logging interval in milliseconds (`15,000 ms`).
    pub const HEARTBEAT_INTERVAL_MS: u64 = 15_000;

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
            read_retry_attempt: 0,
            next_read_backoff_until: TsMs::from_millis(0),
            last_heartbeat_at: None,
            fills_total: 0,
            put_422_total: 0,
        }
    }

    fn apply_inbound_event(&mut self, event: VenueEvent) {
        match &event {
            VenueEvent::BalancesReport { balances, .. } => {
                self.latest_balances = *balances;
                self.read_retry_attempt = 0;
            }
            VenueEvent::PlaceAccepted {
                slot,
                venue_order_id,
                client_order_id,
                ..
            } => {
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
                info!(
                    pair = %self.config.pair,
                    slot = slot.get(),
                    old_venue_order_id = old_venue_order_id.as_str(),
                    new_venue_order_id = new_venue_order_id.as_str(),
                    client_order_id = %new_client_order_id.to_hyphenated_string(),
                    "live order replaced with new venue_order_id"
                );
            }
            VenueEvent::ReplaceRejected422 {
                slot,
                venue_order_id,
                insufficient_funds,
                ..
            } => {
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
                warn!(
                    pair = %self.config.pair,
                    slot = slot.get(),
                    client_order_id = %client_order_id.to_hyphenated_string(),
                    insufficient_funds = *insufficient_funds,
                    "POST place_order rejected"
                );
            }
            VenueEvent::RateLimited429 {
                family,
                retry_after_ms,
                ..
            } => {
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
                ..
            } => {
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
                ..
            } => {
                warn!(
                    pair = %self.config.pair,
                    ?slot,
                    ?family,
                    ?client_order_id,
                    ?venue_order_id,
                    "ambiguous execution on mutation; latching PendingReconcile"
                );
            }
            VenueEvent::TransientReadError {
                family,
                message,
                at,
            } => {
                self.read_retry_attempt = self.read_retry_attempt.saturating_add(1).min(6);
                let base_backoff = 100u64.saturating_mul(1u64 << self.read_retry_attempt);
                // Deterministic pseudo-jitter from logical timestamp bits (`0..63 ms`):
                let jitter_ms = at.as_millis() & 0x3f;
                let wait_ms = (base_backoff + jitter_ms).min(5_000);
                self.next_read_backoff_until = at.saturating_add_ms(wait_ms);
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
            _ => {
                self.read_retry_attempt = 0;
            }
        }

        let newly_confirmed = self.reconciler.on_venue_event(event);
        for fill in newly_confirmed {
            self.fills_total = self.fills_total.saturating_add(1);
            self.settle_local_fill(&fill);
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
                    if self.latest_balances.reserved_quote >= debit {
                        if let Ok(rem) = self.latest_balances.reserved_quote.checked_sub(debit) {
                            self.latest_balances.reserved_quote = rem;
                        }
                    } else if let Ok(rem) = self.latest_balances.free_quote.checked_sub(debit) {
                        self.latest_balances.free_quote = rem;
                    }
                }
                if let Ok(sum) = self.latest_balances.free_base.checked_add(fill.base_size) {
                    self.latest_balances.free_base = sum;
                }
            }
            BarSide::Sell => {
                if self.latest_balances.reserved_base >= fill.base_size {
                    if let Ok(rem) = self
                        .latest_balances
                        .reserved_base
                        .checked_sub(fill.base_size)
                    {
                        self.latest_balances.reserved_base = rem;
                    }
                } else if let Ok(rem) = self.latest_balances.free_base.checked_sub(fill.base_size) {
                    self.latest_balances.free_base = rem;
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

    fn strategy_allocatable_balances(&self) -> BalanceSnapshot {
        let bot_res = self.reconciler.reserved_bot_balances();
        // Clamp bot reserved amounts so they never double-count beyond venue-reported `reserved_*` when fresh,
        // while ensuring strategy sees `free + bot_reserved`.
        let res_q = if self.latest_balances.reserved_quote > QuoteAmount::ZERO {
            if bot_res.reserved_quote <= self.latest_balances.reserved_quote {
                bot_res.reserved_quote
            } else {
                self.latest_balances.reserved_quote
            }
        } else {
            bot_res.reserved_quote
        };
        let res_b = if !self.latest_balances.reserved_base.is_zero() {
            if bot_res.reserved_base <= self.latest_balances.reserved_base {
                bot_res.reserved_base
            } else {
                self.latest_balances.reserved_base
            }
        } else {
            bot_res.reserved_base
        };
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
        let active_evt = self
            .port
            .execute_command(now, VenueCommand::QueryActiveOrders)
            .await;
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
                self.shutdown_kill_switch(now).await;
                return Err(LiveRunError::FatalHalt(msg));
            }
            _ => {}
        }
        self.apply_inbound_event(active_evt);

        let mut logical_ts = now;
        for vid in residual_pair_ids {
            info!(
                pair = %self.config.pair,
                venue_order_id = vid.as_str(),
                "canceling residual pre-existing order on configured pair during startup preflight"
            );
            let cancel_evt = self
                .port
                .execute_command(
                    logical_ts,
                    VenueCommand::CancelOrder {
                        slot: None,
                        venue_order_id: vid,
                    },
                )
                .await;
            if let VenueEvent::FatalError { reason, .. } = &cancel_evt {
                let msg = reason.clone();
                self.apply_inbound_event(cancel_evt);
                self.shutdown_kill_switch(logical_ts).await;
                return Err(LiveRunError::FatalHalt(msg));
            }
            self.apply_inbound_event(cancel_evt);
            logical_ts = logical_ts.saturating_add_ms(CLIENT_MIN_INTERVAL_MS);
        }
        // Residual pre-existing orders were canceled directly above; clear duplicate follow-up cancels.
        self.reconciler.clear_pending_follow_ups();

        // 2. Load initial account balances (`QueryBalances`).
        let bal_evt = self
            .port
            .execute_command(logical_ts, VenueCommand::QueryBalances)
            .await;
        if let VenueEvent::FatalError { reason, .. } = &bal_evt {
            let msg = reason.clone();
            self.apply_inbound_event(bal_evt);
            self.shutdown_kill_switch(logical_ts).await;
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

        // 1. Poll top-of-book if `MarketData` pacer & transient read backoff permit (`REQ-EXEC-002`).
        let mut polled_tick: Option<BookTick> = None;
        let mut received_book_response = false;
        if now >= self.next_read_backoff_until && self.reconciler.can_poll_market_data(now) {
            self.reconciler.record_market_data_polled(now);
            let t0 = Instant::now();
            match self.port.poll_book_tick(&self.config.pair, now).await {
                Ok(maybe_tick) => {
                    received_book_response = true;
                    self.read_retry_attempt = 0;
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
                Err(evt) => {
                    self.apply_inbound_event(evt);
                    if let Some(reason) = self.reconciler.fatal_halt_reason() {
                        let msg = reason.to_string();
                        self.shutdown_kill_switch(now).await;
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
                        let step_ts = if bt.ts() > now { bt.ts() } else { now };
                        (step_ts, Some(bt.best_bid()), Some(bt.best_ask()))
                    }
                    None => (now, None, None),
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
            now,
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
                    None => "orphan_cleanup",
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
            let evt = self.port.execute_command(now, cmd).await;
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
                self.shutdown_kill_switch(now).await;
                return Err(LiveRunError::FatalHalt(msg));
            }
        }

        self.maybe_emit_heartbeat(now);

        Ok(())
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
        let deadband_bps = engine.deadband().current().unwrap_or(0.0) * 10_000.0;
        let grid_shift_bps = engine.shift_ln() * 10_000.0;

        let buy_bars = format_desired_bars(&self.last_desired.buys);
        let sell_bars = format_desired_bars(&self.last_desired.sells);
        let tracked_orders = self.reconciler.shadow().occupied_count();

        let alloc = self.strategy_allocatable_balances();
        let q_tot = alloc.total_quote().map_or(0.0, |q| q.as_decimal().to_f64());
        let b_tot = alloc.total_base().map_or(0.0, |b| b.as_decimal().to_f64());
        let equity_quote = q_tot + b_tot * mid;

        info!(
            pair = %self.config.pair,
            mid = format_args!("{mid:.4}"),
            ema_anchor = format_args!("{ema_anchor:.4}"),
            deadband_bps = format_args!("{deadband_bps:.3}"),
            grid_shift_bps = format_args!("{grid_shift_bps:.2}"),
            buy_bars = %buy_bars,
            sell_bars = %sell_bars,
            tracked_orders,
            free_quote = %self.latest_balances.free_quote,
            free_base = %self.latest_balances.free_base,
            equity_quote = format_args!("{equity_quote:.4}"),
            fills_total = self.fills_total,
            put_422_total = self.put_422_total,
            "heartbeat"
        );
    }

    /// Runs the continuous non-blocking polling loop until `shutdown_signal` resolves or a fatal error occurs.
    pub async fn run_until_shutdown<F>(&mut self, shutdown_signal: F) -> Result<(), LiveRunError>
    where
        F: Future<Output = ()>,
    {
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
        let evt = self
            .port
            .execute_command(now, VenueCommand::CancelAllOrders)
            .await;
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
                let verify = self
                    .port
                    .execute_command(
                        now.saturating_add_ms(CLIENT_MIN_INTERVAL_MS),
                        VenueCommand::QueryActiveOrders,
                    )
                    .await;
                if let VenueEvent::ActiveOrdersReport { orders, .. } = &verify {
                    for snap in orders {
                        if snap.is_active {
                            let _ = self
                                .port
                                .execute_command(
                                    now.saturating_add_ms(2 * CLIENT_MIN_INTERVAL_MS),
                                    VenueCommand::CancelOrder {
                                        slot: None,
                                        venue_order_id: snap.venue_order_id.clone(),
                                    },
                                )
                                .await;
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
