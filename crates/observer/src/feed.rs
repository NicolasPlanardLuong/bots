//! Isolation par sub-account (`FeedRuntime`), collecte `order_book`/`trades`/`health` et backoff (`REQ-OBS-003`..`REQ-OBS-009`, `REQ-OBS-012`).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::time::Duration;

use domain::{
    BookLevelRecord, ErrorCountSummary, HealthBalancesResult, HealthOrdersResult,
    ObservationRecord, ShutdownReason, TradingPair,
};
use revx_client::{ActiveOrdersQuery, Client, Error, ErrorKind, PriceLevel, TradeQuery};
use serde_json::Value;
use tokio::sync::{mpsc, watch};
use tokio::time::MissedTickBehavior;

use crate::pairs_parser::{extract_venue_ts_ms, parse_pair_rules};
use crate::redact::redact_error;
use crate::trades_dedup::{
    FetchedTrade, MAX_TRADE_PAGES_PER_CYCLE, TRADE_DEDUP_MAX_ENTRIES, TRADE_DEDUP_WINDOW_MS,
    TRADE_INITIAL_LOOKBACK_MS, TRADE_OVERLAP_MS, TradeDeduper, compute_trade_window, map_side,
};
use crate::writer::{ClockOrigin, WriterCommand, current_epoch_ms, trigger_shutdown};

const PAIRS_MAX_ATTEMPTS: usize = 5;
const PAIRS_BACKOFF_MS: [u64; 5] = [200, 400, 800, 1600, 3200];
const DEFAULT_RATE_LIMIT_WAIT_MS: u64 = 250;
const TRANSIENT_BASE_MS: u64 = 200;
const TRANSIENT_MAX_MS: u64 = 10_000;

/// Compteurs atomiques d'erreurs transport partagés sur la session.
#[derive(Debug, Default)]
pub struct AtomicErrorCounts {
    pub fatal: AtomicU64,
    pub rate_limited: AtomicU64,
    pub transient: AtomicU64,
    pub ambiguous_execution: AtomicU64,
    pub order_rejected: AtomicU64,
    pub invalid_request: AtomicU64,
    pub pagination_truncated: AtomicU64,
}

impl AtomicErrorCounts {
    pub fn record_kind(&self, kind: ErrorKind) {
        match kind {
            ErrorKind::Fatal => self.fatal.fetch_add(1, Ordering::Relaxed),
            ErrorKind::RateLimited => self.rate_limited.fetch_add(1, Ordering::Relaxed),
            ErrorKind::Transient => self.transient.fetch_add(1, Ordering::Relaxed),
            ErrorKind::AmbiguousExecution => {
                self.ambiguous_execution.fetch_add(1, Ordering::Relaxed)
            }
            ErrorKind::OrderRejected => self.order_rejected.fetch_add(1, Ordering::Relaxed),
            ErrorKind::InvalidRequest => self.invalid_request.fetch_add(1, Ordering::Relaxed),
        };
    }

    pub fn record_pagination_truncated(&self) {
        self.pagination_truncated.fetch_add(1, Ordering::Relaxed);
    }

    pub fn snapshot(&self) -> ErrorCountSummary {
        ErrorCountSummary {
            fatal: self.fatal.load(Ordering::Relaxed),
            rate_limited: self.rate_limited.load(Ordering::Relaxed),
            transient: self.transient.load(Ordering::Relaxed),
            ambiguous_execution: self.ambiguous_execution.load(Ordering::Relaxed),
            order_rejected: self.order_rejected.load(Ordering::Relaxed),
            invalid_request: self.invalid_request.load(Ordering::Relaxed),
            pagination_truncated: self.pagination_truncated.load(Ordering::Relaxed),
        }
    }
}

/// État global partagé par tous les flux de la session d'observation.
pub struct ObserverShared {
    pub clock: ClockOrigin,
    pub session_id: String,
    pub started_epoch_ms: u64,
    pub total_feeds: u32,
    pub fail_fast: bool,
    pub dropped_records: Arc<AtomicU64>,
    pub skipped_ticks: AtomicU64,
    pub fatal_feeds_count: AtomicU32,
    pub error_counts: AtomicErrorCounts,
    pub data_tx: mpsc::Sender<ObservationRecord>,
    pub ctrl_tx: mpsc::Sender<WriterCommand>,
    pub shutdown_tx: watch::Sender<Option<ShutdownReason>>,
}

impl ObserverShared {
    /// Émet un enregistrement de données de manière non bloquante (comptabilise `dropped_records` si saturé).
    pub fn emit_data(&self, record: ObservationRecord) {
        if let Err(tokio::sync::mpsc::error::TrySendError::Full(_)) = self.data_tx.try_send(record)
        {
            self.dropped_records.fetch_add(1, Ordering::Relaxed);
        }
    }
}

/// Contexte isolé d'un sub-account `--feed`, partagé uniquement entre ses 3 tâches (`order_book`, `trades`, `health`).
pub struct FeedRuntime {
    pub label: String,
    pub symbol: TradingPair,
    pub client: Client,
    pub cooldown_until_mono_us: AtomicU64,
    pub fatal_marked: AtomicBool,
    pub feed_stop_tx: watch::Sender<bool>,
    pub shared: Arc<ObserverShared>,
}

impl FeedRuntime {
    pub fn new(
        label: String,
        symbol: TradingPair,
        client: Client,
        shared: Arc<ObserverShared>,
    ) -> Self {
        let (feed_stop_tx, _) = watch::channel(false);
        Self {
            label,
            symbol,
            client,
            cooldown_until_mono_us: AtomicU64::new(0),
            fatal_marked: AtomicBool::new(false),
            feed_stop_tx,
            shared,
        }
    }

    /// Met à jour le cooldown partagé entre les tâches de ce sub-account (`REQ-OBS-009`).
    pub fn set_cooldown(&self, wait: Duration) {
        let now = self.shared.clock.mono_us();
        let wait_us = u64::try_from(wait.as_micros()).unwrap_or(u64::MAX);
        let until = now.saturating_add(wait_us);
        self.cooldown_until_mono_us
            .fetch_max(until, Ordering::Relaxed);
    }

    /// Marque ce flux comme fatal (idempotent par flux) et applique `--fail-fast` / `AllFeedsFatal`.
    pub fn mark_fatal(&self) {
        if !self.fatal_marked.swap(true, Ordering::AcqRel) {
            let _ = self.feed_stop_tx.send(true);
            let fatal_now = self.shared.fatal_feeds_count.fetch_add(1, Ordering::AcqRel) + 1;
            if self.shared.fail_fast {
                trigger_shutdown(&self.shared.shutdown_tx, ShutdownReason::FailFastFatal);
            } else if fatal_now >= self.shared.total_feeds {
                trigger_shutdown(&self.shared.shutdown_tx, ShutdownReason::AllFeedsFatal);
            }
        }
    }

    /// Attend la fin d'un éventuel cooldown actif tout en restant immédiatement annulable sur arrêt.
    pub async fn wait_cooldown(
        &self,
        shutdown_rx: &mut watch::Receiver<Option<ShutdownReason>>,
        feed_stop_rx: &mut watch::Receiver<bool>,
    ) -> bool {
        loop {
            if is_cancelled(shutdown_rx, feed_stop_rx) {
                return false;
            }
            let now = self.shared.clock.mono_us();
            let until = self.cooldown_until_mono_us.load(Ordering::Relaxed);
            if until <= now {
                return true;
            }
            let remaining = Duration::from_micros(until - now);
            if !sleep_cancellable(remaining, shutdown_rx, feed_stop_rx).await {
                return false;
            }
        }
    }
}

#[inline]
fn is_cancelled(
    shutdown_rx: &watch::Receiver<Option<ShutdownReason>>,
    feed_stop_rx: &watch::Receiver<bool>,
) -> bool {
    shutdown_rx.borrow().is_some() || *feed_stop_rx.borrow()
}

/// Sleep immédiatement interrompu à réception d'un signal d'arrêt session ou arrêt flux (`REQ-OBS-012`).
pub async fn sleep_cancellable(
    dur: Duration,
    shutdown_rx: &mut watch::Receiver<Option<ShutdownReason>>,
    feed_stop_rx: &mut watch::Receiver<bool>,
) -> bool {
    if is_cancelled(shutdown_rx, feed_stop_rx) {
        return false;
    }
    if dur.is_zero() {
        return true;
    }
    tokio::select! {
        biased;
        _ = shutdown_rx.changed() => false,
        _ = feed_stop_rx.changed() => false,
        () = tokio::time::sleep(dur) => !is_cancelled(shutdown_rx, feed_stop_rx),
    }
}

/// Sleep annulable uniquement par le signal global de session (utilisé pour durée / ticker).
pub async fn sleep_until_shutdown(
    dur: Duration,
    shutdown_rx: &mut watch::Receiver<Option<ShutdownReason>>,
) -> bool {
    if shutdown_rx.borrow().is_some() {
        return false;
    }
    if dur.is_zero() {
        return true;
    }
    tokio::select! {
        biased;
        _ = shutdown_rx.changed() => false,
        () = tokio::time::sleep(dur) => shutdown_rx.borrow().is_none(),
    }
}

/// Capture initiale `pairs()` avec jusqu'à 5 tentatives (`REQ-OBS-005`) puis émission fiable `PairRulesSnapshot`.
pub async fn fetch_initial_pair_rules(feed: &Arc<FeedRuntime>) -> bool {
    let mut shutdown_rx = feed.shared.shutdown_tx.subscribe();
    let mut feed_stop_rx = feed.feed_stop_tx.subscribe();

    for (attempt, &backoff_ms) in PAIRS_BACKOFF_MS.iter().enumerate() {
        if is_cancelled(&shutdown_rx, &feed_stop_rx) {
            return false;
        }
        if !feed
            .wait_cooldown(&mut shutdown_rx, &mut feed_stop_rx)
            .await
        {
            return false;
        }

        let t_send_mono_us = feed.shared.clock.mono_us();
        match feed.client.pairs().await {
            Ok(raw_val) => {
                let t_err_mono_us = feed.shared.clock.mono_us();
                let rules = match parse_pair_rules(&raw_val, &feed.symbol) {
                    Ok(r) => r,
                    Err(_) => {
                        feed.shared
                            .error_counts
                            .record_kind(ErrorKind::InvalidRequest);
                        feed.shared
                            .emit_data(ObservationRecord::TransportErrorEvent {
                                feed_label: feed.label.clone(),
                                symbol: Some(feed.symbol.clone()),
                                endpoint: "pairs".to_string(),
                                t_send_mono_us,
                                t_err_mono_us,
                                t_err_epoch_ms: current_epoch_ms(),
                                rtt_us: t_err_mono_us.saturating_sub(t_send_mono_us),
                                error_kind: "InvalidRequest".to_string(),
                                http_status: None,
                                retry_after_ms: None,
                                message_redacted: "pairs_parse_error".to_string(),
                            });
                        feed.mark_fatal();
                        return false;
                    }
                };

                let raw_payload_json =
                    serde_json::to_string(&raw_val).unwrap_or_else(|_| "{}".to_string());
                let venue_ts_ms = extract_venue_ts_ms(&raw_val);
                let snapshot = ObservationRecord::PairRulesSnapshot {
                    feed_label: feed.label.clone(),
                    symbol: feed.symbol.clone(),
                    venue_ts_ms,
                    rules,
                    raw_payload_json,
                };
                if feed
                    .shared
                    .ctrl_tx
                    .send(WriterCommand::Control(snapshot))
                    .await
                    .is_err()
                {
                    return false;
                }
                return true;
            }
            Err(err) => {
                let t_err_mono_us = feed.shared.clock.mono_us();
                let t_err_epoch_ms = current_epoch_ms();
                let action = handle_api_error(
                    feed,
                    "pairs",
                    Some(&feed.symbol),
                    t_send_mono_us,
                    t_err_mono_us,
                    t_err_epoch_ms,
                    &err,
                );

                match action {
                    ErrorAction::StopFeed => return false,
                    ErrorAction::Cooldown => {
                        if attempt + 1 >= PAIRS_MAX_ATTEMPTS {
                            feed.mark_fatal();
                            return false;
                        }
                        if !feed
                            .wait_cooldown(&mut shutdown_rx, &mut feed_stop_rx)
                            .await
                        {
                            return false;
                        }
                    }
                    ErrorAction::Backoff => {
                        if attempt + 1 >= PAIRS_MAX_ATTEMPTS {
                            feed.mark_fatal();
                            return false;
                        }
                        if !sleep_cancellable(
                            Duration::from_millis(backoff_ms),
                            &mut shutdown_rx,
                            &mut feed_stop_rx,
                        )
                        .await
                        {
                            return false;
                        }
                    }
                    ErrorAction::Continue => {
                        feed.mark_fatal();
                        return false;
                    }
                }
            }
        }
    }

    feed.mark_fatal();
    false
}

/// Boucle maîtresse du ticker `order_book` diffusant `(tick_seq_id, t_tick_mono_us)` via `watch` (`REQ-OBS-006`).
pub async fn run_master_ticker(
    book_interval_ms: u64,
    clock: ClockOrigin,
    tick_tx: watch::Sender<(u64, u64)>,
    mut shutdown_rx: watch::Receiver<Option<ShutdownReason>>,
) {
    let mut interval = tokio::time::interval(Duration::from_millis(book_interval_ms));
    interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut tick_seq_id = 0u64;

    loop {
        tokio::select! {
            biased;
            _ = shutdown_rx.changed() => break,
            _ = interval.tick() => {
                if shutdown_rx.borrow().is_some() {
                    break;
                }
                tick_seq_id = tick_seq_id.saturating_add(1);
                let t_tick_mono_us = clock.mono_us();
                let _ = tick_tx.send((tick_seq_id, t_tick_mono_us));
            }
        }
    }
}

/// Worker `order_book` d'un flux isolé abonné au `watch` maître (`REQ-OBS-006`).
pub async fn run_order_book_worker(
    feed: Arc<FeedRuntime>,
    depth: u32,
    mut tick_rx: watch::Receiver<(u64, u64)>,
) {
    let mut shutdown_rx = feed.shared.shutdown_tx.subscribe();
    let mut feed_stop_rx = feed.feed_stop_tx.subscribe();
    let symbol_hyphenated = feed.symbol.as_hyphenated();
    let mut last_tick_seq = 0u64;
    let mut consecutive_failures = 0u32;

    loop {
        if is_cancelled(&shutdown_rx, &feed_stop_rx) {
            break;
        }
        let (tick_seq_id, t_tick_mono_us) = tokio::select! {
            biased;
            _ = shutdown_rx.changed() => break,
            _ = feed_stop_rx.changed() => break,
            changed = tick_rx.changed() => {
                if changed.is_err() {
                    break;
                }
                *tick_rx.borrow_and_update()
            }
        };

        if tick_seq_id == 0 || tick_seq_id <= last_tick_seq {
            continue;
        }
        if tick_seq_id > last_tick_seq + 1 {
            let skipped = tick_seq_id - last_tick_seq - 1;
            feed.shared
                .skipped_ticks
                .fetch_add(skipped, Ordering::Relaxed);
        }
        last_tick_seq = tick_seq_id;

        if !feed
            .wait_cooldown(&mut shutdown_rx, &mut feed_stop_rx)
            .await
        {
            break;
        }

        let t_send_mono_us = feed.shared.clock.mono_us();
        let t_send_epoch_ms = current_epoch_ms();
        match feed
            .client
            .order_book(&symbol_hyphenated, Some(depth))
            .await
        {
            Ok(resp) => {
                consecutive_failures = 0;
                let t_recv_mono_us = feed.shared.clock.mono_us();
                let t_recv_epoch_ms = current_epoch_ms();
                let venue_ts_ms = resp.metadata.and_then(|m| m.timestamp);
                let depth_limit_usize = depth as usize;

                feed.shared.emit_data(ObservationRecord::OrderBookSample {
                    feed_label: feed.label.clone(),
                    symbol: feed.symbol.clone(),
                    tick_seq_id,
                    t_tick_mono_us,
                    t_send_mono_us,
                    t_recv_mono_us,
                    t_send_epoch_ms,
                    t_recv_epoch_ms,
                    venue_ts_ms,
                    depth_limit: depth,
                    bids: map_levels(&resp.data.bids, depth_limit_usize),
                    asks: map_levels(&resp.data.asks, depth_limit_usize),
                });
            }
            Err(err) => {
                let t_err_mono_us = feed.shared.clock.mono_us();
                let t_err_epoch_ms = current_epoch_ms();
                match handle_api_error(
                    &feed,
                    "order_book",
                    Some(&feed.symbol),
                    t_send_mono_us,
                    t_err_mono_us,
                    t_err_epoch_ms,
                    &err,
                ) {
                    ErrorAction::StopFeed => break,
                    ErrorAction::Cooldown => {
                        if !feed
                            .wait_cooldown(&mut shutdown_rx, &mut feed_stop_rx)
                            .await
                        {
                            break;
                        }
                    }
                    ErrorAction::Backoff => {
                        consecutive_failures = consecutive_failures.saturating_add(1);
                        let backoff = compute_backoff(consecutive_failures, t_err_mono_us);
                        if !sleep_cancellable(backoff, &mut shutdown_rx, &mut feed_stop_rx).await {
                            break;
                        }
                    }
                    ErrorAction::Continue => {}
                }
            }
        }
    }
}

/// Worker `trades` avec fenêtre glissante, pagination bornée et déduplication ensemble/multiset (`REQ-OBS-007`).
pub async fn run_trades_worker(feed: Arc<FeedRuntime>, trades_interval_ms: u64) {
    let mut shutdown_rx = feed.shared.shutdown_tx.subscribe();
    let mut feed_stop_rx = feed.feed_stop_tx.subscribe();
    let symbol_hyphenated = feed.symbol.as_hyphenated();

    let initial_watermark = feed
        .shared
        .started_epoch_ms
        .saturating_sub(TRADE_INITIAL_LOOKBACK_MS - TRADE_OVERLAP_MS);
    let mut deduper = TradeDeduper::new(
        initial_watermark,
        TRADE_DEDUP_WINDOW_MS,
        TRADE_DEDUP_MAX_ENTRIES,
    );

    let mut interval = tokio::time::interval(Duration::from_millis(trades_interval_ms));
    interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut consecutive_failures = 0u32;

    loop {
        if is_cancelled(&shutdown_rx, &feed_stop_rx) {
            break;
        }
        tokio::select! {
            biased;
            _ = shutdown_rx.changed() => break,
            _ = feed_stop_rx.changed() => break,
            _ = interval.tick() => {}
        }

        if is_cancelled(&shutdown_rx, &feed_stop_rx) {
            break;
        }
        if !feed
            .wait_cooldown(&mut shutdown_rx, &mut feed_stop_rx)
            .await
        {
            break;
        }

        let (start_date, end_date) =
            compute_trade_window(deduper.watermark_ms(), current_epoch_ms());
        let mut cursor: Option<String> = None;
        let mut cycle_trades: Vec<FetchedTrade> = Vec::new();
        let mut stop_feed = false;
        let mut pending_backoff: Option<Duration> = None;
        let mut cycle_completed = false;

        for page in 0..MAX_TRADE_PAGES_PER_CYCLE {
            if !feed
                .wait_cooldown(&mut shutdown_rx, &mut feed_stop_rx)
                .await
            {
                stop_feed = true;
                break;
            }

            let t_send_mono_us = feed.shared.clock.mono_us();
            let t_send_epoch_ms = current_epoch_ms();
            let query = TradeQuery {
                start_date: Some(start_date),
                end_date: Some(end_date),
                cursor: cursor.clone(),
                limit: Some(100),
            };

            match feed.client.trades(&symbol_hyphenated, query).await {
                Ok(resp) => {
                    consecutive_failures = 0;
                    let t_recv_mono_us = feed.shared.clock.mono_us();
                    let t_recv_epoch_ms = current_epoch_ms();
                    let venue_ts_ms = resp.metadata.as_ref().and_then(|m| m.timestamp);
                    let next_cursor = resp
                        .metadata
                        .and_then(|m| m.next_cursor)
                        .filter(|c| !c.is_empty());

                    for trade in resp.data {
                        cycle_trades.push(FetchedTrade {
                            t_send_mono_us,
                            t_recv_mono_us,
                            t_send_epoch_ms,
                            t_recv_epoch_ms,
                            venue_ts_ms,
                            trade,
                        });
                    }

                    match next_cursor {
                        Some(next) => {
                            if page + 1 >= MAX_TRADE_PAGES_PER_CYCLE {
                                feed.shared.error_counts.record_pagination_truncated();
                                feed.shared
                                    .emit_data(ObservationRecord::TransportErrorEvent {
                                        feed_label: feed.label.clone(),
                                        symbol: Some(feed.symbol.clone()),
                                        endpoint: "trades".to_string(),
                                        t_send_mono_us,
                                        t_err_mono_us: t_recv_mono_us,
                                        t_err_epoch_ms: t_recv_epoch_ms,
                                        rtt_us: t_recv_mono_us.saturating_sub(t_send_mono_us),
                                        error_kind: "PaginationTruncated".to_string(),
                                        http_status: None,
                                        retry_after_ms: None,
                                        message_redacted: "pagination_truncated".to_string(),
                                    });
                                cycle_completed = true;
                                break;
                            }
                            cursor = Some(next);
                        }
                        None => {
                            cycle_completed = true;
                            break;
                        }
                    }
                }
                Err(err) => {
                    let t_err_mono_us = feed.shared.clock.mono_us();
                    let t_err_epoch_ms = current_epoch_ms();
                    match handle_api_error(
                        &feed,
                        "trades",
                        Some(&feed.symbol),
                        t_send_mono_us,
                        t_err_mono_us,
                        t_err_epoch_ms,
                        &err,
                    ) {
                        ErrorAction::StopFeed => {
                            stop_feed = true;
                        }
                        ErrorAction::Cooldown => {
                            if !feed
                                .wait_cooldown(&mut shutdown_rx, &mut feed_stop_rx)
                                .await
                            {
                                stop_feed = true;
                            }
                        }
                        ErrorAction::Backoff => {
                            consecutive_failures = consecutive_failures.saturating_add(1);
                            pending_backoff =
                                Some(compute_backoff(consecutive_failures, t_err_mono_us));
                        }
                        ErrorAction::Continue => {}
                    }
                    break;
                }
            }
        }

        if !cycle_trades.is_empty() {
            let fresh = deduper.filter_cycle(cycle_trades, cycle_completed);
            for item in fresh {
                feed.shared.emit_data(ObservationRecord::TradeSample {
                    feed_label: feed.label.clone(),
                    symbol: feed.symbol.clone(),
                    t_send_mono_us: item.t_send_mono_us,
                    t_recv_mono_us: item.t_recv_mono_us,
                    t_send_epoch_ms: item.t_send_epoch_ms,
                    t_recv_epoch_ms: item.t_recv_epoch_ms,
                    venue_ts_ms: item.venue_ts_ms,
                    timestamp: item.trade.timestamp,
                    trade_id: item.trade.trade_id,
                    price: item.trade.price,
                    quantity: item.trade.quantity,
                    side: map_side(item.trade.side),
                    published_at: item.trade.published_at,
                });
            }
        }

        if stop_feed {
            break;
        }
        if let Some(backoff) = pending_backoff
            && !sleep_cancellable(backoff, &mut shutdown_rx, &mut feed_stop_rx).await
        {
            break;
        }
    }
}

/// Worker de sonde santé scindée `balances` + `active_orders` sans fuite de soldes/ordres (`REQ-OBS-008`).
pub async fn run_health_worker(feed: Arc<FeedRuntime>, health_interval_secs: u64) {
    let mut shutdown_rx = feed.shared.shutdown_tx.subscribe();
    let mut feed_stop_rx = feed.feed_stop_tx.subscribe();
    let mut interval = tokio::time::interval(Duration::from_secs(health_interval_secs));
    interval.set_missed_tick_behavior(MissedTickBehavior::Skip);

    loop {
        if is_cancelled(&shutdown_rx, &feed_stop_rx) {
            break;
        }
        tokio::select! {
            biased;
            _ = shutdown_rx.changed() => break,
            _ = feed_stop_rx.changed() => break,
            _ = interval.tick() => {}
        }

        if !feed
            .wait_cooldown(&mut shutdown_rx, &mut feed_stop_rx)
            .await
        {
            break;
        }

        let probe_start_mono_us = feed.shared.clock.mono_us();
        let probe_start_epoch_ms = current_epoch_ms();

        let (bal_res, bal_fatal) = probe_balances(&feed).await;
        if bal_fatal || is_cancelled(&shutdown_rx, &feed_stop_rx) {
            break;
        }
        if !feed
            .wait_cooldown(&mut shutdown_rx, &mut feed_stop_rx)
            .await
        {
            break;
        }

        let (ord_res, ord_fatal) = probe_active_orders(&feed).await;
        let probe_end_mono_us = feed.shared.clock.mono_us();
        let probe_end_epoch_ms = current_epoch_ms();

        feed.shared
            .emit_data(ObservationRecord::AccountHealthProbe {
                feed_label: feed.label.clone(),
                t_send_mono_us: probe_start_mono_us,
                t_recv_mono_us: probe_end_mono_us,
                t_send_epoch_ms: probe_start_epoch_ms,
                t_recv_epoch_ms: probe_end_epoch_ms,
                balances: bal_res,
                active_orders: ord_res,
            });

        if ord_fatal || is_cancelled(&shutdown_rx, &feed_stop_rx) {
            break;
        }
    }
}

async fn probe_balances(feed: &Arc<FeedRuntime>) -> (HealthBalancesResult, bool) {
    let t_send_mono_us = feed.shared.clock.mono_us();
    let t_send_epoch_ms = current_epoch_ms();
    match feed.client.balances().await {
        Ok(val) => {
            let t_recv_mono_us = feed.shared.clock.mono_us();
            let entries_count = extract_entries_count(&val);
            (
                HealthBalancesResult {
                    ok: true,
                    rtt_us: t_recv_mono_us.saturating_sub(t_send_mono_us),
                    entries_count,
                    error_kind: None,
                },
                false,
            )
        }
        Err(err) => {
            let t_err_mono_us = feed.shared.clock.mono_us();
            let t_err_epoch_ms = current_epoch_ms();
            let _ = t_send_epoch_ms;
            let kind_label = redact_error(&err).kind_label;
            let action = handle_api_error(
                feed,
                "balances",
                None,
                t_send_mono_us,
                t_err_mono_us,
                t_err_epoch_ms,
                &err,
            );
            (
                HealthBalancesResult {
                    ok: false,
                    rtt_us: t_err_mono_us.saturating_sub(t_send_mono_us),
                    entries_count: None,
                    error_kind: Some(kind_label.to_string()),
                },
                matches!(action, ErrorAction::StopFeed),
            )
        }
    }
}

async fn probe_active_orders(feed: &Arc<FeedRuntime>) -> (HealthOrdersResult, bool) {
    let t_send_mono_us = feed.shared.clock.mono_us();
    match feed
        .client
        .active_orders(ActiveOrdersQuery::default())
        .await
    {
        Ok(resp) => {
            let t_recv_mono_us = feed.shared.clock.mono_us();
            let order_count = extract_entries_count(&resp.data);
            (
                HealthOrdersResult {
                    ok: true,
                    rtt_us: t_recv_mono_us.saturating_sub(t_send_mono_us),
                    order_count,
                    error_kind: None,
                },
                false,
            )
        }
        Err(err) => {
            let t_err_mono_us = feed.shared.clock.mono_us();
            let t_err_epoch_ms = current_epoch_ms();
            let kind_label = redact_error(&err).kind_label;
            let action = handle_api_error(
                feed,
                "active_orders",
                None,
                t_send_mono_us,
                t_err_mono_us,
                t_err_epoch_ms,
                &err,
            );
            (
                HealthOrdersResult {
                    ok: false,
                    rtt_us: t_err_mono_us.saturating_sub(t_send_mono_us),
                    order_count: None,
                    error_kind: Some(kind_label.to_string()),
                },
                matches!(action, ErrorAction::StopFeed),
            )
        }
    }
}

/// Accepte `Value::Array` et `{"data": [...]}` pour extraire uniquement un comptage anonyme.
pub fn extract_entries_count(val: &Value) -> Option<u64> {
    val.as_array()
        .or_else(|| val.get("data").and_then(Value::as_array))
        .map(|arr| arr.len() as u64)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ErrorAction {
    StopFeed,
    Cooldown,
    Backoff,
    Continue,
}

fn handle_api_error(
    feed: &FeedRuntime,
    endpoint: &str,
    symbol: Option<&TradingPair>,
    t_send_mono_us: u64,
    t_err_mono_us: u64,
    t_err_epoch_ms: u64,
    err: &Error,
) -> ErrorAction {
    let redacted = redact_error(err);
    feed.shared.error_counts.record_kind(redacted.kind);

    feed.shared
        .emit_data(ObservationRecord::TransportErrorEvent {
            feed_label: feed.label.clone(),
            symbol: symbol.cloned(),
            endpoint: endpoint.to_string(),
            t_send_mono_us,
            t_err_mono_us,
            t_err_epoch_ms,
            rtt_us: t_err_mono_us.saturating_sub(t_send_mono_us),
            error_kind: redacted.kind_label.to_string(),
            http_status: redacted.http_status,
            retry_after_ms: redacted.retry_after_ms,
            message_redacted: redacted.message_redacted,
        });

    match redacted.kind {
        ErrorKind::Fatal => {
            feed.mark_fatal();
            ErrorAction::StopFeed
        }
        ErrorKind::RateLimited => {
            let wait = err
                .retry_after()
                .unwrap_or(Duration::from_millis(DEFAULT_RATE_LIMIT_WAIT_MS));
            feed.set_cooldown(wait);
            ErrorAction::Cooldown
        }
        ErrorKind::Transient | ErrorKind::AmbiguousExecution => ErrorAction::Backoff,
        ErrorKind::OrderRejected | ErrorKind::InvalidRequest => ErrorAction::Continue,
    }
}

fn map_levels(levels: &[PriceLevel], limit: usize) -> Vec<BookLevelRecord> {
    levels
        .iter()
        .take(limit)
        .map(|lvl| BookLevelRecord {
            price: lvl.price.clone(),
            quantity: lvl.quantity.clone(),
            order_count: lvl.order_count.clone(),
            published_at: lvl.published_at,
        })
        .collect()
}

/// Calcule le backoff exponentiel borné (`200 ms * 2^(attempt-1)`, jitter léger, plafond `10_000 ms`).
pub fn compute_backoff(attempt: u32, jitter_seed_us: u64) -> Duration {
    let exp = attempt.saturating_sub(1).min(6);
    let base_ms = TRANSIENT_BASE_MS.saturating_mul(1u64 << exp);
    let jitter_ms = jitter_seed_us % 20;
    Duration::from_millis(base_ms.saturating_add(jitter_ms).min(TRANSIENT_MAX_MS))
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn backoff_is_exponential_and_capped_at_10s() {
        let d1 = compute_backoff(1, 0);
        let d2 = compute_backoff(2, 0);
        let d3 = compute_backoff(3, 0);
        let d6 = compute_backoff(6, 0);
        let d10 = compute_backoff(10, 15);
        assert_eq!(d1, Duration::from_millis(200));
        assert_eq!(d2, Duration::from_millis(400));
        assert_eq!(d3, Duration::from_millis(800));
        assert_eq!(d6, Duration::from_millis(6400));
        assert_eq!(d10, Duration::from_millis(10_000));
    }

    #[test]
    fn extract_entries_count_accepts_array_and_data_object() {
        assert_eq!(extract_entries_count(&json!([{"a": 1}, {"a": 2}])), Some(2));
        assert_eq!(extract_entries_count(&json!({"data": [{"a": 1}]})), Some(1));
        assert_eq!(extract_entries_count(&json!({"unexpected": true})), None);
    }
}
