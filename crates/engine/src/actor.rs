//! Acteur par `sub_account_id`, runtime partagé (`cooldown_until_mono_us`, `RttBreaker`),
//! strict single-flight `balances()` / `private_trades()` et exécution priorisée `cancel_tx` (`biased;`).
//!
//! Conforme à `REQ-RSK-005`, `REQ-RSK-008..011`, `REQ-EXE-001..006`, `REQ-EXE-010..011`,
//! `REQ-STR-008`, `REQ-TEL-005`, `ARCHITECTURE_PHASE2.md` §3.1–§3.2 et §4.4–§4.6.
//!
//! Points de vigilance Lot 4C intégrés :
//! - Suivi dédié `ReplacedV1Record` séparé du slot principal pour comptabiliser les fills tardifs
//!   de `V1` remplacé par `V2` et leurs réserves `(d)` sans violer la précondition de
//!   `OrderSlot::record_accounted_fill`.
//! - Trimming explicite de tous les IDs candidats (`venue_order_id`, `client_order_id`) avant
//!   appel à `engine_core::private_trades::attribute_trade`.

use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use domain::{FixedDecimal, TradingPair};
use engine_core::{
    AmbiguousOrigin, AttributionCandidate, AttributionResult, BalanceSnapshotGate, ClockSnapshot,
    EngineConfig, ExecOrderSide, ExecutionRecord, LatchScope, MutatorErrorClass,
    MutatorErrorDecision, MutatorOp, ObservedOrderState, OrderIntentKind, OrderSlot, OrderState,
    OrderVersion, PairKey, PostSnapshotFill, PrivateTradeEvent, PrivateTradesEscalation,
    PrivateTradesTracker, QuarantineReason, ReconcileDecision, ReconcileScanInput, RejectCounter,
    RiskEventKind, RiskSeverity, RttBreaker, TerminalStatus, attribute_trade,
    classify_mutator_error, compute_reconcile_query_window, evaluate_reconcile_matrix,
};
use revx_client::{
    ActiveOrdersQuery, ErrorKind, HistoricalOrdersQuery, OrderReceipt, Side, TradeQuery,
};
use serde_json::Value;
use support::pairs_parser::expand_json_number_scientific;
use support::redact::{error_kind_label, redact_error};
use support::time::{ClockOrigin, current_epoch_ms};
use tokio::sync::{Notify, mpsc, oneshot, watch};
use tokio::task::{JoinHandle, JoinSet};

use crate::env_loader::SubAccountId;
use crate::raw_private_trades::{
    DEFAULT_RETRY_AFTER_MS, MAX_PRIVATE_TRADE_RANGE_MS, PrivateTradesErrorClass,
};
use crate::sink::{
    MarketReadPort, OrderSink, SinkError, SinkOutcome, VerifiedPlaceOrder, VerifiedReplaceOrder,
};
use crate::wal::{WalEvent, WalHandles};

/// Capacité par défaut du canal prioritaire `cancel_tx` (`biased;`).
pub const ACTOR_CANCEL_CHANNEL_CAPACITY: usize = 128;
/// Capacité par défaut du canal `order_tx` (`POST`/`PUT`).
pub const ACTOR_ORDER_CHANNEL_CAPACITY: usize = 128;
/// Délai entre retries HTTP `404` sur `order(venue_order_id)` (`docs/revx-client.md` §5.4).
pub const ORDER_LOOKUP_404_RETRY_DELAY_MS: u64 = 200;
/// Nombre maximal de retries HTTP `404` sur `order(venue_order_id)` (`5` tentatives supplémentaires).
pub const ORDER_LOOKUP_404_MAX_RETRIES: u8 = 5;
/// Limite de page canonique pour les scans paginés (`active_orders`, `historical_orders`, `private_trades`).
pub const CANONICAL_PAGE_LIMIT: u32 = 100;
/// Borne de conservation des `V1` remplacés récemment par `V2` par paire.
const MAX_REPLACED_V1_PER_PAIR: usize = 64;

/// Solde exact d'une devise retourné par `GET /1.0/balances` (`FixedDecimal` uniquement).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CurrencyBalance {
    pub available: FixedDecimal,
    pub reserved: FixedDecimal,
    pub total: FixedDecimal,
}

impl Default for CurrencyBalance {
    fn default() -> Self {
        Self {
            available: FixedDecimal::ZERO,
            reserved: FixedDecimal::ZERO,
            total: FixedDecimal::ZERO,
        }
    }
}

/// Snapshot `balances()` horodaté monotonement pour le rejet `resp_send_mono_us <= prev`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BalanceSnapshot {
    pub t_send_mono_us: u64,
    pub t_send_epoch_ms: u64,
    pub by_currency: BTreeMap<String, CurrencyBalance>,
}

/// Enregistrement d'ordre parsé depuis `active_orders` / `historical_orders` / `order()`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedVenueOrder {
    pub venue_order_id: String,
    pub client_order_id: Option<String>,
    pub symbol: Option<TradingPair>,
    pub side: Option<ExecOrderSide>,
    pub price: Option<FixedDecimal>,
    pub original_qty: Option<FixedDecimal>,
    pub remaining_qty: Option<FixedDecimal>,
    pub filled_size: Option<FixedDecimal>,
    pub fee_amount: Option<FixedDecimal>,
    pub fee_currency: Option<String>,
    pub state: ObservedOrderState,
}

/// Résultat paginé de `active_orders()` ou `historical_orders()`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PaginatedOrders {
    pub orders: Vec<ParsedVenueOrder>,
    pub pages_scanned: u32,
    pub truncated: bool,
}

/// Résultat paginé de `GET /1.0/trades/private/{symbol}`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PaginatedPrivateTrades {
    pub trades: Vec<PrivateTradeEvent>,
    pub pages_scanned: u32,
    pub truncated: bool,
}

/// Erreur expurgée d'une opération de lecture ou de parsing côté `SubAccountRuntime`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RuntimeReadError {
    Revx {
        kind: ErrorKind,
        status: Option<u16>,
        retry_after_ms: Option<u64>,
        shared_client_fatal: bool,
        message_redacted: String,
    },
    PrivateTrades(PrivateTradesErrorClass),
    ParseError(&'static str),
}

impl fmt::Display for RuntimeReadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Revx {
                kind,
                status,
                message_redacted,
                ..
            } => write!(
                f,
                "revx read error ({}, status={status:?}): {message_redacted}",
                error_kind_label(*kind)
            ),
            Self::PrivateTrades(class) => write!(f, "private_trades error: {class:?}"),
            Self::ParseError(msg) => write!(f, "response parse error: {msg}"),
        }
    }
}

impl std::error::Error for RuntimeReadError {}

impl RuntimeReadError {
    pub fn from_revx(err: &revx_client::Error) -> Self {
        let r = redact_error(err);
        Self::Revx {
            kind: r.kind,
            status: r.http_status,
            retry_after_ms: r.retry_after_ms,
            shared_client_fatal: is_shared_client_fatal(err),
            message_redacted: r.message_redacted,
        }
    }
}

/// Indique si un `ErrorKind::Fatal` affecte le `Client` partagé du sub-account (`ARCHITECTURE_PHASE2.md` §4.4 (6)).
pub fn is_shared_client_fatal(err: &revx_client::Error) -> bool {
    match err {
        revx_client::Error::Api { status, .. } => matches!(status, 300..=399 | 401 | 403),
        revx_client::Error::Io(_)
        | revx_client::Error::SigningKeyIo { .. }
        | revx_client::Error::Url(_)
        | revx_client::Error::InvalidApiKey(_)
        | revx_client::Error::InvalidSigningKey(_)
        | revx_client::Error::MissingEnvVar(_)
        | revx_client::Error::EnvFile(_)
        | revx_client::Error::InvalidBaseUrl
        | revx_client::Error::Clock => true,
        revx_client::Error::Request(e) => e.is_builder(),
        _ => false,
    }
}

/// Convertit une erreur `revx_client::Error` en `MutatorErrorClass` pure (`REQ-RSK-009`, `REQ-EXE-005`).
pub fn revx_error_to_mutator_class(err: &revx_client::Error) -> MutatorErrorClass {
    match err.classify() {
        ErrorKind::Fatal => MutatorErrorClass::Fatal {
            sub_account_wide: is_shared_client_fatal(err),
        },
        ErrorKind::RateLimited => MutatorErrorClass::RateLimited {
            retry_after_ms: err
                .retry_after()
                .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX)),
        },
        ErrorKind::InvalidRequest => MutatorErrorClass::InvalidRequest,
        ErrorKind::AmbiguousExecution => MutatorErrorClass::AmbiguousExecution,
        ErrorKind::OrderRejected => MutatorErrorClass::OrderRejected {
            http_status: err.status_code().unwrap_or(0),
            is_insufficient_funds: err.is_insufficient_funds(),
        },
        ErrorKind::Transient => {
            if matches!(err, revx_client::Error::Request(req) if req.is_connect()) {
                MutatorErrorClass::TransientPreConnect
            } else {
                MutatorErrorClass::TransientOther
            }
        }
    }
}

/// Convertit une erreur `SinkError` en `MutatorErrorClass`.
pub fn sink_error_to_mutator_class(err: &SinkError) -> MutatorErrorClass {
    match err {
        SinkError::Revx(revx_err) => revx_error_to_mutator_class(revx_err),
        SinkError::Validation(_) | SinkError::CancelAllNotPermitted => {
            MutatorErrorClass::InvalidRequest
        }
    }
}

/// Niveaux de carnet `(bids, asks)` convertis en `FixedDecimal`.
pub type ParsedBookLevels = (
    Vec<(FixedDecimal, FixedDecimal)>,
    Vec<(FixedDecimal, FixedDecimal)>,
);

/// Convertit une réponse `revx_client::OrderBook` en paires `FixedDecimal` validées (sans `f64`).
pub fn parse_order_book_levels(book: &revx_client::OrderBook) -> Option<ParsedBookLevels> {
    let mut bids = Vec::with_capacity(book.bids.len());
    for lvl in &book.bids {
        let price = FixedDecimal::parse(lvl.price.trim()).ok()?;
        let qty = FixedDecimal::parse(lvl.quantity.trim()).ok()?;
        bids.push((price, qty));
    }
    let mut asks = Vec::with_capacity(book.asks.len());
    for lvl in &book.asks {
        let price = FixedDecimal::parse(lvl.price.trim()).ok()?;
        let qty = FixedDecimal::parse(lvl.quantity.trim()).ok()?;
        asks.push((price, qty));
    }
    Some((bids, asks))
}

fn decode_value_decimal(val: &Value) -> Result<FixedDecimal, RuntimeReadError> {
    match val {
        Value::String(s) => {
            FixedDecimal::parse(s.trim()).map_err(|_| RuntimeReadError::ParseError("bad decimal"))
        }
        Value::Number(n) => {
            let expanded = expand_json_number_scientific(&n.to_string())
                .map_err(|_| RuntimeReadError::ParseError("bad numeric decimal"))?;
            FixedDecimal::parse(&expanded).map_err(|_| RuntimeReadError::ParseError("bad decimal"))
        }
        _ => Err(RuntimeReadError::ParseError("expected decimal value")),
    }
}

fn decode_opt_value_decimal(val: Option<&Value>) -> Option<FixedDecimal> {
    match val {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) if s.trim().is_empty() => None,
        Some(v) => decode_value_decimal(v).ok(),
    }
}

fn decode_opt_trimmed(val: Option<&Value>) -> Option<String> {
    val.and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

fn decode_opt_side(val: Option<&Value>) -> Option<ExecOrderSide> {
    let raw = val.and_then(Value::as_str)?.trim();
    if raw.eq_ignore_ascii_case("buy") {
        Some(ExecOrderSide::Buy)
    } else if raw.eq_ignore_ascii_case("sell") {
        Some(ExecOrderSide::Sell)
    } else {
        None
    }
}

/// Parse strictement `GET /1.0/balances` (`[{currency, available, reserved, total}]` ou `{data: [...]}`).
pub fn parse_balances_json(
    raw: &Value,
) -> Result<BTreeMap<String, CurrencyBalance>, RuntimeReadError> {
    let items = if let Some(arr) = raw.as_array() {
        arr
    } else if let Some(arr) = raw.get("data").and_then(Value::as_array) {
        arr
    } else {
        return Err(RuntimeReadError::ParseError(
            "balances root is not an array",
        ));
    };

    let mut out = BTreeMap::new();
    for item in items {
        let obj = item.as_object().ok_or(RuntimeReadError::ParseError(
            "balance entry is not an object",
        ))?;
        let currency = decode_opt_trimmed(obj.get("currency"))
            .ok_or(RuntimeReadError::ParseError(
                "balance entry missing currency",
            ))?
            .to_ascii_uppercase();
        let available = obj
            .get("available")
            .ok_or(RuntimeReadError::ParseError("balance missing available"))
            .and_then(decode_value_decimal)?;
        let reserved = match obj.get("reserved") {
            None | Some(Value::Null) => FixedDecimal::ZERO,
            Some(v) => decode_value_decimal(v)?,
        };
        let total = match obj.get("total") {
            None | Some(Value::Null) => available
                .checked_add(reserved)
                .map_err(|_| RuntimeReadError::ParseError("balance total overflow"))?,
            Some(v) => decode_value_decimal(v)?,
        };
        out.insert(
            currency,
            CurrencyBalance {
                available,
                reserved,
                total,
            },
        );
    }
    Ok(out)
}

/// Parse une entrée JSON d'ordre issue de `active_orders`, `historical_orders` ou `order()`.
pub fn parse_venue_order(val: &Value) -> Option<ParsedVenueOrder> {
    let obj = val.as_object()?;
    let venue_order_id = decode_opt_trimmed(obj.get("venue_order_id"))
        .or_else(|| decode_opt_trimmed(obj.get("id")))
        .or_else(|| decode_opt_trimmed(obj.get("order_id")))?;
    let client_order_id = decode_opt_trimmed(obj.get("client_order_id"));
    let symbol = decode_opt_trimmed(obj.get("symbol"))
        .or_else(|| decode_opt_trimmed(obj.get("pair")))
        .and_then(|s| TradingPair::parse(&s).ok());
    let side = decode_opt_side(obj.get("side"));

    let limit_obj = obj
        .get("order_configuration")
        .and_then(|cfg| cfg.get("limit"))
        .and_then(Value::as_object);

    let price = decode_opt_value_decimal(obj.get("price"))
        .or_else(|| decode_opt_value_decimal(obj.get("limit_price")))
        .or_else(|| limit_obj.and_then(|l| decode_opt_value_decimal(l.get("price"))));

    let original_qty = decode_opt_value_decimal(obj.get("original_qty"))
        .or_else(|| decode_opt_value_decimal(obj.get("quantity")))
        .or_else(|| decode_opt_value_decimal(obj.get("base_size")))
        .or_else(|| decode_opt_value_decimal(obj.get("size")))
        .or_else(|| limit_obj.and_then(|l| decode_opt_value_decimal(l.get("base_size"))));

    let filled_size = decode_opt_value_decimal(obj.get("filled_size"))
        .or_else(|| decode_opt_value_decimal(obj.get("filled_quantity")))
        .or_else(|| decode_opt_value_decimal(obj.get("executed_quantity")));

    let remaining_qty = decode_opt_value_decimal(obj.get("remaining_size"))
        .or_else(|| decode_opt_value_decimal(obj.get("remaining_quantity")))
        .or_else(|| match (original_qty, filled_size) {
            (Some(orig), Some(fill)) => orig.checked_sub(fill).ok(),
            (Some(orig), None) => Some(orig),
            _ => None,
        });

    let fee_amount = decode_opt_value_decimal(obj.get("fee_amount"))
        .or_else(|| decode_opt_value_decimal(obj.get("fee")));
    let fee_currency =
        decode_opt_trimmed(obj.get("fee_currency")).or_else(|| decode_opt_trimmed(obj.get("fc")));

    let raw_state = decode_opt_trimmed(obj.get("state"))
        .or_else(|| decode_opt_trimmed(obj.get("status")))
        .unwrap_or_default()
        .to_ascii_lowercase();

    let state = match raw_state.as_str() {
        "active" | "open" | "new" | "pending" | "partially_filled" => ObservedOrderState::Live {
            venue_order_id: venue_order_id.clone(),
        },
        "filled" => ObservedOrderState::Terminal {
            venue_order_id: venue_order_id.clone(),
            status: TerminalStatus::Filled,
            filled_size,
        },
        "canceled" | "cancelled" => ObservedOrderState::Terminal {
            venue_order_id: venue_order_id.clone(),
            status: TerminalStatus::Canceled,
            filled_size,
        },
        "rejected" => ObservedOrderState::Terminal {
            venue_order_id: venue_order_id.clone(),
            status: TerminalStatus::Rejected,
            filled_size,
        },
        _ => ObservedOrderState::Terminal {
            venue_order_id: venue_order_id.clone(),
            status: TerminalStatus::ExpiredUnknown,
            filled_size,
        },
    };

    Some(ParsedVenueOrder {
        venue_order_id,
        client_order_id,
        symbol,
        side,
        price,
        original_qty,
        remaining_qty,
        filled_size,
        fee_amount,
        fee_currency,
        state,
    })
}

/// Compteurs cumulés par sub-account utilisés dans `EngineEnd` (`REQ-TEL-007`).
#[derive(Debug, Default)]
pub struct SubAccountMetrics {
    pub fatal_count: AtomicU64,
    pub rate_limit_429_count: AtomicU64,
    pub total_retry_after_ms: AtomicU64,
    pub transient_count: AtomicU64,
    pub ambiguous_execution_count: AtomicU64,
    pub order_rejected_count: AtomicU64,
    pub invalid_request_count: AtomicU64,
    pub reconciled_ambiguous_count: AtomicU64,
    pub reconciled_transient_count: AtomicU64,
    pub pagination_truncated_count: AtomicU64,
    pub shield_tier1_count: AtomicU64,
    pub shield_tier2_cancels: AtomicU64,
    pub residual_dust_count: AtomicU64,
    reject_by_status: Mutex<BTreeMap<u16, u64>>,
}

impl SubAccountMetrics {
    pub fn record_reject_status(&self, status: u16) {
        if (100..=599).contains(&status)
            && let Ok(mut map) = self.reject_by_status.lock()
        {
            let entry = map.entry(status).or_insert(0);
            *entry = entry.saturating_add(1);
        }
    }

    pub fn reject_counts_snapshot(&self) -> BTreeMap<String, u64> {
        let mut out = BTreeMap::new();
        if let Ok(map) = self.reject_by_status.lock() {
            for (&code, &count) in map.iter() {
                out.insert(code.to_string(), count);
            }
        }
        out
    }
}

/// Résultat de tentative single-flight (`balances()` ou `private_trades()`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SingleFlightResult<T> {
    Completed { value: T, rerun_executed: bool },
    Coalesced,
}

#[derive(Debug, Default)]
struct SingleFlightSlot {
    in_flight: bool,
    pending_rerun: bool,
}

impl SingleFlightSlot {
    fn try_acquire(&mut self) -> bool {
        if self.in_flight {
            self.pending_rerun = true;
            false
        } else {
            self.in_flight = true;
            true
        }
    }

    fn finish_and_check_rerun(&mut self) -> bool {
        if self.pending_rerun {
            self.pending_rerun = false;
            true
        } else {
            self.in_flight = false;
            false
        }
    }
}

#[derive(Debug)]
struct SingleFlightEntry {
    slot: Mutex<SingleFlightSlot>,
    notify: Notify,
}

impl Default for SingleFlightEntry {
    fn default() -> Self {
        Self {
            slot: Mutex::new(SingleFlightSlot::default()),
            notify: Notify::new(),
        }
    }
}

#[derive(Debug, Default)]
struct RateLimitWindow {
    events_mono_us: VecDeque<u64>,
    paused_until_cleared: bool,
}

impl RateLimitWindow {
    fn prune(&mut self, now_mono_us: u64, window_secs: u64) {
        let window_us = window_secs.saturating_mul(1_000_000);
        let cutoff = now_mono_us.saturating_sub(window_us);
        while let Some(&front) = self.events_mono_us.front() {
            if front < cutoff {
                self.events_mono_us.pop_front();
            } else {
                break;
            }
        }
        if self.events_mono_us.is_empty() {
            self.paused_until_cleared = false;
        }
    }

    fn record(&mut self, now_mono_us: u64, max_per_window: u32, window_secs: u64) -> bool {
        self.prune(now_mono_us, window_secs);
        self.events_mono_us.push_back(now_mono_us);
        if self.events_mono_us.len() >= max_per_window as usize {
            self.paused_until_cleared = true;
        }
        self.paused_until_cleared
    }

    fn is_paused(&mut self, now_mono_us: u64, max_per_window: u32, window_secs: u64) -> bool {
        self.prune(now_mono_us, window_secs);
        self.paused_until_cleared || self.events_mono_us.len() >= max_per_window as usize
    }
}

/// État réseau & isolation partagé par toutes les tâches d'un même `sub_account_id`
/// (`REQ-RSK-005`, `REQ-RSK-008`, `REQ-RSK-011`, `REQ-EXE-006`, `REQ-EXE-011`).
pub struct SubAccountRuntime {
    pub sub_account_id: SubAccountId,
    pub read_port: MarketReadPort,
    pub origin: ClockOrigin,
    pub mono_pair_verified: bool,
    pub cooldown_until_mono_us: Arc<AtomicU64>,
    pub fatal_triggered: Arc<AtomicBool>,
    pub metrics: Arc<SubAccountMetrics>,
    rate_limit_window: Mutex<RateLimitWindow>,
    rtt_breaker: Mutex<RttBreaker>,
    last_rtt_p95_ms: AtomicU64,
    balance_gate: Mutex<BalanceSnapshotGate>,
    balance_notify: Notify,
    latest_balance_snapshot: Mutex<Option<BalanceSnapshot>>,
    private_trades_gates: Mutex<BTreeMap<TradingPair, Arc<SingleFlightEntry>>>,
    next_local_order_seq: AtomicU64,
    reject_counters: Mutex<BTreeMap<TradingPair, RejectCounter>>,
    max_429_per_window: u32,
    rate_limit_window_secs: u64,
}

impl fmt::Debug for SubAccountRuntime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SubAccountRuntime")
            .field("sub_account_id", &self.sub_account_id)
            .field("mono_pair_verified", &self.mono_pair_verified)
            .field(
                "cooldown_until_mono_us",
                &self.cooldown_until_mono_us.load(Ordering::Relaxed),
            )
            .field(
                "fatal_triggered",
                &self.fatal_triggered.load(Ordering::Relaxed),
            )
            .finish()
    }
}

impl SubAccountRuntime {
    pub fn new(
        sub_account_id: SubAccountId,
        read_port: MarketReadPort,
        origin: ClockOrigin,
        cfg: &EngineConfig,
        initial_next_seq: u64,
        mono_pair_verified: bool,
    ) -> Self {
        Self {
            sub_account_id,
            read_port,
            origin,
            mono_pair_verified,
            cooldown_until_mono_us: Arc::new(AtomicU64::new(0)),
            fatal_triggered: Arc::new(AtomicBool::new(false)),
            metrics: Arc::new(SubAccountMetrics::default()),
            rate_limit_window: Mutex::new(RateLimitWindow::default()),
            rtt_breaker: Mutex::new(RttBreaker::new(cfg.rtt_window_samples)),
            last_rtt_p95_ms: AtomicU64::new(0),
            balance_gate: Mutex::new(BalanceSnapshotGate::default()),
            balance_notify: Notify::new(),
            latest_balance_snapshot: Mutex::new(None),
            private_trades_gates: Mutex::new(BTreeMap::new()),
            next_local_order_seq: AtomicU64::new(initial_next_seq.max(1)),
            reject_counters: Mutex::new(BTreeMap::new()),
            max_429_per_window: cfg.max_429_per_window,
            rate_limit_window_secs: cfg.rate_limit_window_secs,
        }
    }

    /// Remet à zéro `consecutive_rejects` pour une paire (sur reçu `place_order` validé ou reprise
    /// `PairRole::Quarantined -> SensorOnly`, `REQ-RSK-009`).
    pub fn reset_consecutive_rejects(&self, pair: &TradingPair) {
        if let Ok(mut map) = self.reject_counters.lock() {
            map.entry(pair.clone())
                .or_default()
                .reset_consecutive_rejects();
        }
    }

    /// Classifie une erreur mutateur en mettant à jour le compteur partagé de la paire.
    pub fn classify_mutator_error_for_pair(
        &self,
        pair: &TradingPair,
        op: MutatorOp,
        class: MutatorErrorClass,
        max_consecutive_rejects: u32,
    ) -> MutatorErrorDecision {
        if let Ok(mut map) = self.reject_counters.lock() {
            let counter = map.entry(pair.clone()).or_default();
            classify_mutator_error(op, class, counter, max_consecutive_rejects)
        } else {
            MutatorErrorDecision::QuarantineSticky {
                reason: QuarantineReason::FatalError {
                    sub_account_wide: true,
                },
            }
        }
    }

    /// Alloue un `local_order_seq` monotone strictement indexé par `sub_account_id`.
    #[inline]
    pub fn alloc_local_order_seq(&self) -> u64 {
        self.next_local_order_seq.fetch_add(1, Ordering::Relaxed)
    }

    #[inline]
    pub fn cooldown_until_mono_us(&self) -> u64 {
        self.cooldown_until_mono_us.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn cooldown_remaining_us(&self, now_mono_us: u64) -> u64 {
        self.cooldown_until_mono_us().saturating_sub(now_mono_us)
    }

    /// Enregistre un HTTP `429` sur le `cooldown_until_mono_us` partagé et la fenêtre glissante.
    /// Retourne `true` si le seuil `max_429_per_window` suspend préventivement les nouvelles quotes.
    pub fn record_rate_limit(&self, retry_after_ms: u64) -> bool {
        let now_us = self.origin.mono_us();
        let wait_us = retry_after_ms.saturating_mul(1_000);
        let until_us = now_us.saturating_add(wait_us);
        self.cooldown_until_mono_us
            .fetch_max(until_us, Ordering::Relaxed);
        self.metrics
            .rate_limit_429_count
            .fetch_add(1, Ordering::Relaxed);
        self.metrics
            .total_retry_after_ms
            .fetch_add(retry_after_ms, Ordering::Relaxed);

        self.rate_limit_window
            .lock()
            .map(|mut w| w.record(now_us, self.max_429_per_window, self.rate_limit_window_secs))
            .unwrap_or(true)
    }

    /// Indique si les nouvelles quotes (`POST`/`PUT`) sont suspendues par fenêtre `429` (`REQ-RSK-008`).
    /// Les `DELETE` restent autorisés dès expiration de `cooldown_until_mono_us`.
    pub fn is_quote_paused_by_429(&self) -> bool {
        let now_us = self.origin.mono_us();
        self.rate_limit_window
            .lock()
            .map(|mut w| w.is_paused(now_us, self.max_429_per_window, self.rate_limit_window_secs))
            .unwrap_or(true)
    }

    /// Attend uniquement l'expiration du `Retry-After` courant (utilisé par `cancel`, jamais bloqué par la pause fenêtre).
    pub async fn wait_cooldown(&self) {
        loop {
            let rem_us = self.cooldown_remaining_us(self.origin.mono_us());
            if rem_us == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_micros(rem_us)).await;
        }
    }

    /// Enregistre un échantillon RTT dans le `RttBreaker` partagé du sub-account (`REQ-RSK-005`).
    pub fn record_rtt_ms(&self, rtt_ms: u64, cfg: &EngineConfig) -> bool {
        if let Ok(mut breaker) = self.rtt_breaker.lock() {
            let tripped = breaker.record_rtt_ms(rtt_ms, cfg);
            self.last_rtt_p95_ms
                .store(breaker.window_p95_ms(), Ordering::Relaxed);
            tripped
        } else {
            true
        }
    }

    pub fn is_rtt_tripped(&self) -> bool {
        self.rtt_breaker
            .lock()
            .map(|b| b.is_tripped())
            .unwrap_or(true)
    }

    pub fn rtt_p95_ms(&self) -> f64 {
        self.last_rtt_p95_ms.load(Ordering::Relaxed) as f64
    }

    pub fn latest_balance_snapshot(&self) -> Option<BalanceSnapshot> {
        self.latest_balance_snapshot
            .lock()
            .ok()
            .and_then(|g| g.clone())
    }

    pub fn last_accepted_balance_send_mono_us(&self) -> Option<u64> {
        self.balance_gate
            .lock()
            .ok()
            .and_then(|g| g.last_accepted_t_balance_send_mono_us)
    }

    /// Accepte explicitement un snapshot `balances()` déjà obtenu (ex. étape 5 démarrage),
    /// en appliquant le rejet monotone `resp_send_mono_us <= prev`.
    pub fn try_accept_balance_snapshot(&self, snap: BalanceSnapshot) -> bool {
        let mut gate = match self.balance_gate.lock() {
            Ok(g) => g,
            Err(_) => return false,
        };
        if gate
            .last_accepted_t_balance_send_mono_us
            .is_some_and(|prev| snap.t_send_mono_us <= prev)
        {
            return false;
        }
        gate.last_accepted_t_balance_send_mono_us = Some(snap.t_send_mono_us);
        drop(gate);
        if let Ok(mut latest) = self.latest_balance_snapshot.lock() {
            *latest = Some(snap);
        }
        true
    }

    /// Exécute `balances()` en **strict single-flight** (`1` appel en vol + coalescing `1` relance)
    /// avec rejet monotone `resp_send_mono_us <= prev` (`REQ-RSK-011`).
    pub async fn fetch_balances_single_flight(
        &self,
    ) -> SingleFlightResult<Result<Option<BalanceSnapshot>, RuntimeReadError>> {
        let started = self
            .balance_gate
            .lock()
            .map(|mut g| g.request_start())
            .unwrap_or(false);
        if !started {
            return SingleFlightResult::Coalesced;
        }

        let mut rerun_executed = false;
        let mut last_result: Result<Option<BalanceSnapshot>, RuntimeReadError>;

        loop {
            let t_send_mono_us = self.origin.mono_us();
            let t_send_epoch_ms = current_epoch_ms();
            let call_res = self.read_port.balances().await;

            let (accepted, should_rerun, result_out) = match call_res {
                Ok(val) => match parse_balances_json(&val) {
                    Ok(by_currency) => {
                        let (acc, rerun) = self
                            .balance_gate
                            .lock()
                            .map(|mut g| {
                                let (acc, rerun) = g.finish(t_send_mono_us, true);
                                if rerun {
                                    // Conserver `in_flight = true` sous le verrou avant relance.
                                    g.in_flight = true;
                                }
                                (acc, rerun)
                            })
                            .unwrap_or((false, false));
                        let snap = BalanceSnapshot {
                            t_send_mono_us,
                            t_send_epoch_ms,
                            by_currency,
                        };
                        if acc && let Ok(mut latest) = self.latest_balance_snapshot.lock() {
                            *latest = Some(snap.clone());
                        }
                        (acc, rerun, Ok(if acc { Some(snap) } else { None }))
                    }
                    Err(e) => {
                        let (_, rerun) = self
                            .balance_gate
                            .lock()
                            .map(|mut g| {
                                let (acc, rerun) = g.finish(t_send_mono_us, false);
                                if rerun {
                                    g.in_flight = true;
                                }
                                (acc, rerun)
                            })
                            .unwrap_or((false, false));
                        (false, rerun, Err(e))
                    }
                },
                Err(err) => {
                    self.record_read_revx_error(&err);
                    let (_, rerun) = self
                        .balance_gate
                        .lock()
                        .map(|mut g| {
                            let (acc, rerun) = g.finish(t_send_mono_us, false);
                            if rerun {
                                g.in_flight = true;
                            }
                            (acc, rerun)
                        })
                        .unwrap_or((false, false));
                    (false, rerun, Err(RuntimeReadError::from_revx(&err)))
                }
            };
            let _ = accepted;
            last_result = result_out;

            if should_rerun {
                rerun_executed = true;
                continue;
            }
            // Ne réveiller les attenteurs qu'une fois `in_flight == false`.
            self.balance_notify.notify_waiters();
            break;
        }

        SingleFlightResult::Completed {
            value: last_result,
            rerun_executed,
        }
    }

    /// Attend la fin d'un éventuel `balances()` en vol puis exécute un appel single-flight frais.
    pub async fn fetch_balances_fresh(&self) -> Result<Option<BalanceSnapshot>, RuntimeReadError> {
        loop {
            let notified = self.balance_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            match self.fetch_balances_single_flight().await {
                SingleFlightResult::Completed { value, .. } => return value,
                SingleFlightResult::Coalesced => {
                    notified.await;
                }
            }
        }
    }

    fn record_read_revx_error(&self, err: &revx_client::Error) {
        match err.classify() {
            ErrorKind::Fatal => {
                if is_shared_client_fatal(err) {
                    self.fatal_triggered.store(true, Ordering::Relaxed);
                }
                self.metrics.fatal_count.fetch_add(1, Ordering::Relaxed);
            }
            ErrorKind::RateLimited => {
                let wait_ms = err
                    .retry_after()
                    .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
                    .unwrap_or(DEFAULT_RETRY_AFTER_MS);
                let _ = self.record_rate_limit(wait_ms);
            }
            ErrorKind::Transient => {
                self.metrics.transient_count.fetch_add(1, Ordering::Relaxed);
            }
            ErrorKind::AmbiguousExecution => {
                self.metrics
                    .ambiguous_execution_count
                    .fetch_add(1, Ordering::Relaxed);
            }
            ErrorKind::OrderRejected => {
                self.metrics
                    .order_rejected_count
                    .fetch_add(1, Ordering::Relaxed);
                if let Some(st) = err.status_code() {
                    self.metrics.record_reject_status(st);
                }
            }
            ErrorKind::InvalidRequest => {
                self.metrics
                    .invalid_request_count
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    fn private_trades_gate(&self, symbol: &TradingPair) -> Arc<SingleFlightEntry> {
        if let Ok(mut map) = self.private_trades_gates.lock() {
            return Arc::clone(map.entry(symbol.clone()).or_default());
        }
        Arc::new(SingleFlightEntry::default())
    }

    /// Exécute une page / série paginée `GET /1.0/trades/private/{symbol}` en **strict single-flight**
    /// par `(sub_account_id, symbol)` (`1` en vol + coalescing `1` relance, `REQ-EXE-006`).
    pub async fn fetch_private_trades_single_flight(
        &self,
        symbol: &TradingPair,
        start_date: u64,
        end_date: u64,
        max_pages: u32,
    ) -> SingleFlightResult<Result<PaginatedPrivateTrades, RuntimeReadError>> {
        if end_date < start_date || end_date - start_date > MAX_PRIVATE_TRADE_RANGE_MS {
            return SingleFlightResult::Completed {
                value: Err(RuntimeReadError::PrivateTrades(
                    PrivateTradesErrorClass::InvalidLocalQuery,
                )),
                rerun_executed: false,
            };
        }

        let gate = self.private_trades_gate(symbol);
        let acquired = gate
            .slot
            .lock()
            .map(|mut s| s.try_acquire())
            .unwrap_or(false);
        if !acquired {
            return SingleFlightResult::Coalesced;
        }

        let mut rerun_executed = false;
        let mut result_out: Result<PaginatedPrivateTrades, RuntimeReadError>;

        loop {
            result_out = self
                .fetch_private_trades_paginated_inner(symbol, start_date, end_date, max_pages)
                .await;

            let should_rerun = gate
                .slot
                .lock()
                .map(|mut s| s.finish_and_check_rerun())
                .unwrap_or(false);

            if should_rerun {
                // `finish_and_check_rerun` conserve `in_flight = true` pour empêcher toute course.
                rerun_executed = true;
                continue;
            }
            gate.notify.notify_waiters();
            break;
        }

        SingleFlightResult::Completed {
            value: result_out,
            rerun_executed,
        }
    }

    /// Attend tout poll `private_trades` en vol pour `symbol` puis exécute un poll frais
    /// (permet à `REQ-RSK-010` d'enchaîner un poll avant ET après `balances()`).
    pub async fn fetch_private_trades_fresh(
        &self,
        symbol: &TradingPair,
        start_date: u64,
        end_date: u64,
        max_pages: u32,
    ) -> Result<PaginatedPrivateTrades, RuntimeReadError> {
        let gate = self.private_trades_gate(symbol);
        loop {
            let notified = gate.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            match self
                .fetch_private_trades_single_flight(symbol, start_date, end_date, max_pages)
                .await
            {
                SingleFlightResult::Completed { value, .. } => return value,
                SingleFlightResult::Coalesced => {
                    notified.await;
                }
            }
        }
    }

    async fn fetch_private_trades_paginated_inner(
        &self,
        symbol: &TradingPair,
        start_date: u64,
        end_date: u64,
        max_pages: u32,
    ) -> Result<PaginatedPrivateTrades, RuntimeReadError> {
        let sym_str = symbol.as_hyphenated();
        let page_cap = max_pages.max(1);
        let mut cursor: Option<String> = None;
        let mut seen_cursors: Vec<String> = Vec::new();
        let mut all_trades = Vec::new();
        let mut pages_scanned = 0u32;
        let mut truncated = false;

        loop {
            pages_scanned = pages_scanned.saturating_add(1);
            let query = TradeQuery {
                start_date: Some(start_date),
                end_date: Some(end_date),
                cursor: cursor.clone(),
                limit: Some(CANONICAL_PAGE_LIMIT),
            };

            let (trades, next_cursor) = if self.read_port.has_raw_private_trades() {
                match self.read_port.private_trades_raw(&sym_str, query).await {
                    Ok(Some(resp)) => (resp.trades, resp.next_cursor),
                    Ok(None) => {
                        return Err(RuntimeReadError::PrivateTrades(
                            PrivateTradesErrorClass::Transient,
                        ));
                    }
                    Err(raw_err) => {
                        let class = PrivateTradesErrorClass::from_raw_error(&raw_err);
                        self.record_private_trades_class(class);
                        return Err(RuntimeReadError::PrivateTrades(class));
                    }
                }
            } else {
                match self.read_port.private_trades(&sym_str, query).await {
                    Ok(resp) => {
                        let mut mapped = Vec::with_capacity(resp.data.len());
                        for t in resp.data {
                            let Ok(price) = FixedDecimal::parse(t.price.trim()) else {
                                let class = PrivateTradesErrorClass::SchemaDecodeError;
                                self.record_private_trades_class(class);
                                return Err(RuntimeReadError::PrivateTrades(class));
                            };
                            let Ok(quantity) = FixedDecimal::parse(t.quantity.trim()) else {
                                let class = PrivateTradesErrorClass::SchemaDecodeError;
                                self.record_private_trades_class(class);
                                return Err(RuntimeReadError::PrivateTrades(class));
                            };
                            if price.is_zero() || quantity.is_zero() {
                                let class = PrivateTradesErrorClass::SchemaDecodeError;
                                self.record_private_trades_class(class);
                                return Err(RuntimeReadError::PrivateTrades(class));
                            }
                            let side = match t.side {
                                Some(Side::Buy) => Some(ExecOrderSide::Buy),
                                Some(Side::Sell) => Some(ExecOrderSide::Sell),
                                Some(Side::Unknown) | None => None,
                            };
                            mapped.push(PrivateTradeEvent {
                                trade_id: t
                                    .trade_id
                                    .map(|s| s.trim().to_string())
                                    .filter(|s| !s.is_empty()),
                                venue_order_id: None,
                                client_order_id: None,
                                side,
                                price,
                                quantity,
                                tdt_venue_ms: t.timestamp,
                                fee_amount: None,
                                fee_currency: None,
                            });
                        }
                        let next_c = resp
                            .metadata
                            .and_then(|m| m.next_cursor)
                            .map(|s| s.trim().to_string())
                            .filter(|s| !s.is_empty());
                        (mapped, next_c)
                    }
                    Err(err) => {
                        let class = PrivateTradesErrorClass::from_revx_error(&err);
                        self.record_private_trades_class(class);
                        return Err(RuntimeReadError::PrivateTrades(class));
                    }
                }
            };

            all_trades.extend(trades);

            match next_cursor {
                None => break,
                Some(nc) => {
                    if pages_scanned >= page_cap || seen_cursors.iter().any(|c| c == &nc) {
                        truncated = true;
                        self.metrics
                            .pagination_truncated_count
                            .fetch_add(1, Ordering::Relaxed);
                        break;
                    }
                    seen_cursors.push(nc.clone());
                    cursor = Some(nc);
                }
            }
        }

        Ok(PaginatedPrivateTrades {
            trades: all_trades,
            pages_scanned,
            truncated,
        })
    }

    fn record_private_trades_class(&self, class: PrivateTradesErrorClass) {
        match class {
            PrivateTradesErrorClass::Fatal { sub_account_wide } => {
                if sub_account_wide {
                    self.fatal_triggered.store(true, Ordering::Relaxed);
                }
                self.metrics.fatal_count.fetch_add(1, Ordering::Relaxed);
            }
            PrivateTradesErrorClass::RateLimited { retry_after_ms } => {
                let _ = self.record_rate_limit(retry_after_ms);
            }
            PrivateTradesErrorClass::Transient => {
                self.metrics.transient_count.fetch_add(1, Ordering::Relaxed);
            }
            PrivateTradesErrorClass::NotFoundSymbol => {
                self.metrics
                    .order_rejected_count
                    .fetch_add(1, Ordering::Relaxed);
                self.metrics.record_reject_status(404);
            }
            PrivateTradesErrorClass::StructuralHttpError { status } => {
                self.metrics
                    .order_rejected_count
                    .fetch_add(1, Ordering::Relaxed);
                self.metrics.record_reject_status(status);
            }
            PrivateTradesErrorClass::SchemaDecodeError => {
                self.metrics
                    .ambiguous_execution_count
                    .fetch_add(1, Ordering::Relaxed);
            }
            PrivateTradesErrorClass::InvalidLocalQuery => {
                self.metrics
                    .invalid_request_count
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    /// Scan paginé de `active_orders` filtré par `symbol` (max `max_pages` pages).
    pub async fn fetch_active_orders_paginated(
        &self,
        symbol: Option<&TradingPair>,
        max_pages: u32,
    ) -> Result<PaginatedOrders, RuntimeReadError> {
        let page_cap = max_pages.max(1);
        let mut cursor: Option<String> = None;
        let mut seen_cursors: Vec<String> = Vec::new();
        let mut orders = Vec::new();
        let mut pages_scanned = 0u32;
        let mut truncated = false;

        loop {
            pages_scanned = pages_scanned.saturating_add(1);
            let query = ActiveOrdersQuery {
                symbols: symbol.map(|s| vec![s.as_hyphenated()]),
                cursor: cursor.clone(),
                limit: Some(CANONICAL_PAGE_LIMIT),
                ..Default::default()
            };
            let resp = match self.read_port.active_orders(query).await {
                Ok(r) => r,
                Err(err) => {
                    self.record_read_revx_error(&err);
                    return Err(RuntimeReadError::from_revx(&err));
                }
            };
            let arr = resp.data.as_array().ok_or(RuntimeReadError::ParseError(
                "active_orders data is not an array",
            ))?;
            for item in arr {
                if let Some(parsed) = parse_venue_order(item) {
                    orders.push(parsed);
                } else {
                    return Err(RuntimeReadError::ParseError("malformed active order entry"));
                }
            }
            let next_cursor = resp
                .metadata
                .and_then(|m| m.next_cursor)
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty());
            match next_cursor {
                None => break,
                Some(nc) => {
                    if pages_scanned >= page_cap || seen_cursors.iter().any(|c| c == &nc) {
                        truncated = true;
                        self.metrics
                            .pagination_truncated_count
                            .fetch_add(1, Ordering::Relaxed);
                        break;
                    }
                    seen_cursors.push(nc.clone());
                    cursor = Some(nc);
                }
            }
        }

        Ok(PaginatedOrders {
            orders,
            pages_scanned,
            truncated,
        })
    }

    /// Scan paginé de `historical_orders` filtré par `symbol` et fenêtre `[start_date, end_date]`.
    pub async fn fetch_historical_orders_paginated(
        &self,
        symbol: &TradingPair,
        start_date: u64,
        end_date: u64,
        max_pages: u32,
    ) -> Result<PaginatedOrders, RuntimeReadError> {
        let page_cap = max_pages.max(1);
        let mut cursor: Option<String> = None;
        let mut seen_cursors: Vec<String> = Vec::new();
        let mut orders = Vec::new();
        let mut pages_scanned = 0u32;
        let mut truncated = false;
        let safe_end = end_date.max(start_date);

        loop {
            pages_scanned = pages_scanned.saturating_add(1);
            let query = HistoricalOrdersQuery {
                symbols: Some(vec![symbol.as_hyphenated()]),
                start_date: Some(start_date),
                end_date: Some(safe_end),
                cursor: cursor.clone(),
                limit: Some(CANONICAL_PAGE_LIMIT),
                ..Default::default()
            };
            let resp = match self.read_port.historical_orders(query).await {
                Ok(r) => r,
                Err(err) => {
                    self.record_read_revx_error(&err);
                    return Err(RuntimeReadError::from_revx(&err));
                }
            };
            let arr = resp.data.as_array().ok_or(RuntimeReadError::ParseError(
                "historical_orders data is not an array",
            ))?;
            for item in arr {
                if let Some(parsed) = parse_venue_order(item) {
                    orders.push(parsed);
                } else {
                    return Err(RuntimeReadError::ParseError(
                        "malformed historical order entry",
                    ));
                }
            }
            let next_cursor = resp
                .metadata
                .and_then(|m| m.next_cursor)
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty());
            match next_cursor {
                None => break,
                Some(nc) => {
                    if pages_scanned >= page_cap || seen_cursors.iter().any(|c| c == &nc) {
                        truncated = true;
                        self.metrics
                            .pagination_truncated_count
                            .fetch_add(1, Ordering::Relaxed);
                        break;
                    }
                    seen_cursors.push(nc.clone());
                    cursor = Some(nc);
                }
            }
        }

        Ok(PaginatedOrders {
            orders,
            pages_scanned,
            truncated,
        })
    }

    /// Lookup `order(venue_order_id)` avec jusqu'à `5` retries `200 ms` sur HTTP `404`
    /// (`docs/revx-client.md` §5.4, `REQ-EXE-005`).
    pub async fn fetch_order_with_404_retries(
        &self,
        venue_order_id: &str,
    ) -> Result<Option<ParsedVenueOrder>, RuntimeReadError> {
        let mut attempt = 0u8;
        loop {
            match self.read_port.order(venue_order_id).await {
                Ok(resp) => {
                    let parsed = parse_venue_order(&resp.data)
                        .ok_or(RuntimeReadError::ParseError("malformed order() payload"))?;
                    return Ok(Some(parsed));
                }
                Err(err) if err.is_not_found() => {
                    if attempt < ORDER_LOOKUP_404_MAX_RETRIES {
                        attempt = attempt.saturating_add(1);
                        tokio::time::sleep(Duration::from_millis(ORDER_LOOKUP_404_RETRY_DELAY_MS))
                            .await;
                        continue;
                    }
                    return Ok(None);
                }
                Err(err) => {
                    self.record_read_revx_error(&err);
                    return Err(RuntimeReadError::from_revx(&err));
                }
            }
        }
    }

    /// Exécute une passe de réconciliation complète pour un slot `OrderState::Ambiguous`
    /// via `active_orders` + `historical_orders` + `order()` (retries `404` `5 x 200 ms`),
    /// puis évalue la matrice normative `engine_core::reconcile::evaluate_reconcile_matrix`.
    #[allow(clippy::too_many_arguments)]
    pub async fn reconcile_ambiguous_once(
        &self,
        symbol: &TradingPair,
        origin: &AmbiguousOrigin,
        started_mono_us: u64,
        intent_ts_ms: u64,
        now_epoch_ms: u64,
        cfg: &EngineConfig,
        v1_partial_fill_breaks_v2: bool,
        v1_sync_terminal_deadline_exceeded: bool,
    ) -> Result<(ReconcileDecision, u32, bool), RuntimeReadError> {
        let (decision, pages_scanned, truncated, _v1_obs, _v2_obs) = self
            .reconcile_ambiguous_detailed(
                symbol,
                origin,
                started_mono_us,
                intent_ts_ms,
                now_epoch_ms,
                cfg,
                v1_partial_fill_breaks_v2,
                v1_sync_terminal_deadline_exceeded,
            )
            .await?;
        Ok((decision, pages_scanned, truncated))
    }

    /// Variante détaillée de `reconcile_ambiguous_once` exposant aussi les observations
    /// `v1_obs`/`c_new_obs` (nécessaire pour suivre `V1.closed_mono_us` en `Replace` ligne `(1)`).
    #[allow(clippy::too_many_arguments)]
    pub async fn reconcile_ambiguous_detailed(
        &self,
        symbol: &TradingPair,
        origin: &AmbiguousOrigin,
        started_mono_us: u64,
        intent_ts_ms: u64,
        now_epoch_ms: u64,
        cfg: &EngineConfig,
        v1_partial_fill_breaks_v2: bool,
        v1_sync_terminal_deadline_exceeded: bool,
    ) -> Result<
        (
            ReconcileDecision,
            u32,
            bool,
            Option<ObservedOrderState>,
            ObservedOrderState,
        ),
        RuntimeReadError,
    > {
        let (start_date, end_date) = compute_reconcile_query_window(
            origin,
            intent_ts_ms,
            now_epoch_ms,
            cfg.reconcile_margin_ms,
        );
        let active = self
            .fetch_active_orders_paginated(Some(symbol), cfg.max_reconcile_pages)
            .await?;
        let hist = self
            .fetch_historical_orders_paginated(
                symbol,
                start_date,
                end_date,
                cfg.max_reconcile_pages,
            )
            .await?;

        let truncated = active.truncated || hist.truncated;
        let pages_scanned = active.pages_scanned.saturating_add(hist.pages_scanned);

        let lookup = |cid: &str, vid: Option<&str>| -> ObservedOrderState {
            let cid_t = cid.trim();
            let vid_t = vid.map(str::trim).filter(|s| !s.is_empty());
            if let Some(o) = active.orders.iter().find(|o| {
                o.client_order_id.as_deref() == Some(cid_t)
                    || (vid_t.is_some() && Some(o.venue_order_id.as_str()) == vid_t)
            }) {
                return o.state.clone();
            }
            if let Some(o) = hist.orders.iter().find(|o| {
                o.client_order_id.as_deref() == Some(cid_t)
                    || (vid_t.is_some() && Some(o.venue_order_id.as_str()) == vid_t)
            }) {
                return o.state.clone();
            }
            ObservedOrderState::Absent
        };

        let (is_replace, is_cancel, mut v1_obs, mut c_new_obs) = match origin {
            AmbiguousOrigin::Place { v } => (
                false,
                false,
                None,
                lookup(&v.client_order_id, v.venue_order_id.as_deref()),
            ),
            AmbiguousOrigin::Cancel { v } => (
                false,
                true,
                Some(lookup(&v.client_order_id, v.venue_order_id.as_deref())),
                ObservedOrderState::Absent,
            ),
            AmbiguousOrigin::Replace { v1, v2 } => (
                true,
                false,
                Some(lookup(&v1.client_order_id, v1.venue_order_id.as_deref())),
                lookup(&v2.client_order_id, v2.venue_order_id.as_deref()),
            ),
        };

        // Compléter via order(venue_order_id) (5 retries 200 ms sur 404) si absent dans les listes.
        // Propage explicitement toute erreur (zéro avalement par `if let Ok`).
        match origin {
            AmbiguousOrigin::Place { v } => {
                if matches!(c_new_obs, ObservedOrderState::Absent)
                    && let Some(ref vid) = v.venue_order_id
                    && let Some(found) = self.fetch_order_with_404_retries(vid).await?
                {
                    c_new_obs = found.state;
                }
            }
            AmbiguousOrigin::Cancel { v } => {
                if matches!(v1_obs, Some(ObservedOrderState::Absent))
                    && let Some(ref vid) = v.venue_order_id
                    && let Some(found) = self.fetch_order_with_404_retries(vid).await?
                {
                    v1_obs = Some(found.state);
                }
            }
            AmbiguousOrigin::Replace { v1, v2 } => {
                if matches!(v1_obs, Some(ObservedOrderState::Absent))
                    && let Some(ref vid) = v1.venue_order_id
                    && let Some(found) = self.fetch_order_with_404_retries(vid).await?
                {
                    v1_obs = Some(found.state);
                }
                if matches!(c_new_obs, ObservedOrderState::Absent)
                    && let Some(ref vid) = v2.venue_order_id
                    && let Some(found) = self.fetch_order_with_404_retries(vid).await?
                {
                    c_new_obs = found.state;
                }
            }
        }

        let elapsed_ms = self.origin.mono_us().saturating_sub(started_mono_us) / 1_000;
        let decision = evaluate_reconcile_matrix(&ReconcileScanInput {
            is_replace,
            is_cancel,
            v1_obs: v1_obs.clone(),
            c_new_obs: c_new_obs.clone(),
            sync_reject_v1_proof: None,
            pagination_truncated: truncated,
            elapsed_ms,
            reconcile_timeout_ms: cfg.reconcile_timeout_ms,
            v1_partial_fill_breaks_v2,
            v1_sync_terminal_deadline_exceeded,
        });

        Ok((decision, pages_scanned, truncated, v1_obs, c_new_obs))
    }

    /// Annulation véritablement concurrente (`JoinSet`) avec `Arc<S>` et retries `Retry-After`
    /// jusqu'à `deadline` (`REQ-EXE-010`).
    pub async fn cancel_orders_concurrent_arc<S: OrderSink>(
        self: &Arc<Self>,
        sink: &Arc<S>,
        venue_order_ids: Vec<String>,
        deadline: tokio::time::Instant,
    ) -> (
        usize,       /*cancelled_or_404*/
        Vec<String>, /*remaining*/
        bool,        /*fatal*/
    ) {
        let mut set: JoinSet<(String, bool /*done*/, bool /*fatal*/)> = JoinSet::new();
        for raw_vid in venue_order_ids {
            let vid = raw_vid.trim().to_string();
            if vid.is_empty() {
                continue;
            }
            let rt = Arc::clone(self);
            let sink_c = Arc::clone(sink);
            set.spawn(async move {
                loop {
                    let now = tokio::time::Instant::now();
                    if now >= deadline {
                        return (vid, false, false);
                    }
                    let rem_cd = rt.cooldown_remaining_us(rt.origin.mono_us());
                    if rem_cd > 0 {
                        let sleep_dur = Duration::from_micros(rem_cd)
                            .min(deadline.saturating_duration_since(now));
                        tokio::time::sleep(sleep_dur).await;
                        if tokio::time::Instant::now() >= deadline {
                            return (vid, false, false);
                        }
                    }

                    let left = deadline.saturating_duration_since(tokio::time::Instant::now());
                    if left.is_zero() {
                        return (vid, false, false);
                    }

                    let cancel_res =
                        tokio::time::timeout(left, sink_c.cancel_order(vid.clone())).await;
                    match cancel_res {
                        Ok(Ok(_)) => return (vid, true, false),
                        Ok(Err(SinkError::Revx(err))) => match err.classify() {
                            ErrorKind::Fatal => {
                                if is_shared_client_fatal(&err) {
                                    rt.fatal_triggered.store(true, Ordering::Relaxed);
                                }
                                rt.metrics.fatal_count.fetch_add(1, Ordering::Relaxed);
                                return (vid, false, true);
                            }
                            ErrorKind::RateLimited => {
                                let wait_ms = err
                                    .retry_after()
                                    .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
                                    .unwrap_or(DEFAULT_RETRY_AFTER_MS);
                                let _ = rt.record_rate_limit(wait_ms);
                                continue;
                            }
                            ErrorKind::OrderRejected if err.is_not_found() => {
                                // 404 : ordre déjà absent/exécuté ; revérifié par le scan active_orders final.
                                return (vid, true, false);
                            }
                            _ => {
                                let backoff = Duration::from_millis(100).min(
                                    deadline.saturating_duration_since(tokio::time::Instant::now()),
                                );
                                if backoff.is_zero() {
                                    return (vid, false, false);
                                }
                                tokio::time::sleep(backoff).await;
                            }
                        },
                        Ok(Err(_)) => return (vid, false, false),
                        Err(_) => return (vid, false, false),
                    }
                }
            });
        }

        let mut done = 0usize;
        let mut remaining = Vec::new();
        let mut fatal = false;
        while let Some(res) = set.join_next().await {
            match res {
                Ok((_, true, f)) => {
                    done = done.saturating_add(1);
                    fatal |= f;
                }
                Ok((vid, false, f)) => {
                    remaining.push(vid);
                    fatal |= f;
                }
                Err(_) => {
                    fatal = true;
                }
            }
        }
        (done, remaining, fatal)
    }
}

/// Suivi dédié des versions `V1` remplacées par `V2`, strictement séparé de `OrderSlot`
/// (vigilance Lot 4C : comptabilise fills tardifs et réserves `(d)` sans violer la précondition
/// de `OrderSlot::record_accounted_fill`).
#[derive(Debug, Clone)]
pub struct ReplacedV1Record {
    pub pair: TradingPair,
    pub version: OrderVersion,
    pub closed_mono_us: u64,
    pub closed_ts_ms: u64,
    pub filled_size_confirmed: Option<FixedDecimal>,
    /// Horodatage monotone auquel l'entrée est explicitement confirmée close
    /// (voie `(i)` `accounted_fills == filled_size` / `0`, ou voie `(ii)` `WayIiProof`).
    pub confirmed_closed_mono_us: Option<u64>,
}

/// Gestionnaire séparé des `V1` remplacés par `V2`.
#[derive(Debug, Default, Clone)]
pub struct ReplacedV1Tracker {
    entries: Vec<ReplacedV1Record>,
}

impl ReplacedV1Tracker {
    /// Enregistre une version `V1` remplacée par `V2`.
    ///
    /// Retourne `Err("replaced_v1_capacity_saturated")` si la capacité (`64`) est atteinte
    /// sans entrée explicitement confirmée close à évincer (zéro éviction silencieuse).
    pub fn record_replaced(
        &mut self,
        pair: TradingPair,
        version: OrderVersion,
        closed_mono_us: u64,
        closed_ts_ms: u64,
    ) -> Result<(), &'static str> {
        if self.entries.len() >= MAX_REPLACED_V1_PER_PAIR {
            let Some(evict_idx) = self
                .entries
                .iter()
                .position(|rec| rec.confirmed_closed_mono_us.is_some())
            else {
                return Err("replaced_v1_capacity_saturated");
            };
            self.entries.remove(evict_idx);
        }
        self.entries.push(ReplacedV1Record {
            pair,
            version,
            closed_mono_us,
            closed_ts_ms,
            filled_size_confirmed: None,
            confirmed_closed_mono_us: None,
        });
        Ok(())
    }

    pub fn entries(&self) -> &[ReplacedV1Record] {
        &self.entries
    }

    pub fn entries_mut(&mut self) -> &mut [ReplacedV1Record] {
        &mut self.entries
    }

    /// Marque un `filled_size` autoritatif confirmé pour `index` ; clôture si `== 0` ou `== accounted_fills`.
    pub fn mark_filled_size_confirmed(
        &mut self,
        index: usize,
        filled_size: FixedDecimal,
        now_mono_us: u64,
    ) {
        if let Some(rec) = self.entries.get_mut(index) {
            rec.filled_size_confirmed = Some(filled_size);
            if filled_size.is_zero() || rec.version.accounted_fills == filled_size {
                rec.confirmed_closed_mono_us.get_or_insert(now_mono_us);
            }
        }
    }

    /// Marque l'entrée `index` comme confirmée close via `WayIiProof`.
    pub fn mark_way_ii_closed(
        &mut self,
        index: usize,
        _proof: engine_core::WayIiProof,
        now_mono_us: u64,
    ) {
        if let Some(rec) = self.entries.get_mut(index) {
            rec.confirmed_closed_mono_us.get_or_insert(now_mono_us);
        }
    }

    /// Applique un fill tardif attribué à l'entrée `index` (arithmétique vérifiée, zéro sur-fill).
    pub fn record_late_fill(
        &mut self,
        index: usize,
        fill_qty: FixedDecimal,
        fill_price: FixedDecimal,
        fee_quote: FixedDecimal,
        fee_base: FixedDecimal,
        t_fill_detected_mono_us: u64,
    ) -> Option<PostSnapshotFill> {
        let rec = self.entries.get_mut(index)?;
        let next_accounted = rec.version.accounted_fills.checked_add(fill_qty).ok()?;
        let next_remaining = rec.version.remaining_qty.checked_sub(fill_qty).ok()?;
        rec.version.accounted_fills = next_accounted;
        rec.version.remaining_qty = next_remaining;
        if let Some(filled) = rec.filled_size_confirmed
            && rec.version.accounted_fills == filled
        {
            rec.confirmed_closed_mono_us
                .get_or_insert(t_fill_detected_mono_us);
        }
        Some(PostSnapshotFill {
            side: rec.version.side,
            fill_price,
            fill_base: fill_qty,
            fee_quote,
            fee_base,
            order_t_ack_mono_us: rec.version.t_ack_mono_us,
            t_fill_detected_mono_us,
        })
    }

    /// Purge exclusivement les entrées `V1` explicitement confirmées closes **et** reflétées
    /// dans un snapshot `balances()` accepté ultérieur (`bal_send_mono_us > confirmed_closed_mono_us`).
    pub fn prune_settled(&mut self, last_accepted_balance_send_mono_us: Option<u64>) {
        let Some(bal_us) = last_accepted_balance_send_mono_us else {
            return;
        };
        self.entries.retain(|rec| {
            !rec.confirmed_closed_mono_us
                .is_some_and(|closed_us| bal_us > closed_us)
        });
    }
}

/// Construit une liste d'`AttributionCandidate` avec **trimming obligatoire** de tous les IDs
/// (`venue_order_id`, `client_order_id`) avant appel à `engine_core::private_trades::attribute_trade`
/// (vigilance Lot 4C).
pub fn build_trimmed_attribution_candidates(
    bid_slot: &OrderSlot,
    ask_slot: &OrderSlot,
    replaced_v1: &ReplacedV1Tracker,
    pair: &TradingPair,
    now_epoch_ms: u64,
) -> (Vec<AttributionCandidate>, Vec<CandidateTarget>) {
    let mut candidates = Vec::new();
    let mut targets = Vec::new();

    let push_version = |cands: &mut Vec<AttributionCandidate>,
                        tgts: &mut Vec<CandidateTarget>,
                        v: &OrderVersion,
                        end_ts_ms: u64,
                        target: CandidateTarget| {
        let trimmed_cid = v.client_order_id.trim().to_string();
        let trimmed_vid = v
            .venue_order_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let idx = cands.len();
        cands.push(AttributionCandidate {
            index: idx,
            client_order_id: trimmed_cid,
            venue_order_id: trimmed_vid,
            side: v.side,
            price: v.price,
            remaining_qty: v.remaining_qty,
            sent_ts_ms: v.sent_ts_ms,
            end_ts_ms,
        });
        tgts.push(target);
    };

    for (slot, side) in [
        (bid_slot, ExecOrderSide::Buy),
        (ask_slot, ExecOrderSide::Sell),
    ] {
        match slot.state() {
            OrderState::Idle => {}
            OrderState::PendingPlace { v, .. }
            | OrderState::Live { v }
            | OrderState::PendingCancel { v, .. } => {
                push_version(
                    &mut candidates,
                    &mut targets,
                    v,
                    now_epoch_ms,
                    CandidateTarget::Slot(side),
                );
            }
            OrderState::Terminal {
                v, closed_ts_ms, ..
            } => {
                push_version(
                    &mut candidates,
                    &mut targets,
                    v,
                    *closed_ts_ms,
                    CandidateTarget::Slot(side),
                );
            }
            OrderState::PendingReplace { v1, v2, .. } => {
                push_version(
                    &mut candidates,
                    &mut targets,
                    v1,
                    now_epoch_ms,
                    CandidateTarget::Slot(side),
                );
                push_version(
                    &mut candidates,
                    &mut targets,
                    v2,
                    now_epoch_ms,
                    CandidateTarget::Slot(side),
                );
            }
            OrderState::Ambiguous { origin, .. } => match origin {
                AmbiguousOrigin::Place { v } | AmbiguousOrigin::Cancel { v } => {
                    push_version(
                        &mut candidates,
                        &mut targets,
                        v,
                        now_epoch_ms,
                        CandidateTarget::Slot(side),
                    );
                }
                AmbiguousOrigin::Replace { v1, v2 } => {
                    push_version(
                        &mut candidates,
                        &mut targets,
                        v1,
                        now_epoch_ms,
                        CandidateTarget::Slot(side),
                    );
                    push_version(
                        &mut candidates,
                        &mut targets,
                        v2,
                        now_epoch_ms,
                        CandidateTarget::Slot(side),
                    );
                }
            },
            OrderState::Quarantined { origin, .. } => match origin {
                engine_core::QuarantinedOrigin::Place { v }
                | engine_core::QuarantinedOrigin::Cancel { v }
                | engine_core::QuarantinedOrigin::TerminalTimeout { v, .. }
                | engine_core::QuarantinedOrigin::StartupOrphan { v } => {
                    push_version(
                        &mut candidates,
                        &mut targets,
                        v,
                        now_epoch_ms,
                        CandidateTarget::Slot(side),
                    );
                }
                engine_core::QuarantinedOrigin::Replace { v1, v2 } => {
                    push_version(
                        &mut candidates,
                        &mut targets,
                        v1,
                        now_epoch_ms,
                        CandidateTarget::Slot(side),
                    );
                    push_version(
                        &mut candidates,
                        &mut targets,
                        v2,
                        now_epoch_ms,
                        CandidateTarget::Slot(side),
                    );
                }
            },
        }
    }

    for (idx, rec) in replaced_v1.entries().iter().enumerate() {
        if &rec.pair == pair {
            push_version(
                &mut candidates,
                &mut targets,
                &rec.version,
                rec.closed_ts_ms,
                CandidateTarget::ReplacedV1(idx),
            );
        }
    }

    (candidates, targets)
}

/// Cible résolue pour l'attribution `Exact` d'un fill privé.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CandidateTarget {
    Slot(ExecOrderSide),
    ReplacedV1(usize),
}

/// Attribue un `PrivateTradeEvent` avec trimming garanti de tous les IDs candidats.
#[allow(clippy::too_many_arguments)]
pub fn attribute_private_trade_trimmed(
    trade: &PrivateTradeEvent,
    bid_slot: &OrderSlot,
    ask_slot: &OrderSlot,
    replaced_v1: &ReplacedV1Tracker,
    pair: &TradingPair,
    now_epoch_ms: u64,
    clock: &ClockSnapshot,
    post_terminal_grace_ms: u64,
) -> (AttributionResult, Option<CandidateTarget>) {
    let (candidates, targets) =
        build_trimmed_attribution_candidates(bid_slot, ask_slot, replaced_v1, pair, now_epoch_ms);
    let result = attribute_trade(trade, &candidates, clock, post_terminal_grace_ms);
    let target = match result {
        AttributionResult::Exact {
            candidate_index, ..
        } => targets.get(candidate_index).copied(),
        _ => None,
    };
    (result, target)
}

/// Commande prioritaire d'annulation (`cancel_tx`, **exemptée de tout blocage disque WAL**).
pub struct CancelCommand {
    pub pair: TradingPair,
    pub feed_label: Option<String>,
    pub side: ExecOrderSide,
    pub venue_order_id: String,
    pub client_order_id: String,
    pub local_order_seq: u64,
    pub t_book_recv_mono_us: u64,
    pub reason: &'static str,
    pub ack: Option<oneshot::Sender<ActorCancelOutcome>>,
}

/// Résultat renvoyé pour une commande `cancel`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ActorCancelOutcome {
    Cancelled200Ok {
        t_http_send_mono_us: u64,
        closed_mono_us: u64,
        closed_ts_ms: u64,
    },
    NoopShadow {
        t_http_send_mono_us: u64,
    },
    RetryLater {
        retry_after_ms: Option<u64>,
    },
    NeedsReconciliation {
        http_status: Option<u16>,
        error_kind: String,
    },
    FatalSticky {
        sub_account_wide: bool,
        reason: QuarantineReason,
    },
}

/// Commande de placement ou remplacement (`order_tx`, **attend `OrderIntent` `flush()+oneshot`
/// avant capture de `t_http_send_mono_us`**).
pub enum OrderCommand {
    Place {
        pair: TradingPair,
        feed_label: Option<String>,
        side: ExecOrderSide,
        price: FixedDecimal,
        quantity: FixedDecimal,
        post_only_instruction: String,
        reduce_only: bool,
        local_order_seq: u64,
        t_book_recv_mono_us: u64,
        request: VerifiedPlaceOrder,
        ack: Option<oneshot::Sender<ActorOrderOutcome>>,
    },
    Replace {
        pair: TradingPair,
        feed_label: Option<String>,
        side: ExecOrderSide,
        venue_order_id: String,
        parent_client_order_id: String,
        price: FixedDecimal,
        quantity: FixedDecimal,
        post_only_instruction: String,
        reduce_only: bool,
        local_order_seq: u64,
        t_book_recv_mono_us: u64,
        request: VerifiedReplaceOrder,
        ack: Option<oneshot::Sender<ActorOrderOutcome>>,
    },
}

/// Résultat renvoyé par `SubAccountActor` après `POST`/`PUT`.
#[derive(Debug, Clone)]
pub enum ActorOrderOutcome {
    Accepted {
        receipt: OrderReceipt,
        t_http_send_mono_us: u64,
        t_ack_mono_us: u64,
    },
    NoopShadow {
        t_http_send_mono_us: u64,
    },
    SkippedRateLimitedOrShutdown {
        reason: &'static str,
    },
    RejectedToIdle {
        http_status: Option<u16>,
        pause_insufficient_funds: bool,
        escalate_pair_role: Option<QuarantineReason>,
    },
    QuarantinedSticky {
        reason: QuarantineReason,
        http_status: Option<u16>,
    },
    AmbiguousNeedsReconcile {
        t_http_send_mono_us: u64,
        http_status: Option<u16>,
        error_kind: String,
        escalate_pair_role: Option<QuarantineReason>,
    },
    WalError,
}

/// Handles clonables vers un `SubAccountActor`.
#[derive(Clone)]
pub struct SubAccountActorHandle {
    pub cancel_tx: mpsc::Sender<CancelCommand>,
    pub order_tx: mpsc::Sender<OrderCommand>,
}

/// Événement asynchrone de faute sticky / fatale signalé par l'acteur vers l'orchestrateur.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActorFaultNotice {
    pub key: PairKey,
    pub reason: QuarantineReason,
    pub scope: LatchScope,
    pub persisted_sticky: bool,
}

/// Acteur asynchrone dédié à un `sub_account_id` (`ARCHITECTURE_PHASE2.md` §3.1–§3.2).
///
/// - `cancel_rx` priorisé par `tokio::select! { biased; ... }` **sans aucune attente disque WAL**.
/// - `order_rx` persiste `OrderIntent` (`flush()+oneshot`) **avant** `t_http_send_mono_us`.
pub struct SubAccountActor<S: OrderSink> {
    pub runtime: Arc<SubAccountRuntime>,
    pub sink: Arc<S>,
    pub wal: WalHandles,
    pub cfg: EngineConfig,
    pub latency_samples: Arc<Mutex<Vec<u64>>>,
    pub fault_tx: Option<mpsc::Sender<ActorFaultNotice>>,
    pub is_live: bool,
}

impl<S: OrderSink> SubAccountActor<S> {
    #[allow(clippy::too_many_arguments)]
    pub fn spawn(
        runtime: Arc<SubAccountRuntime>,
        sink: Arc<S>,
        wal: WalHandles,
        cfg: EngineConfig,
        latency_samples: Arc<Mutex<Vec<u64>>>,
        fault_tx: Option<mpsc::Sender<ActorFaultNotice>>,
        mut shutdown_rx: watch::Receiver<Option<engine_core::exec_record::EngineShutdownReason>>,
        is_live: bool,
    ) -> (SubAccountActorHandle, JoinHandle<()>) {
        let (cancel_tx, mut cancel_rx) =
            mpsc::channel::<CancelCommand>(ACTOR_CANCEL_CHANNEL_CAPACITY);
        let (order_tx, mut order_rx) = mpsc::channel::<OrderCommand>(ACTOR_ORDER_CHANNEL_CAPACITY);

        let mut actor = Self {
            runtime,
            sink,
            wal,
            cfg,
            latency_samples,
            fault_tx,
            is_live,
        };

        let handle = tokio::spawn(async move {
            let mut cancel_closed = false;
            let mut order_closed = false;
            loop {
                let is_shutting_down = shutdown_rx.borrow().is_some();
                if cancel_closed && (order_closed || is_shutting_down) {
                    break;
                }
                tokio::select! {
                    biased;
                    cancel_opt = cancel_rx.recv(), if !cancel_closed => {
                        match cancel_opt {
                            Some(cmd) => actor.handle_cancel(cmd).await,
                            None => cancel_closed = true,
                        }
                    }
                    order_opt = order_rx.recv(), if !is_shutting_down && !order_closed => {
                        match order_opt {
                            Some(cmd) => actor.handle_order(cmd, &shutdown_rx).await,
                            None => order_closed = true,
                        }
                    }
                    changed = shutdown_rx.changed(), if !is_shutting_down => {
                        if changed.is_err() {
                            break;
                        }
                    }
                }
            }
            // Vider les annulations restantes après fermeture des émetteurs.
            while let Ok(cmd) = cancel_rx.try_recv() {
                actor.handle_cancel(cmd).await;
            }
        });

        (
            SubAccountActorHandle {
                cancel_tx,
                order_tx,
            },
            handle,
        )
    }

    fn record_latency(&self, t_book_recv_mono_us: u64, t_http_send_mono_us: u64) {
        let delta = t_http_send_mono_us.saturating_sub(t_book_recv_mono_us);
        if let Ok(mut buf) = self.latency_samples.lock() {
            if buf.len() >= 100_000 {
                let half = buf.len() / 2;
                buf.drain(0..half);
            }
            buf.push(delta);
        }
    }

    async fn persist_sticky_latch(
        &self,
        scope: LatchScope,
        reason: QuarantineReason,
    ) -> Result<(), crate::wal::WalError> {
        if !self.is_live {
            return Ok(());
        }
        let envelope_sa = match &scope {
            LatchScope::GlobalKillSwitch => None,
            LatchScope::SubAccount { sub_account_id } | LatchScope::Pair { sub_account_id, .. } => {
                Some(sub_account_id.clone())
            }
        };
        self.wal
            .write_sticky_latch(WalEvent {
                mono_us: self.runtime.origin.mono_us(),
                epoch_ms: current_epoch_ms(),
                sub_account_id: envelope_sa,
                feed_label: None,
                record: ExecutionRecord::StickyLatchSet {
                    scope,
                    reason: reason.code().to_string(),
                    ts_ms: current_epoch_ms(),
                },
            })
            .await
            .map(|_| ())
    }

    async fn notify_fault(&self, pair: &TradingPair, reason: QuarantineReason) {
        let scope = match reason.scope_kind() {
            engine_core::QuarantineScopeKind::GlobalKillSwitch => LatchScope::GlobalKillSwitch,
            engine_core::QuarantineScopeKind::SubAccount => LatchScope::SubAccount {
                sub_account_id: self.runtime.sub_account_id.to_string(),
            },
            engine_core::QuarantineScopeKind::Pair => LatchScope::Pair {
                sub_account_id: self.runtime.sub_account_id.to_string(),
                symbol: pair.clone(),
            },
        };
        let mut persisted_sticky = false;
        if reason.is_sticky() {
            match self.persist_sticky_latch(scope.clone(), reason).await {
                Ok(()) => {
                    persisted_sticky = self.is_live;
                }
                Err(err) => {
                    eprintln!(
                        "fatal: failed to persist StickyLatchSet for {}: {err}",
                        self.runtime.sub_account_id
                    );
                    self.runtime.fatal_triggered.store(true, Ordering::Relaxed);
                }
            }
        }
        if let Some(ref tx) = self.fault_tx {
            let _ = tx.try_send(ActorFaultNotice {
                key: PairKey::new(self.runtime.sub_account_id.to_string(), pair.clone()),
                reason,
                scope,
                persisted_sticky,
            });
        }
    }

    /// **Exempté de tout blocage disque WAL** (`REQ-STR-008`, `ARCHITECTURE_PHASE2.md` §3.2).
    async fn handle_cancel(&mut self, cmd: CancelCommand) {
        // Respecter uniquement l'expiration du Retry-After (pas la pause fenêtre 429).
        self.runtime.wait_cooldown().await;

        let t_http_send_mono_us = self.runtime.origin.mono_us();
        self.record_latency(cmd.t_book_recv_mono_us, t_http_send_mono_us);

        let outcome = match self.sink.cancel_order(cmd.venue_order_id.clone()).await {
            Ok(SinkOutcome::Cancelled) => {
                let closed_mono_us = self.runtime.origin.mono_us();
                let rtt_ms = closed_mono_us.saturating_sub(t_http_send_mono_us) / 1_000;
                let _ = self.runtime.record_rtt_ms(rtt_ms, &self.cfg);
                let _ = self
                    .wal
                    .send_control(WalEvent {
                        mono_us: closed_mono_us,
                        epoch_ms: current_epoch_ms(),
                        sub_account_id: Some(self.runtime.sub_account_id.to_string()),
                        feed_label: cmd.feed_label.clone(),
                        record: ExecutionRecord::OrderLifecycleEvent {
                            symbol: cmd.pair.clone(),
                            client_order_id: cmd.client_order_id,
                            venue_order_id: Some(cmd.venue_order_id),
                            parent_client_order_id: None,
                            local_order_seq: cmd.local_order_seq,
                            side: cmd.side,
                            prev_state: "pending_cancel".to_string(),
                            new_state: "terminal".to_string(),
                            price: None,
                            quantity: None,
                            filled_size: None,
                            t_http_send_mono_us: Some(t_http_send_mono_us),
                            t_event_mono_us: closed_mono_us,
                            http_status: Some(200),
                            error_kind: None,
                            reason: cmd.reason.to_string(),
                        },
                    })
                    .await;
                ActorCancelOutcome::Cancelled200Ok {
                    t_http_send_mono_us,
                    closed_mono_us,
                    closed_ts_ms: current_epoch_ms(),
                }
            }
            Ok(SinkOutcome::NoopDryRun | SinkOutcome::NoopReplay) => {
                ActorCancelOutcome::NoopShadow {
                    t_http_send_mono_us,
                }
            }
            Ok(SinkOutcome::Executed(_)) => ActorCancelOutcome::Cancelled200Ok {
                t_http_send_mono_us,
                closed_mono_us: self.runtime.origin.mono_us(),
                closed_ts_ms: current_epoch_ms(),
            },
            Err(sink_err) => {
                let class = sink_error_to_mutator_class(&sink_err);
                let (http_status, kind_str) = match &sink_err {
                    SinkError::Revx(e) => {
                        (e.status_code(), error_kind_label(e.classify()).to_string())
                    }
                    SinkError::Validation(_) | SinkError::CancelAllNotPermitted => {
                        (None, "InvalidRequest".to_string())
                    }
                };
                let decision = self.runtime.classify_mutator_error_for_pair(
                    &cmd.pair,
                    MutatorOp::Cancel,
                    class,
                    self.cfg.max_consecutive_rejects,
                );
                match decision {
                    MutatorErrorDecision::QuarantineSticky { reason } => {
                        let sub_account_wide = matches!(
                            reason,
                            QuarantineReason::FatalError {
                                sub_account_wide: true
                            }
                        );
                        if sub_account_wide {
                            self.runtime.fatal_triggered.store(true, Ordering::Relaxed);
                        }
                        self.runtime
                            .metrics
                            .fatal_count
                            .fetch_add(1, Ordering::Relaxed);
                        self.notify_fault(&cmd.pair, reason).await;
                        ActorCancelOutcome::FatalSticky {
                            sub_account_wide,
                            reason,
                        }
                    }
                    MutatorErrorDecision::RetryBackToLive { retry_after_ms, .. } => {
                        if let Some(wait_ms) = retry_after_ms {
                            let _ = self.runtime.record_rate_limit(wait_ms);
                        } else if matches!(class, MutatorErrorClass::RateLimited { .. }) {
                            let _ = self.runtime.record_rate_limit(DEFAULT_RETRY_AFTER_MS);
                        }
                        if let Some(st) = http_status {
                            self.runtime.metrics.record_reject_status(st);
                        }
                        ActorCancelOutcome::RetryLater { retry_after_ms }
                    }
                    MutatorErrorDecision::EnterAmbiguous { .. } => {
                        self.runtime
                            .metrics
                            .ambiguous_execution_count
                            .fetch_add(1, Ordering::Relaxed);
                        if let Some(st) = http_status {
                            self.runtime.metrics.record_reject_status(st);
                        }
                        ActorCancelOutcome::NeedsReconciliation {
                            http_status,
                            error_kind: kind_str,
                        }
                    }
                    MutatorErrorDecision::ReturnToIdleNoGrace { .. } => {
                        ActorCancelOutcome::RetryLater {
                            retry_after_ms: None,
                        }
                    }
                }
            }
        };

        if let Some(ack) = cmd.ack {
            let _ = ack.send(outcome);
        }
    }

    async fn handle_order(
        &mut self,
        cmd: OrderCommand,
        shutdown_rx: &watch::Receiver<Option<engine_core::exec_record::EngineShutdownReason>>,
    ) {
        if shutdown_rx.borrow().is_some()
            || self.runtime.fatal_triggered.load(Ordering::Relaxed)
            || self.runtime.is_quote_paused_by_429()
            || self
                .runtime
                .cooldown_remaining_us(self.runtime.origin.mono_us())
                > 0
        {
            let outcome = ActorOrderOutcome::SkippedRateLimitedOrShutdown {
                reason: "shutdown_fatal_or_rate_limited",
            };
            match cmd {
                OrderCommand::Place { ack: Some(tx), .. }
                | OrderCommand::Replace { ack: Some(tx), .. } => {
                    let _ = tx.send(outcome);
                }
                _ => {}
            }
            return;
        }

        match cmd {
            OrderCommand::Place {
                pair,
                feed_label,
                side,
                price,
                quantity,
                post_only_instruction,
                reduce_only,
                local_order_seq,
                t_book_recv_mono_us,
                request,
                ack,
            } => {
                let cid = request.client_order_id().to_string();
                let t_intent_mono_us = self.runtime.origin.mono_us();
                let intent_ts_ms = current_epoch_ms();
                let wal_event = WalEvent {
                    mono_us: t_intent_mono_us,
                    epoch_ms: intent_ts_ms,
                    sub_account_id: if self.is_live || self.sink_has_sub_account() {
                        Some(self.runtime.sub_account_id.to_string())
                    } else {
                        None
                    },
                    feed_label: feed_label.clone(),
                    record: ExecutionRecord::OrderIntent {
                        symbol: pair.clone(),
                        client_order_id: cid.clone(),
                        parent_client_order_id: None,
                        local_order_seq,
                        intent_kind: OrderIntentKind::Place,
                        side,
                        price: Some(price),
                        quantity: Some(quantity),
                        post_only_instruction: Some(post_only_instruction),
                        reduce_only,
                        t_intent_mono_us,
                        intent_ts_ms,
                    },
                };

                // OBLIGATOIRE : flush() + oneshot AVANT capture de `t_http_send_mono_us`.
                if self.wal.write_order_intent(wal_event).await.is_err() {
                    if let Some(tx) = ack {
                        let _ = tx.send(ActorOrderOutcome::WalError);
                    }
                    return;
                }

                // Dernière vérification d'arrêt avant l'envoi HTTP effectif.
                if shutdown_rx.borrow().is_some() {
                    if let Some(tx) = ack {
                        let _ = tx.send(ActorOrderOutcome::SkippedRateLimitedOrShutdown {
                            reason: "shutdown_after_wal",
                        });
                    }
                    return;
                }

                let t_http_send_mono_us = self.runtime.origin.mono_us();
                self.record_latency(t_book_recv_mono_us, t_http_send_mono_us);

                let outcome = match self.sink.place_order(request).await {
                    Ok(SinkOutcome::Executed(receipt)) => {
                        let t_ack_mono_us = self.runtime.origin.mono_us();
                        let rtt_ms = t_ack_mono_us.saturating_sub(t_http_send_mono_us) / 1_000;
                        let _ = self.runtime.record_rtt_ms(rtt_ms, &self.cfg);
                        let receipt_valid = receipt.client_order_id == cid
                            && !receipt.venue_order_id.trim().is_empty();
                        if receipt_valid {
                            self.runtime.reset_consecutive_rejects(&pair);
                            let _ = self
                                .wal
                                .send_control(WalEvent {
                                    mono_us: t_ack_mono_us,
                                    epoch_ms: current_epoch_ms(),
                                    sub_account_id: Some(self.runtime.sub_account_id.to_string()),
                                    feed_label,
                                    record: ExecutionRecord::OrderLifecycleEvent {
                                        symbol: pair,
                                        client_order_id: cid,
                                        venue_order_id: Some(receipt.venue_order_id.clone()),
                                        parent_client_order_id: None,
                                        local_order_seq,
                                        side,
                                        prev_state: "pending_place".to_string(),
                                        new_state: "live".to_string(),
                                        price: Some(price),
                                        quantity: Some(quantity),
                                        filled_size: None,
                                        t_http_send_mono_us: Some(t_http_send_mono_us),
                                        t_event_mono_us: t_ack_mono_us,
                                        http_status: Some(200),
                                        error_kind: None,
                                        reason: "place_receipt".to_string(),
                                    },
                                })
                                .await;
                            ActorOrderOutcome::Accepted {
                                receipt,
                                t_http_send_mono_us,
                                t_ack_mono_us,
                            }
                        } else {
                            self.runtime
                                .metrics
                                .ambiguous_execution_count
                                .fetch_add(1, Ordering::Relaxed);
                            let non_empty_vid = (!receipt.venue_order_id.trim().is_empty())
                                .then(|| receipt.venue_order_id.clone());
                            let _ = self
                                .wal
                                .send_control(WalEvent {
                                    mono_us: t_ack_mono_us,
                                    epoch_ms: current_epoch_ms(),
                                    sub_account_id: Some(self.runtime.sub_account_id.to_string()),
                                    feed_label,
                                    record: ExecutionRecord::OrderLifecycleEvent {
                                        symbol: pair,
                                        client_order_id: cid,
                                        venue_order_id: non_empty_vid,
                                        parent_client_order_id: None,
                                        local_order_seq,
                                        side,
                                        prev_state: "pending_place".to_string(),
                                        new_state: "ambiguous".to_string(),
                                        price: Some(price),
                                        quantity: Some(quantity),
                                        filled_size: None,
                                        t_http_send_mono_us: Some(t_http_send_mono_us),
                                        t_event_mono_us: t_ack_mono_us,
                                        http_status: Some(200),
                                        error_kind: Some("ReceiptMismatch".to_string()),
                                        reason: "place_receipt_id_mismatch".to_string(),
                                    },
                                })
                                .await;
                            ActorOrderOutcome::AmbiguousNeedsReconcile {
                                t_http_send_mono_us,
                                http_status: Some(200),
                                error_kind: "ReceiptMismatch".to_string(),
                                escalate_pair_role: None,
                            }
                        }
                    }
                    Ok(SinkOutcome::NoopDryRun | SinkOutcome::NoopReplay) => {
                        ActorOrderOutcome::NoopShadow {
                            t_http_send_mono_us,
                        }
                    }
                    Ok(SinkOutcome::Cancelled) => ActorOrderOutcome::SkippedRateLimitedOrShutdown {
                        reason: "unexpected_cancelled_outcome",
                    },
                    Err(sink_err) => {
                        self.handle_mutator_error(
                            MutatorOp::Place,
                            &pair,
                            feed_label,
                            cid,
                            None,
                            local_order_seq,
                            side,
                            t_http_send_mono_us,
                            sink_err,
                        )
                        .await
                    }
                };
                if let Some(tx) = ack {
                    let _ = tx.send(outcome);
                }
            }
            OrderCommand::Replace {
                pair,
                feed_label,
                side,
                venue_order_id,
                parent_client_order_id,
                price,
                quantity,
                post_only_instruction,
                reduce_only,
                local_order_seq,
                t_book_recv_mono_us,
                request,
                ack,
            } => {
                let cid = request.client_order_id().to_string();
                let t_intent_mono_us = self.runtime.origin.mono_us();
                let intent_ts_ms = current_epoch_ms();
                let wal_event = WalEvent {
                    mono_us: t_intent_mono_us,
                    epoch_ms: intent_ts_ms,
                    sub_account_id: Some(self.runtime.sub_account_id.to_string()),
                    feed_label: feed_label.clone(),
                    record: ExecutionRecord::OrderIntent {
                        symbol: pair.clone(),
                        client_order_id: cid.clone(),
                        parent_client_order_id: Some(parent_client_order_id.clone()),
                        local_order_seq,
                        intent_kind: OrderIntentKind::Replace,
                        side,
                        price: Some(price),
                        quantity: Some(quantity),
                        post_only_instruction: Some(post_only_instruction),
                        reduce_only,
                        t_intent_mono_us,
                        intent_ts_ms,
                    },
                };

                if self.wal.write_order_intent(wal_event).await.is_err() {
                    if let Some(tx) = ack {
                        let _ = tx.send(ActorOrderOutcome::WalError);
                    }
                    return;
                }

                if shutdown_rx.borrow().is_some() {
                    if let Some(tx) = ack {
                        let _ = tx.send(ActorOrderOutcome::SkippedRateLimitedOrShutdown {
                            reason: "shutdown_after_wal",
                        });
                    }
                    return;
                }

                let t_http_send_mono_us = self.runtime.origin.mono_us();
                self.record_latency(t_book_recv_mono_us, t_http_send_mono_us);

                let outcome = match self.sink.replace_order(venue_order_id, request).await {
                    Ok(SinkOutcome::Executed(receipt)) => {
                        let t_ack_mono_us = self.runtime.origin.mono_us();
                        let rtt_ms = t_ack_mono_us.saturating_sub(t_http_send_mono_us) / 1_000;
                        let _ = self.runtime.record_rtt_ms(rtt_ms, &self.cfg);
                        let receipt_valid = receipt.client_order_id == cid
                            && !receipt.venue_order_id.trim().is_empty();
                        if receipt_valid {
                            let _ = self
                                .wal
                                .send_control(WalEvent {
                                    mono_us: t_ack_mono_us,
                                    epoch_ms: current_epoch_ms(),
                                    sub_account_id: Some(self.runtime.sub_account_id.to_string()),
                                    feed_label,
                                    record: ExecutionRecord::OrderLifecycleEvent {
                                        symbol: pair,
                                        client_order_id: cid,
                                        venue_order_id: Some(receipt.venue_order_id.clone()),
                                        parent_client_order_id: Some(parent_client_order_id),
                                        local_order_seq,
                                        side,
                                        prev_state: "pending_replace".to_string(),
                                        new_state: "live".to_string(),
                                        price: Some(price),
                                        quantity: Some(quantity),
                                        filled_size: None,
                                        t_http_send_mono_us: Some(t_http_send_mono_us),
                                        t_event_mono_us: t_ack_mono_us,
                                        http_status: Some(200),
                                        error_kind: None,
                                        reason: "replace_receipt".to_string(),
                                    },
                                })
                                .await;
                            ActorOrderOutcome::Accepted {
                                receipt,
                                t_http_send_mono_us,
                                t_ack_mono_us,
                            }
                        } else {
                            self.runtime
                                .metrics
                                .ambiguous_execution_count
                                .fetch_add(1, Ordering::Relaxed);
                            let non_empty_vid = (!receipt.venue_order_id.trim().is_empty())
                                .then(|| receipt.venue_order_id.clone());
                            let _ = self
                                .wal
                                .send_control(WalEvent {
                                    mono_us: t_ack_mono_us,
                                    epoch_ms: current_epoch_ms(),
                                    sub_account_id: Some(self.runtime.sub_account_id.to_string()),
                                    feed_label,
                                    record: ExecutionRecord::OrderLifecycleEvent {
                                        symbol: pair,
                                        client_order_id: cid,
                                        venue_order_id: non_empty_vid,
                                        parent_client_order_id: Some(parent_client_order_id),
                                        local_order_seq,
                                        side,
                                        prev_state: "pending_replace".to_string(),
                                        new_state: "ambiguous".to_string(),
                                        price: Some(price),
                                        quantity: Some(quantity),
                                        filled_size: None,
                                        t_http_send_mono_us: Some(t_http_send_mono_us),
                                        t_event_mono_us: t_ack_mono_us,
                                        http_status: Some(200),
                                        error_kind: Some("ReceiptMismatch".to_string()),
                                        reason: "replace_receipt_id_mismatch".to_string(),
                                    },
                                })
                                .await;
                            ActorOrderOutcome::AmbiguousNeedsReconcile {
                                t_http_send_mono_us,
                                http_status: Some(200),
                                error_kind: "ReceiptMismatch".to_string(),
                                escalate_pair_role: None,
                            }
                        }
                    }
                    Ok(SinkOutcome::NoopDryRun | SinkOutcome::NoopReplay) => {
                        ActorOrderOutcome::NoopShadow {
                            t_http_send_mono_us,
                        }
                    }
                    Ok(SinkOutcome::Cancelled) => ActorOrderOutcome::SkippedRateLimitedOrShutdown {
                        reason: "unexpected_cancelled_outcome",
                    },
                    Err(sink_err) => {
                        self.handle_mutator_error(
                            MutatorOp::Replace,
                            &pair,
                            feed_label,
                            cid,
                            Some(parent_client_order_id),
                            local_order_seq,
                            side,
                            t_http_send_mono_us,
                            sink_err,
                        )
                        .await
                    }
                };
                if let Some(tx) = ack {
                    let _ = tx.send(outcome);
                }
            }
        }
    }

    #[inline]
    fn sink_has_sub_account(&self) -> bool {
        true
    }

    #[allow(clippy::too_many_arguments)]
    async fn handle_mutator_error(
        &mut self,
        op: MutatorOp,
        pair: &TradingPair,
        feed_label: Option<String>,
        cid: String,
        parent_cid: Option<String>,
        local_order_seq: u64,
        side: ExecOrderSide,
        t_http_send_mono_us: u64,
        sink_err: SinkError,
    ) -> ActorOrderOutcome {
        let class = sink_error_to_mutator_class(&sink_err);
        let (http_status, kind_str) = match &sink_err {
            SinkError::Revx(e) => (e.status_code(), error_kind_label(e.classify()).to_string()),
            SinkError::Validation(_) | SinkError::CancelAllNotPermitted => {
                (None, "InvalidRequest".to_string())
            }
        };
        if let Some(st) = http_status {
            self.runtime.metrics.record_reject_status(st);
        }

        match class {
            MutatorErrorClass::RateLimited { retry_after_ms } => {
                let _ = self
                    .runtime
                    .record_rate_limit(retry_after_ms.unwrap_or(DEFAULT_RETRY_AFTER_MS));
            }
            MutatorErrorClass::Fatal { sub_account_wide } => {
                if sub_account_wide {
                    self.runtime.fatal_triggered.store(true, Ordering::Relaxed);
                }
                self.runtime
                    .metrics
                    .fatal_count
                    .fetch_add(1, Ordering::Relaxed);
            }
            MutatorErrorClass::OrderRejected { .. } => {
                self.runtime
                    .metrics
                    .order_rejected_count
                    .fetch_add(1, Ordering::Relaxed);
            }
            MutatorErrorClass::AmbiguousExecution => {
                self.runtime
                    .metrics
                    .ambiguous_execution_count
                    .fetch_add(1, Ordering::Relaxed);
            }
            MutatorErrorClass::TransientPreConnect | MutatorErrorClass::TransientOther => {
                self.runtime
                    .metrics
                    .transient_count
                    .fetch_add(1, Ordering::Relaxed);
            }
            MutatorErrorClass::InvalidRequest => {
                self.runtime
                    .metrics
                    .invalid_request_count
                    .fetch_add(1, Ordering::Relaxed);
            }
        }

        let decision = self.runtime.classify_mutator_error_for_pair(
            pair,
            op,
            class,
            self.cfg.max_consecutive_rejects,
        );

        let now_us = self.runtime.origin.mono_us();
        let _ = self
            .wal
            .send_control(WalEvent {
                mono_us: now_us,
                epoch_ms: current_epoch_ms(),
                sub_account_id: Some(self.runtime.sub_account_id.to_string()),
                feed_label,
                record: ExecutionRecord::OrderLifecycleEvent {
                    symbol: pair.clone(),
                    client_order_id: cid,
                    venue_order_id: None,
                    parent_client_order_id: parent_cid,
                    local_order_seq,
                    side,
                    prev_state: match op {
                        MutatorOp::Place => "pending_place".to_string(),
                        MutatorOp::Replace => "pending_replace".to_string(),
                        MutatorOp::Cancel => "pending_cancel".to_string(),
                    },
                    new_state: match decision {
                        MutatorErrorDecision::ReturnToIdleNoGrace { .. } => "idle".to_string(),
                        MutatorErrorDecision::RetryBackToLive { .. } => "live".to_string(),
                        MutatorErrorDecision::EnterAmbiguous { .. } => "ambiguous".to_string(),
                        MutatorErrorDecision::QuarantineSticky { .. } => "quarantined".to_string(),
                    },
                    price: None,
                    quantity: None,
                    filled_size: None,
                    t_http_send_mono_us: Some(t_http_send_mono_us),
                    t_event_mono_us: now_us,
                    http_status,
                    error_kind: Some(kind_str.clone()),
                    reason: format!("{decision:?}"),
                },
            })
            .await;

        match decision {
            MutatorErrorDecision::QuarantineSticky { reason } => {
                self.notify_fault(pair, reason).await;
                let _ = self
                    .wal
                    .send_control(WalEvent {
                        mono_us: now_us,
                        epoch_ms: current_epoch_ms(),
                        sub_account_id: Some(self.runtime.sub_account_id.to_string()),
                        feed_label: None,
                        record: ExecutionRecord::RiskEvent {
                            kind: RiskEventKind::Quarantine,
                            symbol: Some(pair.clone()),
                            sticky: true,
                            severity: RiskSeverity::Critical,
                            detail_redacted: reason.code().to_string(),
                            observed_value: None,
                            threshold_value: None,
                        },
                    })
                    .await;
                ActorOrderOutcome::QuarantinedSticky {
                    reason,
                    http_status,
                }
            }
            MutatorErrorDecision::ReturnToIdleNoGrace {
                pause_insufficient_funds,
                escalate_pair_role,
            } => {
                if let Some(reason) = escalate_pair_role {
                    self.notify_fault(pair, reason).await;
                }
                ActorOrderOutcome::RejectedToIdle {
                    http_status,
                    pause_insufficient_funds,
                    escalate_pair_role,
                }
            }
            MutatorErrorDecision::RetryBackToLive {
                escalate_pair_role, ..
            } => {
                if let Some(reason) = escalate_pair_role {
                    self.notify_fault(pair, reason).await;
                }
                ActorOrderOutcome::SkippedRateLimitedOrShutdown {
                    reason: "retry_back_to_live",
                }
            }
            MutatorErrorDecision::EnterAmbiguous { escalate_pair_role } => {
                if let Some(reason) = escalate_pair_role {
                    self.notify_fault(pair, reason).await;
                }
                ActorOrderOutcome::AmbiguousNeedsReconcile {
                    t_http_send_mono_us,
                    http_status,
                    error_kind: kind_str,
                    escalate_pair_role,
                }
            }
        }
    }
}

/// Helper pour router immédiatement une erreur `PrivateTradesErrorClass` vers `RoleAllocator` / `WalHandles`.
pub async fn handle_private_trades_error(
    pair: &TradingPair,
    sub_account_id: &SubAccountId,
    class: PrivateTradesErrorClass,
    wal: &WalHandles,
    origin: &ClockOrigin,
    is_live: bool,
) -> Result<Option<QuarantineReason>, crate::wal::WalError> {
    let Some(reason) = class.immediate_quarantine_reason() else {
        return Ok(None);
    };
    let scope = match reason.scope_kind() {
        engine_core::QuarantineScopeKind::GlobalKillSwitch => LatchScope::GlobalKillSwitch,
        engine_core::QuarantineScopeKind::SubAccount => LatchScope::SubAccount {
            sub_account_id: sub_account_id.to_string(),
        },
        engine_core::QuarantineScopeKind::Pair => LatchScope::Pair {
            sub_account_id: sub_account_id.to_string(),
            symbol: pair.clone(),
        },
    };
    let envelope_sa = match &scope {
        LatchScope::GlobalKillSwitch => None,
        LatchScope::SubAccount { sub_account_id } | LatchScope::Pair { sub_account_id, .. } => {
            Some(sub_account_id.clone())
        }
    };
    let now_us = origin.mono_us();
    let now_ms = current_epoch_ms();
    let latch_res = if is_live {
        wal.write_sticky_latch(WalEvent {
            mono_us: now_us,
            epoch_ms: now_ms,
            sub_account_id: envelope_sa.clone(),
            feed_label: None,
            record: ExecutionRecord::StickyLatchSet {
                scope,
                reason: reason.code().to_string(),
                ts_ms: now_ms,
            },
        })
        .await
        .map(|_| ())
    } else {
        Ok(())
    };
    let _ = wal
        .send_control(WalEvent {
            mono_us: now_us,
            epoch_ms: now_ms,
            sub_account_id: Some(sub_account_id.to_string()),
            feed_label: None,
            record: ExecutionRecord::RiskEvent {
                kind: RiskEventKind::Quarantine,
                symbol: Some(pair.clone()),
                sticky: reason.is_sticky(),
                severity: RiskSeverity::Critical,
                detail_redacted: reason.code().to_string(),
                observed_value: None,
                threshold_value: None,
            },
        })
        .await;
    latch_res?;
    Ok(Some(reason))
}

/// Prépare et traite un poll `private_trades` avec rejet des polls obsolètes et gestion des escalades.
pub async fn run_private_trades_tracker_poll(
    runtime: &SubAccountRuntime,
    pair: &TradingPair,
    tracker: &mut PrivateTradesTracker,
    clock_snap: &ClockSnapshot,
    cfg: &EngineConfig,
) -> Result<engine_core::PollProcessOutcome, PrivateTradesPollFailure> {
    let t_send_mono_us = runtime.origin.mono_us();
    let t_send_local_ms = current_epoch_ms();
    let in_flight = tracker
        .prepare_poll(t_send_mono_us, t_send_local_ms, clock_snap, cfg)
        .map_err(PrivateTradesPollFailure::Escalation)?;

    let resp = runtime
        .fetch_private_trades_fresh(
            pair,
            in_flight.start_date,
            in_flight.end_date,
            cfg.max_private_trade_pages,
        )
        .await
        .map_err(PrivateTradesPollFailure::Read)?;

    tracker
        .on_poll_response(in_flight, resp.trades, resp.truncated, cfg)
        .map_err(PrivateTradesPollFailure::Escalation)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PrivateTradesPollFailure {
    Escalation(PrivateTradesEscalation),
    Read(RuntimeReadError),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replaced_v1_tracker_accounts_late_fills_and_candidates_are_trimmed() {
        let pair = TradingPair::parse("AAA-BBB").unwrap();
        let mut tracker = ReplacedV1Tracker::default();
        let v1 = OrderVersion {
            client_order_id: "  cid-v1  ".to_string(),
            venue_order_id: Some("  vid-v1  ".to_string()),
            parent_client_order_id: None,
            local_order_seq: 1,
            side: ExecOrderSide::Buy,
            price: FixedDecimal::parse("100.0").unwrap(),
            original_qty: FixedDecimal::parse("0.2").unwrap(),
            remaining_qty: FixedDecimal::parse("0.2").unwrap(),
            filled_qty_confirmed: None,
            accounted_fills: FixedDecimal::ZERO,
            sent_mono_us: 1_000,
            sent_ts_ms: 1_000_000,
            t_ack_mono_us: Some(2_000),
            fee_quote_reserved: FixedDecimal::ZERO,
        };
        tracker
            .record_replaced(pair.clone(), v1, 5_000, 1_005_000)
            .unwrap();

        let bid_slot = OrderSlot::new(pair.clone(), ExecOrderSide::Buy);
        let ask_slot = OrderSlot::new(pair.clone(), ExecOrderSide::Sell);
        let trade = PrivateTradeEvent {
            trade_id: Some("t-1".to_string()),
            venue_order_id: Some("vid-v1".to_string()),
            client_order_id: Some("cid-v1".to_string()),
            side: Some(ExecOrderSide::Buy),
            price: FixedDecimal::parse("100.0").unwrap(),
            quantity: FixedDecimal::parse("0.05").unwrap(),
            tdt_venue_ms: 1_006_000,
            fee_amount: Some(FixedDecimal::parse("0.01").unwrap()),
            fee_currency: Some("BBB".to_string()),
        };
        let clock = ClockSnapshot::from_estimate(true, 0.0, 0.0, 25.0, 4_000);
        let (res, target) = attribute_private_trade_trimmed(
            &trade, &bid_slot, &ask_slot, &tracker, &pair, 1_006_000, &clock, 5_000,
        );
        assert_eq!(
            res,
            AttributionResult::Exact {
                candidate_index: 0,
                by_primary_key: true
            }
        );
        assert_eq!(target, Some(CandidateTarget::ReplacedV1(0)));

        let fill = tracker
            .record_late_fill(
                0,
                FixedDecimal::parse("0.05").unwrap(),
                FixedDecimal::parse("100.0").unwrap(),
                FixedDecimal::parse("0.01").unwrap(),
                FixedDecimal::ZERO,
                7_000,
            )
            .unwrap();
        assert_eq!(fill.order_t_ack_mono_us, Some(2_000));
        assert_eq!(fill.fee_quote, FixedDecimal::parse("0.01").unwrap());
        assert_eq!(
            tracker.entries().first().unwrap().version.accounted_fills,
            FixedDecimal::parse("0.05").unwrap()
        );
        // Overfill rejected cleanly without mutating state.
        assert!(
            tracker
                .record_late_fill(
                    0,
                    FixedDecimal::parse("0.50").unwrap(),
                    FixedDecimal::parse("100.0").unwrap(),
                    FixedDecimal::ZERO,
                    FixedDecimal::ZERO,
                    8_000,
                )
                .is_none()
        );
    }

    #[test]
    fn parse_balances_supports_root_array_and_data_envelope_and_rejects_bad_schema() {
        let root = serde_json::json!([
            {"currency": "AAA", "available": "1.5", "reserved": "0.5", "total": "2.0"}
        ]);
        let b1 = parse_balances_json(&root).unwrap();
        assert_eq!(
            b1.get("AAA").unwrap().available,
            FixedDecimal::parse("1.5").unwrap()
        );

        let wrapped = serde_json::json!({
            "data": [{"currency": "bbb", "available": 10.25, "reserved": 0}]
        });
        let b2 = parse_balances_json(&wrapped).unwrap();
        assert_eq!(
            b2.get("BBB").unwrap().total,
            FixedDecimal::parse("10.25").unwrap()
        );

        assert!(parse_balances_json(&serde_json::json!({"bad": 1})).is_err());
    }

    #[test]
    fn mutator_error_mapping_treats_non_connect_transient_as_ambiguous() {
        let err_408 = revx_client::Error::Api {
            status: 408,
            body: "timeout".to_string(),
        };
        assert_eq!(
            revx_error_to_mutator_class(&err_408),
            MutatorErrorClass::TransientOther
        );
        let err_302 = revx_client::Error::Api {
            status: 302,
            body: "redirect".to_string(),
        };
        assert_eq!(
            revx_error_to_mutator_class(&err_302),
            MutatorErrorClass::Fatal {
                sub_account_wide: true
            }
        );
        let err_405 = revx_client::Error::Api {
            status: 405,
            body: "method".to_string(),
        };
        assert_eq!(
            revx_error_to_mutator_class(&err_405),
            MutatorErrorClass::Fatal {
                sub_account_wide: false
            }
        );
        let err_422_funds = revx_client::Error::Api {
            status: 422,
            body: "Insufficient balance".to_string(),
        };
        assert_eq!(
            revx_error_to_mutator_class(&err_422_funds),
            MutatorErrorClass::OrderRejected {
                http_status: 422,
                is_insufficient_funds: true
            }
        );
    }
}
