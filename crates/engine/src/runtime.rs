//! Orchestration runtime des 3 modes mutuellement exclusifs (`--replay`, `--dry-run`, `--live-micro`),
//! topologie Tokio (`ticker/watch`, `RoleAllocator` hors chemin chaud, boucle décision/bouclier,
//! réconciliation périodique `drift_base`/`drift_quote`, escalade multi-paires `NtpJump`),
//! et arrêt propre vérifié (`REQ-EXE-010`, `REQ-TEL-007`).

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use domain::{
    BookLevelRecord, FixedDecimal, ObservationRecord, PairRules, PairStatus, RecordEnvelope,
    RoundingMode, SCHEMA_VERSION, TradeSide, TradingPair,
};
use engine_core::exec_record::EngineShutdownReason;
use engine_core::risk::DustClassification;
use engine_core::{
    AlphaEvalOutcome, AmbiguousOrigin, AsymmetricShield, BookGuard, ClockAlignment,
    DriftCheckDecision, DriftMonitor, DriftToleranceVerdict, EngineConfig, EngineMode,
    ExecErrorCountSummary, ExecOrderSide, ExecutionRecord, ExposureCheckOutcome, FixedRing,
    InventoryAgeTracker, LEAD_FLAG_HAS_VENUE_TS, LEAD_FLAG_NTP_JUMP_BEFORE, LEAD_FLAG_VALID,
    LEAD_FLAG_VENUE_FROZEN, LatchScope, LatencySummaryUs, LeadSample, LeaderSignalInput,
    LiveClockEstimator, ObservedOrderState, OrderSlot, OrderState, OrderVersion, PairExposureInput,
    PairKey, PairMarkoutTracker, PairRoleState, PostFillFeedbackState, PostFillSideEffect,
    PostSnapshotFill, PrivateTradesEscalation, PrivateTradesTracker, QuarantineDeletePolicy,
    QuarantineReason, QuarantineRecoveryOutcome, ReconcileDecision, RequoteMode, ReservationSlot,
    ReservationVersion, RiskEventKind, RiskSeverity, RoleAllocator, RoleEvalInput,
    RoleSnapshotSource, RttBreaker, SigmaEwmaEstimator, SignedDecimal, VarianceRatioResult,
    WapTracker, WeightMatrix, check_drift_base_tolerance, check_drift_quote_tolerance,
    check_exposure_caps, check_spread_guard, check_v1_partial_fill_breaks_v2,
    classify_dust_below_min_order, compute_composite_alpha, compute_local_reservations,
    compute_reservation_and_offsets_bps, compute_role_markout_summary, compute_variance_ratio_60s,
    is_kill_switch_triggered, is_reduce_only_active, lookup_past_return_bps, price_and_size_order,
    should_suppress_requote, validate_order_book,
};
use revx_client::{OrderBook, OrderReceipt, Side, TradeQuery};
use support::time::{ClockOrigin, current_epoch_ms};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinSet;
use tokio::time::MissedTickBehavior;

use crate::actor::{
    ActorCancelOutcome, ActorFaultNotice, ActorOrderOutcome, CancelCommand, CandidateTarget,
    OrderCommand, ParsedBookLevels, PrivateTradesPollFailure, ReplacedV1Tracker, RuntimeReadError,
    SubAccountActor, SubAccountActorHandle, SubAccountRuntime, attribute_private_trade_trimmed,
    is_shared_client_fatal, parse_order_book_levels, run_private_trades_tracker_poll,
};
use crate::bootstrap::BootstrapOutcome;
use crate::env_loader::SubAccountId;
use crate::raw_private_trades::{DEFAULT_RETRY_AFTER_MS, PrivateTradesErrorClass};
use crate::sink::{
    DryRunOrderSink, OrderSink, ReplayOrderSink, VerifiedPlaceOrder, VerifiedReplaceOrder,
};
use crate::startup::{StartupContext, StartupOptions, now_epoch_ms, run_startup};
use crate::wal::{WalEvent, WalOutcome};

/// Erreur d'exécution du runtime moteur.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RuntimeError {
    Startup(String),
    ReplayIo(String),
    ReplayCorrupt { file_name: String, line_no: u64 },
    RingAllocationFailed,
    WorkerSpawnFailed(String),
    Wal(String),
}

impl fmt::Display for RuntimeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Startup(msg) => f.write_str(msg),
            Self::ReplayIo(kind) => write!(f, "replay I/O error: {kind}"),
            Self::ReplayCorrupt { file_name, line_no } => {
                write!(f, "corrupt Phase 1 NDJSON line in {file_name}:{line_no}")
            }
            Self::RingAllocationFailed => f.write_str("failed to allocate fixed ring buffer"),
            Self::WorkerSpawnFailed(msg) => write!(f, "failed to spawn worker thread: {msg}"),
            Self::Wal(msg) => write!(f, "WAL error: {msg}"),
        }
    }
}

impl std::error::Error for RuntimeError {}

/// Synthèse finale retournée par le moteur et formatée sur `stdout` (`REQ-TEL-007`).
#[derive(Debug, Clone)]
pub struct EngineRunSummary {
    pub session_id: String,
    pub mode: EngineMode,
    pub shutdown_reason: EngineShutdownReason,
    pub total_records: u64,
    pub dropped_records: u64,
    pub fatal_feeds_count: u32,
    pub kill_switch_triggered: bool,
    pub writer_io_error: bool,
    pub residual_open_orders_count: u64,
    pub role_counts: BTreeMap<PairRoleState, u64>,
    pub shield_tier1_count: u64,
    pub shield_tier2_cancels: u64,
    pub reject_counts_by_status: BTreeMap<String, u64>,
    pub rate_limit_429_count: u64,
    pub total_retry_after_ms: u64,
    pub reconciled_ambiguous_count: u64,
    pub reconciled_transient_count: u64,
    pub pagination_truncated_count: u64,
    pub residual_dust_count: u64,
    pub decision_to_send_latency_us: LatencySummaryUs,
    pub error_counts: ExecErrorCountSummary,
    pub cleared_latches: usize,
    pub startup_orphan_latches: usize,
}

impl EngineRunSummary {
    /// Code de sortie conforme à `REQ-EXE-010`.
    pub fn exit_code(&self) -> u8 {
        if self.fatal_feeds_count > 0
            || self.writer_io_error
            || self.kill_switch_triggered
            || self.residual_open_orders_count > 0
        {
            1
        } else {
            0
        }
    }

    /// Synthèse texte structurée pour `stdout` (`REQ-TEL-007`, zéro secret).
    pub fn format_stdout(&self) -> String {
        let mut lines = Vec::with_capacity(14);
        lines.push(format!(
            "engine_summary session_id={} mode={:?} reason={:?} exit_code={}",
            self.session_id,
            self.mode,
            self.shutdown_reason,
            self.exit_code()
        ));
        lines.push(format!(
            "records total={} dropped={} writer_io_error={}",
            self.total_records, self.dropped_records, self.writer_io_error
        ));
        lines.push(format!(
            "roles sensor_only={} quoting={} draining={} quarantined={}",
            self.role_counts
                .get(&PairRoleState::SensorOnly)
                .copied()
                .unwrap_or(0),
            self.role_counts
                .get(&PairRoleState::Quoting)
                .copied()
                .unwrap_or(0),
            self.role_counts
                .get(&PairRoleState::Draining)
                .copied()
                .unwrap_or(0),
            self.role_counts
                .get(&PairRoleState::Quarantined)
                .copied()
                .unwrap_or(0),
        ));
        lines.push(format!(
            "risk fatal_feeds={} kill_switch={} residual_open_orders={} residual_dust={} cleared_latches={} orphan_latches={}",
            self.fatal_feeds_count,
            self.kill_switch_triggered,
            self.residual_open_orders_count,
            self.residual_dust_count,
            self.cleared_latches,
            self.startup_orphan_latches
        ));
        lines.push(format!(
            "shield tier1={} tier2_cancels={} rate_limit_429={} total_retry_after_ms={}",
            self.shield_tier1_count,
            self.shield_tier2_cancels,
            self.rate_limit_429_count,
            self.total_retry_after_ms
        ));
        lines.push(format!(
            "reconcile ambiguous={} transient={} pagination_truncated={} rejects={:?}",
            self.reconciled_ambiguous_count,
            self.reconciled_transient_count,
            self.pagination_truncated_count,
            self.reject_counts_by_status
        ));
        lines.push(format!(
            "latency_us samples={} p50={} p95={} p99={} max={}",
            self.decision_to_send_latency_us.samples,
            self.decision_to_send_latency_us.p50,
            self.decision_to_send_latency_us.p95,
            self.decision_to_send_latency_us.p99,
            self.decision_to_send_latency_us.max
        ));
        lines.push(format!(
            "errors fatal={} rate_limited={} transient={} ambiguous={} rejected={} invalid_request={} truncated={}",
            self.error_counts.fatal,
            self.error_counts.rate_limited,
            self.error_counts.transient,
            self.error_counts.ambiguous_execution,
            self.error_counts.order_rejected,
            self.error_counts.invalid_request,
            self.error_counts.pagination_truncated
        ));
        lines.join("\n")
    }
}

/// Calcule les quantiles `p50/p95/p99/max` en microsecondes.
pub fn summarize_latencies_us(samples: &[u64]) -> LatencySummaryUs {
    if samples.is_empty() {
        return LatencySummaryUs::default();
    }
    let mut sorted = samples.to_vec();
    sorted.sort_unstable();
    let n = sorted.len();
    let pick = |num: usize, den: usize| -> u64 {
        let idx = ((n.saturating_sub(1)).saturating_mul(num) / den).min(n.saturating_sub(1));
        sorted.get(idx).copied().unwrap_or(0)
    };
    LatencySummaryUs {
        p50: pick(50, 100),
        p95: pick(95, 100),
        p99: pick(99, 100),
        max: sorted.last().copied().unwrap_or(0),
        samples: n as u64,
    }
}

/// Snapshot lock-free publié par la tâche `RoleAllocator` vers la boucle décision chaude (`REQ-ROL-009`).
#[derive(Debug, Clone)]
pub struct SharedRoleSnapshot {
    pub version: u64,
    pub states: BTreeMap<PairKey, PairRoleState>,
    pub sticky_flags: BTreeMap<PairKey, bool>,
    pub weights: WeightMatrix,
}

/// Mise à jour de carnet transmise sans blocage par les workers indépendants `order_book`.
#[derive(Debug, Clone)]
struct LiveBookUpdate {
    t_recv_mono_us: u64,
    t_send_epoch_ms: u64,
    t_recv_epoch_ms: u64,
    venue_ts_ms: Option<u64>,
    book: OrderBook,
}

/// Trade public compact transmis par les workers `trades`.
#[derive(Debug, Clone)]
struct LivePublicTrade {
    aggressor_side: Option<ExecOrderSide>,
    price: FixedDecimal,
    quantity: FixedDecimal,
    timestamp_ms: u64,
}

/// Déduplicateur compact pour les trades publics (`trades()`).
struct PublicTradeDedup {
    max_entries: usize,
    seen_ids: BTreeSet<(u64, String)>,
    order: std::collections::VecDeque<(u64, String)>,
    watermark_ms: u64,
}

impl PublicTradeDedup {
    fn new(max_entries: usize, initial_wm_ms: u64) -> Self {
        Self {
            max_entries: max_entries.max(1),
            seen_ids: BTreeSet::new(),
            order: std::collections::VecDeque::with_capacity(max_entries.min(4_096)),
            watermark_ms: initial_wm_ms,
        }
    }

    fn accept(&mut self, ts_ms: u64, trade_id: Option<&str>, window_ms: u64) -> bool {
        if ts_ms > self.watermark_ms {
            self.watermark_ms = ts_ms;
        }
        let key = match trade_id.map(str::trim).filter(|s| !s.is_empty()) {
            Some(tid) => (ts_ms, tid.to_string()),
            None => return true,
        };
        if !self.seen_ids.insert(key.clone()) {
            return false;
        }
        self.order.push_back(key);
        let cutoff = self.watermark_ms.saturating_sub(window_ms);
        while let Some(front) = self.order.front() {
            if front.0 < cutoff || self.order.len() > self.max_entries {
                if let Some(old) = self.order.pop_front() {
                    self.seen_ids.remove(&old);
                }
            } else {
                break;
            }
        }
        true
    }
}

/// Capacité du canal scalaire FIFO vers le worker `RoleAllocator` (I2 : 0 clone multi-Mo).
const ROLE_WORKER_CHANNEL_CAPACITY: usize = 8_192;
/// Capacité par défaut de la fenêtre `1 Hz` locale dédiée à `VR(60s)` (`<= 14.4 KiB`/paire).
const VR_1S_RING_MAX_CAP: usize = 600;
/// Plafond absolu du ring `1 Hz` `VR(60s)` (`<= 21_601` éch. = `6 h` à `1 Hz`).
const VR_1S_RING_HARD_CAP: usize = 21_601;

/// Dimensionne `vr_ring_1s` pour couvrir `min_vr_obs + 65` (jusqu'à `10_000` selon `SPEC_PHASE2.md` §8.1),
/// borné à `W_lead + 1` (`<= 21_601`) et `max_lead_samples_per_pair`.
fn compute_vr_1s_ring_cap(cfg: &EngineConfig) -> usize {
    let desired = VR_1S_RING_MAX_CAP.max(cfg.min_vr_obs.saturating_add(65));
    let w_lead_1s_cap = usize::try_from(cfg.w_lead_secs.saturating_add(1))
        .unwrap_or(VR_1S_RING_HARD_CAP)
        .min(VR_1S_RING_HARD_CAP);
    desired
        .min(w_lead_1s_cap)
        .min(cfg.max_lead_samples_per_pair.max(1))
        .max(1)
}

/// Alimente le ring `1 Hz` local `VR(60s)` (plus sauts NTP / transitions invalides) et rafraîchit le cache.
#[allow(clippy::too_many_arguments)]
fn update_vr_1s_cache(
    vr_ring_1s: &mut FixedRing<LeadSample>,
    last_vr_push_mono_us: &mut Option<u64>,
    last_vr_was_valid: &mut bool,
    cached_vr_res: &mut VarianceRatioResult,
    sample: LeadSample,
    is_valid: bool,
    jumped: bool,
    min_vr_obs: usize,
) {
    let should_push_vr = jumped
        || (!is_valid && *last_vr_was_valid)
        || (is_valid
            && last_vr_push_mono_us
                .is_none_or(|prev| sample.t_mono_us.saturating_sub(prev) >= 1_000_000));
    if should_push_vr {
        vr_ring_1s.push(sample);
        if is_valid {
            *last_vr_push_mono_us = Some(sample.t_mono_us);
        }
        *cached_vr_res = compute_variance_ratio_60s(vr_ring_1s, min_vr_obs);
    }
    *last_vr_was_valid = is_valid;
}
/// Backoff initial/plafond pour la réconciliation réactive des slots `Ambiguous` (I1).
const AMB_BACKOFF_INITIAL_MS: u64 = 250;
const AMB_BACKOFF_MAX_MS: u64 = 2_000;

/// État d'exécution d'une paire dans la boucle chaude (I2 : **sans** les grands rings
/// `W_lead` / `W_markout`, déplacés vers le worker dédié `RoleAllocator`).
struct PairRuntimeState {
    key: PairKey,
    label: String,
    symbol: TradingPair,
    sub_account_id: SubAccountId,
    sensor_only: bool,
    rules: PairRules,
    /// Fenêtre courte bornée (`~10 s`) pour `H_sig_ms` (`<= 5 s`) et `local_jump_bps` (`1s/5s`).
    short_lead_ring: FixedRing<LeadSample>,
    /// Fenêtre `1 Hz` bornée (`<= 600` éch. = `10 min`) pour `VR(60s)` sans cloner `W_lead`.
    vr_ring_1s: FixedRing<LeadSample>,
    last_vr_push_mono_us: Option<u64>,
    last_vr_was_valid: bool,
    cached_vr_res: VarianceRatioResult,
    clock_est: LiveClockEstimator,
    sigma_est: SigmaEwmaEstimator,
    /// Tracker léger (`public_ring_cap=1, own_ring_cap=1`) exclusivement pour la maturation
    /// rapide des fills propres (`post_fill` + `OwnMarkoutEvent`).
    own_markout_fast: PairMarkoutTracker,
    book_guard: BookGuard,
    shield: AsymmetricShield,
    post_fill: PostFillFeedbackState,
    inv_age: InventoryAgeTracker,
    wap: WapTracker,
    drift_base: DriftMonitor,
    last_drift_base_ok: bool,
    private_trades_tracker: PrivateTradesTracker,
    priv_trades_failing_since_mono_us: Option<u64>,
    bid_slot: OrderSlot,
    ask_slot: OrderSlot,
    replaced_v1: ReplacedV1Tracker,
    amb_backoff_ms: [u64; 2],
    next_amb_reconcile_mono_us: [Option<u64>; 2],
    amb_from_transient: [bool; 2],
    pending_replace_v1_closed_mono_us: [Option<(String, u64)>; 2],
    v1_sync_freeze_until_settled: Option<V1SyncFreeze>,
    last_bbo: Option<(FixedDecimal, FixedDecimal)>,
    last_valid_mid: Option<FixedDecimal>,
    last_valid_mid_mono_us: u64,
    last_book_recv_mono_us: u64,
    last_pair_requote_mono_us: u64,
    last_shield_tier: (u8, u8),
    paused_insufficient_funds: (bool, bool),
    last_residual_dust_qty: Option<FixedDecimal>,
}

struct V1SyncFreeze {
    v1_venue_order_id: String,
    side: ExecOrderSide,
    v1_closed_mono_us: u64,
}

/// Point d'entrée unique : exécute startup `1..7` puis le mode sélectionné (`Replay`/`DryRun`/`LiveMicro`).
pub async fn run_engine(
    args: crate::cli::EngineCliArgs,
    mut options: StartupOptions,
    external_shutdown: Option<watch::Receiver<Option<EngineShutdownReason>>>,
) -> Result<EngineRunSummary, RuntimeError> {
    if args.mode == EngineMode::Replay
        && options.epoch_clock_ms.is_none()
        && let Some(replay_dir) = args.bootstrap_dir.as_deref()
        && let Ok(Some(initial_epoch_ms)) = peek_first_replay_epoch_ms(replay_dir)
    {
        options.epoch_clock_ms = Some(Arc::new(move || initial_epoch_ms));
    }
    let ctx = run_startup(args, options)
        .await
        .map_err(|e| RuntimeError::Startup(e.to_string()))?;

    match ctx.args.mode {
        EngineMode::Replay => run_replay_mode(ctx).await,
        EngineMode::DryRun => {
            // DryRunOrderSink (ZST sans Client) : 0 appel mutateur garanti à la compilation.
            let mut sinks: BTreeMap<SubAccountId, Arc<DryRunOrderSink>> = BTreeMap::new();
            for sa_id in ctx.sub_accounts.keys() {
                sinks.insert(sa_id.clone(), Arc::new(DryRunOrderSink));
            }
            run_live_or_dry_run_mode(ctx, sinks, false, external_shutdown).await
        }
        EngineMode::LiveMicro => {
            // LiveOrderSink instancié EXCLUSIVEMENT en EngineMode::LiveMicro.
            let sinks = ctx.live_sinks.clone();
            run_live_or_dry_run_mode(ctx, sinks, true, external_shutdown).await
        }
    }
}

/// Crée des `PairRules` neutres de repli uniquement pour `--replay` lorsqu'aucun override n'est fourni.
fn replay_fallback_rules(symbol: &TradingPair, cfg: &EngineConfig) -> Option<PairRules> {
    let step = cfg
        .price_step_overrides
        .get(symbol)
        .copied()
        .or_else(|| FixedDecimal::parse("0.0001").ok())?;
    PairRules::new(
        symbol.clone(),
        step,
        step,
        step,
        FixedDecimal::ZERO,
        FixedDecimal::ZERO,
        PairStatus::Active,
    )
    .ok()
}

fn peek_first_replay_epoch_ms(replay_dir: &Path) -> Result<Option<u64>, RuntimeError> {
    let mut files = Vec::new();
    collect_phase1_files_sorted(replay_dir, &mut files)?;
    files.sort();
    let mut line_buf = String::with_capacity(4096);
    for path in &files {
        let file = File::open(path).map_err(|e| RuntimeError::ReplayIo(e.kind().to_string()))?;
        let mut reader = BufReader::new(file);
        line_buf.clear();
        let n = reader
            .read_line(&mut line_buf)
            .map_err(|e| RuntimeError::ReplayIo(e.kind().to_string()))?;
        if n == 0 {
            continue;
        }
        if !line_buf.ends_with('\n') {
            return Ok(None);
        }
        let trimmed = line_buf.trim_end_matches(['\n', '\r']);
        let Ok(env) = serde_json::from_str::<RecordEnvelope>(trimmed) else {
            return Ok(None);
        };
        if env.schema_version == SCHEMA_VERSION && env.is_valid() && env.epoch_ms > 0 {
            return Ok(Some(env.epoch_ms));
        }
        return Ok(None);
    }
    Ok(None)
}

fn collect_phase1_files_sorted(dir: &Path, out: &mut Vec<PathBuf>) -> Result<(), RuntimeError> {
    let entries =
        std::fs::read_dir(dir).map_err(|e| RuntimeError::ReplayIo(e.kind().to_string()))?;
    for entry_res in entries {
        let entry = entry_res.map_err(|e| RuntimeError::ReplayIo(e.kind().to_string()))?;
        let path = entry.path();
        let ft = entry
            .file_type()
            .map_err(|e| RuntimeError::ReplayIo(e.kind().to_string()))?;
        if ft.is_dir() {
            collect_phase1_files_sorted(&path, out)?;
        } else if ft.is_file()
            && let Some(name) = path.file_name().and_then(|n| n.to_str())
            && name.ends_with(".ndjson")
            && !name.starts_with("exec-")
        {
            out.push(path);
        }
    }
    Ok(())
}

fn compute_bbo_decimals(
    bids: &[BookLevelRecord],
    asks: &[BookLevelRecord],
) -> Option<ParsedBookLevels> {
    let mut b = Vec::with_capacity(bids.len());
    for lvl in bids {
        let p = FixedDecimal::parse(lvl.price.trim()).ok()?;
        let q = FixedDecimal::parse(lvl.quantity.trim()).ok()?;
        b.push((p, q));
    }
    let mut a = Vec::with_capacity(asks.len());
    for lvl in asks {
        let p = FixedDecimal::parse(lvl.price.trim()).ok()?;
        let q = FixedDecimal::parse(lvl.quantity.trim()).ok()?;
        a.push((p, q));
    }
    Some((b, a))
}

fn strip_replay_snapshot_sub_accounts(mut snap: ExecutionRecord) -> ExecutionRecord {
    if let ExecutionRecord::RoleAssignmentSnapshot { ref mut pairs, .. } = snap {
        for p in pairs {
            p.sub_account_id = None;
        }
    }
    snap
}

/// Exécution `--replay` causale déterministe sur session NDJSON Phase 1 (zéro réseau, zéro fill/PnL simulé).
async fn run_replay_mode(ctx: StartupContext) -> Result<EngineRunSummary, RuntimeError> {
    let _lock = ctx.lock_guard;
    let cfg = ctx.args.engine;
    let replay_sink = ReplayOrderSink;
    let _ = &replay_sink; // Garantit structurellement `ReplayOrderSink` sans `Client`.

    let Some(replay_dir) = ctx.args.bootstrap_dir.as_deref() else {
        return Err(RuntimeError::Startup(
            "--bootstrap-dir <PATH> is required in --replay mode".to_string(),
        ));
    };

    let mut files = Vec::new();
    collect_phase1_files_sorted(replay_dir, &mut files)?;
    files.sort();

    let mut pair_list: Vec<TradingPair> = Vec::new();
    for f in &ctx.feeds {
        if !pair_list.contains(&f.symbol) {
            pair_list.push(f.symbol.clone());
        }
    }
    pair_list.sort();

    let mut weights = WeightMatrix::new(pair_list.clone());
    let mut role_allocator = ctx.role_allocator;

    struct ReplayPairState {
        label: String,
        sensor_only: bool,
        rules: PairRules,
        lead_ring: FixedRing<LeadSample>,
        vr_ring_1s: FixedRing<LeadSample>,
        last_vr_push_mono_us: Option<u64>,
        last_vr_was_valid: bool,
        cached_vr_res: VarianceRatioResult,
        clock_est: LiveClockEstimator,
        rtt_est: RttBreaker,
        rtt_samples_seen: u64,
        sigma_est: SigmaEwmaEstimator,
        markout_tracker: PairMarkoutTracker,
        book_guard: BookGuard,
        shield: AsymmetricShield,
        post_fill: PostFillFeedbackState,
        last_bbo: Option<(FixedDecimal, FixedDecimal)>,
        last_valid_mid: Option<FixedDecimal>,
        last_valid_mid_mono_us: u64,
        last_shield_tier: (u8, u8),
    }

    let vr_1s_cap = compute_vr_1s_ring_cap(&cfg);
    let mut states: BTreeMap<TradingPair, ReplayPairState> = BTreeMap::new();
    for f in &ctx.feeds {
        if states.contains_key(&f.symbol) {
            continue;
        }
        let rules =
            replay_fallback_rules(&f.symbol, &cfg).ok_or(RuntimeError::RingAllocationFailed)?;
        let lead_ring = FixedRing::new(cfg.max_lead_samples_per_pair.max(1))
            .map_err(|_| RuntimeError::RingAllocationFailed)?;
        let vr_ring_1s =
            FixedRing::new(vr_1s_cap).map_err(|_| RuntimeError::RingAllocationFailed)?;
        let markout_tracker = PairMarkoutTracker::new(
            f.symbol.clone(),
            cfg.tau_role_s,
            cfg.max_markout_samples_per_pair.max(1),
            cfg.max_markout_samples_per_pair.clamp(1, 4_096),
            4_096,
            2_048,
        )
        .map_err(|_| RuntimeError::RingAllocationFailed)?;
        states.insert(
            f.symbol.clone(),
            ReplayPairState {
                label: f.label.clone(),
                sensor_only: f.sensor_only,
                rules,
                lead_ring,
                vr_ring_1s,
                last_vr_push_mono_us: None,
                last_vr_was_valid: false,
                cached_vr_res: VarianceRatioResult {
                    vr: 1.0,
                    obs_count: 0,
                    used_fallback: true,
                },
                clock_est: LiveClockEstimator::new(cfg.ntp_jump_ms, cfg.client_request_timeout_ms),
                rtt_est: RttBreaker::new(cfg.rtt_window_samples),
                rtt_samples_seen: 0,
                sigma_est: SigmaEwmaEstimator::new(
                    cfg.sigma_ewma_halflife_s,
                    cfg.min_sigma_obs,
                    cfg.sigma_floor_bps,
                    cfg.sigma_max_bps,
                ),
                markout_tracker,
                book_guard: BookGuard::default(),
                shield: AsymmetricShield::default(),
                post_fill: PostFillFeedbackState::default(),
                last_bbo: None,
                last_valid_mid: None,
                last_valid_mid_mono_us: 0,
                last_shield_tier: (0, 0),
            },
        );
    }

    let eval_interval_us = cfg.role_eval_interval_secs.saturating_mul(1_000_000);
    let mut last_eval_mono_us: Option<u64> = None;
    let mut shield_tier1_count: u64 = 0;
    let mut shield_tier2_cancels: u64 = 0;
    let mut line_buf = String::with_capacity(4096);
    let mut last_replayed_epoch_ms: u64 = ctx.started_epoch_ms;
    let mut last_sample_mono_us: u64 = 0;

    // Émettre snapshot initial version 1 (ColdBootstrap).
    let init_snap = strip_replay_snapshot_sub_accounts(role_allocator.build_snapshot(
        RoleSnapshotSource::ColdBootstrap,
        0,
        0,
        weights.to_btree_map(),
    ));
    ctx.wal
        .send_control(WalEvent {
            mono_us: 0,
            epoch_ms: ctx.started_epoch_ms,
            sub_account_id: None,
            feed_label: None,
            record: init_snap,
        })
        .await
        .map_err(|e| RuntimeError::Wal(e.to_string()))?;

    for path in &files {
        let file_name = path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("unknown.ndjson")
            .to_string();
        let file = File::open(path).map_err(|e| RuntimeError::ReplayIo(e.kind().to_string()))?;
        let mut reader = BufReader::new(file);
        let mut line_no = 0u64;

        loop {
            line_buf.clear();
            let n = reader
                .read_line(&mut line_buf)
                .map_err(|e| RuntimeError::ReplayIo(e.kind().to_string()))?;
            if n == 0 {
                break;
            }
            line_no = line_no.saturating_add(1);
            if !line_buf.ends_with('\n') {
                return Err(RuntimeError::ReplayCorrupt { file_name, line_no });
            }
            let trimmed = line_buf.trim_end_matches(['\n', '\r']);
            let Ok(env) = serde_json::from_str::<RecordEnvelope>(trimmed) else {
                return Err(RuntimeError::ReplayCorrupt { file_name, line_no });
            };
            if env.schema_version != SCHEMA_VERSION || !env.is_valid() {
                return Err(RuntimeError::ReplayCorrupt { file_name, line_no });
            }
            last_replayed_epoch_ms = last_replayed_epoch_ms.max(env.epoch_ms);

            match env.record {
                ObservationRecord::PairRulesSnapshot {
                    symbol, mut rules, ..
                } => {
                    if let Some(st) = states.get_mut(&symbol) {
                        if let Some(&override_step) = cfg.price_step_overrides.get(&symbol) {
                            rules.price_step = override_step;
                            rules.price_step_fallback = false;
                        }
                        if rules.validate().is_ok() {
                            st.rules = rules;
                        }
                    }
                }
                ObservationRecord::OrderBookSample {
                    symbol,
                    t_send_mono_us,
                    t_send_epoch_ms,
                    t_recv_epoch_ms,
                    t_recv_mono_us,
                    venue_ts_ms,
                    bids,
                    asks,
                    ..
                } => {
                    if !states.contains_key(&symbol) {
                        continue;
                    }
                    last_replayed_epoch_ms = last_replayed_epoch_ms.max(t_recv_epoch_ms);
                    last_sample_mono_us = t_recv_mono_us;

                    let raw_levels = compute_bbo_decimals(&bids, &asks);

                    let (ntp_jumped, prev_bbo_changed, valid_bbo, rtt_p95_cur) =
                        match (states.get_mut(&symbol), raw_levels) {
                            (Some(st), Some((b, a))) => {
                                let sample_rtt_ms =
                                    t_recv_mono_us.saturating_sub(t_send_mono_us) / 1_000;
                                let _ = st.rtt_est.record_rtt_ms(sample_rtt_ms, &cfg);
                                st.rtt_samples_seen = st.rtt_samples_seen.saturating_add(1);
                                let rtt_p95 = if st.rtt_samples_seen > 0 {
                                    st.rtt_est.window_p95_ms() as f64
                                } else {
                                    25.0
                                };
                                let prelim_ok =
                                    validate_order_book(&b, &a, 0, cfg.max_book_age_ms).ok();
                                let distinct = prelim_ok
                                    .is_some_and(|v| st.last_bbo != Some((v.best_bid, v.best_ask)));
                                let obs = st.clock_est.observe_book_sample(
                                    t_send_epoch_ms,
                                    t_recv_epoch_ms,
                                    t_recv_mono_us,
                                    venue_ts_ms,
                                    distinct,
                                );
                                let snap = st.clock_est.snapshot(rtt_p95);
                                let transit_age_ms =
                                    t_recv_epoch_ms.saturating_sub(t_send_epoch_ms);
                                let venue_age_ms = if snap.is_calibrated() && !obs.venue_ts_frozen {
                                    venue_ts_ms
                                        .map(|vt| {
                                            snap.t_venue_ms(t_recv_epoch_ms).saturating_sub(vt)
                                        })
                                        .unwrap_or(0)
                                } else {
                                    0
                                };
                                let age_ms = transit_age_ms.max(venue_age_ms);
                                let res = validate_order_book(&b, &a, age_ms, cfg.max_book_age_ms);
                                let valid = res.ok();
                                let _ = st.book_guard.observe(&res, cfg.k_book_ok);
                                let mut flags = 0u8;
                                if venue_ts_ms.is_some() {
                                    flags |= LEAD_FLAG_HAS_VENUE_TS;
                                }
                                if obs.venue_ts_frozen {
                                    flags |= LEAD_FLAG_VENUE_FROZEN;
                                }
                                if obs.ntp_jump.is_some() {
                                    flags |= LEAD_FLAG_NTP_JUMP_BEFORE;
                                }
                                let mut mid_f = 0.0_f64;
                                let mut spread_f32 = 0.0_f32;
                                if let Some(bbo) = valid {
                                    st.last_bbo = Some((bbo.best_bid, bbo.best_ask));
                                    let bf = bbo.best_bid.to_f64_approx();
                                    let af = bbo.best_ask.to_f64_approx();
                                    let m = 0.5 * (bf + af);
                                    let sp = ((af - bf) / m) * 10_000.0;
                                    if m.is_finite()
                                        && m > 0.0
                                        && sp.is_finite()
                                        && (sp as f32).is_finite()
                                    {
                                        mid_f = m;
                                        spread_f32 = sp as f32;
                                        flags |= LEAD_FLAG_VALID;
                                        if let Ok(mid_dec) =
                                            bbo.best_bid.checked_add(bbo.best_ask).and_then(|s| {
                                                FixedDecimal::from_parts(2, 0).and_then(|two| {
                                                    s.checked_div(
                                                        two,
                                                        st.rules
                                                            .price_step
                                                            .scale()
                                                            .saturating_add(1)
                                                            .min(domain::MAX_DECIMAL_SCALE),
                                                        RoundingMode::Floor,
                                                    )
                                                })
                                            })
                                        {
                                            st.last_valid_mid = Some(mid_dec);
                                            st.last_valid_mid_mono_us = t_recv_mono_us;
                                            st.markout_tracker.record_valid_book(
                                                mid_dec,
                                                t_recv_epoch_ms,
                                                t_recv_mono_us,
                                                venue_ts_ms,
                                                &snap,
                                            );
                                            let aligned = snap
                                                .align_epoch_ms_f64(t_recv_epoch_ms)
                                                .map(|v| v.max(0.0) as u64)
                                                .unwrap_or(t_recv_epoch_ms);
                                            let _ = st.markout_tracker.mature(
                                                aligned,
                                                &st.clock_est,
                                                &snap,
                                            );
                                        }
                                    }
                                }
                                let lead_sample = LeadSample {
                                    t_mono_us: t_recv_mono_us,
                                    mid: mid_f,
                                    spread_bps_f32: spread_f32,
                                    flags,
                                    _pad: [0; 3],
                                };
                                let is_valid = (flags & LEAD_FLAG_VALID) != 0;
                                let jumped = obs.ntp_jump.is_some();
                                st.lead_ring.push(lead_sample);
                                update_vr_1s_cache(
                                    &mut st.vr_ring_1s,
                                    &mut st.last_vr_push_mono_us,
                                    &mut st.last_vr_was_valid,
                                    &mut st.cached_vr_res,
                                    lead_sample,
                                    is_valid,
                                    jumped,
                                    cfg.min_vr_obs,
                                );
                                st.sigma_est
                                    .observe(t_recv_mono_us, mid_f, is_valid, jumped);
                                (jumped, distinct, valid, rtt_p95)
                            }
                            _ => (false, false, None, 25.0),
                        };
                    let _ = prev_bbo_changed;

                    // Escalade multi-paires NTP (vigilance Lot 4C).
                    if ntp_jumped {
                        for f in &ctx.feeds {
                            if !f.sensor_only {
                                let pk = PairKey::new("", f.symbol.clone());
                                let _ = role_allocator.escalate_quarantine(
                                    &pk,
                                    QuarantineReason::NtpJump,
                                    t_recv_mono_us,
                                );
                            }
                        }
                    }

                    // Évaluation périodique déterministe de RoleAllocator (sur timestamps d'échantillon).
                    let should_eval = last_eval_mono_us
                        .is_none_or(|prev| t_recv_mono_us.saturating_sub(prev) >= eval_interval_us);
                    if should_eval {
                        last_eval_mono_us = Some(t_recv_mono_us);
                        let mut rings_ref: BTreeMap<TradingPair, &FixedRing<LeadSample>> =
                            BTreeMap::new();
                        for (sym, st) in &states {
                            rings_ref.insert(sym.clone(), &st.lead_ring);
                        }
                        let _ = weights.update_from_rings(&rings_ref, &cfg);
                        for (sym, st) in &states {
                            let pk = PairKey::new("", sym.clone());
                            let summary = compute_role_markout_summary(
                                st.markout_tracker.public_ring(),
                                st.markout_tracker.own_ring(),
                                t_recv_epoch_ms,
                                &cfg,
                            );
                            let sym_rtt_p95 = if st.rtt_samples_seen > 0 {
                                st.rtt_est.window_p95_ms() as f64
                            } else {
                                rtt_p95_cur
                            };
                            let snap_clock = st.clock_est.snapshot(sym_rtt_p95);
                            let _ = role_allocator.evaluate_transition(
                                &pk,
                                RoleEvalInput {
                                    markout: summary,
                                    weights_stale: weights.is_weights_stale(sym),
                                    has_active_lead: weights.has_active_lead(sym, cfg.w_zero_eps),
                                    clock_alignment: snap_clock.alignment(),
                                    pair_active: true,
                                    now_epoch_ms: t_recv_epoch_ms,
                                    now_mono_us: t_recv_mono_us,
                                },
                                &cfg,
                            );
                        }
                        let snap =
                            strip_replay_snapshot_sub_accounts(role_allocator.build_snapshot(
                                RoleSnapshotSource::LiveUpdate,
                                t_recv_epoch_ms,
                                t_recv_mono_us,
                                weights.to_btree_map(),
                            ));
                        ctx.wal
                            .send_control(WalEvent {
                                mono_us: t_recv_mono_us,
                                epoch_ms: t_recv_epoch_ms,
                                sub_account_id: None,
                                feed_label: None,
                                record: snap,
                            })
                            .await
                            .map_err(|e| RuntimeError::Wal(e.to_string()))?;
                    }

                    // Évaluation décision / bouclier / shadow_sell (zéro fill/PnL simulé).
                    let pk = PairKey::new("", symbol.clone());
                    let role_state = role_allocator
                        .state(&pk)
                        .unwrap_or(PairRoleState::SensorOnly);
                    if let Some(bbo) = valid_bbo {
                        let leaders_input: Vec<LeaderSignalInput> = weights
                            .active_leaders(&symbol)
                            .into_iter()
                            .map(|(leader_sym, w)| {
                                if let Some(lst) = states.get(&leader_sym) {
                                    let age_us =
                                        t_recv_mono_us.saturating_sub(lst.last_valid_mid_mono_us);
                                    let stale = lst.last_valid_mid.is_none()
                                        || age_us > cfg.max_book_age_ms.saturating_mul(1_000);
                                    let lmid = lst
                                        .last_valid_mid
                                        .map(|d| d.to_f64_approx())
                                        .unwrap_or(0.0);
                                    let ret_opt = if stale {
                                        None
                                    } else {
                                        lookup_past_return_bps(
                                            &lst.lead_ring,
                                            lst.last_valid_mid_mono_us,
                                            lmid,
                                            cfg.h_sig_ms,
                                            cfg.max_book_age_ms,
                                        )
                                    };
                                    LeaderSignalInput {
                                        weight: w,
                                        is_stale_or_invalid: stale || ret_opt.is_none(),
                                        return_h_sig_bps: ret_opt.unwrap_or(0.0),
                                        sigma_1s_bps: lst.sigma_est.sigma_bps(),
                                        sigma_warmed_up: lst.sigma_est.is_warmed_up(),
                                    }
                                } else {
                                    LeaderSignalInput {
                                        weight: w,
                                        is_stale_or_invalid: true,
                                        return_h_sig_bps: 0.0,
                                        sigma_1s_bps: cfg.sigma_floor_bps,
                                        sigma_warmed_up: false,
                                    }
                                }
                            })
                            .collect();

                        if let Some(st) = states.get_mut(&symbol)
                            && let Some(spread_ok) =
                                check_spread_guard(bbo.best_bid, bbo.best_ask, &st.rules, &cfg)
                        {
                            let sigma_i = st.sigma_est.sigma_bps();
                            let has_lead = weights.has_active_lead(&symbol, cfg.w_zero_eps);
                            let alpha_out = compute_composite_alpha(
                                &leaders_input,
                                sigma_i,
                                st.sigma_est.is_warmed_up(),
                                has_lead,
                                role_state,
                                false,
                                &cfg,
                            );
                            let vr_res = st.cached_vr_res;
                            let (mut action, mut reason_codes) =
                                (String::from("hold"), Vec::<String>::new());
                            let (mut alpha_bps, mut r_bps, mut hs_bps, mut tau_eff_s) =
                                (0.0, 0.0, cfg.half_spread_base_bps, cfg.t_inv_base_s as f64);
                            let (mut bid_tier, mut ask_tier) = (0u8, 0u8);
                            let (mut shadow_sell, mut blocked_zero_inv) = (false, false);

                            match alpha_out {
                                AlphaEvalOutcome::NonFiniteCancelBoth => {
                                    action = "cancel_both".to_string();
                                    reason_codes.push("non_finite_alpha".to_string());
                                }
                                AlphaEvalOutcome::PausedCancelBoth { reason, .. } => {
                                    action = "pause_cancel_both".to_string();
                                    reason_codes.push(reason.to_string());
                                }
                                AlphaEvalOutcome::StaleCancelBoth { .. } => {
                                    action = "stale_cancel_both".to_string();
                                    reason_codes.push("leader_stale_cancel_both".to_string());
                                }
                                AlphaEvalOutcome::Ready {
                                    alpha_bps: a,
                                    degraded_widen_bps,
                                    ..
                                } => {
                                    alpha_bps = a;
                                    let sh = st.shield.update(alpha_bps, t_recv_mono_us, &cfg);
                                    bid_tier = sh.bid_tier;
                                    ask_tier = sh.ask_tier;
                                    if bid_tier == 1 && st.last_shield_tier.0 != 1 {
                                        shield_tier1_count = shield_tier1_count.saturating_add(1);
                                    }
                                    if ask_tier == 1 && st.last_shield_tier.1 != 1 {
                                        shield_tier1_count = shield_tier1_count.saturating_add(1);
                                    }
                                    if sh.cancel_bid && st.last_shield_tier.0 != 2 {
                                        shield_tier2_cancels =
                                            shield_tier2_cancels.saturating_add(1);
                                    }
                                    if sh.cancel_ask && st.last_shield_tier.1 != 2 {
                                        shield_tier2_cancels =
                                            shield_tier2_cancels.saturating_add(1);
                                    }
                                    st.last_shield_tier = (bid_tier, ask_tier);

                                    let mid_f = spread_ok.mid.to_f64_approx();
                                    let r1 = lookup_past_return_bps(
                                        &st.lead_ring,
                                        t_recv_mono_us,
                                        mid_f,
                                        1_000,
                                        5_000,
                                    );
                                    let r5 = lookup_past_return_bps(
                                        &st.lead_ring,
                                        t_recv_mono_us,
                                        mid_f,
                                        5_000,
                                        5_000,
                                    );
                                    let (jb, ja) =
                                        st.post_fill.on_local_jump(r1, r5, t_recv_mono_us, &cfg);
                                    if jb {
                                        reason_codes.push("local_jump_bid".to_string());
                                    }
                                    if ja {
                                        reason_codes.push("local_jump_ask".to_string());
                                    }

                                    if let Some(q_bps) = compute_reservation_and_offsets_bps(
                                        alpha_bps,
                                        sigma_i,
                                        vr_res.vr,
                                        SignedDecimal::ZERO,
                                        0.0,
                                        sh.bid_extra_bps + degraded_widen_bps,
                                        sh.ask_extra_bps + degraded_widen_bps,
                                        &cfg,
                                    ) {
                                        r_bps = q_bps.r_bps;
                                        hs_bps = q_bps.hs_bps;
                                        tau_eff_s = q_bps.tau_eff_s;
                                        if !st.sensor_only
                                            && !sh.cancel_ask
                                            && !ja
                                            && let Ok(priced_ask) = price_and_size_order(
                                                ExecOrderSide::Sell,
                                                spread_ok.mid,
                                                bbo.best_bid,
                                                bbo.best_ask,
                                                q_bps.target_ask_bps,
                                                cfg.max_order_notional_quote,
                                                None,
                                                &[],
                                                &st.rules,
                                            )
                                        {
                                            let exp = PairExposureInput {
                                                pair: symbol.clone(),
                                                inv_base_signed: SignedDecimal::ZERO,
                                                mid: Some(spread_ok.mid),
                                                last_valid_mid: st.last_valid_mid,
                                                resting_buy_base: FixedDecimal::ZERO,
                                                resting_sell_base: FixedDecimal::ZERO,
                                                max_resting_order_price: None,
                                            };
                                            if matches!(
                                                check_exposure_caps(
                                                    &exp,
                                                    &[],
                                                    ExecOrderSide::Sell,
                                                    priced_ask.price,
                                                    priced_ask.base_size,
                                                    None,
                                                    true,
                                                    &cfg,
                                                ),
                                                engine_core::ExposureCheckOutcome::ShadowSellBlockedZeroInventory
                                            ) {
                                                shadow_sell = true;
                                                blocked_zero_inv = true;
                                                reason_codes
                                                    .push("shadow_sell_zero_inventory".to_string());
                                            }
                                        }
                                        action = if sh.cancel_bid || sh.cancel_ask {
                                            "shield_tier2_cancel".to_string()
                                        } else if role_state == PairRoleState::Quoting {
                                            "quote".to_string()
                                        } else {
                                            "observe".to_string()
                                        };
                                    }
                                }
                            }

                            // B9 : backpressure asynchrone déterministe en --replay (`dropped_records == 0`).
                            ctx.wal
                                .send_replay_strategy_decision(WalEvent {
                                    mono_us: t_recv_mono_us,
                                    epoch_ms: t_recv_epoch_ms,
                                    sub_account_id: None,
                                    feed_label: Some(st.label.clone()),
                                    record: ExecutionRecord::StrategyDecision {
                                        symbol,
                                        role_state,
                                        t_book_recv_mono_us: t_recv_mono_us,
                                        mid: spread_ok.mid,
                                        spread_ticks: spread_ok.spread_ticks,
                                        spread_bps: spread_ok.spread_bps,
                                        alpha_bps,
                                        sigma_bps: sigma_i,
                                        vr_factor: vr_res.vr.clamp(1.0, cfg.vr_factor_max),
                                        tau_eff_s,
                                        r_bps,
                                        hs_bps,
                                        bid_shield_tier: bid_tier,
                                        ask_shield_tier: ask_tier,
                                        reduce_only: false,
                                        action,
                                        shadow_sell,
                                        blocked_by_zero_inventory: blocked_zero_inv,
                                        reason_codes,
                                    },
                                })
                                .await
                                .map_err(|e| RuntimeError::Wal(e.to_string()))?;
                        }
                    }
                }
                ObservationRecord::TradeSample {
                    symbol,
                    timestamp,
                    price,
                    quantity,
                    side,
                    ..
                } => {
                    if let Some(st) = states.get_mut(&symbol)
                        && let (Ok(p), Ok(q)) = (
                            FixedDecimal::parse(price.trim()),
                            FixedDecimal::parse(quantity.trim()),
                        )
                    {
                        let agg = match side {
                            Some(TradeSide::Buy) => Some(ExecOrderSide::Buy),
                            Some(TradeSide::Sell) => Some(ExecOrderSide::Sell),
                            Some(TradeSide::Unknown) | None => None,
                        };
                        if let Some(s) = agg {
                            let rtt_p95 = if st.rtt_samples_seen > 0 {
                                st.rtt_est.window_p95_ms() as f64
                            } else {
                                25.0
                            };
                            let snap = st.clock_est.snapshot(rtt_p95);
                            st.markout_tracker
                                .schedule_public_proxy_trade(s, p, q, timestamp, &snap);
                        }
                    }
                }
                _ => {}
            }
        }
    }

    let role_counts = count_roles(&role_allocator, &ctx.feeds, true);
    let end_event = WalEvent {
        mono_us: last_sample_mono_us,
        epoch_ms: last_replayed_epoch_ms,
        sub_account_id: None,
        feed_label: None,
        record: ExecutionRecord::EngineEnd {
            ended_epoch_ms: last_replayed_epoch_ms,
            shutdown_reason: EngineShutdownReason::ReplayCompleted,
            total_records: 0,
            dropped_records: ctx.wal.dropped_records(),
            fatal_feeds_count: 0,
            kill_switch_triggered: false,
            writer_io_error: false,
            residual_open_orders_count: 0,
            role_counts: role_counts.clone(),
            shield_tier1_count,
            shield_tier2_cancels,
            reject_counts_by_status: BTreeMap::new(),
            rate_limit_429_count: 0,
            total_retry_after_ms: 0,
            reconciled_ambiguous_count: 0,
            reconciled_transient_count: 0,
            pagination_truncated_count: 0,
            residual_dust_count: 0,
            decision_to_send_latency_us: LatencySummaryUs::default(),
            error_counts: ExecErrorCountSummary::default(),
        },
    };
    let wal_out = ctx
        .wal
        .finish(Some(end_event))
        .await
        .map_err(|e| RuntimeError::Wal(e.to_string()))?;
    let _ = ctx.wal_handle.await;

    Ok(EngineRunSummary {
        session_id: ctx.session_id,
        mode: EngineMode::Replay,
        shutdown_reason: EngineShutdownReason::ReplayCompleted,
        total_records: wal_out.total_records,
        dropped_records: wal_out.dropped_records,
        fatal_feeds_count: 0,
        kill_switch_triggered: false,
        writer_io_error: wal_out.io_error,
        residual_open_orders_count: 0,
        role_counts,
        shield_tier1_count,
        shield_tier2_cancels,
        reject_counts_by_status: BTreeMap::new(),
        rate_limit_429_count: 0,
        total_retry_after_ms: 0,
        reconciled_ambiguous_count: 0,
        reconciled_transient_count: 0,
        pagination_truncated_count: 0,
        residual_dust_count: 0,
        decision_to_send_latency_us: LatencySummaryUs::default(),
        error_counts: ExecErrorCountSummary::default(),
        cleared_latches: 0,
        startup_orphan_latches: 0,
    })
}

fn count_roles(
    allocator: &RoleAllocator,
    feeds: &[crate::startup::StartedFeed],
    is_replay: bool,
) -> BTreeMap<PairRoleState, u64> {
    let mut map = BTreeMap::new();
    for f in feeds {
        let sa = if is_replay {
            String::new()
        } else {
            f.sub_account_id
                .as_ref()
                .map(|s| s.to_string())
                .unwrap_or_default()
        };
        let pk = PairKey::new(sa, f.symbol.clone());
        let st = allocator.state(&pk).unwrap_or(PairRoleState::SensorOnly);
        let entry = map.entry(st).or_insert(0u64);
        *entry = entry.saturating_add(1);
    }
    map
}

fn extract_tracked_open_venue_ids(
    pairs: &BTreeMap<PairKey, PairRuntimeState>,
) -> BTreeMap<SubAccountId, Vec<String>> {
    let mut out: BTreeMap<SubAccountId, Vec<String>> = BTreeMap::new();
    let push_v =
        |map: &mut BTreeMap<SubAccountId, Vec<String>>, sa: &SubAccountId, v: &OrderVersion| {
            if let Some(ref vid) = v.venue_order_id {
                let trimmed = vid.trim();
                if !trimmed.is_empty() {
                    map.entry(sa.clone()).or_default().push(trimmed.to_string());
                }
            }
        };
    for st in pairs.values() {
        for slot in [&st.bid_slot, &st.ask_slot] {
            match slot.state() {
                OrderState::Idle => {}
                OrderState::PendingPlace { v, .. }
                | OrderState::Live { v }
                | OrderState::PendingCancel { v, .. }
                | OrderState::Terminal { v, .. } => {
                    push_v(&mut out, &st.sub_account_id, v);
                }
                OrderState::PendingReplace { v1, v2, .. } => {
                    push_v(&mut out, &st.sub_account_id, v1);
                    push_v(&mut out, &st.sub_account_id, v2);
                }
                OrderState::Ambiguous { origin, .. } => match origin {
                    engine_core::AmbiguousOrigin::Place { v }
                    | engine_core::AmbiguousOrigin::Cancel { v } => {
                        push_v(&mut out, &st.sub_account_id, v);
                    }
                    engine_core::AmbiguousOrigin::Replace { v1, v2 } => {
                        push_v(&mut out, &st.sub_account_id, v1);
                        push_v(&mut out, &st.sub_account_id, v2);
                    }
                },
                OrderState::Quarantined { origin, .. } => match origin {
                    // Ne jamais auto-annuler les orphelins préexistants quarantainés à l'étape 6.
                    engine_core::QuarantinedOrigin::StartupOrphan { .. } => {}
                    engine_core::QuarantinedOrigin::Place { v }
                    | engine_core::QuarantinedOrigin::Cancel { v }
                    | engine_core::QuarantinedOrigin::TerminalTimeout { v, .. } => {
                        push_v(&mut out, &st.sub_account_id, v);
                    }
                    engine_core::QuarantinedOrigin::Replace { v1, v2 } => {
                        push_v(&mut out, &st.sub_account_id, v1);
                        push_v(&mut out, &st.sub_account_id, v2);
                    }
                },
            }
        }
    }
    out
}

/// Arrêt propre vérifié (`REQ-EXE-010`) exécuté en `--dry-run` (0 mutateur) et `--live-micro`.
#[allow(clippy::too_many_arguments)]
pub async fn run_verified_shutdown<S: OrderSink>(
    reason: EngineShutdownReason,
    cfg: &EngineConfig,
    sub_accounts: &BTreeMap<SubAccountId, Arc<SubAccountRuntime>>,
    sinks: &BTreeMap<SubAccountId, Arc<S>>,
    feeds: &[crate::startup::StartedFeed],
    tracked_by_sa: BTreeMap<SubAccountId, Vec<String>>,
    startup_quarantined_orphan_ids: &BTreeMap<SubAccountId, BTreeSet<String>>,
    is_live: bool,
    cancel_all_on_shutdown_fallback: bool,
    allow_killswitch_cancel_all: bool,
) -> (
    u64, /*residual_open_orders_count*/
    u32, /*fatal_feeds_count*/
) {
    let deadline =
        tokio::time::Instant::now() + Duration::from_secs(cfg.shutdown_cancel_timeout_secs);
    run_verified_shutdown_with_deadline(
        reason,
        cfg,
        sub_accounts,
        sinks,
        feeds,
        tracked_by_sa,
        startup_quarantined_orphan_ids,
        is_live,
        cancel_all_on_shutdown_fallback,
        allow_killswitch_cancel_all,
        deadline,
    )
    .await
}

/// Variante de `run_verified_shutdown` partageant une échéance globale calculée dès le
/// déclenchement de l'arrêt (N2 : inclut l'attente bornée des tâches).
#[allow(clippy::too_many_arguments)]
async fn run_verified_shutdown_with_deadline<S: OrderSink>(
    reason: EngineShutdownReason,
    cfg: &EngineConfig,
    sub_accounts: &BTreeMap<SubAccountId, Arc<SubAccountRuntime>>,
    sinks: &BTreeMap<SubAccountId, Arc<S>>,
    feeds: &[crate::startup::StartedFeed],
    tracked_by_sa: BTreeMap<SubAccountId, Vec<String>>,
    startup_quarantined_orphan_ids: &BTreeMap<SubAccountId, BTreeSet<String>>,
    is_live: bool,
    cancel_all_on_shutdown_fallback: bool,
    allow_killswitch_cancel_all: bool,
    deadline: tokio::time::Instant,
) -> (
    u64, /*residual_open_orders_count*/
    u32, /*fatal_feeds_count*/
) {
    if !is_live {
        let fatal_count = sub_accounts
            .values()
            .filter(|rt| rt.fatal_triggered.load(Ordering::Relaxed))
            .count() as u32;
        return (0, fatal_count);
    }

    // Réserver une marge bornée à l'intérieur de `deadline` pour le scan final et l'éventuel `cancel_all_orders()`.
    let total_rem = deadline.saturating_duration_since(tokio::time::Instant::now());
    let final_reserve = (total_rem / 4).min(Duration::from_millis(750));
    let cancel_deadline = deadline.checked_sub(final_reserve).unwrap_or(deadline);

    // (b) Annulation concurrente des ordres suivis (bornée par sub-account).
    let mut tracked_tasks = JoinSet::new();
    for (sa_id, vids) in tracked_by_sa {
        if let (Some(rt), Some(sink)) = (sub_accounts.get(&sa_id), sinks.get(&sa_id)) {
            let rt_c = Arc::clone(rt);
            let sink_c = Arc::clone(sink);
            let mut filtered = vids;
            if let Some(protected) = startup_quarantined_orphan_ids.get(&sa_id) {
                filtered.retain(|id| !protected.contains(id));
            }
            if !filtered.is_empty() {
                tracked_tasks.spawn(async move {
                    rt_c.cancel_orders_concurrent_arc(&sink_c, filtered, cancel_deadline)
                        .await
                });
            }
        }
    }
    while tracked_tasks.join_next().await.is_some() {}

    // (c) Scan active_orders final + cancel_order(id) concurrents sur tout ordre découvert
    // (hors orphelins préexistants quarantainés à l'étape 6 en mode quarantine).
    let mut residual_open_orders_count: u64 = 0;
    let mut discovered_by_sa: BTreeMap<SubAccountId, BTreeSet<String>> = BTreeMap::new();
    let mut scan_failed_sas: BTreeSet<SubAccountId> = BTreeSet::new();

    for feed in feeds {
        if feed.sensor_only {
            continue;
        }
        let Some(ref sa_id) = feed.sub_account_id else {
            continue;
        };
        let Some(rt) = sub_accounts.get(sa_id) else {
            continue;
        };
        match tokio::time::timeout_at(
            deadline,
            rt.fetch_active_orders_paginated(Some(&feed.symbol), cfg.max_reconcile_pages),
        )
        .await
        {
            Ok(Ok(res)) => {
                if res.truncated {
                    scan_failed_sas.insert(sa_id.clone());
                }
                for o in res.orders {
                    let is_protected = startup_quarantined_orphan_ids
                        .get(sa_id)
                        .is_some_and(|set| set.contains(&o.venue_order_id));
                    if !is_protected {
                        discovered_by_sa
                            .entry(sa_id.clone())
                            .or_default()
                            .insert(o.venue_order_id);
                    } else {
                        residual_open_orders_count = residual_open_orders_count.saturating_add(1);
                    }
                }
            }
            Ok(Err(_)) | Err(_) => {
                scan_failed_sas.insert(sa_id.clone());
            }
        }
    }

    let mut final_cancel_tasks = JoinSet::new();
    for (sa_id, vids_set) in discovered_by_sa {
        if let (Some(rt), Some(sink)) = (sub_accounts.get(&sa_id), sinks.get(&sa_id)) {
            let vids: Vec<String> = vids_set.into_iter().collect();
            let rt_c = Arc::clone(rt);
            let sink_c = Arc::clone(sink);
            final_cancel_tasks.spawn(async move {
                rt_c.cancel_orders_concurrent_arc(&sink_c, vids, cancel_deadline)
                    .await
            });
        }
    }
    while final_cancel_tasks.join_next().await.is_some() {}

    // Revérification finale des ordres encore ouverts + opt-in cancel_all_orders() strictement mono-paire.
    for feed in feeds {
        if feed.sensor_only {
            continue;
        }
        let Some(ref sa_id) = feed.sub_account_id else {
            continue;
        };
        let Some(rt) = sub_accounts.get(sa_id) else {
            continue;
        };
        let has_protected_orphan = startup_quarantined_orphan_ids
            .get(sa_id)
            .is_some_and(|s| !s.is_empty());

        match tokio::time::timeout_at(
            deadline,
            rt.fetch_active_orders_paginated(Some(&feed.symbol), cfg.max_reconcile_pages),
        )
        .await
        {
            Ok(Ok(res)) => {
                let open_non_protected = res
                    .orders
                    .iter()
                    .filter(|o| {
                        !startup_quarantined_orphan_ids
                            .get(sa_id)
                            .is_some_and(|set| set.contains(&o.venue_order_id))
                    })
                    .count() as u64;
                let mut open_this = open_non_protected;
                if (open_this > 0 || res.truncated || scan_failed_sas.contains(sa_id))
                    && rt.mono_pair_verified
                    && !has_protected_orphan
                {
                    let opt_in = if reason == EngineShutdownReason::KillSwitch {
                        allow_killswitch_cancel_all
                    } else {
                        cancel_all_on_shutdown_fallback
                    };
                    if opt_in
                        && let Some(sink) = sinks.get(sa_id)
                        && matches!(
                            tokio::time::timeout_at(
                                deadline,
                                sink.cancel_all_orders(rt.mono_pair_verified, opt_in),
                            )
                            .await,
                            Ok(Ok(_))
                        )
                        && let Ok(Ok(recheck)) = tokio::time::timeout_at(
                            deadline,
                            rt.fetch_active_orders_paginated(
                                Some(&feed.symbol),
                                cfg.max_reconcile_pages,
                            ),
                        )
                        .await
                        && !recheck.truncated
                    {
                        open_this = recheck.orders.len() as u64;
                    }
                }
                if res.truncated && open_this == 0 {
                    open_this = 1;
                }
                residual_open_orders_count = residual_open_orders_count.saturating_add(open_this);
            }
            Ok(Err(_)) | Err(_) => {
                residual_open_orders_count = residual_open_orders_count.saturating_add(1);
            }
        }
    }

    let fatal_feeds_count = sub_accounts
        .values()
        .filter(|rt| rt.fatal_triggered.load(Ordering::Relaxed))
        .count() as u32;

    (residual_open_orders_count, fatal_feeds_count)
}

/// Topologie Tokio complète pour `--dry-run` (`DryRunOrderSink`) et `--live-micro` (`LiveOrderSink`).
async fn run_live_or_dry_run_mode<S: OrderSink>(
    ctx: StartupContext,
    sinks: BTreeMap<SubAccountId, Arc<S>>,
    is_live: bool,
    external_shutdown: Option<watch::Receiver<Option<EngineShutdownReason>>>,
) -> Result<EngineRunSummary, RuntimeError> {
    let cfg = ctx.args.engine.clone();
    let confirm_replace_verified = ctx.args.confirm_replace_verified;
    let origin = ctx.origin.clone();
    let epoch_clock_ms = ctx.epoch_clock_ms.clone();
    let wal = ctx.wal.clone();
    let feeds = ctx.feeds.clone();
    let sub_accounts = ctx.sub_accounts.clone();
    let mut disk_limit_rx = ctx.disk_limit_rx;
    let _lock = ctx.lock_guard;

    let (shutdown_tx, mut shutdown_rx) = watch::channel::<Option<EngineShutdownReason>>(None);

    // Capturer les orphelins préexistants quarantainés à l'étape 6 (zéro DELETE même à l'arrêt).
    let mut startup_quarantined_orphan_ids: BTreeMap<SubAccountId, BTreeSet<String>> =
        BTreeMap::new();
    for f in &feeds {
        if let Some(ref sa) = f.sub_account_id {
            let pk = PairKey::new(sa.to_string(), f.symbol.clone());
            if ctx.orphan_quarantined_pairs.contains(&pk) {
                let set = startup_quarantined_orphan_ids
                    .entry(sa.clone())
                    .or_default();
                for o in &f.startup_orphans {
                    set.insert(o.venue_order_id.clone());
                }
            }
        }
    }

    let latency_samples = Arc::new(Mutex::new(Vec::<u64>::with_capacity(4_096)));
    let (fault_tx, mut fault_rx) = mpsc::channel::<ActorFaultNotice>(64);
    let (actor_ev_tx, mut actor_ev_rx) = mpsc::channel::<SlotActorFeedback>(256);
    let (role_eval_res_tx, mut role_eval_res_rx) = mpsc::channel::<RoleEvalCompleted>(8);

    // Démarrer un `SubAccountActor<S>` par sub_account_id.
    let mut actor_handles: BTreeMap<SubAccountId, SubAccountActorHandle> = BTreeMap::new();
    let mut actor_tasks = JoinSet::new();
    for (sa_id, rt) in &sub_accounts {
        let Some(sink) = sinks.get(sa_id) else {
            continue;
        };
        let (handle, task) = SubAccountActor::spawn(
            Arc::clone(rt),
            Arc::clone(sink),
            wal.clone(),
            cfg.clone(),
            Arc::clone(&latency_samples),
            Some(fault_tx.clone()),
            shutdown_rx.clone(),
            is_live,
        );
        actor_handles.insert(sa_id.clone(), handle);
        actor_tasks.spawn(async move {
            let _ = task.await;
        });
    }

    // Initialiser les structures mémoire par paire :
    // I2 : les grands rings `W_lead` et `W_markout` sont détenus EXCLUSIVEMENT par `RoleWorker`
    // (0 clone multi-Mo sur la boucle chaude ; empreinte totale maintenue <= 320 MiB).
    let mut pair_symbols: Vec<TradingPair> = Vec::new();
    for f in &feeds {
        if !pair_symbols.contains(&f.symbol) {
            pair_symbols.push(f.symbol.clone());
        }
    }
    pair_symbols.sort();
    let mut weights = WeightMatrix::new(pair_symbols.clone());
    let mut role_allocator = ctx.role_allocator;

    let mut worker_lead_rings: BTreeMap<TradingPair, FixedRing<LeadSample>> = BTreeMap::new();
    let mut worker_markout_trackers: BTreeMap<PairKey, PairMarkoutTracker> = BTreeMap::new();
    let mut worker_clock_ests: BTreeMap<PairKey, LiveClockEstimator> = BTreeMap::new();

    let mut pairs_state: BTreeMap<PairKey, PairRuntimeState> = BTreeMap::new();
    let mut drift_quote_by_sa: BTreeMap<SubAccountId, DriftMonitor> = BTreeMap::new();
    let mut last_drift_quote_ok_by_sa: BTreeMap<SubAccountId, bool> = BTreeMap::new();
    let mut balances_failing_since_mono_us: BTreeMap<SubAccountId, u64> = BTreeMap::new();
    let mut post_snapshot_fills_by_sa: BTreeMap<SubAccountId, Vec<PostSnapshotFill>> =
        BTreeMap::new();
    let mut baseline_quote_by_sa: BTreeMap<SubAccountId, FixedDecimal> = BTreeMap::new();
    let mut quote_delta_by_sa: BTreeMap<SubAccountId, SignedDecimal> = BTreeMap::new();
    let mut baseline_base_by_pair: BTreeMap<PairKey, FixedDecimal> = BTreeMap::new();
    let mut quote_currency: Option<String> = None;

    for f in &feeds {
        if !f.sensor_only && quote_currency.is_none() {
            quote_currency = Some(f.symbol.quote().to_string());
        }
    }

    for (sa_id, (_t_ms, t_mono, bal_map)) in &ctx.baseline_balances {
        drift_quote_by_sa.insert(sa_id.clone(), DriftMonitor::new(*t_mono));
        last_drift_quote_ok_by_sa.insert(sa_id.clone(), true);
        post_snapshot_fills_by_sa.insert(sa_id.clone(), Vec::new());
        quote_delta_by_sa.insert(sa_id.clone(), SignedDecimal::ZERO);
        if let Some(ref q_ccy) = quote_currency {
            let total_q = bal_map
                .get(&q_ccy.to_ascii_uppercase())
                .map(|b| b.total)
                .unwrap_or(FixedDecimal::ZERO);
            baseline_quote_by_sa.insert(sa_id.clone(), total_q);
        }
    }

    let short_lead_cap = ((10_000u64 / cfg.book_interval_ms.max(1)).saturating_add(64))
        .min(cfg.max_lead_samples_per_pair.max(1) as u64) as usize;
    let vr_1s_cap = compute_vr_1s_ring_cap(&cfg);
    let fast_book_hist_cap =
        ((65_000u64 / cfg.book_interval_ms.max(1)).saturating_add(64)).clamp(128, 2_048) as usize;

    let now_mono_init = origin.mono_us();
    for f in &feeds {
        let Some(ref sa_id) = f.sub_account_id else {
            continue;
        };
        let Some(ref rules) = f.pair_rules else {
            continue;
        };
        let pk = PairKey::new(sa_id.to_string(), f.symbol.clone());
        let base_total = ctx
            .baseline_balances
            .get(sa_id)
            .and_then(|(_, _, m)| m.get(&f.symbol.base().to_ascii_uppercase()))
            .map(|b| b.total)
            .unwrap_or(FixedDecimal::ZERO);
        baseline_base_by_pair.insert(pk.clone(), base_total);

        if !worker_lead_rings.contains_key(&f.symbol) {
            let mut full_lead_ring = FixedRing::new(cfg.max_lead_samples_per_pair.max(1))
                .map_err(|_| RuntimeError::RingAllocationFailed)?;
            if let BootstrapOutcome::Loaded(ref data) = ctx.bootstrap
                && let Some(src_ring) = data.lead_rings.get(&f.symbol)
            {
                for sample in src_ring.iter() {
                    full_lead_ring.push(*sample);
                }
            }
            worker_lead_rings.insert(f.symbol.clone(), full_lead_ring);
        }

        let full_markout_tracker = PairMarkoutTracker::new(
            f.symbol.clone(),
            cfg.tau_role_s,
            cfg.max_markout_samples_per_pair.max(1),
            cfg.max_markout_samples_per_pair.clamp(1, 4_096),
            4_096,
            2_048,
        )
        .map_err(|_| RuntimeError::RingAllocationFailed)?;
        worker_markout_trackers.insert(pk.clone(), full_markout_tracker);
        worker_clock_ests.insert(
            pk.clone(),
            LiveClockEstimator::new(cfg.ntp_jump_ms, cfg.client_request_timeout_ms),
        );

        let short_lead_ring = FixedRing::new(short_lead_cap.max(1))
            .map_err(|_| RuntimeError::RingAllocationFailed)?;
        let vr_ring_1s =
            FixedRing::new(vr_1s_cap.max(1)).map_err(|_| RuntimeError::RingAllocationFailed)?;
        let own_markout_fast = PairMarkoutTracker::new(
            f.symbol.clone(),
            cfg.tau_role_s,
            1,
            1,
            512,
            fast_book_hist_cap,
        )
        .map_err(|_| RuntimeError::RingAllocationFailed)?;
        let clock_est = LiveClockEstimator::new(cfg.ntp_jump_ms, cfg.client_request_timeout_ms);
        let init_clock_snap = clock_est.snapshot(25.0);
        let mut bid_slot = OrderSlot::new(f.symbol.clone(), ExecOrderSide::Buy);
        let mut ask_slot = OrderSlot::new(f.symbol.clone(), ExecOrderSide::Sell);
        if ctx.orphan_quarantined_pairs.contains(&pk) {
            for o in &f.startup_orphans {
                let side = o.side.unwrap_or(ExecOrderSide::Buy);
                let ov = OrderVersion {
                    client_order_id: o
                        .client_order_id
                        .clone()
                        .unwrap_or_else(|| o.venue_order_id.clone()),
                    venue_order_id: Some(o.venue_order_id.clone()),
                    parent_client_order_id: None,
                    local_order_seq: 0,
                    side,
                    price: o.price.unwrap_or(FixedDecimal::ZERO),
                    original_qty: o.original_qty.unwrap_or(FixedDecimal::ZERO),
                    remaining_qty: o.remaining_qty.unwrap_or(FixedDecimal::ZERO),
                    filled_qty_confirmed: o.filled_size,
                    accounted_fills: FixedDecimal::ZERO,
                    sent_mono_us: now_mono_init,
                    sent_ts_ms: ctx.started_epoch_ms,
                    t_ack_mono_us: Some(now_mono_init),
                    fee_quote_reserved: FixedDecimal::ZERO,
                };
                match side {
                    ExecOrderSide::Buy => {
                        let _ = bid_slot.force_quarantine_orphan(ov, now_mono_init);
                    }
                    ExecOrderSide::Sell => {
                        let _ = ask_slot.force_quarantine_orphan(ov, now_mono_init);
                    }
                }
            }
        }
        pairs_state.insert(
            pk.clone(),
            PairRuntimeState {
                key: pk,
                label: f.label.clone(),
                symbol: f.symbol.clone(),
                sub_account_id: sa_id.clone(),
                sensor_only: f.sensor_only,
                rules: rules.clone(),
                short_lead_ring,
                vr_ring_1s,
                last_vr_push_mono_us: None,
                last_vr_was_valid: false,
                cached_vr_res: VarianceRatioResult {
                    vr: 1.0,
                    obs_count: 0,
                    used_fallback: true,
                },
                clock_est,
                sigma_est: SigmaEwmaEstimator::new(
                    cfg.sigma_ewma_halflife_s,
                    cfg.min_sigma_obs,
                    cfg.sigma_floor_bps,
                    cfg.sigma_max_bps,
                ),
                own_markout_fast,
                book_guard: BookGuard::default(),
                shield: AsymmetricShield::default(),
                post_fill: PostFillFeedbackState::default(),
                inv_age: InventoryAgeTracker::default(),
                wap: WapTracker::default(),
                drift_base: DriftMonitor::new(now_mono_init),
                last_drift_base_ok: true,
                private_trades_tracker: PrivateTradesTracker::new(
                    ctx.started_epoch_ms,
                    &init_clock_snap,
                    cfg.private_trades_dedup_max_entries,
                ),
                priv_trades_failing_since_mono_us: None,
                bid_slot,
                ask_slot,
                replaced_v1: ReplacedV1Tracker::default(),
                amb_backoff_ms: [AMB_BACKOFF_INITIAL_MS; 2],
                next_amb_reconcile_mono_us: [None, None],
                amb_from_transient: [false, false],
                pending_replace_v1_closed_mono_us: [None, None],
                v1_sync_freeze_until_settled: None,
                last_bbo: None,
                last_valid_mid: None,
                last_valid_mid_mono_us: 0,
                last_book_recv_mono_us: 0,
                last_pair_requote_mono_us: 0,
                last_shield_tier: (0, 0),
                paused_insufficient_funds: (false, false),
                last_residual_dust_qty: None,
            },
        );
    }

    // Lancer le worker dédié `RoleAllocator` qui possède tous les grands rings (I2).
    let (role_worker_tx, role_worker_done_rx) = spawn_role_worker(
        worker_lead_rings,
        worker_markout_trackers,
        worker_clock_ests,
        weights.clone(),
        cfg.clone(),
        role_eval_res_tx,
    )?;
    let mut pending_worker_own_fills: std::collections::VecDeque<RoleWorkerMsg> =
        std::collections::VecDeque::new();

    // Publier `RoleAssignmentSnapshot` initial (version >= 1) via `watch` (lock-free).
    let init_snap_rec = role_allocator.build_snapshot(
        if matches!(ctx.bootstrap, BootstrapOutcome::Loaded(_)) {
            RoleSnapshotSource::ColdBootstrap
        } else {
            RoleSnapshotSource::LiveUpdate
        },
        current_epoch_ms(),
        origin.mono_us(),
        weights.to_btree_map(),
    );
    let _ = wal
        .send_control(WalEvent {
            mono_us: origin.mono_us(),
            epoch_ms: current_epoch_ms(),
            sub_account_id: None,
            feed_label: None,
            record: init_snap_rec,
        })
        .await;

    let pair_keys: Vec<PairKey> = pairs_state.keys().cloned().collect();
    let (role_tx, role_rx) = watch::channel(build_shared_role_snap(
        &role_allocator,
        &weights,
        &pair_keys,
    ));

    // Ticker maître `book_interval_ms` (`MissedTickBehavior::Skip`) -> `watch` vers workers.
    let (tick_tx, tick_rx) = watch::channel::<u64>(0);
    let mut bg_tasks = JoinSet::new();
    {
        let mut sd_rx = shutdown_rx.clone();
        let interval_ms = cfg.book_interval_ms;
        let tick_origin = origin.clone();
        bg_tasks.spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_millis(interval_ms));
            ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
            ticker.tick().await;
            loop {
                tokio::select! {
                    _ = ticker.tick() => {
                        let _ = tick_tx.send(tick_origin.mono_us());
                    }
                    changed = sd_rx.changed() => {
                        if changed.is_err() || sd_rx.borrow().is_some() {
                            break;
                        }
                    }
                }
            }
        });
    }

    // Workers indépendants `order_book` et `trades` par flux.
    let (book_tx, mut book_rx) = mpsc::channel::<(PairKey, LiveBookUpdate)>(256);
    let (trade_tx, mut trade_rx) = mpsc::channel::<(PairKey, LivePublicTrade)>(512);
    for f in &feeds {
        let Some(ref sa_id) = f.sub_account_id else {
            continue;
        };
        let Some(rt) = sub_accounts.get(sa_id) else {
            continue;
        };
        let pk = PairKey::new(sa_id.to_string(), f.symbol.clone());

        // Worker order_book
        {
            let rt_c = Arc::clone(rt);
            let sym = f.symbol.as_hyphenated();
            let pk_c = pk.clone();
            let mut local_tick_rx = tick_rx.clone();
            let mut sd_rx = shutdown_rx.clone();
            let out_tx = book_tx.clone();
            let f_tx = fault_tx.clone();
            let cfg_c = cfg.clone();
            let epoch_clock_c = epoch_clock_ms.clone();
            bg_tasks.spawn(async move {
                loop {
                    tokio::select! {
                        changed = local_tick_rx.changed() => {
                            if changed.is_err() {
                                break;
                            }
                        }
                        sd = sd_rx.changed() => {
                            if sd.is_err() || sd_rx.borrow().is_some() {
                                break;
                            }
                        }
                    }
                    if sd_rx.borrow().is_some() {
                        break;
                    }
                    let rem_us = rt_c.cooldown_remaining_us(rt_c.origin.mono_us());
                    if rem_us > 0 {
                        continue;
                    }
                    let t_send_mono_us = rt_c.origin.mono_us();
                    let t_send_epoch_ms = now_epoch_ms(&epoch_clock_c);
                    match rt_c.read_port.order_book(&sym, Some(5)).await {
                        Ok(resp) => {
                            let t_recv_mono_us = rt_c.origin.mono_us();
                            let t_recv_epoch_ms = now_epoch_ms(&epoch_clock_c);
                            let rtt_ms = t_recv_mono_us.saturating_sub(t_send_mono_us) / 1_000;
                            let _ = rt_c.record_rtt_ms(rtt_ms, &cfg_c);
                            let venue_ts_ms = resp.metadata.and_then(|m| m.timestamp);
                            let _ = out_tx.try_send((
                                pk_c.clone(),
                                LiveBookUpdate {
                                    t_recv_mono_us,
                                    t_send_epoch_ms,
                                    t_recv_epoch_ms,
                                    venue_ts_ms,
                                    book: resp.data,
                                },
                            ));
                        }
                        Err(err) => {
                            if err.classify() == revx_client::ErrorKind::Fatal {
                                let shared_fatal = is_shared_client_fatal(&err);
                                if shared_fatal {
                                    rt_c.fatal_triggered.store(true, Ordering::Relaxed);
                                }
                                rt_c.metrics.fatal_count.fetch_add(1, Ordering::Relaxed);
                                let reason = QuarantineReason::FatalError {
                                    sub_account_wide: shared_fatal,
                                };
                                let scope = if shared_fatal {
                                    LatchScope::SubAccount {
                                        sub_account_id: rt_c.sub_account_id.to_string(),
                                    }
                                } else {
                                    LatchScope::Pair {
                                        sub_account_id: rt_c.sub_account_id.to_string(),
                                        symbol: pk_c.symbol.clone(),
                                    }
                                };
                                let _ = f_tx.try_send(ActorFaultNotice {
                                    key: pk_c.clone(),
                                    reason,
                                    scope,
                                    persisted_sticky: false,
                                });
                                break;
                            } else if err.classify() == revx_client::ErrorKind::RateLimited {
                                let wait_ms = err
                                    .retry_after()
                                    .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
                                    .unwrap_or(DEFAULT_RETRY_AFTER_MS);
                                let _ = rt_c.record_rate_limit(wait_ms);
                            } else {
                                rt_c.metrics.transient_count.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                    }
                }
            });
        }

        // Worker trades publics
        {
            let rt_c = Arc::clone(rt);
            let sym = f.symbol.as_hyphenated();
            let pk_c = pk;
            let mut sd_rx = shutdown_rx.clone();
            let out_tx = trade_tx.clone();
            let f_tx = fault_tx.clone();
            let interval_ms = cfg.trades_interval_ms;
            let dedup_cap = cfg.public_trades_dedup_max_entries;
            bg_tasks.spawn(async move {
                let mut ticker = tokio::time::interval(Duration::from_millis(interval_ms));
                ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
                let mut dedup = PublicTradeDedup::new(dedup_cap, current_epoch_ms());
                loop {
                    tokio::select! {
                        _ = ticker.tick() => {}
                        sd = sd_rx.changed() => {
                            if sd.is_err() || sd_rx.borrow().is_some() {
                                break;
                            }
                        }
                    }
                    if sd_rx.borrow().is_some() {
                        break;
                    }
                    if rt_c.cooldown_remaining_us(rt_c.origin.mono_us()) > 0 {
                        continue;
                    }
                    let now_ms = current_epoch_ms();
                    let start = dedup.watermark_ms.saturating_sub(5_000);
                    let end = now_ms.max(start);
                    let query = TradeQuery {
                        start_date: Some(start),
                        end_date: Some(end),
                        cursor: None,
                        limit: Some(100),
                    };
                    match rt_c.read_port.trades(&sym, query).await {
                        Ok(resp) => {
                            for t in resp.data {
                                if !dedup.accept(t.timestamp, t.trade_id.as_deref(), 60_000) {
                                    continue;
                                }
                                if let (Ok(price), Ok(quantity)) = (
                                    FixedDecimal::parse(t.price.trim()),
                                    FixedDecimal::parse(t.quantity.trim()),
                                ) {
                                    let agg = match t.side {
                                        Some(Side::Buy) => Some(ExecOrderSide::Buy),
                                        Some(Side::Sell) => Some(ExecOrderSide::Sell),
                                        Some(Side::Unknown) | None => None,
                                    };
                                    let _ = out_tx.try_send((
                                        pk_c.clone(),
                                        LivePublicTrade {
                                            aggressor_side: agg,
                                            price,
                                            quantity,
                                            timestamp_ms: t.timestamp,
                                        },
                                    ));
                                }
                            }
                        }
                        Err(err) => {
                            if err.classify() == revx_client::ErrorKind::Fatal {
                                let shared_fatal = is_shared_client_fatal(&err);
                                if shared_fatal {
                                    rt_c.fatal_triggered.store(true, Ordering::Relaxed);
                                }
                                rt_c.metrics.fatal_count.fetch_add(1, Ordering::Relaxed);
                                let reason = QuarantineReason::FatalError {
                                    sub_account_wide: shared_fatal,
                                };
                                let scope = if shared_fatal {
                                    LatchScope::SubAccount {
                                        sub_account_id: rt_c.sub_account_id.to_string(),
                                    }
                                } else {
                                    LatchScope::Pair {
                                        sub_account_id: rt_c.sub_account_id.to_string(),
                                        symbol: pk_c.symbol.clone(),
                                    }
                                };
                                let _ = f_tx.try_send(ActorFaultNotice {
                                    key: pk_c.clone(),
                                    reason,
                                    scope,
                                    persisted_sticky: false,
                                });
                                break;
                            } else if err.classify() == revx_client::ErrorKind::RateLimited {
                                let wait_ms = err
                                    .retry_after()
                                    .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
                                    .unwrap_or(DEFAULT_RETRY_AFTER_MS);
                                let _ = rt_c.record_rate_limit(wait_ms);
                            }
                        }
                    }
                }
            });
        }
    }
    drop(book_tx);
    drop(trade_tx);

    // Tâche signal SIGINT/SIGTERM et option `--duration-secs`.
    {
        let sd_tx = shutdown_tx.clone();
        let dur_opt = ctx.args.duration_secs;
        let mut ext_rx = external_shutdown;
        bg_tasks.spawn(async move {
            let mut sigterm =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok();
            let sleep_fut = async {
                match dur_opt {
                    Some(secs) => tokio::time::sleep(Duration::from_secs(secs)).await,
                    None => std::future::pending::<()>().await,
                }
            };
            tokio::pin!(sleep_fut);
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {
                    let _ = sd_tx.send(Some(EngineShutdownReason::SignalInterrupt));
                }
                _ = async {
                    if let Some(ref mut s) = sigterm {
                        let _ = s.recv().await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => {
                    let _ = sd_tx.send(Some(EngineShutdownReason::SignalInterrupt));
                }
                _ = &mut sleep_fut => {
                    let _ = sd_tx.send(Some(EngineShutdownReason::CompletedDuration));
                }
                _ = async {
                    if let Some(ref mut rx) = ext_rx {
                        loop {
                            if rx.borrow().is_some() {
                                break;
                            }
                            if rx.changed().await.is_err() {
                                break;
                            }
                        }
                        if let Some(r) = *rx.borrow() {
                            let _ = sd_tx.send(Some(r));
                        }
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => {}
            }
        });
    }

    let mut role_ticker = tokio::time::interval(Duration::from_secs(cfg.role_eval_interval_secs));
    role_ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
    role_ticker.tick().await;

    let mut reconcile_ticker =
        tokio::time::interval(Duration::from_secs(cfg.reconcile_interval_secs));
    reconcile_ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
    reconcile_ticker.tick().await;

    let mut priv_trades_ticker =
        tokio::time::interval(Duration::from_millis(cfg.private_trades_interval_ms));
    priv_trades_ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
    priv_trades_ticker.tick().await;

    let mut kill_switch_triggered = false;
    let mut wal_fatal_io = false;
    let mut shutdown_reason = EngineShutdownReason::CompletedDuration;
    let mut total_shield_t1: u64 = 0;
    let mut total_shield_t2: u64 = 0;
    let mut amb_jitter_nonce: u64 = 1;

    // Boucle principale d'orchestration (décision / bouclier / réconciliation réactive).
    loop {
        if let Some(reason) = *shutdown_rx.borrow() {
            shutdown_reason = reason;
            break;
        }
        if wal_fatal_io {
            shutdown_reason = EngineShutdownReason::WriterIoError;
            let _ = shutdown_tx.send(Some(shutdown_reason));
            break;
        }
        if sub_accounts
            .values()
            .any(|rt| rt.fatal_triggered.load(Ordering::Relaxed))
        {
            shutdown_reason = EngineShutdownReason::FatalFeed;
            let _ = shutdown_tx.send(Some(shutdown_reason));
            break;
        }

        flush_pending_worker_own_fills(&role_worker_tx, &mut pending_worker_own_fills);

        // Calculer la prochaine échéance de réconciliation réactive des slots `Ambiguous` (I1).
        let now_loop_us = origin.mono_us();
        let next_amb_opt = if is_live {
            compute_next_ambiguous_deadline(&pairs_state, &sub_accounts, now_loop_us)
        } else {
            None
        };
        let has_amb_deadline = next_amb_opt.is_some();
        let amb_sleep_dur = next_amb_opt
            .map(|due| Duration::from_micros(due.saturating_sub(now_loop_us)))
            .unwrap_or_else(|| Duration::from_secs(3_600));

        tokio::select! {
            biased;
            changed = shutdown_rx.changed() => {
                if changed.is_err() {
                    break;
                }
                if let Some(reason) = *shutdown_rx.borrow() {
                    shutdown_reason = reason;
                    break;
                }
            }
            disk = disk_limit_rx.changed() => {
                if disk.is_ok() && *disk_limit_rx.borrow() {
                    shutdown_reason = EngineShutdownReason::DiskLimitReached;
                    let _ = shutdown_tx.send(Some(shutdown_reason));
                    break;
                }
            }
            fault_opt = fault_rx.recv() => {
                if let Some(notice) = fault_opt {
                    let now_us = origin.mono_us();
                    let now_ms = current_epoch_ms();
                    let mut ectx = EscalationCtx {
                        role_allocator: &mut role_allocator,
                        pairs_state: &mut pairs_state,
                        actor_handles: &actor_handles,
                        actor_ev_tx: &actor_ev_tx,
                        wal: &wal,
                        role_tx: &role_tx,
                        weights: &weights,
                        pair_keys: &pair_keys,
                        is_live,
                        startup_quarantined_orphan_ids: &startup_quarantined_orphan_ids,
                    };
                    if apply_quarantine_escalation(
                        &mut ectx,
                        &notice.key,
                        notice.reason,
                        now_us,
                        now_ms,
                        None,
                        false,
                        notice.persisted_sticky,
                        None,
                        None,
                        None,
                    )
                    .await
                    {
                        shutdown_reason = EngineShutdownReason::WriterIoError;
                        let _ = shutdown_tx.send(Some(shutdown_reason));
                        break;
                    }
                    // I5 : seul `sub_account_wide == true` abat le sub-account ; un `Fatal` mono-paire
                    // (`405`/`410`) isole la seule paire en `PairRole::Quarantined` sticky.
                    if matches!(
                        notice.reason,
                        QuarantineReason::FatalError {
                            sub_account_wide: true
                        }
                    ) {
                        shutdown_reason = EngineShutdownReason::FatalFeed;
                        let _ = shutdown_tx.send(Some(shutdown_reason));
                        break;
                    }
                }
            }
            ev_opt = actor_ev_rx.recv() => {
                if let Some(ev) = ev_opt {
                    let now_us = origin.mono_us();
                    let now_ms = current_epoch_ms();
                    let side_idx = side_to_idx(ev.side);
                    let mut pending_esc: Option<(QuarantineReason, bool /*already_persisted*/, bool /*quarantine_slots*/)> = None;
                    let mut pending_drain_check = false;
                    if let Some(st) = pairs_state.get_mut(&ev.key) {
                        let slot = match ev.side {
                            ExecOrderSide::Buy => &mut st.bid_slot,
                            ExecOrderSide::Sell => &mut st.ask_slot,
                        };
                        match ev.kind {
                            SlotActorFeedbackKind::Order(outcome) => match outcome {
                                ActorOrderOutcome::Accepted {
                                    receipt,
                                    t_ack_mono_us,
                                    ..
                                } => {
                                    let role_state = role_allocator.state(&ev.key);
                                    let handle_opt = actor_handles.get(&st.sub_account_id);
                                    let protected =
                                        startup_quarantined_orphan_ids.get(&st.sub_account_id);
                                    pending_esc = handle_actor_order_accepted(
                                        st,
                                        ev.side,
                                        &receipt,
                                        t_ack_mono_us,
                                        role_state,
                                        handle_opt,
                                        &actor_ev_tx,
                                        protected,
                                        now_us,
                                        now_ms,
                                    );
                                }
                                ActorOrderOutcome::NoopShadow { .. }
                                | ActorOrderOutcome::SkippedRateLimitedOrShutdown { .. }
                                | ActorOrderOutcome::WalError => {
                                    if matches!(slot.state(), OrderState::PendingPlace { .. }) {
                                        let _ = slot.on_place_sync_reject_to_idle();
                                        pending_drain_check = true;
                                    } else if matches!(slot.state(), OrderState::PendingReplace { .. })
                                        && slot.enter_ambiguous(now_us).is_ok()
                                    {
                                        schedule_ambiguous_slot(st, side_idx, now_us, false);
                                    }
                                }
                                ActorOrderOutcome::RejectedToIdle {
                                    pause_insufficient_funds,
                                    escalate_pair_role,
                                    ..
                                } => {
                                    if matches!(slot.state(), OrderState::PendingPlace { .. }) {
                                        let _ = slot.on_place_sync_reject_to_idle();
                                        pending_drain_check = true;
                                    }
                                    if pause_insufficient_funds {
                                        match ev.side {
                                            ExecOrderSide::Buy => st.paused_insufficient_funds.0 = true,
                                            ExecOrderSide::Sell => st.paused_insufficient_funds.1 = true,
                                        }
                                    }
                                    if let Some(reason) = escalate_pair_role {
                                        pending_esc = Some((reason, false, false));
                                    }
                                }
                                ActorOrderOutcome::QuarantinedSticky { reason, .. } => {
                                    if matches!(slot.state(), OrderState::PendingPlace { .. }) {
                                        let _ = slot.on_place_404_quarantine(now_us);
                                    }
                                    pending_esc = Some((reason, true, false));
                                }
                                ActorOrderOutcome::AmbiguousNeedsReconcile {
                                    error_kind,
                                    escalate_pair_role,
                                    ..
                                } => {
                                    let _ = slot.enter_ambiguous(now_us);
                                    schedule_ambiguous_slot(
                                        st,
                                        side_idx,
                                        now_us,
                                        error_kind == "Transient",
                                    );
                                    if let Some(reason) = escalate_pair_role {
                                        pending_esc = Some((reason, false, false));
                                    }
                                }
                            },
                            SlotActorFeedbackKind::Cancel {
                                outcome,
                                quarantine_on_failure,
                            } => match outcome {
                                ActorCancelOutcome::Cancelled200Ok {
                                    closed_mono_us,
                                    closed_ts_ms,
                                    ..
                                } => {
                                    let _ = slot.on_cancel_200_ok(closed_mono_us, closed_ts_ms);
                                    st.drift_base
                                        .on_fill_or_potentially_filled_terminal(closed_mono_us);
                                    if let Some(dm) = drift_quote_by_sa.get_mut(&st.sub_account_id) {
                                        dm.on_fill_or_potentially_filled_terminal(closed_mono_us);
                                    }
                                    pending_drain_check = true;
                                }
                                ActorCancelOutcome::NoopShadow { .. } => {
                                    let _ = slot.on_cancel_back_to_live();
                                }
                                ActorCancelOutcome::RetryLater { .. } => {
                                    if let Some(q_reason) = quarantine_on_failure {
                                        if slot.enter_ambiguous(now_us).is_ok() {
                                            let _ = slot.quarantine_from_ambiguous(q_reason, now_us);
                                        }
                                    } else {
                                        let _ = slot.on_cancel_back_to_live();
                                    }
                                }
                                ActorCancelOutcome::NeedsReconciliation { error_kind, .. } => {
                                    let _ = slot.enter_ambiguous(now_us);
                                    if let Some(q_reason) = quarantine_on_failure {
                                        let _ = slot.quarantine_from_ambiguous(q_reason, now_us);
                                    } else {
                                        schedule_ambiguous_slot(
                                            st,
                                            side_idx,
                                            now_us,
                                            error_kind == "Transient",
                                        );
                                    }
                                }
                                ActorCancelOutcome::FatalSticky { reason, .. } => {
                                    if let Some(q_reason) = quarantine_on_failure
                                        && slot.enter_ambiguous(now_us).is_ok()
                                    {
                                        let _ = slot.quarantine_from_ambiguous(q_reason, now_us);
                                    }
                                    pending_esc = Some((reason, true, false));
                                }
                            },
                        }
                    }
                    if let Some((reason, already_persisted, q_slots)) = pending_esc {
                        let mut ectx = EscalationCtx {
                            role_allocator: &mut role_allocator,
                            pairs_state: &mut pairs_state,
                            actor_handles: &actor_handles,
                            actor_ev_tx: &actor_ev_tx,
                            wal: &wal,
                            role_tx: &role_tx,
                            weights: &weights,
                            pair_keys: &pair_keys,
                            is_live,
                            startup_quarantined_orphan_ids: &startup_quarantined_orphan_ids,
                        };
                        if apply_quarantine_escalation(
                            &mut ectx,
                            &ev.key,
                            reason,
                            now_us,
                            now_ms,
                            Some(ev.side),
                            q_slots,
                            already_persisted,
                            None,
                            None,
                            None,
                        )
                        .await
                        {
                            wal_fatal_io = true;
                        }
                    }
                    if pending_drain_check {
                        let mut ectx = EscalationCtx {
                            role_allocator: &mut role_allocator,
                            pairs_state: &mut pairs_state,
                            actor_handles: &actor_handles,
                            actor_ev_tx: &actor_ev_tx,
                            wal: &wal,
                            role_tx: &role_tx,
                            weights: &weights,
                            pair_keys: &pair_keys,
                            is_live,
                            startup_quarantined_orphan_ids: &startup_quarantined_orphan_ids,
                        };
                        if check_pair_drain_and_deadlines(
                            &mut ectx,
                            &ev.key,
                            &sub_accounts,
                            now_us,
                            now_ms,
                            &cfg,
                        )
                        .await
                        {
                            wal_fatal_io = true;
                        }
                    }
                }
            }
            role_done_opt = role_eval_res_rx.recv() => {
                if let Some(done) = role_done_opt {
                    weights = done.weights;
                    for (pk, input) in done.eval_inputs {
                        let _ = role_allocator.evaluate_transition(&pk, input, &cfg);
                    }
                    let snap_rec = role_allocator.build_snapshot(
                        RoleSnapshotSource::LiveUpdate,
                        done.now_ms,
                        done.now_us,
                        weights.to_btree_map(),
                    );
                    let _ = wal
                        .send_control(WalEvent {
                            mono_us: done.now_us,
                            epoch_ms: done.now_ms,
                            sub_account_id: None,
                            feed_label: None,
                            record: snap_rec,
                        })
                        .await;
                    let _ = role_tx.send(build_shared_role_snap(&role_allocator, &weights, &pair_keys));
                }
            }
            _ = tokio::time::sleep(amb_sleep_dur), if has_amb_deadline => {
                let now_us = origin.mono_us();
                let now_ms = current_epoch_ms();
                let amb_targets = collect_due_ambiguous_slots(&pairs_state, &sub_accounts, now_us);
                for (pk, side, amb_origin, started_us, intent_ms) in amb_targets {
                    amb_jitter_nonce = amb_jitter_nonce.wrapping_add(1);
                    let mut ectx = EscalationCtx {
                        role_allocator: &mut role_allocator,
                        pairs_state: &mut pairs_state,
                        actor_handles: &actor_handles,
                        actor_ev_tx: &actor_ev_tx,
                        wal: &wal,
                        role_tx: &role_tx,
                        weights: &weights,
                        pair_keys: &pair_keys,
                        is_live,
                        startup_quarantined_orphan_ids: &startup_quarantined_orphan_ids,
                    };
                    let (amb_wal_fatal, closed_any) = reconcile_ambiguous_slot(
                        &mut ectx,
                        &sub_accounts,
                        &post_snapshot_fills_by_sa,
                        &pk,
                        side,
                        amb_origin,
                        started_us,
                        intent_ms,
                        now_us,
                        now_ms,
                        &cfg,
                        amb_jitter_nonce,
                    )
                    .await;
                    if amb_wal_fatal {
                        wal_fatal_io = true;
                    }
                    if closed_any
                        && check_pair_drain_and_deadlines(
                            &mut ectx,
                            &pk,
                            &sub_accounts,
                            origin.mono_us(),
                            current_epoch_ms(),
                            &cfg,
                        )
                        .await
                    {
                        wal_fatal_io = true;
                    }
                }
            }
            book_opt = book_rx.recv() => {
                let Some((pk, upd)) = book_opt else {
                    break;
                };
                let now_proc_us = origin.mono_us();
                let mut clock_esc: Option<PrivateTradesEscalation> = None;
                let (ntp_jumped, valid_bbo, bbo_ok_now) = match pairs_state.get_mut(&pk) {
                    Some(st) => {
                        let rtt_p95 = sub_accounts
                            .get(&st.sub_account_id)
                            .map(|r| r.rtt_p95_ms())
                            .unwrap_or(25.0);
                        let raw_levels = parse_order_book_levels(&upd.book);
                        let prelim_ok = raw_levels
                            .as_ref()
                            .and_then(|(b, a)| validate_order_book(b, a, 0, cfg.max_book_age_ms).ok());
                        let distinct = prelim_ok
                            .is_some_and(|v| st.last_bbo != Some((v.best_bid, v.best_ask)));
                        let obs = st.clock_est.observe_book_sample(
                            upd.t_send_epoch_ms,
                            upd.t_recv_epoch_ms,
                            upd.t_recv_mono_us,
                            upd.venue_ts_ms,
                            distinct,
                        );
                        let csnap = st.clock_est.snapshot(rtt_p95);
                        if let Err(esc) = st.private_trades_tracker.on_clock_update(
                            &csnap,
                            upd.t_recv_epoch_ms,
                            upd.t_recv_mono_us,
                            &cfg,
                        ) {
                            clock_esc = Some(esc);
                        }
                        // N3 : calculer le vrai age_ms (file locale + transit + horloge venue si calibrée).
                        let queue_age_ms = now_proc_us.saturating_sub(upd.t_recv_mono_us) / 1_000;
                        let transit_age_ms = upd.t_recv_epoch_ms.saturating_sub(upd.t_send_epoch_ms);
                        let venue_age_ms = if csnap.is_calibrated() && !obs.venue_ts_frozen {
                            upd.venue_ts_ms
                                .map(|vt| csnap.t_venue_ms(upd.t_recv_epoch_ms).saturating_sub(vt))
                                .unwrap_or(0)
                        } else {
                            0
                        };
                        let age_ms = queue_age_ms.max(transit_age_ms).max(venue_age_ms);
                        let parsed = raw_levels
                            .map(|(b, a)| validate_order_book(&b, &a, age_ms, cfg.max_book_age_ms));
                        let valid = parsed.as_ref().and_then(|r| r.ok());
                        let healthy = match &parsed {
                            Some(res) => st.book_guard.observe(res, cfg.k_book_ok),
                            None => st.book_guard.observe(
                                &Err(engine_core::BookRejectReason::Empty),
                                cfg.k_book_ok,
                            ),
                        };
                        let mut flags = 0u8;
                        if upd.venue_ts_ms.is_some() {
                            flags |= LEAD_FLAG_HAS_VENUE_TS;
                        }
                        if obs.venue_ts_frozen {
                            flags |= LEAD_FLAG_VENUE_FROZEN;
                        }
                        if obs.ntp_jump.is_some() {
                            flags |= LEAD_FLAG_NTP_JUMP_BEFORE;
                        }
                        let mut mid_f = 0.0_f64;
                        let mut spread_f32 = 0.0_f32;
                        let mut valid_mid_opt: Option<FixedDecimal> = None;
                        if let Some(bbo) = valid {
                            st.last_bbo = Some((bbo.best_bid, bbo.best_ask));
                            let bf = bbo.best_bid.to_f64_approx();
                            let af = bbo.best_ask.to_f64_approx();
                            let m = 0.5 * (bf + af);
                            let sp = ((af - bf) / m) * 10_000.0;
                            if m.is_finite() && m > 0.0 && sp.is_finite() && (sp as f32).is_finite() {
                                mid_f = m;
                                spread_f32 = sp as f32;
                                flags |= LEAD_FLAG_VALID;
                                let mid_scale = st
                                    .rules
                                    .price_step
                                    .scale()
                                    .saturating_add(1)
                                    .min(domain::MAX_DECIMAL_SCALE);
                                if let Ok(two) = FixedDecimal::from_parts(2, 0)
                                    && let Ok(sum) = bbo.best_bid.checked_add(bbo.best_ask)
                                    && let Ok(mid_dec) = sum.checked_div(two, mid_scale, RoundingMode::Floor)
                                {
                                    valid_mid_opt = Some(mid_dec);
                                    st.last_valid_mid = Some(mid_dec);
                                    st.last_valid_mid_mono_us = upd.t_recv_mono_us;
                                    st.own_markout_fast.record_valid_book(
                                        mid_dec,
                                        upd.t_recv_epoch_ms,
                                        upd.t_recv_mono_us,
                                        upd.venue_ts_ms,
                                        &csnap,
                                    );
                                    let aligned = csnap
                                        .align_epoch_ms_f64(upd.t_recv_epoch_ms)
                                        .map(|v| v.max(0.0) as u64)
                                        .unwrap_or(upd.t_recv_epoch_ms);
                                    let matured = st
                                        .own_markout_fast
                                        .mature(aligned, &st.clock_est, &csnap);
                                    for m_ev in matured {
                                        if let Some(bps) = m_ev.markout_bps {
                                            let _ = st.post_fill.on_own_fill_markout(
                                                m_ev.side,
                                                m_ev.horizon_s,
                                                bps,
                                                upd.t_recv_mono_us,
                                                &cfg,
                                            );
                                        }
                                        let _ = wal
                                            .send_control(WalEvent {
                                                mono_us: upd.t_recv_mono_us,
                                                epoch_ms: upd.t_recv_epoch_ms,
                                                sub_account_id: Some(
                                                    st.sub_account_id.to_string(),
                                                ),
                                                feed_label: Some(st.label.clone()),
                                                record: m_ev.into_exec_record(),
                                            })
                                            .await;
                                    }
                                }
                            }
                        }
                        st.last_book_recv_mono_us = upd.t_recv_mono_us;
                        let lead_sample = LeadSample {
                            t_mono_us: upd.t_recv_mono_us,
                            mid: mid_f,
                            spread_bps_f32: spread_f32,
                            flags,
                            _pad: [0; 3],
                        };
                        let is_valid = (flags & LEAD_FLAG_VALID) != 0;
                        let jumped = obs.ntp_jump.is_some();
                        st.short_lead_ring.push(lead_sample);
                        // Alimenter le ring `1 Hz` local `VR(60s)` (plus sauts NTP / transitions invalides).
                        update_vr_1s_cache(
                            &mut st.vr_ring_1s,
                            &mut st.last_vr_push_mono_us,
                            &mut st.last_vr_was_valid,
                            &mut st.cached_vr_res,
                            lead_sample,
                            is_valid,
                            jumped,
                            cfg.min_vr_obs,
                        );
                        st.sigma_est.observe(
                            upd.t_recv_mono_us,
                            mid_f,
                            is_valid,
                            jumped,
                        );
                        // Transmettre uniquement des deltas scalaires vers `RoleWorker` (I2).
                        let _ = role_worker_tx.try_send(RoleWorkerMsg::LeadSample {
                            symbol: st.symbol.clone(),
                            sample: lead_sample,
                        });
                        let _ = role_worker_tx.try_send(RoleWorkerMsg::BookForMarkout {
                            key: st.key.clone(),
                            t_send_epoch_ms: upd.t_send_epoch_ms,
                            t_recv_epoch_ms: upd.t_recv_epoch_ms,
                            t_recv_mono_us: upd.t_recv_mono_us,
                            venue_ts_ms: upd.venue_ts_ms,
                            distinct,
                            valid_mid: valid_mid_opt,
                            rtt_p95_ms: rtt_p95,
                        });
                        (jumped, valid, healthy)
                    }
                    None => (false, None, false),
                };

                // I7 / B6 : escalader tout Err(PrivateTradesEscalation) issu de on_clock_update.
                if let Some(esc) = clock_esc {
                    let mut ectx = EscalationCtx {
                        role_allocator: &mut role_allocator,
                        pairs_state: &mut pairs_state,
                        actor_handles: &actor_handles,
                        actor_ev_tx: &actor_ev_tx,
                        wal: &wal,
                        role_tx: &role_tx,
                        weights: &weights,
                        pair_keys: &pair_keys,
                        is_live,
                        startup_quarantined_orphan_ids: &startup_quarantined_orphan_ids,
                    };
                    if apply_quarantine_escalation(
                        &mut ectx,
                        &pk,
                        QuarantineReason::PrivateTradesAnomaly {
                            detail_code: esc.code(),
                        },
                        upd.t_recv_mono_us,
                        upd.t_recv_epoch_ms,
                        None,
                        true,
                        false,
                        None,
                        None,
                        None,
                    )
                    .await
                    {
                        wal_fatal_io = true;
                    }
                }

                // Escalade multi-paires centralisée de NtpJump (B6/B7 : StickyLatchSet + RiskEvent + cancel + role_tx).
                if ntp_jumped {
                    let all_quotable: Vec<PairKey> = pairs_state
                        .iter()
                        .filter(|(_, s)| !s.sensor_only)
                        .map(|(k, _)| k.clone())
                        .collect();
                    let mut ectx = EscalationCtx {
                        role_allocator: &mut role_allocator,
                        pairs_state: &mut pairs_state,
                        actor_handles: &actor_handles,
                        actor_ev_tx: &actor_ev_tx,
                        wal: &wal,
                        role_tx: &role_tx,
                        weights: &weights,
                        pair_keys: &pair_keys,
                        is_live,
                        startup_quarantined_orphan_ids: &startup_quarantined_orphan_ids,
                    };
                    for qk in all_quotable {
                        if apply_quarantine_escalation(
                            &mut ectx,
                            &qk,
                            QuarantineReason::NtpJump,
                            upd.t_recv_mono_us,
                            upd.t_recv_epoch_ms,
                            None,
                            false,
                            false,
                            None,
                            None,
                            None,
                        )
                        .await
                        {
                            wal_fatal_io = true;
                        }
                    }
                    continue;
                }

                // Vérifier KillSwitch global exact (`REQ-RSK-004` + N4 fail-closed si inv != 0 sans mid).
                let mut total_pnl = SignedDecimal::ZERO;
                let mut pnl_ok = true;
                let mut missing_mid_nonzero_inv = false;
                for st in pairs_state.values() {
                    if let Some(m) = st.last_valid_mid {
                        match st.wap.total_pnl_quote(m) {
                            Ok(p) => {
                                if let Ok(sum) = total_pnl.checked_add(p) {
                                    total_pnl = sum;
                                } else {
                                    pnl_ok = false;
                                }
                            }
                            Err(_) => pnl_ok = false,
                        }
                    } else if !st.wap.inv_base.is_zero() {
                        // N4 : alerte / gel conservateur fail-closed sans omission silencieuse.
                        pnl_ok = false;
                        missing_mid_nonzero_inv = true;
                    }
                }
                if is_live && (!pnl_ok || is_kill_switch_triggered(total_pnl, cfg.max_daily_loss_quote)) {
                    kill_switch_triggered = true;
                    let detail = if missing_mid_nonzero_inv {
                        "kill_switch_missing_mid_nonzero_inventory"
                    } else if !pnl_ok {
                        "kill_switch_pnl_overflow"
                    } else {
                        QuarantineReason::KillSwitch.code()
                    };
                    let mut ectx = EscalationCtx {
                        role_allocator: &mut role_allocator,
                        pairs_state: &mut pairs_state,
                        actor_handles: &actor_handles,
                        actor_ev_tx: &actor_ev_tx,
                        wal: &wal,
                        role_tx: &role_tx,
                        weights: &weights,
                        pair_keys: &pair_keys,
                        is_live,
                        startup_quarantined_orphan_ids: &startup_quarantined_orphan_ids,
                    };
                    let _ = apply_quarantine_escalation(
                        &mut ectx,
                        &pk,
                        QuarantineReason::KillSwitch,
                        upd.t_recv_mono_us,
                        upd.t_recv_epoch_ms,
                        None,
                        false,
                        false,
                        Some(total_pnl),
                        Some(SignedDecimal::from_unsigned(cfg.max_daily_loss_quote).negate()),
                        Some(detail),
                    )
                    .await;
                    shutdown_reason = EngineShutdownReason::KillSwitch;
                    let _ = shutdown_tx.send(Some(shutdown_reason));
                    break;
                }

                // Boucle décision/bouclier chaude (lecture lock-free `role_rx.borrow()`).
                if let Some(bbo) = valid_bbo {
                    let role_snap = role_rx.borrow().clone();
                    let role_state = role_snap
                        .states
                        .get(&pk)
                        .copied()
                        .unwrap_or(PairRoleState::SensorOnly);
                    let rtt_tripped = pairs_state
                        .get(&pk)
                        .and_then(|st| sub_accounts.get(&st.sub_account_id))
                        .is_some_and(|rt| rt.is_rtt_tripped());

                    if !bbo_ok_now || rtt_tripped {
                        let cur_role = role_allocator.state(&pk).unwrap_or(role_state);
                        if matches!(
                            cur_role,
                            PairRoleState::Quarantined | PairRoleState::SensorOnly
                        ) {
                            if let Some(st) = pairs_state.get_mut(&pk) {
                                let handle_opt = actor_handles.get(&st.sub_account_id);
                                let protected =
                                    startup_quarantined_orphan_ids.get(&st.sub_account_id);
                                sweep_non_quoting_live_slots(
                                    st,
                                    handle_opt,
                                    &actor_ev_tx,
                                    protected,
                                    upd.t_recv_mono_us,
                                    upd.t_recv_epoch_ms,
                                );
                            }
                        } else {
                            cancel_pair_open_slots(
                                &pk,
                                &mut pairs_state,
                                &actor_handles,
                                &origin,
                                &actor_ev_tx,
                                &startup_quarantined_orphan_ids,
                                if rtt_tripped { "rtt_breaker" } else { "book_guard" },
                            )
                            .await;
                        }
                        continue;
                    }

                    // Vérifier les délais terminaux / drain sur ce tick avant de coter.
                    {
                        let mut ectx = EscalationCtx {
                            role_allocator: &mut role_allocator,
                            pairs_state: &mut pairs_state,
                            actor_handles: &actor_handles,
                            actor_ev_tx: &actor_ev_tx,
                            wal: &wal,
                            role_tx: &role_tx,
                            weights: &weights,
                            pair_keys: &pair_keys,
                            is_live,
                            startup_quarantined_orphan_ids: &startup_quarantined_orphan_ids,
                        };
                        if check_pair_drain_and_deadlines(
                            &mut ectx,
                            &pk,
                            &sub_accounts,
                            upd.t_recv_mono_us,
                            upd.t_recv_epoch_ms,
                            &cfg,
                        )
                        .await
                        {
                            wal_fatal_io = true;
                        }
                    }

                    let other_exposures_res = build_other_pair_exposures(&pk, &pairs_state);
                    let leader_inputs: Vec<LeaderSignalInput> = pairs_state
                        .get(&pk)
                        .map(|st| {
                            role_snap
                                .weights
                                .active_leaders(&st.symbol)
                                .into_iter()
                                .map(|(lsym, w)| {
                                    let opt_lst = pairs_state.values().find(|p| p.symbol == lsym);
                                    if let Some(lst) = opt_lst {
                                        let age_us = upd
                                            .t_recv_mono_us
                                            .saturating_sub(lst.last_valid_mid_mono_us);
                                        let stale = lst.last_valid_mid.is_none()
                                            || age_us > cfg.max_book_age_ms.saturating_mul(1_000);
                                        let lmid = lst
                                            .last_valid_mid
                                            .map(|d| d.to_f64_approx())
                                            .unwrap_or(0.0);
                                        let ret_opt = if stale {
                                            None
                                        } else {
                                            lookup_past_return_bps(
                                                &lst.short_lead_ring,
                                                lst.last_valid_mid_mono_us,
                                                lmid,
                                                cfg.h_sig_ms,
                                                cfg.max_book_age_ms,
                                            )
                                        };
                                        LeaderSignalInput {
                                            weight: w,
                                            is_stale_or_invalid: stale || ret_opt.is_none(),
                                            return_h_sig_bps: ret_opt.unwrap_or(0.0),
                                            sigma_1s_bps: lst.sigma_est.sigma_bps(),
                                            sigma_warmed_up: lst.sigma_est.is_warmed_up(),
                                        }
                                    } else {
                                        LeaderSignalInput {
                                            weight: w,
                                            is_stale_or_invalid: true,
                                            return_h_sig_bps: 0.0,
                                            sigma_1s_bps: cfg.sigma_floor_bps,
                                            sigma_warmed_up: false,
                                        }
                                    }
                                })
                                .collect()
                        })
                        .unwrap_or_default();

                    let spread_guard_opt = pairs_state
                        .get(&pk)
                        .and_then(|st| check_spread_guard(bbo.best_bid, bbo.best_ask, &st.rules, &cfg));
                    let Some(spread_ok) = spread_guard_opt else {
                        // B8 : annulation défensive immédiate des deux côtés dès `spread_guard == None`.
                        let cur_role = role_allocator.state(&pk).unwrap_or(role_state);
                        if matches!(
                            cur_role,
                            PairRoleState::Quarantined | PairRoleState::SensorOnly
                        ) {
                            if let Some(st) = pairs_state.get_mut(&pk) {
                                let handle_opt = actor_handles.get(&st.sub_account_id);
                                let protected =
                                    startup_quarantined_orphan_ids.get(&st.sub_account_id);
                                sweep_non_quoting_live_slots(
                                    st,
                                    handle_opt,
                                    &actor_ev_tx,
                                    protected,
                                    upd.t_recv_mono_us,
                                    upd.t_recv_epoch_ms,
                                );
                            }
                        } else {
                            cancel_pair_open_slots(
                                &pk,
                                &mut pairs_state,
                                &actor_handles,
                                &origin,
                                &actor_ev_tx,
                                &startup_quarantined_orphan_ids,
                                "spread_guard",
                            )
                            .await;
                        }
                        continue;
                    };

                    // Pré-calcul des réservations courantes du sub-account (sans emprunt mutable sur `pairs_state`).
                    let target_sa_id = pairs_state.get(&pk).map(|st| st.sub_account_id.clone());
                    let mut sa_res_slots = target_sa_id
                        .as_ref()
                        .map(|sa| build_sa_reservation_slots(sa, &pairs_state))
                        .unwrap_or_default();
                    let role_state_cur = role_allocator
                        .state(&pk)
                        .unwrap_or(role_state);

                    // REQ-ROL-004 / REQ-ROL-008 : balayer tout ordre `Live` non-orphelin sur une paire
                    // `Quarantined` ou `SensorOnly` (y compris issu d'une course ou d'un retour `RetryLater`).
                    if matches!(
                        role_state_cur,
                        PairRoleState::Quarantined | PairRoleState::SensorOnly
                    ) && let Some(st) = pairs_state.get_mut(&pk)
                    {
                        let handle_opt = actor_handles.get(&st.sub_account_id);
                        let protected = startup_quarantined_orphan_ids.get(&st.sub_account_id);
                        sweep_non_quoting_live_slots(
                            st,
                            handle_opt,
                            &actor_ev_tx,
                            protected,
                            upd.t_recv_mono_us,
                            upd.t_recv_epoch_ms,
                        );
                    }

                    let mut dust_alert_to_emit: Option<(SubAccountId, String, TradingPair, FixedDecimal)> = None;
                    let mut inv_quote_overflow_esc = false;
                    let decision_wal_opt = if let Some(st) = pairs_state.get_mut(&pk) {
                        let protected_orphan_vids =
                            startup_quarantined_orphan_ids.get(&st.sub_account_id);
                        match st.wap.inv_base.checked_mul_rounded(
                            SignedDecimal::from_unsigned(spread_ok.mid),
                            18,
                            engine_core::SignedRoundingMode::CeilPosInf,
                        ) {
                            Err(_) => {
                                // I7 : overflow sur inv_quote_signed -> annulation défensive + escalade fail-closed + skip du cycle.
                                inv_quote_overflow_esc = true;
                                if let Some(handle) = actor_handles.get(&st.sub_account_id) {
                                    dispatch_cancel_for_slot(
                                        &mut st.bid_slot,
                                        &st.key,
                                        &st.label,
                                        &st.symbol,
                                        ExecOrderSide::Buy,
                                        upd.t_recv_mono_us,
                                        upd.t_recv_epoch_ms,
                                        "inv_quote_overflow_bid",
                                        protected_orphan_vids,
                                        handle,
                                        &actor_ev_tx,
                                    );
                                    dispatch_cancel_for_slot(
                                        &mut st.ask_slot,
                                        &st.key,
                                        &st.label,
                                        &st.symbol,
                                        ExecOrderSide::Sell,
                                        upd.t_recv_mono_us,
                                        upd.t_recv_epoch_ms,
                                        "inv_quote_overflow_ask",
                                        protected_orphan_vids,
                                        handle,
                                        &actor_ev_tx,
                                    );
                                }
                                None
                            }
                            Ok(inv_quote_signed) => {
                        let reduce_only = is_reduce_only_active(
                            inv_quote_signed.abs().magnitude(),
                            role_state_cur,
                            &cfg,
                        );
                        let is_reduce_only_ctx =
                            role_state_cur == PairRoleState::Draining || reduce_only;
                        let dust_ref_px = if st.wap.inv_base.is_negative() {
                            bbo.best_ask
                        } else {
                            bbo.best_bid
                        };
                        let dust = classify_dust_below_min_order(
                            st.wap.inv_base.abs().magnitude(),
                            spread_ok.mid,
                            dust_ref_px,
                            &st.rules,
                        );
                        let is_flat_or_dust = matches!(
                            dust,
                            DustClassification::Flat | DustClassification::DustBelowMinOrder
                        );
                        st.inv_age
                            .update(st.wap.inv_base, is_flat_or_dust, upd.t_recv_mono_us);
                        if matches!(dust, DustClassification::Flat | DustClassification::Reducible { .. })
                            && st.wap.inv_base.is_zero()
                        {
                            st.last_residual_dust_qty = None;
                        }

                        // B8 : en reduce_only / Draining, annuler immédiatement tout ordre Live
                        // augmentant `|inv|`, et sous `DustBelowMinOrder` annuler défensivement
                        // tout ordre Live subsistant (y compris `inv_base > 0` ou `< 0`).
                        if is_reduce_only_ctx && let Some(handle) = actor_handles.get(&st.sub_account_id) {
                            let is_dust = matches!(dust, DustClassification::DustBelowMinOrder);
                            if !st.wap.inv_base.is_negative() || is_dust {
                                dispatch_cancel_for_slot(
                                    &mut st.bid_slot,
                                    &st.key,
                                    &st.label,
                                    &st.symbol,
                                    ExecOrderSide::Buy,
                                    upd.t_recv_mono_us,
                                    upd.t_recv_epoch_ms,
                                    if is_dust {
                                        "reduce_only_dust_cancel_bid"
                                    } else {
                                        "reduce_only_cancel_bid"
                                    },
                                    protected_orphan_vids,
                                    handle,
                                    &actor_ev_tx,
                                );
                            }
                            if !st.wap.inv_base.is_positive() || is_dust {
                                dispatch_cancel_for_slot(
                                    &mut st.ask_slot,
                                    &st.key,
                                    &st.label,
                                    &st.symbol,
                                    ExecOrderSide::Sell,
                                    upd.t_recv_mono_us,
                                    upd.t_recv_epoch_ms,
                                    if is_dust {
                                        "reduce_only_dust_cancel_ask"
                                    } else {
                                        "reduce_only_cancel_ask"
                                    },
                                    protected_orphan_vids,
                                    handle,
                                    &actor_ev_tx,
                                );
                            }
                        }

                        let has_lead = role_snap
                            .weights
                            .has_active_lead(&st.symbol, cfg.w_zero_eps);
                        let sigma_i = st.sigma_est.sigma_bps();
                        let alpha_out = compute_composite_alpha(
                            &leader_inputs,
                            sigma_i,
                            st.sigma_est.is_warmed_up(),
                            has_lead,
                            role_state_cur,
                            reduce_only,
                            &cfg,
                        );
                        let vr_res = st.cached_vr_res;
                        let mut reason_codes = Vec::new();
                        let mut action_str = "observe".to_string();
                        let mut shadow_sell = false;
                        let mut blocked_zero_inv = false;
                        let (mut alpha_bps, mut r_bps, mut hs_bps, mut tau_eff_s) =
                            (0.0, 0.0, cfg.half_spread_base_bps, cfg.t_inv_base_s as f64);
                        let (mut bid_tier, mut ask_tier) = (0u8, 0u8);

                        match alpha_out {
                            AlphaEvalOutcome::NonFiniteCancelBoth
                            | AlphaEvalOutcome::PausedCancelBoth { .. }
                            | AlphaEvalOutcome::StaleCancelBoth { .. } => {
                                action_str = "cancel_both".to_string();
                                if let Some(handle) = actor_handles.get(&st.sub_account_id) {
                                    dispatch_cancel_for_slot(
                                        &mut st.bid_slot,
                                        &st.key,
                                        &st.label,
                                        &st.symbol,
                                        ExecOrderSide::Buy,
                                        upd.t_recv_mono_us,
                                        upd.t_recv_epoch_ms,
                                        "alpha_cancel_both",
                                        protected_orphan_vids,
                                        handle,
                                        &actor_ev_tx,
                                    );
                                    dispatch_cancel_for_slot(
                                        &mut st.ask_slot,
                                        &st.key,
                                        &st.label,
                                        &st.symbol,
                                        ExecOrderSide::Sell,
                                        upd.t_recv_mono_us,
                                        upd.t_recv_epoch_ms,
                                        "alpha_cancel_both",
                                        protected_orphan_vids,
                                        handle,
                                        &actor_ev_tx,
                                    );
                                }
                            }
                            AlphaEvalOutcome::Ready {
                                alpha_bps: a,
                                degraded_widen_bps,
                                ..
                            } => {
                                alpha_bps = a;
                                let sh = st.shield.update(alpha_bps, upd.t_recv_mono_us, &cfg);
                                bid_tier = sh.bid_tier;
                                ask_tier = sh.ask_tier;
                                if bid_tier == 1 && st.last_shield_tier.0 != 1 {
                                    total_shield_t1 = total_shield_t1.saturating_add(1);
                                }
                                if ask_tier == 1 && st.last_shield_tier.1 != 1 {
                                    total_shield_t1 = total_shield_t1.saturating_add(1);
                                }
                                if sh.cancel_bid && st.last_shield_tier.0 != 2 {
                                    total_shield_t2 = total_shield_t2.saturating_add(1);
                                }
                                if sh.cancel_ask && st.last_shield_tier.1 != 2 {
                                    total_shield_t2 = total_shield_t2.saturating_add(1);
                                }
                                st.last_shield_tier = (bid_tier, ask_tier);

                                // Palier 2 : cancel immédiat exempté WAL.
                                if let Some(handle) = actor_handles.get(&st.sub_account_id) {
                                    if sh.cancel_bid {
                                        dispatch_cancel_for_slot(
                                            &mut st.bid_slot,
                                            &st.key,
                                            &st.label,
                                            &st.symbol,
                                            ExecOrderSide::Buy,
                                            upd.t_recv_mono_us,
                                            upd.t_recv_epoch_ms,
                                            "shield_tier2_bid",
                                            protected_orphan_vids,
                                            handle,
                                            &actor_ev_tx,
                                        );
                                    }
                                    if sh.cancel_ask {
                                        dispatch_cancel_for_slot(
                                            &mut st.ask_slot,
                                            &st.key,
                                            &st.label,
                                            &st.symbol,
                                            ExecOrderSide::Sell,
                                            upd.t_recv_mono_us,
                                            upd.t_recv_epoch_ms,
                                            "shield_tier2_ask",
                                            protected_orphan_vids,
                                            handle,
                                            &actor_ev_tx,
                                        );
                                    }
                                }

                                let mid_f = spread_ok.mid.to_f64_approx();
                                let r1 = lookup_past_return_bps(
                                    &st.short_lead_ring,
                                    upd.t_recv_mono_us,
                                    mid_f,
                                    1_000,
                                    5_000,
                                );
                                let r5 = lookup_past_return_bps(
                                    &st.short_lead_ring,
                                    upd.t_recv_mono_us,
                                    mid_f,
                                    5_000,
                                    5_000,
                                );
                                let (jb, ja) = st
                                    .post_fill
                                    .on_local_jump(r1, r5, upd.t_recv_mono_us, &cfg);
                                let bid_pf = st.post_fill.side_effect(
                                    ExecOrderSide::Buy,
                                    upd.t_recv_mono_us,
                                    &cfg,
                                );
                                let ask_pf = st.post_fill.side_effect(
                                    ExecOrderSide::Sell,
                                    upd.t_recv_mono_us,
                                    &cfg,
                                );
                                // B8 : annulation défensive immédiate sur `post_fill == Blocked` ou saut local.
                                if let Some(handle) = actor_handles.get(&st.sub_account_id) {
                                    if jb || matches!(bid_pf, PostFillSideEffect::Blocked) {
                                        dispatch_cancel_for_slot(
                                            &mut st.bid_slot,
                                            &st.key,
                                            &st.label,
                                            &st.symbol,
                                            ExecOrderSide::Buy,
                                            upd.t_recv_mono_us,
                                            upd.t_recv_epoch_ms,
                                            if jb {
                                                "local_jump_bid"
                                            } else {
                                                "post_fill_blocked_bid"
                                            },
                                            protected_orphan_vids,
                                            handle,
                                            &actor_ev_tx,
                                        );
                                    }
                                    if ja || matches!(ask_pf, PostFillSideEffect::Blocked) {
                                        dispatch_cancel_for_slot(
                                            &mut st.ask_slot,
                                            &st.key,
                                            &st.label,
                                            &st.symbol,
                                            ExecOrderSide::Sell,
                                            upd.t_recv_mono_us,
                                            upd.t_recv_epoch_ms,
                                            if ja {
                                                "local_jump_ask"
                                            } else {
                                                "post_fill_blocked_ask"
                                            },
                                            protected_orphan_vids,
                                            handle,
                                            &actor_ev_tx,
                                        );
                                    }
                                }
                                let bid_pf_widen = match bid_pf {
                                    PostFillSideEffect::Widening(w) => w,
                                    _ => 0.0,
                                };
                                let ask_pf_widen = match ask_pf {
                                    PostFillSideEffect::Widening(w) => w,
                                    _ => 0.0,
                                };
                                if let Some(q_bps) = compute_reservation_and_offsets_bps(
                                    alpha_bps,
                                    sigma_i,
                                    vr_res.vr,
                                    inv_quote_signed,
                                    st.inv_age.age_inv_s(upd.t_recv_mono_us),
                                    sh.bid_extra_bps + degraded_widen_bps + bid_pf_widen,
                                    sh.ask_extra_bps + degraded_widen_bps + ask_pf_widen,
                                    &cfg,
                                ) {
                                    r_bps = q_bps.r_bps;
                                    hs_bps = q_bps.hs_bps;
                                    tau_eff_s = q_bps.tau_eff_s;

                                    let drift_suspended = st.drift_base.placements_suspended
                                        || drift_quote_by_sa
                                            .get(&st.sub_account_id)
                                            .is_some_and(|m| m.placements_suspended);
                                    let v1_frozen = st.v1_sync_freeze_until_settled.is_some();

                                    let allow_place_base = !st.sensor_only
                                        && !drift_suspended
                                        && !v1_frozen
                                        && matches!(
                                            role_state_cur,
                                            PairRoleState::Quoting | PairRoleState::Draining
                                        );

                                    // Dry-run : évaluation shadow_sell si inventaire nul (`REQ-RSK-002`, B1).
                                    if !is_live
                                        && !st.sensor_only
                                        && !sh.cancel_ask
                                        && !ja
                                        && !matches!(ask_pf, PostFillSideEffect::Blocked)
                                        && st.wap.inv_base.is_zero()
                                    {
                                        let resting_bids: Vec<_> =
                                            st.bid_slot.resting_price_range().into_iter().collect();
                                        if let Ok(priced_ask) = price_and_size_order(
                                            ExecOrderSide::Sell,
                                            spread_ok.mid,
                                            bbo.best_bid,
                                            bbo.best_ask,
                                            q_bps.target_ask_bps,
                                            cfg.max_order_notional_quote,
                                            None,
                                            &resting_bids,
                                            &st.rules,
                                        ) {
                                            if let (Ok(target_exp), Ok(others)) = (
                                                pair_exposure_input(st),
                                                other_exposures_res.as_deref(),
                                            ) {
                                                if matches!(
                                                    check_exposure_caps(
                                                        &target_exp,
                                                        others,
                                                        ExecOrderSide::Sell,
                                                        priced_ask.price,
                                                        priced_ask.base_size,
                                                        None,
                                                        true,
                                                        &cfg,
                                                    ),
                                                    ExposureCheckOutcome::ShadowSellBlockedZeroInventory
                                                ) {
                                                    shadow_sell = true;
                                                    blocked_zero_inv = true;
                                                    reason_codes
                                                        .push("shadow_sell_zero_inventory".to_string());
                                                }
                                            } else {
                                                reason_codes
                                                    .push("exposure_overflow_reject".to_string());
                                            }
                                        }
                                    }

                                    // B1 & B2 : soumission/requotation symétrique Buy & Sell (`Idle` + `Live`, `CancelThenPlace` | `Replace`).
                                    if allow_place_base
                                        && let (Some(handle), Some(rt), Some(instr)) = (
                                            actor_handles.get(&st.sub_account_id),
                                            sub_accounts.get(&st.sub_account_id),
                                            cfg.post_only_instruction.as_deref(),
                                        )
                                    {
                                        let fills = post_snapshot_fills_by_sa
                                            .get(&st.sub_account_id)
                                            .map(Vec::as_slice)
                                            .unwrap_or(&[]);
                                        let mut side_actions = Vec::with_capacity(2);
                                        for side in [ExecOrderSide::Buy, ExecOrderSide::Sell] {
                                            let side_blocked = match side {
                                                ExecOrderSide::Buy => {
                                                    sh.cancel_bid
                                                        || jb
                                                        || matches!(bid_pf, PostFillSideEffect::Blocked)
                                                        || st.paused_insufficient_funds.0
                                                        || (is_reduce_only_ctx
                                                            && !st.wap.inv_base.is_negative())
                                                }
                                                ExecOrderSide::Sell => {
                                                    sh.cancel_ask
                                                        || ja
                                                        || matches!(ask_pf, PostFillSideEffect::Blocked)
                                                        || st.paused_insufficient_funds.1
                                                        || (is_reduce_only_ctx
                                                            && !st.wap.inv_base.is_positive())
                                                }
                                            };
                                            if side_blocked {
                                                continue;
                                            }
                                            let (side_action, dust_qty) =
                                                evaluate_and_dispatch_side(
                                                    st,
                                                    side,
                                                    bbo.best_bid,
                                                    bbo.best_ask,
                                                    spread_ok.mid,
                                                    match side {
                                                        ExecOrderSide::Buy => q_bps.target_bid_bps,
                                                        ExecOrderSide::Sell => q_bps.target_ask_bps,
                                                    },
                                                    is_reduce_only_ctx,
                                                    reduce_only,
                                                    match side {
                                                        ExecOrderSide::Buy => {
                                                            bid_tier > 0
                                                                || matches!(
                                                                    bid_pf,
                                                                    PostFillSideEffect::Widening(_)
                                                                )
                                                                || degraded_widen_bps > 0.0
                                                        }
                                                        ExecOrderSide::Sell => {
                                                            ask_tier > 0
                                                                || matches!(
                                                                    ask_pf,
                                                                    PostFillSideEffect::Widening(_)
                                                                )
                                                                || degraded_widen_bps > 0.0
                                                        }
                                                    },
                                                    other_exposures_res.as_deref().ok(),
                                                    &sa_res_slots,
                                                    fills,
                                                    upd.t_recv_mono_us,
                                                    upd.t_recv_epoch_ms,
                                                    instr,
                                                    is_live,
                                                    confirm_replace_verified,
                                                    handle,
                                                    rt,
                                                    &actor_ev_tx,
                                                    protected_orphan_vids,
                                                    &cfg,
                                                );
                                            if let Some(d_qty) = dust_qty {
                                                reason_codes.push("residual_dust_skip".to_string());
                                                if st.last_residual_dust_qty != Some(d_qty) {
                                                    st.last_residual_dust_qty = Some(d_qty);
                                                    rt.metrics
                                                        .residual_dust_count
                                                        .fetch_add(1, Ordering::Relaxed);
                                                    dust_alert_to_emit = Some((
                                                        st.sub_account_id.clone(),
                                                        st.label.clone(),
                                                        st.symbol.clone(),
                                                        d_qty,
                                                    ));
                                                }
                                            }
                                            if let Some(act) = side_action {
                                                side_actions.push(act);
                                                // Mettre à jour les réservations locales avant d'évaluer le côté `Sell`
                                                // afin d'empêcher tout double-comptage ou auto-croisement dans le même tick.
                                                if side == ExecOrderSide::Buy {
                                                    let new_rv = match st.bid_slot.state() {
                                                        OrderState::PendingPlace { v, .. } => {
                                                            Some(ReservationSlot::PendingPlace(
                                                                version_to_reservation(v),
                                                            ))
                                                        }
                                                        OrderState::PendingReplace {
                                                            v1,
                                                            v2,
                                                            ..
                                                        } => {
                                                            Some(ReservationSlot::PendingReplace {
                                                                v1: version_to_reservation(v1),
                                                                v2: version_to_reservation(v2),
                                                            })
                                                        }
                                                        _ => None,
                                                    };
                                                    if let Some(rslot) = new_rv {
                                                        sa_res_slots.push(rslot);
                                                    }
                                                }
                                            }
                                        }
                                        if side_actions.len() == 2 {
                                            action_str = "quote_both".to_string();
                                        } else if let Some(only) = side_actions.first() {
                                            action_str = (*only).to_string();
                                        }
                                    }
                                }
                            }
                        }

                        Some(WalEvent {
                            mono_us: upd.t_recv_mono_us,
                            epoch_ms: upd.t_recv_epoch_ms,
                            sub_account_id: Some(st.sub_account_id.to_string()),
                            feed_label: Some(st.label.clone()),
                            record: ExecutionRecord::StrategyDecision {
                                symbol: st.symbol.clone(),
                                role_state: role_state_cur,
                                t_book_recv_mono_us: upd.t_recv_mono_us,
                                mid: spread_ok.mid,
                                spread_ticks: spread_ok.spread_ticks,
                                spread_bps: spread_ok.spread_bps,
                                alpha_bps,
                                sigma_bps: sigma_i,
                                vr_factor: vr_res.vr.clamp(1.0, cfg.vr_factor_max),
                                tau_eff_s,
                                r_bps,
                                hs_bps,
                                bid_shield_tier: bid_tier,
                                ask_shield_tier: ask_tier,
                                reduce_only,
                                action: action_str,
                                shadow_sell,
                                blocked_by_zero_inventory: blocked_zero_inv,
                                reason_codes,
                            },
                        })
                            }
                        }
                    } else {
                        None
                    };

                    if inv_quote_overflow_esc {
                        let mut ectx = EscalationCtx {
                            role_allocator: &mut role_allocator,
                            pairs_state: &mut pairs_state,
                            actor_handles: &actor_handles,
                            actor_ev_tx: &actor_ev_tx,
                            wal: &wal,
                            role_tx: &role_tx,
                            weights: &weights,
                            pair_keys: &pair_keys,
                            is_live,
                            startup_quarantined_orphan_ids: &startup_quarantined_orphan_ids,
                        };
                        if apply_quarantine_escalation(
                            &mut ectx,
                            &pk,
                            QuarantineReason::PrivateTradesAnomaly {
                                detail_code: "inv_quote_overflow",
                            },
                            upd.t_recv_mono_us,
                            upd.t_recv_epoch_ms,
                            None,
                            true,
                            false,
                            None,
                            None,
                            Some("inv_quote_overflow"),
                        )
                        .await
                        {
                            wal_fatal_io = true;
                        }
                        continue;
                    }

                    if let Some((sa_id, label, sym, d_qty)) = dust_alert_to_emit {
                        let _ = wal
                            .send_control(WalEvent {
                                mono_us: upd.t_recv_mono_us,
                                epoch_ms: upd.t_recv_epoch_ms,
                                sub_account_id: Some(sa_id.to_string()),
                                feed_label: Some(label),
                                record: ExecutionRecord::RiskEvent {
                                    kind: RiskEventKind::ResidualDust,
                                    symbol: Some(sym),
                                    sticky: false,
                                    severity: RiskSeverity::Warning,
                                    detail_redacted: "dust_below_min_order".to_string(),
                                    observed_value: Some(SignedDecimal::from_unsigned(d_qty)),
                                    threshold_value: None,
                                },
                            })
                            .await;
                    }
                    if let Some(ev) = decision_wal_opt {
                        let _ = wal.try_send_strategy_decision(ev);
                    }
                }
            }
            trade_opt = trade_rx.recv() => {
                if let Some((pk, tr)) = trade_opt
                    && let Some(st) = pairs_state.get(&pk)
                    && let Some(agg) = tr.aggressor_side
                {
                    let rtt_p95 = sub_accounts
                        .get(&st.sub_account_id)
                        .map(|r| r.rtt_p95_ms())
                        .unwrap_or(25.0);
                    let csnap = st.clock_est.snapshot(rtt_p95);
                    let _ = role_worker_tx.try_send(RoleWorkerMsg::PublicProxyTrade {
                        key: pk,
                        aggressor_side: agg,
                        price: tr.price,
                        quantity: tr.quantity,
                        trade_epoch_ms: tr.timestamp_ms,
                        clock_snap: csnap,
                    });
                }
            }
            _ = priv_trades_ticker.tick(), if is_live => {
                let now_us = origin.mono_us();
                let now_ms = current_epoch_ms();
                let keys: Vec<PairKey> = pairs_state
                    .iter()
                    .filter(|(_, s)| !s.sensor_only)
                    .map(|(k, _)| k.clone())
                    .collect();
                for pk in keys {
                    // B3 : vérifier terminal_deadline_ms, check_drain_timeout et complete_drain.
                    {
                        let mut ectx = EscalationCtx {
                            role_allocator: &mut role_allocator,
                            pairs_state: &mut pairs_state,
                            actor_handles: &actor_handles,
                            actor_ev_tx: &actor_ev_tx,
                            wal: &wal,
                            role_tx: &role_tx,
                            weights: &weights,
                            pair_keys: &pair_keys,
                            is_live,
                            startup_quarantined_orphan_ids: &startup_quarantined_orphan_ids,
                        };
                        if check_pair_drain_and_deadlines(
                            &mut ectx,
                            &pk,
                            &sub_accounts,
                            now_us,
                            now_ms,
                            &cfg,
                        )
                        .await
                        {
                            wal_fatal_io = true;
                        }
                    }

                    let sa_id_opt = pairs_state.get(&pk).map(|st| st.sub_account_id.clone());
                    let Some(sa_id) = sa_id_opt else {
                        continue;
                    };
                    let Some(rt) = sub_accounts.get(&sa_id).cloned() else {
                        continue;
                    };

                    // B4 & B5 : pipeline unique `ingest_private_trades_poll`.
                    let mut ectx = EscalationCtx {
                        role_allocator: &mut role_allocator,
                        pairs_state: &mut pairs_state,
                        actor_handles: &actor_handles,
                        actor_ev_tx: &actor_ev_tx,
                        wal: &wal,
                        role_tx: &role_tx,
                        weights: &weights,
                        pair_keys: &pair_keys,
                        is_live,
                        startup_quarantined_orphan_ids: &startup_quarantined_orphan_ids,
                    };
                    let out = ingest_private_trades_poll(
                        &mut ectx,
                        &pk,
                        &rt,
                        &mut post_snapshot_fills_by_sa,
                        &mut quote_delta_by_sa,
                        &mut drift_quote_by_sa,
                        &role_worker_tx,
                        &mut pending_worker_own_fills,
                        now_us,
                        now_ms,
                        &cfg,
                    )
                    .await;
                    if out.wal_fatal {
                        wal_fatal_io = true;
                    }
                    if let Some(st) = pairs_state.get_mut(&pk) {
                        st.replaced_v1
                            .prune_settled(rt.last_accepted_balance_send_mono_us());
                    }
                    // Après clôture voie (ii) ou fill `remaining_qty == 0`, vérifier si `Draining -> SensorOnly` est prêt.
                    let mut ectx = EscalationCtx {
                        role_allocator: &mut role_allocator,
                        pairs_state: &mut pairs_state,
                        actor_handles: &actor_handles,
                        actor_ev_tx: &actor_ev_tx,
                        wal: &wal,
                        role_tx: &role_tx,
                        weights: &weights,
                        pair_keys: &pair_keys,
                        is_live,
                        startup_quarantined_orphan_ids: &startup_quarantined_orphan_ids,
                    };
                    if check_pair_drain_and_deadlines(
                        &mut ectx,
                        &pk,
                        &sub_accounts,
                        origin.mono_us(),
                        current_epoch_ms(),
                        &cfg,
                    )
                    .await
                    {
                        wal_fatal_io = true;
                    }
                }
            }
            _ = reconcile_ticker.tick(), if is_live => {
                // Réconciliation périodique :
                // 1) Lookup autoritatif voie (i) sur slots Terminal et ReplacedV1 encore non confirmés
                // 2) Sortie condition (a) seule sur OrderState::Quarantined (B3)
                // 3) Encadrement REQ-RSK-010 via le pipeline unique ingest_private_trades_poll (B4/B7)
                // 4) Reprise auto non-sticky (I3)
                let now_us = origin.mono_us();
                let now_ms = current_epoch_ms();
                let sa_ids: Vec<SubAccountId> = sub_accounts.keys().cloned().collect();
                for sa_id in sa_ids {
                    let Some(rt) = sub_accounts.get(&sa_id).cloned() else {
                        continue;
                    };
                    let sa_pairs: Vec<PairKey> = pairs_state
                        .iter()
                        .filter(|(_, s)| !s.sensor_only && s.sub_account_id == sa_id)
                        .map(|(k, _)| k.clone())
                        .collect();
                    if sa_pairs.is_empty() {
                        continue;
                    }

                    // 1) Confirmations autoritatives voie (i) pour Terminal et ReplacedV1 + récupération
                    //    condition (a) seule pour OrderState::Quarantined (sans lever PairRole::Quarantined).
                    for pk in &sa_pairs {
                        let mut ectx = EscalationCtx {
                            role_allocator: &mut role_allocator,
                            pairs_state: &mut pairs_state,
                            actor_handles: &actor_handles,
                            actor_ev_tx: &actor_ev_tx,
                            wal: &wal,
                            role_tx: &role_tx,
                            weights: &weights,
                            pair_keys: &pair_keys,
                            is_live,
                            startup_quarantined_orphan_ids: &startup_quarantined_orphan_ids,
                        };
                        let rec_out = reconcile_terminal_and_quarantined_slots(
                            &mut ectx,
                            pk,
                            &rt,
                            now_us,
                            now_ms,
                            &cfg,
                        )
                        .await;
                        if rec_out.wal_fatal {
                            wal_fatal_io = true;
                        }
                        if rec_out.closed_any
                            && check_pair_drain_and_deadlines(
                                &mut ectx,
                                pk,
                                &sub_accounts,
                                origin.mono_us(),
                                current_epoch_ms(),
                                &cfg,
                            )
                            .await
                        {
                            wal_fatal_io = true;
                        }
                    }

                    // 2) Poll private_trades AVANT balances() (pipeline unique, vrai `truncated`).
                    let mut sa_truncated = false;
                    let mut pair_truncated_map: BTreeMap<PairKey, bool> = BTreeMap::new();
                    for pk in &sa_pairs {
                        let mut ectx = EscalationCtx {
                            role_allocator: &mut role_allocator,
                            pairs_state: &mut pairs_state,
                            actor_handles: &actor_handles,
                            actor_ev_tx: &actor_ev_tx,
                            wal: &wal,
                            role_tx: &role_tx,
                            weights: &weights,
                            pair_keys: &pair_keys,
                            is_live,
                            startup_quarantined_orphan_ids: &startup_quarantined_orphan_ids,
                        };
                        let pre = ingest_private_trades_poll(
                            &mut ectx,
                            pk,
                            &rt,
                            &mut post_snapshot_fills_by_sa,
                            &mut quote_delta_by_sa,
                            &mut drift_quote_by_sa,
                            &role_worker_tx,
                            &mut pending_worker_own_fills,
                            origin.mono_us(),
                            current_epoch_ms(),
                            &cfg,
                        )
                        .await;
                        if pre.wal_fatal {
                            wal_fatal_io = true;
                        }
                        if pre.truncated {
                            sa_truncated = true;
                        }
                        pair_truncated_map.insert(pk.clone(), pre.truncated);
                        if pre.closed_slot
                            && check_pair_drain_and_deadlines(
                                &mut ectx,
                                pk,
                                &sub_accounts,
                                origin.mono_us(),
                                current_epoch_ms(),
                                &cfg,
                            )
                            .await
                        {
                            wal_fatal_io = true;
                        }
                    }

                    // 3) balances() single-flight + suivi échec consécutif (I3).
                    let bal_snap = match rt.fetch_balances_fresh().await {
                        Ok(Some(snap)) => {
                            balances_failing_since_mono_us.remove(&sa_id);
                            snap
                        }
                        Ok(None) => {
                            // Rejet monotone d'un snapshot plus ancien : ne pas effacer l'état d'échec ni drift.
                            continue;
                        }
                        Err(read_err) => {
                            let err_now_us = origin.mono_us();
                            let err_now_ms = current_epoch_ms();
                            if let RuntimeReadError::Revx {
                                kind: revx_client::ErrorKind::Fatal,
                                shared_client_fatal,
                                ..
                            } = read_err
                            {
                                let first_pk = sa_pairs.first().cloned();
                                if let Some(fpk) = first_pk {
                                    let mut ectx = EscalationCtx {
                                        role_allocator: &mut role_allocator,
                                        pairs_state: &mut pairs_state,
                                        actor_handles: &actor_handles,
                                        actor_ev_tx: &actor_ev_tx,
                                        wal: &wal,
                                        role_tx: &role_tx,
                                        weights: &weights,
                                        pair_keys: &pair_keys,
                                        is_live,
                                        startup_quarantined_orphan_ids: &startup_quarantined_orphan_ids,
                                    };
                                    if apply_quarantine_escalation(
                                        &mut ectx,
                                        &fpk,
                                        QuarantineReason::FatalError {
                                            sub_account_wide: shared_client_fatal,
                                        },
                                        err_now_us,
                                        err_now_ms,
                                        None,
                                        false,
                                        false,
                                        None,
                                        None,
                                        None,
                                    )
                                    .await
                                    {
                                        wal_fatal_io = true;
                                    }
                                }
                            } else {
                                let since = *balances_failing_since_mono_us
                                    .entry(sa_id.clone())
                                    .or_insert(err_now_us);
                                if err_now_us.saturating_sub(since)
                                    >= cfg.reconcile_timeout_ms.saturating_mul(1_000)
                                    && let Some(fpk) = sa_pairs.first().cloned()
                                {
                                    let mut ectx = EscalationCtx {
                                        role_allocator: &mut role_allocator,
                                        pairs_state: &mut pairs_state,
                                        actor_handles: &actor_handles,
                                        actor_ev_tx: &actor_ev_tx,
                                        wal: &wal,
                                        role_tx: &role_tx,
                                        weights: &weights,
                                        pair_keys: &pair_keys,
                                        is_live,
                                        startup_quarantined_orphan_ids: &startup_quarantined_orphan_ids,
                                    };
                                    if apply_quarantine_escalation(
                                        &mut ectx,
                                        &fpk,
                                        QuarantineReason::PersistentTransportTimeout {
                                            sub_account_wide: true,
                                        },
                                        err_now_us,
                                        err_now_ms,
                                        None,
                                        false,
                                        false,
                                        None,
                                        None,
                                        None,
                                    )
                                    .await
                                    {
                                        wal_fatal_io = true;
                                    }
                                }
                            }
                            continue;
                        }
                    };
                    if let Some(fills) = post_snapshot_fills_by_sa.get_mut(&sa_id) {
                        engine_core::retain_fills_after_balance_snapshot(
                            fills,
                            bal_snap.t_send_mono_us,
                        );
                    }

                    // 4) Poll private_trades APRES balances() (pipeline unique, vrai `truncated`).
                    for pk in &sa_pairs {
                        let mut ectx = EscalationCtx {
                            role_allocator: &mut role_allocator,
                            pairs_state: &mut pairs_state,
                            actor_handles: &actor_handles,
                            actor_ev_tx: &actor_ev_tx,
                            wal: &wal,
                            role_tx: &role_tx,
                            weights: &weights,
                            pair_keys: &pair_keys,
                            is_live,
                            startup_quarantined_orphan_ids: &startup_quarantined_orphan_ids,
                        };
                        let post = ingest_private_trades_poll(
                            &mut ectx,
                            pk,
                            &rt,
                            &mut post_snapshot_fills_by_sa,
                            &mut quote_delta_by_sa,
                            &mut drift_quote_by_sa,
                            &role_worker_tx,
                            &mut pending_worker_own_fills,
                            origin.mono_us(),
                            current_epoch_ms(),
                            &cfg,
                        )
                        .await;
                        if post.wal_fatal {
                            wal_fatal_io = true;
                        }
                        if post.truncated {
                            sa_truncated = true;
                        }
                        let prev_trunc = pair_truncated_map.get(pk).copied().unwrap_or(false);
                        pair_truncated_map.insert(pk.clone(), prev_trunc || post.truncated);
                        if post.closed_slot
                            && check_pair_drain_and_deadlines(
                                &mut ectx,
                                pk,
                                &sub_accounts,
                                origin.mono_us(),
                                current_epoch_ms(),
                                &cfg,
                            )
                            .await
                        {
                            wal_fatal_io = true;
                        }
                        if let Some(st) = pairs_state.get_mut(pk) {
                            st.paused_insufficient_funds = (false, false);
                            st.replaced_v1
                                .prune_settled(rt.last_accepted_balance_send_mono_us());
                        }
                    }

                    // 5) Vérifier drift_base (scope paire) et drift_quote (scope sub-account) avec vrai `truncated` (B7).
                    let eval_now_us = origin.mono_us();
                    let eval_now_ms = current_epoch_ms();
                    let mut sa_in_flight = false;
                    let mut sa_unconf_term = false;
                    let mut pair_mids_and_tols = Vec::new();
                    let mut drift_base_escalations: Vec<(PairKey, Option<FixedDecimal>)> =
                        Vec::new();
                    for pk in &sa_pairs {
                        if let Some(st) = pairs_state.get_mut(pk) {
                            let has_if = st.bid_slot.is_in_flight() || st.ask_slot.is_in_flight();
                            let has_ut = matches!(st.bid_slot.state(), OrderState::Terminal { .. })
                                || matches!(st.ask_slot.state(), OrderState::Terminal { .. });
                            let pair_trunc = pair_truncated_map.get(pk).copied().unwrap_or(false);
                            sa_in_flight |= has_if;
                            sa_unconf_term |= has_ut;
                            pair_mids_and_tols.push((st.last_valid_mid, cfg.inv_drift_tolerance_base));

                            let base_bal = bal_snap
                                .by_currency
                                .get(&st.symbol.base().to_ascii_uppercase())
                                .map(|b| b.total)
                                .unwrap_or(FixedDecimal::ZERO);
                            let base_baseline = baseline_base_by_pair
                                .get(pk)
                                .copied()
                                .unwrap_or(FixedDecimal::ZERO);
                            let drift_base_res: Result<FixedDecimal, domain::DomainError> = (|| {
                                let expected_base = SignedDecimal::from_unsigned(base_baseline)
                                    .checked_add(st.wap.inv_base)?;
                                let diff = SignedDecimal::from_unsigned(base_bal)
                                    .checked_sub(expected_base)?;
                                Ok(diff.abs().magnitude())
                            })();
                            let (drift_base_abs_opt, verdict) = match drift_base_res {
                                Ok(drift_abs) => (
                                    Some(drift_abs),
                                    check_drift_base_tolerance(
                                        drift_abs,
                                        st.last_valid_mid,
                                        cfg.inv_drift_tolerance_base,
                                        cfg.inv_drift_tolerance_quote,
                                    ),
                                ),
                                Err(_) => (None, DriftToleranceVerdict::Exceeded),
                            };
                            let dec = st.drift_base.evaluate(
                                verdict,
                                has_if,
                                has_ut,
                                pair_trunc,
                                eval_now_us,
                                &cfg,
                            );
                            match dec {
                                DriftCheckDecision::Healthy { .. } => {
                                    st.last_drift_base_ok = true;
                                }
                                DriftCheckDecision::Confirming { .. }
                                | DriftCheckDecision::Suspended { .. } => {
                                    st.last_drift_base_ok = false;
                                }
                                DriftCheckDecision::Quarantine { .. } => {
                                    st.last_drift_base_ok = false;
                                    drift_base_escalations.push((pk.clone(), drift_base_abs_opt));
                                }
                            }
                        }
                    }
                    for (pk, drift_abs_opt) in drift_base_escalations {
                        let mut ectx = EscalationCtx {
                            role_allocator: &mut role_allocator,
                            pairs_state: &mut pairs_state,
                            actor_handles: &actor_handles,
                            actor_ev_tx: &actor_ev_tx,
                            wal: &wal,
                            role_tx: &role_tx,
                            weights: &weights,
                            pair_keys: &pair_keys,
                            is_live,
                            startup_quarantined_orphan_ids: &startup_quarantined_orphan_ids,
                        };
                        if apply_quarantine_escalation(
                            &mut ectx,
                            &pk,
                            QuarantineReason::InventoryDriftBase,
                            eval_now_us,
                            eval_now_ms,
                            None,
                            false,
                            false,
                            drift_abs_opt.map(SignedDecimal::from_unsigned),
                            Some(SignedDecimal::from_unsigned(cfg.inv_drift_tolerance_base)),
                            if drift_abs_opt.is_none() {
                                Some("drift_base_overflow")
                            } else {
                                None
                            },
                        )
                        .await
                        {
                            wal_fatal_io = true;
                        }
                    }

                    if let Some(ref q_ccy) = quote_currency {
                        let actual_q = bal_snap
                            .by_currency
                            .get(&q_ccy.to_ascii_uppercase())
                            .map(|b| b.total)
                            .unwrap_or(FixedDecimal::ZERO);
                        let baseline_q = baseline_quote_by_sa
                            .get(&sa_id)
                            .copied()
                            .unwrap_or(FixedDecimal::ZERO);
                        let drift_q_res: Result<FixedDecimal, domain::DomainError> = (|| {
                            let delta_q = quote_delta_by_sa
                                .get(&sa_id)
                                .copied()
                                .unwrap_or(SignedDecimal::ZERO);
                            let expected_q =
                                SignedDecimal::from_unsigned(baseline_q).checked_add(delta_q)?;
                            let diff = SignedDecimal::from_unsigned(actual_q)
                                .checked_sub(expected_q)?;
                            Ok(diff.abs().magnitude())
                        })();
                        let (drift_q_abs_opt, verdict) = match drift_q_res {
                            Ok(drift_q_abs) => {
                                let ok = check_drift_quote_tolerance(
                                    drift_q_abs,
                                    &pair_mids_and_tols,
                                    cfg.inv_drift_tolerance_quote,
                                );
                                (
                                    Some(drift_q_abs),
                                    if ok {
                                        DriftToleranceVerdict::InTolerance
                                    } else {
                                        DriftToleranceVerdict::Exceeded
                                    },
                                )
                            }
                            Err(_) => (None, DriftToleranceVerdict::Exceeded),
                        };
                        let mut trigger_quote_drift = false;
                        if let Some(dm) = drift_quote_by_sa.get_mut(&sa_id) {
                            match dm.evaluate(
                                verdict,
                                sa_in_flight,
                                sa_unconf_term,
                                sa_truncated,
                                eval_now_us,
                                &cfg,
                            ) {
                                DriftCheckDecision::Healthy { .. } => {
                                    last_drift_quote_ok_by_sa.insert(sa_id.clone(), true);
                                }
                                DriftCheckDecision::Confirming { .. }
                                | DriftCheckDecision::Suspended { .. } => {
                                    last_drift_quote_ok_by_sa.insert(sa_id.clone(), false);
                                }
                                DriftCheckDecision::Quarantine { .. } => {
                                    last_drift_quote_ok_by_sa.insert(sa_id.clone(), false);
                                    trigger_quote_drift = true;
                                }
                            }
                        }
                        if trigger_quote_drift && let Some(first_pk) = sa_pairs.first() {
                            let mut ectx = EscalationCtx {
                                role_allocator: &mut role_allocator,
                                pairs_state: &mut pairs_state,
                                actor_handles: &actor_handles,
                                actor_ev_tx: &actor_ev_tx,
                                wal: &wal,
                                role_tx: &role_tx,
                                weights: &weights,
                                pair_keys: &pair_keys,
                                is_live,
                                startup_quarantined_orphan_ids: &startup_quarantined_orphan_ids,
                            };
                            if apply_quarantine_escalation(
                                &mut ectx,
                                first_pk,
                                QuarantineReason::InventoryDriftQuote,
                                eval_now_us,
                                eval_now_ms,
                                None,
                                false,
                                false,
                                drift_q_abs_opt.map(SignedDecimal::from_unsigned),
                                Some(SignedDecimal::from_unsigned(cfg.inv_drift_tolerance_quote)),
                                if drift_q_abs_opt.is_none() {
                                    Some("drift_quote_overflow")
                                } else {
                                    None
                                },
                            )
                            .await
                            {
                                wal_fatal_io = true;
                            }
                        }
                    }

                    // 6) Tentative de reprise auto pour quarantaines NON-STICKY uniquement (REQ-ROL-008, I3).
                    let quote_bal_ok = last_drift_quote_ok_by_sa
                        .get(&sa_id)
                        .copied()
                        .unwrap_or(false);
                    let mut role_recovered = false;
                    for pk in &sa_pairs {
                        if role_allocator.is_sticky_quarantined(pk) {
                            continue;
                        }
                        let pair_trunc = pair_truncated_map.get(pk).copied().unwrap_or(false);
                        let exchange_reconciled = is_exchange_reconciled_for_auto_recovery(
                            pairs_state.get(pk),
                            pair_trunc,
                            sa_in_flight,
                            sa_unconf_term,
                            sa_truncated,
                            quote_bal_ok,
                        );
                        let health_ok = !rt.is_rtt_tripped()
                            && !rt.is_quote_paused_by_429()
                            && !balances_failing_since_mono_us.contains_key(&sa_id);
                        if let QuarantineRecoveryOutcome::RecoveredToSensorOnly {
                            reset_consecutive_rejects,
                        } = role_allocator.try_auto_recover_quarantine(
                            pk,
                            exchange_reconciled,
                            health_ok,
                            eval_now_us,
                            &cfg,
                        ) {
                            role_recovered = true;
                            if reset_consecutive_rejects {
                                rt.reset_consecutive_rejects(&pk.symbol);
                            }
                            let _ = wal
                                .send_control(WalEvent {
                                    mono_us: eval_now_us,
                                    epoch_ms: eval_now_ms,
                                    sub_account_id: Some(sa_id.to_string()),
                                    feed_label: pairs_state.get(pk).map(|s| s.label.clone()),
                                    record: ExecutionRecord::RiskEvent {
                                        kind: RiskEventKind::StateChange,
                                        symbol: Some(pk.symbol.clone()),
                                        sticky: false,
                                        severity: RiskSeverity::Info,
                                        detail_redacted: "quarantine_auto_recovered".to_string(),
                                        observed_value: None,
                                        threshold_value: None,
                                    },
                                })
                                .await;
                        }
                    }
                    if role_recovered {
                        let snap_rec = role_allocator.build_snapshot(
                            RoleSnapshotSource::LiveUpdate,
                            eval_now_ms,
                            eval_now_us,
                            weights.to_btree_map(),
                        );
                        if wal
                            .send_control(WalEvent {
                                mono_us: eval_now_us,
                                epoch_ms: eval_now_ms,
                                sub_account_id: None,
                                feed_label: None,
                                record: snap_rec,
                            })
                            .await
                            .is_err()
                        {
                            wal_fatal_io = true;
                        }
                        let _ = role_tx.send(build_shared_role_snap(
                            &role_allocator,
                            &weights,
                            &pair_keys,
                        ));
                    }
                }
            }
            _ = role_ticker.tick() => {
                // I2 : zéro clone de ring sur la boucle chaude ! Envoi d'une simple commande scalaire
                // au worker dédié `RoleAllocator` qui possède `W_lead` et `W_markout`.
                let now_us = origin.mono_us();
                let now_ms = current_epoch_ms();
                let pair_meta: Vec<(PairKey, TradingPair, ClockAlignment, bool)> = pairs_state
                    .iter()
                    .map(|(pk, st)| {
                        let rtt_p95 = sub_accounts
                            .get(&st.sub_account_id)
                            .map(|r| r.rtt_p95_ms())
                            .unwrap_or(25.0);
                        let csnap = st.clock_est.snapshot(rtt_p95);
                        (
                            pk.clone(),
                            st.symbol.clone(),
                            csnap.alignment(),
                            st.rules.status == PairStatus::Active,
                        )
                    })
                    .collect();
                let _ = role_worker_tx.try_send(RoleWorkerMsg::Evaluate {
                    now_ms,
                    now_us,
                    pair_meta,
                });
            }
        }
    }

    // -----------------------------------------------------------------------
    // Arrêt propre vérifié (`REQ-EXE-010`, N2 : deadline calculée dès le début
    // de l'arrêt global, incluant l'attente bornée des tâches).
    // -----------------------------------------------------------------------
    let shutdown_deadline =
        tokio::time::Instant::now() + Duration::from_secs(cfg.shutdown_cancel_timeout_secs);
    let _ = shutdown_tx.send(Some(shutdown_reason));
    drop(actor_handles);
    drop(role_worker_tx);

    let _ = tokio::time::timeout_at(shutdown_deadline, async {
        while actor_tasks.join_next().await.is_some() {}
    })
    .await;
    actor_tasks.abort_all();

    let _ = tokio::time::timeout_at(shutdown_deadline, async {
        while bg_tasks.join_next().await.is_some() {}
    })
    .await;
    bg_tasks.abort_all();

    let _ = tokio::time::timeout_at(shutdown_deadline, role_worker_done_rx).await;

    let tracked_by_sa = extract_tracked_open_venue_ids(&pairs_state);
    let (residual_open_orders_count, fatal_feeds_count) = run_verified_shutdown_with_deadline(
        shutdown_reason,
        &cfg,
        &sub_accounts,
        &sinks,
        &feeds,
        tracked_by_sa,
        &startup_quarantined_orphan_ids,
        is_live,
        ctx.args.cancel_all_on_shutdown_fallback,
        ctx.args.allow_killswitch_cancel_all,
        shutdown_deadline,
    )
    .await;

    let mut error_counts = ExecErrorCountSummary::default();
    let mut reject_by_status: BTreeMap<String, u64> = BTreeMap::new();
    let mut rate_limit_429_count = 0u64;
    let mut total_retry_after_ms = 0u64;
    let mut reconciled_ambiguous_count = 0u64;
    let mut reconciled_transient_count = 0u64;
    let mut pagination_truncated_count = 0u64;
    let mut residual_dust_count = 0u64;

    for rt in sub_accounts.values() {
        error_counts.fatal = error_counts
            .fatal
            .saturating_add(rt.metrics.fatal_count.load(Ordering::Relaxed));
        let rl = rt.metrics.rate_limit_429_count.load(Ordering::Relaxed);
        error_counts.rate_limited = error_counts.rate_limited.saturating_add(rl);
        rate_limit_429_count = rate_limit_429_count.saturating_add(rl);
        total_retry_after_ms = total_retry_after_ms
            .saturating_add(rt.metrics.total_retry_after_ms.load(Ordering::Relaxed));
        error_counts.transient = error_counts
            .transient
            .saturating_add(rt.metrics.transient_count.load(Ordering::Relaxed));
        error_counts.ambiguous_execution = error_counts
            .ambiguous_execution
            .saturating_add(rt.metrics.ambiguous_execution_count.load(Ordering::Relaxed));
        error_counts.order_rejected = error_counts
            .order_rejected
            .saturating_add(rt.metrics.order_rejected_count.load(Ordering::Relaxed));
        error_counts.invalid_request = error_counts
            .invalid_request
            .saturating_add(rt.metrics.invalid_request_count.load(Ordering::Relaxed));
        let trunc = rt
            .metrics
            .pagination_truncated_count
            .load(Ordering::Relaxed);
        error_counts.pagination_truncated = error_counts.pagination_truncated.saturating_add(trunc);
        pagination_truncated_count = pagination_truncated_count.saturating_add(trunc);
        reconciled_ambiguous_count = reconciled_ambiguous_count.saturating_add(
            rt.metrics
                .reconciled_ambiguous_count
                .load(Ordering::Relaxed),
        );
        reconciled_transient_count = reconciled_transient_count.saturating_add(
            rt.metrics
                .reconciled_transient_count
                .load(Ordering::Relaxed),
        );
        residual_dust_count = residual_dust_count
            .saturating_add(rt.metrics.residual_dust_count.load(Ordering::Relaxed));
        for (k, v) in rt.metrics.reject_counts_snapshot() {
            let e = reject_by_status.entry(k).or_insert(0);
            *e = e.saturating_add(v);
        }
    }

    let lat_summary = latency_samples
        .lock()
        .map(|v| summarize_latencies_us(&v))
        .unwrap_or_default();
    let role_counts = count_roles(&role_allocator, &feeds, false);

    let end_event = WalEvent {
        mono_us: origin.mono_us(),
        epoch_ms: current_epoch_ms(),
        sub_account_id: None,
        feed_label: None,
        record: ExecutionRecord::EngineEnd {
            ended_epoch_ms: current_epoch_ms(),
            shutdown_reason,
            total_records: 0,
            dropped_records: wal.dropped_records(),
            fatal_feeds_count,
            kill_switch_triggered,
            writer_io_error: false,
            residual_open_orders_count,
            role_counts: role_counts.clone(),
            shield_tier1_count: total_shield_t1,
            shield_tier2_cancels: total_shield_t2,
            reject_counts_by_status: reject_by_status.clone(),
            rate_limit_429_count,
            total_retry_after_ms,
            reconciled_ambiguous_count,
            reconciled_transient_count,
            pagination_truncated_count,
            residual_dust_count,
            decision_to_send_latency_us: lat_summary,
            error_counts,
        },
    };
    let wal_out: WalOutcome = wal
        .finish(Some(end_event))
        .await
        .map_err(|e| RuntimeError::Wal(e.to_string()))?;
    let _ = ctx.wal_handle.await;

    Ok(EngineRunSummary {
        session_id: ctx.session_id,
        mode: if is_live {
            EngineMode::LiveMicro
        } else {
            EngineMode::DryRun
        },
        shutdown_reason,
        total_records: wal_out.total_records,
        dropped_records: wal_out.dropped_records,
        fatal_feeds_count,
        kill_switch_triggered,
        writer_io_error: wal_out.io_error,
        residual_open_orders_count,
        role_counts,
        shield_tier1_count: total_shield_t1,
        shield_tier2_cancels: total_shield_t2,
        reject_counts_by_status: reject_by_status,
        rate_limit_429_count,
        total_retry_after_ms,
        reconciled_ambiguous_count,
        reconciled_transient_count,
        pagination_truncated_count,
        residual_dust_count,
        decision_to_send_latency_us: lat_summary,
        error_counts,
        cleared_latches: ctx.cleared_latches.len(),
        startup_orphan_latches: ctx.newly_latched_startup_orphans.len(),
    })
}

/// Compteur global strictement monotone pour `local_order_seq >= 1`.
static LOCAL_ORDER_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

const MAX_PENDING_WORKER_OWN_FILLS: usize = 1_024;

#[inline]
fn next_local_order_seq() -> u64 {
    LOCAL_ORDER_SEQ.fetch_add(1, Ordering::Relaxed)
}

#[inline]
fn side_to_idx(side: ExecOrderSide) -> usize {
    match side {
        ExecOrderSide::Buy => 0,
        ExecOrderSide::Sell => 1,
    }
}

#[inline]
fn opposite_side(side: ExecOrderSide) -> ExecOrderSide {
    match side {
        ExecOrderSide::Buy => ExecOrderSide::Sell,
        ExecOrderSide::Sell => ExecOrderSide::Buy,
    }
}

/// Jitter déterministe borné `[0, max_jitter_ms]` via SplitMix64 (zéro flottant).
#[inline]
fn det_jitter_ms(seed: u64, max_jitter_ms: u64) -> u64 {
    if max_jitter_ms == 0 {
        return 0;
    }
    let mut z = seed.wrapping_add(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^= z >> 31;
    z % (max_jitter_ms.saturating_add(1))
}

#[inline]
fn version_to_reservation(v: &OrderVersion) -> ReservationVersion {
    ReservationVersion {
        side: v.side,
        price: v.price,
        remaining_base: v.remaining_qty,
        fee_quote_reserved: v.fee_quote_reserved,
        t_ack_mono_us: v.t_ack_mono_us,
    }
}

fn build_shared_role_snap(
    alloc: &RoleAllocator,
    w: &WeightMatrix,
    pair_keys: &[PairKey],
) -> Arc<SharedRoleSnapshot> {
    let mut states = BTreeMap::new();
    let mut sticky_flags = BTreeMap::new();
    for pk in pair_keys {
        states.insert(
            pk.clone(),
            alloc.state(pk).unwrap_or(PairRoleState::SensorOnly),
        );
        sticky_flags.insert(pk.clone(), alloc.is_sticky_quarantined(pk));
    }
    Arc::new(SharedRoleSnapshot {
        version: alloc.current_snapshot_version(),
        states,
        sticky_flags,
        weights: w.clone(),
    })
}

/// Messages scalaires envoyés sans clone de ring vers le worker `RoleAllocator` (I2).
enum RoleWorkerMsg {
    LeadSample {
        symbol: TradingPair,
        sample: LeadSample,
    },
    BookForMarkout {
        key: PairKey,
        t_send_epoch_ms: u64,
        t_recv_epoch_ms: u64,
        t_recv_mono_us: u64,
        venue_ts_ms: Option<u64>,
        distinct: bool,
        valid_mid: Option<FixedDecimal>,
        rtt_p95_ms: f64,
    },
    PublicProxyTrade {
        key: PairKey,
        aggressor_side: ExecOrderSide,
        price: FixedDecimal,
        quantity: FixedDecimal,
        trade_epoch_ms: u64,
        clock_snap: engine_core::ClockSnapshot,
    },
    OwnFill {
        key: PairKey,
        client_order_id: Option<String>,
        trade_id: Option<String>,
        side: ExecOrderSide,
        fill_price: FixedDecimal,
        fill_qty: FixedDecimal,
        trade_epoch_ms: u64,
        pre_mono_us: u64,
        clock_alignment: ClockAlignment,
    },
    Evaluate {
        now_ms: u64,
        now_us: u64,
        pair_meta: Vec<(PairKey, TradingPair, ClockAlignment, bool)>,
    },
}

/// Démarre le thread dédié `RoleAllocator` propriétaire exclusif des grands rings
/// `W_lead` (`108_001` éch.) et `W_markout` (`200_000` éch.) (I2 : zéro clone multi-Mo).
fn spawn_role_worker(
    mut lead_rings: BTreeMap<TradingPair, FixedRing<LeadSample>>,
    mut markout_trackers: BTreeMap<PairKey, PairMarkoutTracker>,
    mut clock_ests: BTreeMap<PairKey, LiveClockEstimator>,
    mut weights: WeightMatrix,
    cfg: EngineConfig,
    eval_res_tx: mpsc::Sender<RoleEvalCompleted>,
) -> Result<(mpsc::Sender<RoleWorkerMsg>, oneshot::Receiver<()>), RuntimeError> {
    let (tx, mut rx) = mpsc::channel::<RoleWorkerMsg>(ROLE_WORKER_CHANNEL_CAPACITY);
    let (done_tx, done_rx) = oneshot::channel();
    std::thread::Builder::new()
        .name("role-worker".to_string())
        .spawn(move || {
            while let Some(msg) = rx.blocking_recv() {
                match msg {
                    RoleWorkerMsg::LeadSample { symbol, sample } => {
                        if let Some(ring) = lead_rings.get_mut(&symbol) {
                            ring.push(sample);
                        }
                    }
                    RoleWorkerMsg::BookForMarkout {
                        key,
                        t_send_epoch_ms,
                        t_recv_epoch_ms,
                        t_recv_mono_us,
                        venue_ts_ms,
                        distinct,
                        valid_mid,
                        rtt_p95_ms,
                    } => {
                        if let Some(cest) = clock_ests.get_mut(&key) {
                            let _ = cest.observe_book_sample(
                                t_send_epoch_ms,
                                t_recv_epoch_ms,
                                t_recv_mono_us,
                                venue_ts_ms,
                                distinct,
                            );
                            let csnap = cest.snapshot(rtt_p95_ms);
                            if let Some(mt) = markout_trackers.get_mut(&key) {
                                if let Some(mid) = valid_mid {
                                    mt.record_valid_book(
                                        mid,
                                        t_recv_epoch_ms,
                                        t_recv_mono_us,
                                        venue_ts_ms,
                                        &csnap,
                                    );
                                }
                                let aligned = csnap
                                    .align_epoch_ms_f64(t_recv_epoch_ms)
                                    .map(|v| v.max(0.0) as u64)
                                    .unwrap_or(t_recv_epoch_ms);
                                let _ = mt.mature(aligned, cest, &csnap);
                            }
                        }
                    }
                    RoleWorkerMsg::PublicProxyTrade {
                        key,
                        aggressor_side,
                        price,
                        quantity,
                        trade_epoch_ms,
                        clock_snap,
                    } => {
                        if let Some(mt) = markout_trackers.get_mut(&key) {
                            let _ = mt.schedule_public_proxy_trade(
                                aggressor_side,
                                price,
                                quantity,
                                trade_epoch_ms,
                                &clock_snap,
                            );
                        }
                    }
                    RoleWorkerMsg::OwnFill {
                        key,
                        client_order_id,
                        trade_id,
                        side,
                        fill_price,
                        fill_qty,
                        trade_epoch_ms,
                        pre_mono_us,
                        clock_alignment,
                    } => {
                        if let Some(mt) = markout_trackers.get_mut(&key) {
                            let _ = mt.schedule_own_fill(
                                client_order_id,
                                trade_id,
                                side,
                                fill_price,
                                fill_qty,
                                trade_epoch_ms,
                                pre_mono_us,
                                clock_alignment,
                            );
                        }
                    }
                    RoleWorkerMsg::Evaluate {
                        now_ms,
                        now_us,
                        pair_meta,
                    } => {
                        let ring_refs: BTreeMap<TradingPair, &FixedRing<LeadSample>> =
                            lead_rings.iter().map(|(k, v)| (k.clone(), v)).collect();
                        let _ = weights.update_from_rings(&ring_refs, &cfg);
                        let mut eval_inputs = Vec::with_capacity(pair_meta.len());
                        for (pk, sym, clock_alignment, pair_active) in pair_meta {
                            if let Some(mt) = markout_trackers.get(&pk) {
                                let markout = compute_role_markout_summary(
                                    mt.public_ring(),
                                    mt.own_ring(),
                                    now_ms,
                                    &cfg,
                                );
                                eval_inputs.push((
                                    pk,
                                    RoleEvalInput {
                                        markout,
                                        weights_stale: weights.is_weights_stale(&sym),
                                        has_active_lead: weights
                                            .has_active_lead(&sym, cfg.w_zero_eps),
                                        clock_alignment,
                                        pair_active,
                                        now_epoch_ms: now_ms,
                                        now_mono_us: now_us,
                                    },
                                ));
                            }
                        }
                        if eval_res_tx
                            .blocking_send(RoleEvalCompleted {
                                now_ms,
                                now_us,
                                weights: weights.clone(),
                                eval_inputs,
                            })
                            .is_err()
                        {
                            break;
                        }
                    }
                }
            }
            let _ = done_tx.send(());
        })
        .map_err(|e| RuntimeError::WorkerSpawnFailed(e.kind().to_string()))?;
    Ok((tx, done_rx))
}

fn flush_pending_worker_own_fills(
    tx: &mpsc::Sender<RoleWorkerMsg>,
    pending: &mut std::collections::VecDeque<RoleWorkerMsg>,
) {
    while let Some(msg) = pending.pop_front() {
        match tx.try_send(msg) {
            Ok(()) => {}
            Err(mpsc::error::TrySendError::Full(returned)) => {
                pending.push_front(returned);
                break;
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                pending.clear();
                break;
            }
        }
    }
}

fn enqueue_worker_own_fill(
    tx: &mpsc::Sender<RoleWorkerMsg>,
    pending: &mut std::collections::VecDeque<RoleWorkerMsg>,
    msg: RoleWorkerMsg,
) {
    if !pending.is_empty() {
        if pending.len() < MAX_PENDING_WORKER_OWN_FILLS {
            pending.push_back(msg);
        }
        flush_pending_worker_own_fills(tx, pending);
        return;
    }
    match tx.try_send(msg) {
        Ok(()) => {}
        Err(mpsc::error::TrySendError::Full(returned)) => {
            if pending.len() < MAX_PENDING_WORKER_OWN_FILLS {
                pending.push_back(returned);
            }
        }
        Err(mpsc::error::TrySendError::Closed(_)) => {}
    }
}

fn schedule_ambiguous_slot(
    st: &mut PairRuntimeState,
    side_idx: usize,
    now_us: u64,
    from_transient: bool,
) {
    if let (Some(bo), Some(next_due), Some(trans)) = (
        st.amb_backoff_ms.get_mut(side_idx),
        st.next_amb_reconcile_mono_us.get_mut(side_idx),
        st.amb_from_transient.get_mut(side_idx),
    ) {
        *bo = AMB_BACKOFF_INITIAL_MS;
        *next_due = Some(now_us.saturating_add(AMB_BACKOFF_INITIAL_MS.saturating_mul(1_000)));
        *trans = from_transient;
    }
}

fn clear_ambiguous_schedule(st: &mut PairRuntimeState, side_idx: usize) {
    if let (Some(bo), Some(next_due), Some(trans), Some(v1c)) = (
        st.amb_backoff_ms.get_mut(side_idx),
        st.next_amb_reconcile_mono_us.get_mut(side_idx),
        st.amb_from_transient.get_mut(side_idx),
        st.pending_replace_v1_closed_mono_us.get_mut(side_idx),
    ) {
        *bo = AMB_BACKOFF_INITIAL_MS;
        *next_due = None;
        *trans = false;
        *v1c = None;
    }
}

fn compute_next_ambiguous_deadline(
    pairs_state: &BTreeMap<PairKey, PairRuntimeState>,
    sub_accounts: &BTreeMap<SubAccountId, Arc<SubAccountRuntime>>,
    now_us: u64,
) -> Option<u64> {
    let mut best: Option<u64> = None;
    for st in pairs_state.values() {
        let cd_rem = sub_accounts
            .get(&st.sub_account_id)
            .map(|rt| rt.cooldown_remaining_us(now_us))
            .unwrap_or(0);
        for (slot, idx) in [(&st.bid_slot, 0usize), (&st.ask_slot, 1usize)] {
            if let OrderState::Ambiguous {
                started_mono_us, ..
            } = slot.state()
            {
                let due = st
                    .next_amb_reconcile_mono_us
                    .get(idx)
                    .copied()
                    .flatten()
                    .unwrap_or_else(|| {
                        started_mono_us.saturating_add(AMB_BACKOFF_INITIAL_MS.saturating_mul(1_000))
                    });
                let eff_due = if cd_rem > 0 {
                    due.max(now_us.saturating_add(cd_rem))
                } else {
                    due
                };
                best = Some(best.map_or(eff_due, |prev| prev.min(eff_due)));
            }
        }
    }
    best
}

fn collect_due_ambiguous_slots(
    pairs_state: &BTreeMap<PairKey, PairRuntimeState>,
    sub_accounts: &BTreeMap<SubAccountId, Arc<SubAccountRuntime>>,
    now_us: u64,
) -> Vec<(PairKey, ExecOrderSide, AmbiguousOrigin, u64, u64)> {
    let mut due_list = Vec::new();
    for (pk, st) in pairs_state {
        let cd_rem = sub_accounts
            .get(&st.sub_account_id)
            .map(|rt| rt.cooldown_remaining_us(now_us))
            .unwrap_or(0);
        if cd_rem > 0 {
            continue;
        }
        for (slot, side, idx) in [
            (&st.bid_slot, ExecOrderSide::Buy, 0usize),
            (&st.ask_slot, ExecOrderSide::Sell, 1usize),
        ] {
            if let OrderState::Ambiguous {
                origin,
                started_mono_us,
                intent_ts_ms,
                ..
            } = slot.state()
            {
                let due = st
                    .next_amb_reconcile_mono_us
                    .get(idx)
                    .copied()
                    .flatten()
                    .unwrap_or_else(|| {
                        started_mono_us.saturating_add(AMB_BACKOFF_INITIAL_MS.saturating_mul(1_000))
                    });
                if due <= now_us {
                    due_list.push((
                        pk.clone(),
                        side,
                        origin.clone(),
                        *started_mono_us,
                        *intent_ts_ms,
                    ));
                }
            }
        }
    }
    due_list
}

struct EscalationCtx<'a> {
    role_allocator: &'a mut RoleAllocator,
    pairs_state: &'a mut BTreeMap<PairKey, PairRuntimeState>,
    actor_handles: &'a BTreeMap<SubAccountId, SubAccountActorHandle>,
    actor_ev_tx: &'a mpsc::Sender<SlotActorFeedback>,
    wal: &'a crate::wal::WalHandles,
    role_tx: &'a watch::Sender<Arc<SharedRoleSnapshot>>,
    weights: &'a WeightMatrix,
    pair_keys: &'a [PairKey],
    is_live: bool,
    startup_quarantined_orphan_ids: &'a BTreeMap<SubAccountId, BTreeSet<String>>,
}

#[inline]
fn is_protected_orphan_vid(vid: &str, protected_orphan_vids: Option<&BTreeSet<String>>) -> bool {
    protected_orphan_vids.is_some_and(|ids| ids.contains(vid))
}

/// Vérifie que les deux slots d'une paire sont strictement `OrderState::Idle` et que tous les
/// ordres `V1` remplacés ont une clôture confirmée (`confirmed_closed_mono_us.is_some()`, Nit 1).
fn is_pair_slots_reconciled_idle(st: &PairRuntimeState) -> bool {
    matches!(st.bid_slot.state(), OrderState::Idle)
        && matches!(st.ask_slot.state(), OrderState::Idle)
        && st
            .replaced_v1
            .entries()
            .iter()
            .all(|r| r.confirmed_closed_mono_us.is_some())
}

/// Condition `(a) exchange_reconciled` stricte avant toute reprise automatique non-sticky
/// `Quarantined -> SensorOnly` (`REQ-ROL-008`, Important #1 + Nit 1).
fn is_exchange_reconciled_for_auto_recovery(
    st_opt: Option<&PairRuntimeState>,
    pair_trunc: bool,
    sa_in_flight: bool,
    sa_unconf_term: bool,
    sa_truncated: bool,
    quote_bal_ok: bool,
) -> bool {
    let Some(st) = st_opt else {
        return false;
    };
    is_pair_slots_reconciled_idle(st)
        && st.last_drift_base_ok
        && !pair_trunc
        && !sa_in_flight
        && !sa_unconf_term
        && !sa_truncated
        && quote_bal_ok
}

/// Traite `ActorOrderOutcome::Accepted` sur `PendingPlace`/`PendingReplace` et déclenche
/// immédiatement un `DELETE` suivi (ou quarantaine slot) si la paire n'est plus en
/// `Quoting | Draining` (`REQ-ROL-004`, `REQ-ROL-008`, `REQ-EXE-007`).
#[allow(clippy::too_many_arguments)]
fn handle_actor_order_accepted(
    st: &mut PairRuntimeState,
    side: ExecOrderSide,
    receipt: &OrderReceipt,
    t_ack_mono_us: u64,
    role_state: Option<PairRoleState>,
    handle_opt: Option<&SubAccountActorHandle>,
    actor_ev_tx: &mpsc::Sender<SlotActorFeedback>,
    protected_orphan_vids: Option<&BTreeSet<String>>,
    now_us: u64,
    now_ms: u64,
) -> Option<(QuarantineReason, bool, bool)> {
    let side_idx = side_to_idx(side);
    let mut pending_esc: Option<(QuarantineReason, bool, bool)> = None;
    let slot = match side {
        ExecOrderSide::Buy => &mut st.bid_slot,
        ExecOrderSide::Sell => &mut st.ask_slot,
    };
    let res = match slot.state() {
        OrderState::PendingPlace { .. } => slot.on_place_receipt(
            &receipt.client_order_id,
            &receipt.venue_order_id,
            t_ack_mono_us,
            now_us,
        ),
        OrderState::PendingReplace { .. } => slot.on_replace_receipt(
            &receipt.client_order_id,
            &receipt.venue_order_id,
            t_ack_mono_us,
            now_us,
        ),
        _ => Ok(engine_core::SlotTransitionOutcome {
            prev_state: slot.state_label(),
            new_state: slot.state_label(),
            escalate_pair_role: None,
            replaced_v1: None,
            lifts_pair_quarantine: false,
        }),
    };
    if let Ok(tr_out) = res {
        if tr_out.new_state == "ambiguous" {
            schedule_ambiguous_slot(st, side_idx, now_us, false);
        }
        if let Some(old_v1) = tr_out.replaced_v1
            && let Err(code) =
                st.replaced_v1
                    .record_replaced(st.symbol.clone(), old_v1, now_us, now_ms)
        {
            // I7 : capacité ReplacedV1Tracker saturée sans entrée confirmée close.
            pending_esc = Some((
                QuarantineReason::PrivateTradesAnomaly { detail_code: code },
                false,
                true,
            ));
        }
        let slot_after = match side {
            ExecOrderSide::Buy => &mut st.bid_slot,
            ExecOrderSide::Sell => &mut st.ask_slot,
        };
        if pending_esc.is_none()
            && matches!(slot_after.state(), OrderState::Live { .. })
            && !matches!(
                role_state,
                Some(PairRoleState::Quoting | PairRoleState::Draining)
            )
        {
            dispatch_tracked_escalation_cancel_or_quarantine(
                slot_after,
                &st.key,
                &st.label,
                &st.symbol,
                side,
                handle_opt,
                actor_ev_tx,
                QuarantineReason::OrderSlotQuarantined {
                    detail_code: "accepted_while_non_quoting",
                },
                protected_orphan_vids,
                now_us,
                now_ms,
            );
        }
    }
    pending_esc
}

/// Balaie `bid_slot` et `ask_slot` lorsqu'une paire est en `Quarantined` ou `SensorOnly`
/// et déclenche `dispatch_tracked_escalation_cancel_or_quarantine` sur tout ordre `Live`
/// (jamais sur un orphelin protégé de l'étape 6, `REQ-EXE-007`).
fn sweep_non_quoting_live_slots(
    st: &mut PairRuntimeState,
    handle_opt: Option<&SubAccountActorHandle>,
    actor_ev_tx: &mpsc::Sender<SlotActorFeedback>,
    protected_orphan_vids: Option<&BTreeSet<String>>,
    now_us: u64,
    now_ms: u64,
) {
    let reason = QuarantineReason::OrderSlotQuarantined {
        detail_code: "live_while_non_quoting",
    };
    dispatch_tracked_escalation_cancel_or_quarantine(
        &mut st.bid_slot,
        &st.key,
        &st.label,
        &st.symbol,
        ExecOrderSide::Buy,
        handle_opt,
        actor_ev_tx,
        reason,
        protected_orphan_vids,
        now_us,
        now_ms,
    );
    dispatch_tracked_escalation_cancel_or_quarantine(
        &mut st.ask_slot,
        &st.key,
        &st.label,
        &st.symbol,
        ExecOrderSide::Sell,
        handle_opt,
        actor_ev_tx,
        reason,
        protected_orphan_vids,
        now_us,
        now_ms,
    );
}

fn risk_event_kind_for_reason(reason: QuarantineReason) -> RiskEventKind {
    match reason {
        QuarantineReason::KillSwitch => RiskEventKind::KillSwitch,
        QuarantineReason::NtpJump => RiskEventKind::NtpJump,
        QuarantineReason::InventoryDriftBase | QuarantineReason::InventoryDriftQuote => {
            RiskEventKind::InventoryDrift
        }
        QuarantineReason::ConsecutiveRejects => RiskEventKind::ConsecutiveRejects,
        _ => RiskEventKind::Quarantine,
    }
}

#[allow(clippy::too_many_arguments)]
fn send_cancel_direct(
    handle: &SubAccountActorHandle,
    pair: &TradingPair,
    label: &str,
    side: ExecOrderSide,
    venue_order_id: String,
    client_order_id: String,
    local_order_seq: u64,
    now_us: u64,
    reason: &'static str,
) -> bool {
    let Ok(permit) = handle.cancel_tx.try_reserve() else {
        return false;
    };
    permit.send(CancelCommand {
        pair: pair.clone(),
        feed_label: Some(label.to_string()),
        side,
        venue_order_id,
        client_order_id,
        local_order_seq,
        t_book_recv_mono_us: now_us,
        reason,
        ack: None,
    });
    true
}

fn force_live_slot_quarantined(
    slot: &mut OrderSlot,
    reason: QuarantineReason,
    now_us: u64,
    now_ms: u64,
) {
    if matches!(slot.state(), OrderState::Live { .. })
        && slot.begin_cancel(now_ms).is_ok()
        && slot.enter_ambiguous(now_us).is_ok()
    {
        let _ = slot.quarantine_from_ambiguous(reason, now_us);
    }
}

fn spawn_cancel_ack_forwarder(
    ack_rx: oneshot::Receiver<ActorCancelOutcome>,
    actor_ev_tx: &mpsc::Sender<SlotActorFeedback>,
    key: PairKey,
    side: ExecOrderSide,
    quarantine_on_failure: Option<QuarantineReason>,
) {
    let fb_tx = actor_ev_tx.clone();
    tokio::spawn(async move {
        match ack_rx.await {
            Ok(outcome) => {
                let _ = fb_tx
                    .send(SlotActorFeedback {
                        key,
                        side,
                        kind: SlotActorFeedbackKind::Cancel {
                            outcome,
                            quarantine_on_failure,
                        },
                    })
                    .await;
            }
            Err(_) => {
                if quarantine_on_failure.is_some() {
                    let _ = fb_tx
                        .send(SlotActorFeedback {
                            key,
                            side,
                            kind: SlotActorFeedbackKind::Cancel {
                                outcome: ActorCancelOutcome::NeedsReconciliation {
                                    http_status: None,
                                    error_kind: "CancelAckDropped".to_string(),
                                },
                                quarantine_on_failure,
                            },
                        })
                        .await;
                }
            }
        }
    });
}

#[allow(clippy::too_many_arguments)]
fn dispatch_tracked_escalation_cancel_or_quarantine(
    slot: &mut OrderSlot,
    key: &PairKey,
    label: &str,
    symbol: &TradingPair,
    side: ExecOrderSide,
    handle_opt: Option<&SubAccountActorHandle>,
    actor_ev_tx: &mpsc::Sender<SlotActorFeedback>,
    reason: QuarantineReason,
    protected_orphan_vids: Option<&BTreeSet<String>>,
    now_us: u64,
    now_ms: u64,
) {
    if !matches!(slot.state(), OrderState::Live { .. }) {
        return;
    }
    let Some((vid, cid, seq)) = live_order_info(slot) else {
        force_live_slot_quarantined(slot, reason, now_us, now_ms);
        return;
    };
    if is_protected_orphan_vid(&vid, protected_orphan_vids) {
        // REQ-EXE-007 : ne jamais émettre de DELETE sur un orphelin protégé de l'étape 6.
        return;
    }
    if let Some(handle) = handle_opt
        && let Ok(permit) = handle.cancel_tx.try_reserve()
        && slot.begin_cancel(now_ms).is_ok()
    {
        let (ack_tx, ack_rx) = oneshot::channel();
        permit.send(CancelCommand {
            pair: symbol.clone(),
            feed_label: Some(label.to_string()),
            side,
            venue_order_id: vid,
            client_order_id: cid,
            local_order_seq: seq,
            t_book_recv_mono_us: now_us,
            reason: reason.code(),
            ack: Some(ack_tx),
        });
        spawn_cancel_ack_forwarder(ack_rx, actor_ev_tx, key.clone(), side, Some(reason));
    } else {
        // Ne jamais laisser un slot `Live` passer à tort `exchange_reconciled` après échec d'envoi `DELETE`.
        force_live_slot_quarantined(slot, reason, now_us, now_ms);
    }
}

#[allow(clippy::too_many_arguments)]
fn cancel_faulty_slot_versions(
    slot: &mut OrderSlot,
    key: &PairKey,
    label: &str,
    symbol: &TradingPair,
    side: ExecOrderSide,
    handle_opt: Option<&SubAccountActorHandle>,
    actor_ev_tx: &mpsc::Sender<SlotActorFeedback>,
    reason: QuarantineReason,
    already_sent_vids: &[String],
    protected_orphan_vids: Option<&BTreeSet<String>>,
    now_us: u64,
    now_ms: u64,
) {
    match slot.state() {
        OrderState::Live { .. } => {
            dispatch_tracked_escalation_cancel_or_quarantine(
                slot,
                key,
                label,
                symbol,
                side,
                handle_opt,
                actor_ev_tx,
                reason,
                protected_orphan_vids,
                now_us,
                now_ms,
            );
        }
        OrderState::PendingReplace { v1, v2, .. } => {
            let targets = [
                (
                    v1.venue_order_id.clone(),
                    v1.client_order_id.clone(),
                    v1.local_order_seq,
                ),
                (
                    v2.venue_order_id.clone(),
                    v2.client_order_id.clone(),
                    v2.local_order_seq,
                ),
            ];
            if slot.enter_ambiguous(now_us).is_ok() {
                let _ = slot.quarantine_from_ambiguous(reason, now_us);
            }
            if let Some(handle) = handle_opt {
                for (vid_opt, cid, seq) in targets {
                    if let Some(vid) = vid_opt
                        && !already_sent_vids.iter().any(|s| s == &vid)
                        && !is_protected_orphan_vid(&vid, protected_orphan_vids)
                        && let Ok(permit) = handle.cancel_tx.try_reserve()
                    {
                        let (ack_tx, ack_rx) = oneshot::channel();
                        permit.send(CancelCommand {
                            pair: symbol.clone(),
                            feed_label: Some(label.to_string()),
                            side,
                            venue_order_id: vid,
                            client_order_id: cid,
                            local_order_seq: seq,
                            t_book_recv_mono_us: now_us,
                            reason: reason.code(),
                            ack: Some(ack_tx),
                        });
                        spawn_cancel_ack_forwarder(
                            ack_rx,
                            actor_ev_tx,
                            key.clone(),
                            side,
                            Some(reason),
                        );
                    }
                }
            }
        }
        OrderState::Ambiguous { origin, .. } => {
            let targets: Vec<(Option<String>, String, u64)> = match origin {
                AmbiguousOrigin::Replace { v1, v2 } => vec![
                    (
                        v1.venue_order_id.clone(),
                        v1.client_order_id.clone(),
                        v1.local_order_seq,
                    ),
                    (
                        v2.venue_order_id.clone(),
                        v2.client_order_id.clone(),
                        v2.local_order_seq,
                    ),
                ],
                AmbiguousOrigin::Place { v } | AmbiguousOrigin::Cancel { v } => vec![(
                    v.venue_order_id.clone(),
                    v.client_order_id.clone(),
                    v.local_order_seq,
                )],
            };
            let _ = slot.quarantine_from_ambiguous(reason, now_us);
            if let Some(handle) = handle_opt {
                for (vid_opt, cid, seq) in targets {
                    if let Some(vid) = vid_opt
                        && !already_sent_vids.iter().any(|s| s == &vid)
                        && !is_protected_orphan_vid(&vid, protected_orphan_vids)
                        && let Ok(permit) = handle.cancel_tx.try_reserve()
                    {
                        let (ack_tx, ack_rx) = oneshot::channel();
                        permit.send(CancelCommand {
                            pair: symbol.clone(),
                            feed_label: Some(label.to_string()),
                            side,
                            venue_order_id: vid,
                            client_order_id: cid,
                            local_order_seq: seq,
                            t_book_recv_mono_us: now_us,
                            reason: reason.code(),
                            ack: Some(ack_tx),
                        });
                        spawn_cancel_ack_forwarder(
                            ack_rx,
                            actor_ev_tx,
                            key.clone(),
                            side,
                            Some(reason),
                        );
                    }
                }
            }
        }
        OrderState::Quarantined { origin, .. } => {
            let targets: Vec<(Option<String>, String, u64)> = match origin {
                engine_core::QuarantinedOrigin::Replace { v1, v2 } => vec![
                    (
                        v1.venue_order_id.clone(),
                        v1.client_order_id.clone(),
                        v1.local_order_seq,
                    ),
                    (
                        v2.venue_order_id.clone(),
                        v2.client_order_id.clone(),
                        v2.local_order_seq,
                    ),
                ],
                engine_core::QuarantinedOrigin::Place { v }
                | engine_core::QuarantinedOrigin::Cancel { v }
                | engine_core::QuarantinedOrigin::TerminalTimeout { v, .. } => vec![(
                    v.venue_order_id.clone(),
                    v.client_order_id.clone(),
                    v.local_order_seq,
                )],
                engine_core::QuarantinedOrigin::StartupOrphan { .. } => Vec::new(),
            };
            if let Some(handle) = handle_opt {
                for (vid_opt, cid, seq) in targets {
                    if let Some(vid) = vid_opt
                        && !already_sent_vids.iter().any(|s| s == &vid)
                        && !is_protected_orphan_vid(&vid, protected_orphan_vids)
                        && let Ok(permit) = handle.cancel_tx.try_reserve()
                    {
                        let (ack_tx, ack_rx) = oneshot::channel();
                        permit.send(CancelCommand {
                            pair: symbol.clone(),
                            feed_label: Some(label.to_string()),
                            side,
                            venue_order_id: vid,
                            client_order_id: cid,
                            local_order_seq: seq,
                            t_book_recv_mono_us: now_us,
                            reason: reason.code(),
                            ack: Some(ack_tx),
                        });
                        spawn_cancel_ack_forwarder(
                            ack_rx,
                            actor_ev_tx,
                            key.clone(),
                            side,
                            Some(reason),
                        );
                    }
                }
            }
        }
        OrderState::PendingPlace { .. } | OrderState::PendingCancel { .. } => {
            quarantine_slot_preserving_orphan(
                slot,
                key,
                label,
                symbol,
                side,
                handle_opt,
                actor_ev_tx,
                true,
                reason,
                protected_orphan_vids,
                now_us,
                now_ms,
            );
        }
        OrderState::Idle | OrderState::Terminal { .. } => {}
    }
}

#[allow(clippy::too_many_arguments)]
fn quarantine_slot_preserving_orphan(
    slot: &mut OrderSlot,
    key: &PairKey,
    label: &str,
    symbol: &TradingPair,
    side: ExecOrderSide,
    handle_opt: Option<&SubAccountActorHandle>,
    actor_ev_tx: &mpsc::Sender<SlotActorFeedback>,
    allow_cancel_live: bool,
    reason: QuarantineReason,
    protected_orphan_vids: Option<&BTreeSet<String>>,
    now_us: u64,
    now_ms: u64,
) {
    match slot.state() {
        OrderState::Idle | OrderState::Quarantined { .. } => {}
        OrderState::Ambiguous { .. } => {
            let _ = slot.quarantine_from_ambiguous(reason, now_us);
        }
        OrderState::PendingPlace { .. }
        | OrderState::PendingCancel { .. }
        | OrderState::PendingReplace { .. } => {
            if slot.enter_ambiguous(now_us).is_ok() {
                let _ = slot.quarantine_from_ambiguous(reason, now_us);
            }
        }
        OrderState::Live { .. } => {
            if allow_cancel_live {
                if let Some((vid, cid, seq)) = live_order_info(slot) {
                    if is_protected_orphan_vid(&vid, protected_orphan_vids) {
                        // REQ-EXE-007 : ne jamais émettre de DELETE sur un orphelin protégé de l'étape 6.
                        return;
                    }
                    if let Some(handle) = handle_opt
                        && let Ok(permit) = handle.cancel_tx.try_reserve()
                        && slot.begin_cancel(now_ms).is_ok()
                    {
                        let (ack_tx, ack_rx) = oneshot::channel();
                        permit.send(CancelCommand {
                            pair: symbol.clone(),
                            feed_label: Some(label.to_string()),
                            side,
                            venue_order_id: vid,
                            client_order_id: cid,
                            local_order_seq: seq,
                            t_book_recv_mono_us: now_us,
                            reason: reason.code(),
                            ack: Some(ack_tx),
                        });
                        if slot.enter_ambiguous(now_us).is_ok() {
                            let _ = slot.quarantine_from_ambiguous(reason, now_us);
                        }
                        spawn_cancel_ack_forwarder(
                            ack_rx,
                            actor_ev_tx,
                            key.clone(),
                            side,
                            Some(reason),
                        );
                    } else {
                        force_live_slot_quarantined(slot, reason, now_us, now_ms);
                    }
                } else {
                    force_live_slot_quarantined(slot, reason, now_us, now_ms);
                }
            }
        }
        OrderState::Terminal { .. } => {
            let _ = slot.check_terminal_deadline(now_us, 0);
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn finalize_quarantine_action_with_sent_vids(
    ectx: &mut EscalationCtx<'_>,
    source_pk: &PairKey,
    reason: QuarantineReason,
    action: engine_core::QuarantineAction,
    now_us: u64,
    now_ms: u64,
    source_side: Option<ExecOrderSide>,
    quarantine_slots: bool,
    already_persisted_sticky: bool,
    observed_value: Option<SignedDecimal>,
    threshold_value: Option<SignedDecimal>,
    detail_override: Option<&str>,
    already_sent_vids: &[String],
) -> bool {
    let mut wal_fatal = false;
    let allow_cancel_live = !matches!(action.delete_policy, QuarantineDeletePolicy::None);

    // 1) Mise éventuelle en `OrderState::Quarantined` des slots affectés sans écraser `StartupOrphan`.
    if quarantine_slots && let Some(st) = ectx.pairs_state.get_mut(source_pk) {
        let handle_opt = ectx.actor_handles.get(&st.sub_account_id);
        let protected = ectx.startup_quarantined_orphan_ids.get(&st.sub_account_id);
        match source_side {
            Some(ExecOrderSide::Buy) => {
                quarantine_slot_preserving_orphan(
                    &mut st.bid_slot,
                    &st.key,
                    &st.label,
                    &st.symbol,
                    ExecOrderSide::Buy,
                    handle_opt,
                    ectx.actor_ev_tx,
                    allow_cancel_live,
                    reason,
                    protected,
                    now_us,
                    now_ms,
                );
            }
            Some(ExecOrderSide::Sell) => {
                quarantine_slot_preserving_orphan(
                    &mut st.ask_slot,
                    &st.key,
                    &st.label,
                    &st.symbol,
                    ExecOrderSide::Sell,
                    handle_opt,
                    ectx.actor_ev_tx,
                    allow_cancel_live,
                    reason,
                    protected,
                    now_us,
                    now_ms,
                );
            }
            None => {
                quarantine_slot_preserving_orphan(
                    &mut st.bid_slot,
                    &st.key,
                    &st.label,
                    &st.symbol,
                    ExecOrderSide::Buy,
                    handle_opt,
                    ectx.actor_ev_tx,
                    allow_cancel_live,
                    reason,
                    protected,
                    now_us,
                    now_ms,
                );
                quarantine_slot_preserving_orphan(
                    &mut st.ask_slot,
                    &st.key,
                    &st.label,
                    &st.symbol,
                    ExecOrderSide::Sell,
                    handle_opt,
                    ectx.actor_ev_tx,
                    allow_cancel_live,
                    reason,
                    protected,
                    now_us,
                    now_ms,
                );
            }
        }
    }

    // 2) Persistance durable `StickyLatchSet` exclusivement si sticky && newly_latched_sticky (B6/B7).
    let scope_sa_id = match &action.latch_scope {
        LatchScope::GlobalKillSwitch => None,
        LatchScope::SubAccount { sub_account_id } => Some(sub_account_id.clone()),
        LatchScope::Pair { sub_account_id, .. } => Some(sub_account_id.clone()),
    };
    let feed_label = ectx.pairs_state.get(source_pk).map(|s| s.label.clone());
    if ectx.is_live
        && !already_persisted_sticky
        && reason.is_sticky()
        && action.newly_latched_sticky
        && ectx
            .wal
            .write_sticky_latch(WalEvent {
                mono_us: now_us,
                epoch_ms: now_ms,
                sub_account_id: scope_sa_id.clone(),
                feed_label: feed_label.clone(),
                record: ExecutionRecord::StickyLatchSet {
                    scope: action.latch_scope.clone(),
                    reason: reason.code().to_string(),
                    ts_ms: now_ms,
                },
            })
            .await
            .is_err()
    {
        eprintln!(
            "engine_error: failed to persist StickyLatchSet (reason={})",
            reason.code()
        );
        wal_fatal = true;
    }

    // 3) Exécution stricte et suivie de `delete_policy` (`None` -> 0 DELETE,
    //    `OppositeSideOnly` vs `FaultyVersionsAndOpposite` vs `BothSides` sur toutes `affected_pairs`).
    match action.delete_policy {
        QuarantineDeletePolicy::None => {}
        QuarantineDeletePolicy::OppositeSideOnly => {
            if let Some(st) = ectx.pairs_state.get_mut(source_pk) {
                let handle_opt = ectx.actor_handles.get(&st.sub_account_id);
                let protected = ectx.startup_quarantined_orphan_ids.get(&st.sub_account_id);
                match source_side {
                    Some(side) => {
                        let opp = opposite_side(side);
                        let opp_slot = match opp {
                            ExecOrderSide::Buy => &mut st.bid_slot,
                            ExecOrderSide::Sell => &mut st.ask_slot,
                        };
                        dispatch_tracked_escalation_cancel_or_quarantine(
                            opp_slot,
                            &st.key,
                            &st.label,
                            &st.symbol,
                            opp,
                            handle_opt,
                            ectx.actor_ev_tx,
                            reason,
                            protected,
                            now_us,
                            now_ms,
                        );
                    }
                    None => {
                        dispatch_tracked_escalation_cancel_or_quarantine(
                            &mut st.bid_slot,
                            &st.key,
                            &st.label,
                            &st.symbol,
                            ExecOrderSide::Buy,
                            handle_opt,
                            ectx.actor_ev_tx,
                            reason,
                            protected,
                            now_us,
                            now_ms,
                        );
                        dispatch_tracked_escalation_cancel_or_quarantine(
                            &mut st.ask_slot,
                            &st.key,
                            &st.label,
                            &st.symbol,
                            ExecOrderSide::Sell,
                            handle_opt,
                            ectx.actor_ev_tx,
                            reason,
                            protected,
                            now_us,
                            now_ms,
                        );
                    }
                }
            }
        }
        QuarantineDeletePolicy::FaultyVersionsAndOpposite => {
            if let Some(st) = ectx.pairs_state.get_mut(source_pk) {
                let handle_opt = ectx.actor_handles.get(&st.sub_account_id);
                let protected = ectx.startup_quarantined_orphan_ids.get(&st.sub_account_id);
                match source_side {
                    Some(side) => {
                        let opp = opposite_side(side);
                        let (faulty_slot, opp_slot) = match side {
                            ExecOrderSide::Buy => (&mut st.bid_slot, &mut st.ask_slot),
                            ExecOrderSide::Sell => (&mut st.ask_slot, &mut st.bid_slot),
                        };
                        cancel_faulty_slot_versions(
                            faulty_slot,
                            &st.key,
                            &st.label,
                            &st.symbol,
                            side,
                            handle_opt,
                            ectx.actor_ev_tx,
                            reason,
                            already_sent_vids,
                            protected,
                            now_us,
                            now_ms,
                        );
                        dispatch_tracked_escalation_cancel_or_quarantine(
                            opp_slot,
                            &st.key,
                            &st.label,
                            &st.symbol,
                            opp,
                            handle_opt,
                            ectx.actor_ev_tx,
                            reason,
                            protected,
                            now_us,
                            now_ms,
                        );
                    }
                    None => {
                        cancel_faulty_slot_versions(
                            &mut st.bid_slot,
                            &st.key,
                            &st.label,
                            &st.symbol,
                            ExecOrderSide::Buy,
                            handle_opt,
                            ectx.actor_ev_tx,
                            reason,
                            already_sent_vids,
                            protected,
                            now_us,
                            now_ms,
                        );
                        cancel_faulty_slot_versions(
                            &mut st.ask_slot,
                            &st.key,
                            &st.label,
                            &st.symbol,
                            ExecOrderSide::Sell,
                            handle_opt,
                            ectx.actor_ev_tx,
                            reason,
                            already_sent_vids,
                            protected,
                            now_us,
                            now_ms,
                        );
                    }
                }
            }
        }
        QuarantineDeletePolicy::BothSides => {
            for affected_pk in &action.affected_pairs {
                if let Some(st) = ectx.pairs_state.get_mut(affected_pk) {
                    let handle_opt = ectx.actor_handles.get(&st.sub_account_id);
                    let protected = ectx.startup_quarantined_orphan_ids.get(&st.sub_account_id);
                    dispatch_tracked_escalation_cancel_or_quarantine(
                        &mut st.bid_slot,
                        &st.key,
                        &st.label,
                        &st.symbol,
                        ExecOrderSide::Buy,
                        handle_opt,
                        ectx.actor_ev_tx,
                        reason,
                        protected,
                        now_us,
                        now_ms,
                    );
                    dispatch_tracked_escalation_cancel_or_quarantine(
                        &mut st.ask_slot,
                        &st.key,
                        &st.label,
                        &st.symbol,
                        ExecOrderSide::Sell,
                        handle_opt,
                        ectx.actor_ev_tx,
                        reason,
                        protected,
                        now_us,
                        now_ms,
                    );
                }
            }
        }
    }

    // 4) Émission `RiskEvent` expurgé sur le canal fiable `ctrl_tx`.
    let risk_symbol = match &action.latch_scope {
        LatchScope::GlobalKillSwitch | LatchScope::SubAccount { .. } => None,
        LatchScope::Pair { symbol, .. } => Some(symbol.clone()),
    };
    let _ = ectx
        .wal
        .send_control(WalEvent {
            mono_us: now_us,
            epoch_ms: now_ms,
            sub_account_id: scope_sa_id,
            feed_label,
            record: ExecutionRecord::RiskEvent {
                kind: risk_event_kind_for_reason(reason),
                symbol: risk_symbol,
                sticky: reason.is_sticky(),
                severity: RiskSeverity::Critical,
                detail_redacted: detail_override.unwrap_or_else(|| reason.code()).to_string(),
                observed_value,
                threshold_value,
            },
        })
        .await;

    // 5) Publication immédiate du snapshot `RoleAllocator` vers le WAL et la boucle chaude (B6/B7).
    let snap_rec = ectx.role_allocator.build_snapshot(
        RoleSnapshotSource::LiveUpdate,
        now_ms,
        now_us,
        ectx.weights.to_btree_map(),
    );
    let _ = ectx
        .wal
        .send_control(WalEvent {
            mono_us: now_us,
            epoch_ms: now_ms,
            sub_account_id: None,
            feed_label: None,
            record: snap_rec,
        })
        .await;
    let _ = ectx.role_tx.send(build_shared_role_snap(
        ectx.role_allocator,
        ectx.weights,
        ectx.pair_keys,
    ));

    wal_fatal
}

#[allow(clippy::too_many_arguments)]
async fn finalize_quarantine_action(
    ectx: &mut EscalationCtx<'_>,
    source_pk: &PairKey,
    reason: QuarantineReason,
    action: engine_core::QuarantineAction,
    now_us: u64,
    now_ms: u64,
    source_side: Option<ExecOrderSide>,
    quarantine_slots: bool,
    already_persisted_sticky: bool,
    observed_value: Option<SignedDecimal>,
    threshold_value: Option<SignedDecimal>,
    detail_override: Option<&str>,
) -> bool {
    finalize_quarantine_action_with_sent_vids(
        ectx,
        source_pk,
        reason,
        action,
        now_us,
        now_ms,
        source_side,
        quarantine_slots,
        already_persisted_sticky,
        observed_value,
        threshold_value,
        detail_override,
        &[],
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn apply_quarantine_escalation(
    ectx: &mut EscalationCtx<'_>,
    source_pk: &PairKey,
    reason: QuarantineReason,
    now_us: u64,
    now_ms: u64,
    source_side: Option<ExecOrderSide>,
    quarantine_slots: bool,
    already_persisted_sticky: bool,
    observed_value: Option<SignedDecimal>,
    threshold_value: Option<SignedDecimal>,
    detail_override: Option<&str>,
) -> bool {
    let action = ectx
        .role_allocator
        .escalate_quarantine(source_pk, reason, now_us);
    finalize_quarantine_action(
        ectx,
        source_pk,
        reason,
        action,
        now_us,
        now_ms,
        source_side,
        quarantine_slots,
        already_persisted_sticky,
        observed_value,
        threshold_value,
        detail_override,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn emit_terminal_close_lifecycle(
    wal: &crate::wal::WalHandles,
    sa_id: &SubAccountId,
    label: &str,
    sym: &TradingPair,
    cid: String,
    vid: Option<String>,
    seq: u64,
    side: ExecOrderSide,
    filled_size: Option<FixedDecimal>,
    reason: &'static str,
    now_us: u64,
    now_ms: u64,
) {
    let _ = wal
        .send_control(WalEvent {
            mono_us: now_us,
            epoch_ms: now_ms,
            sub_account_id: Some(sa_id.to_string()),
            feed_label: Some(label.to_string()),
            record: ExecutionRecord::OrderLifecycleEvent {
                symbol: sym.clone(),
                client_order_id: cid,
                venue_order_id: vid,
                parent_client_order_id: None,
                local_order_seq: seq,
                side,
                prev_state: "terminal".to_string(),
                new_state: "idle".to_string(),
                price: None,
                quantity: None,
                filled_size,
                t_http_send_mono_us: None,
                t_event_mono_us: now_us,
                http_status: None,
                error_kind: None,
                reason: reason.to_string(),
            },
        })
        .await;
}

/// Vérifie les deadlines terminales (`terminal_deadline_ms`), le timeout de drain
/// (`max_drain_duration_secs`) et la clôture `Draining -> SensorOnly` (B3).
async fn check_pair_drain_and_deadlines(
    ectx: &mut EscalationCtx<'_>,
    pk: &PairKey,
    sub_accounts: &BTreeMap<SubAccountId, Arc<SubAccountRuntime>>,
    now_us: u64,
    now_ms: u64,
    cfg: &EngineConfig,
) -> bool {
    let mut wal_fatal = false;
    let deadline_ms = cfg.terminal_deadline_ms();
    type TerminalTimeoutItem = (
        SubAccountId,
        String,
        TradingPair,
        ExecOrderSide,
        String,
        Option<String>,
        u64,
        QuarantineReason,
    );
    let mut terminal_timeouts: Vec<TerminalTimeoutItem> = Vec::new();

    if let Some(st) = ectx.pairs_state.get_mut(pk) {
        for (slot, side) in [
            (&mut st.bid_slot, ExecOrderSide::Buy),
            (&mut st.ask_slot, ExecOrderSide::Sell),
        ] {
            let meta = match slot.state() {
                OrderState::Terminal { v, .. } => (
                    v.client_order_id.clone(),
                    v.venue_order_id.clone(),
                    v.local_order_seq,
                ),
                _ => continue,
            };
            if let Some(out) = slot.check_terminal_deadline(now_us, deadline_ms)
                && let Some(reason) = out.escalate_pair_role
            {
                terminal_timeouts.push((
                    st.sub_account_id.clone(),
                    st.label.clone(),
                    st.symbol.clone(),
                    side,
                    meta.0,
                    meta.1,
                    meta.2,
                    reason,
                ));
            }
        }
    }

    for (sa_id, label, sym, side, cid, vid, seq, reason) in terminal_timeouts {
        let _ = ectx
            .wal
            .send_control(WalEvent {
                mono_us: now_us,
                epoch_ms: now_ms,
                sub_account_id: Some(sa_id.to_string()),
                feed_label: Some(label.clone()),
                record: ExecutionRecord::OrderLifecycleEvent {
                    symbol: sym.clone(),
                    client_order_id: cid.clone(),
                    venue_order_id: vid.clone(),
                    parent_client_order_id: None,
                    local_order_seq: seq,
                    side,
                    prev_state: "terminal".to_string(),
                    new_state: "quarantined".to_string(),
                    price: None,
                    quantity: None,
                    filled_size: None,
                    t_http_send_mono_us: None,
                    t_event_mono_us: now_us,
                    http_status: None,
                    error_kind: None,
                    reason: reason.code().to_string(),
                },
            })
            .await;
        let _ = ectx
            .wal
            .send_control(WalEvent {
                mono_us: now_us,
                epoch_ms: now_ms,
                sub_account_id: Some(sa_id.to_string()),
                feed_label: Some(label),
                record: ExecutionRecord::ReconciliationEvent {
                    symbol: sym,
                    origin: "terminal_deadline".to_string(),
                    client_order_id: Some(cid),
                    venue_order_id: vid,
                    outcome: "quarantined".to_string(),
                    pages_scanned: 0,
                    truncated: false,
                    reconcile_duration_ms: deadline_ms,
                    detail_redacted: reason.code().to_string(),
                },
            })
            .await;
        if apply_quarantine_escalation(
            ectx,
            pk,
            reason,
            now_us,
            now_ms,
            Some(side),
            false,
            false,
            None,
            None,
            None,
        )
        .await
        {
            wal_fatal = true;
        }
    }

    // I1 : borne `terminal_deadline_ms` sur `v1_sync_freeze_until_settled` (comptée depuis `v1_closed_mono_us`).
    let v1_freeze_timeout = ectx.pairs_state.get_mut(pk).and_then(|st| {
        let expired = st.v1_sync_freeze_until_settled.as_ref().is_some_and(|fz| {
            now_us.saturating_sub(fz.v1_closed_mono_us) >= deadline_ms.saturating_mul(1_000)
        });
        if !expired {
            return None;
        }
        let fz = st.v1_sync_freeze_until_settled.take()?;
        let elapsed_ms = now_us.saturating_sub(fz.v1_closed_mono_us) / 1_000;
        Some((
            st.sub_account_id.clone(),
            st.label.clone(),
            st.symbol.clone(),
            fz.side,
            fz.v1_venue_order_id,
            elapsed_ms,
        ))
    });
    if let Some((sa_id, label, sym, side, v1_vid, elapsed_ms)) = v1_freeze_timeout {
        let _ = ectx
            .wal
            .send_control(WalEvent {
                mono_us: now_us,
                epoch_ms: now_ms,
                sub_account_id: Some(sa_id.to_string()),
                feed_label: Some(label),
                record: ExecutionRecord::ReconciliationEvent {
                    symbol: sym,
                    origin: "v1_sync_freeze_deadline".to_string(),
                    client_order_id: None,
                    venue_order_id: Some(v1_vid),
                    outcome: "quarantined".to_string(),
                    pages_scanned: 0,
                    truncated: false,
                    reconcile_duration_ms: elapsed_ms,
                    detail_redacted: "v1_sync_freeze_terminal_deadline_exceeded".to_string(),
                },
            })
            .await;
        if apply_quarantine_escalation(
            ectx,
            pk,
            QuarantineReason::OrderSlotQuarantined {
                detail_code: "v1_sync_freeze_terminal_deadline_exceeded",
            },
            now_us,
            now_ms,
            Some(side),
            true,
            false,
            None,
            None,
            Some("v1_sync_freeze_terminal_deadline_exceeded"),
        )
        .await
        {
            wal_fatal = true;
        }
    }

    if let Some(drain_action) = ectx.role_allocator.check_drain_timeout(pk, now_us, cfg) {
        if finalize_quarantine_action(
            ectx,
            pk,
            QuarantineReason::DrainTimeout,
            drain_action,
            now_us,
            now_ms,
            None,
            false,
            false,
            None,
            None,
            None,
        )
        .await
        {
            wal_fatal = true;
        }
        return wal_fatal;
    }

    if ectx.role_allocator.state(pk) == Some(PairRoleState::Draining)
        && let Some(st) = ectx.pairs_state.get_mut(pk)
    {
        let (is_flat_or_dust, has_nonzero_dust) = if st.wap.inv_base.is_zero() {
            (true, false)
        } else if let (Some(mid), Some((best_bid, best_ask))) = (st.last_valid_mid, st.last_bbo) {
            let dust_ref_px = if st.wap.inv_base.is_negative() {
                best_ask
            } else {
                best_bid
            };
            match classify_dust_below_min_order(
                st.wap.inv_base.abs().magnitude(),
                mid,
                dust_ref_px,
                &st.rules,
            ) {
                DustClassification::Flat => (true, false),
                DustClassification::DustBelowMinOrder => (true, true),
                DustClassification::Reducible { .. } => (false, false),
            }
        } else {
            (false, false)
        };
        if is_flat_or_dust && let Some(handle) = ectx.actor_handles.get(&st.sub_account_id) {
            let protected = ectx.startup_quarantined_orphan_ids.get(&st.sub_account_id);
            let (bid_reason, ask_reason) = if has_nonzero_dust {
                ("drain_dust_cancel_bid", "drain_dust_cancel_ask")
            } else {
                ("drain_flat_cancel_bid", "drain_flat_cancel_ask")
            };
            dispatch_cancel_for_slot(
                &mut st.bid_slot,
                &st.key,
                &st.label,
                &st.symbol,
                ExecOrderSide::Buy,
                now_us,
                now_ms,
                bid_reason,
                protected,
                handle,
                ectx.actor_ev_tx,
            );
            dispatch_cancel_for_slot(
                &mut st.ask_slot,
                &st.key,
                &st.label,
                &st.symbol,
                ExecOrderSide::Sell,
                now_us,
                now_ms,
                ask_reason,
                protected,
                handle,
                ectx.actor_ev_tx,
            );
        }
        let open_orders_count = usize::from(!matches!(st.bid_slot.state(), OrderState::Idle))
            + usize::from(!matches!(st.ask_slot.state(), OrderState::Idle));
        let dust_qty = st.wap.inv_base.abs().magnitude();
        let sa_id = st.sub_account_id.clone();
        let label = st.label.clone();
        let sym = st.symbol.clone();
        let out = ectx.role_allocator.complete_drain(
            pk,
            open_orders_count,
            is_flat_or_dust,
            has_nonzero_dust,
        );
        if out.emit_residual_dust_event {
            if let Some(rt) = sub_accounts.get(&sa_id) {
                rt.metrics
                    .residual_dust_count
                    .fetch_add(1, Ordering::Relaxed);
            }
            let _ = ectx
                .wal
                .send_control(WalEvent {
                    mono_us: now_us,
                    epoch_ms: now_ms,
                    sub_account_id: Some(sa_id.to_string()),
                    feed_label: Some(label),
                    record: ExecutionRecord::RiskEvent {
                        kind: RiskEventKind::ResidualDust,
                        symbol: Some(sym),
                        sticky: false,
                        severity: RiskSeverity::Warning,
                        detail_redacted: "drain_complete_residual_dust".to_string(),
                        observed_value: Some(SignedDecimal::from_unsigned(dust_qty)),
                        threshold_value: None,
                    },
                })
                .await;
        }
        if out.transitioned {
            let snap_rec = ectx.role_allocator.build_snapshot(
                RoleSnapshotSource::LiveUpdate,
                now_ms,
                now_us,
                ectx.weights.to_btree_map(),
            );
            if ectx
                .wal
                .send_control(WalEvent {
                    mono_us: now_us,
                    epoch_ms: now_ms,
                    sub_account_id: None,
                    feed_label: None,
                    record: snap_rec,
                })
                .await
                .is_err()
            {
                wal_fatal = true;
            }
            let _ = ectx.role_tx.send(build_shared_role_snap(
                ectx.role_allocator,
                ectx.weights,
                ectx.pair_keys,
            ));
        }
    }

    wal_fatal
}

#[derive(Debug, Clone, Copy, Default)]
struct IngestPollOutcome {
    truncated: bool,
    wal_fatal: bool,
    closed_slot: bool,
}

#[derive(Debug, Clone, Copy, Default)]
struct ReconcileSlotsOutcome {
    wal_fatal: bool,
    closed_any: bool,
}

/// Vérifie et clôture de façon autoritative un slot `OrderState::Live` dont `remaining_qty == 0`
/// via `order(venue_order_id)` puis `historical_orders()` (`Live -> Terminal -> Idle`),
/// ou le bascule en `OrderState::Ambiguous` s'il n'est pas encore indexé (B1/B3/I9).
#[allow(clippy::too_many_arguments)]
async fn verify_and_close_zero_remaining_live_slot(
    ectx: &mut EscalationCtx<'_>,
    pk: &PairKey,
    rt: &Arc<SubAccountRuntime>,
    mut drift_quote_by_sa: Option<&mut BTreeMap<SubAccountId, DriftMonitor>>,
    side: ExecOrderSide,
    vid_opt: Option<String>,
    cid: String,
    seq: u64,
    now_us: u64,
    now_ms: u64,
    cfg: &EngineConfig,
) -> (bool /*closed_to_idle*/, bool /*wal_fatal*/) {
    let Some((sa_id, sym, label)) = ectx.pairs_state.get(pk).and_then(|st| {
        let slot = match side {
            ExecOrderSide::Buy => &st.bid_slot,
            ExecOrderSide::Sell => &st.ask_slot,
        };
        match slot.state() {
            OrderState::Live { v } if v.client_order_id == cid && v.remaining_qty.is_zero() => {
                Some((
                    st.sub_account_id.clone(),
                    st.symbol.clone(),
                    st.label.clone(),
                ))
            }
            _ => None,
        }
    }) else {
        return (false, false);
    };

    let mut term_obs: Option<(String, engine_core::TerminalStatus, Option<FixedDecimal>)> = None;
    let mut need_hist_fallback = vid_opt.is_none();
    let mut saw_live_on_order = false;
    let mut saw_transient_err = false;
    let mut order_unindexed_or_err = vid_opt.is_none();

    if let Some(ref vid) = vid_opt {
        match rt.fetch_order_with_404_retries(vid).await {
            Ok(Some(parsed)) => match parsed.state {
                ObservedOrderState::Terminal {
                    venue_order_id,
                    status,
                    filled_size,
                } => {
                    term_obs = Some((venue_order_id, status, filled_size));
                }
                ObservedOrderState::Live { .. } => {
                    saw_live_on_order = true;
                    need_hist_fallback = true;
                }
                ObservedOrderState::Absent => {
                    need_hist_fallback = true;
                    order_unindexed_or_err = true;
                }
            },
            Ok(None) => {
                need_hist_fallback = true;
                order_unindexed_or_err = true;
            }
            Err(RuntimeReadError::Revx {
                kind: revx_client::ErrorKind::Fatal,
                shared_client_fatal,
                ..
            }) => {
                let wal_fatal = apply_quarantine_escalation(
                    ectx,
                    pk,
                    QuarantineReason::FatalError {
                        sub_account_wide: shared_client_fatal,
                    },
                    now_us,
                    now_ms,
                    Some(side),
                    false,
                    false,
                    None,
                    None,
                    None,
                )
                .await;
                return (false, wal_fatal);
            }
            Err(read_err) => {
                saw_transient_err = matches!(
                    read_err,
                    RuntimeReadError::Revx {
                        kind: revx_client::ErrorKind::Transient,
                        ..
                    }
                );
                need_hist_fallback = true;
                order_unindexed_or_err = true;
            }
        }
    }

    if term_obs.is_none() && need_hist_fallback {
        let start_ms = now_ms.saturating_sub(cfg.reconcile_margin_ms.saturating_add(3_600_000));
        match rt
            .fetch_historical_orders_paginated(
                &sym,
                start_ms,
                now_ms.max(start_ms),
                cfg.max_reconcile_pages,
            )
            .await
        {
            Ok(hist) => {
                let cid_t = cid.trim();
                let vid_t = vid_opt.as_deref().map(str::trim).filter(|s| !s.is_empty());
                if let Some(o) = hist.orders.into_iter().find(|o| {
                    o.client_order_id.as_deref() == Some(cid_t)
                        || (vid_t.is_some() && Some(o.venue_order_id.as_str()) == vid_t)
                }) && let ObservedOrderState::Terminal {
                    venue_order_id,
                    status,
                    filled_size,
                } = o.state
                {
                    term_obs = Some((venue_order_id, status, filled_size));
                }
            }
            Err(RuntimeReadError::Revx {
                kind: revx_client::ErrorKind::Fatal,
                shared_client_fatal,
                ..
            }) => {
                let wal_fatal = apply_quarantine_escalation(
                    ectx,
                    pk,
                    QuarantineReason::FatalError {
                        sub_account_wide: shared_client_fatal,
                    },
                    now_us,
                    now_ms,
                    Some(side),
                    false,
                    false,
                    None,
                    None,
                    None,
                )
                .await;
                return (false, wal_fatal);
            }
            Err(read_err) => {
                saw_transient_err |= matches!(
                    read_err,
                    RuntimeReadError::Revx {
                        kind: revx_client::ErrorKind::Transient,
                        ..
                    }
                );
            }
        }
    }

    if let Some((term_vid, status, filled_size)) = term_obs {
        let transitioned = ectx.pairs_state.get_mut(pk).and_then(|st| {
            let slot = match side {
                ExecOrderSide::Buy => &mut st.bid_slot,
                ExecOrderSide::Sell => &mut st.ask_slot,
            };
            let OrderState::Live { v } = slot.state() else {
                return None;
            };
            if v.client_order_id != cid || !v.remaining_qty.is_zero() {
                return None;
            }
            let mut v_next = v.clone();
            v_next.venue_order_id = Some(term_vid.clone());
            if slot.begin_cancel(now_ms).is_err() || slot.enter_ambiguous(now_us).is_err() {
                return None;
            }
            if slot
                .adopt_terminal_from_ambiguous(v_next, status, now_us, now_ms, filled_size)
                .is_err()
            {
                return None;
            }
            st.drift_base.on_fill_or_potentially_filled_terminal(now_us);
            if let Some(ref mut dq_map) = drift_quote_by_sa
                && let Some(dm) = dq_map.get_mut(&sa_id)
            {
                dm.on_fill_or_potentially_filled_terminal(now_us);
            }
            let closed_filled = filled_size
                .and_then(|filled| slot.try_close_terminal_way_i(filled).ok().map(|_| filled));
            Some(closed_filled)
        });
        if let Some(closed_filled) = transitioned {
            let _ = ectx
                .wal
                .send_control(WalEvent {
                    mono_us: now_us,
                    epoch_ms: now_ms,
                    sub_account_id: Some(sa_id.to_string()),
                    feed_label: Some(label.clone()),
                    record: ExecutionRecord::OrderLifecycleEvent {
                        symbol: sym.clone(),
                        client_order_id: cid.clone(),
                        venue_order_id: Some(term_vid.clone()),
                        parent_client_order_id: None,
                        local_order_seq: seq,
                        side,
                        prev_state: "live".to_string(),
                        new_state: "terminal".to_string(),
                        price: None,
                        quantity: None,
                        filled_size,
                        t_http_send_mono_us: None,
                        t_event_mono_us: now_us,
                        http_status: None,
                        error_kind: None,
                        reason: "live_zero_remaining_verified".to_string(),
                    },
                })
                .await;
            if let Some(filled) = closed_filled {
                emit_terminal_close_lifecycle(
                    ectx.wal,
                    &sa_id,
                    &label,
                    &sym,
                    cid,
                    Some(term_vid),
                    seq,
                    side,
                    Some(filled),
                    "live_zero_remaining_closed_way_i",
                    now_us,
                    now_ms,
                )
                .await;
                return (true, false);
            }
        }
        return (false, false);
    }

    // Non encore indexé / erreur non-fatale : basculer vers `Ambiguous` pour réconciliation bornée.
    if order_unindexed_or_err && !saw_live_on_order {
        let side_idx = side_to_idx(side);
        let moved_amb = ectx.pairs_state.get_mut(pk).is_some_and(|st| {
            let slot = match side {
                ExecOrderSide::Buy => &mut st.bid_slot,
                ExecOrderSide::Sell => &mut st.ask_slot,
            };
            let matches_target = matches!(
                slot.state(),
                OrderState::Live { v } if v.client_order_id == cid && v.remaining_qty.is_zero()
            );
            if matches_target
                && slot.begin_cancel(now_ms).is_ok()
                && slot.enter_ambiguous(now_us).is_ok()
            {
                schedule_ambiguous_slot(st, side_idx, now_us, saw_transient_err);
                true
            } else {
                false
            }
        });
        if moved_amb {
            let _ = ectx
                .wal
                .send_control(WalEvent {
                    mono_us: now_us,
                    epoch_ms: now_ms,
                    sub_account_id: Some(sa_id.to_string()),
                    feed_label: Some(label),
                    record: ExecutionRecord::ReconciliationEvent {
                        symbol: sym,
                        origin: "live_zero_remaining".to_string(),
                        client_order_id: Some(cid),
                        venue_order_id: vid_opt,
                        outcome: "ambiguous".to_string(),
                        pages_scanned: 0,
                        truncated: false,
                        reconcile_duration_ms: 0,
                        detail_redacted: "not_yet_indexed_entering_reconcile".to_string(),
                    },
                })
                .await;
        }
    }

    (false, false)
}

fn split_fee_base_quote(
    symbol: &TradingPair,
    fee_amount: Option<FixedDecimal>,
    fee_currency: Option<&str>,
) -> (Option<FixedDecimal>, Option<FixedDecimal>) {
    let Some(amt) = fee_amount else {
        return (None, None);
    };
    let Some(ccy) = fee_currency.map(str::trim) else {
        return (None, None);
    };
    if ccy.eq_ignore_ascii_case(symbol.quote()) {
        (None, Some(amt))
    } else if ccy.eq_ignore_ascii_case(symbol.base()) {
        (Some(amt), None)
    } else {
        (None, None)
    }
}

/// Pipeline unique d'ingestion `private_trades` appelé par `priv_trades_ticker` **ET** par
/// les deux polls encadrant `balances()` (`REQ-RSK-010`, B4/B5/B6/B7/I7).
#[allow(clippy::too_many_arguments)]
async fn ingest_private_trades_poll(
    ectx: &mut EscalationCtx<'_>,
    pk: &PairKey,
    rt: &Arc<SubAccountRuntime>,
    post_snapshot_fills_by_sa: &mut BTreeMap<SubAccountId, Vec<PostSnapshotFill>>,
    quote_delta_by_sa: &mut BTreeMap<SubAccountId, SignedDecimal>,
    drift_quote_by_sa: &mut BTreeMap<SubAccountId, DriftMonitor>,
    role_worker_tx: &mpsc::Sender<RoleWorkerMsg>,
    pending_worker_own_fills: &mut std::collections::VecDeque<RoleWorkerMsg>,
    now_us: u64,
    now_ms: u64,
    cfg: &EngineConfig,
) -> IngestPollOutcome {
    let mut out = IngestPollOutcome::default();
    let Some(st) = ectx.pairs_state.get_mut(pk) else {
        return out;
    };
    let sym = st.symbol.clone();
    let sa_id = st.sub_account_id.clone();
    let label = st.label.clone();
    let rtt_p95 = rt.rtt_p95_ms();
    let csnap = st.clock_est.snapshot(rtt_p95);
    let poll_res =
        run_private_trades_tracker_poll(rt, &sym, &mut st.private_trades_tracker, &csnap, cfg)
            .await;

    let mut pending_esc: Option<(
        QuarantineReason,
        bool, /*quarantine_slots*/
        &'static str,
    )> = None;
    let mut fill_wal_events: Vec<WalEvent> = Vec::new();
    type LifecycleCloseItem = (
        String,
        Option<String>,
        u64,
        ExecOrderSide,
        Option<FixedDecimal>,
        &'static str,
    );
    let mut lifecycle_closes: Vec<LifecycleCloseItem> = Vec::new();
    let mut zero_rem_live_targets: Vec<(ExecOrderSide, Option<String>, String, u64)> = Vec::new();
    let mut clock_anomaly_alert = false;

    match poll_res {
        Ok(engine_core::PollProcessOutcome::IgnoredDueToClockChange) => {
            out.truncated = true;
        }
        Ok(engine_core::PollProcessOutcome::Accepted {
            new_trades,
            venue_clock_anomaly,
            ..
        }) => {
            st.priv_trades_failing_since_mono_us = None;
            if venue_clock_anomaly {
                clock_anomaly_alert = true;
            }
            let pre_mono_us = if st.last_valid_mid_mono_us > 0 {
                st.last_valid_mid_mono_us
            } else {
                now_us
            };
            for tr in new_trades {
                let (attr_res, target_opt) = attribute_private_trade_trimmed(
                    &tr,
                    &st.bid_slot,
                    &st.ask_slot,
                    &st.replaced_v1,
                    &st.symbol,
                    now_ms,
                    &csnap,
                    cfg.post_terminal_grace_ms,
                );
                match (attr_res, target_opt) {
                    (
                        engine_core::AttributionResult::Exact { by_primary_key, .. },
                        Some(CandidateTarget::Slot(side)),
                    ) => {
                        let Some(fill_side) = tr.side.or(Some(side)) else {
                            pending_esc = Some((
                                QuarantineReason::PrivateTradesAnomaly {
                                    detail_code: "private_trades_unknown_side",
                                },
                                true,
                                "private_trades_unknown_side",
                            ));
                            break;
                        };
                        let (fee_base_opt, fee_quote_opt) = split_fee_base_quote(
                            &st.symbol,
                            tr.fee_amount,
                            tr.fee_currency.as_deref(),
                        );
                        let (order_t_ack_mono_us, slot_cid, slot_vid) = {
                            let slot = match side {
                                ExecOrderSide::Buy => &st.bid_slot,
                                ExecOrderSide::Sell => &st.ask_slot,
                            };
                            match slot.state() {
                                OrderState::PendingPlace { v, .. }
                                | OrderState::Live { v }
                                | OrderState::PendingCancel { v, .. }
                                | OrderState::Terminal { v, .. } => (
                                    v.t_ack_mono_us,
                                    Some(v.client_order_id.clone()),
                                    v.venue_order_id.clone(),
                                ),
                                OrderState::PendingReplace { v1, .. } => (
                                    v1.t_ack_mono_us,
                                    Some(v1.client_order_id.clone()),
                                    v1.venue_order_id.clone(),
                                ),
                                OrderState::Ambiguous { origin, .. } => match origin {
                                    AmbiguousOrigin::Place { v }
                                    | AmbiguousOrigin::Cancel { v }
                                    | AmbiguousOrigin::Replace { v1: v, .. } => (
                                        v.t_ack_mono_us,
                                        Some(v.client_order_id.clone()),
                                        v.venue_order_id.clone(),
                                    ),
                                },
                                OrderState::Quarantined { origin, .. } => match origin {
                                    engine_core::QuarantinedOrigin::Place { v }
                                    | engine_core::QuarantinedOrigin::Cancel { v }
                                    | engine_core::QuarantinedOrigin::TerminalTimeout {
                                        v, ..
                                    }
                                    | engine_core::QuarantinedOrigin::StartupOrphan { v }
                                    | engine_core::QuarantinedOrigin::Replace { v1: v, .. } => (
                                        v.t_ack_mono_us,
                                        Some(v.client_order_id.clone()),
                                        v.venue_order_id.clone(),
                                    ),
                                },
                                OrderState::Idle => {
                                    (None, tr.client_order_id.clone(), tr.venue_order_id.clone())
                                }
                            }
                        };
                        let slot = match side {
                            ExecOrderSide::Buy => &mut st.bid_slot,
                            ExecOrderSide::Sell => &mut st.ask_slot,
                        };
                        // I7 : escalade fail-closed sur toute erreur `record_accounted_fill`.
                        if slot.record_accounted_fill(tr.quantity).is_err() {
                            pending_esc = Some((
                                QuarantineReason::PrivateTradesAnomaly {
                                    detail_code: "slot_fill_accounting_error",
                                },
                                true,
                                "slot_fill_accounting_error",
                            ));
                            break;
                        }
                        // I7 : escalade fail-closed sur toute erreur `wap.on_fill`.
                        let pnl_delta = match st.wap.on_fill(
                            fill_side,
                            tr.price,
                            tr.quantity,
                            fee_quote_opt,
                            fee_base_opt,
                        ) {
                            Ok(d) => d,
                            Err(_) => {
                                pending_esc = Some((
                                    QuarantineReason::PrivateTradesAnomaly {
                                        detail_code: "wap_on_fill_overflow",
                                    },
                                    true,
                                    "wap_on_fill_overflow",
                                ));
                                break;
                            }
                        };
                        if !apply_quote_cash_delta(
                            quote_delta_by_sa,
                            &sa_id,
                            fill_side,
                            tr.price,
                            tr.quantity,
                            fee_quote_opt.unwrap_or(FixedDecimal::ZERO),
                        ) {
                            pending_esc = Some((
                                QuarantineReason::PrivateTradesAnomaly {
                                    detail_code: "quote_delta_overflow",
                                },
                                true,
                                "quote_delta_overflow",
                            ));
                            break;
                        }
                        // B4 : réserves `(d)` obligatoires sur branche `CandidateTarget::Slot`.
                        post_snapshot_fills_by_sa
                            .entry(sa_id.clone())
                            .or_default()
                            .push(PostSnapshotFill {
                                side: fill_side,
                                fill_price: tr.price,
                                fill_base: tr.quantity,
                                fee_quote: fee_quote_opt.unwrap_or(FixedDecimal::ZERO),
                                fee_base: fee_base_opt.unwrap_or(FixedDecimal::ZERO),
                                order_t_ack_mono_us,
                                t_fill_detected_mono_us: now_us,
                            });
                        st.drift_base.on_fill_or_potentially_filled_terminal(now_us);
                        if let Some(dm) = drift_quote_by_sa.get_mut(&sa_id) {
                            dm.on_fill_or_potentially_filled_terminal(now_us);
                        }
                        let cid_for_markout = tr.client_order_id.clone().or(slot_cid);
                        let vid_for_ev = tr.venue_order_id.clone().or(slot_vid);
                        st.own_markout_fast.schedule_own_fill(
                            cid_for_markout.clone(),
                            tr.trade_id.clone(),
                            fill_side,
                            tr.price,
                            tr.quantity,
                            tr.tdt_venue_ms,
                            pre_mono_us,
                            csnap.alignment(),
                        );
                        enqueue_worker_own_fill(
                            role_worker_tx,
                            pending_worker_own_fills,
                            RoleWorkerMsg::OwnFill {
                                key: pk.clone(),
                                client_order_id: cid_for_markout.clone(),
                                trade_id: tr.trade_id.clone(),
                                side: fill_side,
                                fill_price: tr.price,
                                fill_qty: tr.quantity,
                                trade_epoch_ms: tr.tdt_venue_ms,
                                pre_mono_us,
                                clock_alignment: csnap.alignment(),
                            },
                        );
                        fill_wal_events.push(WalEvent {
                            mono_us: now_us,
                            epoch_ms: now_ms,
                            sub_account_id: Some(sa_id.to_string()),
                            feed_label: Some(label.clone()),
                            record: ExecutionRecord::OwnFillEvent {
                                symbol: st.symbol.clone(),
                                client_order_id: cid_for_markout,
                                venue_order_id: vid_for_ev,
                                trade_id: tr.trade_id.clone(),
                                side: fill_side,
                                price: tr.price,
                                quantity: tr.quantity,
                                fee_amount: tr.fee_amount,
                                fee_currency: tr.fee_currency.clone(),
                                attribution_mode: if by_primary_key {
                                    "exact_primary_key".to_string()
                                } else {
                                    "exact_tuple".to_string()
                                },
                                trade_ts_venue_ms: tr.tdt_venue_ms,
                                t_fill_detected_mono_us: now_us,
                                clock_alignment: csnap.alignment(),
                                realized_pnl_delta_quote: Some(pnl_delta),
                            },
                        });
                        // B3 : si le slot est déjà `Terminal` avec `filled_size_confirmed`, tenter voie (i).
                        // B1/I9 : si le slot est `Live` avec `remaining_qty == 0`, déclencher sa vérification autoritative.
                        match slot.state() {
                            OrderState::Terminal {
                                v,
                                filled_size_confirmed: Some(filled),
                                ..
                            } => {
                                let meta = (
                                    v.client_order_id.clone(),
                                    v.venue_order_id.clone(),
                                    v.local_order_seq,
                                    *filled,
                                );
                                if slot.try_close_terminal_way_i(meta.3).is_ok() {
                                    lifecycle_closes.push((
                                        meta.0,
                                        meta.1,
                                        meta.2,
                                        side,
                                        Some(meta.3),
                                        "terminal_closed_way_i_on_fill",
                                    ));
                                }
                            }
                            OrderState::Live { v }
                                if v.remaining_qty.is_zero()
                                    && !zero_rem_live_targets.iter().any(|(s, _, c, _)| {
                                        *s == side && c == &v.client_order_id
                                    }) =>
                            {
                                zero_rem_live_targets.push((
                                    side,
                                    v.venue_order_id.clone(),
                                    v.client_order_id.clone(),
                                    v.local_order_seq,
                                ));
                            }
                            _ => {}
                        }
                    }
                    (
                        engine_core::AttributionResult::Exact { by_primary_key, .. },
                        Some(CandidateTarget::ReplacedV1(ridx)),
                    ) => {
                        let (fee_base_opt, fee_quote_opt) = split_fee_base_quote(
                            &st.symbol,
                            tr.fee_amount,
                            tr.fee_currency.as_deref(),
                        );
                        let Some(psf) = st.replaced_v1.record_late_fill(
                            ridx,
                            tr.quantity,
                            tr.price,
                            fee_quote_opt.unwrap_or(FixedDecimal::ZERO),
                            fee_base_opt.unwrap_or(FixedDecimal::ZERO),
                            now_us,
                        ) else {
                            pending_esc = Some((
                                QuarantineReason::PrivateTradesAnomaly {
                                    detail_code: "replaced_v1_fill_accounting_error",
                                },
                                true,
                                "replaced_v1_fill_accounting_error",
                            ));
                            break;
                        };
                        let pnl_delta = match st.wap.on_fill(
                            psf.side,
                            tr.price,
                            tr.quantity,
                            fee_quote_opt,
                            fee_base_opt,
                        ) {
                            Ok(d) => d,
                            Err(_) => {
                                pending_esc = Some((
                                    QuarantineReason::PrivateTradesAnomaly {
                                        detail_code: "wap_on_fill_overflow",
                                    },
                                    true,
                                    "wap_on_fill_overflow",
                                ));
                                break;
                            }
                        };
                        if !apply_quote_cash_delta(
                            quote_delta_by_sa,
                            &sa_id,
                            psf.side,
                            tr.price,
                            tr.quantity,
                            fee_quote_opt.unwrap_or(FixedDecimal::ZERO),
                        ) {
                            pending_esc = Some((
                                QuarantineReason::PrivateTradesAnomaly {
                                    detail_code: "quote_delta_overflow",
                                },
                                true,
                                "quote_delta_overflow",
                            ));
                            break;
                        }
                        post_snapshot_fills_by_sa
                            .entry(sa_id.clone())
                            .or_default()
                            .push(psf);
                        st.drift_base.on_fill_or_potentially_filled_terminal(now_us);
                        if let Some(dm) = drift_quote_by_sa.get_mut(&sa_id) {
                            dm.on_fill_or_potentially_filled_terminal(now_us);
                        }
                        let (r_cid, r_vid, r_closed) = st
                            .replaced_v1
                            .entries()
                            .get(ridx)
                            .map(|r| {
                                (
                                    Some(r.version.client_order_id.clone()),
                                    r.version.venue_order_id.clone(),
                                    r.confirmed_closed_mono_us.is_some(),
                                )
                            })
                            .unwrap_or((None, None, false));
                        if r_closed
                            && let Some(ref fz) = st.v1_sync_freeze_until_settled
                            && r_vid.as_deref() == Some(fz.v1_venue_order_id.as_str())
                        {
                            st.v1_sync_freeze_until_settled = None;
                        }
                        let cid_for_markout = tr.client_order_id.clone().or(r_cid);
                        let vid_for_ev = tr.venue_order_id.clone().or(r_vid);
                        // B5 : schedule_own_fill obligatoire sur branche `ReplacedV1`.
                        st.own_markout_fast.schedule_own_fill(
                            cid_for_markout.clone(),
                            tr.trade_id.clone(),
                            psf.side,
                            tr.price,
                            tr.quantity,
                            tr.tdt_venue_ms,
                            pre_mono_us,
                            csnap.alignment(),
                        );
                        enqueue_worker_own_fill(
                            role_worker_tx,
                            pending_worker_own_fills,
                            RoleWorkerMsg::OwnFill {
                                key: pk.clone(),
                                client_order_id: cid_for_markout.clone(),
                                trade_id: tr.trade_id.clone(),
                                side: psf.side,
                                fill_price: tr.price,
                                fill_qty: tr.quantity,
                                trade_epoch_ms: tr.tdt_venue_ms,
                                pre_mono_us,
                                clock_alignment: csnap.alignment(),
                            },
                        );
                        fill_wal_events.push(WalEvent {
                            mono_us: now_us,
                            epoch_ms: now_ms,
                            sub_account_id: Some(sa_id.to_string()),
                            feed_label: Some(label.clone()),
                            record: ExecutionRecord::OwnFillEvent {
                                symbol: st.symbol.clone(),
                                client_order_id: cid_for_markout,
                                venue_order_id: vid_for_ev,
                                trade_id: tr.trade_id.clone(),
                                side: psf.side,
                                price: tr.price,
                                quantity: tr.quantity,
                                fee_amount: tr.fee_amount,
                                fee_currency: tr.fee_currency.clone(),
                                attribution_mode: if by_primary_key {
                                    "replaced_v1_primary_key".to_string()
                                } else {
                                    "replaced_v1_tuple".to_string()
                                },
                                trade_ts_venue_ms: tr.tdt_venue_ms,
                                t_fill_detected_mono_us: now_us,
                                clock_alignment: csnap.alignment(),
                                realized_pnl_delta_quote: Some(pnl_delta),
                            },
                        });
                    }
                    (engine_core::AttributionResult::UnknownSide, _) => {
                        pending_esc = Some((
                            QuarantineReason::PrivateTradesAnomaly {
                                detail_code: "private_trades_unknown_side",
                            },
                            true,
                            "private_trades_unknown_side",
                        ));
                        break;
                    }
                    (engine_core::AttributionResult::PrimaryKeyMismatch, _) => {
                        pending_esc = Some((
                            QuarantineReason::PrivateTradesAnomaly {
                                detail_code: "private_trades_primary_key_mismatch",
                            },
                            true,
                            "private_trades_primary_key_mismatch",
                        ));
                        break;
                    }
                    (engine_core::AttributionResult::InconsistentOrderId, _) => {
                        pending_esc = Some((
                            QuarantineReason::PrivateTradesAnomaly {
                                detail_code: "private_trades_inconsistent_order_id",
                            },
                            true,
                            "private_trades_inconsistent_order_id",
                        ));
                        break;
                    }
                    (
                        engine_core::AttributionResult::CollisionNeedsFilledSizeDisambiguation {
                            ..
                        },
                        _,
                    ) => {
                        pending_esc = Some((
                            QuarantineReason::PrivateTradesAnomaly {
                                detail_code: "private_trades_collision_unresolved",
                            },
                            true,
                            "private_trades_collision_unresolved",
                        ));
                        break;
                    }
                    (engine_core::AttributionResult::Unmatched, _)
                    | (engine_core::AttributionResult::Exact { .. }, None) => {
                        pending_esc = Some((
                            QuarantineReason::PrivateTradesAnomaly {
                                detail_code: "private_trades_unmatched_fill",
                            },
                            true,
                            "private_trades_unmatched_fill",
                        ));
                        break;
                    }
                }
            }

            // B3 : après tout poll calibré réussi non tronqué, tenter la clôture voie (ii).
            if pending_esc.is_none() {
                for (slot, side) in [
                    (&mut st.bid_slot, ExecOrderSide::Buy),
                    (&mut st.ask_slot, ExecOrderSide::Sell),
                ] {
                    if let OrderState::Terminal {
                        v,
                        closed_ts_ms,
                        closed_mono_us,
                        ..
                    } = slot.state()
                    {
                        let meta = (
                            v.client_order_id.clone(),
                            v.venue_order_id.clone(),
                            v.local_order_seq,
                            v.sent_ts_ms,
                            *closed_ts_ms,
                            *closed_mono_us,
                        );
                        if let Some(proof) = st
                            .private_trades_tracker
                            .verify_terminal_close_way_ii(meta.3, meta.4, meta.5, &csnap, cfg)
                            && slot.close_terminal_way_ii(proof).is_ok()
                        {
                            lifecycle_closes.push((
                                meta.0,
                                meta.1,
                                meta.2,
                                side,
                                None,
                                "terminal_closed_way_ii",
                            ));
                        }
                    }
                }

                let mut newly_closed_v1_vids = Vec::new();
                for ridx in 0..st.replaced_v1.entries().len() {
                    let meta = st.replaced_v1.entries().get(ridx).and_then(|r| {
                        if r.confirmed_closed_mono_us.is_some() {
                            return None;
                        }
                        Some((
                            r.version.sent_ts_ms,
                            r.closed_ts_ms,
                            r.closed_mono_us,
                            r.version.venue_order_id.clone(),
                        ))
                    });
                    if let Some((sent_ts, closed_ts, closed_mono, vid_opt)) = meta
                        && let Some(proof) = st.private_trades_tracker.verify_terminal_close_way_ii(
                            sent_ts,
                            closed_ts,
                            closed_mono,
                            &csnap,
                            cfg,
                        )
                    {
                        st.replaced_v1.mark_way_ii_closed(ridx, proof, now_us);
                        if let Some(v) = vid_opt {
                            newly_closed_v1_vids.push(v);
                        }
                    }
                }
                if let Some(ref fz) = st.v1_sync_freeze_until_settled
                    && newly_closed_v1_vids
                        .iter()
                        .any(|v| v == &fz.v1_venue_order_id)
                {
                    st.v1_sync_freeze_until_settled = None;
                }
            }
        }
        Err(PrivateTradesPollFailure::Escalation(esc)) => {
            out.truncated = true;
            if matches!(esc, PrivateTradesEscalation::PaginationTruncated) {
                rt.metrics
                    .pagination_truncated_count
                    .fetch_add(1, Ordering::Relaxed);
            }
            pending_esc = Some((
                QuarantineReason::PrivateTradesAnomaly {
                    detail_code: esc.code(),
                },
                true,
                esc.code(),
            ));
        }
        Err(PrivateTradesPollFailure::Read(read_err)) => {
            out.truncated = true;
            match read_err {
                RuntimeReadError::PrivateTrades(cls) => match cls {
                    PrivateTradesErrorClass::NotFoundSymbol => {
                        pending_esc = Some((
                            QuarantineReason::PrivateTradesNotFound,
                            false,
                            QuarantineReason::PrivateTradesNotFound.code(),
                        ));
                    }
                    PrivateTradesErrorClass::StructuralHttpError { .. } => {
                        pending_esc = Some((
                            QuarantineReason::PrivateTradesStructuralHttp,
                            false,
                            QuarantineReason::PrivateTradesStructuralHttp.code(),
                        ));
                    }
                    PrivateTradesErrorClass::SchemaDecodeError => {
                        pending_esc = Some((
                            QuarantineReason::PrivateTradesSchemaError,
                            false,
                            QuarantineReason::PrivateTradesSchemaError.code(),
                        ));
                    }
                    PrivateTradesErrorClass::Fatal { sub_account_wide } => {
                        pending_esc = Some((
                            QuarantineReason::FatalError { sub_account_wide },
                            false,
                            QuarantineReason::FatalError { sub_account_wide }.code(),
                        ));
                    }
                    PrivateTradesErrorClass::InvalidLocalQuery => {
                        pending_esc = Some((
                            QuarantineReason::PrivateTradesAnomaly {
                                detail_code: "private_trades_invalid_local_query",
                            },
                            true,
                            "private_trades_invalid_local_query",
                        ));
                    }
                    PrivateTradesErrorClass::Transient
                    | PrivateTradesErrorClass::RateLimited { .. } => {
                        let since = *st.priv_trades_failing_since_mono_us.get_or_insert(now_us);
                        if now_us.saturating_sub(since)
                            >= cfg.reconcile_timeout_ms.saturating_mul(1_000)
                        {
                            pending_esc = Some((
                                QuarantineReason::PersistentTransportTimeout {
                                    sub_account_wide: false,
                                },
                                false,
                                QuarantineReason::PersistentTransportTimeout {
                                    sub_account_wide: false,
                                }
                                .code(),
                            ));
                        }
                    }
                },
                RuntimeReadError::Revx {
                    kind,
                    shared_client_fatal,
                    ..
                } => match kind {
                    revx_client::ErrorKind::Fatal => {
                        pending_esc = Some((
                            QuarantineReason::FatalError {
                                sub_account_wide: shared_client_fatal,
                            },
                            false,
                            QuarantineReason::FatalError {
                                sub_account_wide: shared_client_fatal,
                            }
                            .code(),
                        ));
                    }
                    revx_client::ErrorKind::InvalidRequest => {
                        pending_esc = Some((
                            QuarantineReason::PrivateTradesAnomaly {
                                detail_code: "private_trades_invalid_request",
                            },
                            true,
                            "private_trades_invalid_request",
                        ));
                    }
                    _ => {
                        let since = *st.priv_trades_failing_since_mono_us.get_or_insert(now_us);
                        if now_us.saturating_sub(since)
                            >= cfg.reconcile_timeout_ms.saturating_mul(1_000)
                        {
                            pending_esc = Some((
                                QuarantineReason::PersistentTransportTimeout {
                                    sub_account_wide: false,
                                },
                                false,
                                QuarantineReason::PersistentTransportTimeout {
                                    sub_account_wide: false,
                                }
                                .code(),
                            ));
                        }
                    }
                },
                RuntimeReadError::ParseError(_) => {
                    pending_esc = Some((
                        QuarantineReason::PrivateTradesSchemaError,
                        false,
                        QuarantineReason::PrivateTradesSchemaError.code(),
                    ));
                }
            }
        }
    }

    if clock_anomaly_alert {
        let _ = ectx
            .wal
            .send_control(WalEvent {
                mono_us: now_us,
                epoch_ms: now_ms,
                sub_account_id: Some(sa_id.to_string()),
                feed_label: Some(label.clone()),
                record: ExecutionRecord::RiskEvent {
                    kind: RiskEventKind::ClockUncalibrated,
                    symbol: Some(sym.clone()),
                    sticky: false,
                    severity: RiskSeverity::Warning,
                    detail_redacted: "private_trades_venue_clock_anomaly".to_string(),
                    observed_value: None,
                    threshold_value: None,
                },
            })
            .await;
    }

    for ev in fill_wal_events {
        let _ = ectx.wal.send_control(ev).await;
    }
    for (cid, vid, seq, side, filled_opt, reason) in lifecycle_closes {
        out.closed_slot = true;
        emit_terminal_close_lifecycle(
            ectx.wal, &sa_id, &label, &sym, cid, vid, seq, side, filled_opt, reason, now_us, now_ms,
        )
        .await;
    }

    if pending_esc.is_none() {
        for (side, vid_opt, cid, seq) in zero_rem_live_targets {
            let (closed, wf) = verify_and_close_zero_remaining_live_slot(
                ectx,
                pk,
                rt,
                Some(drift_quote_by_sa),
                side,
                vid_opt,
                cid,
                seq,
                now_us,
                now_ms,
                cfg,
            )
            .await;
            if closed {
                out.closed_slot = true;
            }
            if wf {
                out.wal_fatal = true;
            }
        }
    }

    if let Some((reason, q_slots, detail_code)) = pending_esc {
        out.truncated = true;
        if apply_quarantine_escalation(
            ectx,
            pk,
            reason,
            now_us,
            now_ms,
            None,
            q_slots,
            false,
            None,
            None,
            Some(detail_code),
        )
        .await
        {
            out.wal_fatal = true;
        }
    }

    out
}

/// Réconcilie un slot `OrderState::Ambiguous` avec backoff exponentiel + jitter,
/// respect `Retry-After`, propagation d'erreurs et évaluation exacte de `v1_partial_fill_breaks_v2` (I1).
#[allow(clippy::too_many_arguments)]
async fn reconcile_ambiguous_slot(
    ectx: &mut EscalationCtx<'_>,
    sub_accounts: &BTreeMap<SubAccountId, Arc<SubAccountRuntime>>,
    post_snapshot_fills_by_sa: &BTreeMap<SubAccountId, Vec<PostSnapshotFill>>,
    pk: &PairKey,
    side: ExecOrderSide,
    amb_origin: AmbiguousOrigin,
    started_us: u64,
    intent_ms: u64,
    now_us: u64,
    now_ms: u64,
    cfg: &EngineConfig,
    jitter_nonce: u64,
) -> (bool /*wal_fatal*/, bool /*closed_any*/) {
    let mut wal_fatal = false;
    let mut closed_any = false;
    let side_idx = side_to_idx(side);
    let Some((sa_id, sym, label, was_from_transient)) = ectx.pairs_state.get(pk).map(|st| {
        (
            st.sub_account_id.clone(),
            st.symbol.clone(),
            st.label.clone(),
            st.amb_from_transient
                .get(side_idx)
                .copied()
                .unwrap_or(false),
        )
    }) else {
        return (false, false);
    };
    let Some(rt) = sub_accounts.get(&sa_id).cloned() else {
        return (false, false);
    };

    // Calcul réel `v1_partial_fill_breaks_v2` et `v1_sync_terminal_deadline_exceeded` (I1).
    let (v1_breaks_v2, v1_deadline_exceeded) = match &amb_origin {
        AmbiguousOrigin::Replace { v2, .. } => {
            let v1_dead = ectx
                .pairs_state
                .get(pk)
                .and_then(|st| {
                    st.pending_replace_v1_closed_mono_us
                        .get(side_idx)
                        .and_then(Option::as_ref)
                })
                .is_some_and(|(_, closed_us)| {
                    now_us.saturating_sub(*closed_us)
                        >= cfg.terminal_deadline_ms().saturating_mul(1_000)
                });
            let sa_res_slots = build_sa_reservation_slots(&sa_id, ectx.pairs_state);
            let fills = post_snapshot_fills_by_sa
                .get(&sa_id)
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            let (avail_b, avail_q) = match rt.latest_balance_snapshot() {
                Some(bal) => {
                    match compute_local_reservations(bal.t_send_mono_us, &sa_res_slots, fills) {
                        Ok(res) => {
                            let b = bal
                                .by_currency
                                .get(&sym.base().to_ascii_uppercase())
                                .map(|x| x.available)
                                .unwrap_or(FixedDecimal::ZERO)
                                .checked_sub(res.base)
                                .unwrap_or(FixedDecimal::ZERO);
                            let q = bal
                                .by_currency
                                .get(&sym.quote().to_ascii_uppercase())
                                .map(|x| x.available)
                                .unwrap_or(FixedDecimal::ZERO)
                                .checked_sub(res.quote)
                                .unwrap_or(FixedDecimal::ZERO);
                            (b, q)
                        }
                        Err(_) => (FixedDecimal::ZERO, FixedDecimal::ZERO),
                    }
                }
                None => (FixedDecimal::ZERO, FixedDecimal::ZERO),
            };
            let breaks = if let Some(st) = ectx.pairs_state.get(pk) {
                let role_st = ectx
                    .role_allocator
                    .state(pk)
                    .unwrap_or(PairRoleState::SensorOnly);
                let ref_p = st.last_valid_mid.map_or(v2.price, |m| m.max(v2.price));
                let inv_q_abs = st
                    .wap
                    .inv_base
                    .checked_mul_rounded(
                        SignedDecimal::from_unsigned(ref_p),
                        18,
                        engine_core::SignedRoundingMode::CeilPosInf,
                    )
                    .map(|s| s.abs().magnitude())
                    .unwrap_or(cfg.max_abs_inventory_quote);
                let reduce_only_blocks_buy = (role_st == PairRoleState::Draining
                    || is_reduce_only_active(inv_q_abs, role_st, cfg))
                    && !st.wap.inv_base.is_negative();
                let proj_res: Result<(FixedDecimal, FixedDecimal), domain::DomainError> = (|| {
                    let target_exp = pair_exposure_input(st)?;
                    let buy_worst = st
                        .wap
                        .inv_base
                        .checked_add(SignedDecimal::from_unsigned(target_exp.resting_buy_base))?
                        .abs()
                        .magnitude();
                    let sell_worst = st
                        .wap
                        .inv_base
                        .checked_sub(SignedDecimal::from_unsigned(target_exp.resting_sell_base))?
                        .abs()
                        .magnitude();
                    let proj_pair_q = buy_worst.max(sell_worst).checked_mul_rounded(
                        ref_p,
                        18,
                        RoundingMode::Ceil,
                    )?;
                    let mut proj_gross_q = proj_pair_q;
                    for other in build_other_pair_exposures(pk, ectx.pairs_state)? {
                        if let Some(op) = other
                            .mid
                            .or(other.last_valid_mid)
                            .or(other.max_resting_order_price)
                        {
                            let ob = other
                                .inv_base_signed
                                .checked_add(SignedDecimal::from_unsigned(other.resting_buy_base))?
                                .abs()
                                .magnitude();
                            let os = other
                                .inv_base_signed
                                .checked_sub(SignedDecimal::from_unsigned(other.resting_sell_base))?
                                .abs()
                                .magnitude();
                            let oq = ob.max(os).checked_mul_rounded(op, 18, RoundingMode::Ceil)?;
                            proj_gross_q = proj_gross_q.checked_add(oq)?;
                        }
                    }
                    Ok((proj_pair_q, proj_gross_q))
                })(
                );
                match proj_res {
                    Ok((proj_pair_q, proj_gross_q)) => check_v1_partial_fill_breaks_v2(
                        v2.side,
                        v2.remaining_qty,
                        v2.price,
                        st.wap.inv_base,
                        avail_b,
                        avail_q,
                        proj_pair_q,
                        proj_gross_q,
                        reduce_only_blocks_buy,
                        cfg,
                    ),
                    Err(_) => true,
                }
            } else {
                true
            };
            (breaks, v1_dead)
        }
        _ => (false, false),
    };

    let rec_res = rt
        .reconcile_ambiguous_detailed(
            &sym,
            &amb_origin,
            started_us,
            intent_ms,
            now_ms,
            cfg,
            v1_breaks_v2,
            v1_deadline_exceeded,
        )
        .await;

    let dur_ms = now_us.saturating_sub(started_us) / 1_000;
    match rec_res {
        Ok((decision, pages_scanned, truncated, v1_obs, _c_new_obs)) => {
            if truncated {
                rt.metrics
                    .pagination_truncated_count
                    .fetch_add(1, Ordering::Relaxed);
                let _ = ectx
                    .wal
                    .send_control(WalEvent {
                        mono_us: now_us,
                        epoch_ms: now_ms,
                        sub_account_id: Some(sa_id.to_string()),
                        feed_label: Some(label.clone()),
                        record: ExecutionRecord::RiskEvent {
                            kind: RiskEventKind::PaginationTruncated,
                            symbol: Some(sym.clone()),
                            sticky: false,
                            severity: RiskSeverity::Warning,
                            detail_redacted: "reconcile_pagination_truncated".to_string(),
                            observed_value: None,
                            threshold_value: None,
                        },
                    })
                    .await;
            }
            if matches!(&amb_origin, AmbiguousOrigin::Replace { .. })
                && let Some(ObservedOrderState::Terminal { venue_order_id, .. }) = v1_obs
                && let Some(st) = ectx.pairs_state.get_mut(pk)
                && let Some(slot_ts) = st.pending_replace_v1_closed_mono_us.get_mut(side_idx)
                && slot_ts.is_none()
            {
                *slot_ts = Some((venue_order_id, now_us));
            }

            let is_continue = matches!(decision, ReconcileDecision::ContinueScanning);
            let outcome_label = if is_continue {
                "continue_scanning"
            } else {
                "resolved"
            };
            let v1_sync_info = match (&decision, &amb_origin) {
                (
                    ReconcileDecision::AdoptV2LiveWithV1SyncFreeze {
                        v2_venue_order_id,
                        cancel_v2_immediately,
                        ..
                    },
                    AmbiguousOrigin::Replace { v1, v2 },
                ) => Some((
                    v1.clone(),
                    v2_venue_order_id.clone(),
                    v2.client_order_id.clone(),
                    v2.local_order_seq,
                    *cancel_v2_immediately,
                )),
                _ => None,
            };

            let (follow_up, captured_v1_closed) = match ectx.pairs_state.get_mut(pk) {
                Some(st) => {
                    let prev_v1_closed = st
                        .pending_replace_v1_closed_mono_us
                        .get(side_idx)
                        .and_then(Clone::clone);
                    let slot = match side {
                        ExecOrderSide::Buy => &mut st.bid_slot,
                        ExecOrderSide::Sell => &mut st.ask_slot,
                    };
                    let res = apply_reconcile_decision(
                        slot,
                        &amb_origin,
                        decision,
                        now_us,
                        now_ms,
                        &rt.metrics,
                    );
                    if is_continue {
                        let cur_bo = st
                            .amb_backoff_ms
                            .get(side_idx)
                            .copied()
                            .unwrap_or(AMB_BACKOFF_INITIAL_MS);
                        let next_bo = cur_bo.saturating_mul(2).min(AMB_BACKOFF_MAX_MS);
                        let jitter = det_jitter_ms(jitter_nonce ^ now_us, cur_bo / 4);
                        if let (Some(bo), Some(due)) = (
                            st.amb_backoff_ms.get_mut(side_idx),
                            st.next_amb_reconcile_mono_us.get_mut(side_idx),
                        ) {
                            *bo = next_bo;
                            *due = Some(now_us.saturating_add(
                                cur_bo.saturating_add(jitter).saturating_mul(1_000),
                            ));
                        }
                    } else {
                        clear_ambiguous_schedule(st, side_idx);
                    }
                    (res, prev_v1_closed)
                }
                None => (ReconcileFollowUp::default(), None),
            };

            if follow_up.resolved_ok && was_from_transient {
                rt.metrics
                    .reconciled_transient_count
                    .fetch_add(1, Ordering::Relaxed);
            }

            if let Some((cid, vid, seq, filled, reason)) = follow_up.closed_terminal {
                closed_any = true;
                emit_terminal_close_lifecycle(
                    ectx.wal,
                    &sa_id,
                    &label,
                    &sym,
                    cid,
                    vid,
                    seq,
                    side,
                    Some(filled),
                    reason,
                    now_us,
                    now_ms,
                )
                .await;
            }

            // Enregistrer `V1` remplacé + gel sync `V1` borné par `terminal_deadline_ms` depuis `v1_closed_mono_us`.
            let mut v1_cap_err: Option<&'static str> = None;
            if let Some((v1_ver, _v2_vid, _v2_cid, _v2_seq, cancel_v2)) = v1_sync_info
                && let Some(st) = ectx.pairs_state.get_mut(pk)
            {
                let v1_vid = v1_ver.venue_order_id.clone();
                if let Err(code) =
                    st.replaced_v1
                        .record_replaced(st.symbol.clone(), v1_ver, now_us, now_ms)
                {
                    v1_cap_err = Some(code);
                } else if let Some(vid) = v1_vid {
                    let v1_closed_mono_us = captured_v1_closed
                        .as_ref()
                        .filter(|(cv, _)| cv == &vid)
                        .map(|(_, ts)| *ts)
                        .unwrap_or(now_us);
                    st.v1_sync_freeze_until_settled = Some(V1SyncFreeze {
                        v1_venue_order_id: vid,
                        side,
                        v1_closed_mono_us,
                    });
                }
                if cancel_v2 {
                    let handle_opt = ectx.actor_handles.get(&sa_id);
                    let slot = match side {
                        ExecOrderSide::Buy => &mut st.bid_slot,
                        ExecOrderSide::Sell => &mut st.ask_slot,
                    };
                    dispatch_tracked_escalation_cancel_or_quarantine(
                        slot,
                        &st.key,
                        &st.label,
                        &st.symbol,
                        side,
                        handle_opt,
                        ectx.actor_ev_tx,
                        QuarantineReason::OrderSlotQuarantined {
                            detail_code: "reconcile_v1_breaks_v2",
                        },
                        ectx.startup_quarantined_orphan_ids.get(&sa_id),
                        now_us,
                        now_ms,
                    );
                }
            }

            let mut sent_vids: Vec<String> = Vec::with_capacity(follow_up.cancels.len());
            if let Some(handle) = ectx.actor_handles.get(&sa_id) {
                for (vid, cid, seq, reason) in follow_up.cancels {
                    if send_cancel_direct(
                        handle,
                        &sym,
                        &label,
                        side,
                        vid.clone(),
                        cid,
                        seq,
                        now_us,
                        reason,
                    ) {
                        sent_vids.push(vid);
                    }
                }
            }

            let _ = ectx
                .wal
                .send_control(WalEvent {
                    mono_us: now_us,
                    epoch_ms: now_ms,
                    sub_account_id: Some(sa_id.to_string()),
                    feed_label: Some(label.clone()),
                    record: ExecutionRecord::ReconciliationEvent {
                        symbol: sym.clone(),
                        origin: "ambiguous_slot".to_string(),
                        client_order_id: None,
                        venue_order_id: None,
                        outcome: outcome_label.to_string(),
                        pages_scanned,
                        truncated,
                        reconcile_duration_ms: dur_ms,
                        detail_redacted: if truncated {
                            "pagination_truncated".to_string()
                        } else {
                            outcome_label.to_string()
                        },
                    },
                })
                .await;

            if let Some(code) = v1_cap_err
                && apply_quarantine_escalation(
                    ectx,
                    pk,
                    QuarantineReason::PrivateTradesAnomaly { detail_code: code },
                    now_us,
                    now_ms,
                    Some(side),
                    true,
                    false,
                    None,
                    None,
                    Some(code),
                )
                .await
            {
                wal_fatal = true;
            }
            if let Some(reason) = follow_up.escalated {
                let action = ectx.role_allocator.escalate_quarantine(pk, reason, now_us);
                if finalize_quarantine_action_with_sent_vids(
                    ectx,
                    pk,
                    reason,
                    action,
                    now_us,
                    now_ms,
                    Some(side),
                    false,
                    false,
                    None,
                    None,
                    None,
                    &sent_vids,
                )
                .await
                {
                    wal_fatal = true;
                }
            }
        }
        Err(read_err) => {
            if let Some(st) = ectx.pairs_state.get_mut(pk)
                && let Some(trans) = st.amb_from_transient.get_mut(side_idx)
            {
                *trans = true;
            }
            let _ = ectx
                .wal
                .send_control(WalEvent {
                    mono_us: now_us,
                    epoch_ms: now_ms,
                    sub_account_id: Some(sa_id.to_string()),
                    feed_label: Some(label),
                    record: ExecutionRecord::ReconciliationEvent {
                        symbol: sym,
                        origin: "ambiguous_slot".to_string(),
                        client_order_id: None,
                        venue_order_id: None,
                        outcome: "read_error".to_string(),
                        pages_scanned: 0,
                        truncated: true,
                        reconcile_duration_ms: dur_ms,
                        detail_redacted: match &read_err {
                            RuntimeReadError::Revx { kind, .. } => format!("{kind:?}"),
                            RuntimeReadError::PrivateTrades(c) => format!("{c:?}"),
                            RuntimeReadError::ParseError(m) => (*m).to_string(),
                        },
                    },
                })
                .await;

            match read_err {
                RuntimeReadError::Revx {
                    kind: revx_client::ErrorKind::Fatal,
                    shared_client_fatal,
                    ..
                } => {
                    if apply_quarantine_escalation(
                        ectx,
                        pk,
                        QuarantineReason::FatalError {
                            sub_account_wide: shared_client_fatal,
                        },
                        now_us,
                        now_ms,
                        Some(side),
                        true,
                        false,
                        None,
                        None,
                        None,
                    )
                    .await
                    {
                        wal_fatal = true;
                    }
                }
                err if dur_ms >= cfg.reconcile_timeout_ms => {
                    if let Some(st) = ectx.pairs_state.get_mut(pk) {
                        clear_ambiguous_schedule(st, side_idx);
                    }
                    let _ = err;
                    if apply_quarantine_escalation(
                        ectx,
                        pk,
                        QuarantineReason::PersistentTransportTimeout {
                            sub_account_wide: false,
                        },
                        now_us,
                        now_ms,
                        Some(side),
                        true,
                        false,
                        None,
                        None,
                        None,
                    )
                    .await
                    {
                        wal_fatal = true;
                    }
                }
                RuntimeReadError::Revx {
                    kind: revx_client::ErrorKind::RateLimited,
                    retry_after_ms,
                    ..
                } => {
                    let wait_ms = retry_after_ms.unwrap_or(DEFAULT_RETRY_AFTER_MS);
                    if let Some(st) = ectx.pairs_state.get_mut(pk)
                        && let Some(due) = st.next_amb_reconcile_mono_us.get_mut(side_idx)
                    {
                        *due = Some(now_us.saturating_add(wait_ms.saturating_mul(1_000)));
                    }
                }
                _ => {
                    if let Some(st) = ectx.pairs_state.get_mut(pk) {
                        let cur_bo = st
                            .amb_backoff_ms
                            .get(side_idx)
                            .copied()
                            .unwrap_or(AMB_BACKOFF_INITIAL_MS);
                        let next_bo = cur_bo.saturating_mul(2).min(AMB_BACKOFF_MAX_MS);
                        let jitter = det_jitter_ms(jitter_nonce ^ now_us, cur_bo / 4);
                        if let (Some(bo), Some(due)) = (
                            st.amb_backoff_ms.get_mut(side_idx),
                            st.next_amb_reconcile_mono_us.get_mut(side_idx),
                        ) {
                            *bo = next_bo;
                            *due = Some(now_us.saturating_add(
                                cur_bo.saturating_add(jitter).saturating_mul(1_000),
                            ));
                        }
                    }
                }
            }
        }
    }

    (wal_fatal, closed_any)
}

/// Voie `(i)` périodique pour `Terminal` / `ReplacedV1`, vérification des slots `Live`
/// à `remaining_qty == 0` et sortie condition `(a)` seule pour `OrderState::Quarantined`
/// (sans lever `PairRole::Quarantined`, B3).
async fn reconcile_terminal_and_quarantined_slots(
    ectx: &mut EscalationCtx<'_>,
    pk: &PairKey,
    rt: &Arc<SubAccountRuntime>,
    now_us: u64,
    now_ms: u64,
    cfg: &EngineConfig,
) -> ReconcileSlotsOutcome {
    let mut out = ReconcileSlotsOutcome::default();
    let Some((sa_id, sym, label, zero_rem_targets, term_targets, v1_targets, q_targets)) =
        ectx.pairs_state.get(pk).map(|st| {
            let mut zero_rem = Vec::new();
            let mut terms = Vec::new();
            let mut qs = Vec::new();
            for (slot, side) in [
                (&st.bid_slot, ExecOrderSide::Buy),
                (&st.ask_slot, ExecOrderSide::Sell),
            ] {
                match slot.state() {
                    OrderState::Live { v } if v.remaining_qty.is_zero() => {
                        zero_rem.push((
                            side,
                            v.venue_order_id.clone(),
                            v.client_order_id.clone(),
                            v.local_order_seq,
                        ));
                    }
                    OrderState::Terminal {
                        v,
                        filled_size_confirmed: None,
                        closed_mono_us,
                        ..
                    } => {
                        if let Some(vid) = v.venue_order_id.clone() {
                            terms.push((
                                side,
                                vid,
                                v.client_order_id.clone(),
                                v.local_order_seq,
                                *closed_mono_us,
                            ));
                        }
                    }
                    OrderState::Quarantined { origin, .. } => {
                        let is_orphan =
                            matches!(origin, engine_core::QuarantinedOrigin::StartupOrphan { .. });
                        qs.push((side, origin.clone(), is_orphan));
                    }
                    _ => {}
                }
            }
            let mut v1s = Vec::new();
            for (idx, rec) in st.replaced_v1.entries().iter().enumerate() {
                if rec.confirmed_closed_mono_us.is_none()
                    && let Some(vid) = rec.version.venue_order_id.clone()
                {
                    v1s.push((idx, vid));
                }
            }
            (
                st.sub_account_id.clone(),
                st.symbol.clone(),
                st.label.clone(),
                zero_rem,
                terms,
                v1s,
                qs,
            )
        })
    else {
        return out;
    };

    // 0) Clôture autoritative des slots `Live` dont `remaining_qty == 0` (B1/B3/I9).
    for (side, vid_opt, cid, seq) in zero_rem_targets {
        let (closed, wf) = verify_and_close_zero_remaining_live_slot(
            ectx, pk, rt, None, side, vid_opt, cid, seq, now_us, now_ms, cfg,
        )
        .await;
        if closed {
            out.closed_any = true;
        }
        if wf {
            out.wal_fatal = true;
        }
    }

    // 1) Voie `(i)` sur les slots `Terminal` sans `filled_size_confirmed`.
    for (side, vid, cid, seq, _closed_us) in term_targets {
        match rt.fetch_order_with_404_retries(&vid).await {
            Ok(Some(parsed)) => {
                if let ObservedOrderState::Terminal {
                    filled_size: Some(filled),
                    ..
                } = parsed.state
                {
                    let closed = ectx.pairs_state.get_mut(pk).is_some_and(|st| {
                        let slot = match side {
                            ExecOrderSide::Buy => &mut st.bid_slot,
                            ExecOrderSide::Sell => &mut st.ask_slot,
                        };
                        slot.try_close_terminal_way_i(filled).is_ok()
                    });
                    if closed {
                        out.closed_any = true;
                        emit_terminal_close_lifecycle(
                            ectx.wal,
                            &sa_id,
                            &label,
                            &sym,
                            cid,
                            Some(vid),
                            seq,
                            side,
                            Some(filled),
                            "terminal_closed_way_i",
                            now_us,
                            now_ms,
                        )
                        .await;
                    }
                }
            }
            Ok(None) => {}
            Err(RuntimeReadError::Revx {
                kind: revx_client::ErrorKind::Fatal,
                shared_client_fatal,
                ..
            }) => {
                if apply_quarantine_escalation(
                    ectx,
                    pk,
                    QuarantineReason::FatalError {
                        sub_account_wide: shared_client_fatal,
                    },
                    now_us,
                    now_ms,
                    Some(side),
                    false,
                    false,
                    None,
                    None,
                    None,
                )
                .await
                {
                    out.wal_fatal = true;
                }
            }
            Err(_) => {}
        }
    }

    // 2) Voie `(i)` sur les `ReplacedV1` encore ouverts (erreurs propagées/journalisées, zéro `Err(_)` avalé).
    for (idx, vid) in v1_targets {
        match rt.fetch_order_with_404_retries(&vid).await {
            Ok(Some(parsed)) => {
                if let ObservedOrderState::Terminal {
                    filled_size: Some(filled),
                    ..
                } = parsed.state
                    && let Some(st) = ectx.pairs_state.get_mut(pk)
                {
                    st.replaced_v1
                        .mark_filled_size_confirmed(idx, filled, now_us);
                    let is_closed = st
                        .replaced_v1
                        .entries()
                        .get(idx)
                        .is_some_and(|r| r.confirmed_closed_mono_us.is_some());
                    if is_closed
                        && let Some(ref fz) = st.v1_sync_freeze_until_settled
                        && fz.v1_venue_order_id == vid
                    {
                        st.v1_sync_freeze_until_settled = None;
                    }
                }
            }
            Ok(None) => {}
            Err(RuntimeReadError::Revx {
                kind: revx_client::ErrorKind::Fatal,
                shared_client_fatal,
                ..
            }) => {
                if apply_quarantine_escalation(
                    ectx,
                    pk,
                    QuarantineReason::FatalError {
                        sub_account_wide: shared_client_fatal,
                    },
                    now_us,
                    now_ms,
                    None,
                    false,
                    false,
                    None,
                    None,
                    None,
                )
                .await
                {
                    out.wal_fatal = true;
                }
            }
            Err(read_err) => {
                let detail = match &read_err {
                    RuntimeReadError::Revx { kind, .. } => format!("replaced_v1_lookup_{kind:?}"),
                    RuntimeReadError::PrivateTrades(c) => format!("replaced_v1_lookup_{c:?}"),
                    RuntimeReadError::ParseError(m) => format!("replaced_v1_lookup_{m}"),
                };
                let _ = ectx
                    .wal
                    .send_control(WalEvent {
                        mono_us: now_us,
                        epoch_ms: now_ms,
                        sub_account_id: Some(sa_id.to_string()),
                        feed_label: Some(label.clone()),
                        record: ExecutionRecord::ReconciliationEvent {
                            symbol: sym.clone(),
                            origin: "replaced_v1_lookup".to_string(),
                            client_order_id: None,
                            venue_order_id: Some(vid),
                            outcome: "read_error".to_string(),
                            pages_scanned: 0,
                            truncated: true,
                            reconcile_duration_ms: 0,
                            detail_redacted: detail,
                        },
                    })
                    .await;
            }
        }
    }

    // 3) Sortie condition `(a)` seule pour `OrderState::Quarantined` (ne lève JAMAIS `PairRole::Quarantined`).
    if q_targets.is_empty() {
        return out;
    }
    let active_res = rt
        .fetch_active_orders_paginated(Some(&sym), cfg.max_reconcile_pages)
        .await;
    let start_ms = now_ms.saturating_sub(cfg.reconcile_margin_ms.saturating_add(3_600_000));
    let hist_res = rt
        .fetch_historical_orders_paginated(
            &sym,
            start_ms,
            now_ms.max(start_ms),
            cfg.max_reconcile_pages,
        )
        .await;
    let (Ok(active), Ok(hist)) = (active_res, hist_res) else {
        return out;
    };
    let scan_complete = !active.truncated && !hist.truncated;

    for (side, q_origin, is_orphan) in q_targets {
        let is_replace_origin = matches!(&q_origin, engine_core::QuarantinedOrigin::Replace { .. });
        let versions: Vec<OrderVersion> = match &q_origin {
            engine_core::QuarantinedOrigin::Place { v }
            | engine_core::QuarantinedOrigin::Cancel { v }
            | engine_core::QuarantinedOrigin::TerminalTimeout { v, .. }
            | engine_core::QuarantinedOrigin::StartupOrphan { v } => vec![v.clone()],
            engine_core::QuarantinedOrigin::Replace { v1, v2 } => {
                vec![v1.clone(), (**v2).clone()]
            }
        };
        let mut live_found: Vec<(OrderVersion, String)> = Vec::new();
        let mut term_found: Vec<(
            OrderVersion,
            String,
            engine_core::TerminalStatus,
            Option<FixedDecimal>,
        )> = Vec::new();
        let mut lookup_incomplete = false;

        for ver in &versions {
            let cid_t = ver.client_order_id.trim();
            let vid_t = ver
                .venue_order_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let mut obs = if let Some(o) = active.orders.iter().find(|o| {
                o.client_order_id.as_deref() == Some(cid_t)
                    || (vid_t.is_some() && Some(o.venue_order_id.as_str()) == vid_t)
            }) {
                o.state.clone()
            } else if let Some(o) = hist.orders.iter().find(|o| {
                o.client_order_id.as_deref() == Some(cid_t)
                    || (vid_t.is_some() && Some(o.venue_order_id.as_str()) == vid_t)
            }) {
                o.state.clone()
            } else {
                ObservedOrderState::Absent
            };

            if matches!(obs, ObservedOrderState::Absent)
                && let Some(vid) = vid_t
            {
                match rt.fetch_order_with_404_retries(vid).await {
                    Ok(Some(p)) => obs = p.state,
                    Ok(None) => {}
                    Err(RuntimeReadError::Revx {
                        kind: revx_client::ErrorKind::Fatal,
                        shared_client_fatal,
                        ..
                    }) => {
                        lookup_incomplete = true;
                        if apply_quarantine_escalation(
                            ectx,
                            pk,
                            QuarantineReason::FatalError {
                                sub_account_wide: shared_client_fatal,
                            },
                            now_us,
                            now_ms,
                            Some(side),
                            false,
                            false,
                            None,
                            None,
                            None,
                        )
                        .await
                        {
                            out.wal_fatal = true;
                        }
                    }
                    Err(_) => {
                        lookup_incomplete = true;
                    }
                }
            }

            match obs {
                ObservedOrderState::Live { venue_order_id } => {
                    live_found.push((ver.clone(), venue_order_id));
                }
                ObservedOrderState::Terminal {
                    venue_order_id,
                    status,
                    filled_size,
                } => {
                    term_found.push((ver.clone(), venue_order_id, status, filled_size));
                }
                ObservedOrderState::Absent => {}
            }
        }

        if live_found.len() > 1 {
            // Double-live encore actif : conserver `OrderState::Quarantined`.
            continue;
        }
        // B3 : sur `QuarantinedOrigin::Replace { v1, v2 }`, ne jamais déverrouiller tant que les deux
        // versions ne sont pas intégralement vérifiées sur des scans complets non tronqués.
        if is_replace_origin
            && (!scan_complete || lookup_incomplete || term_found.iter().any(|t| t.3.is_none()))
        {
            continue;
        }
        type QuarantineRecoveryEv = (
            &'static str,
            String,
            Option<String>,
            u64,
            Option<FixedDecimal>,
        );
        let mut transition_ev: Option<QuarantineRecoveryEv> = None;
        if let Some((mut ver, vid)) = live_found.into_iter().next() {
            ver.venue_order_id = Some(vid.clone());
            let cid = ver.client_order_id.clone();
            let seq = ver.local_order_seq;
            let protected = ectx.startup_quarantined_orphan_ids.get(&sa_id);
            let is_protected_orphan = is_orphan || is_protected_orphan_vid(&vid, protected);
            let recovered = ectx.pairs_state.get_mut(pk).is_some_and(|st| {
                let slot = match side {
                    ExecOrderSide::Buy => &mut st.bid_slot,
                    ExecOrderSide::Sell => &mut st.ask_slot,
                };
                slot.recover_quarantined_to_live(ver, now_us).is_ok()
            });
            if recovered {
                transition_ev = Some(("live", cid, Some(vid), seq, None));
                if !is_protected_orphan
                    && !matches!(
                        ectx.role_allocator.state(pk),
                        Some(PairRoleState::Quoting | PairRoleState::Draining)
                    )
                    && let Some(st) = ectx.pairs_state.get_mut(pk)
                {
                    let slot = match side {
                        ExecOrderSide::Buy => &mut st.bid_slot,
                        ExecOrderSide::Sell => &mut st.ask_slot,
                    };
                    let handle_opt = ectx.actor_handles.get(&st.sub_account_id);
                    dispatch_tracked_escalation_cancel_or_quarantine(
                        slot,
                        &st.key,
                        &st.label,
                        &st.symbol,
                        side,
                        handle_opt,
                        ectx.actor_ev_tx,
                        QuarantineReason::OrderSlotQuarantined {
                            detail_code: "recovered_live_while_non_quoting",
                        },
                        protected,
                        now_us,
                        now_ms,
                    );
                }
            }
        } else if let Some((mut ver, vid, status, Some(filled))) =
            term_found.iter().find(|t| t.3.is_some()).cloned()
        {
            ver.venue_order_id = Some(vid.clone());
            let cid = ver.client_order_id.clone();
            let seq = ver.local_order_seq;
            let mut next_state = "terminal";
            if let Some(st) = ectx.pairs_state.get_mut(pk) {
                let slot = match side {
                    ExecOrderSide::Buy => &mut st.bid_slot,
                    ExecOrderSide::Sell => &mut st.ask_slot,
                };
                if slot
                    .recover_quarantined_to_terminal(ver, status, now_us, now_ms, filled)
                    .is_ok()
                {
                    if slot.try_close_terminal_way_i(filled).is_ok() {
                        next_state = "idle";
                        out.closed_any = true;
                    }
                    transition_ev = Some((next_state, cid, Some(vid), seq, Some(filled)));
                }
            }
        } else if scan_complete && !lookup_incomplete && term_found.is_empty() {
            let first = versions.first().cloned();
            if let Some(st) = ectx.pairs_state.get_mut(pk) {
                let slot = match side {
                    ExecOrderSide::Buy => &mut st.bid_slot,
                    ExecOrderSide::Sell => &mut st.ask_slot,
                };
                if slot.recover_quarantined_to_idle().is_ok()
                    && let Some(v) = first
                {
                    out.closed_any = true;
                    transition_ev = Some((
                        "idle",
                        v.client_order_id,
                        v.venue_order_id,
                        v.local_order_seq,
                        None,
                    ));
                }
            }
        }

        if let Some((new_state, cid, vid, seq, filled)) = transition_ev {
            let _ = ectx
                .wal
                .send_control(WalEvent {
                    mono_us: now_us,
                    epoch_ms: now_ms,
                    sub_account_id: Some(sa_id.to_string()),
                    feed_label: Some(label.clone()),
                    record: ExecutionRecord::OrderLifecycleEvent {
                        symbol: sym.clone(),
                        client_order_id: cid.clone(),
                        venue_order_id: vid.clone(),
                        parent_client_order_id: None,
                        local_order_seq: seq,
                        side,
                        prev_state: "quarantined".to_string(),
                        new_state: new_state.to_string(),
                        price: None,
                        quantity: None,
                        filled_size: filled,
                        t_http_send_mono_us: None,
                        t_event_mono_us: now_us,
                        http_status: None,
                        error_kind: None,
                        reason: "quarantined_slot_recovered_cond_a".to_string(),
                    },
                })
                .await;
            let _ = ectx
                .wal
                .send_control(WalEvent {
                    mono_us: now_us,
                    epoch_ms: now_ms,
                    sub_account_id: Some(sa_id.to_string()),
                    feed_label: Some(label.clone()),
                    record: ExecutionRecord::ReconciliationEvent {
                        symbol: sym.clone(),
                        origin: "quarantined_slot".to_string(),
                        client_order_id: Some(cid),
                        venue_order_id: vid,
                        outcome: new_state.to_string(),
                        pages_scanned: active.pages_scanned.saturating_add(hist.pages_scanned),
                        truncated: !scan_complete,
                        reconcile_duration_ms: 0,
                        detail_redacted: "cond_a_recovery_pair_role_unchanged".to_string(),
                    },
                })
                .await;
        }
    }

    out
}

/// Évalue et soumet/requote un côté (`Buy` ou `Sell`) de façon strictement symétrique
/// (`Idle` + `Live`, `CancelThenPlace` | `Replace`, plafond réducteur `Sell`, `DustBelowMinOrder`,
/// solde `latest_balance_snapshot` fail-closed — B1/B2/I7).
#[allow(clippy::too_many_arguments)]
fn evaluate_and_dispatch_side(
    st: &mut PairRuntimeState,
    side: ExecOrderSide,
    best_bid: FixedDecimal,
    best_ask: FixedDecimal,
    mid: FixedDecimal,
    target_bps: f64,
    is_reduce_only_ctx: bool,
    reduce_only_flag: bool,
    is_defensive: bool,
    other_exposures: Option<&[PairExposureInput]>,
    sa_res_slots: &[ReservationSlot],
    fills: &[PostSnapshotFill],
    now_us: u64,
    now_ms: u64,
    instr: &str,
    is_live: bool,
    confirm_replace_verified: bool,
    handle: &SubAccountActorHandle,
    rt: &Arc<SubAccountRuntime>,
    actor_ev_tx: &mpsc::Sender<SlotActorFeedback>,
    protected_orphan_vids: Option<&BTreeSet<String>>,
    cfg: &EngineConfig,
) -> (Option<&'static str>, Option<FixedDecimal>) {
    // 1) Plafond réducteur `REQ-RSK-002 (1)` + classification `DustBelowMinOrder` (N6).
    let cap_base_qty = match side {
        ExecOrderSide::Sell => {
            if !st.wap.inv_base.is_positive() {
                return (None, None);
            }
            let max_inv = st.wap.inv_base.magnitude();
            match classify_dust_below_min_order(max_inv, mid, best_bid, &st.rules) {
                DustClassification::Flat => return (None, None),
                DustClassification::DustBelowMinOrder => {
                    return (None, Some(max_inv));
                }
                DustClassification::Reducible { max_qty } => Some(max_qty),
            }
        }
        ExecOrderSide::Buy => {
            if is_reduce_only_ctx {
                if !st.wap.inv_base.is_negative() {
                    return (None, None);
                }
                let inv_abs = st.wap.inv_base.magnitude();
                match classify_dust_below_min_order(inv_abs, mid, best_ask, &st.rules) {
                    DustClassification::Flat => return (None, None),
                    DustClassification::DustBelowMinOrder => {
                        return (None, Some(inv_abs));
                    }
                    DustClassification::Reducible { max_qty } => Some(max_qty),
                }
            } else {
                None
            }
        }
    };

    // 2) Garde anti-croisement propre contre le slot opposé non clos + pricing exact.
    let opposing_ranges: Vec<_> = match side {
        ExecOrderSide::Buy => st.ask_slot.resting_price_range().into_iter().collect(),
        ExecOrderSide::Sell => st.bid_slot.resting_price_range().into_iter().collect(),
    };
    let Ok(priced) = price_and_size_order(
        side,
        mid,
        best_bid,
        best_ask,
        target_bps,
        cfg.max_order_notional_quote,
        cap_base_qty,
        &opposing_ranges,
        &st.rules,
    ) else {
        return (None, None);
    };

    // 3) Rejet fail-closed si `latest_balance_snapshot()` vaut `None` (I7 : zéro `is_none_or`).
    let Some(bal_snap) = rt.latest_balance_snapshot() else {
        return (None, None);
    };
    let Ok(local_res) = compute_local_reservations(bal_snap.t_send_mono_us, sa_res_slots, fills)
    else {
        return (None, None);
    };
    let has_sufficient_balance = match side {
        ExecOrderSide::Buy => {
            let Ok(req_q) =
                priced
                    .base_size
                    .checked_mul_rounded(priced.price, 18, RoundingMode::Ceil)
            else {
                return (None, None);
            };
            let avail_q = bal_snap
                .by_currency
                .get(&st.symbol.quote().to_ascii_uppercase())
                .map(|b| b.available)
                .unwrap_or(FixedDecimal::ZERO);
            avail_q
                .checked_sub(local_res.quote)
                .is_ok_and(|free_q| free_q >= req_q)
        }
        ExecOrderSide::Sell => {
            let avail_b = bal_snap
                .by_currency
                .get(&st.symbol.base().to_ascii_uppercase())
                .map(|b| b.available)
                .unwrap_or(FixedDecimal::ZERO);
            avail_b
                .checked_sub(local_res.base)
                .is_ok_and(|free_b| free_b >= priced.base_size)
        }
    };

    let target_exp_res = pair_exposure_input(st);
    let since_last_pair_requote_ms = if st.last_pair_requote_mono_us == 0 {
        u64::MAX
    } else {
        now_us.saturating_sub(st.last_pair_requote_mono_us) / 1_000
    };
    let label_c = st.label.clone();
    let sym_c = st.symbol.clone();
    let key_c = st.key.clone();

    enum SlotAction {
        None,
        Place,
        CancelLive,
        Replace {
            v1_vid: String,
            v1_cid: String,
            v1_remaining: FixedDecimal,
        },
    }

    let action = {
        let slot = match side {
            ExecOrderSide::Buy => &st.bid_slot,
            ExecOrderSide::Sell => &st.ask_slot,
        };
        match slot.state() {
            OrderState::Idle => {
                if !is_defensive && since_last_pair_requote_ms < cfg.min_requote_interval_ms {
                    SlotAction::None
                } else {
                    SlotAction::Place
                }
            }
            OrderState::Live { v } => {
                if v.remaining_qty.is_zero() {
                    // Attendre la clôture autoritative `Live { remaining_qty: 0 } -> Terminal -> Idle`.
                    SlotAction::None
                } else if priced.price == v.price && priced.base_size == v.remaining_qty {
                    SlotAction::None
                } else {
                    let live_since_mono_us = v.t_ack_mono_us.unwrap_or(v.sent_mono_us);
                    let order_age_ms = now_us.saturating_sub(live_since_mono_us) / 1_000;
                    if should_suppress_requote(
                        v.price,
                        priced.price,
                        st.rules.price_step,
                        order_age_ms,
                        since_last_pair_requote_ms,
                        is_defensive,
                        cfg,
                    ) {
                        SlotAction::None
                    } else if cfg.requote_mode == RequoteMode::Replace
                        && (!is_live || confirm_replace_verified)
                    {
                        match v.venue_order_id.clone() {
                            Some(v1_vid) => SlotAction::Replace {
                                v1_vid,
                                v1_cid: v.client_order_id.clone(),
                                v1_remaining: v.remaining_qty,
                            },
                            None => SlotAction::None,
                        }
                    } else {
                        SlotAction::CancelLive
                    }
                }
            }
            _ => SlotAction::None,
        }
    };

    match action {
        SlotAction::None => (None, None),
        SlotAction::CancelLive => {
            let slot = match side {
                ExecOrderSide::Buy => &mut st.bid_slot,
                ExecOrderSide::Sell => &mut st.ask_slot,
            };
            let prev_state = slot.state_label();
            dispatch_cancel_for_slot(
                slot,
                &key_c,
                &label_c,
                &sym_c,
                side,
                now_us,
                now_ms,
                match side {
                    ExecOrderSide::Buy => "requote_cancel_bid",
                    ExecOrderSide::Sell => "requote_cancel_ask",
                },
                protected_orphan_vids,
                handle,
                actor_ev_tx,
            );
            if slot.state_label() != prev_state {
                st.last_pair_requote_mono_us = now_us;
                (
                    Some(match side {
                        ExecOrderSide::Buy => "cancel_requote_bid",
                        ExecOrderSide::Sell => "cancel_requote_ask",
                    }),
                    None,
                )
            } else {
                (None, None)
            }
        }
        SlotAction::Place => {
            if !has_sufficient_balance {
                return (None, None);
            }
            let (Ok(ref target_exp), Some(others)) = (target_exp_res, other_exposures) else {
                // I7 : `ExposureRejectReason::Overflow` fail-closed.
                return (Some("exposure_overflow_reject"), None);
            };
            if !matches!(
                check_exposure_caps(
                    target_exp,
                    others,
                    side,
                    priced.price,
                    priced.base_size,
                    None,
                    !is_live,
                    cfg,
                ),
                engine_core::ExposureCheckOutcome::Allowed { .. }
            ) {
                return (None, None);
            }
            let Ok(permit) = handle.order_tx.try_reserve() else {
                return (None, None);
            };
            let Ok(req) = VerifiedPlaceOrder::new_post_only_gtc(
                &sym_c,
                side,
                priced.base_size,
                priced.price,
                instr,
            ) else {
                return (None, None);
            };
            let cid = req.client_order_id().to_string();
            let seq = next_local_order_seq();
            let ov = OrderVersion {
                client_order_id: cid,
                venue_order_id: None,
                parent_client_order_id: None,
                local_order_seq: seq,
                side,
                price: priced.price,
                original_qty: priced.base_size,
                remaining_qty: priced.base_size,
                filled_qty_confirmed: None,
                accounted_fills: FixedDecimal::ZERO,
                sent_mono_us: now_us,
                sent_ts_ms: now_ms,
                t_ack_mono_us: None,
                fee_quote_reserved: FixedDecimal::ZERO,
            };
            let slot = match side {
                ExecOrderSide::Buy => &mut st.bid_slot,
                ExecOrderSide::Sell => &mut st.ask_slot,
            };
            if slot.begin_place(ov, now_ms).is_err() {
                return (None, None);
            }
            let (ack_tx, ack_rx) = oneshot::channel();
            permit.send(OrderCommand::Place {
                pair: sym_c,
                feed_label: Some(label_c),
                side,
                price: priced.price,
                quantity: priced.base_size,
                post_only_instruction: instr.to_string(),
                reduce_only: reduce_only_flag,
                local_order_seq: seq,
                t_book_recv_mono_us: now_us,
                request: req,
                ack: Some(ack_tx),
            });
            let fb_tx = actor_ev_tx.clone();
            tokio::spawn(async move {
                if let Ok(outcome) = ack_rx.await {
                    let _ = fb_tx
                        .send(SlotActorFeedback {
                            key: key_c,
                            side,
                            kind: SlotActorFeedbackKind::Order(outcome),
                        })
                        .await;
                }
            });
            st.last_pair_requote_mono_us = now_us;
            (
                Some(match side {
                    ExecOrderSide::Buy => "quote_bid",
                    ExecOrderSide::Sell => "quote_ask",
                }),
                None,
            )
        }
        SlotAction::Replace {
            v1_vid,
            v1_cid,
            v1_remaining,
        } => {
            if !has_sufficient_balance {
                return (None, None);
            }
            let (Ok(ref target_exp), Some(others)) = (target_exp_res, other_exposures) else {
                // I7 : `ExposureRejectReason::Overflow` fail-closed.
                return (Some("exposure_overflow_reject"), None);
            };
            if !matches!(
                check_exposure_caps(
                    target_exp,
                    others,
                    side,
                    priced.price,
                    priced.base_size,
                    Some(v1_remaining),
                    !is_live,
                    cfg,
                ),
                engine_core::ExposureCheckOutcome::Allowed { .. }
            ) {
                return (None, None);
            }
            let Ok(permit) = handle.order_tx.try_reserve() else {
                return (None, None);
            };
            let Ok(req) = VerifiedReplaceOrder::new_post_only_gtc(
                Some(priced.base_size),
                Some(priced.price),
                instr,
            ) else {
                return (None, None);
            };
            let cid = req.client_order_id().to_string();
            let seq = next_local_order_seq();
            let v2 = OrderVersion {
                client_order_id: cid,
                venue_order_id: None,
                parent_client_order_id: Some(v1_cid.clone()),
                local_order_seq: seq,
                side,
                price: priced.price,
                original_qty: priced.base_size,
                remaining_qty: priced.base_size,
                filled_qty_confirmed: None,
                accounted_fills: FixedDecimal::ZERO,
                sent_mono_us: now_us,
                sent_ts_ms: now_ms,
                t_ack_mono_us: None,
                fee_quote_reserved: FixedDecimal::ZERO,
            };
            let slot = match side {
                ExecOrderSide::Buy => &mut st.bid_slot,
                ExecOrderSide::Sell => &mut st.ask_slot,
            };
            if slot.begin_replace(v2, now_ms).is_err() {
                return (None, None);
            }
            let (ack_tx, ack_rx) = oneshot::channel();
            permit.send(OrderCommand::Replace {
                pair: sym_c,
                feed_label: Some(label_c),
                side,
                venue_order_id: v1_vid,
                parent_client_order_id: v1_cid,
                price: priced.price,
                quantity: priced.base_size,
                post_only_instruction: instr.to_string(),
                reduce_only: reduce_only_flag,
                local_order_seq: seq,
                t_book_recv_mono_us: now_us,
                request: req,
                ack: Some(ack_tx),
            });
            let fb_tx = actor_ev_tx.clone();
            tokio::spawn(async move {
                if let Ok(outcome) = ack_rx.await {
                    let _ = fb_tx
                        .send(SlotActorFeedback {
                            key: key_c,
                            side,
                            kind: SlotActorFeedbackKind::Order(outcome),
                        })
                        .await;
                }
            });
            st.last_pair_requote_mono_us = now_us;
            (
                Some(match side {
                    ExecOrderSide::Buy => "replace_bid",
                    ExecOrderSide::Sell => "replace_ask",
                }),
                None,
            )
        }
    }
}

fn live_order_info(slot: &OrderSlot) -> Option<(String, String, u64)> {
    match slot.state() {
        OrderState::Live { v } => v
            .venue_order_id
            .clone()
            .map(|vid| (vid, v.client_order_id.clone(), v.local_order_seq)),
        _ => None,
    }
}

fn pair_exposure_input(st: &PairRuntimeState) -> Result<PairExposureInput, domain::DomainError> {
    let resting_buy = st.bid_slot.worst_remaining_qty()?;
    let resting_sell = st.ask_slot.worst_remaining_qty()?;
    let max_p = match (
        st.bid_slot.resting_price_range(),
        st.ask_slot.resting_price_range(),
    ) {
        (Some(b), Some(a)) => Some(b.max_price.max(a.max_price)),
        (Some(b), None) => Some(b.max_price),
        (None, Some(a)) => Some(a.max_price),
        (None, None) => None,
    };
    Ok(PairExposureInput {
        pair: st.symbol.clone(),
        inv_base_signed: st.wap.inv_base,
        mid: st.last_valid_mid,
        last_valid_mid: st.last_valid_mid,
        resting_buy_base: resting_buy,
        resting_sell_base: resting_sell,
        max_resting_order_price: max_p,
    })
}

fn build_other_pair_exposures(
    target_pk: &PairKey,
    all_pairs: &BTreeMap<PairKey, PairRuntimeState>,
) -> Result<Vec<PairExposureInput>, domain::DomainError> {
    let mut out = Vec::new();
    for (pk, st) in all_pairs {
        if pk == target_pk || st.sensor_only {
            continue;
        }
        out.push(pair_exposure_input(st)?);
    }
    Ok(out)
}

struct SlotActorFeedback {
    key: PairKey,
    side: ExecOrderSide,
    kind: SlotActorFeedbackKind,
}

enum SlotActorFeedbackKind {
    Order(ActorOrderOutcome),
    Cancel {
        outcome: ActorCancelOutcome,
        quarantine_on_failure: Option<QuarantineReason>,
    },
}

struct RoleEvalCompleted {
    now_ms: u64,
    now_us: u64,
    weights: WeightMatrix,
    eval_inputs: Vec<(PairKey, RoleEvalInput)>,
}

fn build_sa_reservation_slots(
    sub_account_id: &SubAccountId,
    pairs_state: &BTreeMap<PairKey, PairRuntimeState>,
) -> Vec<ReservationSlot> {
    let mut out = Vec::new();
    for st in pairs_state.values() {
        if &st.sub_account_id != sub_account_id {
            continue;
        }
        for slot in [&st.bid_slot, &st.ask_slot] {
            match slot.state() {
                OrderState::Idle => {}
                OrderState::PendingPlace { v, .. } => {
                    out.push(ReservationSlot::PendingPlace(version_to_reservation(v)));
                }
                OrderState::Live { v } => {
                    out.push(ReservationSlot::Live(version_to_reservation(v)));
                }
                OrderState::PendingCancel { v, .. } => {
                    out.push(ReservationSlot::PendingCancel(version_to_reservation(v)));
                }
                OrderState::PendingReplace { v1, v2, .. } => {
                    out.push(ReservationSlot::PendingReplace {
                        v1: version_to_reservation(v1),
                        v2: version_to_reservation(v2),
                    });
                }
                OrderState::Ambiguous { origin, .. } => match origin {
                    AmbiguousOrigin::Place { v } | AmbiguousOrigin::Cancel { v } => {
                        out.push(ReservationSlot::AmbiguousNonReplace(
                            version_to_reservation(v),
                        ));
                    }
                    AmbiguousOrigin::Replace { v1, v2 } => {
                        out.push(ReservationSlot::AmbiguousFromReplace {
                            v1: version_to_reservation(v1),
                            v2: version_to_reservation(v2),
                        });
                    }
                },
                OrderState::Terminal { v, .. } => {
                    out.push(ReservationSlot::TerminalUnconfirmed(
                        version_to_reservation(v),
                    ));
                }
                OrderState::Quarantined { origin, .. } => match origin {
                    engine_core::QuarantinedOrigin::Place { v }
                    | engine_core::QuarantinedOrigin::Cancel { v }
                    | engine_core::QuarantinedOrigin::TerminalTimeout { v, .. }
                    | engine_core::QuarantinedOrigin::StartupOrphan { v } => {
                        out.push(ReservationSlot::QuarantinedNonReplace(
                            version_to_reservation(v),
                        ));
                    }
                    engine_core::QuarantinedOrigin::Replace { v1, v2 } => {
                        out.push(ReservationSlot::QuarantinedFromReplace {
                            v1: version_to_reservation(v1),
                            v2: version_to_reservation(v2),
                        });
                    }
                },
            }
        }
    }
    out
}

/// Met à jour le delta cumulé quote du sub-account (I7 : retourne `false` en cas de débordement).
fn apply_quote_cash_delta(
    deltas: &mut BTreeMap<SubAccountId, SignedDecimal>,
    sa_id: &SubAccountId,
    side: ExecOrderSide,
    price: FixedDecimal,
    qty: FixedDecimal,
    fee_quote: FixedDecimal,
) -> bool {
    let Ok(n) = qty.checked_mul_rounded(price, 18, RoundingMode::Ceil) else {
        return false;
    };
    let notional = SignedDecimal::from_unsigned(n);
    let fq = SignedDecimal::from_unsigned(fee_quote);
    let step = match side {
        ExecOrderSide::Buy => notional.checked_add(fq).map(|v| v.negate()).ok(),
        ExecOrderSide::Sell => notional.checked_sub(fq).ok(),
    };
    let Some(d) = step else {
        return false;
    };
    let cur = deltas.entry(sa_id.clone()).or_insert(SignedDecimal::ZERO);
    let Ok(next) = cur.checked_add(d) else {
        return false;
    };
    *cur = next;
    true
}

type ReconcileCancelRequest = (String, String, u64, &'static str);
type ClosedTerminalInfo = (String, Option<String>, u64, FixedDecimal, &'static str);

#[derive(Default)]
struct ReconcileFollowUp {
    cancels: Vec<ReconcileCancelRequest>,
    escalated: Option<QuarantineReason>,
    resolved_ok: bool,
    closed_terminal: Option<ClosedTerminalInfo>,
}

/// Applique la décision de réconciliation sur le slot sans appeler `role_allocator.escalate_quarantine`
/// (l'appelant centralise l'escalade via `apply_quarantine_escalation` afin de préserver
/// `newly_latched_sticky` exact — B6/B7).
fn apply_reconcile_decision(
    slot: &mut OrderSlot,
    origin: &AmbiguousOrigin,
    decision: ReconcileDecision,
    now_us: u64,
    now_ms: u64,
    metrics: &crate::actor::SubAccountMetrics,
) -> ReconcileFollowUp {
    let mut follow_up = ReconcileFollowUp::default();
    let origin_v1_meta = match origin {
        AmbiguousOrigin::Cancel { v } => Some((v.client_order_id.clone(), v.local_order_seq)),
        AmbiguousOrigin::Replace { v1, .. } => {
            Some((v1.client_order_id.clone(), v1.local_order_seq))
        }
        AmbiguousOrigin::Place { .. } => None,
    };
    let origin_v2_meta = match origin {
        AmbiguousOrigin::Replace { v2, .. } => {
            Some((v2.client_order_id.clone(), v2.local_order_seq))
        }
        AmbiguousOrigin::Place { v } => Some((v.client_order_id.clone(), v.local_order_seq)),
        AmbiguousOrigin::Cancel { .. } => None,
    };

    match decision {
        ReconcileDecision::ContinueScanning => {}
        ReconcileDecision::AdoptNewLive { venue_order_id } => {
            if let AmbiguousOrigin::Place { mut v } = origin.clone() {
                v.venue_order_id = Some(venue_order_id);
                if slot.adopt_live_from_ambiguous(v, now_us).is_ok() {
                    metrics
                        .reconciled_ambiguous_count
                        .fetch_add(1, Ordering::Relaxed);
                    follow_up.resolved_ok = true;
                }
            }
        }
        ReconcileDecision::AdoptNewTerminal {
            venue_order_id,
            status,
            filled_size,
            ..
        } => {
            if let AmbiguousOrigin::Place { mut v } = origin.clone() {
                v.venue_order_id = Some(venue_order_id.clone());
                let cid = v.client_order_id.clone();
                let seq = v.local_order_seq;
                if slot
                    .adopt_terminal_from_ambiguous(v, status, now_us, now_ms, filled_size)
                    .is_ok()
                {
                    if let Some(filled) = filled_size
                        && slot.try_close_terminal_way_i(filled).is_ok()
                    {
                        follow_up.closed_terminal = Some((
                            cid,
                            Some(venue_order_id),
                            seq,
                            filled,
                            "reconcile_new_terminal_closed_way_i",
                        ));
                    }
                    metrics
                        .reconciled_ambiguous_count
                        .fetch_add(1, Ordering::Relaxed);
                    follow_up.resolved_ok = true;
                }
            }
        }
        ReconcileDecision::AdoptV2LiveWithV1SyncFreeze {
            v2_venue_order_id, ..
        } => {
            if let AmbiguousOrigin::Replace { mut v2, .. } = origin.clone() {
                v2.venue_order_id = Some(v2_venue_order_id);
                if slot.adopt_live_from_ambiguous(*v2, now_us).is_ok() {
                    metrics
                        .reconciled_ambiguous_count
                        .fetch_add(1, Ordering::Relaxed);
                    follow_up.resolved_ok = true;
                }
            }
        }
        ReconcileDecision::AdoptV2TerminalWithSync {
            v2_venue_order_id,
            status,
            filled_size,
        } => {
            if let AmbiguousOrigin::Replace { mut v2, .. } = origin.clone() {
                v2.venue_order_id = Some(v2_venue_order_id.clone());
                let cid = v2.client_order_id.clone();
                let seq = v2.local_order_seq;
                if slot
                    .adopt_terminal_from_ambiguous(*v2, status, now_us, now_ms, filled_size)
                    .is_ok()
                {
                    if let Some(filled) = filled_size
                        && slot.try_close_terminal_way_i(filled).is_ok()
                    {
                        follow_up.closed_terminal = Some((
                            cid,
                            Some(v2_venue_order_id),
                            seq,
                            filled,
                            "reconcile_v2_terminal_closed_way_i",
                        ));
                    }
                    metrics
                        .reconciled_ambiguous_count
                        .fetch_add(1, Ordering::Relaxed);
                    follow_up.resolved_ok = true;
                }
            }
        }
        ReconcileDecision::RestoreV1Live { .. } => {
            let v1_opt = match origin {
                AmbiguousOrigin::Cancel { v } => Some(v.clone()),
                AmbiguousOrigin::Replace { v1, .. } => Some(v1.clone()),
                AmbiguousOrigin::Place { .. } => None,
            };
            if let Some(v1) = v1_opt
                && slot.adopt_live_from_ambiguous(v1, now_us).is_ok()
            {
                metrics
                    .reconciled_ambiguous_count
                    .fetch_add(1, Ordering::Relaxed);
                follow_up.resolved_ok = true;
            }
        }
        ReconcileDecision::AdoptV1Terminal {
            status,
            filled_size,
            ..
        } => {
            let v1_opt = match origin {
                AmbiguousOrigin::Cancel { v } => Some(v.clone()),
                AmbiguousOrigin::Replace { v1, .. } => Some(v1.clone()),
                AmbiguousOrigin::Place { .. } => None,
            };
            if let Some(v1) = v1_opt {
                let cid = v1.client_order_id.clone();
                let vid = v1.venue_order_id.clone();
                let seq = v1.local_order_seq;
                if slot
                    .adopt_terminal_from_ambiguous(v1, status, now_us, now_ms, filled_size)
                    .is_ok()
                {
                    if let Some(filled) = filled_size
                        && slot.try_close_terminal_way_i(filled).is_ok()
                    {
                        follow_up.closed_terminal =
                            Some((cid, vid, seq, filled, "reconcile_v1_terminal_closed_way_i"));
                    }
                    metrics
                        .reconciled_ambiguous_count
                        .fetch_add(1, Ordering::Relaxed);
                    follow_up.resolved_ok = true;
                }
            }
        }
        ReconcileDecision::DoubleLiveCancelBothAndQuarantine {
            v1_venue_order_id,
            v2_venue_order_id,
            escalate,
        } => {
            let (v1_cid, v1_seq) = origin_v1_meta.unwrap_or_default();
            let (v2_cid, v2_seq) = origin_v2_meta.unwrap_or_default();
            follow_up.cancels.push((
                v1_venue_order_id,
                v1_cid,
                v1_seq,
                "reconcile_double_live_v1",
            ));
            follow_up.cancels.push((
                v2_venue_order_id,
                v2_cid,
                v2_seq,
                "reconcile_double_live_v2",
            ));
            let _ = slot.quarantine_from_ambiguous(escalate, now_us);
            follow_up.escalated = Some(escalate);
        }
        ReconcileDecision::CancelV1AndQuarantine {
            v1_venue_order_id,
            escalate,
        } => {
            let (v1_cid, v1_seq) = origin_v1_meta.unwrap_or_default();
            follow_up
                .cancels
                .push((v1_venue_order_id, v1_cid, v1_seq, "reconcile_cancel_v1"));
            let _ = slot.quarantine_from_ambiguous(escalate, now_us);
            follow_up.escalated = Some(escalate);
        }
        ReconcileDecision::QuarantineSlotAndPair { escalate } => {
            let _ = slot.quarantine_from_ambiguous(escalate, now_us);
            follow_up.escalated = Some(escalate);
        }
        ReconcileDecision::QuarantineSlotAndPairAndCancelV2 {
            v2_venue_order_id,
            cancel_v2_immediately,
            escalate,
        } => {
            if cancel_v2_immediately {
                let (v2_cid, v2_seq) = origin_v2_meta.unwrap_or_default();
                follow_up.cancels.push((
                    v2_venue_order_id,
                    v2_cid,
                    v2_seq,
                    "reconcile_cancel_v2_quarantine",
                ));
            }
            let _ = slot.quarantine_from_ambiguous(escalate, now_us);
            follow_up.escalated = Some(escalate);
        }
    }
    follow_up
}

#[allow(clippy::too_many_arguments)]
fn dispatch_cancel_for_slot(
    slot: &mut OrderSlot,
    key: &PairKey,
    label: &str,
    symbol: &TradingPair,
    side: ExecOrderSide,
    t_book_recv_mono_us: u64,
    intent_ts_ms: u64,
    reason: &'static str,
    protected_orphan_vids: Option<&BTreeSet<String>>,
    handle: &SubAccountActorHandle,
    actor_ev_tx: &mpsc::Sender<SlotActorFeedback>,
) {
    let Some((vid, cid, seq)) = live_order_info(slot) else {
        return;
    };
    if is_protected_orphan_vid(&vid, protected_orphan_vids) {
        // REQ-EXE-007 : ne jamais émettre de DELETE sur un orphelin protégé de l'étape 6.
        return;
    }
    let Ok(permit) = handle.cancel_tx.try_reserve() else {
        return;
    };
    if slot.begin_cancel(intent_ts_ms).is_err() {
        return;
    }
    let (ack_tx, ack_rx) = oneshot::channel();
    permit.send(CancelCommand {
        pair: symbol.clone(),
        feed_label: Some(label.to_string()),
        side,
        venue_order_id: vid,
        client_order_id: cid,
        local_order_seq: seq,
        t_book_recv_mono_us,
        reason,
        ack: Some(ack_tx),
    });
    spawn_cancel_ack_forwarder(ack_rx, actor_ev_tx, key.clone(), side, None);
}

#[allow(clippy::too_many_arguments)]
async fn cancel_pair_open_slots(
    pk: &PairKey,
    pairs_state: &mut BTreeMap<PairKey, PairRuntimeState>,
    actor_handles: &BTreeMap<SubAccountId, SubAccountActorHandle>,
    origin: &ClockOrigin,
    actor_ev_tx: &mpsc::Sender<SlotActorFeedback>,
    startup_quarantined_orphan_ids: &BTreeMap<SubAccountId, BTreeSet<String>>,
    reason: &'static str,
) {
    let Some(st) = pairs_state.get_mut(pk) else {
        return;
    };
    let Some(handle) = actor_handles.get(&st.sub_account_id) else {
        return;
    };
    let protected = startup_quarantined_orphan_ids.get(&st.sub_account_id);
    let now_us = origin.mono_us();
    let now_ms = current_epoch_ms();
    dispatch_cancel_for_slot(
        &mut st.bid_slot,
        &st.key,
        &st.label,
        &st.symbol,
        ExecOrderSide::Buy,
        now_us,
        now_ms,
        reason,
        protected,
        handle,
        actor_ev_tx,
    );
    dispatch_cancel_for_slot(
        &mut st.ask_slot,
        &st.key,
        &st.label,
        &st.symbol,
        ExecOrderSide::Sell,
        now_us,
        now_ms,
        reason,
        protected,
        handle,
        actor_ev_tx,
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wal::{WalConfig, format_session_id, spawn_wal_writer};
    use engine_core::{TerminalStatus, WalSyncMode};

    fn mk_version(
        cid: &str,
        vid: Option<&str>,
        side: ExecOrderSide,
        qty: &str,
        seq: u64,
    ) -> OrderVersion {
        let q = FixedDecimal::parse(qty).unwrap();
        OrderVersion {
            client_order_id: cid.to_string(),
            venue_order_id: vid.map(str::to_string),
            parent_client_order_id: None,
            local_order_seq: seq,
            side,
            price: FixedDecimal::parse("100").unwrap(),
            original_qty: q,
            remaining_qty: q,
            filled_qty_confirmed: None,
            accounted_fills: FixedDecimal::ZERO,
            sent_mono_us: 1_000,
            sent_ts_ms: 1_000_000,
            t_ack_mono_us: Some(1_100),
            fee_quote_reserved: FixedDecimal::ZERO,
        }
    }

    fn mk_pair_state(sa: &SubAccountId, sym: &TradingPair) -> PairRuntimeState {
        let cfg = EngineConfig::default();
        let rules = PairRules::new(
            sym.clone(),
            FixedDecimal::parse("0.01").unwrap(),
            FixedDecimal::parse("0.01").unwrap(),
            FixedDecimal::parse("0.05").unwrap(),
            FixedDecimal::parse("0.1").unwrap(),
            FixedDecimal::ZERO,
            PairStatus::Active,
        )
        .unwrap();
        let clock_est = LiveClockEstimator::new(cfg.ntp_jump_ms, cfg.client_request_timeout_ms);
        let init_snap = clock_est.snapshot(25.0);
        PairRuntimeState {
            key: PairKey::new(sa.to_string(), sym.clone()),
            label: "p1".to_string(),
            symbol: sym.clone(),
            sub_account_id: sa.clone(),
            sensor_only: false,
            rules,
            short_lead_ring: FixedRing::new(8).unwrap(),
            vr_ring_1s: FixedRing::new(8).unwrap(),
            last_vr_push_mono_us: None,
            last_vr_was_valid: false,
            cached_vr_res: VarianceRatioResult {
                vr: 1.0,
                obs_count: 0,
                used_fallback: true,
            },
            clock_est,
            sigma_est: SigmaEwmaEstimator::new(
                cfg.sigma_ewma_halflife_s,
                cfg.min_sigma_obs,
                cfg.sigma_floor_bps,
                cfg.sigma_max_bps,
            ),
            own_markout_fast: PairMarkoutTracker::new(sym.clone(), cfg.tau_role_s, 1, 1, 8, 8)
                .unwrap(),
            book_guard: BookGuard::default(),
            shield: AsymmetricShield::default(),
            post_fill: PostFillFeedbackState::default(),
            inv_age: InventoryAgeTracker::default(),
            wap: WapTracker::default(),
            drift_base: DriftMonitor::new(1_000),
            last_drift_base_ok: true,
            private_trades_tracker: PrivateTradesTracker::new(1_000_000, &init_snap, 64),
            priv_trades_failing_since_mono_us: None,
            bid_slot: OrderSlot::new(sym.clone(), ExecOrderSide::Buy),
            ask_slot: OrderSlot::new(sym.clone(), ExecOrderSide::Sell),
            replaced_v1: ReplacedV1Tracker::default(),
            amb_backoff_ms: [AMB_BACKOFF_INITIAL_MS; 2],
            next_amb_reconcile_mono_us: [None, None],
            amb_from_transient: [false, false],
            pending_replace_v1_closed_mono_us: [None, None],
            v1_sync_freeze_until_settled: None,
            last_bbo: Some((
                FixedDecimal::parse("99.90").unwrap(),
                FixedDecimal::parse("100.10").unwrap(),
            )),
            last_valid_mid: Some(FixedDecimal::parse("100.00").unwrap()),
            last_valid_mid_mono_us: 1_000,
            last_book_recv_mono_us: 1_000,
            last_pair_requote_mono_us: 0,
            last_shield_tier: (0, 0),
            paused_insufficient_funds: (false, false),
            last_residual_dust_qty: None,
        }
    }

    #[test]
    fn apply_reconcile_decision_reports_closed_terminal_for_way_i_close() {
        let sym = TradingPair::parse("AAA-BBB").unwrap();
        let metrics = crate::actor::SubAccountMetrics::default();

        // AdoptNewTerminal
        let mut slot = OrderSlot::new(sym.clone(), ExecOrderSide::Buy);
        let v = mk_version("cid-p", None, ExecOrderSide::Buy, "0.5", 1);
        slot.begin_place(v.clone(), 1_000).unwrap();
        slot.enter_ambiguous(1_100).unwrap();
        let fu = apply_reconcile_decision(
            &mut slot,
            &AmbiguousOrigin::Place { v },
            ReconcileDecision::AdoptNewTerminal {
                venue_order_id: "vid-p".into(),
                status: TerminalStatus::Canceled,
                filled_size: Some(FixedDecimal::ZERO),
                sync_private_trades: false,
            },
            1_200,
            1_001,
            &metrics,
        );
        assert!(matches!(slot.state(), OrderState::Idle));
        assert!(fu.closed_terminal.is_some());

        // AdoptV2TerminalWithSync
        let mut slot = OrderSlot::new(sym.clone(), ExecOrderSide::Buy);
        let v1 = mk_version("cid-v1", Some("vid-v1"), ExecOrderSide::Buy, "0.5", 2);
        let v2 = mk_version("cid-v2", None, ExecOrderSide::Buy, "0.5", 3);
        slot.begin_place(v1.clone(), 1_000).unwrap();
        slot.on_place_receipt("cid-v1", "vid-v1", 1_050, 1_050)
            .unwrap();
        slot.begin_replace(v2.clone(), 1_100).unwrap();
        slot.enter_ambiguous(1_200).unwrap();
        let fu = apply_reconcile_decision(
            &mut slot,
            &AmbiguousOrigin::Replace {
                v1: v1.clone(),
                v2: Box::new(v2),
            },
            ReconcileDecision::AdoptV2TerminalWithSync {
                v2_venue_order_id: "vid-v2".into(),
                status: TerminalStatus::Canceled,
                filled_size: Some(FixedDecimal::ZERO),
            },
            1_300,
            1_002,
            &metrics,
        );
        assert!(matches!(slot.state(), OrderState::Idle));
        assert!(fu.closed_terminal.is_some());

        // AdoptV1Terminal
        let mut slot = OrderSlot::new(sym, ExecOrderSide::Buy);
        slot.begin_place(v1.clone(), 1_000).unwrap();
        slot.on_place_receipt("cid-v1", "vid-v1", 1_050, 1_050)
            .unwrap();
        slot.begin_cancel(1_100).unwrap();
        slot.enter_ambiguous(1_200).unwrap();
        let fu = apply_reconcile_decision(
            &mut slot,
            &AmbiguousOrigin::Cancel { v: v1 },
            ReconcileDecision::AdoptV1Terminal {
                status: TerminalStatus::Canceled,
                filled_size: Some(FixedDecimal::ZERO),
                sync_private_trades: false,
            },
            1_300,
            1_002,
            &metrics,
        );
        assert!(matches!(slot.state(), OrderState::Idle));
        assert!(fu.closed_terminal.is_some());
    }

    #[test]
    fn pair_exposure_input_propagates_overflow_error() {
        let sa = SubAccountId::parse("sa_00000000000000000000000000000001").unwrap();
        let sym = TradingPair::parse("AAA-BBB").unwrap();
        let mut st = mk_pair_state(&sa, &sym);
        let huge = FixedDecimal::from_parts(u128::MAX, 0).unwrap();
        let mut v1 = mk_version("cid-h1", Some("vid-h1"), ExecOrderSide::Buy, "1", 1);
        v1.remaining_qty = huge;
        v1.original_qty = huge;
        let mut v2 = mk_version("cid-h2", None, ExecOrderSide::Buy, "1", 2);
        v2.remaining_qty = huge;
        v2.original_qty = huge;
        st.bid_slot.begin_place(v1, 1_000).unwrap();
        st.bid_slot
            .on_place_receipt("cid-h1", "vid-h1", 1_010, 1_010)
            .unwrap();
        st.bid_slot.begin_replace(v2, 1_020).unwrap();
        assert_eq!(pair_exposure_input(&st), Err(domain::DomainError::Overflow));
        let mut map = BTreeMap::new();
        let other_pk = PairKey::new(sa.to_string(), TradingPair::parse("CCC-BBB").unwrap());
        map.insert(st.key.clone(), st);
        assert_eq!(
            build_other_pair_exposures(&other_pk, &map),
            Err(domain::DomainError::Overflow)
        );
    }

    #[test]
    fn tracked_escalation_cancel_quarantines_live_when_handle_absent() {
        let sa = SubAccountId::parse("sa_00000000000000000000000000000002").unwrap();
        let sym = TradingPair::parse("AAA-BBB").unwrap();
        let mut st = mk_pair_state(&sa, &sym);
        let v = mk_version("cid-q", Some("vid-q"), ExecOrderSide::Buy, "0.5", 1);
        st.bid_slot.begin_place(v, 1_000).unwrap();
        st.bid_slot
            .on_place_receipt("cid-q", "vid-q", 1_010, 1_010)
            .unwrap();
        let (actor_ev_tx, _actor_ev_rx) = mpsc::channel(8);
        dispatch_tracked_escalation_cancel_or_quarantine(
            &mut st.bid_slot,
            &st.key,
            &st.label,
            &st.symbol,
            ExecOrderSide::Buy,
            None,
            &actor_ev_tx,
            QuarantineReason::PersistentTransportTimeout {
                sub_account_wide: true,
            },
            None,
            2_000,
            2_000,
        );
        assert!(matches!(
            st.bid_slot.state(),
            OrderState::Quarantined { .. }
        ));
    }

    #[tokio::test]
    async fn faulty_versions_and_opposite_cancels_both_versions_and_opposite_side() {
        let sa = SubAccountId::parse("sa_00000000000000000000000000000003").unwrap();
        let sym = TradingPair::parse("AAA-BBB").unwrap();
        let mut st = mk_pair_state(&sa, &sym);
        let v1 = mk_version("cid-v1", Some("vid-v1"), ExecOrderSide::Buy, "0.5", 1);
        let v2 = mk_version("cid-v2", Some("vid-v2"), ExecOrderSide::Buy, "0.5", 2);
        let ask = mk_version("cid-ask", Some("vid-ask"), ExecOrderSide::Sell, "0.5", 3);
        st.bid_slot.begin_place(v1, 1_000).unwrap();
        st.bid_slot
            .on_place_receipt("cid-v1", "vid-v1", 1_010, 1_010)
            .unwrap();
        st.bid_slot.begin_replace(v2, 1_020).unwrap();
        st.bid_slot.enter_ambiguous(1_030).unwrap();
        st.ask_slot.begin_place(ask, 1_000).unwrap();
        st.ask_slot
            .on_place_receipt("cid-ask", "vid-ask", 1_010, 1_010)
            .unwrap();

        let (cancel_tx, mut cancel_rx) = mpsc::channel(8);
        let (order_tx, _order_rx) = mpsc::channel(8);
        let mut handles = BTreeMap::new();
        handles.insert(
            sa.clone(),
            SubAccountActorHandle {
                cancel_tx,
                order_tx,
            },
        );
        let (actor_ev_tx, _actor_ev_rx) = mpsc::channel(8);
        let tmp_dir = std::env::temp_dir().join(format!(
            "engine_rt_unit_fv_{}_{}",
            std::process::id(),
            current_epoch_ms()
        ));
        let (wal, _dl, wal_h) = spawn_wal_writer(WalConfig {
            out_dir: tmp_dir.clone(),
            session_id: format_session_id(current_epoch_ms(), std::process::id(), 1).unwrap(),
            max_disk_bytes: 1_000_000,
            wal_sync_mode: WalSyncMode::Flush,
            wal_sync_interval_ms: 250,
            is_replay: false,
        })
        .unwrap();
        let pk = st.key.clone();
        let mut pairs_state = BTreeMap::new();
        pairs_state.insert(pk.clone(), st);
        let mut alloc = RoleAllocator::new(vec![(pk.clone(), Some("p1".into()), false)]);
        let weights = WeightMatrix::new(vec![sym]);
        let pair_keys = vec![pk.clone()];
        let (role_tx, _role_rx) =
            watch::channel(build_shared_role_snap(&alloc, &weights, &pair_keys));
        let no_orphans: BTreeMap<SubAccountId, BTreeSet<String>> = BTreeMap::new();
        let mut ectx = EscalationCtx {
            role_allocator: &mut alloc,
            pairs_state: &mut pairs_state,
            actor_handles: &handles,
            actor_ev_tx: &actor_ev_tx,
            wal: &wal,
            role_tx: &role_tx,
            weights: &weights,
            pair_keys: &pair_keys,
            is_live: false,
            startup_quarantined_orphan_ids: &no_orphans,
        };
        let _ = apply_quarantine_escalation(
            &mut ectx,
            &pk,
            QuarantineReason::DoubleLiveReplace,
            2_000,
            2_000,
            Some(ExecOrderSide::Buy),
            false,
            false,
            None,
            None,
            None,
        )
        .await;
        let mut vids = Vec::new();
        while let Ok(cmd) = cancel_rx.try_recv() {
            vids.push(cmd.venue_order_id);
        }
        vids.sort();
        assert_eq!(vids, vec!["vid-ask", "vid-v1", "vid-v2"]);
        let st_after = pairs_state.get(&pk).unwrap();
        assert!(matches!(
            st_after.bid_slot.state(),
            OrderState::Quarantined { .. }
        ));
        assert!(matches!(
            st_after.ask_slot.state(),
            OrderState::PendingCancel { .. }
        ));
        let _ = wal.finish(None).await;
        let _ = wal_h.await;
        let _ = std::fs::remove_dir_all(&tmp_dir);
    }

    #[tokio::test]
    async fn v1_sync_freeze_timeout_cancels_v2_quarantines_and_clears_freeze() {
        let sa = SubAccountId::parse("sa_00000000000000000000000000000004").unwrap();
        let sym = TradingPair::parse("AAA-BBB").unwrap();
        let mut st = mk_pair_state(&sa, &sym);
        let cfg = EngineConfig::default();
        let v2 = mk_version("cid-v2", Some("vid-v2"), ExecOrderSide::Buy, "0.5", 2);
        st.bid_slot.begin_place(v2, 1_000).unwrap();
        st.bid_slot
            .on_place_receipt("cid-v2", "vid-v2", 1_010, 1_010)
            .unwrap();
        st.v1_sync_freeze_until_settled = Some(V1SyncFreeze {
            v1_venue_order_id: "vid-v1".into(),
            side: ExecOrderSide::Buy,
            v1_closed_mono_us: 1_000_000,
        });
        let (cancel_tx, mut cancel_rx) = mpsc::channel(8);
        let (order_tx, _order_rx) = mpsc::channel(8);
        let mut handles = BTreeMap::new();
        handles.insert(
            sa.clone(),
            SubAccountActorHandle {
                cancel_tx,
                order_tx,
            },
        );
        let (actor_ev_tx, _actor_ev_rx) = mpsc::channel(8);
        let tmp_dir = std::env::temp_dir().join(format!(
            "engine_rt_unit_v1fz_{}_{}",
            std::process::id(),
            current_epoch_ms()
        ));
        let (wal, _dl, wal_h) = spawn_wal_writer(WalConfig {
            out_dir: tmp_dir.clone(),
            session_id: format_session_id(current_epoch_ms(), std::process::id(), 2).unwrap(),
            max_disk_bytes: 1_000_000,
            wal_sync_mode: WalSyncMode::Flush,
            wal_sync_interval_ms: 250,
            is_replay: false,
        })
        .unwrap();
        let pk = st.key.clone();
        let mut pairs_state = BTreeMap::new();
        pairs_state.insert(pk.clone(), st);
        let mut alloc = RoleAllocator::new(vec![(pk.clone(), Some("p1".into()), false)]);
        let weights = WeightMatrix::new(vec![sym]);
        let pair_keys = vec![pk.clone()];
        let (role_tx, role_rx) =
            watch::channel(build_shared_role_snap(&alloc, &weights, &pair_keys));
        let no_orphans: BTreeMap<SubAccountId, BTreeSet<String>> = BTreeMap::new();
        let mut ectx = EscalationCtx {
            role_allocator: &mut alloc,
            pairs_state: &mut pairs_state,
            actor_handles: &handles,
            actor_ev_tx: &actor_ev_tx,
            wal: &wal,
            role_tx: &role_tx,
            weights: &weights,
            pair_keys: &pair_keys,
            is_live: false,
            startup_quarantined_orphan_ids: &no_orphans,
        };
        let expired_us = 1_000_000 + cfg.terminal_deadline_ms().saturating_mul(1_000);
        let _ = check_pair_drain_and_deadlines(
            &mut ectx,
            &pk,
            &BTreeMap::new(),
            expired_us,
            2_000_000,
            &cfg,
        )
        .await;
        let cmd = cancel_rx.try_recv().expect("V2 protective DELETE expected");
        assert_eq!(cmd.venue_order_id, "vid-v2");
        let st_after = pairs_state.get(&pk).unwrap();
        assert!(st_after.v1_sync_freeze_until_settled.is_none());
        assert!(matches!(
            st_after.bid_slot.state(),
            OrderState::Quarantined { .. }
        ));
        assert_eq!(alloc.state(&pk), Some(PairRoleState::Quarantined));
        assert!(role_rx.has_changed().unwrap());
        let _ = wal.finish(None).await;
        let _ = wal_h.await;
        let _ = std::fs::remove_dir_all(&tmp_dir);
    }

    #[tokio::test]
    async fn quarantined_replace_refuses_recovery_when_scan_truncated() {
        let server = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("GET"))
            .and(wiremock::matchers::path("/api/1.0/orders/active"))
            .respond_with(
                wiremock::ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "data": [{
                        "venue_order_id": "vid-v2",
                        "client_order_id": "cid-v2",
                        "symbol": "AAA-BBB",
                        "side": "buy",
                        "price": "100",
                        "quantity": "0.5",
                        "state": "active"
                    }],
                    "metadata": {"next_cursor": "more-pages"}
                })),
            )
            .mount(&server)
            .await;
        wiremock::Mock::given(wiremock::matchers::method("GET"))
            .and(wiremock::matchers::path("/api/1.0/orders/historical"))
            .respond_with(
                wiremock::ResponseTemplate::new(200).set_body_json(
                    serde_json::json!({"data": [], "metadata": {"next_cursor": null}}),
                ),
            )
            .mount(&server)
            .await;
        wiremock::Mock::given(wiremock::matchers::method("GET"))
            .and(wiremock::matchers::path("/api/1.0/orders/vid-v1"))
            .respond_with(wiremock::ResponseTemplate::new(500).set_body_string("err"))
            .mount(&server)
            .await;

        let tmp_dir = std::env::temp_dir().join(format!(
            "engine_rt_unit_qrep_{}_{}",
            std::process::id(),
            current_epoch_ms()
        ));
        std::fs::create_dir_all(&tmp_dir).unwrap();
        let pem_path = tmp_dir.join("k.pem");
        let sk = ed25519_dalek::SigningKey::from_bytes(&[42u8; 32]);
        let pem = ed25519_dalek::pkcs8::EncodePrivateKey::to_pkcs8_pem(
            &sk,
            ed25519_dalek::pkcs8::spki::der::pem::LineEnding::LF,
        )
        .unwrap();
        std::fs::write(&pem_path, pem.as_str()).unwrap();
        let env_path = tmp_dir.join("sa.env");
        std::fs::write(
            &env_path,
            format!(
                "REVX_API_KEY=test-key-qrep\nSIGNING_KEY_PATH={}\nREVX_BASE_URL={}/api/\n",
                pem_path.display(),
                server.uri()
            ),
        )
        .unwrap();
        let creds = crate::env_loader::load_strict_env(&env_path).unwrap();
        let sa = creds.sub_account_id().clone();
        let client = creds
            .build_revx_client(revx_client::ClientConfig::default())
            .unwrap();
        let cfg = EngineConfig {
            max_reconcile_pages: 1,
            ..Default::default()
        };
        let rt = Arc::new(SubAccountRuntime::new(
            sa.clone(),
            crate::sink::MarketReadPort::new(client),
            ClockOrigin::now(),
            &cfg,
            1,
            true,
        ));
        let sym = TradingPair::parse("AAA-BBB").unwrap();
        let mut st = mk_pair_state(&sa, &sym);
        let v1 = mk_version("cid-v1", Some("vid-v1"), ExecOrderSide::Buy, "0.5", 1);
        let v2 = mk_version("cid-v2", Some("vid-v2"), ExecOrderSide::Buy, "0.5", 2);
        st.bid_slot.begin_place(v1, 1_000).unwrap();
        st.bid_slot
            .on_place_receipt("cid-v1", "vid-v1", 1_010, 1_010)
            .unwrap();
        st.bid_slot.begin_replace(v2, 1_020).unwrap();
        st.bid_slot.enter_ambiguous(1_030).unwrap();
        st.bid_slot
            .quarantine_from_ambiguous(QuarantineReason::DoubleLiveReplace, 1_040)
            .unwrap();

        let (wal, _dl, wal_h) = spawn_wal_writer(WalConfig {
            out_dir: tmp_dir.join("wal"),
            session_id: format_session_id(current_epoch_ms(), std::process::id(), 3).unwrap(),
            max_disk_bytes: 1_000_000,
            wal_sync_mode: WalSyncMode::Flush,
            wal_sync_interval_ms: 250,
            is_replay: false,
        })
        .unwrap();
        let pk = st.key.clone();
        let mut pairs_state = BTreeMap::new();
        pairs_state.insert(pk.clone(), st);
        let mut alloc = RoleAllocator::new(vec![(pk.clone(), Some("p1".into()), false)]);
        let weights = WeightMatrix::new(vec![sym]);
        let pair_keys = vec![pk.clone()];
        let (role_tx, _role_rx) =
            watch::channel(build_shared_role_snap(&alloc, &weights, &pair_keys));
        let handles = BTreeMap::new();
        let (actor_ev_tx, _actor_ev_rx) = mpsc::channel(8);
        let no_orphans: BTreeMap<SubAccountId, BTreeSet<String>> = BTreeMap::new();
        let mut ectx = EscalationCtx {
            role_allocator: &mut alloc,
            pairs_state: &mut pairs_state,
            actor_handles: &handles,
            actor_ev_tx: &actor_ev_tx,
            wal: &wal,
            role_tx: &role_tx,
            weights: &weights,
            pair_keys: &pair_keys,
            is_live: false,
            startup_quarantined_orphan_ids: &no_orphans,
        };
        let _ =
            reconcile_terminal_and_quarantined_slots(&mut ectx, &pk, &rt, 2_000, 2_000_000, &cfg)
                .await;
        assert!(
            matches!(
                pairs_state.get(&pk).unwrap().bid_slot.state(),
                OrderState::Quarantined { .. }
            ),
            "QuarantinedOrigin::Replace must remain Quarantined when active scan is truncated or v1 lookup fails"
        );
        let _ = wal.finish(None).await;
        let _ = wal_h.await;
        let _ = std::fs::remove_dir_all(&tmp_dir);
    }

    fn mk_receipt(cid: &str, vid: &str) -> OrderReceipt {
        OrderReceipt {
            client_order_id: cid.to_string(),
            venue_order_id: vid.to_string(),
            state: "active".to_string(),
        }
    }

    fn mk_test_rt_with_server(
        tmp_dir: &Path,
        tag: &str,
        key_seed: u8,
        server_uri: &str,
        cfg: &EngineConfig,
    ) -> (SubAccountId, Arc<SubAccountRuntime>) {
        std::fs::create_dir_all(tmp_dir).unwrap();
        let pem_path = tmp_dir.join(format!("{tag}.pem"));
        let sk = ed25519_dalek::SigningKey::from_bytes(&[key_seed; 32]);
        let pem = ed25519_dalek::pkcs8::EncodePrivateKey::to_pkcs8_pem(
            &sk,
            ed25519_dalek::pkcs8::spki::der::pem::LineEnding::LF,
        )
        .unwrap();
        std::fs::write(&pem_path, pem.as_str()).unwrap();
        let env_path = tmp_dir.join(format!("{tag}.env"));
        std::fs::write(
            &env_path,
            format!(
                "REVX_API_KEY=test-key-{tag}\nSIGNING_KEY_PATH={}\nREVX_BASE_URL={server_uri}/api/\n",
                pem_path.display()
            ),
        )
        .unwrap();
        let creds = crate::env_loader::load_strict_env(&env_path).unwrap();
        let sa = creds.sub_account_id().clone();
        let client = creds
            .build_revx_client(revx_client::ClientConfig::default())
            .unwrap();
        let rt = Arc::new(SubAccountRuntime::new(
            sa.clone(),
            crate::sink::MarketReadPort::new(client),
            ClockOrigin::now(),
            cfg,
            1,
            false,
        ));
        (sa, rt)
    }

    fn promote_pair_to_quoting(alloc: &mut RoleAllocator, pk: &PairKey, cfg: &EngineConfig) {
        let mut c = cfg.clone();
        c.k_enter = 1;
        c.zero_weights_policy = engine_core::ZeroWeightsPolicy::AllowNoLead;
        let summary = engine_core::RoleMarkoutSummary {
            source_kind: engine_core::MarkoutSourceKind::PublicProxy,
            n_samples: c.min_markout_samples,
            n_blocks: c.min_markout_blocks,
            n_own_fills: 0,
            mean_bps: Some(c.theta_enter_bps + 5.0),
            mean_own_bps: None,
            lcb_bps: Some(c.theta_enter_bps + 2.0),
            cvar_05_bps: Some(c.cvar_floor_bps + 2.0),
        };
        let state = alloc.evaluate_transition(
            pk,
            RoleEvalInput {
                markout: summary,
                weights_stale: false,
                has_active_lead: false,
                clock_alignment: ClockAlignment::Calibrated,
                pair_active: true,
                now_epoch_ms: 10_000,
                now_mono_us: 10_000,
            },
            &c,
        );
        assert_eq!(state, PairRoleState::Quoting);
    }

    fn read_wal_envelopes(out_dir: &Path) -> Vec<engine_core::ExecutionRecordEnvelope> {
        let mut files = Vec::new();
        fn walk(dir: &Path, out: &mut Vec<PathBuf>) {
            let Ok(rd) = std::fs::read_dir(dir) else {
                return;
            };
            for ent in rd.flatten() {
                let p = ent.path();
                if p.is_dir() {
                    walk(&p, out);
                } else if p
                    .file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| n.starts_with("exec-") && n.ends_with(".ndjson"))
                {
                    out.push(p);
                }
            }
        }
        walk(out_dir, &mut files);
        files.sort();
        let mut out = Vec::new();
        for f in files {
            for line in std::fs::read_to_string(f).unwrap().lines() {
                if !line.trim().is_empty() {
                    out.push(serde_json::from_str(line).unwrap());
                }
            }
        }
        out
    }

    #[tokio::test]
    async fn accepted_pending_place_and_replace_after_quarantine_dispatch_tracked_cancel_or_quarantine()
     {
        let sa = SubAccountId::parse("sa_00000000000000000000000000000010").unwrap();
        let sym1 = TradingPair::parse("AAA-BBB").unwrap();
        let sym2 = TradingPair::parse("CCC-BBB").unwrap();
        let mut st1 = mk_pair_state(&sa, &sym1);
        let mut st2 = mk_pair_state(&sa, &sym2);
        st2.label = "p2".to_string();

        // P1 : PendingReplace en vol (v1 -> v2)
        let v1 = mk_version("cid-p1-v1", Some("vid-p1-v1"), ExecOrderSide::Buy, "0.5", 1);
        let v2 = mk_version("cid-p1-v2", None, ExecOrderSide::Buy, "0.5", 2);
        st1.bid_slot.begin_place(v1, 1_000).unwrap();
        st1.bid_slot
            .on_place_receipt("cid-p1-v1", "vid-p1-v1", 1_010, 1_010)
            .unwrap();
        st1.bid_slot.begin_replace(v2, 1_020).unwrap();

        // P2 (non-source de affected_pairs) : PendingPlace en vol
        let p2_v = mk_version("cid-p2-new", None, ExecOrderSide::Buy, "0.5", 3);
        st2.bid_slot.begin_place(p2_v, 1_000).unwrap();

        // Escalade sub-account PersistentTransportTimeout initiée par P1 : P1 ET P2 passent Quarantined.
        let mut alloc = RoleAllocator::new(vec![
            (st1.key.clone(), Some("p1".into()), false),
            (st2.key.clone(), Some("p2".into()), false),
        ]);
        let action = alloc.escalate_quarantine(
            &st1.key,
            QuarantineReason::PersistentTransportTimeout {
                sub_account_wide: true,
            },
            1_050,
        );
        assert_eq!(action.affected_pairs.len(), 2);
        assert_eq!(alloc.state(&st1.key), Some(PairRoleState::Quarantined));
        assert_eq!(alloc.state(&st2.key), Some(PairRoleState::Quarantined));

        let (cancel_tx, mut cancel_rx) = mpsc::channel(8);
        let (order_tx, _order_rx) = mpsc::channel(8);
        let handle = SubAccountActorHandle {
            cancel_tx,
            order_tx,
        };
        let (actor_ev_tx, _actor_ev_rx) = mpsc::channel(8);

        // Paire non-source P2 reçoit Accepted après passage en Quarantined -> DELETE immédiat suivi.
        let role2 = alloc.state(&st2.key);
        let esc2 = handle_actor_order_accepted(
            &mut st2,
            ExecOrderSide::Buy,
            &mk_receipt("cid-p2-new", "vid-p2-new"),
            1_100,
            role2,
            Some(&handle),
            &actor_ev_tx,
            None,
            1_100,
            1_100_000,
        );
        assert!(esc2.is_none());
        assert!(matches!(
            st2.bid_slot.state(),
            OrderState::PendingCancel { .. }
        ));
        let cmd2 = cancel_rx
            .try_recv()
            .expect("DELETE expected for P2 PendingPlace accepted after quarantine");
        assert_eq!(cmd2.venue_order_id, "vid-p2-new");

        // Paire P1 PendingReplace reçoit Accepted après passage en Quarantined -> v1 tracé + DELETE immédiat v2.
        let role1 = alloc.state(&st1.key);
        let esc1 = handle_actor_order_accepted(
            &mut st1,
            ExecOrderSide::Buy,
            &mk_receipt("cid-p1-v2", "vid-p1-v2"),
            1_110,
            role1,
            Some(&handle),
            &actor_ev_tx,
            None,
            1_110,
            1_100_001,
        );
        assert!(esc1.is_none());
        assert_eq!(st1.replaced_v1.entries().len(), 1);
        assert!(
            st1.replaced_v1
                .entries()
                .first()
                .is_some_and(|e| e.confirmed_closed_mono_us.is_none())
        );
        assert!(matches!(
            st1.bid_slot.state(),
            OrderState::PendingCancel { .. }
        ));
        let cmd1 = cancel_rx
            .try_recv()
            .expect("DELETE expected for P1 PendingReplace accepted after quarantine");
        assert_eq!(cmd1.venue_order_id, "vid-p1-v2");

        // DrainTimeout + handle absent -> PendingPlace accepté bascule immédiatement en OrderState::Quarantined.
        let mut st3 = mk_pair_state(&sa, &TradingPair::parse("DDD-BBB").unwrap());
        let p3_v = mk_version("cid-p3", None, ExecOrderSide::Sell, "0.5", 4);
        st3.ask_slot.begin_place(p3_v, 1_000).unwrap();
        let mut alloc3 = RoleAllocator::new(vec![(st3.key.clone(), Some("p3".into()), false)]);
        let cfg = EngineConfig::default();
        promote_pair_to_quoting(&mut alloc3, &st3.key, &cfg);
        let mut exit_cfg = cfg.clone();
        exit_cfg.k_exit = 1;
        let bad_summary = engine_core::RoleMarkoutSummary {
            source_kind: engine_core::MarkoutSourceKind::PublicProxy,
            n_samples: exit_cfg.min_markout_samples,
            n_blocks: exit_cfg.min_markout_blocks,
            n_own_fills: 0,
            mean_bps: Some(exit_cfg.theta_exit_bps - 5.0),
            mean_own_bps: None,
            lcb_bps: Some(exit_cfg.theta_exit_bps - 5.0),
            cvar_05_bps: Some(exit_cfg.cvar_exit_floor_bps - 5.0),
        };
        assert_eq!(
            alloc3.evaluate_transition(
                &st3.key,
                RoleEvalInput {
                    markout: bad_summary,
                    weights_stale: false,
                    has_active_lead: false,
                    clock_alignment: ClockAlignment::Calibrated,
                    pair_active: true,
                    now_epoch_ms: 11_000,
                    now_mono_us: 11_000,
                },
                &exit_cfg,
            ),
            PairRoleState::Draining
        );
        let drain_to_us = 11_000 + exit_cfg.max_drain_duration_secs.saturating_mul(1_000_000);
        assert!(
            alloc3
                .check_drain_timeout(&st3.key, drain_to_us, &exit_cfg)
                .is_some()
        );
        assert_eq!(alloc3.state(&st3.key), Some(PairRoleState::Quarantined));
        let role3 = alloc3.state(&st3.key);
        let _ = handle_actor_order_accepted(
            &mut st3,
            ExecOrderSide::Sell,
            &mk_receipt("cid-p3", "vid-p3"),
            drain_to_us + 10,
            role3,
            None,
            &actor_ev_tx,
            None,
            drain_to_us + 10,
            1_200_000,
        );
        assert!(matches!(
            st3.ask_slot.state(),
            OrderState::Quarantined { .. }
        ));
    }

    #[test]
    fn exchange_reconciled_requires_idle_slots_and_settled_replaced_v1() {
        let sa = SubAccountId::parse("sa_00000000000000000000000000000011").unwrap();
        let sym = TradingPair::parse("AAA-BBB").unwrap();
        let mut st = mk_pair_state(&sa, &sym);

        assert!(is_exchange_reconciled_for_auto_recovery(
            Some(&st),
            false,
            false,
            false,
            false,
            true
        ));
        assert!(!is_exchange_reconciled_for_auto_recovery(
            None, false, false, false, false, true
        ));

        // Live
        let v_live = mk_version("cid-live", Some("vid-live"), ExecOrderSide::Buy, "0.5", 1);
        st.bid_slot.begin_place(v_live, 1_000).unwrap();
        st.bid_slot
            .on_place_receipt("cid-live", "vid-live", 1_010, 1_010)
            .unwrap();
        assert!(!is_exchange_reconciled_for_auto_recovery(
            Some(&st),
            false,
            false,
            false,
            false,
            true
        ));

        // PendingCancel
        st.bid_slot.begin_cancel(1_020).unwrap();
        assert!(!is_exchange_reconciled_for_auto_recovery(
            Some(&st),
            false,
            false,
            false,
            false,
            true
        ));

        // Terminal
        st.bid_slot.on_cancel_200_ok(1_030, 1_030).unwrap();
        assert!(!is_exchange_reconciled_for_auto_recovery(
            Some(&st),
            false,
            false,
            false,
            false,
            true
        ));

        // Idle + replaced_v1 non confirmé clos -> false (Nit 1)
        st.bid_slot
            .try_close_terminal_way_i(FixedDecimal::ZERO)
            .unwrap();
        assert!(is_exchange_reconciled_for_auto_recovery(
            Some(&st),
            false,
            false,
            false,
            false,
            true
        ));
        let old_v1 = mk_version(
            "cid-old-v1",
            Some("vid-old-v1"),
            ExecOrderSide::Buy,
            "0.5",
            2,
        );
        st.replaced_v1
            .record_replaced(sym.clone(), old_v1, 1_040, 1_040_000)
            .unwrap();
        assert!(!is_exchange_reconciled_for_auto_recovery(
            Some(&st),
            false,
            false,
            false,
            false,
            true
        ));

        // Une fois confirmed_closed_mono_us renseigné -> true
        st.replaced_v1
            .mark_filled_size_confirmed(0, FixedDecimal::ZERO, 1_050);
        assert!(is_exchange_reconciled_for_auto_recovery(
            Some(&st),
            false,
            false,
            false,
            false,
            true
        ));

        // PendingPlace / PendingReplace / Ambiguous / Quarantined -> false
        let vp = mk_version("cid-pp", None, ExecOrderSide::Sell, "0.5", 3);
        st.ask_slot.begin_place(vp, 1_100).unwrap();
        assert!(!is_exchange_reconciled_for_auto_recovery(
            Some(&st),
            false,
            false,
            false,
            false,
            true
        ));
        st.ask_slot.enter_ambiguous(1_110).unwrap();
        assert!(!is_exchange_reconciled_for_auto_recovery(
            Some(&st),
            false,
            false,
            false,
            false,
            true
        ));
        st.ask_slot
            .quarantine_from_ambiguous(QuarantineReason::DoubleLiveReplace, 1_120)
            .unwrap();
        assert!(!is_exchange_reconciled_for_auto_recovery(
            Some(&st),
            false,
            false,
            false,
            false,
            true
        ));
    }

    #[tokio::test]
    async fn book_loop_sweep_cancels_live_when_non_quoting_but_protects_startup_orphan() {
        let sa = SubAccountId::parse("sa_00000000000000000000000000000012").unwrap();
        let sym = TradingPair::parse("AAA-BBB").unwrap();
        let mut st = mk_pair_state(&sa, &sym);
        let orphan_v = mk_version(
            "cid-orphan",
            Some("vid-orphan"),
            ExecOrderSide::Buy,
            "0.5",
            1,
        );
        let normal_v = mk_version("cid-live", Some("vid-live"), ExecOrderSide::Sell, "0.5", 2);
        st.bid_slot.begin_place(orphan_v, 1_000).unwrap();
        st.bid_slot
            .on_place_receipt("cid-orphan", "vid-orphan", 1_010, 1_010)
            .unwrap();
        st.ask_slot.begin_place(normal_v, 1_000).unwrap();
        st.ask_slot
            .on_place_receipt("cid-live", "vid-live", 1_010, 1_010)
            .unwrap();

        let (cancel_tx, mut cancel_rx) = mpsc::channel(8);
        let (order_tx, _order_rx) = mpsc::channel(8);
        let handle = SubAccountActorHandle {
            cancel_tx,
            order_tx,
        };
        let (actor_ev_tx, _actor_ev_rx) = mpsc::channel(8);
        let mut protected = BTreeSet::new();
        protected.insert("vid-orphan".to_string());

        sweep_non_quoting_live_slots(
            &mut st,
            Some(&handle),
            &actor_ev_tx,
            Some(&protected),
            2_000,
            2_000_000,
        );

        let cmd = cancel_rx
            .try_recv()
            .expect("non-orphan Live slot must be canceled");
        assert_eq!(cmd.venue_order_id, "vid-live");
        assert!(
            cancel_rx.try_recv().is_err(),
            "protected startup orphan must produce strictly 0 DELETE"
        );
        assert!(matches!(st.bid_slot.state(), OrderState::Live { .. }));
        assert!(matches!(
            st.ask_slot.state(),
            OrderState::PendingCancel { .. }
        ));
    }

    #[tokio::test]
    async fn reconcile_phase3_escalates_fatal_and_cancels_recovered_non_orphan_while_protecting_orphan()
     {
        let srv_fatal = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("GET"))
            .and(wiremock::matchers::path("/api/1.0/orders/active"))
            .respond_with(
                wiremock::ResponseTemplate::new(200).set_body_json(
                    serde_json::json!({"data": [], "metadata": {"next_cursor": null}}),
                ),
            )
            .mount(&srv_fatal)
            .await;
        wiremock::Mock::given(wiremock::matchers::method("GET"))
            .and(wiremock::matchers::path("/api/1.0/orders/historical"))
            .respond_with(
                wiremock::ResponseTemplate::new(200).set_body_json(
                    serde_json::json!({"data": [], "metadata": {"next_cursor": null}}),
                ),
            )
            .mount(&srv_fatal)
            .await;
        wiremock::Mock::given(wiremock::matchers::method("GET"))
            .and(wiremock::matchers::path("/api/1.0/orders/vid-v1"))
            .respond_with(wiremock::ResponseTemplate::new(401).set_body_string("unauthorized"))
            .mount(&srv_fatal)
            .await;

        let tmp_dir = std::env::temp_dir().join(format!(
            "engine_rt_unit_p3_{}_{}",
            std::process::id(),
            current_epoch_ms()
        ));
        let cfg = EngineConfig {
            max_reconcile_pages: 2,
            ..Default::default()
        };
        let (sa_f, rt_f) = mk_test_rt_with_server(&tmp_dir, "fatal", 51, &srv_fatal.uri(), &cfg);
        let sym = TradingPair::parse("AAA-BBB").unwrap();
        let mut st_f = mk_pair_state(&sa_f, &sym);
        let v1 = mk_version("cid-v1", Some("vid-v1"), ExecOrderSide::Buy, "0.5", 1);
        let v2 = mk_version("cid-v2", Some("vid-v2"), ExecOrderSide::Buy, "0.5", 2);
        st_f.bid_slot.begin_place(v1, 1_000).unwrap();
        st_f.bid_slot
            .on_place_receipt("cid-v1", "vid-v1", 1_010, 1_010)
            .unwrap();
        st_f.bid_slot.begin_replace(v2, 1_020).unwrap();
        st_f.bid_slot.enter_ambiguous(1_030).unwrap();
        st_f.bid_slot
            .quarantine_from_ambiguous(QuarantineReason::DoubleLiveReplace, 1_040)
            .unwrap();

        let wal_dir = tmp_dir.join("wal");
        let (wal, _dl, wal_h) = spawn_wal_writer(WalConfig {
            out_dir: wal_dir.clone(),
            session_id: format_session_id(current_epoch_ms(), std::process::id(), 4).unwrap(),
            max_disk_bytes: 1_000_000,
            wal_sync_mode: WalSyncMode::Flush,
            wal_sync_interval_ms: 250,
            is_replay: false,
        })
        .unwrap();
        let pk_f = st_f.key.clone();
        let mut pairs_state = BTreeMap::new();
        pairs_state.insert(pk_f.clone(), st_f);
        let mut alloc = RoleAllocator::new(vec![(pk_f.clone(), Some("p1".into()), false)]);
        let weights = WeightMatrix::new(vec![sym.clone()]);
        let pair_keys = vec![pk_f.clone()];
        let (role_tx, _role_rx) =
            watch::channel(build_shared_role_snap(&alloc, &weights, &pair_keys));
        let handles = BTreeMap::new();
        let (actor_ev_tx, _actor_ev_rx) = mpsc::channel(8);
        let no_orphans: BTreeMap<SubAccountId, BTreeSet<String>> = BTreeMap::new();
        let mut ectx = EscalationCtx {
            role_allocator: &mut alloc,
            pairs_state: &mut pairs_state,
            actor_handles: &handles,
            actor_ev_tx: &actor_ev_tx,
            wal: &wal,
            role_tx: &role_tx,
            weights: &weights,
            pair_keys: &pair_keys,
            is_live: true,
            startup_quarantined_orphan_ids: &no_orphans,
        };
        // Nit 2 : 401 Fatal sur vid-v1 en phase 3 -> escalade sticky SubAccount immédiate.
        let _ = reconcile_terminal_and_quarantined_slots(
            &mut ectx, &pk_f, &rt_f, 2_000, 2_000_000, &cfg,
        )
        .await;
        assert_eq!(alloc.state(&pk_f), Some(PairRoleState::Quarantined));
        assert!(alloc.is_sticky_quarantined(&pk_f));
        assert!(matches!(
            pairs_state.get(&pk_f).unwrap().bid_slot.state(),
            OrderState::Quarantined { .. }
        ));
        assert!(
            alloc
                .active_sticky_latches()
                .contains(&LatchScope::SubAccount {
                    sub_account_id: sa_f.to_string(),
                })
        );

        // Partie B & C : recover_quarantined_to_live sur paire Quarantined :
        // - ordre non-orphelin -> DELETE suivi immédiat (PendingCancel)
        // - orphelin protégé étape 6 -> 0 DELETE
        let srv_rec = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("GET"))
            .and(wiremock::matchers::path("/api/1.0/orders/active"))
            .respond_with(
                wiremock::ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "data": [
                        {
                            "venue_order_id": "vid-orphan",
                            "client_order_id": "cid-orphan",
                            "symbol": "AAA-BBB",
                            "side": "buy",
                            "price": "100",
                            "quantity": "0.5",
                            "state": "active"
                        },
                        {
                            "venue_order_id": "vid-non-orphan",
                            "client_order_id": "cid-non-orphan",
                            "symbol": "AAA-BBB",
                            "side": "sell",
                            "price": "101",
                            "quantity": "0.5",
                            "state": "active"
                        }
                    ],
                    "metadata": {"next_cursor": null}
                })),
            )
            .mount(&srv_rec)
            .await;
        wiremock::Mock::given(wiremock::matchers::method("GET"))
            .and(wiremock::matchers::path("/api/1.0/orders/historical"))
            .respond_with(
                wiremock::ResponseTemplate::new(200).set_body_json(
                    serde_json::json!({"data": [], "metadata": {"next_cursor": null}}),
                ),
            )
            .mount(&srv_rec)
            .await;

        let (sa_r, rt_r) = mk_test_rt_with_server(&tmp_dir, "rec", 52, &srv_rec.uri(), &cfg);
        let mut st_r = mk_pair_state(&sa_r, &sym);
        let ov_orphan = mk_version(
            "cid-orphan",
            Some("vid-orphan"),
            ExecOrderSide::Buy,
            "0.5",
            1,
        );
        let ov_norm = mk_version(
            "cid-non-orphan",
            Some("vid-non-orphan"),
            ExecOrderSide::Sell,
            "0.5",
            2,
        );
        let _ = st_r.bid_slot.force_quarantine_orphan(ov_orphan, 1_000);
        st_r.ask_slot.begin_place(ov_norm, 1_000).unwrap();
        st_r.ask_slot.enter_ambiguous(1_010).unwrap();
        st_r.ask_slot
            .quarantine_from_ambiguous(
                QuarantineReason::OrderSlotQuarantined {
                    detail_code: "place_amb",
                },
                1_020,
            )
            .unwrap();

        let pk_r = st_r.key.clone();
        let mut pairs_r = BTreeMap::new();
        pairs_r.insert(pk_r.clone(), st_r);
        let mut alloc_r = RoleAllocator::new(vec![(pk_r.clone(), Some("p1".into()), false)]);
        alloc_r.escalate_quarantine(&pk_r, QuarantineReason::StartupOrphan, 1_030);
        let pair_keys_r = vec![pk_r.clone()];
        let (role_tx_r, _role_rx_r) =
            watch::channel(build_shared_role_snap(&alloc_r, &weights, &pair_keys_r));
        let (cancel_tx_r, mut cancel_rx_r) = mpsc::channel(8);
        let (order_tx_r, _order_rx_r) = mpsc::channel(8);
        let mut handles_r = BTreeMap::new();
        handles_r.insert(
            sa_r.clone(),
            SubAccountActorHandle {
                cancel_tx: cancel_tx_r,
                order_tx: order_tx_r,
            },
        );
        let mut protected_map: BTreeMap<SubAccountId, BTreeSet<String>> = BTreeMap::new();
        let mut set = BTreeSet::new();
        set.insert("vid-orphan".to_string());
        protected_map.insert(sa_r, set);
        let mut ectx_r = EscalationCtx {
            role_allocator: &mut alloc_r,
            pairs_state: &mut pairs_r,
            actor_handles: &handles_r,
            actor_ev_tx: &actor_ev_tx,
            wal: &wal,
            role_tx: &role_tx_r,
            weights: &weights,
            pair_keys: &pair_keys_r,
            is_live: true,
            startup_quarantined_orphan_ids: &protected_map,
        };
        let _ = reconcile_terminal_and_quarantined_slots(
            &mut ectx_r,
            &pk_r,
            &rt_r,
            2_500,
            2_500_000,
            &cfg,
        )
        .await;
        let cmd = cancel_rx_r
            .try_recv()
            .expect("recovered non-orphan Live order must trigger tracked DELETE");
        assert_eq!(cmd.venue_order_id, "vid-non-orphan");
        assert!(
            cancel_rx_r.try_recv().is_err(),
            "protected startup orphan must produce strictly 0 DELETE"
        );
        assert!(matches!(
            pairs_r.get(&pk_r).unwrap().bid_slot.state(),
            OrderState::Live { .. }
        ));
        assert!(matches!(
            pairs_r.get(&pk_r).unwrap().ask_slot.state(),
            OrderState::PendingCancel { .. }
        ));

        let _ = wal.finish(None).await;
        let _ = wal_h.await;
        let _ = std::fs::remove_dir_all(&tmp_dir);
    }

    #[tokio::test]
    async fn check_pair_drain_cancels_live_slot_when_flat_and_emits_role_snapshot_wal() {
        let sa = SubAccountId::parse("sa_00000000000000000000000000000013").unwrap();
        let sym = TradingPair::parse("AAA-BBB").unwrap();
        let mut st = mk_pair_state(&sa, &sym);
        let cfg = EngineConfig::default();
        let v_ask = mk_version(
            "cid-flat-ask",
            Some("vid-flat-ask"),
            ExecOrderSide::Sell,
            "0.5",
            1,
        );
        st.ask_slot.begin_place(v_ask, 1_000).unwrap();
        st.ask_slot
            .on_place_receipt("cid-flat-ask", "vid-flat-ask", 1_010, 1_010)
            .unwrap();
        assert!(st.wap.inv_base.is_zero());

        let pk = st.key.clone();
        let mut pairs_state = BTreeMap::new();
        pairs_state.insert(pk.clone(), st);
        let mut alloc = RoleAllocator::new(vec![(pk.clone(), Some("p1".into()), false)]);
        promote_pair_to_quoting(&mut alloc, &pk, &cfg);
        let mut exit_cfg = cfg.clone();
        exit_cfg.k_exit = 1;
        let bad_summary = engine_core::RoleMarkoutSummary {
            source_kind: engine_core::MarkoutSourceKind::PublicProxy,
            n_samples: exit_cfg.min_markout_samples,
            n_blocks: exit_cfg.min_markout_blocks,
            n_own_fills: 0,
            mean_bps: Some(exit_cfg.theta_exit_bps - 5.0),
            mean_own_bps: None,
            lcb_bps: Some(exit_cfg.theta_exit_bps - 5.0),
            cvar_05_bps: Some(exit_cfg.cvar_exit_floor_bps - 5.0),
        };
        assert_eq!(
            alloc.evaluate_transition(
                &pk,
                RoleEvalInput {
                    markout: bad_summary,
                    weights_stale: false,
                    has_active_lead: false,
                    clock_alignment: ClockAlignment::Calibrated,
                    pair_active: true,
                    now_epoch_ms: 11_000,
                    now_mono_us: 11_000,
                },
                &exit_cfg,
            ),
            PairRoleState::Draining
        );

        let (cancel_tx, mut cancel_rx) = mpsc::channel(8);
        let (order_tx, _order_rx) = mpsc::channel(8);
        let mut handles = BTreeMap::new();
        handles.insert(
            sa,
            SubAccountActorHandle {
                cancel_tx,
                order_tx,
            },
        );
        let (actor_ev_tx, _actor_ev_rx) = mpsc::channel(8);
        let tmp_dir = std::env::temp_dir().join(format!(
            "engine_rt_unit_drain_flat_{}_{}",
            std::process::id(),
            current_epoch_ms()
        ));
        let (wal, _dl, wal_h) = spawn_wal_writer(WalConfig {
            out_dir: tmp_dir.clone(),
            session_id: format_session_id(current_epoch_ms(), std::process::id(), 5).unwrap(),
            max_disk_bytes: 1_000_000,
            wal_sync_mode: WalSyncMode::Flush,
            wal_sync_interval_ms: 250,
            is_replay: false,
        })
        .unwrap();
        let weights = WeightMatrix::new(vec![sym]);
        let pair_keys = vec![pk.clone()];
        let (role_tx, mut role_rx) =
            watch::channel(build_shared_role_snap(&alloc, &weights, &pair_keys));
        let no_orphans: BTreeMap<SubAccountId, BTreeSet<String>> = BTreeMap::new();
        let mut ectx = EscalationCtx {
            role_allocator: &mut alloc,
            pairs_state: &mut pairs_state,
            actor_handles: &handles,
            actor_ev_tx: &actor_ev_tx,
            wal: &wal,
            role_tx: &role_tx,
            weights: &weights,
            pair_keys: &pair_keys,
            is_live: true,
            startup_quarantined_orphan_ids: &no_orphans,
        };

        // Nit 4 : inv_base == 0 en Draining -> DELETE défensif immédiat sur ask_slot Live.
        let wf1 = check_pair_drain_and_deadlines(
            &mut ectx,
            &pk,
            &BTreeMap::new(),
            12_000,
            12_000,
            &exit_cfg,
        )
        .await;
        assert!(!wf1);
        let cmd = cancel_rx
            .try_recv()
            .expect("flat Draining pair must defensively cancel remaining Live order");
        assert_eq!(cmd.venue_order_id, "vid-flat-ask");
        assert_eq!(cmd.reason, "drain_flat_cancel_ask");
        assert_eq!(
            ectx.role_allocator.state(&pk),
            Some(PairRoleState::Draining)
        );

        // Clôture du slot -> transition Draining -> SensorOnly + RoleAssignmentSnapshot WAL (Nit 6).
        let st_mut = ectx.pairs_state.get_mut(&pk).unwrap();
        st_mut.ask_slot.on_cancel_200_ok(12_100, 12_100).unwrap();
        st_mut
            .ask_slot
            .try_close_terminal_way_i(FixedDecimal::ZERO)
            .unwrap();
        let wf2 = check_pair_drain_and_deadlines(
            &mut ectx,
            &pk,
            &BTreeMap::new(),
            12_200,
            12_200,
            &exit_cfg,
        )
        .await;
        assert!(!wf2);
        assert_eq!(
            ectx.role_allocator.state(&pk),
            Some(PairRoleState::SensorOnly)
        );
        assert!(role_rx.has_changed().unwrap());
        let snap = role_rx.borrow_and_update().clone();
        assert_eq!(snap.states.get(&pk), Some(&PairRoleState::SensorOnly));

        let _ = wal.finish(None).await;
        let _ = wal_h.await;
        let envs = read_wal_envelopes(&tmp_dir);
        assert!(envs.iter().any(|e| {
            matches!(
                &e.record,
                ExecutionRecord::RoleAssignmentSnapshot { pairs, .. }
                    if pairs.iter().any(|p| p.state == PairRoleState::SensorOnly)
            )
        }));
        let _ = std::fs::remove_dir_all(&tmp_dir);
    }
}
