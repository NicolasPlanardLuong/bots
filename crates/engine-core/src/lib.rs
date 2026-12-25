#![forbid(unsafe_code)]

//! Noyau pur synchrone de la Phase 2 : arithmétique signée exacte, configuration validée,
//! enveloppe/variantes NDJSON `exec_schema_version = 1`, tampons circulaires bornés,
//! calibration horloge live, lead-lag / `VR(60s)`, markout causal, `RoleAllocator`,
//! pricing exact `offset_ppm`, stratégie AS/VR + bouclier asymétrique, risque,
//! machine à états d'ordre, matrice de réconciliation et suivi `private_trades`.
//!
//! Zéro `revx-client`, zéro `tokio`, zéro `reqwest`, zéro `support`, zéro I/O réseau.

pub mod clock;
pub mod config;
pub mod exec_record;
pub mod leadlag;
pub mod markout;
pub mod order_sm;
pub mod pricing;
pub mod private_trades;
pub mod reconcile;
pub mod ring;
pub mod risk;
pub mod role_allocator;
pub mod signed_decimal;
pub mod strategy;

pub use clock::{
    CLOCK_WINDOW_MS, ClockObservationResult, ClockSnapshot, DEFAULT_MAX_NTP_JUMPS,
    DEFAULT_MAX_SKEW_SAMPLES, FROZEN_VENUE_TS_THRESHOLD_COUNT, LiveClockEstimator,
    MIN_CLOCK_EPSILON_MS, NtpJumpSpan, compute_t_venue_ms, validate_nit3_clock_params,
};
pub use config::{
    ConfigError, DEDUP_ENTRY_BUDGET_BYTES, EngineConfig, EngineMode, LEAD_SAMPLE_BUDGET_BYTES,
    MARKOUT_SAMPLE_BUDGET_BYTES, MAX_RAM_BUDGET_BYTES, QuotingFeedDescriptor, RequoteMode,
    SignalMode, StaleLeaderAction, StartupOrphanPolicy, WalSyncMode, ZeroWeightsPolicy,
};
pub use exec_record::{
    ClockAlignment, EXEC_SCHEMA_VERSION, ExecErrorCountSummary, ExecFeedMetadata, ExecOrderSide,
    ExecRecordError, ExecutionRecord, ExecutionRecordEnvelope, LatchScope, LatencySummaryUs,
    MarkoutSourceKind, OrderIntentKind, PairRoleSnapshot, PairRoleState, RiskEventKind,
    RiskSeverity, RoleSnapshotSource, SESSION_ID_LEN, is_valid_session_id, is_valid_sub_account_id,
};
pub use leadlag::{
    HyCorrelationResult, HyInterval, HySeries, LEAD_STALE_THRESHOLD_US, LEAD_TRIGGER_DECLUSTER_US,
    LeadLagUpdateReport, PairLeadScore, SigmaEwmaEstimator, VarianceRatioResult, WeightMatrix,
    compute_hy_shifted, compute_variance_ratio, compute_variance_ratio_60s,
    count_declustered_lead_triggers, eff_grid_ms, is_valid_lead_sample, lookup_past_return_bps,
    raw_scores_to_w_obs,
};
pub use markout::{
    AlignedBookPoint, MARKOUT_BLOCK_MS, MARKOUT_STALE_MS, MarkoutExclusionCounts,
    MarkoutWindowStats, MaturedOwnMarkout, OWN_MARKOUT_HORIZONS_SECS, PairMarkoutTracker,
    PendingMarkoutEntry, RoleMarkoutSummary, collect_window_samples, compute_block_markout_stats,
    compute_role_markout_summary, maker_side_from_aggressor,
};
pub use order_sm::{
    AmbiguousOrigin, OrderSlot, OrderSmError, OrderState, OrderVersion, QuarantinedOrigin,
    SlotTransitionOutcome, TerminalStatus,
};
pub use pricing::{
    MIN_OFFSET_PPM_EXCLUSIVE, PricedOrder, PricingError, RestingPriceRange, apply_offset_ppm,
    bps_to_offset_ppm_ask, bps_to_offset_ppm_bid, check_no_self_cross, compute_order_base_size,
    compute_post_only_price, price_and_size_order,
};
pub use private_trades::{
    AttributionCandidate, AttributionResult, ClockUpdateOutcome, InFlightPrivateTradesPoll,
    MAX_PRIVATE_TRADE_RANGE_MS, PollProcessOutcome, PrivateTradeEvent, PrivateTradesDedupTable,
    PrivateTradesEscalation, PrivateTradesTracker, WayIiProof, attribute_trade,
};
pub use reconcile::{
    MutatorErrorClass, MutatorErrorDecision, MutatorOp, ObservedOrderState, ReconcileDecision,
    ReconcileScanInput, RejectCounter, V1SyncRejectProof, check_v1_partial_fill_breaks_v2,
    classify_mutator_error, compute_reconcile_query_window, evaluate_reconcile_matrix,
};
pub use ring::{
    FixedRing, FixedRingIter, LEAD_FLAG_HAS_VENUE_TS, LEAD_FLAG_NTP_JUMP_BEFORE, LEAD_FLAG_STALE,
    LEAD_FLAG_VALID, LEAD_FLAG_VENUE_FROZEN, LeadSample, MARKOUT_FLAG_CALIBRATED,
    MARKOUT_FLAG_EXCLUDED_NTP, MARKOUT_FLAG_EXCLUDED_STALE, MARKOUT_FLAG_HAS_MARKOUT,
    MARKOUT_FLAG_OWN_FILL, MarkoutSample, RingError,
};
pub use risk::{
    BalanceSnapshotGate, BookGuard, BookRejectReason, DriftCheckDecision, DriftMonitor,
    DriftToleranceVerdict, ExposureCheckOutcome, ExposureRejectReason, LocalReservations,
    PairExposureInput, PostSnapshotFill, ReservationSlot, ReservationVersion, RttBreaker,
    ValidatedBbo, WapTracker, check_drift_base_tolerance, check_drift_quote_tolerance,
    check_exposure_caps, classify_dust_below_min_order, compute_local_reservations,
    is_kill_switch_triggered, is_reduce_only_active, retain_fills_after_balance_snapshot,
    validate_order_book,
};
pub use role_allocator::{
    DrainCompleteOutcome, PairKey, PairRoleEntry, QuarantineAction, QuarantineDeletePolicy,
    QuarantineReason, QuarantineRecoveryOutcome, QuarantineScopeKind, RoleAllocator, RoleEvalInput,
};
pub use signed_decimal::{SignedDecimal, SignedRoundingMode};
pub use strategy::{
    AlphaEvalOutcome, AsymmetricShield, InventoryAgeTracker, LeaderSignalInput,
    PostFillFeedbackState, PostFillSideEffect, ReservationQuoteBps, ShieldDecision,
    SideShieldState, SpreadGuardOk, apply_continuous_half_spread_floor, check_spread_guard,
    compute_composite_alpha, compute_reservation_and_offsets_bps, should_suppress_requote,
};
