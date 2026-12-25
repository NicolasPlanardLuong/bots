//! Enveloppe et variantes NDJSON dédiées à la Phase 2 (`exec_schema_version = 1`).
//!
//! Conforme à `REQ-TEL-001`, `REQ-TEL-002`, `REQ-ROL-009`, `REQ-TEL-007` et `ARCHITECTURE_PHASE2.md` §4.2 & §5 Nit 1.
//! Aucun `HashMap` (déterminisme JSON strict), `#[serde(deny_unknown_fields)]`, rejet de tout `NaN`/`Inf`.

use std::collections::BTreeMap;
use std::fmt;

use domain::{FixedDecimal, TradingPair};

use crate::config::{EngineConfig, EngineMode, RequoteMode, StartupOrphanPolicy, WalSyncMode};
use crate::signed_decimal::SignedDecimal;

/// Version canonique du schéma NDJSON d'exécution (`exec-*.ndjson`), distincte de `domain::SCHEMA_VERSION`.
pub const EXEC_SCHEMA_VERSION: u16 = 1;

/// Longueur fixe exacte de `session_id` : `YYYYMMDDTHHMMSS.mmmZ-p{pid:010}-n{nonce:04}`.
pub const SESSION_ID_LEN: usize = 38;

/// Longueur fixe exacte de `sub_account_id` : `"sa_"` + 32 chiffres hexadécimaux minuscules.
const SUB_ACCOUNT_ID_LEN: usize = 35;

/// Vérifie le format strict `sa_<32 hex minuscules>` (`REQ-EXE-002`, `REQ-TEL-005`).
pub fn is_valid_sub_account_id(s: &str) -> bool {
    if s.len() != SUB_ACCOUNT_ID_LEN {
        return false;
    }
    let Some(hex) = s.strip_prefix("sa_") else {
        return false;
    };
    hex.len() == 32
        && hex
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// Vérifie le format fixe `YYYYMMDDTHHMMSS.mmmZ-p{pid:010}-n{nonce:04}` (`REQ-TEL-001`, nonce `0001..=9999`).
pub fn is_valid_session_id(s: &str) -> bool {
    if s.len() != SESSION_ID_LEN || !s.is_ascii() {
        return false;
    }
    let Ok(arr) = <&[u8; SESSION_ID_LEN]>::try_from(s.as_bytes()) else {
        return false;
    };
    let [
        y0,
        y1,
        y2,
        y3,
        m0,
        m1,
        d0,
        d1,
        b'T',
        h0,
        h1,
        min0,
        min1,
        s0,
        s1,
        b'.',
        ms0,
        ms1,
        ms2,
        b'Z',
        b'-',
        b'p',
        p0,
        p1,
        p2,
        p3,
        p4,
        p5,
        p6,
        p7,
        p8,
        p9,
        b'-',
        b'n',
        n0,
        n1,
        n2,
        n3,
    ] = *arr
    else {
        return false;
    };

    let digits = [
        y0, y1, y2, y3, m0, m1, d0, d1, h0, h1, min0, min1, s0, s1, ms0, ms1, ms2, p0, p1, p2, p3,
        p4, p5, p6, p7, p8, p9, n0, n1, n2, n3,
    ];
    if !digits.iter().all(u8::is_ascii_digit) {
        return false;
    }

    let parse2 = |a: u8, b: u8| -> u8 { (a - b'0') * 10 + (b - b'0') };
    let year = (u16::from(y0 - b'0') * 1000)
        + (u16::from(y1 - b'0') * 100)
        + (u16::from(y2 - b'0') * 10)
        + u16::from(y3 - b'0');
    let month = parse2(m0, m1);
    let day = parse2(d0, d1);
    let hour = parse2(h0, h1);
    let minute = parse2(min0, min1);
    let second = parse2(s0, s1);

    let max_day = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            let leap =
                (year.is_multiple_of(4) && !year.is_multiple_of(100)) || year.is_multiple_of(400);
            if leap { 29 } else { 28 }
        }
        _ => return false,
    };
    let nonce_nonzero = n0 != b'0' || n1 != b'0' || n2 != b'0' || n3 != b'0';

    (1..=max_day).contains(&day) && hour <= 23 && minute <= 59 && second <= 59 && nonce_nonzero
}

/// Erreur de validation ou de sérialisation d'une enveloppe `ExecutionRecordEnvelope`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExecRecordError {
    InvalidSchemaVersion(u16),
    InvalidSeqId(u64),
    InvalidSessionId,
    InvalidSubAccountId,
    SubAccountScopeMismatch { detail: &'static str },
    InvalidSnapshotVersion(u64),
    EmptyField(&'static str),
    InvalidField(&'static str),
    NonFiniteFloat(&'static str),
    Serialization(String),
    UnexpectedNewline,
}

impl fmt::Display for ExecRecordError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidSchemaVersion(v) => {
                write!(
                    f,
                    "invalid exec_schema_version {v} (expected {EXEC_SCHEMA_VERSION})"
                )
            }
            Self::InvalidSeqId(id) => write!(f, "invalid seq_id {id} (must be >= 1)"),
            Self::InvalidSessionId => f.write_str("invalid session_id format (expected 38 chars)"),
            Self::InvalidSubAccountId => {
                f.write_str("invalid sub_account_id format (expected sa_<32 lowercase hex>)")
            }
            Self::SubAccountScopeMismatch { detail } => {
                write!(f, "sub_account_id scope violation (Nit 1): {detail}")
            }
            Self::InvalidSnapshotVersion(v) => {
                write!(
                    f,
                    "invalid RoleAssignmentSnapshot version {v} (must be >= 1)"
                )
            }
            Self::EmptyField(field) => write!(f, "field '{field}' must be non-empty"),
            Self::InvalidField(field) => write!(f, "field '{field}' has invalid format or value"),
            Self::NonFiniteFloat(field) => {
                write!(f, "non-finite float (NaN/Inf) in field '{field}'")
            }
            Self::Serialization(msg) => write!(f, "JSON serialization failed: {msg}"),
            Self::UnexpectedNewline => f.write_str("serialized NDJSON line contains newline"),
        }
    }
}

impl std::error::Error for ExecRecordError {}

/// Enveloppe NDJSON d'exécution (`exec_schema_version = 1`, `REQ-TEL-001`).
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecutionRecordEnvelope {
    pub exec_schema_version: u16,
    pub session_id: String,
    pub seq_id: u64,
    pub mono_us: u64,
    pub epoch_ms: u64,
    pub sub_account_id: Option<String>,
    pub feed_label: Option<String>,
    pub record: ExecutionRecord,
}

/// Portée durable d'un latch sticky persisté (`REQ-EXE-002`, `REQ-TEL-002`).
#[derive(
    Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
#[serde(tag = "scope_kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum LatchScope {
    Pair {
        sub_account_id: String,
        symbol: TradingPair,
    },
    SubAccount {
        sub_account_id: String,
    },
    GlobalKillSwitch,
}

/// Métadonnées publiques d'un flux dans `EngineStart` (sans chemin `.env`, `.pem` ni secret).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecFeedMetadata {
    pub sub_account_id: Option<String>,
    pub feed_label: String,
    pub symbol: TradingPair,
    pub sensor_only: bool,
}

/// Source de calcul d'un `RoleAssignmentSnapshot` (`REQ-ROL-009`).
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum RoleSnapshotSource {
    ColdBootstrap,
    LiveUpdate,
}

/// État de rôle d'une paire (`REQ-ROL-004`).
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum PairRoleState {
    SensorOnly,
    Quoting,
    Draining,
    Quarantined,
}

/// Source des métriques de markout retenue pour une paire (`REQ-ROL-007`, `REQ-ROL-009`).
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum MarkoutSourceKind {
    PublicProxy,
    OwnFills,
}

/// État d'alignement d'horloge live (`REQ-ROL-005`, `REQ-TEL-004`).
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum ClockAlignment {
    Calibrated,
    Uncalibrated,
}

/// Snapshot immuable d'une paire dans `RoleAssignmentSnapshot` (`REQ-ROL-009`).
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PairRoleSnapshot {
    pub sub_account_id: Option<String>,
    pub feed_label: Option<String>,
    pub symbol: TradingPair,
    pub state: PairRoleState,
    pub prev_state: Option<PairRoleState>,
    pub operator_ack_required: bool,
    pub source_kind: MarkoutSourceKind,
    pub n_samples: usize,
    pub n_blocks: usize,
    pub n_own_fills: usize,
    pub mean_bps: Option<f64>,
    pub lcb_bps: Option<f64>,
    pub cvar_05_bps: Option<f64>,
    pub weights_stale: bool,
    pub has_active_lead: bool,
    pub clock_alignment: ClockAlignment,
    pub veto_cooldown_until_ms: Option<u64>,
    pub reason_codes: Vec<String>,
}

/// Côté d'un ordre ou fill d'exécution.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
#[serde(rename_all = "lowercase")]
pub enum ExecOrderSide {
    Buy,
    Sell,
}

/// Nature d'une intention d'ordre journalisée avant appel HTTP.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum OrderIntentKind {
    Place,
    Replace,
    Cancel,
}

/// Catégorie d'événement de risque (`REQ-TEL-002`).
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum RiskEventKind {
    StateChange,
    Quarantine,
    KillSwitch,
    InventoryDrift,
    NtpJump,
    ResidualDust,
    PaginationTruncated,
    RttBreaker,
    BookGuard,
    RateLimitPause,
    ConsecutiveRejects,
    ClockUncalibrated,
}

/// Sévérité d'un `RiskEvent`.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum RiskSeverity {
    Info,
    Warning,
    Critical,
}

/// Raison normalisée d'arrêt du moteur (`REQ-EXE-010`, `REQ-TEL-007`).
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum EngineShutdownReason {
    CompletedDuration,
    SignalInterrupt,
    KillSwitch,
    FatalFeed,
    DiskLimitReached,
    WriterIoError,
    ReplayCompleted,
}

/// Quantiles de latence interne décision -> envoi HTTP en microsecondes (`REQ-TEL-007`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LatencySummaryUs {
    pub p50: u64,
    pub p95: u64,
    pub p99: u64,
    pub max: u64,
    pub samples: u64,
}

/// Décompte cumulé des classes d'erreur transport sur une session moteur (`REQ-TEL-007`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecErrorCountSummary {
    pub fatal: u64,
    pub rate_limited: u64,
    pub transient: u64,
    pub ambiguous_execution: u64,
    pub order_rejected: u64,
    pub invalid_request: u64,
    pub pagination_truncated: u64,
}

/// Les **12 variantes normatives** d'événements NDJSON Phase 2 (`REQ-TEL-002`).
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "record_type", rename_all = "snake_case", deny_unknown_fields)]
pub enum ExecutionRecord {
    EngineStart {
        mode: EngineMode,
        started_epoch_ms: u64,
        wal_sync_mode: WalSyncMode,
        wal_sync_interval_ms: u64,
        requote_mode: RequoteMode,
        startup_orphan_policy: StartupOrphanPolicy,
        post_only_instruction: Option<String>,
        price_step_overrides: BTreeMap<TradingPair, FixedDecimal>,
        max_disk_bytes: u64,
        min_free_mib: u64,
        feeds: Vec<ExecFeedMetadata>,
        config: Box<EngineConfig>,
    },
    RoleAssignmentSnapshot {
        version: u64,
        computed_at_ms: u64,
        computed_at_mono_us: u64,
        source: RoleSnapshotSource,
        weights: BTreeMap<TradingPair, BTreeMap<TradingPair, f64>>,
        pairs: Vec<PairRoleSnapshot>,
    },
    StrategyDecision {
        symbol: TradingPair,
        role_state: PairRoleState,
        t_book_recv_mono_us: u64,
        mid: FixedDecimal,
        spread_ticks: u64,
        spread_bps: f64,
        alpha_bps: f64,
        sigma_bps: f64,
        vr_factor: f64,
        tau_eff_s: f64,
        r_bps: f64,
        hs_bps: f64,
        bid_shield_tier: u8,
        ask_shield_tier: u8,
        reduce_only: bool,
        action: String,
        shadow_sell: bool,
        blocked_by_zero_inventory: bool,
        reason_codes: Vec<String>,
    },
    OrderIntent {
        symbol: TradingPair,
        client_order_id: String,
        parent_client_order_id: Option<String>,
        local_order_seq: u64,
        intent_kind: OrderIntentKind,
        side: ExecOrderSide,
        price: Option<FixedDecimal>,
        quantity: Option<FixedDecimal>,
        post_only_instruction: Option<String>,
        reduce_only: bool,
        t_intent_mono_us: u64,
        intent_ts_ms: u64,
    },
    OrderLifecycleEvent {
        symbol: TradingPair,
        client_order_id: String,
        venue_order_id: Option<String>,
        parent_client_order_id: Option<String>,
        local_order_seq: u64,
        side: ExecOrderSide,
        prev_state: String,
        new_state: String,
        price: Option<FixedDecimal>,
        quantity: Option<FixedDecimal>,
        filled_size: Option<FixedDecimal>,
        t_http_send_mono_us: Option<u64>,
        t_event_mono_us: u64,
        http_status: Option<u16>,
        error_kind: Option<String>,
        reason: String,
    },
    OwnFillEvent {
        symbol: TradingPair,
        client_order_id: Option<String>,
        venue_order_id: Option<String>,
        trade_id: Option<String>,
        side: ExecOrderSide,
        price: FixedDecimal,
        quantity: FixedDecimal,
        fee_amount: Option<FixedDecimal>,
        fee_currency: Option<String>,
        attribution_mode: String,
        trade_ts_venue_ms: u64,
        t_fill_detected_mono_us: u64,
        clock_alignment: ClockAlignment,
        realized_pnl_delta_quote: Option<SignedDecimal>,
    },
    OwnMarkoutEvent {
        symbol: TradingPair,
        client_order_id: Option<String>,
        trade_id: Option<String>,
        side: ExecOrderSide,
        horizon_s: u64,
        fill_price: FixedDecimal,
        ref_mid: Option<FixedDecimal>,
        markout_bps: Option<f64>,
        notional_quote: FixedDecimal,
        clock_alignment: ClockAlignment,
        excluded_reason: Option<String>,
        exclusion_rate: f64,
    },
    RiskEvent {
        kind: RiskEventKind,
        symbol: Option<TradingPair>,
        sticky: bool,
        severity: RiskSeverity,
        detail_redacted: String,
        observed_value: Option<SignedDecimal>,
        threshold_value: Option<SignedDecimal>,
    },
    ReconciliationEvent {
        symbol: TradingPair,
        origin: String,
        client_order_id: Option<String>,
        venue_order_id: Option<String>,
        outcome: String,
        pages_scanned: u32,
        truncated: bool,
        reconcile_duration_ms: u64,
        detail_redacted: String,
    },
    StickyLatchSet {
        scope: LatchScope,
        reason: String,
        ts_ms: u64,
    },
    StickyLatchCleared {
        scope: LatchScope,
        ack_flag: String,
        ts_ms: u64,
    },
    EngineEnd {
        ended_epoch_ms: u64,
        shutdown_reason: EngineShutdownReason,
        total_records: u64,
        dropped_records: u64,
        fatal_feeds_count: u32,
        kill_switch_triggered: bool,
        writer_io_error: bool,
        residual_open_orders_count: u64,
        role_counts: BTreeMap<PairRoleState, u64>,
        shield_tier1_count: u64,
        shield_tier2_cancels: u64,
        reject_counts_by_status: BTreeMap<String, u64>,
        rate_limit_429_count: u64,
        total_retry_after_ms: u64,
        reconciled_ambiguous_count: u64,
        reconciled_transient_count: u64,
        pagination_truncated_count: u64,
        residual_dust_count: u64,
        decision_to_send_latency_us: LatencySummaryUs,
        error_counts: ExecErrorCountSummary,
    },
}

#[inline]
fn ensure_finite(field: &'static str, v: f64) -> Result<(), ExecRecordError> {
    if !v.is_finite() {
        return Err(ExecRecordError::NonFiniteFloat(field));
    }
    Ok(())
}

#[inline]
fn ensure_opt_finite(field: &'static str, v: Option<f64>) -> Result<(), ExecRecordError> {
    if let Some(val) = v {
        ensure_finite(field, val)?;
    }
    Ok(())
}

impl ExecutionRecordEnvelope {
    fn validate_latch_scope(
        &self,
        scope: &LatchScope,
        non_empty_field: (&'static str, &str),
    ) -> Result<(), ExecRecordError> {
        if non_empty_field.1.is_empty() {
            return Err(ExecRecordError::EmptyField(non_empty_field.0));
        }
        match scope {
            LatchScope::GlobalKillSwitch => {
                if self.sub_account_id.is_some() {
                    return Err(ExecRecordError::SubAccountScopeMismatch {
                        detail: "GlobalKillSwitch latch requires sub_account_id = None",
                    });
                }
            }
            LatchScope::Pair {
                sub_account_id: scope_sa,
                ..
            }
            | LatchScope::SubAccount {
                sub_account_id: scope_sa,
            } => {
                if !is_valid_sub_account_id(scope_sa) {
                    return Err(ExecRecordError::InvalidSubAccountId);
                }
                if self.sub_account_id.as_deref() != Some(scope_sa.as_str()) {
                    return Err(ExecRecordError::SubAccountScopeMismatch {
                        detail: "envelope sub_account_id must match LatchScope sub_account_id",
                    });
                }
            }
        }
        Ok(())
    }

    fn require_live_sub_account(&self, is_replay: bool) -> Result<(), ExecRecordError> {
        if !is_replay && self.sub_account_id.is_none() {
            return Err(ExecRecordError::SubAccountScopeMismatch {
                detail: "scoped live/dry-run event requires Some(sub_account_id)",
            });
        }
        Ok(())
    }

    /// Valide version de schéma, `seq_id`, `session_id`, `sub_account_id`, la règle **Nit 1**,
    /// et l'absence stricte de tout flottant `NaN`/`Inf`.
    pub fn validate(&self, is_replay: bool) -> Result<(), ExecRecordError> {
        if self.exec_schema_version != EXEC_SCHEMA_VERSION {
            return Err(ExecRecordError::InvalidSchemaVersion(
                self.exec_schema_version,
            ));
        }
        if self.seq_id == 0 {
            return Err(ExecRecordError::InvalidSeqId(self.seq_id));
        }
        if !is_valid_session_id(&self.session_id) {
            return Err(ExecRecordError::InvalidSessionId);
        }
        if let Some(ref sa) = self.sub_account_id
            && !is_valid_sub_account_id(sa)
        {
            return Err(ExecRecordError::InvalidSubAccountId);
        }

        match &self.record {
            ExecutionRecord::EngineStart { feeds, config, .. } => {
                if self.sub_account_id.is_some() {
                    return Err(ExecRecordError::SubAccountScopeMismatch {
                        detail: "EngineStart requires sub_account_id = None",
                    });
                }
                for feed in feeds {
                    match &feed.sub_account_id {
                        Some(sa) if !is_valid_sub_account_id(sa) => {
                            return Err(ExecRecordError::InvalidSubAccountId);
                        }
                        None if !is_replay => {
                            return Err(ExecRecordError::SubAccountScopeMismatch {
                                detail: "EngineStart feed requires Some(sub_account_id) in live/dry-run",
                            });
                        }
                        _ => {}
                    }
                }
                if let Some(field) = config.first_non_finite_float() {
                    return Err(ExecRecordError::NonFiniteFloat(field));
                }
            }
            ExecutionRecord::EngineEnd {
                reject_counts_by_status,
                ..
            } => {
                if self.sub_account_id.is_some() {
                    return Err(ExecRecordError::SubAccountScopeMismatch {
                        detail: "EngineEnd requires sub_account_id = None",
                    });
                }
                for status_key in reject_counts_by_status.keys() {
                    if !status_key.parse::<u16>().is_ok_and(|code| {
                        (100..=599).contains(&code) && code.to_string() == *status_key
                    }) {
                        return Err(ExecRecordError::InvalidField("reject_counts_by_status"));
                    }
                }
            }
            ExecutionRecord::RoleAssignmentSnapshot {
                version,
                weights,
                pairs,
                ..
            } => {
                if self.sub_account_id.is_some() {
                    return Err(ExecRecordError::SubAccountScopeMismatch {
                        detail: "RoleAssignmentSnapshot requires envelope sub_account_id = None",
                    });
                }
                if *version == 0 {
                    return Err(ExecRecordError::InvalidSnapshotVersion(*version));
                }
                for row in weights.values() {
                    for &w in row.values() {
                        ensure_finite("weights", w)?;
                    }
                }
                for pair in pairs {
                    match &pair.sub_account_id {
                        Some(sa) if !is_valid_sub_account_id(sa) => {
                            return Err(ExecRecordError::InvalidSubAccountId);
                        }
                        None if !is_replay => {
                            return Err(ExecRecordError::SubAccountScopeMismatch {
                                detail: "RoleAssignmentSnapshot pair entry requires Some(sub_account_id) in live/dry-run",
                            });
                        }
                        _ => {}
                    }
                    ensure_opt_finite("mean_bps", pair.mean_bps)?;
                    ensure_opt_finite("lcb_bps", pair.lcb_bps)?;
                    ensure_opt_finite("cvar_05_bps", pair.cvar_05_bps)?;
                }
            }
            ExecutionRecord::StrategyDecision {
                spread_bps,
                alpha_bps,
                sigma_bps,
                vr_factor,
                tau_eff_s,
                r_bps,
                hs_bps,
                ..
            } => {
                self.require_live_sub_account(is_replay)?;
                ensure_finite("spread_bps", *spread_bps)?;
                ensure_finite("alpha_bps", *alpha_bps)?;
                ensure_finite("sigma_bps", *sigma_bps)?;
                ensure_finite("vr_factor", *vr_factor)?;
                ensure_finite("tau_eff_s", *tau_eff_s)?;
                ensure_finite("r_bps", *r_bps)?;
                ensure_finite("hs_bps", *hs_bps)?;
            }
            ExecutionRecord::OrderIntent { .. }
            | ExecutionRecord::OrderLifecycleEvent { .. }
            | ExecutionRecord::OwnFillEvent { .. }
            | ExecutionRecord::ReconciliationEvent { .. } => {
                self.require_live_sub_account(is_replay)?;
            }
            ExecutionRecord::OwnMarkoutEvent {
                markout_bps,
                exclusion_rate,
                ..
            } => {
                self.require_live_sub_account(is_replay)?;
                ensure_opt_finite("markout_bps", *markout_bps)?;
                ensure_finite("exclusion_rate", *exclusion_rate)?;
            }
            ExecutionRecord::RiskEvent { kind, .. } => {
                if !is_replay {
                    if *kind == RiskEventKind::KillSwitch {
                        if self.sub_account_id.is_some() {
                            return Err(ExecRecordError::SubAccountScopeMismatch {
                                detail: "global RiskEvent(KillSwitch) requires sub_account_id = None",
                            });
                        }
                    } else if self.sub_account_id.is_none() {
                        return Err(ExecRecordError::SubAccountScopeMismatch {
                            detail: "non-KillSwitch RiskEvent requires Some(sub_account_id) in live/dry-run",
                        });
                    }
                }
            }
            ExecutionRecord::StickyLatchSet { scope, reason, .. } => {
                self.validate_latch_scope(scope, ("reason", reason))?;
            }
            ExecutionRecord::StickyLatchCleared {
                scope, ack_flag, ..
            } => {
                self.validate_latch_scope(scope, ("ack_flag", ack_flag))?;
            }
        }

        Ok(())
    }

    /// Valide puis sérialise en une ligne NDJSON déterministe sans `NaN`/`Inf` ni saut de ligne.
    pub fn to_ndjson_line(&self, is_replay: bool) -> Result<String, ExecRecordError> {
        self.validate(is_replay)?;
        let line = serde_json::to_string(self)
            .map_err(|e| ExecRecordError::Serialization(e.to_string()))?;
        if line.contains('\n') || line.contains('\r') {
            return Err(ExecRecordError::UnexpectedNewline);
        }
        Ok(line)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const VALID_SESSION: &str = "20261225T163109.123Z-p0000046899-n0001";
    const SA_1: &str = "sa_0123456789abcdef0123456789abcdef";
    const SA_2: &str = "sa_fedcba9876543210fedcba9876543210";

    fn pair(sym: &str) -> TradingPair {
        TradingPair::parse(sym).unwrap()
    }

    fn base_env(sub_account_id: Option<&str>, record: ExecutionRecord) -> ExecutionRecordEnvelope {
        ExecutionRecordEnvelope {
            exec_schema_version: EXEC_SCHEMA_VERSION,
            session_id: VALID_SESSION.to_string(),
            seq_id: 1,
            mono_us: 1_000,
            epoch_ms: 1_700_000_000_000,
            sub_account_id: sub_account_id.map(str::to_string),
            feed_label: Some("feed_alpha".to_string()),
            record,
        }
    }

    #[test]
    fn session_id_and_sub_account_id_validation() {
        assert_eq!(VALID_SESSION.len(), SESSION_ID_LEN);
        assert!(is_valid_session_id(VALID_SESSION));
        assert!(is_valid_session_id(
            "20240229T235959.999Z-p0000000001-n9999"
        ));
        for bad in [
            "",
            "20261225T163109.123Z-p0000046899-n000",
            "20261225T163109.123Z-p0000046899-n00001",
            "20261225T163109.123Z-p0000046899-n0000",
            "20261225T163109.123Z-p000004689a-n0001",
            "20261225T163109.123X-p0000046899-n0001",
            "20261325T163109.123Z-p0000046899-n0001",
            "20260229T163109.123Z-p0000046899-n0001",
            "20261225T243109.123Z-p0000046899-n0001",
            "20261225T166009.123Z-p0000046899-n0001",
            "20261225T163160.123Z-p0000046899-n0001",
            "20261225t163109.123Z-p0000046899-n0001",
        ] {
            assert!(!is_valid_session_id(bad), "should reject {bad:?}");
        }

        assert!(is_valid_sub_account_id(SA_1));
        assert!(is_valid_sub_account_id(SA_2));
        for bad in [
            "",
            "sa_0123456789abcdef0123456789abcde",
            "sa_0123456789abcdef0123456789abcdeff",
            "sa_0123456789ABCDEF0123456789ABCDEF",
            "sb_0123456789abcdef0123456789abcdef",
            "sa_0123456789abcdef0123456789abcdeg",
        ] {
            assert!(!is_valid_sub_account_id(bad), "should reject {bad:?}");
        }
    }

    #[test]
    fn round_trip_deterministic_all_12_variants_and_latch_scopes() {
        let p1 = pair("AAA-BBB");
        let p2 = pair("CCC-BBB");
        let mut overrides = BTreeMap::new();
        overrides.insert(p1.clone(), FixedDecimal::parse("0.01").unwrap());

        let mut weights = BTreeMap::new();
        let mut row = BTreeMap::new();
        row.insert(p2.clone(), 0.75);
        weights.insert(p1.clone(), row);

        let mut role_counts = BTreeMap::new();
        role_counts.insert(PairRoleState::SensorOnly, 1);
        role_counts.insert(PairRoleState::Quoting, 1);

        let mut reject_counts = BTreeMap::new();
        reject_counts.insert("422".to_string(), 1);
        reject_counts.insert("400".to_string(), 2);

        let cases: Vec<(Option<&str>, ExecutionRecord)> = vec![
            (
                None,
                ExecutionRecord::EngineStart {
                    mode: EngineMode::DryRun,
                    started_epoch_ms: 1_700_000_000_000,
                    wal_sync_mode: WalSyncMode::PeriodicFsync,
                    wal_sync_interval_ms: 250,
                    requote_mode: RequoteMode::CancelThenPlace,
                    startup_orphan_policy: StartupOrphanPolicy::Quarantine,
                    post_only_instruction: Some("VERIFIED_MAKER".to_string()),
                    price_step_overrides: overrides,
                    max_disk_bytes: 12_884_901_888,
                    min_free_mib: 2_048,
                    feeds: vec![ExecFeedMetadata {
                        sub_account_id: Some(SA_1.to_string()),
                        feed_label: "feed_alpha".to_string(),
                        symbol: p1.clone(),
                        sensor_only: false,
                    }],
                    config: Box::new(EngineConfig::default()),
                },
            ),
            (
                None,
                ExecutionRecord::RoleAssignmentSnapshot {
                    version: 1,
                    computed_at_ms: 1_700_000_000_500,
                    computed_at_mono_us: 2_000,
                    source: RoleSnapshotSource::LiveUpdate,
                    weights,
                    pairs: vec![PairRoleSnapshot {
                        sub_account_id: Some(SA_1.to_string()),
                        feed_label: Some("feed_alpha".to_string()),
                        symbol: p1.clone(),
                        state: PairRoleState::Quoting,
                        prev_state: Some(PairRoleState::SensorOnly),
                        operator_ack_required: false,
                        source_kind: MarkoutSourceKind::OwnFills,
                        n_samples: 120,
                        n_blocks: 35,
                        n_own_fills: 25,
                        mean_bps: Some(0.5),
                        lcb_bps: Some(0.2),
                        cvar_05_bps: Some(-5.0),
                        weights_stale: false,
                        has_active_lead: true,
                        clock_alignment: ClockAlignment::Calibrated,
                        veto_cooldown_until_ms: None,
                        reason_codes: vec!["enter_ok".to_string()],
                    }],
                },
            ),
            (
                Some(SA_1),
                ExecutionRecord::StrategyDecision {
                    symbol: p1.clone(),
                    role_state: PairRoleState::Quoting,
                    t_book_recv_mono_us: 3_000,
                    mid: FixedDecimal::parse("100.5").unwrap(),
                    spread_ticks: 4,
                    spread_bps: 3.98,
                    alpha_bps: 0.4,
                    sigma_bps: 1.2,
                    vr_factor: 1.8,
                    tau_eff_s: 18.0,
                    r_bps: 0.14,
                    hs_bps: 2.5,
                    bid_shield_tier: 0,
                    ask_shield_tier: 1,
                    reduce_only: false,
                    action: "quote".to_string(),
                    shadow_sell: true,
                    blocked_by_zero_inventory: true,
                    reason_codes: vec!["tier1_ask".to_string()],
                },
            ),
            (
                Some(SA_1),
                ExecutionRecord::OrderIntent {
                    symbol: p1.clone(),
                    client_order_id: "00000000-0000-4000-8000-000000000001".to_string(),
                    parent_client_order_id: None,
                    local_order_seq: 1,
                    intent_kind: OrderIntentKind::Place,
                    side: ExecOrderSide::Buy,
                    price: Some(FixedDecimal::parse("100.4").unwrap()),
                    quantity: Some(FixedDecimal::parse("0.01").unwrap()),
                    post_only_instruction: Some("VERIFIED_MAKER".to_string()),
                    reduce_only: false,
                    t_intent_mono_us: 3_500,
                    intent_ts_ms: 1_700_000_001_000,
                },
            ),
            (
                Some(SA_1),
                ExecutionRecord::OrderLifecycleEvent {
                    symbol: p1.clone(),
                    client_order_id: "00000000-0000-4000-8000-000000000001".to_string(),
                    venue_order_id: Some("venue-1".to_string()),
                    parent_client_order_id: None,
                    local_order_seq: 1,
                    side: ExecOrderSide::Buy,
                    prev_state: "pending_place".to_string(),
                    new_state: "live".to_string(),
                    price: Some(FixedDecimal::parse("100.4").unwrap()),
                    quantity: Some(FixedDecimal::parse("0.01").unwrap()),
                    filled_size: Some(FixedDecimal::ZERO),
                    t_http_send_mono_us: Some(4_000),
                    t_event_mono_us: 25_000,
                    http_status: Some(200),
                    error_kind: None,
                    reason: "ack".to_string(),
                },
            ),
            (
                Some(SA_1),
                ExecutionRecord::OwnFillEvent {
                    symbol: p1.clone(),
                    client_order_id: Some("00000000-0000-4000-8000-000000000001".to_string()),
                    venue_order_id: Some("venue-1".to_string()),
                    trade_id: Some("tr-1".to_string()),
                    side: ExecOrderSide::Buy,
                    price: FixedDecimal::parse("100.4").unwrap(),
                    quantity: FixedDecimal::parse("0.005").unwrap(),
                    fee_amount: Some(FixedDecimal::ZERO),
                    fee_currency: Some("BBB".to_string()),
                    attribution_mode: "exact_order_id".to_string(),
                    trade_ts_venue_ms: 1_700_000_001_500,
                    t_fill_detected_mono_us: 30_000,
                    clock_alignment: ClockAlignment::Calibrated,
                    realized_pnl_delta_quote: Some(SignedDecimal::parse("-0.01").unwrap()),
                },
            ),
            (
                Some(SA_1),
                ExecutionRecord::OwnMarkoutEvent {
                    symbol: p1.clone(),
                    client_order_id: Some("00000000-0000-4000-8000-000000000001".to_string()),
                    trade_id: Some("tr-1".to_string()),
                    side: ExecOrderSide::Buy,
                    horizon_s: 5,
                    fill_price: FixedDecimal::parse("100.4").unwrap(),
                    ref_mid: Some(FixedDecimal::parse("100.45").unwrap()),
                    markout_bps: Some(4.98),
                    notional_quote: FixedDecimal::parse("0.502").unwrap(),
                    clock_alignment: ClockAlignment::Calibrated,
                    excluded_reason: None,
                    exclusion_rate: 0.02,
                },
            ),
            (
                Some(SA_1),
                ExecutionRecord::RiskEvent {
                    kind: RiskEventKind::ResidualDust,
                    symbol: Some(p1.clone()),
                    sticky: false,
                    severity: RiskSeverity::Warning,
                    detail_redacted: "dust below min order".to_string(),
                    observed_value: Some(SignedDecimal::parse("0.0001").unwrap()),
                    threshold_value: Some(SignedDecimal::parse("0.001").unwrap()),
                },
            ),
            (
                Some(SA_1),
                ExecutionRecord::ReconciliationEvent {
                    symbol: p1.clone(),
                    origin: "pending_cancel".to_string(),
                    client_order_id: Some("00000000-0000-4000-8000-000000000001".to_string()),
                    venue_order_id: Some("venue-1".to_string()),
                    outcome: "terminal_canceled".to_string(),
                    pages_scanned: 1,
                    truncated: false,
                    reconcile_duration_ms: 42,
                    detail_redacted: "ok".to_string(),
                },
            ),
            (
                Some(SA_1),
                ExecutionRecord::StickyLatchSet {
                    scope: LatchScope::Pair {
                        sub_account_id: SA_1.to_string(),
                        symbol: p1,
                    },
                    reason: "startup_orphan".to_string(),
                    ts_ms: 1_700_000_002_000,
                },
            ),
            (
                None,
                ExecutionRecord::StickyLatchCleared {
                    scope: LatchScope::GlobalKillSwitch,
                    ack_flag: "--ack-kill-switch".to_string(),
                    ts_ms: 1_700_000_003_000,
                },
            ),
            (
                None,
                ExecutionRecord::EngineEnd {
                    ended_epoch_ms: 1_700_000_010_000,
                    shutdown_reason: EngineShutdownReason::CompletedDuration,
                    total_records: 12,
                    dropped_records: 0,
                    fatal_feeds_count: 0,
                    kill_switch_triggered: false,
                    writer_io_error: false,
                    residual_open_orders_count: 0,
                    role_counts,
                    shield_tier1_count: 3,
                    shield_tier2_cancels: 1,
                    reject_counts_by_status: reject_counts,
                    rate_limit_429_count: 0,
                    total_retry_after_ms: 0,
                    reconciled_ambiguous_count: 1,
                    reconciled_transient_count: 0,
                    pagination_truncated_count: 0,
                    residual_dust_count: 1,
                    decision_to_send_latency_us: LatencySummaryUs {
                        p50: 400,
                        p95: 900,
                        p99: 1_500,
                        max: 2_100,
                        samples: 100,
                    },
                    error_counts: ExecErrorCountSummary::default(),
                },
            ),
        ];

        assert_eq!(cases.len(), 12);
        for (idx, (sa, rec)) in cases.into_iter().enumerate() {
            let mut env = base_env(sa, rec);
            env.seq_id = (idx as u64) + 1;

            let line1 = env.to_ndjson_line(false).unwrap();
            let line2 = env.to_ndjson_line(false).unwrap();
            assert_eq!(line1, line2, "serialization must be byte-deterministic");
            assert!(line1.contains("\"exec_schema_version\":1"));
            assert!(line1.contains("\"record_type\":"));
            assert!(!line1.contains('\n'));

            let decoded: ExecutionRecordEnvelope = serde_json::from_str(&line1).unwrap();
            assert_eq!(decoded, env);
            decoded.validate(false).unwrap();
        }

        // Also check LatchScope::SubAccount round-trip.
        let sub_latch = base_env(
            Some(SA_2),
            ExecutionRecord::StickyLatchSet {
                scope: LatchScope::SubAccount {
                    sub_account_id: SA_2.to_string(),
                },
                reason: "fatal_auth".to_string(),
                ts_ms: 1_700_000_004_000,
            },
        );
        let j = sub_latch.to_ndjson_line(false).unwrap();
        assert!(j.contains("\"scope_kind\":\"sub_account\""));
        let decoded: ExecutionRecordEnvelope = serde_json::from_str(&j).unwrap();
        assert_eq!(decoded, sub_latch);
    }

    #[test]
    fn nit_1_enforcement_live_vs_replay() {
        let p1 = pair("AAA-BBB");
        let decision = ExecutionRecord::StrategyDecision {
            symbol: p1.clone(),
            role_state: PairRoleState::SensorOnly,
            t_book_recv_mono_us: 10,
            mid: FixedDecimal::parse("10").unwrap(),
            spread_ticks: 2,
            spread_bps: 2.0,
            alpha_bps: 0.0,
            sigma_bps: 0.25,
            vr_factor: 1.0,
            tau_eff_s: 10.0,
            r_bps: 0.0,
            hs_bps: 2.0,
            bid_shield_tier: 0,
            ask_shield_tier: 0,
            reduce_only: false,
            action: "skip".to_string(),
            shadow_sell: false,
            blocked_by_zero_inventory: false,
            reason_codes: vec![],
        };

        // Live/dry-run forbids None on scoped event, replay permits None.
        let env_none = base_env(None, decision.clone());
        assert!(matches!(
            env_none.validate(false),
            Err(ExecRecordError::SubAccountScopeMismatch { .. })
        ));
        assert!(env_none.validate(true).is_ok());

        let env_sa = base_env(Some(SA_1), decision);
        assert!(env_sa.validate(false).is_ok());

        // EngineEnd forbids Some(sub_account_id).
        let end_bad = base_env(
            Some(SA_1),
            ExecutionRecord::EngineEnd {
                ended_epoch_ms: 1,
                shutdown_reason: EngineShutdownReason::CompletedDuration,
                total_records: 1,
                dropped_records: 0,
                fatal_feeds_count: 0,
                kill_switch_triggered: false,
                writer_io_error: false,
                residual_open_orders_count: 0,
                role_counts: BTreeMap::new(),
                shield_tier1_count: 0,
                shield_tier2_cancels: 0,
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
        );
        assert!(matches!(
            end_bad.validate(false),
            Err(ExecRecordError::SubAccountScopeMismatch { .. })
        ));

        // RiskEvent(KillSwitch) requires None in live/dry-run; other RiskEvents require Some.
        let ks_bad = base_env(
            Some(SA_1),
            ExecutionRecord::RiskEvent {
                kind: RiskEventKind::KillSwitch,
                symbol: None,
                sticky: true,
                severity: RiskSeverity::Critical,
                detail_redacted: "ks".to_string(),
                observed_value: None,
                threshold_value: None,
            },
        );
        assert!(matches!(
            ks_bad.validate(false),
            Err(ExecRecordError::SubAccountScopeMismatch { .. })
        ));
        let ks_ok = base_env(None, ks_bad.record);
        assert!(ks_ok.validate(false).is_ok());

        let drift_bad = base_env(
            None,
            ExecutionRecord::RiskEvent {
                kind: RiskEventKind::InventoryDrift,
                symbol: Some(p1.clone()),
                sticky: true,
                severity: RiskSeverity::Critical,
                detail_redacted: "drift".to_string(),
                observed_value: None,
                threshold_value: None,
            },
        );
        assert!(matches!(
            drift_bad.validate(false),
            Err(ExecRecordError::SubAccountScopeMismatch { .. })
        ));
        assert!(drift_bad.validate(true).is_ok());

        // LatchScope mismatch and GlobalKillSwitch with Some(sub_account_id).
        let mismatch = base_env(
            Some(SA_2),
            ExecutionRecord::StickyLatchSet {
                scope: LatchScope::Pair {
                    sub_account_id: SA_1.to_string(),
                    symbol: p1,
                },
                reason: "r".to_string(),
                ts_ms: 1,
            },
        );
        assert!(matches!(
            mismatch.validate(false),
            Err(ExecRecordError::SubAccountScopeMismatch { .. })
        ));

        let gks_bad = base_env(
            Some(SA_1),
            ExecutionRecord::StickyLatchCleared {
                scope: LatchScope::GlobalKillSwitch,
                ack_flag: "--ack-kill-switch".to_string(),
                ts_ms: 1,
            },
        );
        assert!(matches!(
            gks_bad.validate(false),
            Err(ExecRecordError::SubAccountScopeMismatch { .. })
        ));

        // RoleAssignmentSnapshot requires envelope sub_account_id = None, version >= 1,
        // and Some(sub_account_id) inside pairs[] in live/dry-run.
        let snap_pair_none = base_env(
            None,
            ExecutionRecord::RoleAssignmentSnapshot {
                version: 1,
                computed_at_ms: 1,
                computed_at_mono_us: 1,
                source: RoleSnapshotSource::ColdBootstrap,
                weights: BTreeMap::new(),
                pairs: vec![PairRoleSnapshot {
                    sub_account_id: None,
                    feed_label: None,
                    symbol: pair("AAA-BBB"),
                    state: PairRoleState::SensorOnly,
                    prev_state: None,
                    operator_ack_required: false,
                    source_kind: MarkoutSourceKind::PublicProxy,
                    n_samples: 0,
                    n_blocks: 0,
                    n_own_fills: 0,
                    mean_bps: None,
                    lcb_bps: None,
                    cvar_05_bps: None,
                    weights_stale: true,
                    has_active_lead: false,
                    clock_alignment: ClockAlignment::Uncalibrated,
                    veto_cooldown_until_ms: None,
                    reason_codes: vec![],
                }],
            },
        );
        assert!(matches!(
            snap_pair_none.validate(false),
            Err(ExecRecordError::SubAccountScopeMismatch { .. })
        ));
        assert!(snap_pair_none.validate(true).is_ok());

        let mut snap_v0 = snap_pair_none;
        if let ExecutionRecord::RoleAssignmentSnapshot {
            ref mut version, ..
        } = snap_v0.record
        {
            *version = 0;
        }
        assert_eq!(
            snap_v0.validate(true),
            Err(ExecRecordError::InvalidSnapshotVersion(0))
        );
    }

    #[test]
    fn rejects_non_finite_floats_bad_envelope_and_unknown_fields() {
        let p1 = pair("AAA-BBB");
        let make_decision = |alpha: f64| {
            base_env(
                Some(SA_1),
                ExecutionRecord::StrategyDecision {
                    symbol: p1.clone(),
                    role_state: PairRoleState::Quoting,
                    t_book_recv_mono_us: 1,
                    mid: FixedDecimal::parse("10").unwrap(),
                    spread_ticks: 1,
                    spread_bps: 2.0,
                    alpha_bps: alpha,
                    sigma_bps: 0.5,
                    vr_factor: 1.0,
                    tau_eff_s: 10.0,
                    r_bps: 0.0,
                    hs_bps: 2.0,
                    bid_shield_tier: 0,
                    ask_shield_tier: 0,
                    reduce_only: false,
                    action: "skip".to_string(),
                    shadow_sell: false,
                    blocked_by_zero_inventory: false,
                    reason_codes: vec![],
                },
            )
        };

        for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let env = make_decision(bad);
            assert_eq!(
                env.to_ndjson_line(false),
                Err(ExecRecordError::NonFiniteFloat("alpha_bps"))
            );
        }

        // Non-finite float inside EngineStart.config must also be rejected.
        let cfg = EngineConfig {
            k_alpha: f64::NAN,
            ..Default::default()
        };
        let start_nan = base_env(
            None,
            ExecutionRecord::EngineStart {
                mode: EngineMode::Replay,
                started_epoch_ms: 1,
                wal_sync_mode: WalSyncMode::Flush,
                wal_sync_interval_ms: 250,
                requote_mode: RequoteMode::CancelThenPlace,
                startup_orphan_policy: StartupOrphanPolicy::Quarantine,
                post_only_instruction: None,
                price_step_overrides: BTreeMap::new(),
                max_disk_bytes: 1024,
                min_free_mib: 256,
                feeds: vec![],
                config: Box::new(cfg),
            },
        );
        assert_eq!(
            start_nan.to_ndjson_line(true),
            Err(ExecRecordError::NonFiniteFloat("k_alpha"))
        );

        // Non-finite floats in RoleAssignmentSnapshot and OwnMarkoutEvent must be rejected.
        let mut weights_inf = BTreeMap::new();
        let mut row = BTreeMap::new();
        row.insert(p1.clone(), f64::INFINITY);
        weights_inf.insert(p1.clone(), row);
        let snap_inf = base_env(
            None,
            ExecutionRecord::RoleAssignmentSnapshot {
                version: 1,
                computed_at_ms: 1,
                computed_at_mono_us: 1,
                source: RoleSnapshotSource::LiveUpdate,
                weights: weights_inf,
                pairs: vec![],
            },
        );
        assert_eq!(
            snap_inf.to_ndjson_line(false),
            Err(ExecRecordError::NonFiniteFloat("weights"))
        );

        let markout_nan = base_env(
            Some(SA_1),
            ExecutionRecord::OwnMarkoutEvent {
                symbol: p1.clone(),
                client_order_id: None,
                trade_id: None,
                side: ExecOrderSide::Buy,
                horizon_s: 5,
                fill_price: FixedDecimal::parse("10").unwrap(),
                ref_mid: None,
                markout_bps: Some(f64::NEG_INFINITY),
                notional_quote: FixedDecimal::parse("1").unwrap(),
                clock_alignment: ClockAlignment::Calibrated,
                excluded_reason: None,
                exclusion_rate: 0.0,
            },
        );
        assert_eq!(
            markout_nan.to_ndjson_line(false),
            Err(ExecRecordError::NonFiniteFloat("markout_bps"))
        );

        // Schema version, seq_id, session_id, sub_account_id checks.
        let mut bad_ver = make_decision(0.0);
        bad_ver.exec_schema_version = 2;
        assert_eq!(
            bad_ver.validate(false),
            Err(ExecRecordError::InvalidSchemaVersion(2))
        );

        let mut bad_seq = make_decision(0.0);
        bad_seq.seq_id = 0;
        assert_eq!(
            bad_seq.validate(false),
            Err(ExecRecordError::InvalidSeqId(0))
        );

        let mut bad_sid = make_decision(0.0);
        bad_sid.session_id = "bad".to_string();
        assert_eq!(
            bad_sid.validate(false),
            Err(ExecRecordError::InvalidSessionId)
        );

        let mut bad_sa = make_decision(0.0);
        bad_sa.sub_account_id = Some("sa_BAD".to_string());
        assert_eq!(
            bad_sa.validate(false),
            Err(ExecRecordError::InvalidSubAccountId)
        );

        // Unknown field rejected by serde(deny_unknown_fields).
        let valid_json = make_decision(0.0).to_ndjson_line(false).unwrap();
        let injected = valid_json.replacen('{', r#"{"unexpected":1,"#, 1);
        assert!(serde_json::from_str::<ExecutionRecordEnvelope>(&injected).is_err());

        // Unknown field inside tagged record variant rejected.
        let injected_inner = valid_json.replacen(
            r#""record_type":"strategy_decision""#,
            r#""record_type":"strategy_decision","extra_inner":42"#,
            1,
        );
        assert!(serde_json::from_str::<ExecutionRecordEnvelope>(&injected_inner).is_err());
    }
}
