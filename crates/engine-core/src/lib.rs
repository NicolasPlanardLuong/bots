#![forbid(unsafe_code)]

//! Noyau pur synchrone de la Phase 2 : arithmétique signée exacte, configuration validée,
//! enveloppe/variantes NDJSON `exec_schema_version = 1` et tampons circulaires bornés.
//!
//! Zéro `revx-client`, zéro `tokio`, zéro `reqwest`, zéro `support`, zéro I/O réseau.

pub mod config;
pub mod exec_record;
pub mod ring;
pub mod signed_decimal;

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
pub use ring::{
    FixedRing, FixedRingIter, LEAD_FLAG_HAS_VENUE_TS, LEAD_FLAG_NTP_JUMP_BEFORE, LEAD_FLAG_STALE,
    LEAD_FLAG_VALID, LEAD_FLAG_VENUE_FROZEN, LeadSample, MARKOUT_FLAG_CALIBRATED,
    MARKOUT_FLAG_EXCLUDED_NTP, MARKOUT_FLAG_EXCLUDED_STALE, MARKOUT_FLAG_HAS_MARKOUT,
    MARKOUT_FLAG_OWN_FILL, MarkoutSample, RingError,
};
pub use signed_decimal::{SignedDecimal, SignedRoundingMode};
