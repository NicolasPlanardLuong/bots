//! Contrat NDJSON versionné (`schema_version: 1`) entre `observer` et `diagnostics` (`REQ-DOM-011`, `REQ-DOM-012`, `REQ-DOM-013`).

use crate::{PairRules, TradingPair};

/// Version canonique du schéma NDJSON produit par `observer` et consommé par `diagnostics`.
pub const SCHEMA_VERSION: u16 = 1;

/// Alias documentaire correspondant au champ `record` de `RecordEnvelope`.
pub type RecordPayload = ObservationRecord;

/// Enveloppe NDJSON portée par chaque ligne de capture (`REQ-DOM-011`).
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct RecordEnvelope {
    pub schema_version: u16,
    pub session_id: String,
    pub seq_id: u64,
    pub mono_us: u64,
    pub epoch_ms: u64,
    pub record: ObservationRecord,
}

impl RecordEnvelope {
    /// Vérifie les invariants structurels de base de l'enveloppe (`schema_version == 1`, `session_id` non vide, `seq_id >= 1`).
    #[inline]
    pub fn is_valid(&self) -> bool {
        self.schema_version == SCHEMA_VERSION && !self.session_id.is_empty() && self.seq_id >= 1
    }
}

/// Variantes canoniques d'événements d'observation (`REQ-DOM-012`).
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(
    feature = "serde",
    serde(tag = "record_type", rename_all = "snake_case")
)]
pub enum ObservationRecord {
    SessionStart {
        started_epoch_ms: u64,
        book_interval_ms: u64,
        trades_interval_ms: u64,
        health_interval_secs: u64,
        depth: u32,
        duration_secs: Option<u64>,
        fail_fast: bool,
        max_disk_bytes: u64,
        min_free_mib: u64,
        feeds: Vec<FeedMetadata>,
    },
    PairRulesSnapshot {
        feed_label: String,
        symbol: TradingPair,
        venue_ts_ms: Option<u64>,
        rules: PairRules,
        raw_payload_json: String,
    },
    AccountHealthProbe {
        feed_label: String,
        t_send_mono_us: u64,
        t_recv_mono_us: u64,
        t_send_epoch_ms: u64,
        t_recv_epoch_ms: u64,
        balances: HealthBalancesResult,
        active_orders: HealthOrdersResult,
    },
    OrderBookSample {
        feed_label: String,
        symbol: TradingPair,
        tick_seq_id: u64,
        t_tick_mono_us: u64,
        t_send_mono_us: u64,
        t_recv_mono_us: u64,
        t_send_epoch_ms: u64,
        t_recv_epoch_ms: u64,
        venue_ts_ms: Option<u64>,
        depth_limit: u32,
        bids: Vec<BookLevelRecord>,
        asks: Vec<BookLevelRecord>,
    },
    TradeSample {
        feed_label: String,
        symbol: TradingPair,
        t_send_mono_us: u64,
        t_recv_mono_us: u64,
        t_send_epoch_ms: u64,
        t_recv_epoch_ms: u64,
        venue_ts_ms: Option<u64>,
        timestamp: u64,
        trade_id: Option<String>,
        price: String,
        quantity: String,
        side: Option<TradeSide>,
        published_at: Option<u64>,
    },
    TransportErrorEvent {
        feed_label: String,
        symbol: Option<TradingPair>,
        endpoint: String,
        t_send_mono_us: u64,
        t_err_mono_us: u64,
        t_err_epoch_ms: u64,
        rtt_us: u64,
        error_kind: String,
        http_status: Option<u16>,
        retry_after_ms: Option<u64>,
        message_redacted: String,
    },
    SessionEnd {
        ended_epoch_ms: u64,
        shutdown_reason: ShutdownReason,
        total_records: u64,
        dropped_records: u64,
        fatal_feeds_count: u32,
        skipped_ticks: u64,
        error_counts: ErrorCountSummary,
    },
}

/// Métadonnées publiques d'un flux (sans chemin `.env` ni secret).
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct FeedMetadata {
    pub label: String,
    pub symbol: TradingPair,
}

/// Résultat scindé de la sonde `balances` (aucun montant ni devise exposés).
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct HealthBalancesResult {
    pub ok: bool,
    pub rtt_us: u64,
    pub entries_count: Option<u64>,
    pub error_kind: Option<String>,
}

/// Résultat scindé de la sonde `active_orders` (aucun `venue_order_id` exposé).
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct HealthOrdersResult {
    pub ok: bool,
    pub rtt_us: u64,
    pub order_count: Option<u64>,
    pub error_kind: Option<String>,
}

/// Niveau agrégé de carnet d'ordres reflétant `revx_client::PriceLevel`.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct BookLevelRecord {
    pub price: String,
    pub quantity: String,
    pub order_count: Option<String>,
    pub published_at: Option<u64>,
}

/// Côté d'un trade reflétant `revx_client::Side`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(rename_all = "lowercase"))]
pub enum TradeSide {
    Buy,
    Sell,
    Unknown,
}

/// Raison normalisée d'arrêt de session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(rename_all = "snake_case"))]
pub enum ShutdownReason {
    CompletedDuration,
    SignalInterrupt,
    AllFeedsFatal,
    FailFastFatal,
    DiskLimitReached,
    WriterIoError,
}

/// Décompte cumulé des classes d'erreur transport sur une session.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ErrorCountSummary {
    pub fatal: u64,
    pub rate_limited: u64,
    pub transient: u64,
    pub ambiguous_execution: u64,
    pub order_rejected: u64,
    pub invalid_request: u64,
    pub pagination_truncated: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn envelope_validation_checks() {
        let valid = RecordEnvelope {
            schema_version: SCHEMA_VERSION,
            session_id: "20261217T180000Z".to_string(),
            seq_id: 1,
            mono_us: 100,
            epoch_ms: 1_700_000_000_000,
            record: ObservationRecord::SessionEnd {
                ended_epoch_ms: 1_700_000_010_000,
                shutdown_reason: ShutdownReason::CompletedDuration,
                total_records: 1,
                dropped_records: 0,
                fatal_feeds_count: 0,
                skipped_ticks: 0,
                error_counts: ErrorCountSummary::default(),
            },
        };
        assert!(valid.is_valid());

        let mut bad_ver = valid.clone();
        bad_ver.schema_version = 2;
        assert!(!bad_ver.is_valid());

        let mut empty_sid = valid.clone();
        empty_sid.session_id.clear();
        assert!(!empty_sid.is_valid());

        let mut zero_seq = valid;
        zero_seq.seq_id = 0;
        assert!(!zero_seq.is_valid());
    }

    #[cfg(feature = "serde")]
    #[test]
    fn json_round_trip_all_seven_observation_records() {
        use crate::{FixedDecimal, PairStatus};
        let pair = TradingPair::parse("BTC-EUR").unwrap();
        let rules = PairRules::new(
            pair.clone(),
            FixedDecimal::parse("0.0001").unwrap(),
            FixedDecimal::parse("0.01").unwrap(),
            FixedDecimal::parse("0.1").unwrap(),
            FixedDecimal::parse("0.001").unwrap(),
            FixedDecimal::parse("10.00").unwrap(),
            PairStatus::Active,
        )
        .unwrap()
        .with_price_step_fallback(true);

        let variants: Vec<ObservationRecord> = vec![
            ObservationRecord::SessionStart {
                started_epoch_ms: 1_700_000_000_000,
                book_interval_ms: 200,
                trades_interval_ms: 1000,
                health_interval_secs: 60,
                depth: 20,
                duration_secs: Some(300),
                fail_fast: true,
                max_disk_bytes: 12_884_901_888,
                min_free_mib: 256,
                feeds: vec![FeedMetadata {
                    label: "bot1".to_string(),
                    symbol: pair.clone(),
                }],
            },
            ObservationRecord::PairRulesSnapshot {
                feed_label: "bot1".to_string(),
                symbol: pair.clone(),
                venue_ts_ms: Some(1_700_000_000_123),
                rules,
                raw_payload_json: "{\"BTC/EUR\":{}}".to_string(),
            },
            ObservationRecord::AccountHealthProbe {
                feed_label: "bot1".to_string(),
                t_send_mono_us: 1000,
                t_recv_mono_us: 2500,
                t_send_epoch_ms: 1_700_000_001_000,
                t_recv_epoch_ms: 1_700_000_001_002,
                balances: HealthBalancesResult {
                    ok: true,
                    rtt_us: 1500,
                    entries_count: Some(2),
                    error_kind: None,
                },
                active_orders: HealthOrdersResult {
                    ok: false,
                    rtt_us: 2000,
                    order_count: None,
                    error_kind: Some("Transient".to_string()),
                },
            },
            ObservationRecord::OrderBookSample {
                feed_label: "bot1".to_string(),
                symbol: pair.clone(),
                tick_seq_id: 42,
                t_tick_mono_us: 5000,
                t_send_mono_us: 5010,
                t_recv_mono_us: 6500,
                t_send_epoch_ms: 1_700_000_002_000,
                t_recv_epoch_ms: 1_700_000_002_001,
                venue_ts_ms: Some(1_700_000_001_990),
                depth_limit: 20,
                bids: vec![BookLevelRecord {
                    price: "95000.1".to_string(),
                    quantity: "0.25".to_string(),
                    order_count: Some("3".to_string()),
                    published_at: Some(1_700_000_001_989),
                }],
                asks: vec![BookLevelRecord {
                    price: "95000.2".to_string(),
                    quantity: "0.5".to_string(),
                    order_count: None,
                    published_at: None,
                }],
            },
            ObservationRecord::TradeSample {
                feed_label: "bot1".to_string(),
                symbol: pair.clone(),
                t_send_mono_us: 7000,
                t_recv_mono_us: 8000,
                t_send_epoch_ms: 1_700_000_003_000,
                t_recv_epoch_ms: 1_700_000_003_001,
                venue_ts_ms: None,
                timestamp: 1_700_000_002_950,
                trade_id: Some("tr-123".to_string()),
                price: "95000.15".to_string(),
                quantity: "0.01".to_string(),
                side: Some(TradeSide::Buy),
                published_at: Some(1_700_000_002_951),
            },
            ObservationRecord::TransportErrorEvent {
                feed_label: "bot1".to_string(),
                symbol: Some(pair),
                endpoint: "order_book".to_string(),
                t_send_mono_us: 9000,
                t_err_mono_us: 9500,
                t_err_epoch_ms: 1_700_000_004_000,
                rtt_us: 500,
                error_kind: "RateLimited".to_string(),
                http_status: Some(429),
                retry_after_ms: Some(250),
                message_redacted: "rate_limited".to_string(),
            },
            ObservationRecord::SessionEnd {
                ended_epoch_ms: 1_700_000_300_000,
                shutdown_reason: ShutdownReason::SignalInterrupt,
                total_records: 7,
                dropped_records: 1,
                fatal_feeds_count: 0,
                skipped_ticks: 3,
                error_counts: ErrorCountSummary {
                    fatal: 0,
                    rate_limited: 1,
                    transient: 1,
                    ambiguous_execution: 0,
                    order_rejected: 0,
                    invalid_request: 0,
                    pagination_truncated: 0,
                },
            },
        ];

        for (idx, rec) in variants.into_iter().enumerate() {
            let env = RecordEnvelope {
                schema_version: SCHEMA_VERSION,
                session_id: "sess-1".to_string(),
                seq_id: (idx as u64) + 1,
                mono_us: 1000 * ((idx as u64) + 1),
                epoch_ms: 1_700_000_000_000 + (idx as u64),
                record: rec,
            };
            assert!(env.is_valid());
            let json = serde_json::to_string(&env).unwrap();
            assert!(!json.contains('\n'));
            assert!(json.contains("\"schema_version\":1"));
            assert!(json.contains("\"record_type\":"));
            let decoded: RecordEnvelope = serde_json::from_str(&json).unwrap();
            assert_eq!(decoded, env);
        }
    }
}
