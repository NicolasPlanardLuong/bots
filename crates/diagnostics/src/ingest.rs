//! Lecture streaming NDJSON (`BufReader`), contrôle d'intégrité, sauts NTP et projection scalaire compacte (`REQ-DIA-002`, `REQ-DIA-003`, `REQ-DIA-011`).

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};

use domain::{
    BookLevelRecord, ErrorCountSummary, FixedDecimal, ObservationRecord, PairRules, RecordEnvelope,
    ShutdownReason, TradeSide, TradingPair,
};

/// Seuil de détection d'un saut d'horloge NTP en millisecondes (`REQ-DIA-002`).
pub const NTP_JUMP_THRESHOLD_MS: i128 = 50;

/// Seuil plancher de RTT (250 ms en microsecondes) pour candidats de pics corrélés (`REQ-DIA-003`).
pub const SPIKE_CANDIDATE_FLOOR_US: u32 = 250_000;

pub const FLAG_VALID: u8 = 1 << 0;
pub const FLAG_CROSSED_OR_LOCKED: u8 = 1 << 1;
pub const FLAG_ZERO_PRICE: u8 = 1 << 2;
pub const FLAG_ONE_SIDED_OR_EMPTY: u8 = 1 << 3;
pub const FLAG_ZERO_VOLUME: u8 = 1 << 4;
pub const FLAG_HAS_VENUE_TS: u8 = 1 << 5;
pub const FLAG_NTP_JUMP_BEFORE: u8 = 1 << 6;

/// Représentation scalaire compacte d'un `OrderBookSample` (`<= 112` octets, zéro `String`, zéro vecteur de niveaux).
#[derive(Debug, Clone, Copy)]
pub struct CompactBookRow {
    pub t_tick_mono_us: u64,
    pub t_recv_mono_us: u64,
    pub t_send_epoch_ms: u64,
    pub t_recv_epoch_ms: u64,
    pub venue_ts_ms: u64,
    pub best_bid: f64,
    pub best_ask: f64,
    pub depth_bid_eur: [f32; 4],
    pub depth_ask_eur: [f32; 4],
    pub obi_1: f32,
    pub obi_5: f32,
    pub order_count_bid_1: f32,
    pub order_count_ask_1: f32,
    pub rtt_us: u32,
    pub flags: u8,
}

impl CompactBookRow {
    #[inline]
    pub const fn is_valid(&self) -> bool {
        (self.flags & FLAG_VALID) != 0
    }

    #[inline]
    pub const fn is_crossed_or_locked(&self) -> bool {
        (self.flags & FLAG_CROSSED_OR_LOCKED) != 0
    }

    #[inline]
    pub const fn is_zero_price(&self) -> bool {
        (self.flags & FLAG_ZERO_PRICE) != 0
    }

    #[inline]
    pub const fn is_one_sided_or_empty(&self) -> bool {
        (self.flags & FLAG_ONE_SIDED_OR_EMPTY) != 0
    }

    #[inline]
    pub const fn is_zero_volume(&self) -> bool {
        (self.flags & FLAG_ZERO_VOLUME) != 0
    }

    #[inline]
    pub const fn has_venue_ts(&self) -> bool {
        (self.flags & FLAG_HAS_VENUE_TS) != 0
    }

    #[inline]
    pub const fn has_ntp_jump_before(&self) -> bool {
        (self.flags & FLAG_NTP_JUMP_BEFORE) != 0
    }

    #[inline]
    pub fn mid_price(&self) -> Option<f64> {
        if !self.is_valid() {
            return None;
        }
        let mid = 0.5 * (self.best_bid + self.best_ask);
        (mid.is_finite() && mid > 0.0).then_some(mid)
    }

    #[inline]
    pub fn spread_bps(&self) -> Option<f64> {
        let mid = self.mid_price()?;
        let spread = self.best_ask - self.best_bid;
        let bps = (spread / mid) * 10_000.0;
        bps.is_finite().then_some(bps)
    }
}

/// Représentation scalaire compacte d'un `TradeSample` (`<= 32` octets).
#[derive(Debug, Clone, Copy)]
pub struct CompactTradeRow {
    pub timestamp: u64,
    pub price: f64,
    pub quantity: f64,
    pub side_code: u8,
}

impl CompactTradeRow {
    pub const SIDE_UNKNOWN: u8 = 0;
    pub const SIDE_BUY: u8 = 1;
    pub const SIDE_SELL: u8 = 2;

    #[inline]
    pub const fn sign_f64(&self) -> Option<f64> {
        match self.side_code {
            Self::SIDE_BUY => Some(1.0),
            Self::SIDE_SELL => Some(-1.0),
            _ => None,
        }
    }
}

/// Candidat de pic de latence RTT (`rtt_us > 250_000`) pour détection corrélée `>= 3` flux.
#[derive(Debug, Clone, Copy)]
pub struct SpikeCandidate {
    pub tick_seq_id: u64,
    pub t_send_mono_us: u64,
    pub rtt_us: u32,
    pub feed_idx: u8,
}

/// Intervalle d'un saut NTP détecté entre deux échantillons consécutifs d'un flux.
#[derive(Debug, Clone, Copy)]
pub struct NtpJumpSpan {
    pub prev_mono_us: u64,
    pub cur_mono_us: u64,
    pub prev_epoch_ms: u64,
    pub cur_epoch_ms: u64,
    pub delta_ms: i64,
}

/// Métadonnées de session extraites de `SessionStart` / `SessionEnd`.
#[derive(Debug, Clone)]
pub struct SessionSummaryMeta {
    pub session_id: Option<String>,
    pub started_epoch_ms: Option<u64>,
    pub ended_epoch_ms: Option<u64>,
    pub book_interval_ms: u64,
    pub trades_interval_ms: u64,
    pub health_interval_secs: u64,
    pub depth: u32,
    pub duration_secs: Option<u64>,
    pub shutdown_reason: Option<ShutdownReason>,
    pub total_records_reported: Option<u64>,
    pub dropped_records_reported: u64,
    pub fatal_feeds_count: u32,
    pub skipped_ticks_reported: u64,
    pub error_counts_reported: ErrorCountSummary,
    pub session_feed_order: Vec<(String, TradingPair)>,
}

impl Default for SessionSummaryMeta {
    fn default() -> Self {
        Self {
            session_id: None,
            started_epoch_ms: None,
            ended_epoch_ms: None,
            book_interval_ms: 200,
            trades_interval_ms: 1000,
            health_interval_secs: 60,
            depth: 20,
            duration_secs: None,
            shutdown_reason: None,
            total_records_reported: None,
            dropped_records_reported: 0,
            fatal_feeds_count: 0,
            skipped_ticks_reported: 0,
            error_counts_reported: ErrorCountSummary::default(),
            session_feed_order: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct BboExactSnapshot {
    bid_price: FixedDecimal,
    bid_qty: FixedDecimal,
    ask_price: FixedDecimal,
    ask_qty: FixedDecimal,
}

/// Accumulateurs compacts par flux (`--feed`).
#[derive(Debug, Clone)]
pub struct FeedIngestData {
    pub feed_label: String,
    pub symbol: Option<TradingPair>,
    pub books: Vec<CompactBookRow>,
    pub trades: Vec<CompactTradeRow>,
    pub invalid_trade_samples: u64,
    pub inter_tick_jitter_us: Vec<u32>,
    pub trigger_latency_us: Vec<u32>,
    pub trades_rtt_us: Vec<u32>,
    pub balances_rtt_us: Vec<u32>,
    pub active_orders_rtt_us: Vec<u32>,
    pub health_probes_total: u64,
    pub balances_ok: u64,
    pub balances_err: u64,
    pub active_orders_ok: u64,
    pub active_orders_err: u64,
    pub observed_skipped_ticks: u64,
    pub ntp_jumps: Vec<NtpJumpSpan>,
    pub bbo_changes_count: u64,
    pub bbo_comparisons_count: u64,
    pub first_book_mono_us: Option<u64>,
    pub last_book_mono_us: Option<u64>,
    prev_tick_info: Option<(u64, u64)>,
    prev_offset_ms: Option<(i128, u64, u64)>,
    prev_trade_req: Option<(u64, u64)>,
    prev_bbo: Option<BboExactSnapshot>,
}

impl FeedIngestData {
    fn new(feed_label: String, symbol: Option<TradingPair>) -> Self {
        Self {
            feed_label,
            symbol,
            books: Vec::new(),
            trades: Vec::new(),
            invalid_trade_samples: 0,
            inter_tick_jitter_us: Vec::new(),
            trigger_latency_us: Vec::new(),
            trades_rtt_us: Vec::new(),
            balances_rtt_us: Vec::new(),
            active_orders_rtt_us: Vec::new(),
            health_probes_total: 0,
            balances_ok: 0,
            balances_err: 0,
            active_orders_ok: 0,
            active_orders_err: 0,
            observed_skipped_ticks: 0,
            ntp_jumps: Vec::new(),
            bbo_changes_count: 0,
            bbo_comparisons_count: 0,
            first_book_mono_us: None,
            last_book_mono_us: None,
            prev_tick_info: None,
            prev_offset_ms: None,
            prev_trade_req: None,
            prev_bbo: None,
        }
    }
}

/// Résultat complet de l'ingestion streaming d'une session NDJSON (`REQ-DIA-002`).
#[derive(Debug, Clone)]
pub struct IngestedSession {
    pub files_read: Vec<String>,
    pub total_lines_read: u64,
    pub valid_envelopes: u64,
    pub malformed_lines: u64,
    pub truncated_eof_lines: u64,
    pub seq_id_anomalies: u64,
    pub session_id_mismatches: u64,
    pub meta: SessionSummaryMeta,
    pub feeds: BTreeMap<String, FeedIngestData>,
    pub feed_labels_by_idx: Vec<String>,
    pub pair_rules: BTreeMap<String, PairRules>,
    pub error_counts: BTreeMap<(String, String, String, Option<u16>), u64>,
    pub spike_candidates: Vec<SpikeCandidate>,
    pub distinct_tick_seqs: BTreeSet<u64>,
    pub rate_limit_events: Vec<(u64, usize)>,
    pub retry_after_ms_samples: Vec<f64>,
}

/// Erreurs bloquantes d'ingestion.
#[derive(Debug)]
pub enum IngestError {
    Io {
        path: PathBuf,
        source: std::io::Error,
    },
    NoNdjsonFiles(PathBuf),
}

impl fmt::Display for IngestError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io { path, source } => {
                write!(f, "I/O error reading {}: {source}", path.display())
            }
            Self::NoNdjsonFiles(dir) => {
                write!(f, "no YYYYMMDD-HH.ndjson files found in {}", dir.display())
            }
        }
    }
}

impl std::error::Error for IngestError {}

/// Vérifie le format strict `YYYYMMDD-HH.ndjson`.
pub fn is_hourly_ndjson_filename(name: &str) -> bool {
    let Some(stem) = name.strip_suffix(".ndjson") else {
        return false;
    };
    let Some((date_part, hour_part)) = stem.split_once('-') else {
        return false;
    };
    if date_part.len() != 8 || hour_part.len() != 2 {
        return false;
    }
    if !date_part.bytes().all(|b| b.is_ascii_digit())
        || !hour_part.bytes().all(|b| b.is_ascii_digit())
    {
        return false;
    }
    matches!(hour_part.parse::<u8>(), Ok(h) if h <= 23)
}

/// Ingère en streaming (`BufReader`) tous les fichiers `YYYYMMDD-HH.ndjson` d'un répertoire de session.
pub fn ingest_session_dir(session_dir: &Path) -> Result<IngestedSession, IngestError> {
    let mut entries = Vec::new();
    let dir_iter = std::fs::read_dir(session_dir).map_err(|source| IngestError::Io {
        path: session_dir.to_path_buf(),
        source,
    })?;
    for entry_res in dir_iter {
        let entry = entry_res.map_err(|source| IngestError::Io {
            path: session_dir.to_path_buf(),
            source,
        })?;
        let path = entry.path();
        if !path.is_file() {
            continue;
        }
        if let Some(name) = path.file_name().and_then(|s| s.to_str())
            && is_hourly_ndjson_filename(name)
        {
            entries.push((name.to_string(), path));
        }
    }
    entries.sort_by(|a, b| a.0.cmp(&b.0));

    if entries.is_empty() {
        return Err(IngestError::NoNdjsonFiles(session_dir.to_path_buf()));
    }

    let mut session = IngestedSession {
        files_read: entries.iter().map(|(name, _)| name.clone()).collect(),
        total_lines_read: 0,
        valid_envelopes: 0,
        malformed_lines: 0,
        truncated_eof_lines: 0,
        seq_id_anomalies: 0,
        session_id_mismatches: 0,
        meta: SessionSummaryMeta::default(),
        feeds: BTreeMap::new(),
        feed_labels_by_idx: Vec::new(),
        pair_rules: BTreeMap::new(),
        error_counts: BTreeMap::new(),
        spike_candidates: Vec::new(),
        distinct_tick_seqs: BTreeSet::new(),
        rate_limit_events: Vec::new(),
        retry_after_ms_samples: Vec::new(),
    };

    let mut feed_indices: BTreeMap<String, usize> = BTreeMap::new();
    let mut last_seq_id: u64 = 0;
    let mut byte_buf: Vec<u8> = Vec::with_capacity(4096);

    for (_name, path) in entries {
        let file = File::open(&path).map_err(|source| IngestError::Io {
            path: path.clone(),
            source,
        })?;
        let mut reader = BufReader::new(file);

        loop {
            byte_buf.clear();
            let n = reader
                .read_until(b'\n', &mut byte_buf)
                .map_err(|source| IngestError::Io {
                    path: path.clone(),
                    source,
                })?;
            if n == 0 {
                break;
            }
            let ended_with_newline = byte_buf.ends_with(b"\n");
            while byte_buf.last().is_some_and(|&b| b == b'\n' || b == b'\r') {
                byte_buf.pop();
            }
            if byte_buf.is_empty() {
                continue;
            }
            session.total_lines_read += 1;

            let is_eof_next = reader.fill_buf().map(|b| b.is_empty()).unwrap_or(true);

            let line_str = match std::str::from_utf8(&byte_buf) {
                Ok(s) => s,
                Err(_) => {
                    session.malformed_lines += 1;
                    if !ended_with_newline && is_eof_next {
                        session.truncated_eof_lines += 1;
                    }
                    continue;
                }
            };

            let envelope: RecordEnvelope = match serde_json::from_str(line_str) {
                Ok(env) => env,
                Err(_) => {
                    session.malformed_lines += 1;
                    if !ended_with_newline && is_eof_next {
                        session.truncated_eof_lines += 1;
                    }
                    continue;
                }
            };

            if !envelope.is_valid() {
                session.malformed_lines += 1;
                continue;
            }

            session.valid_envelopes += 1;
            match &session.meta.session_id {
                None => session.meta.session_id = Some(envelope.session_id.clone()),
                Some(existing) if existing != &envelope.session_id => {
                    session.session_id_mismatches += 1;
                }
                _ => {}
            }

            if last_seq_id > 0 && envelope.seq_id <= last_seq_id {
                session.seq_id_anomalies += 1;
            }
            last_seq_id = last_seq_id.max(envelope.seq_id);

            process_record(&mut session, &mut feed_indices, envelope.record);
        }
    }

    Ok(session)
}

fn ensure_feed<'a>(
    feeds: &'a mut BTreeMap<String, FeedIngestData>,
    feed_indices: &mut BTreeMap<String, usize>,
    feed_labels_by_idx: &mut Vec<String>,
    label: &str,
    symbol: Option<&TradingPair>,
) -> (usize, &'a mut FeedIngestData) {
    if !feed_indices.contains_key(label) {
        let next_idx = feed_indices.len();
        feed_indices.insert(label.to_string(), next_idx);
        feed_labels_by_idx.push(label.to_string());
    }
    let idx = feed_indices.get(label).copied().unwrap_or(0);
    let entry = feeds
        .entry(label.to_string())
        .or_insert_with(|| FeedIngestData::new(label.to_string(), symbol.cloned()));
    if entry.symbol.is_none()
        && let Some(sym) = symbol
    {
        entry.symbol = Some(sym.clone());
    }
    (idx, entry)
}

fn process_record(
    session: &mut IngestedSession,
    feed_indices: &mut BTreeMap<String, usize>,
    record: ObservationRecord,
) {
    match record {
        ObservationRecord::SessionStart {
            started_epoch_ms,
            book_interval_ms,
            trades_interval_ms,
            health_interval_secs,
            depth,
            duration_secs,
            feeds,
            ..
        } => {
            session.meta.started_epoch_ms = Some(started_epoch_ms);
            session.meta.book_interval_ms = book_interval_ms.max(1);
            session.meta.trades_interval_ms = trades_interval_ms.max(1);
            session.meta.health_interval_secs = health_interval_secs;
            session.meta.depth = depth;
            session.meta.duration_secs = duration_secs;
            session.meta.session_feed_order = feeds
                .iter()
                .map(|f| (f.label.clone(), f.symbol.clone()))
                .collect();
            for meta in feeds {
                ensure_feed(
                    &mut session.feeds,
                    feed_indices,
                    &mut session.feed_labels_by_idx,
                    &meta.label,
                    Some(&meta.symbol),
                );
            }
        }
        ObservationRecord::PairRulesSnapshot {
            feed_label,
            symbol,
            rules,
            ..
        } => {
            ensure_feed(
                &mut session.feeds,
                feed_indices,
                &mut session.feed_labels_by_idx,
                &feed_label,
                Some(&symbol),
            );
            session.pair_rules.insert(symbol.as_hyphenated(), rules);
        }
        ObservationRecord::AccountHealthProbe {
            feed_label,
            balances,
            active_orders,
            ..
        } => {
            let (_idx, feed) = ensure_feed(
                &mut session.feeds,
                feed_indices,
                &mut session.feed_labels_by_idx,
                &feed_label,
                None,
            );
            feed.health_probes_total += 1;
            if balances.ok {
                feed.balances_ok += 1;
                feed.balances_rtt_us
                    .push(u32::try_from(balances.rtt_us).unwrap_or(u32::MAX));
            } else {
                feed.balances_err += 1;
            }
            if active_orders.ok {
                feed.active_orders_ok += 1;
                feed.active_orders_rtt_us
                    .push(u32::try_from(active_orders.rtt_us).unwrap_or(u32::MAX));
            } else {
                feed.active_orders_err += 1;
            }
        }
        ObservationRecord::OrderBookSample {
            feed_label,
            symbol,
            tick_seq_id,
            t_tick_mono_us,
            t_send_mono_us,
            t_recv_mono_us,
            t_send_epoch_ms,
            t_recv_epoch_ms,
            venue_ts_ms,
            bids,
            asks,
            ..
        } => {
            if tick_seq_id > 0 {
                session.distinct_tick_seqs.insert(tick_seq_id);
            }
            let expected_interval_us = session.meta.book_interval_ms.saturating_mul(1000);
            let (feed_idx, feed) = ensure_feed(
                &mut session.feeds,
                feed_indices,
                &mut session.feed_labels_by_idx,
                &feed_label,
                Some(&symbol),
            );

            if feed.first_book_mono_us.is_none() {
                feed.first_book_mono_us = Some(t_recv_mono_us);
            }
            feed.last_book_mono_us = Some(t_recv_mono_us);

            let rtt_u64 = t_recv_mono_us.saturating_sub(t_send_mono_us);
            let rtt_us = u32::try_from(rtt_u64).unwrap_or(u32::MAX);
            if rtt_us > SPIKE_CANDIDATE_FLOOR_US
                && let Ok(feed_idx_u8) = u8::try_from(feed_idx)
            {
                session.spike_candidates.push(SpikeCandidate {
                    tick_seq_id,
                    t_send_mono_us,
                    rtt_us,
                    feed_idx: feed_idx_u8,
                });
            }

            let trigger_us =
                u32::try_from(t_send_mono_us.saturating_sub(t_tick_mono_us)).unwrap_or(u32::MAX);
            feed.trigger_latency_us.push(trigger_us);

            if let Some((prev_seq, prev_t_tick)) = feed.prev_tick_info {
                let dt_us = t_tick_mono_us.abs_diff(prev_t_tick);
                let jitter_us =
                    u32::try_from(dt_us.abs_diff(expected_interval_us)).unwrap_or(u32::MAX);
                feed.inter_tick_jitter_us.push(jitter_us);
                if prev_seq > 0 && tick_seq_id > prev_seq + 1 {
                    feed.observed_skipped_ticks += tick_seq_id - prev_seq - 1;
                }
            }
            feed.prev_tick_info = Some((tick_seq_id, t_tick_mono_us));

            let offset_ms = (t_recv_epoch_ms as i128) - ((t_recv_mono_us / 1000) as i128);
            let mut ntp_jump_before = false;
            if let Some((prev_off, prev_mono, prev_epoch)) = feed.prev_offset_ms {
                let delta = offset_ms - prev_off;
                if delta.abs() > NTP_JUMP_THRESHOLD_MS {
                    ntp_jump_before = true;
                    feed.ntp_jumps.push(NtpJumpSpan {
                        prev_mono_us: prev_mono,
                        cur_mono_us: t_recv_mono_us,
                        prev_epoch_ms: prev_epoch,
                        cur_epoch_ms: t_recv_epoch_ms,
                        delta_ms: i64::try_from(delta).unwrap_or(i64::MAX),
                    });
                }
            }
            feed.prev_offset_ms = Some((offset_ms, t_recv_mono_us, t_recv_epoch_ms));

            let (row, bbo_snap) = project_order_book_row(
                t_tick_mono_us,
                t_recv_mono_us,
                t_send_epoch_ms,
                t_recv_epoch_ms,
                venue_ts_ms,
                rtt_us,
                ntp_jump_before,
                &bids,
                &asks,
            );
            if let Some(snap) = bbo_snap {
                if let Some(prev) = &feed.prev_bbo {
                    feed.bbo_comparisons_count += 1;
                    if prev != &snap {
                        feed.bbo_changes_count += 1;
                    }
                }
                feed.prev_bbo = Some(snap);
            }
            feed.books.push(row);
        }
        ObservationRecord::TradeSample {
            feed_label,
            symbol,
            t_send_mono_us,
            t_recv_mono_us,
            timestamp,
            price,
            quantity,
            side,
            ..
        } => {
            let (_idx, feed) = ensure_feed(
                &mut session.feeds,
                feed_indices,
                &mut session.feed_labels_by_idx,
                &feed_label,
                Some(&symbol),
            );
            let req_key = (t_send_mono_us, t_recv_mono_us);
            if feed.prev_trade_req != Some(req_key) {
                let rtt = u32::try_from(t_recv_mono_us.saturating_sub(t_send_mono_us))
                    .unwrap_or(u32::MAX);
                feed.trades_rtt_us.push(rtt);
                feed.prev_trade_req = Some(req_key);
            }

            let parsed_price = FixedDecimal::parse(&price)
                .ok()
                .map(|d| d.to_f64_approx())
                .filter(|v| v.is_finite() && *v > 0.0);
            let parsed_qty = FixedDecimal::parse(&quantity)
                .ok()
                .map(|d| d.to_f64_approx())
                .filter(|v| v.is_finite() && *v > 0.0);

            match (parsed_price, parsed_qty) {
                (Some(p), Some(q)) => {
                    let side_code = match side {
                        Some(TradeSide::Buy) => CompactTradeRow::SIDE_BUY,
                        Some(TradeSide::Sell) => CompactTradeRow::SIDE_SELL,
                        Some(TradeSide::Unknown) | None => CompactTradeRow::SIDE_UNKNOWN,
                    };
                    feed.trades.push(CompactTradeRow {
                        timestamp,
                        price: p,
                        quantity: q,
                        side_code,
                    });
                }
                _ => {
                    feed.invalid_trade_samples += 1;
                }
            }
        }
        ObservationRecord::TransportErrorEvent {
            feed_label,
            symbol,
            endpoint,
            t_err_mono_us,
            error_kind,
            http_status,
            retry_after_ms,
            ..
        } => {
            let (feed_idx, _feed) = ensure_feed(
                &mut session.feeds,
                feed_indices,
                &mut session.feed_labels_by_idx,
                &feed_label,
                symbol.as_ref(),
            );
            let key = (feed_label, endpoint, error_kind.clone(), http_status);
            *session.error_counts.entry(key).or_insert(0) += 1;

            if http_status == Some(429) || error_kind == "RateLimited" {
                session.rate_limit_events.push((t_err_mono_us, feed_idx));
                if let Some(ms) = retry_after_ms {
                    session.retry_after_ms_samples.push(ms as f64);
                }
            }
        }
        ObservationRecord::SessionEnd {
            ended_epoch_ms,
            shutdown_reason,
            total_records,
            dropped_records,
            fatal_feeds_count,
            skipped_ticks,
            error_counts,
        } => {
            session.meta.ended_epoch_ms = Some(ended_epoch_ms);
            session.meta.shutdown_reason = Some(shutdown_reason);
            session.meta.total_records_reported = Some(total_records);
            session.meta.dropped_records_reported = dropped_records;
            session.meta.fatal_feeds_count = fatal_feeds_count;
            session.meta.skipped_ticks_reported = skipped_ticks;
            session.meta.error_counts_reported = error_counts;
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn project_order_book_row(
    t_tick_mono_us: u64,
    t_recv_mono_us: u64,
    t_send_epoch_ms: u64,
    t_recv_epoch_ms: u64,
    venue_ts_ms: Option<u64>,
    rtt_us: u32,
    ntp_jump_before: bool,
    bids: &[BookLevelRecord],
    asks: &[BookLevelRecord],
) -> (CompactBookRow, Option<BboExactSnapshot>) {
    let mut flags: u8 = 0;
    if let Some(_v) = venue_ts_ms {
        flags |= FLAG_HAS_VENUE_TS;
    }
    if ntp_jump_before {
        flags |= FLAG_NTP_JUMP_BEFORE;
    }

    let is_one_sided = bids.is_empty() || asks.is_empty();
    let best_bid_dec = bids
        .first()
        .and_then(|l| FixedDecimal::parse(&l.price).ok());
    let best_bid_qty_dec = bids
        .first()
        .and_then(|l| FixedDecimal::parse(&l.quantity).ok());
    let best_ask_dec = asks
        .first()
        .and_then(|l| FixedDecimal::parse(&l.price).ok());
    let best_ask_qty_dec = asks
        .first()
        .and_then(|l| FixedDecimal::parse(&l.quantity).ok());

    let best_bid = best_bid_dec.map(|d| d.to_f64_approx()).unwrap_or(0.0);
    let best_ask = best_ask_dec.map(|d| d.to_f64_approx()).unwrap_or(0.0);

    if is_one_sided {
        flags |= FLAG_ONE_SIDED_OR_EMPTY;
    } else if !best_bid.is_finite()
        || !best_ask.is_finite()
        || best_bid <= 0.0
        || best_ask <= 0.0
        || best_bid_dec.is_none()
        || best_ask_dec.is_none()
    {
        flags |= FLAG_ZERO_PRICE;
    } else if best_bid >= best_ask {
        flags |= FLAG_CROSSED_OR_LOCKED;
    } else {
        flags |= FLAG_VALID;
    }

    let (depth_bid_eur, bid_q1, bid_q5, bid_oc1) = accumulate_side_levels(bids);
    let (depth_ask_eur, ask_q1, ask_q5, ask_oc1) = accumulate_side_levels(asks);

    let sum_q1 = bid_q1 + ask_q1;
    let sum_q5 = bid_q5 + ask_q5;
    if sum_q1 <= 0.0 || sum_q5 <= 0.0 {
        flags |= FLAG_ZERO_VOLUME;
    }

    let obi_1 = if sum_q1 > 0.0 && sum_q1.is_finite() {
        (((bid_q1 - ask_q1) / sum_q1).clamp(-1.0, 1.0)) as f32
    } else {
        f32::NAN
    };
    let obi_5 = if sum_q5 > 0.0 && sum_q5.is_finite() {
        (((bid_q5 - ask_q5) / sum_q5).clamp(-1.0, 1.0)) as f32
    } else {
        f32::NAN
    };

    let bbo_snap = if (flags & FLAG_VALID) != 0 {
        match (
            best_bid_dec,
            best_bid_qty_dec,
            best_ask_dec,
            best_ask_qty_dec,
        ) {
            (Some(bp), Some(bq), Some(ap), Some(aq)) => Some(BboExactSnapshot {
                bid_price: bp,
                bid_qty: bq,
                ask_price: ap,
                ask_qty: aq,
            }),
            _ => None,
        }
    } else {
        None
    };

    let row = CompactBookRow {
        t_tick_mono_us,
        t_recv_mono_us,
        t_send_epoch_ms,
        t_recv_epoch_ms,
        venue_ts_ms: venue_ts_ms.unwrap_or(u64::MAX),
        best_bid,
        best_ask,
        depth_bid_eur,
        depth_ask_eur,
        obi_1,
        obi_5,
        order_count_bid_1: bid_oc1,
        order_count_ask_1: ask_oc1,
        rtt_us,
        flags,
    };

    (row, bbo_snap)
}

fn accumulate_side_levels(levels: &[BookLevelRecord]) -> ([f32; 4], f64, f64, f32) {
    let mut depth_eur = [0.0_f32; 4];
    let mut cum_eur = 0.0_f64;
    let mut q1 = 0.0_f64;
    let mut q5 = 0.0_f64;
    let mut oc1 = f32::NAN;

    for (idx, level) in levels.iter().take(10).enumerate() {
        if idx == 0
            && let Some(ref raw_oc) = level.order_count
            && let Ok(parsed_oc) = FixedDecimal::parse(raw_oc.trim())
        {
            let v = parsed_oc.to_f64_approx();
            if v.is_finite() {
                oc1 = v as f32;
            }
        }
        let price = FixedDecimal::parse(&level.price)
            .ok()
            .map(|d| d.to_f64_approx())
            .filter(|v| v.is_finite() && *v >= 0.0)
            .unwrap_or(0.0);
        let qty = FixedDecimal::parse(&level.quantity)
            .ok()
            .map(|d| d.to_f64_approx())
            .filter(|v| v.is_finite() && *v >= 0.0)
            .unwrap_or(0.0);

        cum_eur += price * qty;
        if idx == 0 {
            q1 = qty;
            depth_eur[0] = cum_eur as f32;
        }
        if idx < 3 {
            depth_eur[1] = cum_eur as f32;
        }
        if idx < 5 {
            q5 += qty;
            depth_eur[2] = cum_eur as f32;
        }
        depth_eur[3] = cum_eur as f32;
    }

    (depth_eur, q1, q5, oc1)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compact_row_sizes_respect_memory_budget() {
        assert!(std::mem::size_of::<CompactBookRow>() <= 112);
        assert!(std::mem::size_of::<CompactTradeRow>() <= 32);
        assert!(std::mem::size_of::<SpikeCandidate>() <= 24);
    }

    #[test]
    fn hourly_filename_validation_matches_observer_format() {
        assert!(is_hourly_ndjson_filename("20261217-00.ndjson"));
        assert!(is_hourly_ndjson_filename("20261217-23.ndjson"));
        assert!(!is_hourly_ndjson_filename("20261217-24.ndjson"));
        assert!(!is_hourly_ndjson_filename("report.json"));
        assert!(!is_hourly_ndjson_filename("20261217_12.ndjson"));
    }
}
