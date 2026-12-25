//! Bootstrap à froid streaming & borné sur captures NDJSON Phase 1 (`--bootstrap-dir`).
//!
//! Conforme à `REQ-ROL-010`, `REQ-OPS2-001` et `REQ-OPS2-005`.
//! - Lecture streaming `BufReader` avec tampon de ligne réutilisé (zéro carnet complet conservé en RAM).
//! - Filtre à la volée la fenêtre arrière `[now_epoch_ms - max(W_lead, W_markout)*1000, now_epoch_ms]`.
//! - Projette des `LeadSample` (`<= 24 B`) strictement monotones croissants sur `t_mono_us`
//!   (compatible `engine_core::leadlag`) et les trades publics utiles à `RoleAllocator`.
//! - Retourne `Ok(BootstrapOutcome::ColdFallback { reason })` (zéro erreur bloquante) si absent,
//!   corrompu, plus ancien que `max_bootstrap_age_secs` ou sous les planchers.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};

use domain::{
    BookLevelRecord, FixedDecimal, ObservationRecord, RecordEnvelope, SCHEMA_VERSION, TradeSide,
    TradingPair,
};
use engine_core::{
    EngineConfig, ExecOrderSide, FixedRing, LEAD_FLAG_HAS_VENUE_TS, LEAD_FLAG_NTP_JUMP_BEFORE,
    LEAD_FLAG_VALID, LeadSample,
};

/// Sentinelle indiquant l'absence d'horodatage venue (`venue_ts_ms`) dans `BootstrapTradeSample`.
pub const BOOTSTRAP_VENUE_TS_ABSENT: u64 = u64::MAX;
/// Drapeau `side_flags` : côté agresseur connu (`Buy` ou `Sell`).
pub const BOOTSTRAP_TRADE_SIDE_KNOWN: u8 = 1 << 0;
/// Drapeau `side_flags` : côté agresseur `Sell` (si `BOOTSTRAP_TRADE_SIDE_KNOWN` est positionné).
pub const BOOTSTRAP_TRADE_SIDE_SELL: u8 = 1 << 1;

/// Trade public scalaire compact (`<= 32 B`) projeté depuis Phase 1 pour initialiser le proxy markout.
#[repr(C)]
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct BootstrapTradeSample {
    pub t_epoch_ms: u64,
    pub venue_ts_ms: u64,
    pub price: f64,
    pub notional_quote_f32: f32,
    pub side_flags: u8,
    pub _pad: [u8; 3],
}

const _: () = assert!(std::mem::size_of::<BootstrapTradeSample>() <= 32);

impl BootstrapTradeSample {
    /// Retourne l'horodatage venue optionnel (`None` si sentinelle `BOOTSTRAP_VENUE_TS_ABSENT`).
    #[inline]
    pub const fn venue_ts_ms_opt(self) -> Option<u64> {
        if self.venue_ts_ms == BOOTSTRAP_VENUE_TS_ABSENT {
            None
        } else {
            Some(self.venue_ts_ms)
        }
    }

    /// Retourne le côté agresseur optionnel décodé depuis `side_flags`.
    #[inline]
    pub const fn aggressor_side(self) -> Option<ExecOrderSide> {
        if (self.side_flags & BOOTSTRAP_TRADE_SIDE_KNOWN) == 0 {
            None
        } else if (self.side_flags & BOOTSTRAP_TRADE_SIDE_SELL) != 0 {
            Some(ExecOrderSide::Sell)
        } else {
            Some(ExecOrderSide::Buy)
        }
    }
}

/// Raison non bloquante de repli à froid en `SensorOnly` (`W = 0`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BootstrapFallbackReason {
    DirMissingOrUnreadable,
    NoFilesFound,
    CorruptOrInvalidData,
    TooOld {
        latest_epoch_ms: u64,
        min_allowed_epoch_ms: u64,
    },
    EmptyWindow,
    BelowMinimumFloors,
}

/// Données compactes préchargées dans la fenêtre arrière `max(W_lead, W_markout)`.
#[derive(Debug)]
pub struct BootstrapData {
    pub lead_rings: BTreeMap<TradingPair, FixedRing<LeadSample>>,
    pub trades: BTreeMap<TradingPair, FixedRing<BootstrapTradeSample>>,
    pub latest_epoch_ms: u64,
    pub files_scanned: usize,
    pub lines_scanned: u64,
    pub lines_kept_lead: u64,
    pub lines_kept_trades: u64,
}

/// Résultat non bloquant de `load_bootstrap_dir`.
#[derive(Debug)]
pub enum BootstrapOutcome {
    Loaded(BootstrapData),
    ColdFallback { reason: BootstrapFallbackReason },
}

#[derive(Default)]
struct PairMonoTracker {
    prev_mono_us: Option<u64>,
    prev_epoch_ms: Option<u64>,
    last_session_id: Option<String>,
    last_offset_ms: Option<i128>,
}

impl PairMonoTracker {
    fn next_mono_us_and_ntp_flag(
        &mut self,
        session_id: &str,
        window_start_ms: u64,
        t_recv_epoch_ms: u64,
        t_recv_mono_us: u64,
        ntp_jump_ms: u64,
    ) -> (u64, bool) {
        let mut ntp_jump = false;
        let cur_offset_ms = i128::from(t_recv_epoch_ms) - i128::from(t_recv_mono_us / 1000);

        if self.last_session_id.as_deref() == Some(session_id) {
            if let Some(prev_offset) = self.last_offset_ms
                && (cur_offset_ms - prev_offset).abs() > i128::from(ntp_jump_ms)
            {
                ntp_jump = true;
            }
        } else {
            self.last_session_id = Some(session_id.to_string());
        }
        self.last_offset_ms = Some(cur_offset_ms);

        if self
            .prev_epoch_ms
            .is_some_and(|prev| t_recv_epoch_ms < prev)
        {
            ntp_jump = true;
        }
        self.prev_epoch_ms = Some(t_recv_epoch_ms);

        let candidate_us = t_recv_epoch_ms
            .saturating_sub(window_start_ms)
            .saturating_mul(1000);
        let mono_us = match self.prev_mono_us {
            Some(prev) if candidate_us <= prev => prev.saturating_add(1),
            _ => candidate_us,
        };
        self.prev_mono_us = Some(mono_us);
        (mono_us, ntp_jump)
    }
}

fn collect_phase1_ndjson_files(dir: &Path, out: &mut Vec<PathBuf>) -> Result<(), ()> {
    let entries = std::fs::read_dir(dir).map_err(|_| ())?;
    for entry_res in entries {
        let entry = entry_res.map_err(|_| ())?;
        let path = entry.path();
        let file_type = entry.file_type().map_err(|_| ())?;
        if file_type.is_dir() {
            collect_phase1_ndjson_files(&path, out)?;
        } else if file_type.is_file()
            && let Some(name) = path.file_name().and_then(|n| n.to_str())
            && name.ends_with(".ndjson")
            && !name.starts_with("exec-")
        {
            out.push(path);
        }
    }
    Ok(())
}

/// Calcule de manière robuste `best_bid = max(bids)` et `best_ask = min(asks)` en `FixedDecimal` exact.
fn compute_robust_bbo(
    bids: &[BookLevelRecord],
    asks: &[BookLevelRecord],
) -> Option<(FixedDecimal, FixedDecimal)> {
    let mut best_bid: Option<FixedDecimal> = None;
    for level in bids {
        let price = FixedDecimal::parse(&level.price).ok()?;
        if price.is_zero() {
            return None;
        }
        best_bid = Some(match best_bid {
            Some(cur) => cur.max(price),
            None => price,
        });
    }

    let mut best_ask: Option<FixedDecimal> = None;
    for level in asks {
        let price = FixedDecimal::parse(&level.price).ok()?;
        if price.is_zero() {
            return None;
        }
        best_ask = Some(match best_ask {
            Some(cur) => cur.min(price),
            None => price,
        });
    }

    let (bid, ask) = (best_bid?, best_ask?);
    if ask <= bid {
        return None;
    }
    Some((bid, ask))
}

/// Charge en streaming `--bootstrap-dir` sur la fenêtre arrière `[now_epoch_ms - max(W_lead, W_markout)*1000, now_epoch_ms]`.
///
/// Ne retourne jamais d'erreur bloquante : tout problème d'accès, de corruption, de fraîcheur
/// ou de plancher déclenche `BootstrapOutcome::ColdFallback { reason }` (`REQ-ROL-010`).
pub fn load_bootstrap_dir(
    bootstrap_dir: &Path,
    cfg: &EngineConfig,
    target_symbols: &BTreeSet<TradingPair>,
    now_epoch_ms: u64,
) -> BootstrapOutcome {
    if target_symbols.is_empty() {
        return BootstrapOutcome::ColdFallback {
            reason: BootstrapFallbackReason::EmptyWindow,
        };
    }
    if !bootstrap_dir.is_dir() {
        return BootstrapOutcome::ColdFallback {
            reason: BootstrapFallbackReason::DirMissingOrUnreadable,
        };
    }

    let mut files = Vec::new();
    if collect_phase1_ndjson_files(bootstrap_dir, &mut files).is_err() {
        return BootstrapOutcome::ColdFallback {
            reason: BootstrapFallbackReason::DirMissingOrUnreadable,
        };
    }
    if files.is_empty() {
        return BootstrapOutcome::ColdFallback {
            reason: BootstrapFallbackReason::NoFilesFound,
        };
    }
    files.sort();

    let lead_window_start_ms = now_epoch_ms.saturating_sub(cfg.w_lead_secs.saturating_mul(1000));
    let markout_window_start_ms =
        now_epoch_ms.saturating_sub(cfg.w_markout_secs.saturating_mul(1000));
    let outer_window_start_ms = lead_window_start_ms.min(markout_window_start_ms);
    let min_allowed_epoch_ms =
        now_epoch_ms.saturating_sub(cfg.max_bootstrap_age_secs.saturating_mul(1000));

    let lead_cap = cfg.max_lead_samples_per_pair.max(1);
    let trade_cap = cfg.max_markout_samples_per_pair.max(1);

    let mut lead_rings: BTreeMap<TradingPair, FixedRing<LeadSample>> = BTreeMap::new();
    let mut mono_trackers: BTreeMap<TradingPair, PairMonoTracker> = BTreeMap::new();
    let mut valid_lead_counts: BTreeMap<TradingPair, usize> = BTreeMap::new();
    let mut trades: BTreeMap<TradingPair, FixedRing<BootstrapTradeSample>> = BTreeMap::new();

    let mut latest_epoch_ms: Option<u64> = None;
    let mut lines_scanned: u64 = 0;
    let mut lines_kept_lead: u64 = 0;
    let mut lines_kept_trades: u64 = 0;
    let mut line_buf = String::with_capacity(4096);

    for path in &files {
        let Ok(file) = File::open(path) else {
            return BootstrapOutcome::ColdFallback {
                reason: BootstrapFallbackReason::DirMissingOrUnreadable,
            };
        };
        let mut reader = BufReader::new(file);

        loop {
            line_buf.clear();
            let Ok(bytes_read) = reader.read_line(&mut line_buf) else {
                return BootstrapOutcome::ColdFallback {
                    reason: BootstrapFallbackReason::CorruptOrInvalidData,
                };
            };
            if bytes_read == 0 {
                break;
            }
            if !line_buf.ends_with('\n') {
                return BootstrapOutcome::ColdFallback {
                    reason: BootstrapFallbackReason::CorruptOrInvalidData,
                };
            }
            let trimmed = line_buf.trim_end_matches(['\n', '\r']);
            if trimmed.is_empty() {
                return BootstrapOutcome::ColdFallback {
                    reason: BootstrapFallbackReason::CorruptOrInvalidData,
                };
            }

            let Ok(env) = serde_json::from_str::<RecordEnvelope>(trimmed) else {
                return BootstrapOutcome::ColdFallback {
                    reason: BootstrapFallbackReason::CorruptOrInvalidData,
                };
            };
            if env.schema_version != SCHEMA_VERSION || !env.is_valid() {
                return BootstrapOutcome::ColdFallback {
                    reason: BootstrapFallbackReason::CorruptOrInvalidData,
                };
            }
            lines_scanned = lines_scanned.saturating_add(1);

            match env.record {
                ObservationRecord::OrderBookSample {
                    symbol,
                    t_recv_mono_us,
                    t_recv_epoch_ms,
                    venue_ts_ms,
                    bids,
                    asks,
                    ..
                } => {
                    latest_epoch_ms =
                        Some(latest_epoch_ms.map_or(t_recv_epoch_ms, |p| p.max(t_recv_epoch_ms)));

                    if !target_symbols.contains(&symbol) {
                        continue;
                    }
                    if t_recv_epoch_ms < outer_window_start_ms || t_recv_epoch_ms > now_epoch_ms {
                        continue;
                    }
                    if t_recv_epoch_ms < lead_window_start_ms {
                        continue;
                    }

                    let tracker = mono_trackers.entry(symbol.clone()).or_default();
                    let (t_mono_us, ntp_jump) = tracker.next_mono_us_and_ntp_flag(
                        &env.session_id,
                        lead_window_start_ms,
                        t_recv_epoch_ms,
                        t_recv_mono_us,
                        cfg.ntp_jump_ms,
                    );

                    let mut sample = LeadSample {
                        t_mono_us,
                        mid: 0.0,
                        spread_bps_f32: 0.0,
                        flags: if ntp_jump {
                            LEAD_FLAG_NTP_JUMP_BEFORE
                        } else {
                            0
                        },
                        _pad: [0; 3],
                    };
                    if venue_ts_ms.is_some() {
                        sample.flags |= LEAD_FLAG_HAS_VENUE_TS;
                    }

                    if let Some((best_bid, best_ask)) = compute_robust_bbo(&bids, &asks) {
                        let bid_f = best_bid.to_f64_approx();
                        let ask_f = best_ask.to_f64_approx();
                        let mid = 0.5 * (bid_f + ask_f);
                        let spread_bps = ((ask_f - bid_f) / mid) * 10_000.0;
                        let spread_bps_f32 = spread_bps as f32;
                        if mid.is_finite()
                            && mid > 0.0
                            && spread_bps.is_finite()
                            && spread_bps >= 0.0
                            && spread_bps_f32.is_finite()
                        {
                            sample.mid = mid;
                            sample.spread_bps_f32 = spread_bps_f32;
                            sample.flags |= LEAD_FLAG_VALID;
                            if !ntp_jump {
                                let count = valid_lead_counts.entry(symbol.clone()).or_insert(0);
                                *count = count.saturating_add(1);
                            }
                        }
                    }

                    let ring = match lead_rings.entry(symbol) {
                        std::collections::btree_map::Entry::Occupied(e) => e.into_mut(),
                        std::collections::btree_map::Entry::Vacant(e) => {
                            let Ok(new_ring) = FixedRing::new(lead_cap) else {
                                return BootstrapOutcome::ColdFallback {
                                    reason: BootstrapFallbackReason::CorruptOrInvalidData,
                                };
                            };
                            e.insert(new_ring)
                        }
                    };
                    ring.push(sample);
                    lines_kept_lead = lines_kept_lead.saturating_add(1);
                }
                ObservationRecord::TradeSample {
                    symbol,
                    t_recv_epoch_ms,
                    venue_ts_ms,
                    price,
                    quantity,
                    side,
                    ..
                } => {
                    latest_epoch_ms =
                        Some(latest_epoch_ms.map_or(t_recv_epoch_ms, |p| p.max(t_recv_epoch_ms)));

                    if !target_symbols.contains(&symbol) {
                        continue;
                    }
                    if t_recv_epoch_ms < markout_window_start_ms || t_recv_epoch_ms > now_epoch_ms {
                        continue;
                    }

                    let Ok(price_dec) = FixedDecimal::parse(&price) else {
                        continue;
                    };
                    let Ok(qty_dec) = FixedDecimal::parse(&quantity) else {
                        continue;
                    };
                    if price_dec.is_zero() || qty_dec.is_zero() {
                        continue;
                    }
                    let price_f = price_dec.to_f64_approx();
                    let qty_f = qty_dec.to_f64_approx();
                    let notional_quote_f32 = (price_f * qty_f) as f32;
                    if !price_f.is_finite()
                        || price_f <= 0.0
                        || !notional_quote_f32.is_finite()
                        || notional_quote_f32 <= 0.0
                    {
                        continue;
                    }
                    let side_flags = match side {
                        Some(TradeSide::Buy) => BOOTSTRAP_TRADE_SIDE_KNOWN,
                        Some(TradeSide::Sell) => {
                            BOOTSTRAP_TRADE_SIDE_KNOWN | BOOTSTRAP_TRADE_SIDE_SELL
                        }
                        Some(TradeSide::Unknown) | None => 0,
                    };

                    let ring = match trades.entry(symbol) {
                        std::collections::btree_map::Entry::Occupied(e) => e.into_mut(),
                        std::collections::btree_map::Entry::Vacant(e) => {
                            let Ok(new_ring) = FixedRing::new(trade_cap) else {
                                return BootstrapOutcome::ColdFallback {
                                    reason: BootstrapFallbackReason::CorruptOrInvalidData,
                                };
                            };
                            e.insert(new_ring)
                        }
                    };
                    ring.push(BootstrapTradeSample {
                        t_epoch_ms: t_recv_epoch_ms,
                        venue_ts_ms: venue_ts_ms.unwrap_or(BOOTSTRAP_VENUE_TS_ABSENT),
                        price: price_f,
                        notional_quote_f32,
                        side_flags,
                        _pad: [0; 3],
                    });
                    lines_kept_trades = lines_kept_trades.saturating_add(1);
                }
                _ => {}
            }
        }
    }

    let Some(newest_ms) = latest_epoch_ms else {
        return BootstrapOutcome::ColdFallback {
            reason: BootstrapFallbackReason::EmptyWindow,
        };
    };

    if newest_ms < min_allowed_epoch_ms {
        return BootstrapOutcome::ColdFallback {
            reason: BootstrapFallbackReason::TooOld {
                latest_epoch_ms: newest_ms,
                min_allowed_epoch_ms,
            },
        };
    }

    if lines_kept_lead == 0 && lines_kept_trades == 0 {
        return BootstrapOutcome::ColdFallback {
            reason: BootstrapFallbackReason::EmptyWindow,
        };
    }

    let meets_lead_floor = valid_lead_counts
        .values()
        .any(|&count| count >= cfg.min_lead_obs);
    let meets_markout_floor = trades
        .values()
        .any(|queue| queue.len() >= cfg.min_markout_samples);

    if !meets_lead_floor && !meets_markout_floor {
        return BootstrapOutcome::ColdFallback {
            reason: BootstrapFallbackReason::BelowMinimumFloors,
        };
    }

    BootstrapOutcome::Loaded(BootstrapData {
        lead_rings,
        trades,
        latest_epoch_ms: newest_ms,
        files_scanned: files.len(),
        lines_scanned,
        lines_kept_lead,
        lines_kept_trades,
    })
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::io::Write;
    use std::sync::atomic::{AtomicU64, Ordering};

    use domain::BookLevelRecord;

    use super::*;

    static NEXT_TMP_ID: AtomicU64 = AtomicU64::new(1);

    struct TempDir {
        path: PathBuf,
    }

    impl TempDir {
        fn new(label: &str) -> Self {
            let id = NEXT_TMP_ID.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "engine_bootstrap_{label}_{}_{}",
                std::process::id(),
                id
            ));
            let _ = fs::remove_dir_all(&path);
            fs::create_dir_all(&path).unwrap();
            Self { path }
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.path);
        }
    }

    fn write_book_sample(
        path: &Path,
        session_id: &str,
        seq_id: u64,
        symbol: &TradingPair,
        epoch_ms: u64,
        mono_us: u64,
        bbo: (&str, &str),
    ) {
        let (bid, ask) = bbo;
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).unwrap();
        }
        let env = RecordEnvelope {
            schema_version: SCHEMA_VERSION,
            session_id: session_id.to_string(),
            seq_id,
            mono_us,
            epoch_ms,
            record: ObservationRecord::OrderBookSample {
                feed_label: "obs1".to_string(),
                symbol: symbol.clone(),
                tick_seq_id: seq_id,
                t_tick_mono_us: mono_us,
                t_send_mono_us: mono_us,
                t_recv_mono_us: mono_us + 500,
                t_send_epoch_ms: epoch_ms,
                t_recv_epoch_ms: epoch_ms,
                venue_ts_ms: Some(epoch_ms),
                depth_limit: 5,
                // Deliberately unsorted to verify robust max(bids) / min(asks).
                bids: vec![
                    BookLevelRecord {
                        price: "99.0".to_string(),
                        quantity: "1.0".to_string(),
                        order_count: None,
                        published_at: None,
                    },
                    BookLevelRecord {
                        price: bid.to_string(),
                        quantity: "2.0".to_string(),
                        order_count: None,
                        published_at: None,
                    },
                ],
                asks: vec![
                    BookLevelRecord {
                        price: "105.0".to_string(),
                        quantity: "1.0".to_string(),
                        order_count: None,
                        published_at: None,
                    },
                    BookLevelRecord {
                        price: ask.to_string(),
                        quantity: "2.0".to_string(),
                        order_count: None,
                        published_at: None,
                    },
                ],
            },
        };
        let mut f = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .unwrap();
        writeln!(f, "{}", serde_json::to_string(&env).unwrap()).unwrap();
    }

    fn write_trade_sample(
        path: &Path,
        session_id: &str,
        seq_id: u64,
        symbol: &TradingPair,
        epoch_ms: u64,
    ) {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).unwrap();
        }
        let env = RecordEnvelope {
            schema_version: SCHEMA_VERSION,
            session_id: session_id.to_string(),
            seq_id,
            mono_us: seq_id * 1000,
            epoch_ms,
            record: ObservationRecord::TradeSample {
                feed_label: "obs1".to_string(),
                symbol: symbol.clone(),
                t_send_mono_us: seq_id * 1000,
                t_recv_mono_us: seq_id * 1000 + 200,
                t_send_epoch_ms: epoch_ms,
                t_recv_epoch_ms: epoch_ms,
                venue_ts_ms: Some(epoch_ms),
                timestamp: epoch_ms,
                trade_id: Some(format!("t-{seq_id}")),
                price: "100.5".to_string(),
                quantity: "0.2".to_string(),
                side: Some(TradeSide::Buy),
                published_at: None,
            },
        };
        let mut f = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .unwrap();
        writeln!(f, "{}", serde_json::to_string(&env).unwrap()).unwrap();
    }

    #[test]
    fn filters_backward_window_and_guarantees_strict_monotonic_t_mono_us() {
        let tmp = TempDir::new("window");
        let cfg = EngineConfig::default();
        let sym = TradingPair::parse("AAA-BBB").unwrap();
        let now_ms: u64 = 1_700_050_000_000;
        let f1 = tmp.path.join("s1").join("20231115-01.ndjson");
        let f2 = tmp.path.join("s2").join("20231115-02.ndjson");

        // Outside backward window (too old -> must be skipped).
        write_book_sample(
            &f1,
            "s1",
            1,
            &sym,
            now_ms - (cfg.w_lead_secs + 60) * 1000,
            1000,
            ("100.0", "101.0"),
        );
        // Inside window across two sessions with duplicate epoch_ms and a slight backward step.
        write_book_sample(&f1, "s1", 2, &sym, now_ms - 5_000, 2000, ("100.0", "101.0"));
        write_book_sample(&f1, "s1", 3, &sym, now_ms - 5_000, 3000, ("100.2", "101.2"));
        write_book_sample(&f2, "s2", 1, &sym, now_ms - 5_200, 100, ("100.1", "101.1"));
        write_book_sample(
            &f2,
            "s2",
            2,
            &sym,
            now_ms - 1_000,
            4_200_000,
            ("100.3", "101.3"),
        );
        // Future sample (> now_epoch_ms -> must be skipped).
        write_book_sample(
            &f2,
            "s2",
            3,
            &sym,
            now_ms + 500,
            5_700_000,
            ("100.4", "101.4"),
        );

        // Enough trades inside markout window to meet min_markout_samples (100).
        for i in 0..cfg.min_markout_samples {
            write_trade_sample(
                &f2,
                "s2",
                10 + i as u64,
                &sym,
                now_ms - 10_000 + (i as u64) * 50,
            );
        }

        let mut targets = BTreeSet::new();
        targets.insert(sym.clone());
        let outcome = load_bootstrap_dir(&tmp.path, &cfg, &targets, now_ms);
        let BootstrapOutcome::Loaded(data) = outcome else {
            panic!("expected BootstrapOutcome::Loaded, got {outcome:?}");
        };
        assert_eq!(data.lines_kept_lead, 4);
        assert_eq!(data.lines_kept_trades, cfg.min_markout_samples as u64);

        let trade_ring = data.trades.get(&sym).unwrap();
        assert_eq!(trade_ring.capacity(), cfg.max_markout_samples_per_pair);
        assert_eq!(trade_ring.len(), cfg.min_markout_samples);
        let first_trade = trade_ring.oldest().unwrap();
        assert_eq!(first_trade.t_epoch_ms, now_ms - 10_000);
        assert_eq!(first_trade.venue_ts_ms_opt(), Some(now_ms - 10_000));
        assert!((first_trade.price - 100.5).abs() < 1e-12);
        assert!((first_trade.notional_quote_f32 - 20.1_f32).abs() < 1e-4);
        assert_eq!(first_trade.aggressor_side(), Some(ExecOrderSide::Buy));

        let ring = data.lead_rings.get(&sym).unwrap();
        assert_eq!(ring.len(), 4);
        let mut prev_t: Option<u64> = None;
        let mut saw_ntp_flag = false;
        for s in ring.iter() {
            if let Some(p) = prev_t {
                assert!(
                    s.t_mono_us > p,
                    "expected strict monotonicity: {} > {p}",
                    s.t_mono_us
                );
            }
            if (s.flags & LEAD_FLAG_NTP_JUMP_BEFORE) != 0 {
                saw_ntp_flag = true;
            }
            assert!((s.flags & LEAD_FLAG_VALID) != 0);
            // Robust BBO picked 100.x over 99.0 and 101.x over 105.0.
            assert!(s.mid > 100.4 && s.mid < 100.9);
            prev_t = Some(s.t_mono_us);
        }
        assert!(saw_ntp_flag, "backward epoch step must flag NTP jump");
    }

    #[test]
    fn falls_back_safely_when_missing_empty_corrupt_too_old_or_below_floors() {
        let cfg = EngineConfig::default();
        let sym = TradingPair::parse("AAA-BBB").unwrap();
        let now_ms: u64 = 1_700_050_000_000;
        let mut targets = BTreeSet::new();
        targets.insert(sym.clone());

        // Missing directory.
        let missing = std::env::temp_dir().join("engine_bootstrap_missing_dir_xyz");
        let _ = fs::remove_dir_all(&missing);
        assert!(matches!(
            load_bootstrap_dir(&missing, &cfg, &targets, now_ms),
            BootstrapOutcome::ColdFallback {
                reason: BootstrapFallbackReason::DirMissingOrUnreadable
            }
        ));

        // Empty directory.
        let empty = TempDir::new("empty");
        assert!(matches!(
            load_bootstrap_dir(&empty.path, &cfg, &targets, now_ms),
            BootstrapOutcome::ColdFallback {
                reason: BootstrapFallbackReason::NoFilesFound
            }
        ));

        // Corrupt file.
        let corrupt = TempDir::new("corrupt");
        let f_bad = corrupt.path.join("s1").join("20231115-01.ndjson");
        fs::create_dir_all(f_bad.parent().unwrap()).unwrap();
        fs::write(&f_bad, "{truncated").unwrap();
        assert!(matches!(
            load_bootstrap_dir(&corrupt.path, &cfg, &targets, now_ms),
            BootstrapOutcome::ColdFallback {
                reason: BootstrapFallbackReason::CorruptOrInvalidData
            }
        ));

        // Too old capture (> max_bootstrap_age_secs).
        let old = TempDir::new("old");
        let f_old = old.path.join("s1").join("20231115-01.ndjson");
        let old_ms = now_ms - (cfg.max_bootstrap_age_secs + 120) * 1000;
        write_book_sample(&f_old, "s1", 1, &sym, old_ms, 1000, ("100.0", "101.0"));
        assert!(matches!(
            load_bootstrap_dir(&old.path, &cfg, &targets, now_ms),
            BootstrapOutcome::ColdFallback {
                reason: BootstrapFallbackReason::TooOld { .. }
            }
        ));

        // Below minimum floors.
        let small = TempDir::new("small");
        let f_small = small.path.join("s1").join("20231115-01.ndjson");
        write_book_sample(
            &f_small,
            "s1",
            1,
            &sym,
            now_ms - 1000,
            1000,
            ("100.0", "101.0"),
        );
        write_trade_sample(&f_small, "s1", 2, &sym, now_ms - 500);
        assert!(matches!(
            load_bootstrap_dir(&small.path, &cfg, &targets, now_ms),
            BootstrapOutcome::ColdFallback {
                reason: BootstrapFallbackReason::BelowMinimumFloors
            }
        ));

        // Empty target_symbols must fall back cleanly without scanning arbitrary pairs.
        let empty_targets = BTreeSet::new();
        assert!(matches!(
            load_bootstrap_dir(&small.path, &cfg, &empty_targets, now_ms),
            BootstrapOutcome::ColdFallback {
                reason: BootstrapFallbackReason::EmptyWindow
            }
        ));
    }

    #[test]
    fn trade_sample_is_compact_and_fixed_ring_bounds_16_pair_memory() {
        let lead_bytes = std::mem::size_of::<LeadSample>();
        let trade_bytes = std::mem::size_of::<BootstrapTradeSample>();
        assert!(lead_bytes <= 24);
        assert!(trade_bytes <= 32);

        let cfg = EngineConfig::default();
        assert_eq!(cfg.max_pairs, 16);
        let lead_total = cfg.max_pairs * cfg.max_lead_samples_per_pair * lead_bytes;
        let trade_total = cfg.max_pairs * cfg.max_markout_samples_per_pair * trade_bytes;
        let combined = lead_total + trade_total;
        // <= 39.6 MiB lead + <= 97.7 MiB trades <= 137.3 MiB << 512 MiB.
        assert!(lead_total <= 41_523_610);
        assert!(trade_total <= 102_445_876);
        assert!(combined <= 143_969_485);
        assert!(combined < 512 * 1024 * 1024);

        // Verify exact FixedRing capacity with wrap-around (no dynamic doubling).
        let mut ring = FixedRing::<BootstrapTradeSample>::new(3).unwrap();
        for i in 0..7u64 {
            ring.push(BootstrapTradeSample {
                t_epoch_ms: 1_000 + i,
                venue_ts_ms: if i == 5 {
                    BOOTSTRAP_VENUE_TS_ABSENT
                } else {
                    2_000 + i
                },
                price: 100.0 + i as f64,
                notional_quote_f32: 10.0,
                side_flags: if i.is_multiple_of(2) {
                    BOOTSTRAP_TRADE_SIDE_KNOWN | BOOTSTRAP_TRADE_SIDE_SELL
                } else {
                    0
                },
                _pad: [0; 3],
            });
        }
        assert_eq!(ring.capacity(), 3);
        assert_eq!(ring.len(), 3);
        assert_eq!(ring.oldest().unwrap().t_epoch_ms, 1_004);
        assert_eq!(
            ring.oldest().unwrap().aggressor_side(),
            Some(ExecOrderSide::Sell)
        );
        assert_eq!(ring.get_chronological(1).unwrap().venue_ts_ms_opt(), None);
        assert_eq!(ring.get_chronological(1).unwrap().aggressor_side(), None);
        assert_eq!(ring.latest().unwrap().t_epoch_ms, 1_006);
    }
}
