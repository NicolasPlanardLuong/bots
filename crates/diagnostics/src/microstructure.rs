//! Volets 3, 4, 5 & 7 — Gardes de domaine, spreads/profondeur, dynamique mid & VR(tau), trades/ACF et prédictibilité OBI (`REQ-DIA-005`, `006`, `007`, `009`, `011`).

use std::collections::BTreeMap;
use std::fmt;

use domain::PairRules;
use serde::Serialize;

use crate::ingest::{CompactBookRow, CompactTradeRow, IngestedSession};
use crate::stats::{
    mean_and_sample_std, mean_and_sample_var, pearson_corr, quantile_r7_sorted, sort_finite,
};

pub const STALE_THRESHOLD_US: u64 = 5_000_000;
pub const VR_HORIZONS_SECS: [u64; 5] = [1, 5, 15, 60, 300];
pub const ACF_LAGS: [usize; 4] = [1, 2, 5, 10];
pub const OBI_HORIZONS_SECS: [u64; 4] = [1, 5, 15, 60];
pub const DEPTH_LEVELS: [usize; 4] = [1, 3, 5, 10];
const MAX_VR_GRID_POINTS: u64 = 2_000_000;

/// Résumé des règles de paire capturées (`PairRulesSnapshot`).
#[derive(Debug, Clone, Serialize)]
pub struct PairRulesSummary {
    pub pair: String,
    pub base_step: String,
    pub price_step: String,
    pub quote_step: String,
    pub price_step_fallback: bool,
    pub min_order_size: String,
    pub min_order_size_quote: String,
    pub status: String,
}

/// Quantiles R-7 d'une distribution scalaire.
#[derive(Debug, Clone, Serialize)]
pub struct QuantileDistribution {
    pub count: u64,
    pub mean: Option<f64>,
    pub min: Option<f64>,
    pub p10: Option<f64>,
    pub p25: Option<f64>,
    pub p50: Option<f64>,
    pub p75: Option<f64>,
    pub p90: Option<f64>,
    pub p95: Option<f64>,
    pub p99: Option<f64>,
    pub max: Option<f64>,
}

/// Spread par tranche horaire UTC (`00..23`).
#[derive(Debug, Clone, Serialize)]
pub struct HourlySpreadRow {
    pub utc_hour: u8,
    pub count: u64,
    pub spread_bps_p10: Option<f64>,
    pub spread_bps_p50: Option<f64>,
    pub spread_bps_p90: Option<f64>,
    pub spread_ticks_p50: Option<f64>,
}

/// Profondeur cumulée en EUR aux niveaux `1, 3, 5, 10`.
#[derive(Debug, Clone, Serialize)]
pub struct DepthLevelSummary {
    pub level: usize,
    pub bid_eur_p10: Option<f64>,
    pub bid_eur_p50: Option<f64>,
    pub bid_eur_p90: Option<f64>,
    pub ask_eur_p10: Option<f64>,
    pub ask_eur_p50: Option<f64>,
    pub ask_eur_p90: Option<f64>,
}

/// Volet 3 pour une paire observée (`REQ-DIA-005`).
#[derive(Debug, Clone, Serialize)]
pub struct BookStructureSummary {
    pub symbol: String,
    pub rules: Option<PairRulesSummary>,
    pub total_samples: u64,
    pub valid_samples: u64,
    pub crossed_or_locked_count: u64,
    pub zero_price_count: u64,
    pub one_sided_or_empty_count: u64,
    pub zero_volume_count: u64,
    pub excluded_invalid_rate: Option<f64>,
    pub spread_ticks: QuantileDistribution,
    pub spread_bps: QuantileDistribution,
    pub spread_by_utc_hour: Vec<HourlySpreadRow>,
    pub depth_eur: Vec<DepthLevelSummary>,
    pub mean_order_count_bid_1: Option<f64>,
    pub mean_order_count_ask_1: Option<f64>,
}

/// Volet 4 — Métriques pour un horizon τ (`REQ-DIA-006`).
#[derive(Debug, Clone, Serialize)]
pub struct MidHorizonSummary {
    pub horizon_secs: u64,
    pub count: u64,
    pub excluded_stale_or_hole: u64,
    pub mean_bps: Option<f64>,
    pub std_bps: Option<f64>,
    pub p1_bps: Option<f64>,
    pub p5_bps: Option<f64>,
    pub p50_bps: Option<f64>,
    pub p95_bps: Option<f64>,
    pub p99_bps: Option<f64>,
    pub jumps_gt_10bps_count: u64,
    pub jumps_gt_10bps_rate: Option<f64>,
    pub jumps_gt_25bps_count: u64,
    pub jumps_gt_25bps_rate: Option<f64>,
    pub variance_ratio: Option<f64>,
}

/// Volet 4 par paire (`REQ-DIA-006`).
#[derive(Debug, Clone, Serialize)]
pub struct MidDynamicsSummary {
    pub symbol: String,
    pub grid_step_secs: u64,
    pub grid_points_total: u64,
    pub horizons: Vec<MidHorizonSummary>,
}

/// Intensité de trades par tranche horaire UTC.
#[derive(Debug, Clone, Serialize)]
pub struct HourlyTradeIntensity {
    pub utc_hour: u8,
    pub trade_count: u64,
    pub observed_minutes: f64,
    pub trades_per_min: Option<f64>,
}

/// Autocorrélation empirique du signe des trades au lag `k`.
#[derive(Debug, Clone, Serialize)]
pub struct TradeAcfRow {
    pub lag: usize,
    pub pairs_count: u64,
    pub acf: Option<f64>,
}

/// Volet 5 par paire (`REQ-DIA-007`).
#[derive(Debug, Clone, Serialize)]
pub struct TradeFlowSummary {
    pub symbol: String,
    pub total_trades: u64,
    pub invalid_trade_samples: u64,
    pub unknown_side_count: u64,
    pub unknown_side_share: Option<f64>,
    pub signed_trades_count: u64,
    pub observed_duration_mins: Option<f64>,
    pub trades_per_min_global: Option<f64>,
    pub trades_per_min_by_utc_hour: Vec<HourlyTradeIntensity>,
    pub size_eur_median: Option<f64>,
    pub size_eur_p95: Option<f64>,
    pub sign_acf: Vec<TradeAcfRow>,
}

/// Décile `D_q` pour l'OBI_L (`REQ-DIA-009`).
#[derive(Debug, Clone, Serialize)]
pub struct ObiDecileRow {
    pub decile: u8,
    pub count: u64,
    pub mean_dm_bps: Option<f64>,
}

/// Prédictibilité OBI_L à l'horizon `tau_secs` (`REQ-DIA-009`).
#[derive(Debug, Clone, Serialize)]
pub struct ObiHorizonResult {
    pub horizon_secs: u64,
    pub total_valid_obs: u64,
    pub excluded_stale: u64,
    pub deciles: Vec<ObiDecileRow>,
}

/// Résultats OBI pour un niveau `L` (`1` ou `5`).
#[derive(Debug, Clone, Serialize)]
pub struct ObiLevelAnalysis {
    pub level: usize,
    pub total_obi_samples: u64,
    pub excluded_zero_volume_or_invalid: u64,
    pub decile_cuts: Vec<f64>,
    pub horizons: Vec<ObiHorizonResult>,
}

/// Volet 7 par paire (`REQ-DIA-009`).
#[derive(Debug, Clone, Serialize)]
pub struct ObiPredictabilitySummary {
    pub symbol: String,
    pub levels: Vec<ObiLevelAnalysis>,
}

/// Erreur de construction des séries indexées par paire.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MicrostructureError {
    BookIndexOverflow { symbol: String, count: usize },
}

impl fmt::Display for MicrostructureError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::BookIndexOverflow { symbol, count } => {
                write!(
                    f,
                    "book sample count ({count}) exceeds u32::MAX for pair {symbol}"
                )
            }
        }
    }
}

impl std::error::Error for MicrostructureError {}

/// Ensemble structuré par symbole prêt pour réutilisation dans Volets 6 & 8.
///
/// Conserve un unique `Vec<CompactBookRow>` (et un unique `Vec<CompactTradeRow>`) déplacés
/// depuis `IngestedSession`, avec deux tables d'indices `u32` (`4 B` par ligne) pour respecter
/// le budget RAM `< 512 MiB` sur 24 h (`REQ-DIA-002`).
pub struct PairSeries {
    pub symbol: String,
    pub feed_labels: Vec<String>,
    pub books: Vec<CompactBookRow>,
    pub books_by_tick: Vec<u32>,
    pub books_by_recv: Vec<u32>,
    pub trades: Vec<CompactTradeRow>,
    pub invalid_trade_samples: u64,
    pub rules: Option<PairRules>,
}

impl PairSeries {
    #[inline]
    pub fn book_at(&self, idx: u32) -> Option<&CompactBookRow> {
        self.books.get(idx as usize)
    }

    #[inline]
    pub fn iter_by_tick(&self) -> impl Iterator<Item = &CompactBookRow> {
        self.books_by_tick
            .iter()
            .filter_map(|&idx| self.book_at(idx))
    }

    #[inline]
    pub fn iter_by_recv(&self) -> impl Iterator<Item = &CompactBookRow> {
        self.books_by_recv
            .iter()
            .filter_map(|&idx| self.book_at(idx))
    }
}

pub struct MicrostructureAnalysis {
    pub pair_series: BTreeMap<String, PairSeries>,
    pub section3_book_structure: Vec<BookStructureSummary>,
    pub section4_mid_dynamics: Vec<MidDynamicsSummary>,
    pub section5_trade_flow: Vec<TradeFlowSummary>,
    pub section7_obi: Vec<ObiPredictabilitySummary>,
}

pub fn build_pair_series(
    session: &mut IngestedSession,
) -> Result<BTreeMap<String, PairSeries>, MicrostructureError> {
    let mut grouped: BTreeMap<String, PairSeries> = BTreeMap::new();

    for (label, feed) in &mut session.feeds {
        let Some(ref sym) = feed.symbol else {
            continue;
        };
        let sym_str = sym.as_hyphenated();
        let entry = grouped
            .entry(sym_str.clone())
            .or_insert_with(|| PairSeries {
                symbol: sym_str.clone(),
                feed_labels: Vec::new(),
                books: Vec::new(),
                books_by_tick: Vec::new(),
                books_by_recv: Vec::new(),
                trades: Vec::new(),
                invalid_trade_samples: 0,
                rules: session.pair_rules.get(&sym_str).cloned(),
            });
        entry.feed_labels.push(label.clone());
        let mut moved_books = std::mem::take(&mut feed.books);
        if entry.books.is_empty() {
            entry.books = moved_books;
        } else {
            entry.books.append(&mut moved_books);
        }
        let mut moved_trades = std::mem::take(&mut feed.trades);
        if entry.trades.is_empty() {
            entry.trades = moved_trades;
        } else {
            entry.trades.append(&mut moved_trades);
        }
        entry.invalid_trade_samples += feed.invalid_trade_samples;
    }

    for series in grouped.values_mut() {
        let count = series.books.len();
        if count > (u32::MAX as usize) {
            return Err(MicrostructureError::BookIndexOverflow {
                symbol: series.symbol.clone(),
                count,
            });
        }
        let mut by_tick = Vec::with_capacity(count);
        for idx in 0..count {
            let idx_u32 =
                u32::try_from(idx).map_err(|_| MicrostructureError::BookIndexOverflow {
                    symbol: series.symbol.clone(),
                    count,
                })?;
            by_tick.push(idx_u32);
        }
        let books_ref = &series.books;
        by_tick.sort_by_key(|&idx| {
            books_ref
                .get(idx as usize)
                .map_or((u64::MAX, u64::MAX), |b| {
                    (b.t_tick_mono_us, b.t_recv_mono_us)
                })
        });

        let mut by_recv = by_tick.clone();
        by_recv.sort_by_key(|&idx| {
            books_ref
                .get(idx as usize)
                .map_or((u64::MAX, u64::MAX), |b| {
                    (b.t_recv_mono_us, b.t_tick_mono_us)
                })
        });

        series.books_by_tick = by_tick;
        series.books_by_recv = by_recv;
        series.trades.sort_by_key(|t| t.timestamp);
    }

    Ok(grouped)
}

/// Exécute les Volets 3, 4, 5 et 7 sur toutes les paires observées.
pub fn compute_microstructure_analysis(
    session: &mut IngestedSession,
) -> Result<MicrostructureAnalysis, MicrostructureError> {
    let pair_series = build_pair_series(session)?;
    let mut section3_book_structure = Vec::with_capacity(pair_series.len());
    let mut section4_mid_dynamics = Vec::with_capacity(pair_series.len());
    let mut section5_trade_flow = Vec::with_capacity(pair_series.len());
    let mut section7_obi = Vec::with_capacity(pair_series.len());

    for series in pair_series.values() {
        section3_book_structure.push(compute_book_structure(series));
        section4_mid_dynamics.push(compute_mid_dynamics(series));
        section5_trade_flow.push(compute_trade_flow(session, series));
        section7_obi.push(compute_obi_predictability(series));
    }

    Ok(MicrostructureAnalysis {
        pair_series,
        section3_book_structure,
        section4_mid_dynamics,
        section5_trade_flow,
        section7_obi,
    })
}

fn summarize_quantiles(values: &[f64]) -> QuantileDistribution {
    let sorted = sort_finite(values);
    let count = sorted.len() as u64;
    let mean = if sorted.is_empty() {
        None
    } else {
        let m = sorted.iter().sum::<f64>() / (sorted.len() as f64);
        m.is_finite().then_some(m)
    };
    QuantileDistribution {
        count,
        mean,
        min: quantile_r7_sorted(&sorted, 0.0),
        p10: quantile_r7_sorted(&sorted, 0.10),
        p25: quantile_r7_sorted(&sorted, 0.25),
        p50: quantile_r7_sorted(&sorted, 0.50),
        p75: quantile_r7_sorted(&sorted, 0.75),
        p90: quantile_r7_sorted(&sorted, 0.90),
        p95: quantile_r7_sorted(&sorted, 0.95),
        p99: quantile_r7_sorted(&sorted, 0.99),
        max: quantile_r7_sorted(&sorted, 1.0),
    }
}

fn compute_book_structure(series: &PairSeries) -> BookStructureSummary {
    let total_samples = series.books_by_tick.len() as u64;
    let mut valid_samples: u64 = 0;
    let mut crossed_or_locked_count: u64 = 0;
    let mut zero_price_count: u64 = 0;
    let mut one_sided_or_empty_count: u64 = 0;
    let mut zero_volume_count: u64 = 0;

    let price_step_f64 = series
        .rules
        .as_ref()
        .map(|r| r.price_step.to_f64_approx())
        .filter(|v| v.is_finite() && *v > 0.0);

    let mut spread_ticks_all = Vec::new();
    let mut spread_bps_all = Vec::new();
    let mut hourly_spread_bps: BTreeMap<u8, Vec<f64>> = BTreeMap::new();
    let mut hourly_spread_ticks: BTreeMap<u8, Vec<f64>> = BTreeMap::new();

    let mut depth_bid: [Vec<f64>; 4] = [Vec::new(), Vec::new(), Vec::new(), Vec::new()];
    let mut depth_ask: [Vec<f64>; 4] = [Vec::new(), Vec::new(), Vec::new(), Vec::new()];

    let mut oc_bid_sum = 0.0_f64;
    let mut oc_bid_cnt: u64 = 0;
    let mut oc_ask_sum = 0.0_f64;
    let mut oc_ask_cnt: u64 = 0;

    for row in series.iter_by_tick() {
        if row.is_one_sided_or_empty() {
            one_sided_or_empty_count += 1;
            continue;
        }
        if row.is_zero_price() {
            zero_price_count += 1;
            continue;
        }
        if row.is_crossed_or_locked() {
            crossed_or_locked_count += 1;
            continue;
        }
        if !row.is_valid() {
            continue;
        }

        valid_samples += 1;
        if row.is_zero_volume() {
            zero_volume_count += 1;
        }

        let utc_hour = ((row.t_recv_epoch_ms / 3_600_000) % 24) as u8;
        if let Some(sbps) = row.spread_bps() {
            spread_bps_all.push(sbps);
            hourly_spread_bps.entry(utc_hour).or_default().push(sbps);
        }
        if let Some(step) = price_step_f64 {
            let sticks = (row.best_ask - row.best_bid) / step;
            if sticks.is_finite() {
                spread_ticks_all.push(sticks);
                hourly_spread_ticks
                    .entry(utc_hour)
                    .or_default()
                    .push(sticks);
            }
        }

        for idx in 0..4 {
            if let (Some(&b), Some(&a)) = (row.depth_bid_eur.get(idx), row.depth_ask_eur.get(idx)) {
                let bf = f64::from(b);
                let af = f64::from(a);
                if bf.is_finite()
                    && let Some(vec_b) = depth_bid.get_mut(idx)
                {
                    vec_b.push(bf);
                }
                if af.is_finite()
                    && let Some(vec_a) = depth_ask.get_mut(idx)
                {
                    vec_a.push(af);
                }
            }
        }

        if row.order_count_bid_1.is_finite() {
            oc_bid_sum += f64::from(row.order_count_bid_1);
            oc_bid_cnt += 1;
        }
        if row.order_count_ask_1.is_finite() {
            oc_ask_sum += f64::from(row.order_count_ask_1);
            oc_ask_cnt += 1;
        }
    }

    let spread_by_utc_hour = hourly_spread_bps
        .into_iter()
        .map(|(utc_hour, bps_vals)| {
            let sorted_bps = sort_finite(&bps_vals);
            let sorted_ticks = hourly_spread_ticks
                .get(&utc_hour)
                .map(|v| sort_finite(v))
                .unwrap_or_default();
            HourlySpreadRow {
                utc_hour,
                count: sorted_bps.len() as u64,
                spread_bps_p10: quantile_r7_sorted(&sorted_bps, 0.10),
                spread_bps_p50: quantile_r7_sorted(&sorted_bps, 0.50),
                spread_bps_p90: quantile_r7_sorted(&sorted_bps, 0.90),
                spread_ticks_p50: quantile_r7_sorted(&sorted_ticks, 0.50),
            }
        })
        .collect();

    let mut depth_eur = Vec::with_capacity(4);
    for (idx, &level) in DEPTH_LEVELS.iter().enumerate() {
        let sorted_b = depth_bid
            .get(idx)
            .map(|v| sort_finite(v))
            .unwrap_or_default();
        let sorted_a = depth_ask
            .get(idx)
            .map(|v| sort_finite(v))
            .unwrap_or_default();
        depth_eur.push(DepthLevelSummary {
            level,
            bid_eur_p10: quantile_r7_sorted(&sorted_b, 0.10),
            bid_eur_p50: quantile_r7_sorted(&sorted_b, 0.50),
            bid_eur_p90: quantile_r7_sorted(&sorted_b, 0.90),
            ask_eur_p10: quantile_r7_sorted(&sorted_a, 0.10),
            ask_eur_p50: quantile_r7_sorted(&sorted_a, 0.50),
            ask_eur_p90: quantile_r7_sorted(&sorted_a, 0.90),
        });
    }

    let rules_summary = series.rules.as_ref().map(|r| PairRulesSummary {
        pair: r.pair.as_hyphenated(),
        base_step: r.base_step.to_canonical_string(),
        price_step: r.price_step.to_canonical_string(),
        quote_step: r.quote_step.to_canonical_string(),
        price_step_fallback: r.price_step_fallback,
        min_order_size: r.min_order_size.to_canonical_string(),
        min_order_size_quote: r.min_order_size_quote.to_canonical_string(),
        status: format!("{:?}", r.status),
    });

    let excluded_invalid_rate = if total_samples > 0 {
        let invalid = total_samples.saturating_sub(valid_samples);
        Some((invalid as f64) / (total_samples as f64))
    } else {
        None
    };

    BookStructureSummary {
        symbol: series.symbol.clone(),
        rules: rules_summary,
        total_samples,
        valid_samples,
        crossed_or_locked_count,
        zero_price_count,
        one_sided_or_empty_count,
        zero_volume_count,
        excluded_invalid_rate,
        spread_ticks: summarize_quantiles(&spread_ticks_all),
        spread_bps: summarize_quantiles(&spread_bps_all),
        spread_by_utc_hour,
        depth_eur,
        mean_order_count_bid_1: (oc_bid_cnt > 0).then(|| oc_bid_sum / (oc_bid_cnt as f64)),
        mean_order_count_ask_1: (oc_ask_cnt > 0).then(|| oc_ask_sum / (oc_ask_cnt as f64)),
    }
}

/// Volet 4 — Dynamique du mid-price & `VR(tau)` sur grille 1 s chevauchante (`REQ-DIA-006`).
fn compute_mid_dynamics(series: &PairSeries) -> MidDynamicsSummary {
    let valid_books: Vec<&CompactBookRow> = series
        .iter_by_tick()
        .filter(|b| b.is_valid() && b.mid_price().is_some())
        .collect();

    if valid_books.len() < 2 {
        return MidDynamicsSummary {
            symbol: series.symbol.clone(),
            grid_step_secs: 1,
            grid_points_total: 0,
            horizons: VR_HORIZONS_SECS
                .iter()
                .map(|&h| empty_mid_horizon(h, 0))
                .collect(),
        };
    }

    let Some(first) = valid_books.first() else {
        return empty_mid_dynamics(&series.symbol);
    };
    let Some(last) = valid_books.last() else {
        return empty_mid_dynamics(&series.symbol);
    };
    let t_start = first.t_tick_mono_us;
    let t_end = last.t_tick_mono_us;
    if t_end <= t_start {
        return empty_mid_dynamics(&series.symbol);
    }

    let step_us: u64 = 1_000_000;
    let n_grid_u64 = ((t_end - t_start) / step_us) + 1;
    if n_grid_u64 > MAX_VR_GRID_POINTS {
        return empty_mid_dynamics(&series.symbol);
    }
    let n_grid = n_grid_u64 as usize;

    let mut grid_mid: Vec<Option<f64>> = Vec::with_capacity(n_grid);
    let mut book_idx: usize = 0;
    for k in 0..n_grid {
        let g_t = t_start.saturating_add((k as u64).saturating_mul(step_us));
        while let Some(next_book) = valid_books.get(book_idx + 1) {
            if next_book.t_tick_mono_us <= g_t {
                book_idx += 1;
            } else {
                break;
            }
        }
        let mid_opt = valid_books.get(book_idx).and_then(|b| {
            if g_t.saturating_sub(b.t_tick_mono_us) <= STALE_THRESHOLD_US {
                b.mid_price()
            } else {
                None
            }
        });
        grid_mid.push(mid_opt);
    }

    // Marque tout pas de grille 1s (k-1 -> k) dont les données sont périmées OU qui intersecte un trou > 5000 ms
    let mut bad_step = vec![false; n_grid];
    for k in 1..n_grid {
        let ok = grid_mid.get(k - 1).copied().flatten().is_some()
            && grid_mid.get(k).copied().flatten().is_some();
        if !ok && let Some(slot) = bad_step.get_mut(k) {
            *slot = true;
        }
    }
    for pair in valid_books.windows(2) {
        if let (Some(prev), Some(cur)) = (pair.first(), pair.get(1))
            && cur.t_tick_mono_us.saturating_sub(prev.t_tick_mono_us) > STALE_THRESHOLD_US
        {
            let k_lo = ((prev.t_tick_mono_us.saturating_sub(t_start)) / step_us) as usize + 1;
            let k_hi = cur.t_tick_mono_us.saturating_sub(t_start).div_ceil(step_us) as usize;
            for k in k_lo..=k_hi.min(n_grid.saturating_sub(1)) {
                if let Some(slot) = bad_step.get_mut(k) {
                    *slot = true;
                }
            }
        }
    }

    let mut bad_prefix = Vec::with_capacity(n_grid);
    let mut acc_bad: u64 = 0;
    for &b in &bad_step {
        if b {
            acc_bad += 1;
        }
        bad_prefix.push(acc_bad);
    }

    let mut horizons = Vec::with_capacity(VR_HORIZONS_SECS.len());
    for &tau_secs in &VR_HORIZONS_SECS {
        let tau = tau_secs as usize;
        if tau >= n_grid {
            horizons.push(empty_mid_horizon(tau_secs, n_grid as u64));
            continue;
        }

        let mut r_tau_bps = Vec::new();
        let mut r_1_common_bps = Vec::new();
        let mut excluded: u64 = 0;
        let mut jumps_10: u64 = 0;
        let mut jumps_25: u64 = 0;

        for k in 0..(n_grid - tau) {
            let hole_free = bad_prefix
                .get(k + tau)
                .zip(bad_prefix.get(k))
                .is_some_and(|(&hi, &lo)| hi == lo);
            if !hole_free {
                excluded += 1;
                continue;
            }
            let (Some(m0), Some(m1), Some(mt)) = (
                grid_mid.get(k).copied().flatten(),
                grid_mid.get(k + 1).copied().flatten(),
                grid_mid.get(k + tau).copied().flatten(),
            ) else {
                excluded += 1;
                continue;
            };
            if m0 <= 0.0 || m1 <= 0.0 || mt <= 0.0 {
                excluded += 1;
                continue;
            }
            let ret_tau = (mt / m0).ln() * 10_000.0;
            let ret_1 = (m1 / m0).ln() * 10_000.0;
            if !ret_tau.is_finite() || !ret_1.is_finite() {
                excluded += 1;
                continue;
            }
            if ret_tau.abs() > 10.0 {
                jumps_10 += 1;
            }
            if ret_tau.abs() > 25.0 {
                jumps_25 += 1;
            }
            r_tau_bps.push(ret_tau);
            r_1_common_bps.push(ret_1);
        }

        let sorted_r = sort_finite(&r_tau_bps);
        let count = sorted_r.len() as u64;
        let mean_std = mean_and_sample_std(&r_tau_bps);

        let variance_ratio = match (
            mean_and_sample_var(&r_tau_bps),
            mean_and_sample_var(&r_1_common_bps),
        ) {
            (Some((_, var_tau)), Some((_, var_1))) if var_1 > 0.0 => {
                let vr = var_tau / ((tau_secs as f64) * var_1);
                vr.is_finite().then_some(vr)
            }
            _ => None,
        };

        horizons.push(MidHorizonSummary {
            horizon_secs: tau_secs,
            count,
            excluded_stale_or_hole: excluded,
            mean_bps: mean_std.map(|(m, _)| m),
            std_bps: mean_std.map(|(_, s)| s),
            p1_bps: quantile_r7_sorted(&sorted_r, 0.01),
            p5_bps: quantile_r7_sorted(&sorted_r, 0.05),
            p50_bps: quantile_r7_sorted(&sorted_r, 0.50),
            p95_bps: quantile_r7_sorted(&sorted_r, 0.95),
            p99_bps: quantile_r7_sorted(&sorted_r, 0.99),
            jumps_gt_10bps_count: jumps_10,
            jumps_gt_10bps_rate: (count > 0).then(|| (jumps_10 as f64) / (count as f64)),
            jumps_gt_25bps_count: jumps_25,
            jumps_gt_25bps_rate: (count > 0).then(|| (jumps_25 as f64) / (count as f64)),
            variance_ratio,
        });
    }

    MidDynamicsSummary {
        symbol: series.symbol.clone(),
        grid_step_secs: 1,
        grid_points_total: n_grid as u64,
        horizons,
    }
}

fn empty_mid_dynamics(symbol: &str) -> MidDynamicsSummary {
    MidDynamicsSummary {
        symbol: symbol.to_string(),
        grid_step_secs: 1,
        grid_points_total: 0,
        horizons: VR_HORIZONS_SECS
            .iter()
            .map(|&h| empty_mid_horizon(h, 0))
            .collect(),
    }
}

fn empty_mid_horizon(horizon_secs: u64, excluded: u64) -> MidHorizonSummary {
    MidHorizonSummary {
        horizon_secs,
        count: 0,
        excluded_stale_or_hole: excluded,
        mean_bps: None,
        std_bps: None,
        p1_bps: None,
        p5_bps: None,
        p50_bps: None,
        p95_bps: None,
        p99_bps: None,
        jumps_gt_10bps_count: 0,
        jumps_gt_10bps_rate: None,
        jumps_gt_25bps_count: 0,
        jumps_gt_25bps_rate: None,
        variance_ratio: None,
    }
}

/// Volet 5 — Flux de trades, taille EUR & autocorrélation du signe (`REQ-DIA-007`).
fn compute_trade_flow(session: &IngestedSession, series: &PairSeries) -> TradeFlowSummary {
    let total_trades = series.trades.len() as u64;
    let mut unknown_side_count: u64 = 0;
    let mut sizes_eur = Vec::with_capacity(series.trades.len());
    let mut signs = Vec::new();
    let mut counts_by_hour: BTreeMap<u8, u64> = BTreeMap::new();

    for t in &series.trades {
        let eur = t.price * t.quantity;
        if eur.is_finite() {
            sizes_eur.push(eur);
        }
        let utc_hour = ((t.timestamp / 3_600_000) % 24) as u8;
        *counts_by_hour.entry(utc_hour).or_insert(0) += 1;

        match t.sign_f64() {
            Some(s) => signs.push(s),
            None => unknown_side_count += 1,
        }
    }

    let sorted_sizes = sort_finite(&sizes_eur);
    let size_eur_median = quantile_r7_sorted(&sorted_sizes, 0.50);
    let size_eur_p95 = quantile_r7_sorted(&sorted_sizes, 0.95);

    let (span_start_ms, span_end_ms) =
        match (session.meta.started_epoch_ms, session.meta.ended_epoch_ms) {
            (Some(s), Some(e)) if e > s => (Some(s), Some(e)),
            _ => match (series.trades.first(), series.trades.last()) {
                (Some(a), Some(b)) if b.timestamp > a.timestamp => {
                    (Some(a.timestamp), Some(b.timestamp))
                }
                _ => (None, None),
            },
        };

    let observed_duration_mins = match (span_start_ms, span_end_ms) {
        (Some(s), Some(e)) if e > s => Some(((e - s) as f64) / 60_000.0),
        _ => None,
    };

    let trades_per_min_global = observed_duration_mins
        .filter(|&m| m > 0.0)
        .map(|m| (total_trades as f64) / m);

    let mut mins_by_hour: BTreeMap<u8, f64> = BTreeMap::new();
    if let (Some(s), Some(e)) = (span_start_ms, span_end_ms)
        && e > s
    {
        let mut h_bucket = s / 3_600_000;
        let end_bucket = e / 3_600_000;
        while h_bucket <= end_bucket {
            let b_start = h_bucket.saturating_mul(3_600_000);
            let b_end = b_start.saturating_add(3_600_000);
            let ov_start = s.max(b_start);
            let ov_end = e.min(b_end);
            if ov_end > ov_start {
                let utc_h = (h_bucket % 24) as u8;
                let mins = ((ov_end - ov_start) as f64) / 60_000.0;
                *mins_by_hour.entry(utc_h).or_insert(0.0) += mins;
            }
            h_bucket += 1;
        }
    }

    let mut all_hours: BTreeMap<u8, (u64, f64)> = BTreeMap::new();
    for (&h, &cnt) in &counts_by_hour {
        all_hours.entry(h).or_insert((0, 0.0)).0 = cnt;
    }
    for (&h, &mins) in &mins_by_hour {
        all_hours.entry(h).or_insert((0, 0.0)).1 = mins;
    }

    let trades_per_min_by_utc_hour = all_hours
        .into_iter()
        .map(
            |(utc_hour, (trade_count, observed_minutes))| HourlyTradeIntensity {
                utc_hour,
                trade_count,
                observed_minutes,
                trades_per_min: (observed_minutes > 0.0)
                    .then(|| (trade_count as f64) / observed_minutes),
            },
        )
        .collect();

    let sign_acf = ACF_LAGS
        .iter()
        .map(|&lag| {
            let n = signs.len();
            if n <= lag || n - lag < 2 {
                return TradeAcfRow {
                    lag,
                    pairs_count: 0,
                    acf: None,
                };
            }
            let pairs_count = (n - lag) as u64;
            let acf = match (signs.get(..(n - lag)), signs.get(lag..)) {
                (Some(a), Some(b)) => pearson_corr(a, b),
                _ => None,
            };
            TradeAcfRow {
                lag,
                pairs_count,
                acf,
            }
        })
        .collect();

    TradeFlowSummary {
        symbol: series.symbol.clone(),
        total_trades,
        invalid_trade_samples: series.invalid_trade_samples,
        unknown_side_count,
        unknown_side_share: (total_trades > 0)
            .then(|| (unknown_side_count as f64) / (total_trades as f64)),
        signed_trades_count: signs.len() as u64,
        observed_duration_mins,
        trades_per_min_global,
        trades_per_min_by_utc_hour,
        size_eur_median,
        size_eur_p95,
        sign_acf,
    }
}

/// Volet 7 — Prédictibilité locale de `OBI_L` (`L = 1, 5`) par déciles R-7 (`REQ-DIA-009`).
fn compute_obi_predictability(series: &PairSeries) -> ObiPredictabilitySummary {
    let valid_books: Vec<&CompactBookRow> = series
        .iter_by_tick()
        .filter(|b| b.is_valid() && b.mid_price().is_some())
        .collect();

    let mut levels = Vec::with_capacity(2);
    for level in [1usize, 5usize] {
        let mut obs: Vec<(u64, f64, f64)> = Vec::new();
        let mut excluded_zero_or_invalid: u64 = 0;

        for row in series.iter_by_tick() {
            if !row.is_valid() || row.is_zero_volume() {
                excluded_zero_or_invalid += 1;
                continue;
            }
            let obi_f64 = match level {
                1 => f64::from(row.obi_1),
                _ => f64::from(row.obi_5),
            };
            let Some(mid) = row.mid_price() else {
                excluded_zero_or_invalid += 1;
                continue;
            };
            if !obi_f64.is_finite() {
                excluded_zero_or_invalid += 1;
                continue;
            }
            obs.push((row.t_tick_mono_us, mid, obi_f64));
        }

        let obi_vals: Vec<f64> = obs.iter().map(|&(_, _, o)| o).collect();
        let sorted_obi = sort_finite(&obi_vals);
        let cuts: Vec<f64> = (1..=9)
            .filter_map(|q| quantile_r7_sorted(&sorted_obi, (q as f64) / 10.0))
            .collect();

        let mut horizons = Vec::with_capacity(OBI_HORIZONS_SECS.len());
        for &tau_secs in &OBI_HORIZONS_SECS {
            let tau_us = tau_secs.saturating_mul(1_000_000);
            let mut counts = [0_u64; 10];
            let mut sums = [0.0_f64; 10];
            let mut excluded_stale: u64 = 0;
            let mut total_valid_obs: u64 = 0;

            for &(t_i, mid_i, obi_val) in &obs {
                let target_t = t_i.saturating_add(tau_us);
                let pos = valid_books.partition_point(|b| b.t_tick_mono_us <= target_t);
                if pos == 0 {
                    excluded_stale += 1;
                    continue;
                }
                let Some(post) = valid_books.get(pos - 1) else {
                    excluded_stale += 1;
                    continue;
                };
                if target_t.saturating_sub(post.t_tick_mono_us) > STALE_THRESHOLD_US {
                    excluded_stale += 1;
                    continue;
                }
                let Some(mid_post) = post.mid_price() else {
                    excluded_stale += 1;
                    continue;
                };
                let dm_bps = ((mid_post - mid_i) / mid_i) * 10_000.0;
                if !dm_bps.is_finite() {
                    excluded_stale += 1;
                    continue;
                }
                let bin = if cuts.len() == 9 {
                    cuts.iter().position(|&c| obi_val <= c).unwrap_or(9)
                } else {
                    0
                };
                if let (Some(c_slot), Some(s_slot)) = (counts.get_mut(bin), sums.get_mut(bin)) {
                    *c_slot += 1;
                    *s_slot += dm_bps;
                    total_valid_obs += 1;
                }
            }

            let deciles = (0..10)
                .map(|idx| {
                    let count = counts.get(idx).copied().unwrap_or(0);
                    let sum = sums.get(idx).copied().unwrap_or(0.0);
                    ObiDecileRow {
                        decile: (idx + 1) as u8,
                        count,
                        mean_dm_bps: (count > 0).then(|| sum / (count as f64)),
                    }
                })
                .collect();

            horizons.push(ObiHorizonResult {
                horizon_secs: tau_secs,
                total_valid_obs,
                excluded_stale,
                deciles,
            });
        }

        levels.push(ObiLevelAnalysis {
            level,
            total_obi_samples: obs.len() as u64,
            excluded_zero_volume_or_invalid: excluded_zero_or_invalid,
            decile_cuts: cuts,
            horizons,
        });
    }

    ObiPredictabilitySummary {
        symbol: series.symbol.clone(),
        levels,
    }
}
