//! Volet 8 — Couplage inter-paires *lead-lag*, Hayashi-Yoshida décalé O(N_A+N_B) et réaction post-leader (`REQ-DIA-010`, `REQ-DIA-011`).

use std::collections::BTreeMap;
use std::fmt;

use domain::TradingPair;
use serde::Serialize;

use crate::ingest::{CompactBookRow, IngestedSession};
use crate::microstructure::{PairSeries, STALE_THRESHOLD_US};
use crate::stats::{pearson_corr, quantile_r7_sorted, sort_finite};

pub const SYNC_LAGS_MS: [i64; 11] = [
    -5000, -2000, -1000, -500, -200, 0, 200, 500, 1000, 2000, 5000,
];
pub const REACTION_HORIZONS_MS: [u64; 5] = [200, 500, 1000, 2000, 5000];
pub const TRIGGER_THRESHOLDS_BPS: [f64; 2] = [5.0, 10.0];
pub const DECLUSTER_US: u64 = 1_000_000;
pub const MAKER_FEE_BPS: f64 = 0.0;
pub const TAKER_FEE_BPS: f64 = 9.0;
const MAX_SYNC_GRID_POINTS: u64 = 2_000_000;

/// Erreur de résolution du symbole leader (`--leader-symbol`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LeadLagError {
    UnknownLeaderSymbol(String),
}

impl fmt::Display for LeadLagError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnknownLeaderSymbol(sym) => {
                write!(
                    f,
                    "--leader-symbol '{sym}' was not observed in session feeds"
                )
            }
        }
    }
}

impl std::error::Error for LeadLagError {}

/// Corrélation croisée synchrone au décalage `delta_ms` (`delta > 0 <=> A mène B`).
#[derive(Debug, Clone, Serialize)]
pub struct SyncCrossCorrRow {
    pub delta_ms: i64,
    pub pairs_count: u64,
    pub corr: Option<f64>,
}

/// Estimateur asynchrone de Hayashi-Yoshida décalé (`delta > 0 <=> A mène B`).
#[derive(Debug, Clone, Serialize)]
pub struct HayashiYoshidaRow {
    pub delta_ms: i64,
    pub corr_hy: Option<f64>,
    pub out_of_unit_bounds: bool,
}

/// Couplage pour une paire ordonnée `(A, B)`.
#[derive(Debug, Clone, Serialize)]
pub struct PairLeadLagSummary {
    pub symbol_a: String,
    pub symbol_b: String,
    pub sync_grid_step_ms: u64,
    pub hy_intervals_a: u64,
    pub hy_intervals_b: u64,
    pub sync_cross_corr: Vec<SyncCrossCorrRow>,
    pub hayashi_yoshida: Vec<HayashiYoshidaRow>,
}

/// Réaction post-leader signée à l'horizon `tau_ms` pour un suiveur `B`.
#[derive(Debug, Clone, Serialize)]
pub struct PostLeaderHorizonRow {
    pub horizon_ms: u64,
    pub valid_count: u64,
    pub excluded_stale: u64,
    pub mean_bps: Option<f64>,
    pub median_bps: Option<f64>,
    pub p75_bps: Option<f64>,
    pub half_spread_median_bps: Option<f64>,
    pub half_spread_mean_bps: Option<f64>,
    pub maker_fee_bps: f64,
    pub taker_fee_bps: f64,
    pub p75_minus_half_spread_bps: Option<f64>,
    pub p75_minus_taker_total_bps: Option<f64>,
}

/// Réaction post-leader pour un couple `(follower_symbol, threshold_bps)`.
#[derive(Debug, Clone, Serialize)]
pub struct PostLeaderReactionSummary {
    pub follower_symbol: String,
    pub threshold_bps: f64,
    pub triggers_total: u64,
    pub excluded_stale_t0: u64,
    pub horizons: Vec<PostLeaderHorizonRow>,
}

/// Rapport complet du Volet 8 (`REQ-DIA-010`).
#[derive(Debug, Clone, Serialize)]
pub struct LeadLagReport {
    pub leader_symbol: Option<String>,
    pub sync_grid_step_ms: u64,
    pub ordered_pairs: Vec<PairLeadLagSummary>,
    pub post_leader_reactions: Vec<PostLeaderReactionSummary>,
}

#[derive(Debug, Clone, Copy)]
struct HyInterval {
    start_us: i128,
    end_us: i128,
    ret: f64,
}

struct PairPrep<'a> {
    symbol: &'a str,
    valid_by_tick: Vec<&'a CompactBookRow>,
    valid_by_recv: Vec<&'a CompactBookRow>,
    hy_intervals: Vec<HyInterval>,
    hy_sum_sq: f64,
    half_spread_median_bps: Option<f64>,
    half_spread_mean_bps: Option<f64>,
}

/// Résout le symbole leader (`--leader-symbol` ou 1er flux de `SessionStart`).
pub fn resolve_leader_symbol(
    session: &IngestedSession,
    pair_series: &BTreeMap<String, PairSeries>,
    cli_leader: Option<&TradingPair>,
) -> Result<Option<String>, LeadLagError> {
    if let Some(pair) = cli_leader {
        let key = pair.as_hyphenated();
        let in_session = pair_series.contains_key(&key)
            || session
                .meta
                .session_feed_order
                .iter()
                .any(|(_, sym)| sym.as_hyphenated() == key);
        if !in_session {
            return Err(LeadLagError::UnknownLeaderSymbol(key));
        }
        return Ok(Some(key));
    }

    for (_lbl, sym) in &session.meta.session_feed_order {
        let key = sym.as_hyphenated();
        if pair_series.contains_key(&key) {
            return Ok(Some(key));
        }
    }

    Ok(pair_series.keys().next().cloned())
}

/// Calcule le Volet 8 complet (`REQ-DIA-010`).
pub fn compute_leadlag_report(
    session: &IngestedSession,
    pair_series: &BTreeMap<String, PairSeries>,
    cli_leader: Option<&TradingPair>,
) -> Result<LeadLagReport, LeadLagError> {
    let leader_symbol = resolve_leader_symbol(session, pair_series, cli_leader)?;
    let grid_ms = session.meta.book_interval_ms.max(1);

    let prepped: Vec<PairPrep<'_>> = pair_series.values().map(prepare_pair).collect();

    let sync_returns_by_pair = build_sync_grid_returns(&prepped, grid_ms);

    let mut ordered_pairs = Vec::new();
    for (idx_a, pa) in prepped.iter().enumerate() {
        for (idx_b, pb) in prepped.iter().enumerate() {
            if idx_a == idx_b {
                continue;
            }
            let sync_cross_corr = match (
                sync_returns_by_pair.get(idx_a),
                sync_returns_by_pair.get(idx_b),
            ) {
                (Some(ra), Some(rb)) => compute_sync_cross_corr(ra, rb, grid_ms),
                _ => SYNC_LAGS_MS
                    .iter()
                    .map(|&delta_ms| SyncCrossCorrRow {
                        delta_ms,
                        pairs_count: 0,
                        corr: None,
                    })
                    .collect(),
            };
            let hayashi_yoshida = compute_hy_shifted(pa, pb);
            ordered_pairs.push(PairLeadLagSummary {
                symbol_a: pa.symbol.to_string(),
                symbol_b: pb.symbol.to_string(),
                sync_grid_step_ms: grid_ms,
                hy_intervals_a: pa.hy_intervals.len() as u64,
                hy_intervals_b: pb.hy_intervals.len() as u64,
                sync_cross_corr,
                hayashi_yoshida,
            });
        }
    }

    let post_leader_reactions = match leader_symbol.as_deref() {
        Some(leader_sym) => {
            if let Some(leader_prep) = prepped.iter().find(|p| p.symbol == leader_sym) {
                compute_post_leader_reactions(leader_prep, &prepped)
            } else {
                Vec::new()
            }
        }
        None => Vec::new(),
    };

    Ok(LeadLagReport {
        leader_symbol,
        sync_grid_step_ms: grid_ms,
        ordered_pairs,
        post_leader_reactions,
    })
}

fn prepare_pair<'a>(series: &'a PairSeries) -> PairPrep<'a> {
    let valid_by_tick: Vec<&'a CompactBookRow> = series
        .iter_by_tick()
        .filter(|b| b.is_valid() && b.mid_price().is_some())
        .collect();
    let valid_by_recv: Vec<&'a CompactBookRow> = series
        .iter_by_recv()
        .filter(|b| b.is_valid() && b.mid_price().is_some())
        .collect();

    let mut hy_intervals = Vec::new();
    let mut hy_sum_sq = 0.0_f64;
    for win in valid_by_recv.windows(2) {
        if let (Some(prev), Some(cur)) = (win.first(), win.get(1))
            && cur.t_recv_mono_us > prev.t_recv_mono_us
            && cur.t_recv_mono_us.saturating_sub(prev.t_recv_mono_us) <= STALE_THRESHOLD_US
            && let (Some(m0), Some(m1)) = (prev.mid_price(), cur.mid_price())
        {
            let ret = (m1 / m0).ln();
            if ret.is_finite() {
                hy_sum_sq += ret * ret;
                hy_intervals.push(HyInterval {
                    start_us: prev.t_recv_mono_us as i128,
                    end_us: cur.t_recv_mono_us as i128,
                    ret,
                });
            }
        }
    }

    let half_spreads: Vec<f64> = valid_by_recv
        .iter()
        .filter_map(|b| b.spread_bps().map(|s| 0.5 * s))
        .collect();
    let sorted_hs = sort_finite(&half_spreads);
    let half_spread_median_bps = quantile_r7_sorted(&sorted_hs, 0.50);
    let half_spread_mean_bps = if sorted_hs.is_empty() {
        None
    } else {
        let m = sorted_hs.iter().sum::<f64>() / (sorted_hs.len() as f64);
        m.is_finite().then_some(m)
    };

    PairPrep {
        symbol: &series.symbol,
        valid_by_tick,
        valid_by_recv,
        hy_intervals,
        hy_sum_sq,
        half_spread_median_bps,
        half_spread_mean_bps,
    }
}

fn build_sync_grid_returns(prepped: &[PairPrep<'_>], grid_ms: u64) -> Vec<Vec<f64>> {
    let mut t_min: Option<u64> = None;
    let mut t_max: Option<u64> = None;
    for p in prepped {
        if let Some(first) = p.valid_by_tick.first() {
            t_min = Some(t_min.map_or(first.t_tick_mono_us, |m| m.min(first.t_tick_mono_us)));
        }
        if let Some(last) = p.valid_by_tick.last() {
            t_max = Some(t_max.map_or(last.t_tick_mono_us, |m| m.max(last.t_tick_mono_us)));
        }
    }

    let (Some(start), Some(end)) = (t_min, t_max) else {
        return vec![Vec::new(); prepped.len()];
    };
    let step_us = grid_ms.saturating_mul(1000).max(1);
    if end <= start {
        return vec![Vec::new(); prepped.len()];
    }
    let n_grid_u64 = ((end - start) / step_us) + 1;
    if n_grid_u64 > MAX_SYNC_GRID_POINTS {
        return vec![Vec::new(); prepped.len()];
    }
    let n_grid = n_grid_u64 as usize;

    let mut out = Vec::with_capacity(prepped.len());
    for p in prepped {
        let mut rets = vec![f64::NAN; n_grid];
        if p.valid_by_tick.len() < 2 {
            out.push(rets);
            continue;
        }
        let mut idx = 0usize;
        let mut prev_mid: Option<f64> = None;
        for (k, slot) in rets.iter_mut().enumerate() {
            let g_t = start.saturating_add((k as u64).saturating_mul(step_us));
            while let Some(next_b) = p.valid_by_tick.get(idx + 1) {
                if next_b.t_tick_mono_us <= g_t {
                    idx += 1;
                } else {
                    break;
                }
            }
            let cur_mid = p.valid_by_tick.get(idx).and_then(|b| {
                if b.t_tick_mono_us <= g_t
                    && g_t.saturating_sub(b.t_tick_mono_us) <= STALE_THRESHOLD_US
                {
                    b.mid_price()
                } else {
                    None
                }
            });
            if let (Some(m0), Some(m1)) = (prev_mid, cur_mid)
                && m0 > 0.0
                && m1 > 0.0
            {
                let r = (m1 / m0).ln();
                if r.is_finite() {
                    *slot = r;
                }
            }
            prev_mid = cur_mid;
        }
        out.push(rets);
    }
    out
}

fn compute_sync_cross_corr(ra: &[f64], rb: &[f64], grid_ms: u64) -> Vec<SyncCrossCorrRow> {
    let grid_ms_i64 = i64::try_from(grid_ms).unwrap_or(i64::MAX);
    let mut rows = Vec::with_capacity(SYNC_LAGS_MS.len());

    for &delta_ms in &SYNC_LAGS_MS {
        if grid_ms_i64 <= 0 || delta_ms % grid_ms_i64 != 0 {
            rows.push(SyncCrossCorrRow {
                delta_ms,
                pairs_count: 0,
                corr: None,
            });
            continue;
        }
        let shift = delta_ms / grid_ms_i64;
        let mut xs = Vec::new();
        let mut ys = Vec::new();

        for (k, &xa) in ra.iter().enumerate() {
            if !xa.is_finite() {
                continue;
            }
            let target_k = if shift >= 0 {
                k.checked_add(shift as usize)
            } else {
                k.checked_sub((-shift) as usize)
            };
            if let Some(tk) = target_k
                && let Some(&yb) = rb.get(tk)
                && yb.is_finite()
            {
                xs.push(xa);
                ys.push(yb);
            }
        }

        let pairs_count = xs.len() as u64;
        let corr = pearson_corr(&xs, &ys);
        rows.push(SyncCrossCorrRow {
            delta_ms,
            pairs_count,
            corr,
        });
    }

    rows
}

/// Estimateur Hayashi-Yoshida décalé en $O(N_A + N_B)$ deux pointeurs (`REQ-DIA-010`).
fn compute_hy_shifted(pa: &PairPrep<'_>, pb: &PairPrep<'_>) -> Vec<HayashiYoshidaRow> {
    let valid_denom = pa.hy_intervals.len() >= 2
        && pb.hy_intervals.len() >= 2
        && pa.hy_sum_sq > 0.0
        && pb.hy_sum_sq > 0.0;
    let denom = (pa.hy_sum_sq * pb.hy_sum_sq).sqrt();

    let mut rows = Vec::with_capacity(SYNC_LAGS_MS.len());
    for &delta_ms in &SYNC_LAGS_MS {
        if !valid_denom || !denom.is_finite() || denom <= 0.0 {
            rows.push(HayashiYoshidaRow {
                delta_ms,
                corr_hy: None,
                out_of_unit_bounds: false,
            });
            continue;
        }

        let delta_us = (delta_ms as i128) * 1000;
        let mut j_start = 0usize;
        let mut num = 0.0_f64;

        for a in &pa.hy_intervals {
            while let Some(b_skip) = pb.hy_intervals.get(j_start) {
                if (b_skip.end_us - delta_us) <= a.start_us {
                    j_start += 1;
                } else {
                    break;
                }
            }
            let mut j = j_start;
            while let Some(b_cur) = pb.hy_intervals.get(j) {
                if (b_cur.start_us - delta_us) < a.end_us {
                    num += a.ret * b_cur.ret;
                    j += 1;
                } else {
                    break;
                }
            }
        }

        let rho = num / denom;
        if rho.is_finite() {
            rows.push(HayashiYoshidaRow {
                delta_ms,
                corr_hy: Some(rho),
                out_of_unit_bounds: rho.abs() > 1.0,
            });
        } else {
            rows.push(HayashiYoshidaRow {
                delta_ms,
                corr_hy: None,
                out_of_unit_bounds: false,
            });
        }
    }

    rows
}

fn lookup_previous_tick<'a>(
    books: &[&'a CompactBookRow],
    target_mono_us: u64,
) -> Option<&'a CompactBookRow> {
    let pos = books.partition_point(|b| b.t_recv_mono_us <= target_mono_us);
    if pos == 0 {
        return None;
    }
    let row = books.get(pos - 1).copied()?;
    if target_mono_us.saturating_sub(row.t_recv_mono_us) <= STALE_THRESHOLD_US {
        Some(row)
    } else {
        None
    }
}

fn compute_post_leader_reactions(
    leader: &PairPrep<'_>,
    all_pairs: &[PairPrep<'_>],
) -> Vec<PostLeaderReactionSummary> {
    let mut out = Vec::new();

    let mut triggers_by_thresh: Vec<(f64, Vec<(u64, f64)>)> = Vec::with_capacity(2);
    for &thresh_bps in &TRIGGER_THRESHOLDS_BPS {
        let mut triggers = Vec::new();
        let mut last_trigger_us: Option<u64> = None;

        for &row in &leader.valid_by_recv {
            let t0 = row.t_recv_mono_us;
            if t0 < 1_000_000 {
                continue;
            }
            let Some(mid_t0) = row.mid_price() else {
                continue;
            };
            let Some(past_row) = lookup_previous_tick(&leader.valid_by_recv, t0 - 1_000_000) else {
                continue;
            };
            let Some(mid_past) = past_row.mid_price() else {
                continue;
            };
            let r_past_bps = (mid_t0 / mid_past).ln() * 10_000.0;
            if !r_past_bps.is_finite() || r_past_bps.abs() <= thresh_bps {
                continue;
            }
            if last_trigger_us.is_some_and(|prev| t0.saturating_sub(prev) < DECLUSTER_US) {
                continue;
            }
            let sign = if r_past_bps > 0.0 { 1.0 } else { -1.0 };
            triggers.push((t0, sign));
            last_trigger_us = Some(t0);
        }
        triggers_by_thresh.push((thresh_bps, triggers));
    }

    for follower in all_pairs {
        if follower.symbol == leader.symbol {
            continue;
        }
        for (thresh_bps, triggers) in &triggers_by_thresh {
            let triggers_total = triggers.len() as u64;
            let mut excluded_stale_t0: u64 = 0;
            let mut vals_by_tau: Vec<Vec<f64>> = vec![Vec::new(); REACTION_HORIZONS_MS.len()];
            let mut stale_by_tau: Vec<u64> = vec![0; REACTION_HORIZONS_MS.len()];

            for &(t0, sign) in triggers {
                let Some(b0) = lookup_previous_tick(&follower.valid_by_recv, t0) else {
                    excluded_stale_t0 += 1;
                    continue;
                };
                let Some(m0) = b0.mid_price() else {
                    excluded_stale_t0 += 1;
                    continue;
                };

                for (h_idx, &tau_ms) in REACTION_HORIZONS_MS.iter().enumerate() {
                    let target = t0.saturating_add(tau_ms.saturating_mul(1000));
                    let Some(bt) = lookup_previous_tick(&follower.valid_by_recv, target) else {
                        if let Some(s) = stale_by_tau.get_mut(h_idx) {
                            *s += 1;
                        }
                        continue;
                    };
                    let Some(mt) = bt.mid_price() else {
                        if let Some(s) = stale_by_tau.get_mut(h_idx) {
                            *s += 1;
                        }
                        continue;
                    };
                    let reaction_bps = sign * (mt / m0).ln() * 10_000.0;
                    if reaction_bps.is_finite()
                        && let Some(vec_slot) = vals_by_tau.get_mut(h_idx)
                    {
                        vec_slot.push(reaction_bps);
                    }
                }
            }

            let horizons = REACTION_HORIZONS_MS
                .iter()
                .enumerate()
                .map(|(h_idx, &tau_ms)| {
                    let vals = vals_by_tau.get(h_idx).map(Vec::as_slice).unwrap_or(&[]);
                    let sorted = sort_finite(vals);
                    let valid_count = sorted.len() as u64;
                    let mean_bps = if sorted.is_empty() {
                        None
                    } else {
                        let m = sorted.iter().sum::<f64>() / (sorted.len() as f64);
                        m.is_finite().then_some(m)
                    };
                    let median_bps = quantile_r7_sorted(&sorted, 0.50);
                    let p75_bps = quantile_r7_sorted(&sorted, 0.75);

                    let p75_minus_half_spread_bps = match (p75_bps, follower.half_spread_median_bps)
                    {
                        (Some(p75), Some(hs)) => Some(p75 - hs),
                        _ => None,
                    };
                    let p75_minus_taker_total_bps = match (p75_bps, follower.half_spread_median_bps)
                    {
                        (Some(p75), Some(hs)) => Some(p75 - (hs + TAKER_FEE_BPS)),
                        _ => None,
                    };

                    PostLeaderHorizonRow {
                        horizon_ms: tau_ms,
                        valid_count,
                        excluded_stale: stale_by_tau.get(h_idx).copied().unwrap_or(0),
                        mean_bps,
                        median_bps,
                        p75_bps,
                        half_spread_median_bps: follower.half_spread_median_bps,
                        half_spread_mean_bps: follower.half_spread_mean_bps,
                        maker_fee_bps: MAKER_FEE_BPS,
                        taker_fee_bps: TAKER_FEE_BPS,
                        p75_minus_half_spread_bps,
                        p75_minus_taker_total_bps,
                    }
                })
                .collect();

            out.push(PostLeaderReactionSummary {
                follower_symbol: follower.symbol.to_string(),
                threshold_bps: *thresh_bps,
                triggers_total,
                excluded_stale_t0,
                horizons,
            });
        }
    }

    out
}
