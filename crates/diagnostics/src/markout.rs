//! Volet 6 — Proxy factuel de markout passif, alignement horloge / uncalibrated & bootstrap 10 s (`REQ-DIA-008`, `REQ-DIA-011`).

use std::collections::BTreeMap;

use serde::Serialize;

use crate::clock::{ClockAnalysis, ClockCalibration, sample_mid_epoch_ms};
use crate::ingest::{IngestedSession, NtpJumpSpan};
use crate::microstructure::PairSeries;
use crate::stats::{
    SplitMix64, TransportReport, block_bootstrap_ci_mean, quantile_r7_sorted, sort_finite,
};

pub const MARKOUT_HORIZONS_SECS: [u64; 5] = [1, 5, 15, 60, 300];
pub const MARKOUT_STALE_MS: f64 = 5_000.0;
pub const MIN_CLOCK_EPSILON_MS: f64 = 50.0;
pub const BOOTSTRAP_BLOCK_MS: u64 = 10_000;

/// Statistiques agrégées d'une strate de markout à un horizon donné (`REQ-DIA-008`).
#[derive(Debug, Clone, Serialize)]
pub struct MarkoutStratumStats {
    pub stratum: String,
    pub count: u64,
    pub n_blocks: usize,
    pub mean_bps: Option<f64>,
    pub median_bps: Option<f64>,
    pub ci_95_bps: Option<[f64; 2]>,
}

/// Résultats markout pour un horizon τ (global + stratifications taille / spread / OBI).
#[derive(Debug, Clone, Serialize)]
pub struct MarkoutHorizonSummary {
    pub horizon_secs: u64,
    pub excluded_stale_post_trade: u64,
    pub excluded_ntp_jump: u64,
    pub overall: MarkoutStratumStats,
    pub by_size_eur: Vec<MarkoutStratumStats>,
    pub by_spread_regime: Vec<MarkoutStratumStats>,
    pub by_obi_decile: Vec<MarkoutStratumStats>,
}

/// Volet 6 pour une paire observée (`REQ-DIA-008`).
#[derive(Debug, Clone, Serialize)]
pub struct PairMarkoutSummary {
    pub symbol: String,
    pub clock_alignment: String,
    pub warning: Option<String>,
    pub epsilon_floor_ms: f64,
    pub total_trades: u64,
    pub excluded_unknown_side: u64,
    pub excluded_no_pre_trade_book: u64,
    pub obi_decile_cuts: Vec<f64>,
    pub horizons: Vec<MarkoutHorizonSummary>,
}

/// Rapport complet du Volet 6 (`REQ-DIA-008`).
#[derive(Debug, Clone, Serialize)]
pub struct MarkoutReport {
    pub seed: u64,
    pub block_size_ms: u64,
    pub bootstrap_resamples: usize,
    pub min_blocks_for_ci: usize,
    pub pairs: Vec<PairMarkoutSummary>,
}

#[derive(Debug, Clone, Copy)]
struct AlignedBook {
    aligned_epoch_ms: f64,
    venue_ts_ms: u64,
    has_venue_ts: bool,
    t_recv_mono_us: u64,
    mid_price: f64,
    best_bid: f64,
    best_ask: f64,
    obi_1: f64,
    zero_volume: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum SizeBucket {
    Small,
    Medium,
    Large,
}

impl SizeBucket {
    fn from_eur(eur: f64) -> Self {
        if eur < 100.0 {
            Self::Small
        } else if eur < 1000.0 {
            Self::Medium
        } else {
            Self::Large
        }
    }

    const fn label(self) -> &'static str {
        match self {
            Self::Small => "small_lt_100",
            Self::Medium => "medium_100_1000",
            Self::Large => "large_ge_1000",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum SpreadBucket {
    OneTick,
    MultiTicks,
}

impl SpreadBucket {
    const fn label(self) -> &'static str {
        match self {
            Self::OneTick => "1_tick",
            Self::MultiTicks => "multi_ticks",
        }
    }
}

#[derive(Default)]
struct StratumAccumulator {
    values: Vec<f64>,
    blocks: BTreeMap<u64, (usize, f64)>,
}

impl StratumAccumulator {
    fn push(&mut self, block_id: u64, val: f64) {
        self.values.push(val);
        let entry = self.blocks.entry(block_id).or_insert((0, 0.0));
        entry.0 += 1;
        entry.1 += val;
    }

    fn finalize(&self, name: &str, rng: &mut SplitMix64) -> MarkoutStratumStats {
        let count = self.values.len() as u64;
        let block_vec: Vec<(usize, f64)> = self.blocks.values().copied().collect();
        let n_blocks = block_vec.len();
        let sorted = sort_finite(&self.values);
        let mean_bps = if sorted.is_empty() {
            None
        } else {
            let m = sorted.iter().sum::<f64>() / (sorted.len() as f64);
            m.is_finite().then_some(m)
        };
        let median_bps = quantile_r7_sorted(&sorted, 0.50);
        let ci_95_bps = block_bootstrap_ci_mean(&block_vec, rng);

        MarkoutStratumStats {
            stratum: name.to_string(),
            count,
            n_blocks,
            mean_bps,
            median_bps,
            ci_95_bps,
        }
    }
}

/// Calcule le Volet 6 pour toutes les paires observées (`REQ-DIA-008`).
pub fn compute_markout_report(
    session: &IngestedSession,
    pair_series: &BTreeMap<String, PairSeries>,
    clock_analysis: &ClockAnalysis,
    transport_report: &TransportReport,
    seed: u64,
) -> MarkoutReport {
    let mut rng = SplitMix64::new(seed);
    let mut pairs_out = Vec::with_capacity(pair_series.len());

    for (symbol, series) in pair_series {
        pairs_out.push(compute_pair_markout(
            session,
            symbol,
            series,
            clock_analysis,
            transport_report,
            &mut rng,
        ));
    }

    MarkoutReport {
        seed,
        block_size_ms: BOOTSTRAP_BLOCK_MS,
        bootstrap_resamples: crate::stats::BOOTSTRAP_RESAMPLES,
        min_blocks_for_ci: crate::stats::MIN_BOOTSTRAP_BLOCKS,
        pairs: pairs_out,
    }
}

fn compute_pair_markout(
    session: &IngestedSession,
    symbol: &str,
    series: &PairSeries,
    clock_analysis: &ClockAnalysis,
    transport_report: &TransportReport,
    rng: &mut SplitMix64,
) -> PairMarkoutSummary {
    let primary_feed_label = series.feed_labels.first().cloned().unwrap_or_default();
    let calibration = clock_analysis
        .calibration_by_feed
        .get(&primary_feed_label)
        .cloned()
        .unwrap_or(ClockCalibration {
            venue_ts_usable: false,
            global_theta_ms: 0.0,
            global_mad_ms: 0.0,
            hourly: BTreeMap::new(),
        });

    let rtt_p95_ms = transport_report
        .endpoint_rtts
        .iter()
        .filter(|r| series.feed_labels.contains(&r.feed_label) && r.endpoint == "order_book")
        .filter_map(|r| r.p95_ms)
        .fold(0.0_f64, f64::max);

    let ntp_jumps: Vec<NtpJumpSpan> = series
        .feed_labels
        .iter()
        .filter_map(|lbl| session.feeds.get(lbl))
        .flat_map(|f| f.ntp_jumps.iter().copied())
        .collect();

    let calibrated = calibration.venue_ts_usable;
    let clock_alignment = if calibrated {
        "calibrated".to_string()
    } else {
        "uncalibrated".to_string()
    };
    let warning = if calibrated {
        None
    } else {
        Some(format!(
            "venue_ts_ms absent or frozen for {symbol}; using uncalibrated t_recv_epoch_ms with epsilon = max(50 ms, rtt_p95={rtt_p95_ms:.2} ms)"
        ))
    };

    let mut aligned_books: Vec<AlignedBook> = Vec::with_capacity(series.books_by_recv.len());
    for row in series.iter_by_recv() {
        let Some(mid) = row.mid_price() else {
            continue;
        };
        let aligned_epoch_ms = if calibrated {
            let (theta_h, _) = calibration.theta_mad_for_epoch_ms(sample_mid_epoch_ms(row));
            (row.t_recv_epoch_ms as f64) - theta_h
        } else {
            row.t_recv_epoch_ms as f64
        };
        if !aligned_epoch_ms.is_finite() {
            continue;
        }
        aligned_books.push(AlignedBook {
            aligned_epoch_ms,
            venue_ts_ms: row.venue_ts_ms,
            has_venue_ts: row.has_venue_ts(),
            t_recv_mono_us: row.t_recv_mono_us,
            mid_price: mid,
            best_bid: row.best_bid,
            best_ask: row.best_ask,
            obi_1: f64::from(row.obi_1),
            zero_volume: row.is_zero_volume(),
        });
    }
    aligned_books.sort_by(|a, b| {
        a.aligned_epoch_ms
            .total_cmp(&b.aligned_epoch_ms)
            .then_with(|| a.t_recv_mono_us.cmp(&b.t_recv_mono_us))
    });

    let price_step = series
        .rules
        .as_ref()
        .map(|r| r.price_step.to_f64_approx())
        .filter(|v| v.is_finite() && *v > 0.0);

    let total_trades = series.trades.len() as u64;
    let mut excluded_unknown_side: u64 = 0;
    let mut excluded_no_pre_trade_book: u64 = 0;

    struct EligibleTrade {
        t_i: u64,
        price: f64,
        sign: f64,
        size_bucket: SizeBucket,
        spread_bucket: Option<SpreadBucket>,
        pre_obi_1: Option<f64>,
        pre_mono_us: u64,
    }

    let mut eligible_trades: Vec<EligibleTrade> = Vec::new();
    let mut pre_obi_samples: Vec<f64> = Vec::new();

    for trade in &series.trades {
        let Some(sign) = trade.sign_f64() else {
            excluded_unknown_side += 1;
            continue;
        };
        if !trade.price.is_finite() || trade.price <= 0.0 {
            continue;
        }
        let t_i = trade.timestamp;
        let epsilon_ms = if calibrated {
            let (_theta_h, mad_h) = calibration.theta_mad_for_epoch_ms(t_i);
            MIN_CLOCK_EPSILON_MS.max(2.0 * mad_h)
        } else {
            MIN_CLOCK_EPSILON_MS.max(rtt_p95_ms)
        };

        let cutoff = (t_i as f64) - epsilon_ms;
        let pos = aligned_books.partition_point(|ab| ab.aligned_epoch_ms < cutoff);
        let mut chosen_pre: Option<&AlignedBook> = None;
        let mut idx = pos;
        while idx > 0 {
            idx -= 1;
            let Some(ab) = aligned_books.get(idx) else {
                break;
            };
            if (t_i as f64) - ab.aligned_epoch_ms > MARKOUT_STALE_MS {
                break;
            }
            if calibrated && (!ab.has_venue_ts || ab.venue_ts_ms >= t_i) {
                continue;
            }
            chosen_pre = Some(ab);
            break;
        }

        let Some(pre) = chosen_pre else {
            excluded_no_pre_trade_book += 1;
            continue;
        };

        let size_eur = trade.price * trade.quantity;
        let size_bucket = SizeBucket::from_eur(size_eur);
        let spread_bucket = price_step.map(|step| {
            let ticks = (pre.best_ask - pre.best_bid) / step;
            if ticks <= 1.0 + 1e-6 {
                SpreadBucket::OneTick
            } else {
                SpreadBucket::MultiTicks
            }
        });
        let pre_obi_1 = if !pre.zero_volume && pre.obi_1.is_finite() {
            pre_obi_samples.push(pre.obi_1);
            Some(pre.obi_1)
        } else {
            None
        };

        eligible_trades.push(EligibleTrade {
            t_i,
            price: trade.price,
            sign,
            size_bucket,
            spread_bucket,
            pre_obi_1,
            pre_mono_us: pre.t_recv_mono_us,
        });
    }

    let sorted_obi = sort_finite(&pre_obi_samples);
    let obi_cuts: Vec<f64> = (1..=9)
        .filter_map(|q| quantile_r7_sorted(&sorted_obi, (q as f64) / 10.0))
        .collect();

    let mut horizons_out = Vec::with_capacity(MARKOUT_HORIZONS_SECS.len());
    for &tau_secs in &MARKOUT_HORIZONS_SECS {
        let tau_ms = tau_secs.saturating_mul(1000);
        let mut excluded_stale_post_trade: u64 = 0;
        let mut excluded_ntp_jump: u64 = 0;

        let mut overall_acc = StratumAccumulator::default();
        let mut size_accs: BTreeMap<SizeBucket, StratumAccumulator> = BTreeMap::new();
        size_accs.insert(SizeBucket::Small, StratumAccumulator::default());
        size_accs.insert(SizeBucket::Medium, StratumAccumulator::default());
        size_accs.insert(SizeBucket::Large, StratumAccumulator::default());

        let mut spread_accs: BTreeMap<SpreadBucket, StratumAccumulator> = BTreeMap::new();
        spread_accs.insert(SpreadBucket::OneTick, StratumAccumulator::default());
        spread_accs.insert(SpreadBucket::MultiTicks, StratumAccumulator::default());

        let mut obi_accs: Vec<StratumAccumulator> =
            (0..10).map(|_| StratumAccumulator::default()).collect();

        for tr in &eligible_trades {
            let target_ms = (tr.t_i as f64) + (tau_ms as f64);
            let pos = aligned_books.partition_point(|ab| ab.aligned_epoch_ms <= target_ms);
            if pos == 0 {
                excluded_stale_post_trade += 1;
                continue;
            }
            let Some(post) = aligned_books.get(pos - 1) else {
                excluded_stale_post_trade += 1;
                continue;
            };
            if target_ms - post.aligned_epoch_ms > MARKOUT_STALE_MS {
                excluded_stale_post_trade += 1;
                continue;
            }

            if crosses_ntp_jump(
                &ntp_jumps,
                tr.pre_mono_us,
                post.t_recv_mono_us,
                tr.t_i,
                tr.t_i.saturating_add(tau_ms),
                calibrated.then_some(&calibration),
            ) {
                excluded_ntp_jump += 1;
                continue;
            }

            let markout_bps = (-tr.sign) * ((post.mid_price - tr.price) / tr.price) * 10_000.0;
            if !markout_bps.is_finite() {
                continue;
            }

            let block_id = tr.t_i / BOOTSTRAP_BLOCK_MS;
            overall_acc.push(block_id, markout_bps);
            if let Some(acc) = size_accs.get_mut(&tr.size_bucket) {
                acc.push(block_id, markout_bps);
            }
            if let Some(sb) = tr.spread_bucket
                && let Some(acc) = spread_accs.get_mut(&sb)
            {
                acc.push(block_id, markout_bps);
            }
            if let Some(obi) = tr.pre_obi_1 {
                let bin = if obi_cuts.len() == 9 {
                    obi_cuts.iter().position(|&c| obi <= c).unwrap_or(9)
                } else {
                    0
                };
                if let Some(acc) = obi_accs.get_mut(bin) {
                    acc.push(block_id, markout_bps);
                }
            }
        }

        let overall = overall_acc.finalize("overall", rng);
        let by_size_eur = size_accs
            .into_iter()
            .map(|(b, acc)| acc.finalize(b.label(), rng))
            .collect();
        let by_spread_regime = spread_accs
            .into_iter()
            .map(|(b, acc)| acc.finalize(b.label(), rng))
            .collect();
        let by_obi_decile = obi_accs
            .into_iter()
            .enumerate()
            .map(|(idx, acc)| acc.finalize(&format!("D{}", idx + 1), rng))
            .collect();

        horizons_out.push(MarkoutHorizonSummary {
            horizon_secs: tau_secs,
            excluded_stale_post_trade,
            excluded_ntp_jump,
            overall,
            by_size_eur,
            by_spread_regime,
            by_obi_decile,
        });
    }

    let epsilon_floor_ms = if calibrated {
        MIN_CLOCK_EPSILON_MS.max(2.0 * calibration.global_mad_ms)
    } else {
        MIN_CLOCK_EPSILON_MS.max(rtt_p95_ms)
    };

    PairMarkoutSummary {
        symbol: symbol.to_string(),
        clock_alignment,
        warning,
        epsilon_floor_ms,
        total_trades,
        excluded_unknown_side,
        excluded_no_pre_trade_book,
        obi_decile_cuts: obi_cuts,
        horizons: horizons_out,
    }
}

fn crosses_ntp_jump(
    jumps: &[NtpJumpSpan],
    pre_mono_us: u64,
    post_mono_us: u64,
    epoch_start_ms: u64,
    epoch_end_ms: u64,
    cal: Option<&ClockCalibration>,
) -> bool {
    if jumps.is_empty() {
        return false;
    }
    let mono_lo = pre_mono_us.min(post_mono_us);
    let mono_hi = pre_mono_us.max(post_mono_us);
    let e_lo = epoch_start_ms as f64;
    let e_hi = epoch_end_ms as f64;

    for jump in jumps {
        let j_mono_lo = jump.prev_mono_us.min(jump.cur_mono_us);
        let j_mono_hi = jump.prev_mono_us.max(jump.cur_mono_us);
        if mono_lo < j_mono_hi && j_mono_lo < mono_hi {
            return true;
        }
        let (theta_prev, theta_cur) = match cal {
            Some(c) => (
                c.theta_mad_for_epoch_ms(jump.prev_epoch_ms).0,
                c.theta_mad_for_epoch_ms(jump.cur_epoch_ms).0,
            ),
            None => (0.0, 0.0),
        };
        let je1 = (jump.prev_epoch_ms as f64) - theta_prev;
        let je2 = (jump.cur_epoch_ms as f64) - theta_cur;
        let je_lo = je1.min(je2);
        let je_hi = je1.max(je2);
        if e_lo < je_hi && je_lo < e_hi {
            return true;
        }
    }
    false
}
