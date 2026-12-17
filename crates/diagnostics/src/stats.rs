//! Quantiles R-7, PRNG SplitMix64, corrélations gardées et Volet 1 métrologie transport/Wi-Fi/429 (`REQ-DIA-003`, `REQ-DIA-011`).

use std::collections::{BTreeMap, BTreeSet};

use serde::Serialize;

use crate::ingest::IngestedSession;

pub const CORRELATED_SPIKE_MIN_FEEDS: usize = 3;
pub const CORRELATED_WINDOW_US: u64 = 250_000;
pub const RATE_LIMIT_COOCCURRENCE_WINDOW_US: u64 = 1_000_000;
pub const BOOTSTRAP_RESAMPLES: usize = 1000;
pub const MIN_BOOTSTRAP_BLOCKS: usize = 10;

/// PRNG déterministe `SplitMix64` interne sans dépendance externe (`REQ-DIA-001`, `REQ-DIA-008`, `REQ-OPS-001`).
#[derive(Debug, Clone)]
pub struct SplitMix64 {
    state: u64,
}

impl SplitMix64 {
    pub const fn new(seed: u64) -> Self {
        Self { state: seed }
    }

    #[inline]
    pub fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// Tirage uniforme sans biais dans `[0, upper)` via rejet.
    pub fn gen_range_usize(&mut self, upper: usize) -> usize {
        if upper <= 1 {
            return 0;
        }
        let bound = u64::try_from(upper).unwrap_or(u64::MAX);
        let threshold = bound.wrapping_neg() % bound;
        loop {
            let r = self.next_u64();
            if r >= threshold {
                return (r % bound) as usize;
            }
        }
    }
}

/// Quantile linéaire Hyndman–Fan Type 7 (R-7) sur un slice déjà trié croissant (`REQ-DIA-011`).
pub fn quantile_r7_sorted(sorted: &[f64], p: f64) -> Option<f64> {
    if sorted.is_empty() || !p.is_finite() || !(0.0..=1.0).contains(&p) {
        return None;
    }
    let n = sorted.len();
    if n == 1 {
        let v = *sorted.first()?;
        return v.is_finite().then_some(v);
    }
    let h = p * ((n - 1) as f64);
    let k = h.floor() as usize;
    let f = h - (k as f64);
    let lo = sorted.get(k).copied()?;
    let hi = sorted.get((k + 1).min(n - 1)).copied()?;
    let val = lo + f * (hi - lo);
    val.is_finite().then_some(val)
}

/// Trie les valeurs finies et calcule un jeu de quantiles R-7.
pub fn sort_finite(values: &[f64]) -> Vec<f64> {
    let mut out: Vec<f64> = values.iter().copied().filter(|v| v.is_finite()).collect();
    out.sort_by(f64::total_cmp);
    out
}

/// Moyenne et variance d'échantillon (dénominateur `n - 1`) via Welford ; `None` si `n < 2`.
pub fn mean_and_sample_var(values: &[f64]) -> Option<(f64, f64)> {
    let mut n: u64 = 0;
    let mut mean = 0.0_f64;
    let mut m2 = 0.0_f64;
    for &x in values {
        if !x.is_finite() {
            continue;
        }
        n += 1;
        let delta = x - mean;
        mean += delta / (n as f64);
        let delta2 = x - mean;
        m2 += delta * delta2;
    }
    if n < 2 {
        return None;
    }
    let var = m2 / ((n - 1) as f64);
    (mean.is_finite() && var.is_finite()).then_some((mean, var))
}

/// Moyenne et écart-type d'échantillon ; `None` si `n < 2`.
pub fn mean_and_sample_std(values: &[f64]) -> Option<(f64, f64)> {
    let (mean, var) = mean_and_sample_var(values)?;
    let std = var.sqrt();
    std.is_finite().then_some((mean, std))
}

/// Corrélation de Pearson sur tranches alignées ; `None` si `n < 2` ou variance nulle.
pub fn pearson_corr(xs: &[f64], ys: &[f64]) -> Option<f64> {
    if xs.len() != ys.len() || xs.len() < 2 {
        return None;
    }
    let mut n: u64 = 0;
    let mut sum_x = 0.0_f64;
    let mut sum_y = 0.0_f64;
    for (&x, &y) in xs.iter().zip(ys.iter()) {
        if x.is_finite() && y.is_finite() {
            n += 1;
            sum_x += x;
            sum_y += y;
        }
    }
    if n < 2 {
        return None;
    }
    let mean_x = sum_x / (n as f64);
    let mean_y = sum_y / (n as f64);
    let mut cov = 0.0_f64;
    let mut sxx = 0.0_f64;
    let mut syy = 0.0_f64;
    for (&x, &y) in xs.iter().zip(ys.iter()) {
        if x.is_finite() && y.is_finite() {
            let dx = x - mean_x;
            let dy = y - mean_y;
            cov += dx * dy;
            sxx += dx * dx;
            syy += dy * dy;
        }
    }
    if sxx <= 0.0 || syy <= 0.0 {
        return None;
    }
    let r = cov / (sxx * syy).sqrt();
    r.is_finite().then_some(r.clamp(-1.0, 1.0))
}

/// Médiane et déviation absolue médiane (`MAD`) via quantiles R-7.
pub fn median_and_mad(values: &[f64]) -> Option<(f64, f64)> {
    let sorted = sort_finite(values);
    let med = quantile_r7_sorted(&sorted, 0.5)?;
    let mut devs: Vec<f64> = sorted.iter().map(|&v| (v - med).abs()).collect();
    devs.sort_by(f64::total_cmp);
    let mad = quantile_r7_sorted(&devs, 0.5)?;
    (med.is_finite() && mad.is_finite()).then_some((med, mad))
}

/// Pente OLS `dy / dx` sur couples `(x, y)` ; `None` si `n < 2` ou variance de `x` nulle.
pub fn ols_slope(points: &[(f64, f64)]) -> Option<f64> {
    let valid: Vec<(f64, f64)> = points
        .iter()
        .copied()
        .filter(|(x, y)| x.is_finite() && y.is_finite())
        .collect();
    if valid.len() < 2 {
        return None;
    }
    let n = valid.len() as f64;
    let mean_x = valid.iter().map(|(x, _)| *x).sum::<f64>() / n;
    let mean_y = valid.iter().map(|(_, y)| *y).sum::<f64>() / n;
    let mut num = 0.0_f64;
    let mut den = 0.0_f64;
    for (x, y) in valid {
        let dx = x - mean_x;
        let dy = y - mean_y;
        num += dx * dy;
        den += dx * dx;
    }
    if den <= 0.0 {
        return None;
    }
    let slope = num / den;
    slope.is_finite().then_some(slope)
}

/// Bootstrap par blocs temporels fixes (`B = 1000`, IC percentile 95 % R-7, `n_blocks >= 10`).
pub fn block_bootstrap_ci_mean(blocks: &[(usize, f64)], rng: &mut SplitMix64) -> Option<[f64; 2]> {
    let n_blocks = blocks.len();
    if n_blocks < MIN_BOOTSTRAP_BLOCKS {
        return None;
    }
    let mut boot_means = Vec::with_capacity(BOOTSTRAP_RESAMPLES);
    for _ in 0..BOOTSTRAP_RESAMPLES {
        let mut total_count: usize = 0;
        let mut total_sum = 0.0_f64;
        for _ in 0..n_blocks {
            let idx = rng.gen_range_usize(n_blocks);
            if let Some(&(cnt, sum)) = blocks.get(idx) {
                total_count += cnt;
                total_sum += sum;
            }
        }
        if total_count > 0 {
            let mean = total_sum / (total_count as f64);
            if mean.is_finite() {
                boot_means.push(mean);
            }
        }
    }
    if boot_means.is_empty() {
        return None;
    }
    boot_means.sort_by(f64::total_cmp);
    let lo = quantile_r7_sorted(&boot_means, 0.025)?;
    let hi = quantile_r7_sorted(&boot_means, 0.975)?;
    Some([lo, hi])
}

/// Résumé RTT par `(feed_label, endpoint)` en microsecondes et millisecondes (`REQ-DIA-003`).
#[derive(Debug, Clone, Serialize)]
pub struct EndpointRttSummary {
    pub feed_label: String,
    pub endpoint: String,
    pub success_count: u64,
    pub error_count: u64,
    pub p50_us: Option<f64>,
    pub p90_us: Option<f64>,
    pub p95_us: Option<f64>,
    pub p99_us: Option<f64>,
    pub p99_9_us: Option<f64>,
    pub max_us: Option<f64>,
    pub p50_ms: Option<f64>,
    pub p95_ms: Option<f64>,
    pub max_ms: Option<f64>,
}

/// Métriques de gigue et de latence de déclenchement d'un flux (`order_book`).
#[derive(Debug, Clone, Serialize)]
pub struct FeedTimingSummary {
    pub feed_label: String,
    pub symbol: Option<String>,
    pub book_samples: u64,
    pub observed_skipped_ticks: u64,
    pub ntp_jumps_count: u64,
    pub inter_tick_jitter_p50_us: Option<f64>,
    pub inter_tick_jitter_p95_us: Option<f64>,
    pub inter_tick_jitter_p99_us: Option<f64>,
    pub inter_tick_jitter_max_us: Option<f64>,
    pub trigger_latency_p50_us: Option<f64>,
    pub trigger_latency_p95_us: Option<f64>,
    pub trigger_latency_p99_us: Option<f64>,
    pub trigger_latency_max_us: Option<f64>,
}

/// Décompte d'erreurs transport par `(feed_label, endpoint, error_kind, http_status)`.
#[derive(Debug, Clone, Serialize)]
pub struct ErrorBreakdownRow {
    pub feed_label: String,
    pub endpoint: String,
    pub error_kind: String,
    pub http_status: Option<u16>,
    pub count: u64,
}

/// Synthèse de santé `AccountHealthProbe` par flux.
#[derive(Debug, Clone, Serialize)]
pub struct HealthSummaryRow {
    pub feed_label: String,
    pub probes_total: u64,
    pub balances_ok: u64,
    pub balances_err: u64,
    pub active_orders_ok: u64,
    pub active_orders_err: u64,
}

/// Pics de latence corrélés simultanément sur `>= 3` flux (`REQ-DIA-003`).
#[derive(Debug, Clone, Serialize)]
pub struct CorrelatedSpikesSummary {
    pub min_feeds_threshold: usize,
    pub total_distinct_tick_seqs: u64,
    pub candidate_spikes_above_250ms: u64,
    pub threshold_exceeded_spikes: u64,
    pub correlated_tick_seq_events: u64,
    pub correlated_tick_seq_rate: Option<f64>,
    pub correlated_window_250ms_episodes: u64,
    pub spikes_in_correlated_250ms_windows: u64,
}

/// Co-occurrence des HTTP `429` (`RateLimited`) entre flux distincts (`REQ-DIA-003`).
#[derive(Debug, Clone, Serialize)]
pub struct RateLimit429Summary {
    pub total_429_events: u64,
    pub cooccurring_events_1000ms: u64,
    pub cooccurring_clusters_1000ms: u64,
    pub retry_after_count: u64,
    pub retry_after_min_ms: Option<f64>,
    pub retry_after_p50_ms: Option<f64>,
    pub retry_after_p95_ms: Option<f64>,
    pub retry_after_max_ms: Option<f64>,
}

/// Rapport complet du Volet 1 (`REQ-DIA-003`, `REQ-DIA-002`).
#[derive(Debug, Clone, Serialize)]
pub struct TransportReport {
    pub session_id: Option<String>,
    pub files_read: Vec<String>,
    pub total_lines_read: u64,
    pub valid_envelopes: u64,
    pub malformed_lines: u64,
    pub truncated_eof_lines: u64,
    pub seq_id_anomalies: u64,
    pub session_id_mismatches: u64,
    pub started_epoch_ms: Option<u64>,
    pub ended_epoch_ms: Option<u64>,
    pub book_interval_ms: u64,
    pub trades_interval_ms: u64,
    pub health_interval_secs: u64,
    pub shutdown_reason: Option<String>,
    pub total_records_reported: Option<u64>,
    pub dropped_records: u64,
    pub skipped_ticks_reported: u64,
    pub fatal_feeds_count: u32,
    pub ntp_jumps_total: u64,
    pub endpoint_rtts: Vec<EndpointRttSummary>,
    pub feed_timings: Vec<FeedTimingSummary>,
    pub correlated_spikes: CorrelatedSpikesSummary,
    pub error_breakdown: Vec<ErrorBreakdownRow>,
    pub health_summaries: Vec<HealthSummaryRow>,
    pub rate_limit_429: RateLimit429Summary,
}

fn summarize_u32_quantiles(values: &[u32]) -> [Option<f64>; 6] {
    if values.is_empty() {
        return [None; 6];
    }
    let mut sorted: Vec<f64> = values.iter().map(|&v| v as f64).collect();
    sorted.sort_by(f64::total_cmp);
    [
        quantile_r7_sorted(&sorted, 0.50),
        quantile_r7_sorted(&sorted, 0.90),
        quantile_r7_sorted(&sorted, 0.95),
        quantile_r7_sorted(&sorted, 0.99),
        quantile_r7_sorted(&sorted, 0.999),
        quantile_r7_sorted(&sorted, 1.0),
    ]
}

fn count_endpoint_errors(
    error_counts: &BTreeMap<(String, String, String, Option<u16>), u64>,
    feed_label: &str,
    endpoint: &str,
) -> u64 {
    error_counts
        .iter()
        .filter(|((f, ep, _, _), _)| f == feed_label && ep == endpoint)
        .map(|(_, &c)| c)
        .sum()
}

fn make_endpoint_rtt_row(
    feed_label: &str,
    endpoint: &str,
    rtts: &[u32],
    success_count: u64,
    error_count: u64,
) -> EndpointRttSummary {
    let [p50, p90, p95, p99, p999, max] = summarize_u32_quantiles(rtts);
    EndpointRttSummary {
        feed_label: feed_label.to_string(),
        endpoint: endpoint.to_string(),
        success_count,
        error_count,
        p50_us: p50,
        p90_us: p90,
        p95_us: p95,
        p99_us: p99,
        p99_9_us: p999,
        max_us: max,
        p50_ms: p50.map(|v| v / 1000.0),
        p95_ms: p95.map(|v| v / 1000.0),
        max_ms: max.map(|v| v / 1000.0),
    }
}

/// Construit le Volet 1 (`TransportReport`) à partir de la session ingérée (`REQ-DIA-003`).
pub fn compute_transport_report(session: &IngestedSession) -> TransportReport {
    let mut endpoint_rtts = Vec::new();
    let mut feed_timings = Vec::new();
    let mut health_summaries = Vec::new();
    let mut ob_p95_by_feed_label: BTreeMap<String, f64> = BTreeMap::new();
    let mut ntp_jumps_total: u64 = 0;

    for (label, feed) in &session.feeds {
        ntp_jumps_total += feed.ntp_jumps.len() as u64;

        let ob_rtts: Vec<u32> = feed.books.iter().map(|b| b.rtt_us).collect();
        let ob_row = make_endpoint_rtt_row(
            label,
            "order_book",
            &ob_rtts,
            feed.books.len() as u64,
            count_endpoint_errors(&session.error_counts, label, "order_book"),
        );
        if let Some(p95) = ob_row.p95_us {
            ob_p95_by_feed_label.insert(label.clone(), p95);
        }
        endpoint_rtts.push(ob_row);

        let tr_row = make_endpoint_rtt_row(
            label,
            "trades",
            &feed.trades_rtt_us,
            feed.trades_rtt_us.len() as u64,
            count_endpoint_errors(&session.error_counts, label, "trades"),
        );
        endpoint_rtts.push(tr_row);

        let bal_row = make_endpoint_rtt_row(
            label,
            "balances",
            &feed.balances_rtt_us,
            feed.balances_ok,
            feed.balances_err.max(count_endpoint_errors(
                &session.error_counts,
                label,
                "balances",
            )),
        );
        endpoint_rtts.push(bal_row);

        let ord_row = make_endpoint_rtt_row(
            label,
            "active_orders",
            &feed.active_orders_rtt_us,
            feed.active_orders_ok,
            feed.active_orders_err.max(count_endpoint_errors(
                &session.error_counts,
                label,
                "active_orders",
            )),
        );
        endpoint_rtts.push(ord_row);

        let [jit_p50, _, jit_p95, jit_p99, _, jit_max] =
            summarize_u32_quantiles(&feed.inter_tick_jitter_us);
        let [trig_p50, _, trig_p95, trig_p99, _, trig_max] =
            summarize_u32_quantiles(&feed.trigger_latency_us);

        feed_timings.push(FeedTimingSummary {
            feed_label: label.clone(),
            symbol: feed.symbol.as_ref().map(|s| s.as_hyphenated()),
            book_samples: feed.books.len() as u64,
            observed_skipped_ticks: feed.observed_skipped_ticks,
            ntp_jumps_count: feed.ntp_jumps.len() as u64,
            inter_tick_jitter_p50_us: jit_p50,
            inter_tick_jitter_p95_us: jit_p95,
            inter_tick_jitter_p99_us: jit_p99,
            inter_tick_jitter_max_us: jit_max,
            trigger_latency_p50_us: trig_p50,
            trigger_latency_p95_us: trig_p95,
            trigger_latency_p99_us: trig_p99,
            trigger_latency_max_us: trig_max,
        });

        health_summaries.push(HealthSummaryRow {
            feed_label: label.clone(),
            probes_total: feed.health_probes_total,
            balances_ok: feed.balances_ok,
            balances_err: feed.balances_err,
            active_orders_ok: feed.active_orders_ok,
            active_orders_err: feed.active_orders_err,
        });
    }

    let correlated_spikes = compute_correlated_spikes(session, &ob_p95_by_feed_label);
    let rate_limit_429 = compute_rate_limit_summary(session);

    let error_breakdown = session
        .error_counts
        .iter()
        .map(
            |((feed_label, endpoint, error_kind, http_status), &count)| ErrorBreakdownRow {
                feed_label: feed_label.clone(),
                endpoint: endpoint.clone(),
                error_kind: error_kind.clone(),
                http_status: *http_status,
                count,
            },
        )
        .collect();

    let shutdown_reason = session.meta.shutdown_reason.map(|r| match r {
        domain::ShutdownReason::CompletedDuration => "completed_duration".to_string(),
        domain::ShutdownReason::SignalInterrupt => "signal_interrupt".to_string(),
        domain::ShutdownReason::AllFeedsFatal => "all_feeds_fatal".to_string(),
        domain::ShutdownReason::FailFastFatal => "fail_fast_fatal".to_string(),
        domain::ShutdownReason::DiskLimitReached => "disk_limit_reached".to_string(),
        domain::ShutdownReason::WriterIoError => "writer_io_error".to_string(),
    });

    TransportReport {
        session_id: session.meta.session_id.clone(),
        files_read: session.files_read.clone(),
        total_lines_read: session.total_lines_read,
        valid_envelopes: session.valid_envelopes,
        malformed_lines: session.malformed_lines,
        truncated_eof_lines: session.truncated_eof_lines,
        seq_id_anomalies: session.seq_id_anomalies,
        session_id_mismatches: session.session_id_mismatches,
        started_epoch_ms: session.meta.started_epoch_ms,
        ended_epoch_ms: session.meta.ended_epoch_ms,
        book_interval_ms: session.meta.book_interval_ms,
        trades_interval_ms: session.meta.trades_interval_ms,
        health_interval_secs: session.meta.health_interval_secs,
        shutdown_reason,
        total_records_reported: session.meta.total_records_reported,
        dropped_records: session.meta.dropped_records_reported,
        skipped_ticks_reported: session.meta.skipped_ticks_reported,
        fatal_feeds_count: session.meta.fatal_feeds_count,
        ntp_jumps_total,
        endpoint_rtts,
        feed_timings,
        correlated_spikes,
        error_breakdown,
        health_summaries,
        rate_limit_429,
    }
}

fn compute_correlated_spikes(
    session: &IngestedSession,
    ob_p95_by_feed_label: &BTreeMap<String, f64>,
) -> CorrelatedSpikesSummary {
    let thresholds_by_idx: Vec<f64> = session
        .feed_labels_by_idx
        .iter()
        .map(|label| {
            let p95 = ob_p95_by_feed_label.get(label).copied().unwrap_or(0.0);
            (2.0 * p95).max(f64::from(crate::ingest::SPIKE_CANDIDATE_FLOOR_US))
        })
        .collect();
    let mut filtered: Vec<crate::ingest::SpikeCandidate> = Vec::new();
    for &c in &session.spike_candidates {
        let thresh = thresholds_by_idx
            .get(c.feed_idx as usize)
            .copied()
            .unwrap_or(f64::from(crate::ingest::SPIKE_CANDIDATE_FLOOR_US));
        if f64::from(c.rtt_us) > thresh {
            filtered.push(c);
        }
    }

    let mut by_tick: BTreeMap<u64, BTreeSet<u8>> = BTreeMap::new();
    for &c in &filtered {
        if c.tick_seq_id > 0 {
            by_tick.entry(c.tick_seq_id).or_default().insert(c.feed_idx);
        }
    }
    let correlated_tick_seq_events = by_tick
        .values()
        .filter(|feeds| feeds.len() >= CORRELATED_SPIKE_MIN_FEEDS)
        .count() as u64;
    let total_distinct_tick_seqs = session.distinct_tick_seqs.len() as u64;
    let correlated_tick_seq_rate = if total_distinct_tick_seqs > 0 {
        Some((correlated_tick_seq_events as f64) / (total_distinct_tick_seqs as f64))
    } else {
        None
    };

    filtered.sort_by_key(|c| (c.t_send_mono_us, c.feed_idx));
    let mut in_correlated_window = vec![false; filtered.len()];
    let mut left = 0usize;
    let mut last_marked_end = 0usize;
    let mut window_feed_counts: BTreeMap<u8, usize> = BTreeMap::new();
    for right in 0..filtered.len() {
        let Some(&right_item) = filtered.get(right) else {
            break;
        };
        let t_right = right_item.t_send_mono_us;
        *window_feed_counts.entry(right_item.feed_idx).or_insert(0) += 1;
        while left <= right {
            let Some(&left_item) = filtered.get(left) else {
                break;
            };
            if t_right.saturating_sub(left_item.t_send_mono_us) <= CORRELATED_WINDOW_US {
                break;
            }
            let f_left = left_item.feed_idx;
            if let Some(cnt) = window_feed_counts.get_mut(&f_left) {
                *cnt -= 1;
                if *cnt == 0 {
                    window_feed_counts.remove(&f_left);
                }
            }
            left += 1;
        }
        if window_feed_counts.len() >= CORRELATED_SPIKE_MIN_FEEDS {
            let mark_start = left.max(last_marked_end);
            for flag in in_correlated_window
                .iter_mut()
                .take(right + 1)
                .skip(mark_start)
            {
                *flag = true;
            }
            last_marked_end = last_marked_end.max(right + 1);
        }
    }

    let spikes_in_correlated_250ms_windows =
        in_correlated_window.iter().filter(|&&b| b).count() as u64;

    let mut episodes: u64 = 0;
    let mut idx = 0usize;
    while let Some(&start_item) = filtered.get(idx) {
        let t_start = start_item.t_send_mono_us;
        let mut end = idx;
        let mut feeds_in_ep = BTreeSet::new();
        while let Some(&end_item) = filtered.get(end) {
            if end_item.t_send_mono_us.saturating_sub(t_start) > CORRELATED_WINDOW_US {
                break;
            }
            feeds_in_ep.insert(end_item.feed_idx);
            end += 1;
        }
        if feeds_in_ep.len() >= CORRELATED_SPIKE_MIN_FEEDS {
            episodes += 1;
            idx = end;
        } else {
            idx += 1;
        }
    }

    CorrelatedSpikesSummary {
        min_feeds_threshold: CORRELATED_SPIKE_MIN_FEEDS,
        total_distinct_tick_seqs,
        candidate_spikes_above_250ms: session.spike_candidates.len() as u64,
        threshold_exceeded_spikes: filtered.len() as u64,
        correlated_tick_seq_events,
        correlated_tick_seq_rate,
        correlated_window_250ms_episodes: episodes,
        spikes_in_correlated_250ms_windows,
    }
}

fn compute_rate_limit_summary(session: &IngestedSession) -> RateLimit429Summary {
    let mut events = session.rate_limit_events.clone();
    events.sort_unstable();

    let total_429_events = events.len() as u64;
    let mut cooccurring_events: u64 = 0;
    for (i, &(t_i, f_i)) in events.iter().enumerate() {
        let mut has_other = false;
        let mut j = i;
        while j > 0 {
            j -= 1;
            let Some(&(t_j, f_j)) = events.get(j) else {
                break;
            };
            if t_i.saturating_sub(t_j) > RATE_LIMIT_COOCCURRENCE_WINDOW_US {
                break;
            }
            if f_j != f_i {
                has_other = true;
                break;
            }
        }
        if !has_other {
            let mut k = i + 1;
            while let Some(&(t_k, f_k)) = events.get(k) {
                if t_k.saturating_sub(t_i) > RATE_LIMIT_COOCCURRENCE_WINDOW_US {
                    break;
                }
                if f_k != f_i {
                    has_other = true;
                    break;
                }
                k += 1;
            }
        }
        if has_other {
            cooccurring_events += 1;
        }
    }

    let mut clusters: u64 = 0;
    let mut idx = 0usize;
    while let Some(&(t_start, _)) = events.get(idx) {
        let mut end = idx;
        let mut feeds_seen = BTreeSet::new();
        while let Some(&(t_end, f_end)) = events.get(end) {
            if t_end.saturating_sub(t_start) > RATE_LIMIT_COOCCURRENCE_WINDOW_US {
                break;
            }
            feeds_seen.insert(f_end);
            end += 1;
        }
        if feeds_seen.len() >= 2 {
            clusters += 1;
            idx = end;
        } else {
            idx += 1;
        }
    }

    let sorted_ra = sort_finite(&session.retry_after_ms_samples);
    RateLimit429Summary {
        total_429_events,
        cooccurring_events_1000ms: cooccurring_events,
        cooccurring_clusters_1000ms: clusters,
        retry_after_count: sorted_ra.len() as u64,
        retry_after_min_ms: quantile_r7_sorted(&sorted_ra, 0.0),
        retry_after_p50_ms: quantile_r7_sorted(&sorted_ra, 0.5),
        retry_after_p95_ms: quantile_r7_sorted(&sorted_ra, 0.95),
        retry_after_max_ms: quantile_r7_sorted(&sorted_ra, 1.0),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn r7_quantiles_match_hyndman_fan_type_7() {
        let data = vec![10.0, 20.0, 30.0, 40.0, 50.0];
        assert_eq!(quantile_r7_sorted(&data, 0.0), Some(10.0));
        assert_eq!(quantile_r7_sorted(&data, 0.5), Some(30.0));
        assert_eq!(quantile_r7_sorted(&data, 1.0), Some(50.0));
        let q25 = quantile_r7_sorted(&data, 0.25).unwrap();
        assert!((q25 - 20.0).abs() < 1e-12);
        let data4 = vec![1.0, 2.0, 3.0, 4.0];
        // h = 0.5 * 3 = 1.5 -> 2.0 + 0.5 * (3.0 - 2.0) = 2.5
        assert!((quantile_r7_sorted(&data4, 0.5).unwrap() - 2.5).abs() < 1e-12);
        assert_eq!(quantile_r7_sorted(&[], 0.5), None);
    }

    #[test]
    fn splitmix64_and_block_bootstrap_are_deterministic_and_guarded() {
        let mut rng1 = SplitMix64::new(0x5EED_C0DE_2026_1217);
        let mut rng2 = SplitMix64::new(0x5EED_C0DE_2026_1217);
        let seq1: Vec<u64> = (0..16).map(|_| rng1.next_u64()).collect();
        let seq2: Vec<u64> = (0..16).map(|_| rng2.next_u64()).collect();
        assert_eq!(seq1, seq2);

        let too_few: Vec<(usize, f64)> = (0..9).map(|i| (2, i as f64)).collect();
        assert_eq!(block_bootstrap_ci_mean(&too_few, &mut rng1), None);

        let enough: Vec<(usize, f64)> = (0..12).map(|i| (3, (i as f64) * 3.0)).collect();
        let ci_a = block_bootstrap_ci_mean(&enough, &mut SplitMix64::new(42)).unwrap();
        let ci_b = block_bootstrap_ci_mean(&enough, &mut SplitMix64::new(42)).unwrap();
        assert_eq!(ci_a, ci_b);
        assert!(ci_a[0] <= ci_a[1]);
    }

    #[test]
    fn pearson_corr_guards_degenerate_inputs() {
        assert_eq!(pearson_corr(&[1.0], &[1.0]), None);
        assert_eq!(pearson_corr(&[1.0, 1.0, 1.0], &[1.0, 2.0, 3.0]), None);
        let r = pearson_corr(&[1.0, 2.0, 3.0], &[2.0, 4.0, 6.0]).unwrap();
        assert!((r - 1.0).abs() < 1e-12);
    }
}
