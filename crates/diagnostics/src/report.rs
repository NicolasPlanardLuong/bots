//! Sérialisation déterministe (zéro NaN/Inf, BTreeMap/Vec triés) vers Markdown et JSON (`REQ-DIA-011`, `REQ-DIA-012`).

use std::fmt::{self, Write as _};
use std::path::{Path, PathBuf};

use serde::Serialize;

use crate::clock::ClockReport;
use crate::leadlag::LeadLagReport;
use crate::markout::MarkoutReport;
use crate::microstructure::{
    BookStructureSummary, MidDynamicsSummary, ObiPredictabilitySummary, TradeFlowSummary,
};
use crate::stats::TransportReport;

/// Rapport consolidé des 8 volets quantitatifs (`REQ-DIA-003`..`012`).
#[derive(Debug, Clone, Serialize)]
pub struct DiagnosticsReport {
    pub schema_version: u16,
    pub volet_1_transport: TransportReport,
    pub volet_2_clock: ClockReport,
    pub volet_3_book_structure: Vec<BookStructureSummary>,
    pub volet_4_mid_dynamics: Vec<MidDynamicsSummary>,
    pub volet_5_trade_flow: Vec<TradeFlowSummary>,
    pub volet_6_markout: MarkoutReport,
    pub volet_7_obi_predictability: Vec<ObiPredictabilitySummary>,
    pub volet_8_leadlag: LeadLagReport,
}

#[derive(Debug)]
pub enum ReportError {
    Serialize(serde_json::Error),
    NonFiniteDetected,
    Io {
        path: PathBuf,
        source: std::io::Error,
    },
}

impl fmt::Display for ReportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Serialize(e) => write!(f, "JSON serialization error: {e}"),
            Self::NonFiniteDetected => {
                write!(
                    f,
                    "non-finite floating point value (NaN/Inf) detected in report"
                )
            }
            Self::Io { path, source } => {
                write!(f, "I/O error writing {}: {source}", path.display())
            }
        }
    }
}

impl std::error::Error for ReportError {}

#[inline]
fn check_f64(v: f64) -> Result<(), ReportError> {
    if v.is_finite() {
        Ok(())
    } else {
        Err(ReportError::NonFiniteDetected)
    }
}

#[inline]
fn check_opt_f64(v: Option<f64>) -> Result<(), ReportError> {
    match v {
        Some(x) => check_f64(x),
        None => Ok(()),
    }
}

fn check_quantile_dist(q: &crate::microstructure::QuantileDistribution) -> Result<(), ReportError> {
    check_opt_f64(q.mean)?;
    check_opt_f64(q.min)?;
    check_opt_f64(q.p10)?;
    check_opt_f64(q.p25)?;
    check_opt_f64(q.p50)?;
    check_opt_f64(q.p75)?;
    check_opt_f64(q.p90)?;
    check_opt_f64(q.p95)?;
    check_opt_f64(q.p99)?;
    check_opt_f64(q.max)
}

fn check_markout_stratum(s: &crate::markout::MarkoutStratumStats) -> Result<(), ReportError> {
    check_opt_f64(s.mean_bps)?;
    check_opt_f64(s.median_bps)?;
    if let Some([lo, hi]) = s.ci_95_bps {
        check_f64(lo)?;
        check_f64(hi)?;
    }
    Ok(())
}

/// Vérifie structurellement qu'aucun flottant non fini (`NaN`/`Inf`) n'est présent avant sérialisation (`REQ-DIA-011`).
pub fn validate_report_finite(report: &DiagnosticsReport) -> Result<(), ReportError> {
    let t = &report.volet_1_transport;
    for r in &t.endpoint_rtts {
        check_opt_f64(r.p50_us)?;
        check_opt_f64(r.p90_us)?;
        check_opt_f64(r.p95_us)?;
        check_opt_f64(r.p99_us)?;
        check_opt_f64(r.p99_9_us)?;
        check_opt_f64(r.max_us)?;
        check_opt_f64(r.p50_ms)?;
        check_opt_f64(r.p95_ms)?;
        check_opt_f64(r.max_ms)?;
    }
    for ft in &t.feed_timings {
        check_opt_f64(ft.inter_tick_jitter_p50_us)?;
        check_opt_f64(ft.inter_tick_jitter_p95_us)?;
        check_opt_f64(ft.inter_tick_jitter_p99_us)?;
        check_opt_f64(ft.inter_tick_jitter_max_us)?;
        check_opt_f64(ft.trigger_latency_p50_us)?;
        check_opt_f64(ft.trigger_latency_p95_us)?;
        check_opt_f64(ft.trigger_latency_p99_us)?;
        check_opt_f64(ft.trigger_latency_max_us)?;
    }
    check_opt_f64(t.correlated_spikes.correlated_tick_seq_rate)?;
    check_opt_f64(t.rate_limit_429.retry_after_min_ms)?;
    check_opt_f64(t.rate_limit_429.retry_after_p50_ms)?;
    check_opt_f64(t.rate_limit_429.retry_after_p95_ms)?;
    check_opt_f64(t.rate_limit_429.retry_after_max_ms)?;

    for f in &report.volet_2_clock.feeds {
        check_opt_f64(f.frozen_venue_ts_rate)?;
        check_opt_f64(f.skew_min_ms)?;
        check_opt_f64(f.skew_p50_ms)?;
        check_opt_f64(f.skew_p95_ms)?;
        check_opt_f64(f.skew_p99_ms)?;
        check_opt_f64(f.skew_max_ms)?;
        check_opt_f64(f.skew_mad_ms)?;
        check_opt_f64(f.skew_drift_ms_per_hour)?;
        check_opt_f64(f.bbo_change_rate_per_sample)?;
        check_opt_f64(f.bbo_change_rate_per_sec)?;
        for hs in &f.hourly_skews {
            check_f64(hs.theta_h_ms)?;
            check_f64(hs.mad_h_ms)?;
        }
    }

    for bs in &report.volet_3_book_structure {
        check_opt_f64(bs.excluded_invalid_rate)?;
        check_quantile_dist(&bs.spread_ticks)?;
        check_quantile_dist(&bs.spread_bps)?;
        for hr in &bs.spread_by_utc_hour {
            check_opt_f64(hr.spread_bps_p10)?;
            check_opt_f64(hr.spread_bps_p50)?;
            check_opt_f64(hr.spread_bps_p90)?;
            check_opt_f64(hr.spread_ticks_p50)?;
        }
        for d in &bs.depth_eur {
            check_opt_f64(d.bid_eur_p10)?;
            check_opt_f64(d.bid_eur_p50)?;
            check_opt_f64(d.bid_eur_p90)?;
            check_opt_f64(d.ask_eur_p10)?;
            check_opt_f64(d.ask_eur_p50)?;
            check_opt_f64(d.ask_eur_p90)?;
        }
        check_opt_f64(bs.mean_order_count_bid_1)?;
        check_opt_f64(bs.mean_order_count_ask_1)?;
    }

    for md in &report.volet_4_mid_dynamics {
        for h in &md.horizons {
            check_opt_f64(h.mean_bps)?;
            check_opt_f64(h.std_bps)?;
            check_opt_f64(h.p1_bps)?;
            check_opt_f64(h.p5_bps)?;
            check_opt_f64(h.p50_bps)?;
            check_opt_f64(h.p95_bps)?;
            check_opt_f64(h.p99_bps)?;
            check_opt_f64(h.jumps_gt_10bps_rate)?;
            check_opt_f64(h.jumps_gt_25bps_rate)?;
            check_opt_f64(h.variance_ratio)?;
        }
    }

    for tf in &report.volet_5_trade_flow {
        check_opt_f64(tf.unknown_side_share)?;
        check_opt_f64(tf.observed_duration_mins)?;
        check_opt_f64(tf.trades_per_min_global)?;
        for h in &tf.trades_per_min_by_utc_hour {
            check_f64(h.observed_minutes)?;
            check_opt_f64(h.trades_per_min)?;
        }
        check_opt_f64(tf.size_eur_median)?;
        check_opt_f64(tf.size_eur_p95)?;
        for a in &tf.sign_acf {
            check_opt_f64(a.acf)?;
        }
    }

    for pm in &report.volet_6_markout.pairs {
        check_f64(pm.epsilon_floor_ms)?;
        for &c in &pm.obi_decile_cuts {
            check_f64(c)?;
        }
        for h in &pm.horizons {
            check_markout_stratum(&h.overall)?;
            for s in &h.by_size_eur {
                check_markout_stratum(s)?;
            }
            for s in &h.by_spread_regime {
                check_markout_stratum(s)?;
            }
            for s in &h.by_obi_decile {
                check_markout_stratum(s)?;
            }
        }
    }

    for obi in &report.volet_7_obi_predictability {
        for lvl in &obi.levels {
            for &c in &lvl.decile_cuts {
                check_f64(c)?;
            }
            for h in &lvl.horizons {
                for d in &h.deciles {
                    check_opt_f64(d.mean_dm_bps)?;
                }
            }
        }
    }

    for op in &report.volet_8_leadlag.ordered_pairs {
        for r in &op.sync_cross_corr {
            check_opt_f64(r.corr)?;
        }
        for r in &op.hayashi_yoshida {
            check_opt_f64(r.corr_hy)?;
        }
    }
    for pr in &report.volet_8_leadlag.post_leader_reactions {
        check_f64(pr.threshold_bps)?;
        for h in &pr.horizons {
            check_opt_f64(h.mean_bps)?;
            check_opt_f64(h.median_bps)?;
            check_opt_f64(h.p75_bps)?;
            check_opt_f64(h.half_spread_median_bps)?;
            check_opt_f64(h.half_spread_mean_bps)?;
            check_f64(h.maker_fee_bps)?;
            check_f64(h.taker_fee_bps)?;
            check_opt_f64(h.p75_minus_half_spread_bps)?;
            check_opt_f64(h.p75_minus_taker_total_bps)?;
        }
    }

    Ok(())
}

/// Sérialise le rapport en JSON déterministe et garantit l'absence de `NaN`/`Inf` (`REQ-DIA-011`, `REQ-DIA-012`).
pub fn render_json(report: &DiagnosticsReport) -> Result<String, ReportError> {
    validate_report_finite(report)?;
    let json = serde_json::to_string_pretty(report).map_err(ReportError::Serialize)?;
    Ok(format!("{json}\n"))
}

#[inline]
fn fmt_opt(val: Option<f64>, decimals: usize) -> String {
    match val {
        Some(v) if v.is_finite() => format!("{v:.decimals$}"),
        _ => "N/A".to_string(),
    }
}

/// Génère le rapport Markdown lisible structuré en 8 volets (`REQ-DIA-003`..`012`).
pub fn render_markdown(report: &DiagnosticsReport) -> String {
    let mut md = String::with_capacity(16_384);
    let t = &report.volet_1_transport;

    let _ = writeln!(
        md,
        "# Diagnostics Report — Session `{}`\n",
        t.session_id.as_deref().unwrap_or("unknown")
    );

    // Volet 1
    let _ = writeln!(
        md,
        "## 1. Métrologie Transport, Wi-Fi & Santé (`REQ-DIA-002`, `REQ-DIA-003`)\n"
    );
    let _ = writeln!(
        md,
        "- **Fichiers lus ({}):** {}",
        t.files_read.len(),
        t.files_read.join(", ")
    );
    let _ = writeln!(
        md,
        "- **Intégrité NDJSON:** lignes=`{}`, valides=`{}`, `malformed_lines={}`, `truncated_eof_lines={}`, `seq_id_anomalies={}`, `session_id_mismatches={}`",
        t.total_lines_read,
        t.valid_envelopes,
        t.malformed_lines,
        t.truncated_eof_lines,
        t.seq_id_anomalies,
        t.session_id_mismatches
    );
    let _ = writeln!(
        md,
        "- **Session:** intervalle carnet=`{} ms`, trades=`{} ms`, santé=`{} s`, arrêt=`{}`, `dropped_records={}`, `skipped_ticks={}`, `fatal_feeds={}`, `ntp_jumps_total={}`\n",
        t.book_interval_ms,
        t.trades_interval_ms,
        t.health_interval_secs,
        t.shutdown_reason.as_deref().unwrap_or("unknown"),
        t.dropped_records,
        t.skipped_ticks_reported,
        t.fatal_feeds_count,
        t.ntp_jumps_total
    );

    let _ = writeln!(
        md,
        "| Feed | Endpoint | OK | Err | RTT p50 (ms) | RTT p90 (us) | RTT p95 (ms) | RTT p99 (us) | RTT p99.9 (us) | RTT max (ms) |"
    );
    let _ = writeln!(
        md,
        "| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"
    );
    for r in &t.endpoint_rtts {
        let _ = writeln!(
            md,
            "| {} | {} | {} | {} | {} | {} | {} | {} | {} | {} |",
            r.feed_label,
            r.endpoint,
            r.success_count,
            r.error_count,
            fmt_opt(r.p50_ms, 2),
            fmt_opt(r.p90_us, 0),
            fmt_opt(r.p95_ms, 2),
            fmt_opt(r.p99_us, 0),
            fmt_opt(r.p99_9_us, 0),
            fmt_opt(r.max_ms, 2),
        );
    }

    let _ = writeln!(
        md,
        "\n### Gigue inter-ticks, latence déclenchement & santé\n"
    );
    let _ = writeln!(
        md,
        "| Feed | Symbole | Samples | Skipped ticks obs. | NTP jumps | Jitter p50/p95/max (us) | Trigger p50/p95/max (us) |"
    );
    let _ = writeln!(md, "| :--- | :--- | ---: | ---: | ---: | ---: | ---: |");
    for ft in &t.feed_timings {
        let _ = writeln!(
            md,
            "| {} | {} | {} | {} | {} | {} / {} / {} | {} / {} / {} |",
            ft.feed_label,
            ft.symbol.as_deref().unwrap_or("N/A"),
            ft.book_samples,
            ft.observed_skipped_ticks,
            ft.ntp_jumps_count,
            fmt_opt(ft.inter_tick_jitter_p50_us, 0),
            fmt_opt(ft.inter_tick_jitter_p95_us, 0),
            fmt_opt(ft.inter_tick_jitter_max_us, 0),
            fmt_opt(ft.trigger_latency_p50_us, 0),
            fmt_opt(ft.trigger_latency_p95_us, 0),
            fmt_opt(ft.trigger_latency_max_us, 0),
        );
    }

    let cs = &t.correlated_spikes;
    let _ = writeln!(
        md,
        "\n- **Pics corrélés (>= {} flux, seuil max(2*p95, 250ms)):** `tick_seq_events={}` / `{}` (taux={}), `window_250ms_episodes={}`, `spikes_in_windows={}`",
        cs.min_feeds_threshold,
        cs.correlated_tick_seq_events,
        cs.total_distinct_tick_seqs,
        fmt_opt(cs.correlated_tick_seq_rate, 6),
        cs.correlated_window_250ms_episodes,
        cs.spikes_in_correlated_250ms_windows
    );
    let rl = &t.rate_limit_429;
    let _ = writeln!(
        md,
        "- **HTTP 429 / RateLimited:** `total={}`, `cooccurring_events_1000ms={}`, `clusters_1000ms={}`, `retry_after_ms` min/p50/p95/max = {} / {} / {} / {}\n",
        rl.total_429_events,
        rl.cooccurring_events_1000ms,
        rl.cooccurring_clusters_1000ms,
        fmt_opt(rl.retry_after_min_ms, 1),
        fmt_opt(rl.retry_after_p50_ms, 1),
        fmt_opt(rl.retry_after_p95_ms, 1),
        fmt_opt(rl.retry_after_max_ms, 1)
    );

    if !t.error_breakdown.is_empty() {
        let _ = writeln!(md, "| Feed | Endpoint | ErrorKind | HTTP Status | Count |");
        let _ = writeln!(md, "| :--- | :--- | :--- | ---: | ---: |");
        for eb in &t.error_breakdown {
            let status_s = eb
                .http_status
                .map_or_else(|| "N/A".to_string(), |s| s.to_string());
            let _ = writeln!(
                md,
                "| {} | {} | {} | {} | {} |",
                eb.feed_label, eb.endpoint, eb.error_kind, status_s, eb.count
            );
        }
        let _ = writeln!(md);
    }

    // Volet 2
    let _ = writeln!(
        md,
        "## 2. Horloges, Clock Skew & Fraîcheur Venue (`REQ-DIA-004`)\n"
    );
    let _ = writeln!(
        md,
        "| Feed | Symbole | Alignment | venue_ts % | Frozen rate | Skew p50/p95/MAD (ms) | Drift (ms/h) | BBO chg/sample | BBO chg/s |"
    );
    let _ = writeln!(
        md,
        "| :--- | :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: |"
    );
    for c in &report.volet_2_clock.feeds {
        let vts_pct = if c.total_book_samples > 0 {
            format!(
                "{:.1}%",
                (c.samples_with_venue_ts as f64) * 100.0 / (c.total_book_samples as f64)
            )
        } else {
            "N/A".to_string()
        };
        let _ = writeln!(
            md,
            "| {} | {} | {} | {} | {} | {} / {} / {} | {} | {} | {} |",
            c.feed_label,
            c.symbol.as_deref().unwrap_or("N/A"),
            c.clock_alignment,
            vts_pct,
            fmt_opt(c.frozen_venue_ts_rate, 4),
            fmt_opt(c.skew_p50_ms, 2),
            fmt_opt(c.skew_p95_ms, 2),
            fmt_opt(c.skew_mad_ms, 2),
            fmt_opt(c.skew_drift_ms_per_hour, 3),
            fmt_opt(c.bbo_change_rate_per_sample, 4),
            fmt_opt(c.bbo_change_rate_per_sec, 3),
        );
    }
    let _ = writeln!(md);

    // Volet 3
    let _ = writeln!(
        md,
        "## 3. Gardes de Domaine & Structure du Carnet (`REQ-DIA-005`)\n"
    );
    for bs in &report.volet_3_book_structure {
        let _ = writeln!(md, "### {}\n", bs.symbol);
        if let Some(ref rules) = bs.rules {
            let _ = writeln!(
                md,
                "- **PairRules:** `base_step={}`, `price_step={}` (`fallback={}`), `quote_step={}`, `min_size={}`, `min_notional={}`, `status={}`",
                rules.base_step,
                rules.price_step,
                rules.price_step_fallback,
                rules.quote_step,
                rules.min_order_size,
                rules.min_order_size_quote,
                rules.status
            );
        }
        let _ = writeln!(
            md,
            "- **Qualité carnets:** total=`{}`, valides=`{}`, `crossed_or_locked={}`, `zero_price={}`, `one_sided={}`, `zero_volume={}`, taux exclusion={}",
            bs.total_samples,
            bs.valid_samples,
            bs.crossed_or_locked_count,
            bs.zero_price_count,
            bs.one_sided_or_empty_count,
            bs.zero_volume_count,
            fmt_opt(bs.excluded_invalid_rate, 4)
        );
        let _ = writeln!(
            md,
            "- **Spread (bps):** mean={}, p10={}, p50={}, p90={}, p99={} | **Spread (ticks):** p50={}, p95={} | **BBO order_count moyen:** bid={}, ask={}\n",
            fmt_opt(bs.spread_bps.mean, 3),
            fmt_opt(bs.spread_bps.p10, 3),
            fmt_opt(bs.spread_bps.p50, 3),
            fmt_opt(bs.spread_bps.p90, 3),
            fmt_opt(bs.spread_bps.p99, 3),
            fmt_opt(bs.spread_ticks.p50, 2),
            fmt_opt(bs.spread_ticks.p95, 2),
            fmt_opt(bs.mean_order_count_bid_1, 2),
            fmt_opt(bs.mean_order_count_ask_1, 2),
        );
        let _ = writeln!(
            md,
            "| Niveau | Bid EUR p10 / p50 / p90 | Ask EUR p10 / p50 / p90 |"
        );
        let _ = writeln!(md, "| ---: | ---: | ---: |");
        for d in &bs.depth_eur {
            let _ = writeln!(
                md,
                "| {} | {} / {} / {} | {} / {} / {} |",
                d.level,
                fmt_opt(d.bid_eur_p10, 2),
                fmt_opt(d.bid_eur_p50, 2),
                fmt_opt(d.bid_eur_p90, 2),
                fmt_opt(d.ask_eur_p10, 2),
                fmt_opt(d.ask_eur_p50, 2),
                fmt_opt(d.ask_eur_p90, 2),
            );
        }
        let _ = writeln!(md);
    }

    // Volet 4
    let _ = writeln!(
        md,
        "## 4. Dynamique du Mid-Price & Ratios de Variance (`REQ-DIA-006`)\n"
    );
    for mdyn in &report.volet_4_mid_dynamics {
        let _ = writeln!(
            md,
            "### {} (grille {} s, {} points)\n",
            mdyn.symbol, mdyn.grid_step_secs, mdyn.grid_points_total
        );
        let _ = writeln!(
            md,
            "| Horizon (s) | N | Excl. | Mean (bps) | Std (bps) | p1 / p50 / p99 (bps) | >10 bps | >25 bps | VR(tau) |"
        );
        let _ = writeln!(
            md,
            "| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"
        );
        for h in &mdyn.horizons {
            let _ = writeln!(
                md,
                "| {} | {} | {} | {} | {} | {} / {} / {} | {} ({}) | {} ({}) | {} |",
                h.horizon_secs,
                h.count,
                h.excluded_stale_or_hole,
                fmt_opt(h.mean_bps, 3),
                fmt_opt(h.std_bps, 3),
                fmt_opt(h.p1_bps, 2),
                fmt_opt(h.p50_bps, 2),
                fmt_opt(h.p99_bps, 2),
                h.jumps_gt_10bps_count,
                fmt_opt(h.jumps_gt_10bps_rate, 4),
                h.jumps_gt_25bps_count,
                fmt_opt(h.jumps_gt_25bps_rate, 4),
                fmt_opt(h.variance_ratio, 4),
            );
        }
        let _ = writeln!(md);
    }

    // Volet 5
    let _ = writeln!(
        md,
        "## 5. Flux de Trades & Autocorrélation (`REQ-DIA-007`)\n"
    );
    let _ = writeln!(
        md,
        "| Symbole | Trades | Unknown side % | Trades/min | Taille EUR p50 / p95 | ACF(1) | ACF(2) | ACF(5) | ACF(10) |"
    );
    let _ = writeln!(
        md,
        "| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"
    );
    for tf in &report.volet_5_trade_flow {
        let unk_pct = tf.unknown_side_share.map(|s| s * 100.0);
        let acf_at = |lag: usize| {
            tf.sign_acf
                .iter()
                .find(|r| r.lag == lag)
                .and_then(|r| r.acf)
        };
        let _ = writeln!(
            md,
            "| {} | {} | {}% | {} | {} / {} | {} | {} | {} | {} |",
            tf.symbol,
            tf.total_trades,
            fmt_opt(unk_pct, 2),
            fmt_opt(tf.trades_per_min_global, 2),
            fmt_opt(tf.size_eur_median, 2),
            fmt_opt(tf.size_eur_p95, 2),
            fmt_opt(acf_at(1), 4),
            fmt_opt(acf_at(2), 4),
            fmt_opt(acf_at(5), 4),
            fmt_opt(acf_at(10), 4),
        );
    }
    let _ = writeln!(md);

    // Volet 6
    let mk = &report.volet_6_markout;
    let _ = writeln!(
        md,
        "## 6. Proxy Factuel de Markout Passif (`REQ-DIA-008`, seed=`0x{:016x}`, B={}, bloc={} ms)\n",
        mk.seed, mk.bootstrap_resamples, mk.block_size_ms
    );
    for pm in &mk.pairs {
        let _ = writeln!(
            md,
            "### {} (`clock_alignment = {}`, trades={}, excl_unknown_side={}, excl_no_pre_book={})\n",
            pm.symbol,
            pm.clock_alignment,
            pm.total_trades,
            pm.excluded_unknown_side,
            pm.excluded_no_pre_trade_book
        );
        if let Some(ref w) = pm.warning {
            let _ = writeln!(md, "> **Warning:** {w}\n");
        }
        let _ = writeln!(
            md,
            "| Horizon (s) | N | Blocks | Mean (bps) | Median (bps) | IC 95% (bps) | Excl. stale | Excl. NTP |"
        );
        let _ = writeln!(
            md,
            "| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"
        );
        for h in &pm.horizons {
            let ci_str = match h.overall.ci_95_bps {
                Some([lo, hi]) if lo.is_finite() && hi.is_finite() => format!("[{lo:.3}, {hi:.3}]"),
                _ => "N/A".to_string(),
            };
            let _ = writeln!(
                md,
                "| {} | {} | {} | {} | {} | {} | {} | {} |",
                h.horizon_secs,
                h.overall.count,
                h.overall.n_blocks,
                fmt_opt(h.overall.mean_bps, 3),
                fmt_opt(h.overall.median_bps, 3),
                ci_str,
                h.excluded_stale_post_trade,
                h.excluded_ntp_jump,
            );
        }
        let _ = writeln!(md);
    }

    // Volet 7
    let _ = writeln!(md, "## 7. Prédictibilité Locale OBI (`REQ-DIA-009`)\n");
    for obi in &report.volet_7_obi_predictability {
        let _ = writeln!(md, "### {}\n", obi.symbol);
        for lvl in &obi.levels {
            let _ = writeln!(
                md,
                "#### OBI_{} (samples={}, excl={})\n",
                lvl.level, lvl.total_obi_samples, lvl.excluded_zero_volume_or_invalid
            );
            let _ = writeln!(
                md,
                "| Horizon (s) | Excl. stale | D1 (n / mean bps) | D5 (n / mean bps) | D10 (n / mean bps) |"
            );
            let _ = writeln!(md, "| ---: | ---: | ---: | ---: | ---: |");
            for h in &lvl.horizons {
                let d_str = |dec: u8| -> String {
                    match h.deciles.iter().find(|r| r.decile == dec) {
                        Some(r) => format!("{} / {}", r.count, fmt_opt(r.mean_dm_bps, 3)),
                        None => "0 / N/A".to_string(),
                    }
                };
                let _ = writeln!(
                    md,
                    "| {} | {} | {} | {} | {} |",
                    h.horizon_secs,
                    h.excluded_stale,
                    d_str(1),
                    d_str(5),
                    d_str(10),
                );
            }
            let _ = writeln!(md);
        }
    }

    // Volet 8
    let ll = &report.volet_8_leadlag;
    let _ = writeln!(
        md,
        "## 8. Couplage Inter-Paires Lead-Lag, Hayashi-Yoshida & Réaction Post-Leader (`REQ-DIA-010`)\n"
    );
    let _ = writeln!(
        md,
        "- **Leader:** `{}` | **Pas grille synchrone:** `{} ms`\n",
        ll.leader_symbol.as_deref().unwrap_or("N/A"),
        ll.sync_grid_step_ms
    );

    if !ll.ordered_pairs.is_empty() {
        let _ = writeln!(
            md,
            "| Paire (A -> B) | Sync lag +200ms / +1000ms | HY lag 0ms | HY lag +200ms | HY lag +500ms | HY |rho|>1? |"
        );
        let _ = writeln!(md, "| :--- | ---: | ---: | ---: | ---: | :---: |");
        for op in &ll.ordered_pairs {
            let sync_at = |d: i64| {
                op.sync_cross_corr
                    .iter()
                    .find(|r| r.delta_ms == d)
                    .and_then(|r| r.corr)
            };
            let hy_at = |d: i64| {
                op.hayashi_yoshida
                    .iter()
                    .find(|r| r.delta_ms == d)
                    .and_then(|r| r.corr_hy)
            };
            let any_oob = op.hayashi_yoshida.iter().any(|r| r.out_of_unit_bounds);
            let _ = writeln!(
                md,
                "| {} -> {} | {} / {} | {} | {} | {} | {} |",
                op.symbol_a,
                op.symbol_b,
                fmt_opt(sync_at(200), 4),
                fmt_opt(sync_at(1000), 4),
                fmt_opt(hy_at(0), 4),
                fmt_opt(hy_at(200), 4),
                fmt_opt(hy_at(500), 4),
                if any_oob { "YES" } else { "no" },
            );
        }
        let _ = writeln!(md);
    }

    if !ll.post_leader_reactions.is_empty() {
        let _ = writeln!(
            md,
            "### Réaction post-leader signée (`0 bps` maker / `9 bps` taker)\n"
        );
        let _ = writeln!(
            md,
            "| Suiveur | Seuil (bps) | Triggers | Horizon (ms) | N | Mean / Median / p75 (bps) | Half-spread med (bps) | p75 - HS | p75 - (HS+9bps) |"
        );
        let _ = writeln!(
            md,
            "| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"
        );
        for pr in &ll.post_leader_reactions {
            for h in &pr.horizons {
                let _ = writeln!(
                    md,
                    "| {} | {:.0} | {} | {} | {} | {} / {} / {} | {} | {} | {} |",
                    pr.follower_symbol,
                    pr.threshold_bps,
                    pr.triggers_total,
                    h.horizon_ms,
                    h.valid_count,
                    fmt_opt(h.mean_bps, 3),
                    fmt_opt(h.median_bps, 3),
                    fmt_opt(h.p75_bps, 3),
                    fmt_opt(h.half_spread_median_bps, 3),
                    fmt_opt(h.p75_minus_half_spread_bps, 3),
                    fmt_opt(h.p75_minus_taker_total_bps, 3),
                );
            }
        }
        let _ = writeln!(md);
    }

    md
}

/// Écrit de manière déterministe les fichiers Markdown et JSON.
pub fn write_reports(
    report: &DiagnosticsReport,
    out_md: &Path,
    out_json: &Path,
) -> Result<(), ReportError> {
    let json = render_json(report)?;
    let md = render_markdown(report);

    write_file_ensuring_parent(out_json, json.as_bytes())?;
    write_file_ensuring_parent(out_md, md.as_bytes())?;
    Ok(())
}

fn write_file_ensuring_parent(path: &Path, bytes: &[u8]) -> Result<(), ReportError> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent).map_err(|source| ReportError::Io {
            path: parent.to_path_buf(),
            source,
        })?;
    }
    std::fs::write(path, bytes).map_err(|source| ReportError::Io {
        path: path.to_path_buf(),
        source,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::stats::{CorrelatedSpikesSummary, RateLimit429Summary};

    fn minimal_report(session_id: &str) -> DiagnosticsReport {
        DiagnosticsReport {
            schema_version: 1,
            volet_1_transport: TransportReport {
                session_id: Some(session_id.to_string()),
                files_read: vec!["20261217-10.ndjson".to_string()],
                total_lines_read: 1,
                valid_envelopes: 1,
                malformed_lines: 0,
                truncated_eof_lines: 0,
                seq_id_anomalies: 0,
                session_id_mismatches: 0,
                started_epoch_ms: None,
                ended_epoch_ms: None,
                book_interval_ms: 200,
                trades_interval_ms: 1000,
                health_interval_secs: 60,
                shutdown_reason: None,
                total_records_reported: None,
                dropped_records: 0,
                skipped_ticks_reported: 0,
                fatal_feeds_count: 0,
                ntp_jumps_total: 0,
                endpoint_rtts: Vec::new(),
                feed_timings: Vec::new(),
                correlated_spikes: CorrelatedSpikesSummary {
                    min_feeds_threshold: 3,
                    total_distinct_tick_seqs: 0,
                    candidate_spikes_above_250ms: 0,
                    threshold_exceeded_spikes: 0,
                    correlated_tick_seq_events: 0,
                    correlated_tick_seq_rate: None,
                    correlated_window_250ms_episodes: 0,
                    spikes_in_correlated_250ms_windows: 0,
                },
                error_breakdown: Vec::new(),
                health_summaries: Vec::new(),
                rate_limit_429: RateLimit429Summary {
                    total_429_events: 0,
                    cooccurring_events_1000ms: 0,
                    cooccurring_clusters_1000ms: 0,
                    retry_after_count: 0,
                    retry_after_min_ms: None,
                    retry_after_p50_ms: None,
                    retry_after_p95_ms: None,
                    retry_after_max_ms: None,
                },
            },
            volet_2_clock: ClockReport { feeds: Vec::new() },
            volet_3_book_structure: Vec::new(),
            volet_4_mid_dynamics: Vec::new(),
            volet_5_trade_flow: Vec::new(),
            volet_6_markout: MarkoutReport {
                seed: 1,
                block_size_ms: 10_000,
                bootstrap_resamples: 1000,
                min_blocks_for_ci: 10,
                pairs: Vec::new(),
            },
            volet_7_obi_predictability: Vec::new(),
            volet_8_leadlag: LeadLagReport {
                leader_symbol: None,
                sync_grid_step_ms: 200,
                ordered_pairs: Vec::new(),
                post_leader_reactions: Vec::new(),
            },
        }
    }

    #[test]
    fn render_json_allows_nan_substring_in_session_id_and_rejects_non_finite_floats() {
        let ok_rep = minimal_report("session-NaN-Infinity-test");
        let rendered = render_json(&ok_rep).expect("string literal NaN must not fail");
        assert!(rendered.contains("session-NaN-Infinity-test"));

        let mut bad_rep = minimal_report("clean-session");
        bad_rep.volet_1_transport.rate_limit_429.retry_after_p50_ms = Some(f64::NAN);
        assert!(matches!(
            render_json(&bad_rep),
            Err(ReportError::NonFiniteDetected)
        ));

        bad_rep.volet_1_transport.rate_limit_429.retry_after_p50_ms = Some(f64::INFINITY);
        assert!(matches!(
            render_json(&bad_rep),
            Err(ReportError::NonFiniteDetected)
        ));
    }
}
