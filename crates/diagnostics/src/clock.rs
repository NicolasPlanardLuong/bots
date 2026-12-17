//! Volet 2 — Calibration du *clock skew* horaire θ_h / MAD_h, dérive, fraîcheur venue_ts_ms et Nyquist BBO (`REQ-DIA-004`, `REQ-DIA-008`).

use std::collections::BTreeMap;

use serde::Serialize;

use crate::ingest::{CompactBookRow, IngestedSession};
use crate::stats::{median_and_mad, ols_slope, quantile_r7_sorted, sort_finite};

pub const FROZEN_VENUE_TS_THRESHOLD: f64 = 0.95;

/// Calibration horaire UTC (`hour_bucket = epoch_ms / 3_600_000`) du *clock skew* médian et de sa MAD.
#[derive(Debug, Clone, Serialize)]
pub struct HourlySkewSummary {
    pub utc_hour_bucket: u64,
    pub sample_count: u64,
    pub theta_h_ms: f64,
    pub mad_h_ms: f64,
}

/// Résumé complet de calibration horloge & fraîcheur venue pour un flux (`REQ-DIA-004`).
#[derive(Debug, Clone, Serialize)]
pub struct FeedClockSummary {
    pub feed_label: String,
    pub symbol: Option<String>,
    pub total_book_samples: u64,
    pub samples_with_venue_ts: u64,
    pub consecutive_venue_ts_pairs: u64,
    pub frozen_venue_ts_pairs: u64,
    pub frozen_venue_ts_rate: Option<f64>,
    pub venue_ts_usable: bool,
    pub clock_alignment: String,
    pub skew_min_ms: Option<f64>,
    pub skew_p50_ms: Option<f64>,
    pub skew_p95_ms: Option<f64>,
    pub skew_p99_ms: Option<f64>,
    pub skew_max_ms: Option<f64>,
    pub skew_mad_ms: Option<f64>,
    pub skew_drift_ms_per_hour: Option<f64>,
    pub ntp_jumps_count: u64,
    pub bbo_comparisons_count: u64,
    pub bbo_changes_count: u64,
    pub bbo_change_rate_per_sample: Option<f64>,
    pub bbo_change_rate_per_sec: Option<f64>,
    pub hourly_skews: Vec<HourlySkewSummary>,
}

/// Paramètres de calibration réutilisés par le Volet 6 (`markout.rs`).
#[derive(Debug, Clone)]
pub struct ClockCalibration {
    pub venue_ts_usable: bool,
    pub global_theta_ms: f64,
    pub global_mad_ms: f64,
    pub hourly: BTreeMap<u64, (f64, f64)>,
}

impl ClockCalibration {
    pub fn theta_mad_for_epoch_ms(&self, epoch_ms: u64) -> (f64, f64) {
        let hour = epoch_ms / 3_600_000;
        self.hourly
            .get(&hour)
            .copied()
            .unwrap_or((self.global_theta_ms, self.global_mad_ms))
    }
}

/// Rapport complet du Volet 2 + table de calibration indexée par symbole/flux.
#[derive(Debug, Clone, Serialize)]
pub struct ClockReport {
    pub feeds: Vec<FeedClockSummary>,
}

pub struct ClockAnalysis {
    pub report: ClockReport,
    pub calibration_by_feed: BTreeMap<String, ClockCalibration>,
}

#[inline]
pub fn compute_sample_skew_ms(row: &CompactBookRow) -> Option<f64> {
    if !row.has_venue_ts() {
        return None;
    }
    let diff2 = (row.t_send_epoch_ms as i128) + (row.t_recv_epoch_ms as i128)
        - 2_i128.saturating_mul(row.venue_ts_ms as i128);
    let skew = (diff2 as f64) * 0.5;
    skew.is_finite().then_some(skew)
}

#[inline]
pub fn sample_mid_epoch_ms(row: &CompactBookRow) -> u64 {
    (row.t_send_epoch_ms / 2)
        + (row.t_recv_epoch_ms / 2)
        + ((row.t_send_epoch_ms & 1) & (row.t_recv_epoch_ms & 1))
}

/// Calcule les métriques du Volet 2 (`REQ-DIA-004`) et les calibrations horaires pour le Volet 6.
pub fn compute_clock_analysis(session: &IngestedSession) -> ClockAnalysis {
    let mut feeds_out = Vec::new();
    let mut calibration_by_feed = BTreeMap::new();

    for (label, feed) in &session.feeds {
        let total_book_samples = feed.books.len() as u64;
        let mut samples_with_venue_ts: u64 = 0;
        let mut consecutive_pairs: u64 = 0;
        let mut frozen_pairs: u64 = 0;
        let mut prev_venue_ts: Option<u64> = None;

        let mut all_skews: Vec<f64> = Vec::new();
        let mut by_hour: BTreeMap<u64, Vec<f64>> = BTreeMap::new();

        for row in &feed.books {
            if let Some(skew) = compute_sample_skew_ms(row) {
                samples_with_venue_ts += 1;
                all_skews.push(skew);
                let hour_bucket = sample_mid_epoch_ms(row) / 3_600_000;
                by_hour.entry(hour_bucket).or_default().push(skew);

                if let Some(prev_v) = prev_venue_ts {
                    consecutive_pairs += 1;
                    if prev_v == row.venue_ts_ms {
                        frozen_pairs += 1;
                    }
                }
                prev_venue_ts = Some(row.venue_ts_ms);
            } else {
                prev_venue_ts = None;
            }
        }

        let frozen_rate = if consecutive_pairs > 0 {
            Some((frozen_pairs as f64) / (consecutive_pairs as f64))
        } else {
            None
        };

        let venue_ts_usable = total_book_samples > 0
            && samples_with_venue_ts * 2 >= total_book_samples
            && frozen_rate.unwrap_or(0.0) < FROZEN_VENUE_TS_THRESHOLD;

        let sorted_skews = sort_finite(&all_skews);
        let skew_min_ms = quantile_r7_sorted(&sorted_skews, 0.0);
        let skew_p50_ms = quantile_r7_sorted(&sorted_skews, 0.50);
        let skew_p95_ms = quantile_r7_sorted(&sorted_skews, 0.95);
        let skew_p99_ms = quantile_r7_sorted(&sorted_skews, 0.99);
        let skew_max_ms = quantile_r7_sorted(&sorted_skews, 1.0);
        let global_med_mad = median_and_mad(&all_skews);
        let skew_mad_ms = global_med_mad.map(|(_, mad)| mad);

        let mut hourly_skews = Vec::new();
        let mut hourly_map = BTreeMap::new();
        let mut drift_points = Vec::new();
        for (hour_bucket, vals) in by_hour {
            if let Some((theta_h, mad_h)) = median_and_mad(&vals) {
                hourly_skews.push(HourlySkewSummary {
                    utc_hour_bucket: hour_bucket,
                    sample_count: vals.len() as u64,
                    theta_h_ms: theta_h,
                    mad_h_ms: mad_h,
                });
                hourly_map.insert(hour_bucket, (theta_h, mad_h));
                drift_points.push((hour_bucket as f64, theta_h));
            }
        }

        let skew_drift_ms_per_hour = ols_slope(&drift_points);

        let bbo_change_rate_per_sample = if feed.bbo_comparisons_count > 0 {
            Some((feed.bbo_changes_count as f64) / (feed.bbo_comparisons_count as f64))
        } else {
            None
        };
        let bbo_change_rate_per_sec = match (feed.first_book_mono_us, feed.last_book_mono_us) {
            (Some(t0), Some(t1)) if t1 > t0 && feed.bbo_comparisons_count > 0 => {
                let dur_secs = ((t1 - t0) as f64) / 1_000_000.0;
                let rate = (feed.bbo_changes_count as f64) / dur_secs;
                rate.is_finite().then_some(rate)
            }
            _ => None,
        };

        let (global_theta_ms, global_mad_ms) = global_med_mad.unwrap_or((0.0, 0.0));
        calibration_by_feed.insert(
            label.clone(),
            ClockCalibration {
                venue_ts_usable,
                global_theta_ms,
                global_mad_ms,
                hourly: hourly_map,
            },
        );

        feeds_out.push(FeedClockSummary {
            feed_label: label.clone(),
            symbol: feed.symbol.as_ref().map(|s| s.as_hyphenated()),
            total_book_samples,
            samples_with_venue_ts,
            consecutive_venue_ts_pairs: consecutive_pairs,
            frozen_venue_ts_pairs: frozen_pairs,
            frozen_venue_ts_rate: frozen_rate,
            venue_ts_usable,
            clock_alignment: if venue_ts_usable {
                "calibrated".to_string()
            } else {
                "uncalibrated".to_string()
            },
            skew_min_ms,
            skew_p50_ms,
            skew_p95_ms,
            skew_p99_ms,
            skew_max_ms,
            skew_mad_ms,
            skew_drift_ms_per_hour,
            ntp_jumps_count: feed.ntp_jumps.len() as u64,
            bbo_comparisons_count: feed.bbo_comparisons_count,
            bbo_changes_count: feed.bbo_changes_count,
            bbo_change_rate_per_sample,
            bbo_change_rate_per_sec,
            hourly_skews,
        });
    }

    ClockAnalysis {
        report: ClockReport { feeds: feeds_out },
        calibration_by_feed,
    }
}
