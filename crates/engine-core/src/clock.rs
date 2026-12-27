//! Estimateur live de *clock skew* `(theta_h, mad_h_ms)`, détection d'horloge venue figée,
//! sauts NTP et gardes pré-trade (`REQ-ROL-005`, `REQ-RSK-007`, `REQ-EXE-006`, Nit 3).
//!
//! Zéro `unsafe`, zéro `.unwrap()`/`.expect()`/`panic!()`/`slice[i]` hors tests.

use std::collections::VecDeque;

use crate::exec_record::ClockAlignment;

/// Fenêtre glissante de l'estimateur live `(theta_h, mad_h_ms)` : `3600 s` (`REQ-ROL-005`).
pub const CLOCK_WINDOW_MS: u64 = 3_600_000;
/// Nombre minimal d'updates BBO distincts consécutifs de `venue_ts_ms` identique signalant un gel.
pub const FROZEN_VENUE_TS_THRESHOLD_COUNT: usize = 10;
/// Marge d'horloge minimale en ms (`max(50, ...)`).
pub const MIN_CLOCK_EPSILON_MS: u64 = 50;
/// Capacité par défaut du tampon de skew (absorbe jusqu'à `36_000` obs / heure à `100 ms`).
pub const DEFAULT_MAX_SKEW_SAMPLES: usize = 36_000;
/// Nombre initial d'échantillons `skew` ingérés à pleine cadence avant sous-échantillonnage `1 Hz`.
pub const CLOCK_COLD_INGEST_COUNT: usize = 64;
/// Période de sous-échantillonnage des observations `skew` après convergence à froid (`1 Hz`).
pub const CLOCK_SKEW_SUBSAMPLE_US: u64 = 1_000_000;
/// Période minimale de recalcul de `(theta_h, mad_h_ms)` en régime établi (`5 s`).
pub const CLOCK_STATS_RECOMPUTE_INTERVAL_US: u64 = 5_000_000;
/// Plafond de préallocation indicative (en secondes) pour une fenêtre `<= 4096 s`.
const MAX_PREALLOC_WINDOW_SECS: u64 = 4_096;
/// Capacité par défaut de l'historique des sauts NTP.
pub const DEFAULT_MAX_NTP_JUMPS: usize = 1_024;
/// Borne sûre pour cast `f64 -> i128` : `i64::MAX as f64` vaut exactement `2^63` en IEEE-754
/// (`2^63 - 1` est arrondi vers le haut), borne exacte et sans saturation en `i128` (Nit 3).
const MAX_SAFE_THETA_ABS_F64: f64 = i64::MAX as f64;
/// Borne stricte `< 2^64` afin d'éviter toute saturation à `u64::MAX` lors du cast `f64 -> u64`.
const STRICT_U64_MAX_PLUS_1_F64: f64 = 18_446_744_073_709_551_616.0; // 2^64 exact en IEEE-754

/// Intervalle monotone/epoch encadrant un saut NTP détecté (`REQ-RSK-007`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NtpJumpSpan {
    pub prev_mono_us: u64,
    pub cur_mono_us: u64,
    pub prev_epoch_ms: u64,
    pub cur_epoch_ms: u64,
    pub delta_ms: i128,
}

impl NtpJumpSpan {
    /// Indique si l'intervalle monotone `[a_mono_us, b_mono_us]` chevauche ce saut NTP.
    #[inline]
    pub fn overlaps_mono(&self, a_mono_us: u64, b_mono_us: u64) -> bool {
        let lo = a_mono_us.min(b_mono_us);
        let hi = a_mono_us.max(b_mono_us);
        let j_lo = self.prev_mono_us.min(self.cur_mono_us);
        let j_hi = self.prev_mono_us.max(self.cur_mono_us);
        lo < j_hi && j_lo < hi
    }

    /// Indique si l'intervalle aligné `[epoch_start_ms, epoch_end_ms]` chevauche ce saut NTP.
    /// Fail-closed (`true`) si `theta_h_ms` ou les bornes décalées ne sont pas finis.
    #[inline]
    pub fn overlaps_epoch(&self, epoch_start_ms: u64, epoch_end_ms: u64, theta_h_ms: f64) -> bool {
        if !theta_h_ms.is_finite() {
            return true;
        }
        let e_lo = epoch_start_ms.min(epoch_end_ms) as f64;
        let e_hi = epoch_start_ms.max(epoch_end_ms) as f64;
        let j1 = (self.prev_epoch_ms as f64) - theta_h_ms;
        let j2 = (self.cur_epoch_ms as f64) - theta_h_ms;
        if !j1.is_finite() || !j2.is_finite() {
            return true;
        }
        let j_lo = j1.min(j2);
        let j_hi = j1.max(j2);
        e_lo < j_hi && j_lo < e_hi
    }
}

/// Vérifie explicitement toutes les gardes **Nit 3** avant tout cast `as i128` ou `ceil(...) as u64`.
#[inline]
pub fn validate_nit3_clock_params(theta_h: f64, mad_h_ms: f64, rtt_p95_ms: f64) -> bool {
    let two_mad = 2.0 * mad_h_ms;
    theta_h.is_finite()
        && theta_h.round().is_finite()
        && theta_h.round().abs() <= MAX_SAFE_THETA_ABS_F64
        && mad_h_ms.is_finite()
        && mad_h_ms >= 0.0
        && two_mad.is_finite()
        && rtt_p95_ms.is_finite()
        && rtt_p95_ms >= 0.0
}

/// Convertit une valeur `f64` non négative en `u64` via `ceil`, sans débordement ni UB.
/// Retourne `None` si non finie, `< 0.0` ou `>= 2^64`.
#[inline]
fn ceil_to_u64_checked(val: f64) -> Option<u64> {
    if !val.is_finite() || val < 0.0 {
        return None;
    }
    let ceiled = val.ceil();
    if !ceiled.is_finite() || ceiled < 0.0 || ceiled >= STRICT_U64_MAX_PLUS_1_F64 {
        return None;
    }
    Some(ceiled as u64)
}

/// Conversion exacte et saturante `t_venue_ms(t_local_ms)` (`REQ-EXE-001`, `REQ-EXE-006`, Nit 3).
#[inline]
pub fn compute_t_venue_ms(t_local_ms: u64, theta_h_i128: i128) -> u64 {
    i128::from(t_local_ms)
        .saturating_sub(theta_h_i128)
        .clamp(0, i128::from(u64::MAX)) as u64
}

/// Instantané immuable de calibration horloge utilisé par `markout`, `private_trades` et les gardes pré-trade.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ClockSnapshot {
    alignment: ClockAlignment,
    theta_h_ms: f64,
    theta_h_i128: Option<i128>,
    mad_h_ms: f64,
    eps_clock_ms: u64,
    degraded_reason: Option<&'static str>,
}

impl ClockSnapshot {
    /// Construit un instantané validé selon les gardes **Nit 3** (fail-closed vers `Uncalibrated`).
    pub fn from_estimate(
        venue_ts_usable: bool,
        theta_h_ms: f64,
        mad_h_ms: f64,
        rtt_p95_ms: f64,
        client_request_timeout_ms: u64,
    ) -> Self {
        let uncal_eps = ceil_to_u64_checked(rtt_p95_ms)
            .map(|v| MIN_CLOCK_EPSILON_MS.max(v))
            .unwrap_or_else(|| MIN_CLOCK_EPSILON_MS.max(client_request_timeout_ms));

        if !venue_ts_usable {
            return Self {
                alignment: ClockAlignment::Uncalibrated,
                theta_h_ms: 0.0,
                theta_h_i128: None,
                mad_h_ms: 0.0,
                eps_clock_ms: uncal_eps,
                degraded_reason: Some("venue_ts_absent_or_frozen"),
            };
        }

        if !validate_nit3_clock_params(theta_h_ms, mad_h_ms, rtt_p95_ms) {
            return Self {
                alignment: ClockAlignment::Uncalibrated,
                theta_h_ms: 0.0,
                theta_h_i128: None,
                mad_h_ms: 0.0,
                eps_clock_ms: uncal_eps,
                degraded_reason: Some("nit3_invalid_clock_params"),
            };
        }

        let Some(eps_cal) =
            ceil_to_u64_checked(2.0 * mad_h_ms).map(|v| MIN_CLOCK_EPSILON_MS.max(v))
        else {
            return Self {
                alignment: ClockAlignment::Uncalibrated,
                theta_h_ms: 0.0,
                theta_h_i128: None,
                mad_h_ms: 0.0,
                eps_clock_ms: uncal_eps,
                degraded_reason: Some("eps_clock_overflow"),
            };
        };

        let theta_h_i128 = theta_h_ms.round() as i128;
        Self {
            alignment: ClockAlignment::Calibrated,
            theta_h_ms,
            theta_h_i128: Some(theta_h_i128),
            mad_h_ms,
            eps_clock_ms: eps_cal,
            degraded_reason: None,
        }
    }

    #[inline]
    pub const fn alignment(&self) -> ClockAlignment {
        self.alignment
    }

    #[inline]
    pub const fn is_calibrated(&self) -> bool {
        matches!(self.alignment, ClockAlignment::Calibrated)
    }

    #[inline]
    pub const fn theta_h_ms(&self) -> f64 {
        self.theta_h_ms
    }

    #[inline]
    pub const fn theta_h_i128(&self) -> Option<i128> {
        self.theta_h_i128
    }

    #[inline]
    pub const fn mad_h_ms(&self) -> f64 {
        self.mad_h_ms
    }

    #[inline]
    pub const fn eps_clock_ms(&self) -> u64 {
        self.eps_clock_ms
    }

    #[inline]
    pub const fn degraded_reason(&self) -> Option<&'static str> {
        self.degraded_reason
    }

    /// `eff_overlap_ms = max(private_trades_overlap_ms, eps_clock_ms)` (`REQ-EXE-006`).
    #[inline]
    pub fn eff_overlap_ms(&self, private_trades_overlap_ms: u64) -> u64 {
        private_trades_overlap_ms.max(self.eps_clock_ms)
    }

    /// Conversion `t_venue_ms(t_local_ms)` ; en `Uncalibrated`, retourne `t_local_ms` (attribution `(3)` seule).
    #[inline]
    pub fn t_venue_ms(&self, t_local_ms: u64) -> u64 {
        match (self.alignment, self.theta_h_i128) {
            (ClockAlignment::Calibrated, Some(theta_i128)) => {
                compute_t_venue_ms(t_local_ms, theta_i128)
            }
            _ => t_local_ms,
        }
    }

    /// Aligne un horodatage local de réception en temps venue estimé (`f64`), ou `None` si non fini.
    #[inline]
    pub fn align_epoch_ms_f64(&self, t_recv_epoch_ms: u64) -> Option<f64> {
        let aligned = if self.is_calibrated() {
            (t_recv_epoch_ms as f64) - self.theta_h_ms
        } else {
            t_recv_epoch_ms as f64
        };
        aligned.is_finite().then_some(aligned)
    }

    /// Garde pré-trade stricte (`REQ-ROL-005`) :
    /// - En `Calibrated` : `(t_recv_epoch_ms - theta_h) < trade_ts_ms - eps_clock_ms && venue_ts_ms < trade_ts_ms`
    /// - En `Uncalibrated` : `t_recv_epoch_ms < trade_ts_ms - eps_clock_ms`
    ///   (plus vérification de fraîcheur `trade_ts_ms - aligned <= max_stale_ms`).
    pub fn is_book_pre_trade_valid(
        &self,
        t_recv_epoch_ms: u64,
        venue_ts_ms: Option<u64>,
        trade_ts_ms: u64,
        max_stale_ms: u64,
    ) -> bool {
        let Some(aligned) = self.align_epoch_ms_f64(t_recv_epoch_ms) else {
            return false;
        };
        let t_i = trade_ts_ms as f64;
        let eps = self.eps_clock_ms as f64;
        if aligned >= t_i - eps {
            return false;
        }
        if t_i - aligned > max_stale_ms as f64 {
            return false;
        }
        if self.is_calibrated() {
            let Some(vts) = venue_ts_ms else {
                return false;
            };
            if vts >= trade_ts_ms {
                return false;
            }
        }
        true
    }
}

#[derive(Debug, Clone, Copy)]
struct SkewSample {
    t_mono_us: u64,
    skew_ms: f64,
}

/// Résultat de l'observation d'un update carnet sur l'estimateur live.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClockObservationResult {
    pub ntp_jump: Option<NtpJumpSpan>,
    pub venue_ts_frozen: bool,
    pub venue_ts_absent: bool,
}

/// Estimateur live glissant `3600 s` de `(theta_h, mad_h_ms)`, détection gel et sauts NTP.
#[derive(Debug, Clone)]
pub struct LiveClockEstimator {
    window_us: u64,
    max_samples: usize,
    max_ntp_jumps: usize,
    ntp_jump_threshold_ms: u64,
    client_request_timeout_ms: u64,
    samples: VecDeque<SkewSample>,
    scratch_vals: Vec<f64>,
    scratch_devs: Vec<f64>,
    cached_stats: Option<(f64, f64)>,
    last_skew_stored_mono_us: Option<u64>,
    last_stats_recompute_mono_us: Option<u64>,
    ntp_jumps: VecDeque<NtpJumpSpan>,
    prev_offset: Option<(u64, u64, i128)>,
    prev_venue_ts_ms: Option<u64>,
    consecutive_same_venue_ts_distinct_bbo: usize,
    venue_ts_frozen: bool,
    last_venue_ts_present: bool,
    has_ever_seen_venue_ts: bool,
}

impl LiveClockEstimator {
    /// Crée un estimateur configuré avec la fenêtre normative `3600 s`.
    pub fn new(ntp_jump_threshold_ms: u64, client_request_timeout_ms: u64) -> Self {
        Self::with_limits(
            CLOCK_WINDOW_MS,
            DEFAULT_MAX_SKEW_SAMPLES,
            DEFAULT_MAX_NTP_JUMPS,
            ntp_jump_threshold_ms,
            client_request_timeout_ms,
        )
    }

    /// Crée un estimateur avec capacités bornées explicites (utile aux tests déterministes).
    pub fn with_limits(
        window_ms: u64,
        max_samples: usize,
        max_ntp_jumps: usize,
        ntp_jump_threshold_ms: u64,
        client_request_timeout_ms: u64,
    ) -> Self {
        let cap_samples = max_samples.max(1);
        let cap_jumps = max_ntp_jumps.max(1);
        let window_us = window_ms.saturating_mul(1_000);
        let expected_cap = CLOCK_COLD_INGEST_COUNT
            .saturating_add(
                (window_us / CLOCK_SKEW_SUBSAMPLE_US).min(MAX_PREALLOC_WINDOW_SECS) as usize,
            )
            .min(cap_samples);
        Self {
            window_us,
            max_samples: cap_samples,
            max_ntp_jumps: cap_jumps,
            ntp_jump_threshold_ms,
            client_request_timeout_ms,
            samples: VecDeque::with_capacity(expected_cap),
            scratch_vals: Vec::with_capacity(expected_cap),
            scratch_devs: Vec::with_capacity(expected_cap),
            cached_stats: None,
            last_skew_stored_mono_us: None,
            last_stats_recompute_mono_us: None,
            ntp_jumps: VecDeque::with_capacity(cap_jumps.min(64)),
            prev_offset: None,
            prev_venue_ts_ms: None,
            consecutive_same_venue_ts_distinct_bbo: 0,
            venue_ts_frozen: false,
            last_venue_ts_present: false,
            has_ever_seen_venue_ts: false,
        }
    }

    #[inline]
    fn is_usable(&self) -> bool {
        self.has_ever_seen_venue_ts
            && self.last_venue_ts_present
            && !self.venue_ts_frozen
            && !self.samples.is_empty()
    }

    fn recompute_cached_stats(&mut self, now_mono_us: u64) {
        self.scratch_vals.clear();
        for s in &self.samples {
            if s.skew_ms.is_finite() {
                self.scratch_vals.push(s.skew_ms);
            }
        }
        self.cached_stats =
            median_and_mad_with_scratch(&mut self.scratch_vals, &mut self.scratch_devs);
        self.last_stats_recompute_mono_us = Some(now_mono_us);
    }

    /// Détecte un éventuel saut NTP `|Δ(epoch_ms - mono_us/1000)| > ntp_jump_ms` (`REQ-RSK-007`).
    pub fn detect_ntp_jump(&mut self, mono_us: u64, epoch_ms: u64) -> Option<NtpJumpSpan> {
        let cur_offset = i128::from(epoch_ms) - i128::from(mono_us / 1_000);
        let mut jump_out = None;

        if let Some((prev_mono_us, prev_epoch_ms, prev_offset)) = self.prev_offset {
            let delta_ms = cur_offset.saturating_sub(prev_offset);
            if delta_ms.unsigned_abs() > u128::from(self.ntp_jump_threshold_ms) {
                let span = NtpJumpSpan {
                    prev_mono_us,
                    cur_mono_us: mono_us,
                    prev_epoch_ms,
                    cur_epoch_ms: epoch_ms,
                    delta_ms,
                };
                if self.ntp_jumps.len() >= self.max_ntp_jumps {
                    self.ntp_jumps.pop_front();
                }
                self.ntp_jumps.push_back(span);
                jump_out = Some(span);
            }
        }

        self.prev_offset = Some((mono_us, epoch_ms, cur_offset));
        jump_out
    }

    /// Observe un update carnet (envoi/réception epoch ms, horloge monotone, `venue_ts_ms` optionnel,
    /// et indicateur `bbo_distinct` vrai lorsque le BBO diffère du précédent update).
    pub fn observe_book_sample(
        &mut self,
        t_send_epoch_ms: u64,
        t_recv_epoch_ms: u64,
        t_recv_mono_us: u64,
        venue_ts_ms: Option<u64>,
        bbo_distinct: bool,
    ) -> ClockObservationResult {
        let was_usable = self.is_usable();
        let ntp_jump = self.detect_ntp_jump(t_recv_mono_us, t_recv_epoch_ms);
        let (evicted, emptied) = self.prune_old_samples(t_recv_mono_us);

        let Some(vts) = venue_ts_ms else {
            self.last_venue_ts_present = false;
            self.prev_venue_ts_ms = None;
            self.consecutive_same_venue_ts_distinct_bbo = 0;
            if emptied || self.samples.is_empty() {
                self.cached_stats = None;
                self.last_skew_stored_mono_us = None;
                self.last_stats_recompute_mono_us = None;
            }
            return ClockObservationResult {
                ntp_jump,
                venue_ts_frozen: self.venue_ts_frozen,
                venue_ts_absent: true,
            };
        };

        self.has_ever_seen_venue_ts = true;
        self.last_venue_ts_present = true;

        match self.prev_venue_ts_ms {
            None => {
                self.prev_venue_ts_ms = Some(vts);
                self.consecutive_same_venue_ts_distinct_bbo = 1;
                self.venue_ts_frozen = false;
            }
            Some(prev) if prev == vts => {
                if bbo_distinct {
                    self.consecutive_same_venue_ts_distinct_bbo = self
                        .consecutive_same_venue_ts_distinct_bbo
                        .saturating_add(1);
                }
                if self.consecutive_same_venue_ts_distinct_bbo >= FROZEN_VENUE_TS_THRESHOLD_COUNT {
                    self.venue_ts_frozen = true;
                }
            }
            Some(_) => {
                self.prev_venue_ts_ms = Some(vts);
                self.consecutive_same_venue_ts_distinct_bbo = 1;
                self.venue_ts_frozen = false;
            }
        }

        let diff2 = i128::from(t_send_epoch_ms)
            .saturating_add(i128::from(t_recv_epoch_ms))
            .saturating_sub(2_i128.saturating_mul(i128::from(vts)));
        let skew_ms = (diff2 as f64) * 0.5;
        let mut stored_skew = false;
        if skew_ms.is_finite() {
            // Ingestion complète à froid (`len < 64`), puis sous-échantillonnage `1 Hz` (`<= 3 664` éch. / 3 600 s).
            let should_store = self.samples.len() < CLOCK_COLD_INGEST_COUNT
                || self.last_skew_stored_mono_us.is_none_or(|last| {
                    t_recv_mono_us.saturating_sub(last) >= CLOCK_SKEW_SUBSAMPLE_US
                });
            if should_store {
                if self.samples.len() >= self.max_samples {
                    self.samples.pop_front();
                }
                self.samples.push_back(SkewSample {
                    t_mono_us: t_recv_mono_us,
                    skew_ms,
                });
                self.last_skew_stored_mono_us = Some(t_recv_mono_us);
                stored_skew = true;
            }
        }

        let is_usable_now = self.is_usable();
        if !is_usable_now {
            if self.samples.is_empty() {
                self.cached_stats = None;
                self.last_skew_stored_mono_us = None;
                self.last_stats_recompute_mono_us = None;
            }
        } else {
            let alignment_transition = was_usable != is_usable_now;
            let recompute_due = self.last_stats_recompute_mono_us.is_none_or(|last| {
                t_recv_mono_us.saturating_sub(last) >= CLOCK_STATS_RECOMPUTE_INTERVAL_US
            });
            let needs_recompute = self.cached_stats.is_none()
                || alignment_transition
                || emptied
                || (self.samples.len() <= CLOCK_COLD_INGEST_COUNT && (stored_skew || evicted > 0))
                || ((stored_skew || evicted > 0) && recompute_due);
            if needs_recompute {
                self.recompute_cached_stats(t_recv_mono_us);
            }
        }

        ClockObservationResult {
            ntp_jump,
            venue_ts_frozen: self.venue_ts_frozen,
            venue_ts_absent: false,
        }
    }

    fn prune_old_samples(&mut self, now_mono_us: u64) -> (usize, bool) {
        let had_samples = !self.samples.is_empty();
        let cutoff = now_mono_us.saturating_sub(self.window_us);
        let mut evicted = 0usize;
        while let Some(front) = self.samples.front() {
            if front.t_mono_us < cutoff {
                self.samples.pop_front();
                evicted = evicted.saturating_add(1);
            } else {
                break;
            }
        }
        let emptied = had_samples && self.samples.is_empty();
        if emptied {
            self.cached_stats = None;
            self.last_skew_stored_mono_us = None;
            self.last_stats_recompute_mono_us = None;
        }
        (evicted, emptied)
    }

    /// Indique si l'intervalle monotone `[a_mono_us, b_mono_us]` traverse un saut NTP enregistré.
    pub fn crosses_ntp_jump(&self, a_mono_us: u64, b_mono_us: u64) -> bool {
        self.ntp_jumps
            .iter()
            .any(|span| span.overlaps_mono(a_mono_us, b_mono_us))
    }

    /// Indique si l'intervalle monotone ou epoch traverse un saut NTP enregistré.
    pub fn crosses_ntp_jump_any(
        &self,
        a_mono_us: u64,
        b_mono_us: u64,
        epoch_start_ms: u64,
        epoch_end_ms: u64,
        theta_h_ms: f64,
    ) -> bool {
        self.ntp_jumps.iter().any(|span| {
            span.overlaps_mono(a_mono_us, b_mono_us)
                || span.overlaps_epoch(epoch_start_ms, epoch_end_ms, theta_h_ms)
        })
    }

    /// Liste des sauts NTP enregistrés (ordre chronologique).
    pub fn ntp_jumps(&self) -> impl Iterator<Item = &NtpJumpSpan> {
        self.ntp_jumps.iter()
    }

    /// Nombre de sauts NTP mémorisés dans le tampon borné.
    pub fn ntp_jumps_len(&self) -> usize {
        self.ntp_jumps.len()
    }

    /// Nombre d'échantillons actifs dans la fenêtre `3600 s`.
    pub fn sample_count(&self) -> usize {
        self.samples.len()
    }

    /// Lecture pure `O(1)` sans allocation ni tri de `(theta_h, mad_h_ms)` avec gardes **Nit 3**.
    pub fn snapshot(&self, rtt_p95_ms: f64) -> ClockSnapshot {
        if !self.is_usable() {
            return ClockSnapshot::from_estimate(
                false,
                0.0,
                0.0,
                rtt_p95_ms,
                self.client_request_timeout_ms,
            );
        }

        let Some((theta_h, mad_h)) = self.cached_stats else {
            return ClockSnapshot::from_estimate(
                false,
                0.0,
                0.0,
                rtt_p95_ms,
                self.client_request_timeout_ms,
            );
        };

        ClockSnapshot::from_estimate(
            true,
            theta_h,
            mad_h,
            rtt_p95_ms,
            self.client_request_timeout_ms,
        )
    }
}

/// Médiane exacte R-7 (`p = 0.5`) en temps linéaire `O(n)` sans allocation via `select_nth_unstable_by`.
fn median_inplace_f64(buf: &mut [f64]) -> Option<f64> {
    let n = buf.len();
    if n == 0 {
        return None;
    }
    if n == 1 {
        let v = buf.first().copied()?;
        return v.is_finite().then_some(v);
    }
    let hi_idx = n / 2;
    let (left, hi_ref, _) = buf.select_nth_unstable_by(hi_idx, f64::total_cmp);
    let hi = *hi_ref;
    let val = if n.is_multiple_of(2) {
        let lo = left.iter().copied().max_by(f64::total_cmp)?;
        lo + 0.5 * (hi - lo)
    } else {
        hi
    };
    val.is_finite().then_some(val)
}

/// Médiane et MAD (médiane des écarts absolus) en `O(n)` en réutilisant les tampons de travail préalloués.
fn median_and_mad_with_scratch(
    scratch_vals: &mut [f64],
    scratch_devs: &mut Vec<f64>,
) -> Option<(f64, f64)> {
    let med = median_inplace_f64(scratch_vals)?;
    scratch_devs.clear();
    for &v in scratch_vals.iter() {
        let d = (v - med).abs();
        if !d.is_finite() {
            return None;
        }
        scratch_devs.push(d);
    }
    let mad = median_inplace_f64(scratch_devs.as_mut_slice())?;
    (med.is_finite() && mad.is_finite()).then_some((med, mad))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn theta_mad_rolling_window_and_pre_trade_guard() {
        let mut est = LiveClockEstimator::new(50, 4_000);
        // Avant tout échantillon : Uncalibrated
        let snap0 = est.snapshot(35.0);
        assert_eq!(snap0.alignment(), ClockAlignment::Uncalibrated);
        assert_eq!(snap0.eps_clock_ms(), 50);

        // Skew exact = +100 ms (local en avance de 100 ms sur venue)
        for i in 0..5u64 {
            let t_send = 1_000_000 + i * 200;
            let t_recv = t_send + 20;
            let venue_ts = (t_send + t_recv) / 2 - 100;
            let res = est.observe_book_sample(
                t_send,
                t_recv,
                1_000_000 + i * 200_000,
                Some(venue_ts),
                true,
            );
            assert!(res.ntp_jump.is_none());
            assert!(!res.venue_ts_frozen);
        }

        let snap = est.snapshot(30.0);
        assert_eq!(snap.alignment(), ClockAlignment::Calibrated);
        assert!((snap.theta_h_ms() - 100.0).abs() < 1e-9);
        assert!((snap.mad_h_ms() - 0.0).abs() < 1e-9);
        assert_eq!(snap.eps_clock_ms(), 50);
        assert_eq!(snap.eff_overlap_ms(5_000), 5_000);
        assert_eq!(snap.t_venue_ms(1_001_000), 1_000_900);

        // Garde pré-trade stricte : (t_recv - theta_h) < t_i - eps_clock_ms && venue_ts_ms < t_i
        assert!(snap.is_book_pre_trade_valid(1_001_000, Some(1_000_890), 1_000_951, 5_000));
        // Échec marge eps_clock_ms (1_000_900 >= 1_000_950 - 50)
        assert!(!snap.is_book_pre_trade_valid(1_001_000, Some(1_000_890), 1_000_950, 5_000));
        // Échec venue_ts_ms >= trade_ts_ms
        assert!(!snap.is_book_pre_trade_valid(1_001_000, Some(1_000_960), 1_000_960, 5_000));
        // Expiration de fenêtre 3600 s : un nouvel échantillon à +3601 s purge les anciens
        let later_mono = 1_000_000 + 3_601_000_000;
        let later_epoch = 1_000_000 + 3_601_000;
        est.observe_book_sample(
            later_epoch,
            later_epoch + 20,
            later_mono,
            Some(later_epoch + 10 - 250),
            true,
        );
        assert_eq!(est.sample_count(), 1);
        let snap_later = est.snapshot(30.0);
        assert!((snap_later.theta_h_ms() - 250.0).abs() < 1e-9);
    }

    #[test]
    fn frozen_venue_clock_after_10_distinct_bbo_updates() {
        let mut est = LiveClockEstimator::new(50, 4_000);
        let fixed_vts = 1_000_000;

        for i in 0..9u64 {
            let t = 1_000_000 + i * 200;
            let res =
                est.observe_book_sample(t, t + 10, 1_000_000 + i * 200_000, Some(fixed_vts), true);
            assert!(!res.venue_ts_frozen);
        }
        assert_eq!(est.snapshot(25.0).alignment(), ClockAlignment::Calibrated);

        // Un update BBO identique (bbo_distinct = false) ne déclenche pas le gel
        let t_same = 1_000_000 + 9 * 200;
        let res_same = est.observe_book_sample(
            t_same,
            t_same + 10,
            1_000_000 + 9 * 200_000,
            Some(fixed_vts),
            false,
        );
        assert!(!res_same.venue_ts_frozen);

        // Le 10e update BBO distinct avec même venue_ts_ms dégrade en Uncalibrated
        let t_10 = 1_000_000 + 10 * 200;
        let res_10 = est.observe_book_sample(
            t_10,
            t_10 + 10,
            1_000_000 + 10 * 200_000,
            Some(fixed_vts),
            true,
        );
        assert!(res_10.venue_ts_frozen);
        let snap = est.snapshot(80.5);
        assert_eq!(snap.alignment(), ClockAlignment::Uncalibrated);
        assert_eq!(snap.eps_clock_ms(), 81);
    }

    #[test]
    fn ntp_jump_detection_and_span_overlap() {
        let mut est = LiveClockEstimator::new(50, 4_000);
        assert!(est.detect_ntp_jump(1_000_000, 1_700_000_000_000).is_none());
        // Drift 40 ms <= 50 ms : pas de saut
        assert!(est.detect_ntp_jump(2_000_000, 1_700_000_001_040).is_none());
        // Saut +51 ms : détecté
        let jump = est.detect_ntp_jump(3_000_000, 1_700_000_002_091).unwrap();
        assert_eq!(jump.delta_ms, 51);
        assert_eq!(est.ntp_jumps_len(), 1);
        assert!(est.crosses_ntp_jump(2_500_000, 3_500_000));
        assert!(!est.crosses_ntp_jump(1_000_000, 2_000_000));
        // overlaps_epoch fail-closed lorsque theta_h_ms n'est pas fini (même sur plage disjointe)
        assert!(!jump.overlaps_epoch(1_600_000_000_000, 1_600_000_001_000, 0.0));
        for non_finite in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            assert!(jump.overlaps_epoch(1_600_000_000_000, 1_600_000_001_000, non_finite));
        }
    }

    #[test]
    fn nit3_guards_extreme_skew_infinite_mad_negative_and_invalid_rtt() {
        // Skew positif fort (horloge locale très en avance) -> t_venue_ms saturé à 0 sans UB
        let snap_pos = ClockSnapshot::from_estimate(true, 1e15, 10.0, 25.0, 4_000);
        assert_eq!(snap_pos.alignment(), ClockAlignment::Calibrated);
        assert_eq!(snap_pos.t_venue_ms(1_700_000_000_000), 0);

        // Skew dépassant i64::MAX -> Uncalibrated fail-closed
        let snap_huge_theta = ClockSnapshot::from_estimate(true, 1e20, 1.0, 25.0, 4_000);
        assert_eq!(snap_huge_theta.alignment(), ClockAlignment::Uncalibrated);
        assert_eq!(snap_huge_theta.eps_clock_ms(), 50);

        // 2.0 * mad_h_ms == +inf -> Uncalibrated fail-closed
        let snap_inf_mad = ClockSnapshot::from_estimate(true, 10.0, f64::MAX, 25.0, 4_000);
        assert_eq!(snap_inf_mad.alignment(), ClockAlignment::Uncalibrated);
        assert_eq!(snap_inf_mad.eps_clock_ms(), 50);

        // mad_h_ms < 0 -> Uncalibrated fail-closed
        let snap_neg_mad = ClockSnapshot::from_estimate(true, 10.0, -0.5, 25.0, 4_000);
        assert_eq!(snap_neg_mad.alignment(), ClockAlignment::Uncalibrated);

        // rtt_p95_ms invalide (NaN, -1, +inf) en Uncalibrated -> eps_clock_ms = max(50, client_request_timeout_ms)
        for bad_rtt in [f64::NAN, -1.0, f64::INFINITY] {
            let snap_bad_rtt = ClockSnapshot::from_estimate(false, 0.0, 0.0, bad_rtt, 4_000);
            assert_eq!(snap_bad_rtt.alignment(), ClockAlignment::Uncalibrated);
            assert_eq!(snap_bad_rtt.eps_clock_ms(), 4_000);

            let snap_cal_bad_rtt = ClockSnapshot::from_estimate(true, 0.0, 1.0, bad_rtt, 4_000);
            assert_eq!(snap_cal_bad_rtt.alignment(), ClockAlignment::Uncalibrated);
            assert_eq!(snap_cal_bad_rtt.eps_clock_ms(), 4_000);
        }

        // Absent venue_ts_ms -> Uncalibrated
        let mut est = LiveClockEstimator::new(50, 4_000);
        let res = est.observe_book_sample(1_000, 1_020, 1_000_000, None, true);
        assert!(res.venue_ts_absent);
        assert_eq!(
            est.snapshot(120.2).alignment(),
            ClockAlignment::Uncalibrated
        );
        assert_eq!(est.snapshot(120.2).eps_clock_ms(), 121);
    }

    fn quantile_r7_sorted_ref(sorted: &[f64], p: f64) -> Option<f64> {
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
        let frac = h - (k as f64);
        let lo = sorted.get(k).copied()?;
        let hi = sorted.get((k + 1).min(n - 1)).copied()?;
        let val = lo + frac * (hi - lo);
        val.is_finite().then_some(val)
    }

    fn median_and_mad_sorted_ref(values: &[f64]) -> Option<(f64, f64)> {
        let mut sorted: Vec<f64> = values.iter().copied().filter(|v| v.is_finite()).collect();
        if sorted.is_empty() {
            return None;
        }
        sorted.sort_by(f64::total_cmp);
        let med = quantile_r7_sorted_ref(&sorted, 0.5)?;
        let mut devs: Vec<f64> = sorted.iter().map(|v| (v - med).abs()).collect();
        if !devs.iter().all(|d| d.is_finite()) {
            return None;
        }
        devs.sort_by(f64::total_cmp);
        let mad = quantile_r7_sorted_ref(&devs, 0.5)?;
        (med.is_finite() && mad.is_finite()).then_some((med, mad))
    }

    #[test]
    fn linear_median_mad_matches_sorted_reference_on_odd_and_even_sizes() {
        let mut scratch_devs = Vec::new();
        assert_eq!(
            median_and_mad_with_scratch(&mut [], &mut scratch_devs),
            None
        );

        // Tailles paires/impaires variées avec valeurs négatives, doublons, outliers et -0.0/+0.0.
        let mut state: u64 = 0x9e37_79b9_7f4a_7c15;
        let mut next_val = || -> f64 {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            let raw = (state % 2001) as i64 - 1000;
            (raw as f64) * 0.25
        };

        for n in [1usize, 2, 3, 4, 5, 6, 7, 16, 17, 63, 64, 65, 128, 129] {
            let mut data: Vec<f64> = (0..n).map(|_| next_val()).collect();
            if n >= 4 {
                data[0] = -0.0;
                data[1] = 0.0;
                data[2] = 50_000.5;
                data[3] = data[n - 1];
            }
            let expected = median_and_mad_sorted_ref(&data).unwrap();
            let mut work = data.clone();
            let actual = median_and_mad_with_scratch(&mut work, &mut scratch_devs).unwrap();
            assert_eq!(
                actual.0.to_bits(),
                expected.0.to_bits(),
                "median mismatch for n={n}"
            );
            assert_eq!(
                actual.1.to_bits(),
                expected.1.to_bits(),
                "MAD mismatch for n={n}"
            );
        }

        // Débordement sur écart absolu -> None (fail-closed)
        let mut overflow = vec![-f64::MAX, f64::MAX];
        assert_eq!(
            median_and_mad_with_scratch(&mut overflow, &mut scratch_devs),
            None
        );
    }

    #[test]
    fn subsampling_1hz_bounds_buffer_and_preserves_immediate_fault_detection_and_5s_refresh() {
        let mut est = LiveClockEstimator::new(50, 4_000);
        let init_vals_cap = est.scratch_vals.capacity();
        let init_devs_cap = est.scratch_devs.capacity();
        let base_epoch = 1_750_000_000_000u64;

        // 3 600 s à 5 Hz = 18 000 ticks : taille strictement bornée à <= 3 664 sans réallocation scratch.
        for i in 0..18_000u64 {
            let t_send = base_epoch + i * 200;
            let t_recv = t_send + 20;
            let t_mono = 1_000_000 + i * 200_000;
            let vts = (t_send + t_recv) / 2 - 42;
            let res = est.observe_book_sample(t_send, t_recv, t_mono, Some(vts), true);
            assert!(res.ntp_jump.is_none());
            assert!(!res.venue_ts_frozen);
            assert!(!res.venue_ts_absent);
            assert!(
                est.sample_count() <= 3_664,
                "sample_count={} exceeded 3664 at i={i}",
                est.sample_count()
            );
        }
        assert_eq!(est.scratch_vals.capacity(), init_vals_cap);
        assert_eq!(est.scratch_devs.capacity(), init_devs_cap);
        assert_eq!(est.snapshot(25.0).alignment(), ClockAlignment::Calibrated);
        assert!((est.snapshot(25.0).theta_h_ms() - 42.0).abs() < 1e-9);

        // Avancer de manière monotone jusqu'à un rafraîchissement 5 s, puis vérifier que +1 s ne recalcule pas.
        let mut t_mono = 1_000_000 + 18_000 * 200_000;
        let mut t_send = base_epoch + 18_000 * 200;
        let mut last_recompute_before = est.last_stats_recompute_mono_us.unwrap();
        let mut saw_refresh = false;
        for _ in 0..30u64 {
            let res =
                est.observe_book_sample(t_send, t_send + 20, t_mono, Some(t_send + 10 - 42), true);
            assert!(res.ntp_jump.is_none());
            if est.last_stats_recompute_mono_us == Some(t_mono) {
                last_recompute_before = t_mono;
                saw_refresh = true;
                break;
            }
            t_mono += 200_000;
            t_send += 200;
        }
        assert!(saw_refresh, "expected 5 s cache refresh within 6 s");

        t_mono += 1_000_000;
        t_send += 1_000;
        let _ = est.observe_book_sample(t_send, t_send + 20, t_mono, Some(t_send + 10 - 99), true);
        assert_eq!(
            est.last_stats_recompute_mono_us,
            Some(last_recompute_before)
        );

        // Transition d'alignement (absent venue_ts_ms -> présent) : détection et recalcul immédiats < 5 s.
        t_mono += 200_000;
        t_send += 200;
        let res_absent = est.observe_book_sample(t_send, t_send + 20, t_mono, None, true);
        assert!(res_absent.venue_ts_absent);
        assert_eq!(est.snapshot(70.0).alignment(), ClockAlignment::Uncalibrated);
        assert_eq!(est.snapshot(70.0).eps_clock_ms(), 70);

        t_mono += 200_000;
        t_send += 200;
        let res_back =
            est.observe_book_sample(t_send, t_send + 20, t_mono, Some(t_send + 10 - 42), true);
        assert!(!res_back.venue_ts_absent);
        assert_eq!(est.snapshot(25.0).alignment(), ClockAlignment::Calibrated);
        assert_eq!(est.last_stats_recompute_mono_us, Some(t_mono));

        // NtpJump détecté immédiatement malgré la fenêtre de cache 5 s.
        t_mono += 200_000;
        t_send += 200;
        let res_ntp =
            est.observe_book_sample(t_send + 500, t_send + 520, t_mono, Some(t_send + 510), true);
        assert!(res_ntp.ntp_jump.is_some());

        // Gel venue_ts_ms détecté exactement au 10e BBO distinct consécutif malgré le cache 5 s.
        let frozen_vts = t_send + 600;
        for k in 0..9u64 {
            t_mono += 200_000;
            t_send += 200;
            let res =
                est.observe_book_sample(t_send + 500, t_send + 520, t_mono, Some(frozen_vts), true);
            assert!(!res.venue_ts_frozen, "unexpected freeze at k={k}");
        }
        t_mono += 200_000;
        t_send += 200;
        let res_freeze =
            est.observe_book_sample(t_send + 500, t_send + 520, t_mono, Some(frozen_vts), true);
        assert!(res_freeze.venue_ts_frozen);
        assert_eq!(est.snapshot(90.1).alignment(), ClockAlignment::Uncalibrated);
        assert_eq!(est.snapshot(90.1).eps_clock_ms(), 91);

        // Unfreeze -> recalcul immédiat.
        t_mono += 200_000;
        t_send += 200;
        let res_unfreeze = est.observe_book_sample(
            t_send + 500,
            t_send + 520,
            t_mono,
            Some(frozen_vts + 200),
            true,
        );
        assert!(!res_unfreeze.venue_ts_frozen);
        assert_eq!(est.snapshot(25.0).alignment(), ClockAlignment::Calibrated);
        assert_eq!(est.last_stats_recompute_mono_us, Some(t_mono));

        // Gardes Nit 3 conservées sur snapshot() O(1).
        assert_eq!(
            est.snapshot(f64::NAN).alignment(),
            ClockAlignment::Uncalibrated
        );
        assert_eq!(est.snapshot(f64::NAN).eps_clock_ms(), 4_000);
        assert_eq!(est.snapshot(-1.0).alignment(), ClockAlignment::Uncalibrated);
        assert_eq!(est.snapshot(-1.0).eps_clock_ms(), 4_000);

        // Éviction vidant entièrement le tampon (> 3 600 s) -> recalcul immédiat sur le nouvel échantillon.
        t_mono += 3_605_000_000;
        t_send += 3_605_000;
        est.observe_book_sample(
            t_send + 500,
            t_send + 520,
            t_mono,
            Some(t_send + 510 - 333),
            true,
        );
        assert_eq!(est.sample_count(), 1);
        assert!((est.snapshot(25.0).theta_h_ms() - 333.0).abs() < 1e-9);
    }

    #[test]
    fn subsampling_cold_burst_same_timestamp_still_bounded_at_3664() {
        let mut est = LiveClockEstimator::new(50, 4_000);
        let base_epoch = 1_750_000_000_000u64;
        for _ in 0..CLOCK_COLD_INGEST_COUNT {
            est.observe_book_sample(
                base_epoch,
                base_epoch + 20,
                1_000_000,
                Some(base_epoch),
                true,
            );
        }
        assert_eq!(est.sample_count(), CLOCK_COLD_INGEST_COUNT);
        for sec in 1..=3_605u64 {
            let t_send = base_epoch + sec * 1_000;
            let t_mono = 1_000_000 + sec * 1_000_000;
            est.observe_book_sample(t_send, t_send + 20, t_mono, Some(t_send + 10), true);
            assert!(est.sample_count() <= 3_664);
        }
    }
}
