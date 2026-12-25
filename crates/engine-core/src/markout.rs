//! File `pending_markout` bornée, maturation causale *previous-tick* (`1/5/15/60 s`),
//! `SE_block` pondéré par taille de bloc, `cvar_05` (règle petit effectif) et priorité aux fills propres
//! (`REQ-ROL-005`, `REQ-ROL-007`, `REQ-TEL-004`).
//!
//! Zéro `unsafe`, zéro `.unwrap()`/`.expect()`/`panic!()`/`slice[i]` hors tests, zéro `HashMap`.

use std::collections::{BTreeMap, VecDeque};

use domain::{FixedDecimal, TradingPair};

use crate::clock::{ClockSnapshot, LiveClockEstimator};
use crate::config::EngineConfig;
use crate::exec_record::{ClockAlignment, ExecOrderSide, ExecutionRecord, MarkoutSourceKind};
use crate::ring::{
    FixedRing, MARKOUT_FLAG_CALIBRATED, MARKOUT_FLAG_EXCLUDED_NTP, MARKOUT_FLAG_EXCLUDED_STALE,
    MARKOUT_FLAG_HAS_MARKOUT, MARKOUT_FLAG_OWN_FILL, MarkoutSample, RingError,
};

/// Horizons de markout propre obligatoires (`REQ-TEL-004`).
pub const OWN_MARKOUT_HORIZONS_SECS: [u64; 4] = [1, 5, 15, 60];
/// Taille de bloc temporel fixe : `10 s` (`REQ-ROL-005`).
pub const MARKOUT_BLOCK_MS: u64 = 10_000;
/// Seuil de fraîcheur post-trade `Delta_stale = 5000 ms` (`REQ-ROL-005`, `REQ-TEL-004`).
pub const MARKOUT_STALE_MS: u64 = 5_000;

/// Point carnet valide aligné pour la maturation causale *previous-tick*.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct AlignedBookPoint {
    pub aligned_epoch_ms: f64,
    pub t_recv_epoch_ms: u64,
    pub t_recv_mono_us: u64,
    pub venue_ts_ms: Option<u64>,
    pub mid: FixedDecimal,
    pub mid_f64: f64,
}

/// Événement en attente de maturation dans `pending_markout`.
#[derive(Debug, Clone)]
pub struct PendingMarkoutEntry {
    pub client_order_id: Option<String>,
    pub trade_id: Option<String>,
    /// Côté passif maker (`Buy` profite d'une hausse du mid, `Sell` d'une baisse).
    pub maker_side: ExecOrderSide,
    pub fill_price: FixedDecimal,
    pub fill_price_f64: f64,
    pub notional_quote: FixedDecimal,
    pub notional_quote_f32: f32,
    pub trade_epoch_ms: u64,
    pub pre_mono_us: u64,
    pub horizon_s: u64,
    pub target_epoch_ms: u64,
    pub clock_alignment: ClockAlignment,
    pub is_own_fill: bool,
    pub feed_to_role_ring: bool,
}

/// Résultat maturé d'un markout propre (`1/5/15/60 s`).
#[derive(Debug, Clone)]
pub struct MaturedOwnMarkout {
    pub symbol: TradingPair,
    pub client_order_id: Option<String>,
    pub trade_id: Option<String>,
    pub side: ExecOrderSide,
    pub horizon_s: u64,
    pub fill_price: FixedDecimal,
    pub ref_mid: Option<FixedDecimal>,
    pub markout_bps: Option<f64>,
    pub notional_quote: FixedDecimal,
    pub clock_alignment: ClockAlignment,
    pub excluded_reason: Option<&'static str>,
    pub exclusion_rate: f64,
}

impl MaturedOwnMarkout {
    /// Convertit en variante NDJSON `ExecutionRecord::OwnMarkoutEvent` (`REQ-TEL-004`).
    pub fn into_exec_record(self) -> ExecutionRecord {
        ExecutionRecord::OwnMarkoutEvent {
            symbol: self.symbol,
            client_order_id: self.client_order_id,
            trade_id: self.trade_id,
            side: self.side,
            horizon_s: self.horizon_s,
            fill_price: self.fill_price,
            ref_mid: self.ref_mid,
            markout_bps: self.markout_bps,
            notional_quote: self.notional_quote,
            clock_alignment: self.clock_alignment,
            excluded_reason: self.excluded_reason.map(str::to_string),
            exclusion_rate: self.exclusion_rate,
        }
    }
}

/// Statistiques calculées sur une fenêtre `W_markout` (blocs fixes `10 s`).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct MarkoutWindowStats {
    pub n_samples: usize,
    pub n_blocks: usize,
    pub mean_bps: Option<f64>,
    pub se_block_bps: Option<f64>,
    pub lcb_bps: Option<f64>,
    pub cvar_05_bps: Option<f64>,
    pub worst_observed_bps: Option<f64>,
}

/// Résumé combiné proxy public / fills propres conforme à la priorité exclusive `REQ-ROL-007`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RoleMarkoutSummary {
    pub source_kind: MarkoutSourceKind,
    pub n_samples: usize,
    pub n_blocks: usize,
    pub n_own_fills: usize,
    pub mean_bps: Option<f64>,
    pub mean_own_bps: Option<f64>,
    pub lcb_bps: Option<f64>,
    pub cvar_05_bps: Option<f64>,
}

/// Compteurs cumulatifs d'exclusion de markout (traçabilité `REQ-TEL-004`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MarkoutExclusionCounts {
    pub total_scheduled: u64,
    pub total_matured_valid: u64,
    pub excluded_stale_post_trade: u64,
    pub excluded_ntp_jump: u64,
    pub excluded_invalid_price: u64,
    pub dropped_pending_overflow: u64,
}

impl MarkoutExclusionCounts {
    pub fn total_excluded(&self) -> u64 {
        self.excluded_stale_post_trade
            .saturating_add(self.excluded_ntp_jump)
            .saturating_add(self.excluded_invalid_price)
            .saturating_add(self.dropped_pending_overflow)
    }

    pub fn exclusion_rate(&self) -> f64 {
        let denom = self
            .total_matured_valid
            .saturating_add(self.total_excluded());
        if denom == 0 {
            return 0.0;
        }
        let r = (self.total_excluded() as f64) / (denom as f64);
        if r.is_finite() {
            r.clamp(0.0, 1.0)
        } else {
            0.0
        }
    }
}

/// Retourne le côté passif maker opposé au côté agresseur d'un trade public.
#[inline]
pub const fn maker_side_from_aggressor(aggressor_side: ExecOrderSide) -> ExecOrderSide {
    match aggressor_side {
        ExecOrderSide::Buy => ExecOrderSide::Sell,
        ExecOrderSide::Sell => ExecOrderSide::Buy,
    }
}

/// Calcule les statistiques `(mu, SE_block, lcb, cvar_05)` pondérées par taille de bloc `m_b`
/// sur des observations `(block_id, markout_bps)` (`REQ-ROL-005`, `REQ-ROL-007`).
pub fn compute_block_markout_stats(
    samples: &[(u64, f64)],
    z_tail: f64,
    apply_small_sample_own_rule: bool,
    min_cvar_samples: usize,
) -> MarkoutWindowStats {
    let mut blocks: BTreeMap<u64, (usize, f64)> = BTreeMap::new();
    let mut values: Vec<f64> = Vec::with_capacity(samples.len());

    for &(block_id, val) in samples {
        if !val.is_finite() {
            continue;
        }
        values.push(val);
        let entry = blocks.entry(block_id).or_insert((0, 0.0));
        entry.0 += 1;
        entry.1 += val;
    }

    let n = values.len();
    let b = blocks.len();
    if n == 0 {
        return MarkoutWindowStats {
            n_samples: 0,
            n_blocks: 0,
            mean_bps: None,
            se_block_bps: None,
            lcb_bps: None,
            cvar_05_bps: None,
            worst_observed_bps: None,
        };
    }

    let n_f = n as f64;
    let sum_y: f64 = blocks.values().map(|&(_, y_b)| y_b).sum();
    let mu = sum_y / n_f;
    if !mu.is_finite() {
        return MarkoutWindowStats {
            n_samples: n,
            n_blocks: b,
            mean_bps: None,
            se_block_bps: None,
            lcb_bps: None,
            cvar_05_bps: None,
            worst_observed_bps: None,
        };
    }

    let (se_block_bps, lcb_bps) = if b >= 2 && z_tail.is_finite() {
        let sum_sq: f64 = blocks
            .values()
            .map(|&(m_b, y_b)| {
                let d = y_b - (m_b as f64) * mu;
                d * d
            })
            .sum();
        let var_mean = ((b as f64) / ((b - 1) as f64)) * (sum_sq / (n_f * n_f));
        if var_mean.is_finite() && var_mean >= 0.0 {
            let se = var_mean.sqrt();
            let lcb = mu - z_tail * se;
            if se.is_finite() && lcb.is_finite() {
                (Some(se), Some(lcb))
            } else {
                (None, None)
            }
        } else {
            (None, None)
        }
    } else {
        (None, None)
    };

    values.sort_by(f64::total_cmp);
    let worst_observed_bps = values.first().copied();
    let k = ((0.05 * n_f).ceil() as usize).clamp(1, n);
    let cvar_raw = values.iter().take(k).copied().sum::<f64>() / (k as f64);

    let cvar_05_bps = if apply_small_sample_own_rule && n < min_cvar_samples {
        worst_observed_bps.map(|worst| mu.min(worst))
    } else if cvar_raw.is_finite() {
        Some(cvar_raw)
    } else {
        None
    };

    MarkoutWindowStats {
        n_samples: n,
        n_blocks: b,
        mean_bps: Some(mu),
        se_block_bps,
        lcb_bps,
        cvar_05_bps,
        worst_observed_bps,
    }
}

/// Collecte les échantillons de markout valides dans `[now_epoch_ms - w_markout_secs * 1000, now_epoch_ms]`.
pub fn collect_window_samples(
    ring: &FixedRing<MarkoutSample>,
    now_epoch_ms: u64,
    w_markout_secs: u64,
) -> Vec<(u64, f64)> {
    let cutoff = now_epoch_ms.saturating_sub(w_markout_secs.saturating_mul(1_000));
    ring.iter()
        .filter(|s| {
            s.t_epoch_ms >= cutoff
                && s.t_epoch_ms <= now_epoch_ms
                && (s.flags & MARKOUT_FLAG_HAS_MARKOUT) != 0
                && (s.flags & MARKOUT_FLAG_EXCLUDED_STALE) == 0
                && (s.flags & MARKOUT_FLAG_EXCLUDED_NTP) == 0
                && s.markout_bps.is_finite()
        })
        .map(|s| (s.t_epoch_ms / MARKOUT_BLOCK_MS, s.markout_bps))
        .collect()
}

/// Calcule le résumé `RoleAllocator` en donnant priorité exclusive aux fills propres
/// dès `N_own_fills >= N_own_min` (`REQ-ROL-007`).
pub fn compute_role_markout_summary(
    public_ring: &FixedRing<MarkoutSample>,
    own_ring: &FixedRing<MarkoutSample>,
    now_epoch_ms: u64,
    cfg: &EngineConfig,
) -> RoleMarkoutSummary {
    let own_samples = collect_window_samples(own_ring, now_epoch_ms, cfg.w_markout_secs);
    let own_stats =
        compute_block_markout_stats(&own_samples, cfg.z_tail, true, cfg.min_cvar_samples);

    if own_stats.n_samples >= cfg.n_own_min {
        return RoleMarkoutSummary {
            source_kind: MarkoutSourceKind::OwnFills,
            n_samples: own_stats.n_samples,
            n_blocks: own_stats.n_blocks,
            n_own_fills: own_stats.n_samples,
            mean_bps: own_stats.mean_bps,
            mean_own_bps: own_stats.mean_bps,
            lcb_bps: own_stats.lcb_bps,
            cvar_05_bps: own_stats.cvar_05_bps,
        };
    }

    let pub_samples = collect_window_samples(public_ring, now_epoch_ms, cfg.w_markout_secs);
    let pub_stats =
        compute_block_markout_stats(&pub_samples, cfg.z_tail, false, cfg.min_cvar_samples);

    RoleMarkoutSummary {
        source_kind: MarkoutSourceKind::PublicProxy,
        n_samples: pub_stats.n_samples,
        n_blocks: pub_stats.n_blocks,
        n_own_fills: own_stats.n_samples,
        mean_bps: pub_stats.mean_bps,
        mean_own_bps: own_stats.mean_bps,
        lcb_bps: pub_stats.lcb_bps,
        cvar_05_bps: pub_stats.cvar_05_bps,
    }
}

/// Gestionnaire borné par paire de maturation *previous-tick* et des rings `W_markout`.
#[derive(Debug, Clone)]
pub struct PairMarkoutTracker {
    symbol: TradingPair,
    tau_role_s: u64,
    pending: VecDeque<PendingMarkoutEntry>,
    max_pending: usize,
    book_history: VecDeque<AlignedBookPoint>,
    max_book_history: usize,
    public_ring: FixedRing<MarkoutSample>,
    own_ring: FixedRing<MarkoutSample>,
    exclusions: MarkoutExclusionCounts,
}

impl PairMarkoutTracker {
    /// Alloue les tampons fixes `W_markout` (proxy public & fills propres) et la file bornée `pending`.
    pub fn new(
        symbol: TradingPair,
        tau_role_s: u64,
        public_ring_cap: usize,
        own_ring_cap: usize,
        max_pending: usize,
        max_book_history: usize,
    ) -> Result<Self, RingError> {
        let pend_cap = max_pending.max(1);
        let book_cap = max_book_history.max(1);
        Ok(Self {
            symbol,
            tau_role_s,
            pending: VecDeque::with_capacity(pend_cap.min(4_096)),
            max_pending: pend_cap,
            book_history: VecDeque::with_capacity(book_cap.min(2_048)),
            max_book_history: book_cap,
            public_ring: FixedRing::new(public_ring_cap)?,
            own_ring: FixedRing::new(own_ring_cap)?,
            exclusions: MarkoutExclusionCounts::default(),
        })
    }

    pub fn symbol(&self) -> &TradingPair {
        &self.symbol
    }

    pub fn public_ring(&self) -> &FixedRing<MarkoutSample> {
        &self.public_ring
    }

    pub fn own_ring(&self) -> &FixedRing<MarkoutSample> {
        &self.own_ring
    }

    pub fn exclusions(&self) -> MarkoutExclusionCounts {
        self.exclusions
    }

    pub fn pending_len(&self) -> usize {
        self.pending.len()
    }

    /// Enregistre un point carnet valide aligné dans l'historique borné.
    pub fn record_valid_book(
        &mut self,
        mid: FixedDecimal,
        t_recv_epoch_ms: u64,
        t_recv_mono_us: u64,
        venue_ts_ms: Option<u64>,
        clock: &ClockSnapshot,
    ) {
        let mid_f64 = mid.to_f64_approx();
        if !mid_f64.is_finite() || mid_f64 <= 0.0 {
            return;
        }
        let Some(aligned_epoch_ms) = clock.align_epoch_ms_f64(t_recv_epoch_ms) else {
            return;
        };
        if self.book_history.len() >= self.max_book_history {
            self.book_history.pop_front();
        }
        self.book_history.push_back(AlignedBookPoint {
            aligned_epoch_ms,
            t_recv_epoch_ms,
            t_recv_mono_us,
            venue_ts_ms,
            mid,
            mid_f64,
        });
    }

    /// Recherche le dernier carnet pré-trade respectant la garde stricte `REQ-ROL-005`.
    pub fn find_pre_trade_book(
        &self,
        trade_epoch_ms: u64,
        clock: &ClockSnapshot,
    ) -> Option<AlignedBookPoint> {
        for book in self.book_history.iter().rev() {
            if clock.is_book_pre_trade_valid(
                book.t_recv_epoch_ms,
                book.venue_ts_ms,
                trade_epoch_ms,
                MARKOUT_STALE_MS,
            ) {
                return Some(*book);
            }
        }
        None
    }

    /// Planifie un trade public proxy à `tau_role_s` après validation pré-trade stricte.
    #[allow(clippy::too_many_arguments)]
    pub fn schedule_public_proxy_trade(
        &mut self,
        aggressor_side: ExecOrderSide,
        price: FixedDecimal,
        quantity: FixedDecimal,
        trade_epoch_ms: u64,
        clock: &ClockSnapshot,
    ) -> bool {
        let Some(pre_book) = self.find_pre_trade_book(trade_epoch_ms, clock) else {
            return false;
        };
        let notional_quote = price
            .checked_mul_rounded(quantity, 4, domain::RoundingMode::Floor)
            .unwrap_or(FixedDecimal::ZERO);
        self.push_pending(PendingMarkoutEntry {
            client_order_id: None,
            trade_id: None,
            maker_side: maker_side_from_aggressor(aggressor_side),
            fill_price: price,
            fill_price_f64: price.to_f64_approx(),
            notional_quote,
            notional_quote_f32: notional_quote.to_f64_approx() as f32,
            trade_epoch_ms,
            pre_mono_us: pre_book.t_recv_mono_us,
            horizon_s: self.tau_role_s,
            target_epoch_ms: trade_epoch_ms.saturating_add(self.tau_role_s.saturating_mul(1_000)),
            clock_alignment: clock.alignment(),
            is_own_fill: false,
            feed_to_role_ring: true,
        })
    }

    /// Planifie les 4 horizons `1/5/15/60 s` d'un fill propre (`REQ-TEL-004`).
    #[allow(clippy::too_many_arguments)]
    pub fn schedule_own_fill(
        &mut self,
        client_order_id: Option<String>,
        trade_id: Option<String>,
        maker_side: ExecOrderSide,
        fill_price: FixedDecimal,
        fill_qty: FixedDecimal,
        trade_epoch_ms: u64,
        pre_mono_us: u64,
        clock_alignment: ClockAlignment,
    ) -> usize {
        let notional_quote = fill_price
            .checked_mul_rounded(fill_qty, 4, domain::RoundingMode::Floor)
            .unwrap_or(FixedDecimal::ZERO);
        let fill_price_f64 = fill_price.to_f64_approx();
        let notional_quote_f32 = notional_quote.to_f64_approx() as f32;

        let mut scheduled = 0usize;
        for &horizon_s in &OWN_MARKOUT_HORIZONS_SECS {
            let entry = PendingMarkoutEntry {
                client_order_id: client_order_id.clone(),
                trade_id: trade_id.clone(),
                maker_side,
                fill_price,
                fill_price_f64,
                notional_quote,
                notional_quote_f32,
                trade_epoch_ms,
                pre_mono_us,
                horizon_s,
                target_epoch_ms: trade_epoch_ms.saturating_add(horizon_s.saturating_mul(1_000)),
                clock_alignment,
                is_own_fill: true,
                feed_to_role_ring: horizon_s == self.tau_role_s,
            };
            if self.push_pending(entry) {
                scheduled += 1;
            }
        }
        scheduled
    }

    fn push_pending(&mut self, entry: PendingMarkoutEntry) -> bool {
        if self.pending.len() >= self.max_pending {
            self.exclusions.dropped_pending_overflow =
                self.exclusions.dropped_pending_overflow.saturating_add(1);
            return false;
        }
        self.exclusions.total_scheduled = self.exclusions.total_scheduled.saturating_add(1);
        self.pending.push_back(entry);
        true
    }

    /// Fait maturer causalement toutes les entrées dont `target_epoch_ms <= now_aligned_epoch_ms`.
    pub fn mature(
        &mut self,
        now_aligned_epoch_ms: u64,
        clock_est: &LiveClockEstimator,
        clock_snap: &ClockSnapshot,
    ) -> Vec<MaturedOwnMarkout> {
        let mut matured_own = Vec::new();
        let mut remaining = VecDeque::with_capacity(self.pending.len());
        let now_f = now_aligned_epoch_ms as f64;

        while let Some(entry) = self.pending.pop_front() {
            let target_f = entry.target_epoch_ms as f64;
            if target_f > now_f {
                remaining.push_back(entry);
                continue;
            }

            let post_opt = self.lookup_previous_tick_book(target_f, clock_snap);
            let Some(post) = post_opt else {
                self.exclusions.excluded_stale_post_trade =
                    self.exclusions.excluded_stale_post_trade.saturating_add(1);
                if entry.feed_to_role_ring {
                    self.push_ring_sample(&entry, 0.0, MARKOUT_FLAG_EXCLUDED_STALE);
                }
                if entry.is_own_fill {
                    matured_own.push(self.build_own_matured(
                        entry,
                        None,
                        None,
                        Some("stale_post_trade"),
                    ));
                }
                continue;
            };

            if clock_est.crosses_ntp_jump_any(
                entry.pre_mono_us,
                post.t_recv_mono_us,
                entry.trade_epoch_ms,
                entry.target_epoch_ms,
                clock_snap.theta_h_ms(),
            ) {
                self.exclusions.excluded_ntp_jump =
                    self.exclusions.excluded_ntp_jump.saturating_add(1);
                if entry.feed_to_role_ring {
                    self.push_ring_sample(&entry, 0.0, MARKOUT_FLAG_EXCLUDED_NTP);
                }
                if entry.is_own_fill {
                    matured_own.push(self.build_own_matured(
                        entry,
                        Some(post.mid),
                        None,
                        Some("ntp_jump"),
                    ));
                }
                continue;
            }

            let sign = match entry.maker_side {
                ExecOrderSide::Buy => 1.0_f64,
                ExecOrderSide::Sell => -1.0_f64,
            };
            let markout_bps = if entry.fill_price_f64.is_finite() && entry.fill_price_f64 > 0.0 {
                sign * ((post.mid_f64 - entry.fill_price_f64) / entry.fill_price_f64) * 10_000.0
            } else {
                f64::NAN
            };

            if !markout_bps.is_finite() {
                self.exclusions.excluded_invalid_price =
                    self.exclusions.excluded_invalid_price.saturating_add(1);
                if entry.is_own_fill {
                    matured_own.push(self.build_own_matured(
                        entry,
                        Some(post.mid),
                        None,
                        Some("invalid_price"),
                    ));
                }
                continue;
            }

            self.exclusions.total_matured_valid =
                self.exclusions.total_matured_valid.saturating_add(1);
            if entry.feed_to_role_ring {
                self.push_ring_sample(&entry, markout_bps, MARKOUT_FLAG_HAS_MARKOUT);
            }
            if entry.is_own_fill {
                matured_own.push(self.build_own_matured(
                    entry,
                    Some(post.mid),
                    Some(markout_bps),
                    None,
                ));
            }
        }

        self.pending = remaining;
        matured_own
    }

    /// Recherche le dernier carnet pré-horizon en ré-alignant dynamiquement `t_recv_epoch_ms`
    /// sous le `theta_h` courant (cohérent avec `find_pre_trade_book`, Nit 6).
    fn lookup_previous_tick_book(
        &self,
        target_epoch_ms: f64,
        clock: &ClockSnapshot,
    ) -> Option<AlignedBookPoint> {
        for book in self.book_history.iter().rev() {
            let Some(aligned_ms) = clock.align_epoch_ms_f64(book.t_recv_epoch_ms) else {
                continue;
            };
            if aligned_ms <= target_epoch_ms {
                return (target_epoch_ms - aligned_ms <= MARKOUT_STALE_MS as f64).then_some(
                    AlignedBookPoint {
                        aligned_epoch_ms: aligned_ms,
                        ..*book
                    },
                );
            }
        }
        None
    }

    fn push_ring_sample(&mut self, entry: &PendingMarkoutEntry, markout_bps: f64, base_flag: u8) {
        let mut flags = base_flag;
        if entry.is_own_fill {
            flags |= MARKOUT_FLAG_OWN_FILL;
        }
        if entry.clock_alignment == ClockAlignment::Calibrated {
            flags |= MARKOUT_FLAG_CALIBRATED;
        }
        let sample = MarkoutSample {
            t_epoch_ms: entry.trade_epoch_ms,
            markout_bps,
            notional_quote_f32: entry.notional_quote_f32,
            flags,
            _pad: [0; 3],
        };
        if entry.is_own_fill {
            self.own_ring.push(sample);
        } else {
            self.public_ring.push(sample);
        }
    }

    fn build_own_matured(
        &self,
        entry: PendingMarkoutEntry,
        ref_mid: Option<FixedDecimal>,
        markout_bps: Option<f64>,
        excluded_reason: Option<&'static str>,
    ) -> MaturedOwnMarkout {
        MaturedOwnMarkout {
            symbol: self.symbol.clone(),
            client_order_id: entry.client_order_id,
            trade_id: entry.trade_id,
            side: entry.maker_side,
            horizon_s: entry.horizon_s,
            fill_price: entry.fill_price,
            ref_mid,
            markout_bps,
            notional_quote: entry.notional_quote,
            clock_alignment: entry.clock_alignment,
            excluded_reason,
            exclusion_rate: self.exclusions.exclusion_rate(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pair(s: &str) -> TradingPair {
        TradingPair::parse(s).unwrap()
    }

    fn dec(s: &str) -> FixedDecimal {
        FixedDecimal::parse(s).unwrap()
    }

    #[test]
    fn weighted_se_block_and_small_sample_cvar_rule() {
        // 2 blocs de tailles inégales : bloc 0 (3 éch.: [2, 2, 2] -> m=3, y=6), bloc 1 (1 éch.: [-6] -> m=1, y=-6)
        // N = 4, mu = (6 - 6) / 4 = 0.0
        // sum_sq = (6 - 0)^2 + (-6 - 0)^2 = 72
        // var_mean = (2/1) * (72 / 16) = 9.0 -> SE_block = 3.0
        let samples = vec![(0, 2.0), (0, 2.0), (0, 2.0), (1, -6.0)];
        let stats = compute_block_markout_stats(&samples, 1.645, true, 40);
        assert_eq!(stats.n_samples, 4);
        assert_eq!(stats.n_blocks, 2);
        assert!((stats.mean_bps.unwrap() - 0.0).abs() < 1e-12);
        assert!((stats.se_block_bps.unwrap() - 3.0).abs() < 1e-12);
        assert!((stats.lcb_bps.unwrap() - (-4.935)).abs() < 1e-9);
        // Petit effectif (N=4 < min_cvar_samples=40) : min(mean=0.0, worst=-6.0) = -6.0
        assert_eq!(stats.cvar_05_bps, Some(-6.0));

        // Si B < 2 : SE_block et lcb indéfinis
        let single_block = vec![(0, 1.0), (0, 3.0)];
        let sb_stats = compute_block_markout_stats(&single_block, 1.645, false, 40);
        assert!(sb_stats.se_block_bps.is_none());
        assert!(sb_stats.lcb_bps.is_none());

        // Effectif suffisant (N=40 >= 40) : k = max(1, ceil(0.05 * 40)) = 2 pires valeurs
        let mut many: Vec<(u64, f64)> = (0..40).map(|i| (i / 2, i as f64)).collect();
        many[0] = (0, -20.0);
        many[1] = (0, -10.0);
        let big_stats = compute_block_markout_stats(&many, 1.645, true, 40);
        assert!((big_stats.cvar_05_bps.unwrap() - (-15.0)).abs() < 1e-12);
    }

    #[test]
    fn own_fills_exclusive_priority_over_public_proxy() {
        let mut pub_ring = FixedRing::new(100).unwrap();
        let mut own_ring = FixedRing::new(100).unwrap();
        let cfg = EngineConfig::default(); // n_own_min = 20

        // Proxy public très positif (+5 bps)
        for i in 0..100u64 {
            pub_ring.push(MarkoutSample {
                t_epoch_ms: 1_000_000 + i * 1_000,
                markout_bps: 5.0,
                notional_quote_f32: 10.0,
                flags: MARKOUT_FLAG_HAS_MARKOUT | MARKOUT_FLAG_CALIBRATED,
                _pad: [0; 3],
            });
        }
        // 19 fills propres négatifs (< N_own_min=20) -> PublicProxy encore actif mais n_own_fills/mean_own_bps exposés
        for i in 0..19u64 {
            own_ring.push(MarkoutSample {
                t_epoch_ms: 1_000_000 + i * 10_000,
                markout_bps: -4.0,
                notional_quote_f32: 1.0,
                flags: MARKOUT_FLAG_HAS_MARKOUT | MARKOUT_FLAG_OWN_FILL | MARKOUT_FLAG_CALIBRATED,
                _pad: [0; 3],
            });
        }
        let now = 1_200_000;
        let s19 = compute_role_markout_summary(&pub_ring, &own_ring, now, &cfg);
        assert_eq!(s19.source_kind, MarkoutSourceKind::PublicProxy);
        assert_eq!(s19.n_own_fills, 19);
        assert!((s19.mean_own_bps.unwrap() - (-4.0)).abs() < 1e-12);
        assert!((s19.mean_bps.unwrap() - 5.0).abs() < 1e-12);

        // 20e fill propre négatif (>= N_own_min=20) -> bascule EXCLUSIVE sur OwnFills
        own_ring.push(MarkoutSample {
            t_epoch_ms: 1_190_000,
            markout_bps: -4.0,
            notional_quote_f32: 1.0,
            flags: MARKOUT_FLAG_HAS_MARKOUT | MARKOUT_FLAG_OWN_FILL | MARKOUT_FLAG_CALIBRATED,
            _pad: [0; 3],
        });
        let s20 = compute_role_markout_summary(&pub_ring, &own_ring, now, &cfg);
        assert_eq!(s20.source_kind, MarkoutSourceKind::OwnFills);
        assert_eq!(s20.n_samples, 20);
        assert!((s20.mean_bps.unwrap() - (-4.0)).abs() < 1e-12);
        // Petit effectif N=20 < min_cvar_samples=40 -> min(-4.0, -4.0)
        assert_eq!(s20.cvar_05_bps, Some(-4.0));
    }

    #[test]
    fn causal_maturation_previous_tick_and_ntp_exclusion() {
        let mut est = LiveClockEstimator::new(50, 4_000);
        let mut tracker = PairMarkoutTracker::new(pair("AAA-BBB"), 5, 100, 100, 64, 64).unwrap();
        let snap = ClockSnapshot::from_estimate(true, 0.0, 0.0, 25.0, 4_000);

        // Livre pré-trade t = 1_000_000 (mono = 1_000_000)
        tracker.record_valid_book(dec("100"), 1_000_000, 1_000_000, Some(999_990), &snap);
        let n = tracker.schedule_own_fill(
            Some("cid-1".to_string()),
            Some("tid-1".to_string()),
            ExecOrderSide::Buy,
            dec("100"),
            dec("1"),
            1_000_200,
            1_000_000,
            ClockAlignment::Calibrated,
        );
        assert_eq!(n, 4); // 1/5/15/60 s

        // Livre post-trade t = 1_001_100 (avant 1s+5s), puis t = 1_005_100
        tracker.record_valid_book(dec("100.1"), 1_001_100, 2_100_000, Some(1_001_090), &snap);
        tracker.record_valid_book(dec("100.2"), 1_005_100, 6_100_000, Some(1_005_090), &snap);
        let matured_1 = tracker.mature(1_005_200, &est, &snap);
        assert_eq!(matured_1.len(), 2); // 1 s et 5 s maturés
        let h1 = matured_1.iter().find(|m| m.horizon_s == 1).unwrap();
        assert!((h1.markout_bps.unwrap() - 10.0).abs() < 1e-6); // (100.1 - 100)/100 * 10_000
        assert!(h1.excluded_reason.is_none());
        let h5 = matured_1.iter().find(|m| m.horizon_s == 5).unwrap();
        assert!((h5.markout_bps.unwrap() - 20.0).abs() < 1e-6);
        assert_eq!(tracker.own_ring().len(), 1); // seul tau_role_s = 5 s va dans le ring

        // Horizon 15 s : aucun livre dans [target - 5s, target] -> exclu stale
        let matured_2 = tracker.mature(1_015_200, &est, &snap);
        assert_eq!(matured_2.len(), 1);
        assert_eq!(matured_2[0].horizon_s, 15);
        assert_eq!(matured_2[0].excluded_reason, Some("stale_post_trade"));

        // Saut NTP avant horizon 60 s -> exclu ntp_jump
        assert!(est.detect_ntp_jump(10_000_000, 1_010_000).is_none());
        assert!(est.detect_ntp_jump(20_000_000, 1_020_500).is_some());
        tracker.record_valid_book(dec("101"), 1_060_000, 61_000_000, Some(1_059_990), &snap);
        let matured_3 = tracker.mature(1_060_200, &est, &snap);
        assert_eq!(matured_3.len(), 1);
        assert_eq!(matured_3[0].horizon_s, 60);
        assert_eq!(matured_3[0].excluded_reason, Some("ntp_jump"));
        assert!(tracker.exclusions().exclusion_rate() > 0.0);
    }

    #[test]
    fn post_trade_book_lookup_realigns_dynamically_with_current_theta_h() {
        let est = LiveClockEstimator::new(50, 4_000);
        let mut tracker = PairMarkoutTracker::new(pair("AAA-BBB"), 1, 100, 100, 64, 64).unwrap();
        let snap_zero = ClockSnapshot::from_estimate(true, 0.0, 0.0, 25.0, 4_000);
        let snap_shifted = ClockSnapshot::from_estimate(true, 1_000.0, 0.0, 25.0, 4_000);

        // Enregistré avec theta_h = 0 : t_recv_epoch_ms = 1_005_000
        tracker.record_valid_book(dec("100"), 1_000_000, 1_000_000, Some(999_990), &snap_zero);
        tracker.schedule_own_fill(
            Some("cid-shift".to_string()),
            Some("tid-shift".to_string()),
            ExecOrderSide::Buy,
            dec("100"),
            dec("1"),
            1_000_000,
            1_000_000,
            ClockAlignment::Calibrated,
        );
        // Livre reçu à t_recv_epoch_ms = 1_001_500 (sous theta_h=0 : > cible 1_001_000 ; sous theta_h=1000 : 1_000_500 <= 1_001_000 !)
        tracker.record_valid_book(
            dec("100.5"),
            1_001_500,
            2_500_000,
            Some(1_000_490),
            &snap_zero,
        );
        let matured = tracker.mature(1_001_200, &est, &snap_shifted);
        let h1 = matured.iter().find(|m| m.horizon_s == 1).unwrap();
        assert_eq!(h1.ref_mid, Some(dec("100.5")));
        assert!((h1.markout_bps.unwrap() - 50.0).abs() < 1e-6);
    }
}
