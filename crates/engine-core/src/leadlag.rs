//! Matrice de poids leaders `WeightMatrix`, Hayashi-Yoshida décalé `O(N_A + N_B)`,
//! triggers dé-clusterisés, EWMA `sigma_ewma_1s` et `VR(60s)` causal (`REQ-ROL-001..003`, `REQ-STR-005`).
//!
//! Zéro `unsafe`, zéro `.unwrap()`/`.expect()`/`panic!()`/`slice[i]` hors tests, zéro `HashMap`.

use std::collections::BTreeMap;

use domain::TradingPair;

use crate::config::EngineConfig;
use crate::ring::{
    FixedRing, LEAD_FLAG_NTP_JUMP_BEFORE, LEAD_FLAG_STALE, LEAD_FLAG_VALID, LeadSample,
};

/// Seuil de trou temporel maximal (en microsecondes) : `5000 ms`.
pub const LEAD_STALE_THRESHOLD_US: u64 = 5_000_000;
/// Fenêtre de dé-clustering des triggers lead-lag : `1 s`.
pub const LEAD_TRIGGER_DECLUSTER_US: u64 = 1_000_000;
/// Plafond de points de grille 1 s pour le calcul causal de `VR`.
const MAX_VR_GRID_POINTS: u64 = 100_000;

/// Grille effective `eff_grid_ms = max(book_interval_ms, lead_grid_ms)` (`REQ-ROL-002`).
#[inline]
pub fn eff_grid_ms(book_interval_ms: u64, lead_grid_ms: u64) -> u64 {
    book_interval_ms.max(lead_grid_ms).max(1)
}

/// Indique si un échantillon `LeadSample` est causalement valide (hors invalide, stale, saut NTP).
#[inline]
pub fn is_valid_lead_sample(sample: &LeadSample) -> bool {
    (sample.flags & LEAD_FLAG_VALID) != 0
        && (sample.flags & LEAD_FLAG_STALE) == 0
        && (sample.flags & LEAD_FLAG_NTP_JUMP_BEFORE) == 0
        && sample.mid.is_finite()
        && sample.mid > 0.0
}

/// Intervalle asynchrone valide pour l'estimateur Hayashi-Yoshida.
#[derive(Debug, Clone, Copy)]
pub struct HyInterval {
    pub start_us: i128,
    pub end_us: i128,
    pub ret: f64,
}

/// Série préparée d'intervalles Hayashi-Yoshida pour une paire.
#[derive(Debug, Clone)]
pub struct HySeries {
    pub intervals: Vec<HyInterval>,
    pub sum_sq: f64,
    pub valid_obs: usize,
}

impl HySeries {
    /// Construit les intervalles continus valides depuis un `FixedRing<LeadSample>`
    /// (casse les intervalles sur tout échantillon invalide, stale, saut NTP ou trou `> 5000 ms`).
    pub fn from_ring(ring: &FixedRing<LeadSample>) -> Self {
        let mut intervals = Vec::new();
        let mut sum_sq = 0.0_f64;
        let mut valid_obs = 0usize;
        let mut prev: Option<(u64, f64)> = None;

        for sample in ring.iter() {
            if !is_valid_lead_sample(sample) {
                prev = None;
                continue;
            }
            if let Some((prev_t, prev_mid)) = prev {
                if sample.t_mono_us <= prev_t {
                    continue;
                }
                if sample.t_mono_us.saturating_sub(prev_t) <= LEAD_STALE_THRESHOLD_US {
                    let ret = (sample.mid / prev_mid).ln();
                    if ret.is_finite() {
                        sum_sq += ret * ret;
                        intervals.push(HyInterval {
                            start_us: i128::from(prev_t),
                            end_us: i128::from(sample.t_mono_us),
                            ret,
                        });
                    }
                }
            }
            valid_obs += 1;
            prev = Some((sample.t_mono_us, sample.mid));
        }

        Self {
            intervals,
            sum_sq,
            valid_obs,
        }
    }
}

/// Résultat borné dans `[-1.0, +1.0]` de Hayashi-Yoshida décalé (`REQ-ROL-002`).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct HyCorrelationResult {
    pub corr_clamped: Option<f64>,
    pub raw_corr: Option<f64>,
    pub out_of_unit_bounds: bool,
}

/// Estimateur Hayashi-Yoshida décalé en `O(N_A + N_B)` (`delta_ms > 0 <=> A mène B`).
pub fn compute_hy_shifted(a: &HySeries, b: &HySeries, delta_ms: i64) -> HyCorrelationResult {
    if a.intervals.len() < 2
        || b.intervals.len() < 2
        || !a.sum_sq.is_finite()
        || !b.sum_sq.is_finite()
        || a.sum_sq <= 0.0
        || b.sum_sq <= 0.0
    {
        return HyCorrelationResult {
            corr_clamped: None,
            raw_corr: None,
            out_of_unit_bounds: false,
        };
    }

    let denom = (a.sum_sq * b.sum_sq).sqrt();
    if !denom.is_finite() || denom <= 0.0 {
        return HyCorrelationResult {
            corr_clamped: None,
            raw_corr: None,
            out_of_unit_bounds: false,
        };
    }

    let delta_us = i128::from(delta_ms).saturating_mul(1_000);
    let mut j_start = 0usize;
    let mut num = 0.0_f64;

    for ia in &a.intervals {
        while let Some(b_skip) = b.intervals.get(j_start) {
            if b_skip.end_us.saturating_sub(delta_us) <= ia.start_us {
                j_start += 1;
            } else {
                break;
            }
        }
        let mut j = j_start;
        while let Some(ib) = b.intervals.get(j) {
            if ib.start_us.saturating_sub(delta_us) < ia.end_us {
                num += ia.ret * ib.ret;
                j += 1;
            } else {
                break;
            }
        }
    }

    let raw_rho = num / denom;
    if !raw_rho.is_finite() {
        return HyCorrelationResult {
            corr_clamped: None,
            raw_corr: None,
            out_of_unit_bounds: false,
        };
    }

    HyCorrelationResult {
        corr_clamped: Some(raw_rho.clamp(-1.0, 1.0)),
        raw_corr: Some(raw_rho),
        out_of_unit_bounds: raw_rho.abs() > 1.0,
    }
}

/// Compte les triggers causaux `|r_j(t, 1s)| > lead_trigger_bps` dé-clusterisés à `>= 1 s`
/// sur le couple ordonné `leader_ring -> target_ring` (`REQ-ROL-002`).
pub fn count_declustered_lead_triggers(
    leader_ring: &FixedRing<LeadSample>,
    target_ring: &FixedRing<LeadSample>,
    lead_trigger_bps: f64,
) -> usize {
    if !lead_trigger_bps.is_finite() || lead_trigger_bps < 0.0 {
        return 0;
    }

    let leader_valid: Vec<(u64, f64)> = collect_valid_series(leader_ring);
    let target_valid: Vec<(u64, f64)> = collect_valid_series(target_ring);
    let target_jumps = collect_ntp_jump_times(target_ring);
    let leader_jumps = collect_ntp_jump_times(leader_ring);

    if leader_valid.len() < 2 || target_valid.is_empty() {
        return 0;
    }

    let mut triggers = 0usize;
    let mut last_trigger_us: Option<u64> = None;

    for &(t0, mid_t0) in &leader_valid {
        if t0 < LEAD_TRIGGER_DECLUSTER_US {
            continue;
        }
        let lookback_t = t0 - LEAD_TRIGGER_DECLUSTER_US;
        let Some(mid_past) = lookup_previous_valid(&leader_valid, &leader_jumps, lookback_t, t0)
        else {
            continue;
        };
        if mid_past <= 0.0 {
            continue;
        }
        let ret_bps = (mid_t0 / mid_past).ln() * 10_000.0;
        if !ret_bps.is_finite() || ret_bps.abs() <= lead_trigger_bps {
            continue;
        }
        // Vérifie que la paire cible dispose d'une observation causale fraîche à `t0`.
        if lookup_previous_valid(&target_valid, &target_jumps, t0, t0).is_none() {
            continue;
        }
        if last_trigger_us.is_some_and(|prev| t0.saturating_sub(prev) < LEAD_TRIGGER_DECLUSTER_US) {
            continue;
        }
        triggers += 1;
        last_trigger_us = Some(t0);
    }

    triggers
}

/// Recherche le rendement causal passé `(mid_now / mid_past).ln() * 10_000.0` à l'horizon `horizon_ms`
/// sur `ring` trié en `t_mono_us` non décroissant (*previous-tick*, excluant tout trou `> max_stale_ms`
/// ou saut NTP sur `[past_t, now_mono_us]`).
///
/// Parcours arrière mono-passe `O(k)` (s'arrête dès le premier valide `<= target_us` et la fin du
/// groupe d'horodatage `== past_t`, ou dès un trou `> max_stale_us` / saut NTP), sans allocation.
pub fn lookup_past_return_bps(
    ring: &FixedRing<LeadSample>,
    now_mono_us: u64,
    cur_mid: f64,
    horizon_ms: u64,
    max_stale_ms: u64,
) -> Option<f64> {
    if !cur_mid.is_finite() || cur_mid <= 0.0 || horizon_ms == 0 {
        return None;
    }
    let horizon_us = horizon_ms.saturating_mul(1_000);
    let max_stale_us = max_stale_ms.saturating_mul(1_000);
    let target_us = now_mono_us.checked_sub(horizon_us)?;

    let mut chosen_past: Option<(u64, f64)> = None;
    let mut next_valid_t = now_mono_us;

    for sample in ring.iter().rev() {
        let t = sample.t_mono_us;
        if t > now_mono_us {
            continue;
        }
        // Une fois `chosen_past` fixé, on n'inspecte plus que les doublons `t == past_t`
        // pour détecter un éventuel saut NTP situé juste avant `chosen_past` au même instant.
        if let Some((past_t, _)) = chosen_past {
            if t < past_t {
                break;
            }
            if (sample.flags & LEAD_FLAG_NTP_JUMP_BEFORE) != 0 {
                return None;
            }
            continue;
        }
        if (sample.flags & LEAD_FLAG_NTP_JUMP_BEFORE) != 0 {
            return None;
        }
        // Vérifie la continuité `<= max_stale_us` sur `[past_t, now_mono_us]` et `target_us - past_t`.
        if next_valid_t.saturating_sub(t) > max_stale_us {
            return None;
        }
        if t <= target_us && target_us.saturating_sub(t) > max_stale_us {
            return None;
        }
        if !is_valid_lead_sample(sample) {
            continue;
        }
        if t <= target_us {
            chosen_past = Some((t, sample.mid));
        } else {
            next_valid_t = t;
        }
    }

    let (_, past_mid) = chosen_past?;
    let ret = (cur_mid / past_mid).ln() * 10_000.0;
    ret.is_finite().then_some(ret)
}

fn collect_valid_series(ring: &FixedRing<LeadSample>) -> Vec<(u64, f64)> {
    ring.iter()
        .filter(|s| is_valid_lead_sample(s))
        .map(|s| (s.t_mono_us, s.mid))
        .collect()
}

fn collect_ntp_jump_times(ring: &FixedRing<LeadSample>) -> Vec<u64> {
    ring.iter()
        .filter(|s| (s.flags & LEAD_FLAG_NTP_JUMP_BEFORE) != 0)
        .map(|s| s.t_mono_us)
        .collect()
}

fn lookup_previous_valid(
    valid: &[(u64, f64)],
    ntp_jump_times: &[u64],
    target_us: u64,
    upper_bound_us: u64,
) -> Option<f64> {
    let pos = valid.partition_point(|&(t, _)| t <= target_us);
    if pos == 0 {
        return None;
    }
    let &(t_past, mid_past) = valid.get(pos - 1)?;
    if target_us.saturating_sub(t_past) > LEAD_STALE_THRESHOLD_US {
        return None;
    }
    // Vérifie qu'aucun trou `> LEAD_STALE_THRESHOLD_US` n'existe entre `t_past` et `upper_bound_us`.
    let mut prev_t = t_past;
    if let Some(after_past) = valid.get(pos..) {
        for &(t, _) in after_past {
            if t > upper_bound_us {
                break;
            }
            if t.saturating_sub(prev_t) > LEAD_STALE_THRESHOLD_US {
                return None;
            }
            prev_t = t;
        }
    }
    if upper_bound_us.saturating_sub(prev_t) > LEAD_STALE_THRESHOLD_US {
        return None;
    }
    // Exclut si un saut NTP survient sur `[t_past, upper_bound_us]`.
    let j_pos = ntp_jump_times.partition_point(|&jt| jt < t_past);
    if ntp_jump_times
        .get(j_pos)
        .is_some_and(|&jt| jt <= upper_bound_us)
    {
        return None;
    }
    Some(mid_past)
}

/// Résultat brut de score asymétrique `leader_j -> target_i` (`REQ-ROL-002`).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct PairLeadScore {
    pub raw_score: f64,
    pub triggers: usize,
    pub out_of_unit_bounds: bool,
}

/// Matrice continue `W = [w_{j->i}]` avec `w_{j->i} in [0, 1]`, `w_{i->i} = 0`,
/// `sum_{j != i} w_{j->i} <= 1` (`REQ-ROL-001`, `REQ-ROL-003`).
#[derive(Debug, Clone)]
pub struct WeightMatrix {
    pairs: Vec<TradingPair>,
    index: BTreeMap<TradingPair, usize>,
    /// Stockage row-major : `weights[target_i * n + leader_j]`.
    weights: Vec<f64>,
    weights_stale: Vec<bool>,
}

impl WeightMatrix {
    /// Initialise une matrice `N x N` à `0.0` avec `weights_stale = true` (démarrage froid).
    pub fn new(mut pairs: Vec<TradingPair>) -> Self {
        pairs.sort();
        pairs.dedup();
        let n = pairs.len();
        let mut index = BTreeMap::new();
        for (i, pair) in pairs.iter().enumerate() {
            index.insert(pair.clone(), i);
        }
        Self {
            pairs,
            index,
            weights: vec![0.0; n.saturating_mul(n)],
            weights_stale: vec![true; n],
        }
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.pairs.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.pairs.is_empty()
    }

    #[inline]
    pub fn pairs(&self) -> &[TradingPair] {
        &self.pairs
    }

    #[inline]
    fn idx(&self, pair: &TradingPair) -> Option<usize> {
        self.index.get(pair).copied()
    }

    /// Lit le poids `w_{leader -> target}` (`0.0` si paire inconnue ou diagonale).
    pub fn get(&self, leader: &TradingPair, target: &TradingPair) -> f64 {
        let (Some(j), Some(i)) = (self.idx(leader), self.idx(target)) else {
            return 0.0;
        };
        if i == j {
            return 0.0;
        }
        let n = self.pairs.len();
        self.weights.get(i * n + j).copied().unwrap_or(0.0)
    }

    /// Somme de ligne `sum_{j != i} w_{j->i}` pour `target`.
    pub fn row_sum(&self, target: &TradingPair) -> f64 {
        let Some(i) = self.idx(target) else {
            return 0.0;
        };
        let n = self.pairs.len();
        let start = i * n;
        let end = start + n;
        let Some(slice) = self.weights.get(start..end) else {
            return 0.0;
        };
        slice.iter().copied().filter(|w| w.is_finite()).sum()
    }

    /// Retourne `weights_stale` (évaluation sautée faute d'effectif, distinct de `has_active_lead`).
    pub fn is_weights_stale(&self, target: &TradingPair) -> bool {
        self.idx(target)
            .and_then(|i| self.weights_stale.get(i).copied())
            .unwrap_or(true)
    }

    /// Retourne `has_active_lead = (sum_{j != i} w_{j->i} >= w_zero_eps)` (`REQ-ROL-003`).
    pub fn has_active_lead(&self, target: &TradingPair, w_zero_eps: f64) -> bool {
        self.row_sum(target) >= w_zero_eps
    }

    /// Retourne les couples `(leader, w_{leader->target})` non nuls en ordre déterministe.
    pub fn active_leaders(&self, target: &TradingPair) -> Vec<(TradingPair, f64)> {
        let Some(i) = self.idx(target) else {
            return Vec::new();
        };
        let n = self.pairs.len();
        let mut out = Vec::new();
        for (j, leader) in self.pairs.iter().enumerate() {
            if i == j {
                continue;
            }
            if let Some(&w) = self.weights.get(i * n + j)
                && w.is_finite()
                && w > 0.0
            {
                out.push((leader.clone(), w));
            }
        }
        out
    }

    /// Exporte la matrice sous forme `BTreeMap` déterministe pour `RoleAssignmentSnapshot`.
    pub fn to_btree_map(&self) -> BTreeMap<TradingPair, BTreeMap<TradingPair, f64>> {
        let n = self.pairs.len();
        let mut out = BTreeMap::new();
        for (i, target) in self.pairs.iter().enumerate() {
            let mut row = BTreeMap::new();
            for (j, leader) in self.pairs.iter().enumerate() {
                if i == j {
                    continue;
                }
                let w = self.weights.get(i * n + j).copied().unwrap_or(0.0);
                if w.is_finite() && w > 0.0 {
                    row.insert(leader.clone(), w);
                }
            }
            out.insert(target.clone(), row);
        }
        out
    }

    /// Applique une mise à jour EWMA sur la ligne `target` depuis un vecteur `w_obs`
    /// (`REQ-ROL-001`, `REQ-ROL-003`), suivi de la coupure `< w_zero_eps -> 0.0`
    /// et de la projection `w_{i->i} = 0`, `sum_{j != i} w_{j->i} <= 1.0`.
    pub fn apply_ewma_row(
        &mut self,
        target: &TradingPair,
        w_obs: &BTreeMap<TradingPair, f64>,
        lambda_lead: f64,
        w_zero_eps: f64,
    ) {
        let Some(i) = self.idx(target) else {
            return;
        };
        let n = self.pairs.len();
        let lam = if lambda_lead.is_finite() {
            lambda_lead.clamp(0.0, 1.0)
        } else {
            return;
        };
        let eps = if w_zero_eps.is_finite() && w_zero_eps >= 0.0 {
            w_zero_eps
        } else {
            return;
        };

        let mut sum = 0.0_f64;
        for j in 0..n {
            let slot_idx = i * n + j;
            if i == j {
                if let Some(cell) = self.weights.get_mut(slot_idx) {
                    *cell = 0.0;
                }
                continue;
            }
            let obs = self
                .pairs
                .get(j)
                .and_then(|leader| w_obs.get(leader).copied())
                .filter(|v| v.is_finite() && *v > 0.0)
                .unwrap_or(0.0)
                .min(1.0);
            let prev = self.weights.get(slot_idx).copied().unwrap_or(0.0);
            let blended = (1.0 - lam) * prev + lam * obs;
            let cleaned = if !blended.is_finite() || blended < eps {
                0.0
            } else {
                blended.clamp(0.0, 1.0)
            };
            if let Some(cell) = self.weights.get_mut(slot_idx) {
                *cell = cleaned;
            }
            sum += cleaned;
        }

        // Projection garantissant `sum_{j != i} w_{j->i} <= 1.0`.
        if sum > 1.0 && sum.is_finite() {
            let start = i * n;
            let end = start + n;
            if let Some(row) = self.weights.get_mut(start..end) {
                for (j, cell) in row.iter_mut().enumerate() {
                    if j == i {
                        *cell = 0.0;
                    } else {
                        *cell /= sum;
                    }
                }
                let post_sum: f64 = row.iter().copied().sum();
                if post_sum > 1.0 {
                    let nudge = 1.0 - (4.0 * f64::EPSILON);
                    for cell in row.iter_mut() {
                        *cell *= nudge;
                    }
                }
            }
        }

        if let Some(stale_flag) = self.weights_stale.get_mut(i) {
            *stale_flag = false;
        }
    }

    /// Met à jour `weights_stale = true` pour `target` sans modifier ses poids existants.
    pub fn mark_row_stale(&mut self, target: &TradingPair) {
        if let Some(i) = self.idx(target)
            && let Some(stale_flag) = self.weights_stale.get_mut(i)
        {
            *stale_flag = true;
        }
    }

    /// Évalue les scores bruts HY décalés `+eff_grid_ms` et `+2*eff_grid_ms` puis met à jour `self`
    /// (`REQ-ROL-001..003`).
    pub fn update_from_rings(
        &mut self,
        rings: &BTreeMap<TradingPair, &FixedRing<LeadSample>>,
        cfg: &EngineConfig,
    ) -> LeadLagUpdateReport {
        let grid_ms = eff_grid_ms(cfg.book_interval_ms, cfg.lead_grid_ms);
        let lag1_ms = i64::try_from(grid_ms).unwrap_or(i64::MAX);
        let lag2_ms = lag1_ms.saturating_mul(2);

        let mut series_map: BTreeMap<TradingPair, HySeries> = BTreeMap::new();
        let mut obs_counts: BTreeMap<TradingPair, usize> = BTreeMap::new();
        for pair in &self.pairs {
            if let Some(ring) = rings.get(pair) {
                let hy = HySeries::from_ring(ring);
                obs_counts.insert(pair.clone(), hy.valid_obs);
                series_map.insert(pair.clone(), hy);
            } else {
                obs_counts.insert(pair.clone(), 0);
                series_map.insert(
                    pair.clone(),
                    HySeries {
                        intervals: Vec::new(),
                        sum_sq: 0.0,
                        valid_obs: 0,
                    },
                );
            }
        }

        let mut any_out_of_unit_bounds = false;
        let mut raw_scores: BTreeMap<TradingPair, BTreeMap<TradingPair, PairLeadScore>> =
            BTreeMap::new();
        let pairs_cloned = self.pairs.clone();

        for target in &pairs_cloned {
            let n_obs_i = obs_counts.get(target).copied().unwrap_or(0);
            let Some(ring_i) = rings.get(target) else {
                self.mark_row_stale(target);
                continue;
            };
            let Some(hy_i) = series_map.get(target) else {
                self.mark_row_stale(target);
                continue;
            };

            let mut target_raw = BTreeMap::new();
            let mut kept: BTreeMap<TradingPair, f64> = BTreeMap::new();
            let mut any_eligible_leader = false;

            for leader in &pairs_cloned {
                if leader == target {
                    continue;
                }
                let n_obs_j = obs_counts.get(leader).copied().unwrap_or(0);
                let (Some(ring_j), Some(hy_j)) = (rings.get(leader), series_map.get(leader)) else {
                    continue;
                };

                let h1_ji = compute_hy_shifted(hy_j, hy_i, lag1_ms);
                let h1_ij = compute_hy_shifted(hy_i, hy_j, lag1_ms);
                let h2_ji = compute_hy_shifted(hy_j, hy_i, lag2_ms);
                let h2_ij = compute_hy_shifted(hy_i, hy_j, lag2_ms);
                let out_oob = h1_ji.out_of_unit_bounds
                    || h1_ij.out_of_unit_bounds
                    || h2_ji.out_of_unit_bounds
                    || h2_ij.out_of_unit_bounds;
                any_out_of_unit_bounds |= out_oob;

                let raw = match (
                    h1_ji.corr_clamped,
                    h1_ij.corr_clamped,
                    h2_ji.corr_clamped,
                    h2_ij.corr_clamped,
                ) {
                    (Some(r1_ji), Some(r1_ij), Some(r2_ji), Some(r2_ij)) => {
                        let s = 0.5 * (r1_ji - r1_ij) + 0.5 * (r2_ji - r2_ij);
                        if s.is_finite() { s.max(0.0) } else { 0.0 }
                    }
                    _ => 0.0,
                };

                let triggers =
                    count_declustered_lead_triggers(ring_j, ring_i, cfg.lead_trigger_bps);

                target_raw.insert(
                    leader.clone(),
                    PairLeadScore {
                        raw_score: raw,
                        triggers,
                        out_of_unit_bounds: out_oob,
                    },
                );

                let eligible = n_obs_i >= cfg.min_lead_obs
                    && n_obs_j >= cfg.min_lead_obs
                    && triggers >= cfg.min_lead_triggers;
                if eligible {
                    any_eligible_leader = true;
                    if raw.is_finite() && raw > cfg.theta_lead_min {
                        kept.insert(leader.clone(), raw);
                    }
                }
            }

            raw_scores.insert(target.clone(), target_raw);

            if n_obs_i < cfg.min_lead_obs || !any_eligible_leader {
                self.mark_row_stale(target);
                continue;
            }

            let sum_kept: f64 = kept.values().copied().sum();
            let mut w_obs = BTreeMap::new();
            if sum_kept > 0.0 && sum_kept.is_finite() {
                for (leader, score) in kept {
                    let w = score / sum_kept;
                    if w.is_finite() && w > 0.0 {
                        w_obs.insert(leader, w);
                    }
                }
            }

            self.apply_ewma_row(target, &w_obs, cfg.lambda_lead, cfg.w_zero_eps);
        }

        LeadLagUpdateReport {
            eff_grid_ms: grid_ms,
            any_out_of_unit_bounds,
            raw_scores,
            obs_counts,
        }
    }
}

/// Rapport d'une passe d'évaluation `WeightMatrix::update_from_rings`.
#[derive(Debug, Clone)]
pub struct LeadLagUpdateReport {
    pub eff_grid_ms: u64,
    pub any_out_of_unit_bounds: bool,
    pub raw_scores: BTreeMap<TradingPair, BTreeMap<TradingPair, PairLeadScore>>,
    pub obs_counts: BTreeMap<TradingPair, usize>,
}

/// Convertit un vecteur de scores bruts en poids observés `w_obs` (`REQ-ROL-002`).
pub fn raw_scores_to_w_obs(
    raw_by_leader: &BTreeMap<TradingPair, f64>,
    eligible_leaders: &BTreeMap<TradingPair, bool>,
    theta_lead_min: f64,
) -> BTreeMap<TradingPair, f64> {
    let mut kept = BTreeMap::new();
    let mut sum = 0.0_f64;
    for (leader, &raw) in raw_by_leader {
        let is_eligible = eligible_leaders.get(leader).copied().unwrap_or(false);
        if is_eligible && raw.is_finite() && raw > theta_lead_min {
            kept.insert(leader.clone(), raw);
            sum += raw;
        }
    }
    let mut out = BTreeMap::new();
    if sum > 0.0 && sum.is_finite() {
        for (leader, val) in kept {
            let w = val / sum;
            if w.is_finite() && w > 0.0 {
                out.insert(leader, w);
            }
        }
    }
    out
}

/// Estimateur EWMA causal de la volatilité `1 s` en bps (`REQ-STR-005`).
#[derive(Debug, Clone)]
pub struct SigmaEwmaEstimator {
    halflife_s: f64,
    min_sigma_obs: usize,
    sigma_floor_bps: f64,
    sigma_max_bps: f64,
    ewma_var_bps2: Option<f64>,
    n_obs: usize,
    last_t_mono_us: Option<u64>,
    last_mid: Option<f64>,
}

impl SigmaEwmaEstimator {
    pub fn new(
        halflife_s: u64,
        min_sigma_obs: usize,
        sigma_floor_bps: f64,
        sigma_max_bps: f64,
    ) -> Self {
        Self {
            halflife_s: (halflife_s.max(1)) as f64,
            min_sigma_obs,
            sigma_floor_bps,
            sigma_max_bps,
            ewma_var_bps2: None,
            n_obs: 0,
            last_t_mono_us: None,
            last_mid: None,
        }
    }

    /// Met à jour la variance EWMA sur un échantillon valide (`>= 1 s` depuis le précédent,
    /// trous `> 5 s` et sauts NTP ignorés).
    pub fn observe(&mut self, t_mono_us: u64, mid: f64, valid: bool, ntp_jump_before: bool) {
        if !valid || ntp_jump_before || !mid.is_finite() || mid <= 0.0 {
            self.last_t_mono_us = None;
            self.last_mid = None;
            return;
        }

        let Some(prev_t) = self.last_t_mono_us else {
            self.last_t_mono_us = Some(t_mono_us);
            self.last_mid = Some(mid);
            return;
        };
        let Some(prev_mid) = self.last_mid else {
            self.last_t_mono_us = Some(t_mono_us);
            self.last_mid = Some(mid);
            return;
        };

        let dt_us = t_mono_us.saturating_sub(prev_t);
        if dt_us > LEAD_STALE_THRESHOLD_US {
            // Trou > 5 s : ré-ancrage sans consommer le saut dans sigma.
            self.last_t_mono_us = Some(t_mono_us);
            self.last_mid = Some(mid);
            return;
        }
        if dt_us < 1_000_000 {
            return;
        }

        let dt_s = (dt_us as f64) / 1_000_000.0;
        let ret_bps = (mid / prev_mid).ln() * 10_000.0;
        let ret_1s_bps = ret_bps / dt_s.sqrt();
        if ret_1s_bps.is_finite() {
            let sq = ret_1s_bps * ret_1s_bps;
            if sq.is_finite() {
                let decay = 0.5_f64.powf(dt_s / self.halflife_s);
                let next_var = match self.ewma_var_bps2 {
                    Some(v) => decay * v + (1.0 - decay) * sq,
                    None => sq,
                };
                if next_var.is_finite() && next_var >= 0.0 {
                    self.ewma_var_bps2 = Some(next_var);
                    self.n_obs += 1;
                }
            }
        }

        self.last_t_mono_us = Some(t_mono_us);
        self.last_mid = Some(mid);
    }

    #[inline]
    pub fn n_obs(&self) -> usize {
        self.n_obs
    }

    #[inline]
    pub fn is_warmed_up(&self) -> bool {
        self.n_obs >= self.min_sigma_obs
    }

    /// Retourne `sigma_floor_bps` tant que `n_obs < min_sigma_obs`,
    /// sinon `clamp(sigma_ewma_1s, sigma_floor_bps, sigma_max_bps)`.
    pub fn sigma_bps(&self) -> f64 {
        if self.n_obs < self.min_sigma_obs {
            return self.sigma_floor_bps;
        }
        match self.ewma_var_bps2 {
            Some(v) if v.is_finite() && v >= 0.0 => {
                let s = v.sqrt();
                if s.is_finite() {
                    s.clamp(self.sigma_floor_bps, self.sigma_max_bps)
                } else {
                    self.sigma_floor_bps
                }
            }
            _ => self.sigma_floor_bps,
        }
    }
}

/// Résultat du calcul causal de `VR(tau)` chevauchant (`REQ-STR-005`).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct VarianceRatioResult {
    pub vr: f64,
    pub obs_count: usize,
    pub used_fallback: bool,
}

/// Calcule `VR(60s)` causal sur support commun `1 s` hors trous `> 5000 ms` et sauts NTP.
/// Repli `1.0` si `< min_vr_obs` ou non fini (`REQ-STR-005`).
pub fn compute_variance_ratio_60s(
    ring: &FixedRing<LeadSample>,
    min_vr_obs: usize,
) -> VarianceRatioResult {
    compute_variance_ratio(ring, 60, min_vr_obs)
}

/// Calcule `VR(horizon_secs)` causal sur support commun `1 s` hors trous `> 5000 ms` et sauts NTP.
pub fn compute_variance_ratio(
    ring: &FixedRing<LeadSample>,
    horizon_secs: u64,
    min_vr_obs: usize,
) -> VarianceRatioResult {
    let fallback = VarianceRatioResult {
        vr: 1.0,
        obs_count: 0,
        used_fallback: true,
    };
    if horizon_secs == 0 {
        return fallback;
    }

    let valid: Vec<(u64, f64)> = collect_valid_series(ring);
    let ntp_jumps = collect_ntp_jump_times(ring);
    if valid.len() < 2 {
        return fallback;
    }

    let (Some(&(t_start, _)), Some(&(t_end, _))) = (valid.first(), valid.last()) else {
        return fallback;
    };
    if t_end <= t_start {
        return fallback;
    }

    let step_us: u64 = 1_000_000;
    let n_grid_u64 = ((t_end - t_start) / step_us) + 1;
    let tau = horizon_secs as usize;
    if n_grid_u64 > MAX_VR_GRID_POINTS || n_grid_u64 <= horizon_secs {
        return fallback;
    }
    let n_grid = n_grid_u64 as usize;

    let mut grid_mid: Vec<Option<f64>> = Vec::with_capacity(n_grid);
    let mut idx = 0usize;
    for k in 0..n_grid {
        let g_t = t_start.saturating_add((k as u64).saturating_mul(step_us));
        while let Some(&(next_t, _)) = valid.get(idx + 1) {
            if next_t <= g_t {
                idx += 1;
            } else {
                break;
            }
        }
        let mid_opt = valid.get(idx).and_then(|&(t, m)| {
            if t <= g_t && g_t.saturating_sub(t) <= LEAD_STALE_THRESHOLD_US {
                Some(m)
            } else {
                None
            }
        });
        grid_mid.push(mid_opt);
    }

    let mut bad_prefix = vec![0u64; n_grid];
    for k in 1..n_grid {
        let ok = grid_mid.get(k - 1).copied().flatten().is_some()
            && grid_mid.get(k).copied().flatten().is_some();
        if !ok && let Some(slot) = bad_prefix.get_mut(k) {
            *slot = 1;
        }
    }

    // Marque les trous > 5 s entre échantillons valides consécutifs.
    for win in valid.windows(2) {
        if let (Some(&(t_prev, _)), Some(&(t_cur, _))) = (win.first(), win.get(1))
            && t_cur.saturating_sub(t_prev) > LEAD_STALE_THRESHOLD_US
        {
            let k_lo = ((t_prev.saturating_sub(t_start)) / step_us) as usize + 1;
            let k_hi = t_cur.saturating_sub(t_start).div_ceil(step_us) as usize;
            for k in k_lo..=k_hi.min(n_grid.saturating_sub(1)) {
                if let Some(slot) = bad_prefix.get_mut(k) {
                    *slot = 1;
                }
            }
        }
    }

    // Marque tout pas de grille 1 s affecté par un saut NTP.
    for &jt in &ntp_jumps {
        if jt >= t_start && jt <= t_end {
            let k = jt.saturating_sub(t_start).div_ceil(step_us) as usize;
            if let Some(slot) = bad_prefix.get_mut(k.min(n_grid.saturating_sub(1))) {
                *slot = 1;
            }
        }
    }

    let mut acc = 0u64;
    for slot in &mut bad_prefix {
        acc = acc.saturating_add(*slot);
        *slot = acc;
    }

    // Welford en streaming sur support commun `r_tau` et `r_1`.
    let mut count = 0usize;
    let mut mean_tau = 0.0_f64;
    let mut m2_tau = 0.0_f64;
    let mut mean_1 = 0.0_f64;
    let mut m2_1 = 0.0_f64;

    for k in 0..(n_grid - tau) {
        let hole_free = bad_prefix
            .get(k + tau)
            .zip(bad_prefix.get(k))
            .is_some_and(|(&hi, &lo)| hi == lo);
        if !hole_free {
            continue;
        }
        let (Some(m0), Some(m1), Some(mt)) = (
            grid_mid.get(k).copied().flatten(),
            grid_mid.get(k + 1).copied().flatten(),
            grid_mid.get(k + tau).copied().flatten(),
        ) else {
            continue;
        };
        if m0 <= 0.0 || m1 <= 0.0 || mt <= 0.0 {
            continue;
        }
        let r_tau = (mt / m0).ln() * 10_000.0;
        let r_1 = (m1 / m0).ln() * 10_000.0;
        if !r_tau.is_finite() || !r_1.is_finite() {
            continue;
        }
        count += 1;
        let nf = count as f64;
        let d_tau = r_tau - mean_tau;
        mean_tau += d_tau / nf;
        m2_tau += d_tau * (r_tau - mean_tau);

        let d_1 = r_1 - mean_1;
        mean_1 += d_1 / nf;
        m2_1 += d_1 * (r_1 - mean_1);
    }

    if count < min_vr_obs || count < 2 {
        return VarianceRatioResult {
            vr: 1.0,
            obs_count: count,
            used_fallback: true,
        };
    }

    let var_tau = m2_tau / ((count - 1) as f64);
    let var_1 = m2_1 / ((count - 1) as f64);
    if !var_tau.is_finite() || !var_1.is_finite() || var_1 <= 0.0 {
        return VarianceRatioResult {
            vr: 1.0,
            obs_count: count,
            used_fallback: true,
        };
    }

    let vr = var_tau / ((horizon_secs as f64) * var_1);
    if !vr.is_finite() || vr <= 0.0 {
        return VarianceRatioResult {
            vr: 1.0,
            obs_count: count,
            used_fallback: true,
        };
    }

    VarianceRatioResult {
        vr,
        obs_count: count,
        used_fallback: false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pair(s: &str) -> TradingPair {
        TradingPair::parse(s).unwrap()
    }

    fn lead_sample(t_us: u64, mid: f64, flags: u8) -> LeadSample {
        LeadSample {
            t_mono_us: t_us,
            mid,
            spread_bps_f32: 2.0,
            flags,
            _pad: [0; 3],
        }
    }

    #[test]
    fn weight_matrix_ewma_zero_eps_stale_vs_active_lead() {
        let a = pair("AAA-QQQ");
        let b = pair("BBB-QQQ");
        let c = pair("CCC-QQQ");
        let mut mat = WeightMatrix::new(vec![a.clone(), b.clone(), c.clone()]);

        // Démarrage froid : stale = true, has_active_lead = false
        assert!(mat.is_weights_stale(&a));
        assert!(!mat.has_active_lead(&a, 0.01));

        // Conversion raw -> w_obs : score <= theta_lead_min vaut 0
        let mut raw = BTreeMap::new();
        raw.insert(b.clone(), 0.02); // exactement égal au seuil -> exclu (strict >)
        raw.insert(c.clone(), 0.08);
        let mut eligible = BTreeMap::new();
        eligible.insert(b.clone(), true);
        eligible.insert(c.clone(), true);
        let w_obs = raw_scores_to_w_obs(&raw, &eligible, 0.02);
        assert_eq!(w_obs.get(&b), None);
        assert!((w_obs.get(&c).copied().unwrap_or(0.0) - 1.0).abs() < 1e-12);

        mat.apply_ewma_row(&a, &w_obs, 0.25, 0.01);
        assert!(!mat.is_weights_stale(&a));
        assert!(mat.has_active_lead(&a, 0.01));
        assert!((mat.get(&c, &a) - 0.25).abs() < 1e-12);
        assert_eq!(mat.get(&a, &a), 0.0);

        // Mise à jour vers 0 jusqu'à franchir < w_zero_eps (0.01) -> coupé à exactement 0.0
        let empty = BTreeMap::new();
        for _ in 0..15 {
            mat.apply_ewma_row(&a, &empty, 0.25, 0.01);
        }
        assert_eq!(mat.get(&c, &a), 0.0);
        assert!(!mat.is_weights_stale(&a));
        assert!(!mat.has_active_lead(&a, 0.01));

        // Marquer stale sans effacer les poids actifs
        mat.apply_ewma_row(&a, &w_obs, 1.0, 0.01);
        assert_eq!(mat.row_sum(&a), 1.0);
        mat.mark_row_stale(&a);
        assert!(mat.is_weights_stale(&a));
        assert!(mat.has_active_lead(&a, 0.01));
    }

    #[test]
    fn hayashi_yoshida_bounded_and_out_of_unit_bounds_flag() {
        // Cas asynchrone générant |rho_HY| > 1.0 sans bornage
        let a = HySeries {
            intervals: vec![
                HyInterval {
                    start_us: 0,
                    end_us: 1_000_000,
                    ret: 1.0,
                },
                HyInterval {
                    start_us: 1_000_000,
                    end_us: 2_000_000,
                    ret: 1.0,
                },
            ],
            sum_sq: 2.0,
            valid_obs: 3,
        };
        let b = HySeries {
            intervals: vec![
                HyInterval {
                    start_us: 0,
                    end_us: 2_000_000,
                    ret: 1.0,
                },
                HyInterval {
                    start_us: 2_000_000,
                    end_us: 3_000_000,
                    ret: 0.0,
                },
            ],
            sum_sq: 1.0,
            valid_obs: 3,
        };
        let res = compute_hy_shifted(&a, &b, 0);
        // num = 1 + 1 = 2, denom = sqrt(2) -> raw_rho = sqrt(2) > 1.0
        assert!(res.out_of_unit_bounds);
        assert!(res.raw_corr.unwrap() > 1.3);
        assert_eq!(res.corr_clamped, Some(1.0));

        // Test grille effective
        assert_eq!(eff_grid_ms(200, 200), 200);
        assert_eq!(eff_grid_ms(500, 200), 500);
    }

    #[test]
    fn sigma_ewma_warmup_and_variance_ratio_60s() {
        let mut sig = SigmaEwmaEstimator::new(60, 5, 0.25, 50.0);
        assert!(!sig.is_warmed_up());
        assert_eq!(sig.sigma_bps(), 0.25);

        let mut mid = 100.0;
        for i in 0..7u64 {
            mid *= if i % 2 == 0 { 1.0005 } else { 0.9995 };
            sig.observe(i * 1_000_000, mid, true, false);
        }
        assert!(sig.is_warmed_up());
        let s = sig.sigma_bps();
        assert!(s > 0.25 && s <= 50.0);

        // VR(60s) sur série trop courte -> repli 1.0
        let mut short_ring = FixedRing::new(10).unwrap();
        for i in 0..10u64 {
            short_ring.push(lead_sample(i * 1_000_000, 100.0, LEAD_FLAG_VALID));
        }
        let vr_fb = compute_variance_ratio_60s(&short_ring, 60);
        assert!(vr_fb.used_fallback);
        assert_eq!(vr_fb.vr, 1.0);

        // VR(60s) sur série persistante par régimes (autocorrélation positive -> VR >> 1.0)
        let mut ring = FixedRing::new(500).unwrap();
        let mut p = 100.0_f64;
        for i in 0..400u64 {
            let step_ret: f64 = if (i / 100).is_multiple_of(2) {
                0.0003
            } else {
                -0.0001
            };
            p *= step_ret.exp();
            ring.push(lead_sample(i * 1_000_000, p, LEAD_FLAG_VALID));
        }
        let vr = compute_variance_ratio_60s(&ring, 60);
        assert!(!vr.used_fallback);
        assert!(vr.obs_count >= 300);
        assert!(vr.vr > 1.5, "expected VR(60s) > 1.5, got {}", vr.vr);

        // Un saut NTP sur le ring exclut les pas traversés ; un ring truffé retombe en fallback
        let mut ring_ntp = FixedRing::new(200).unwrap();
        let mut p2 = 100.0_f64;
        for i in 0..200u64 {
            p2 *= 1.0001;
            let flags = if i % 20 == 0 && i > 0 {
                LEAD_FLAG_VALID | LEAD_FLAG_NTP_JUMP_BEFORE
            } else {
                LEAD_FLAG_VALID
            };
            ring_ntp.push(lead_sample(i * 1_000_000, p2, flags));
        }
        let vr_ntp = compute_variance_ratio_60s(&ring_ntp, 60);
        assert!(vr_ntp.used_fallback);
        assert_eq!(vr_ntp.vr, 1.0);
    }

    #[test]
    fn hy_series_ignores_non_monotonic_and_window_enforces_ntp_and_stale_gap() {
        // HySeries::from_ring ne doit pas écraser prev si sample.t_mono_us <= prev_t
        let mut r_hy = FixedRing::new(10).unwrap();
        r_hy.push(lead_sample(2_000_000, 100.0, LEAD_FLAG_VALID));
        r_hy.push(lead_sample(1_000_000, 50.0, LEAD_FLAG_VALID)); // régressif ignoré
        r_hy.push(lead_sample(2_000_000, 200.0, LEAD_FLAG_VALID)); // doublon ignoré
        r_hy.push(lead_sample(3_000_000, 101.0, LEAD_FLAG_VALID));
        let hy = HySeries::from_ring(&r_hy);
        assert_eq!(hy.valid_obs, 2);
        assert_eq!(hy.intervals.len(), 1);
        assert_eq!(hy.intervals[0].start_us, 2_000_000);
        assert_eq!(hy.intervals[0].end_us, 3_000_000);
        assert!((hy.intervals[0].ret - (101.0_f64 / 100.0).ln()).abs() < 1e-12);

        // lookup_past_return_bps : saut NTP exactement à target_us -> None
        let mut r_ntp_exact = FixedRing::new(10).unwrap();
        r_ntp_exact.push(lead_sample(1_000_000, 100.0, LEAD_FLAG_VALID));
        r_ntp_exact.push(lead_sample(
            2_000_000,
            100.5,
            LEAD_FLAG_VALID | LEAD_FLAG_NTP_JUMP_BEFORE,
        ));
        r_ntp_exact.push(lead_sample(3_000_000, 101.0, LEAD_FLAG_VALID));
        assert!(lookup_past_return_bps(&r_ntp_exact, 3_000_000, 101.0, 1_000, 5_000).is_none());

        // Saut NTP strictement dans (past_t, target_us) -> None
        let mut r_ntp_mid = FixedRing::new(10).unwrap();
        r_ntp_mid.push(lead_sample(1_000_000, 100.0, LEAD_FLAG_VALID));
        r_ntp_mid.push(lead_sample(
            1_500_000,
            100.2,
            LEAD_FLAG_VALID | LEAD_FLAG_NTP_JUMP_BEFORE,
        ));
        r_ntp_mid.push(lead_sample(3_000_000, 101.0, LEAD_FLAG_VALID));
        assert!(lookup_past_return_bps(&r_ntp_mid, 3_000_000, 101.0, 1_000, 5_000).is_none());

        // Saut NTP strictement avant past_t -> valide
        let mut r_ntp_before = FixedRing::new(10).unwrap();
        r_ntp_before.push(lead_sample(
            1_000_000,
            99.0,
            LEAD_FLAG_VALID | LEAD_FLAG_NTP_JUMP_BEFORE,
        ));
        r_ntp_before.push(lead_sample(2_000_000, 100.0, LEAD_FLAG_VALID));
        r_ntp_before.push(lead_sample(3_000_000, 101.0, LEAD_FLAG_VALID));
        assert!(lookup_past_return_bps(&r_ntp_before, 3_000_000, 101.0, 1_000, 5_000).is_some());

        // Trou > Delta_stale (5.5 s) sur la fenêtre de rendement malgré target_us - past_t <= 5 s -> None
        let mut r_gap = FixedRing::new(10).unwrap();
        r_gap.push(lead_sample(0, 100.0, LEAD_FLAG_VALID));
        r_gap.push(lead_sample(5_500_000, 102.0, LEAD_FLAG_VALID));
        assert!(lookup_past_return_bps(&r_gap, 5_500_000, 102.0, 1_000, 5_000).is_none());

        let mut r_target = FixedRing::new(10).unwrap();
        r_target.push(lead_sample(5_500_000, 100.0, LEAD_FLAG_VALID));
        assert_eq!(count_declustered_lead_triggers(&r_gap, &r_target, 5.0), 0);

        // Fenêtre 5 s avec ticks réguliers 1 s et max_stale 5 s -> autorisé
        let mut r_ok = FixedRing::new(10).unwrap();
        for i in 0..=5u64 {
            r_ok.push(lead_sample(
                i * 1_000_000,
                100.0 + (i as f64) * 0.1,
                LEAD_FLAG_VALID,
            ));
        }
        assert!(lookup_past_return_bps(&r_ok, 5_100_000, 100.6, 5_000, 5_000).is_some());
    }

    /// Référence historique en double scan avant pour vérifier l'équivalence bit-à-bit.
    fn lookup_past_return_bps_ref_forward(
        ring: &FixedRing<LeadSample>,
        now_mono_us: u64,
        cur_mid: f64,
        horizon_ms: u64,
        max_stale_ms: u64,
    ) -> Option<f64> {
        if !cur_mid.is_finite() || cur_mid <= 0.0 || horizon_ms == 0 {
            return None;
        }
        let horizon_us = horizon_ms.saturating_mul(1_000);
        let max_stale_us = max_stale_ms.saturating_mul(1_000);
        let target_us = now_mono_us.checked_sub(horizon_us)?;

        let mut chosen_past: Option<(u64, f64)> = None;
        let mut last_ntp_jump_us: Option<u64> = None;

        for sample in ring.iter() {
            if sample.t_mono_us > now_mono_us {
                break;
            }
            if (sample.flags & LEAD_FLAG_NTP_JUMP_BEFORE) != 0 {
                last_ntp_jump_us = Some(
                    last_ntp_jump_us.map_or(sample.t_mono_us, |prev| prev.max(sample.t_mono_us)),
                );
            }
            if sample.t_mono_us <= target_us && is_valid_lead_sample(sample) {
                chosen_past = Some((sample.t_mono_us, sample.mid));
            }
        }

        let (past_t, past_mid) = chosen_past?;
        if last_ntp_jump_us.is_some_and(|jt| jt >= past_t) {
            return None;
        }
        if target_us.saturating_sub(past_t) > max_stale_us || past_mid <= 0.0 {
            return None;
        }
        let mut prev_t = past_t;
        for sample in ring.iter() {
            if sample.t_mono_us > now_mono_us {
                break;
            }
            if sample.t_mono_us <= prev_t || !is_valid_lead_sample(sample) {
                continue;
            }
            if sample.t_mono_us.saturating_sub(prev_t) > max_stale_us {
                return None;
            }
            prev_t = sample.t_mono_us;
        }
        if now_mono_us.saturating_sub(prev_t) > max_stale_us {
            return None;
        }
        let ret = (cur_mid / past_mid).ln() * 10_000.0;
        ret.is_finite().then_some(ret)
    }

    fn ring_from_samples(samples: &[LeadSample]) -> FixedRing<LeadSample> {
        let cap = samples.len().max(1);
        let mut ring = FixedRing::new(cap).unwrap();
        for &s in samples {
            ring.push(s);
        }
        ring
    }

    fn assert_lookup_eq(
        label: &str,
        ring: &FixedRing<LeadSample>,
        now_mono_us: u64,
        cur_mid: f64,
        horizon_ms: u64,
        max_stale_ms: u64,
    ) -> Option<f64> {
        let actual = lookup_past_return_bps(ring, now_mono_us, cur_mid, horizon_ms, max_stale_ms);
        let expected = lookup_past_return_bps_ref_forward(
            ring,
            now_mono_us,
            cur_mid,
            horizon_ms,
            max_stale_ms,
        );
        assert_eq!(
            actual.map(f64::to_bits),
            expected.map(f64::to_bits),
            "mismatch on {label}: actual={actual:?}, expected={expected:?}"
        );
        actual
    }

    fn splitmix64(state: &mut u64) -> u64 {
        *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = *state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    #[test]
    fn lookup_past_return_bps_matches_forward_reference_on_edge_cases() {
        use crate::ring::{LEAD_FLAG_HAS_VENUE_TS, LEAD_FLAG_VENUE_FROZEN};

        let valid = LEAD_FLAG_VALID;
        let valid_meta = LEAD_FLAG_VALID | LEAD_FLAG_HAS_VENUE_TS | LEAD_FLAG_VENUE_FROZEN;
        let stale = LEAD_FLAG_VALID | LEAD_FLAG_STALE;
        let ntp = LEAD_FLAG_NTP_JUMP_BEFORE;
        let ntp_valid = LEAD_FLAG_VALID | LEAD_FLAG_NTP_JUMP_BEFORE;

        // 1. Ring vide et 1 élément (incluant invalid, horizon_ms=0, cur_mid invalide, overflow).
        let empty = FixedRing::<LeadSample>::new(4).unwrap();
        assert_eq!(
            assert_lookup_eq("empty", &empty, 3_000_000, 100.0, 1_000, 5_000),
            None
        );
        assert_eq!(
            assert_lookup_eq("empty_zero_horizon", &empty, 3_000_000, 100.0, 0, 5_000),
            None
        );

        let one = ring_from_samples(&[lead_sample(2_000_000, 100.0, valid)]);
        assert!(
            assert_lookup_eq("one_at_target_ok", &one, 3_000_000, 101.0, 1_000, 1_000).is_some()
        );
        assert_eq!(
            assert_lookup_eq(
                "one_at_target_stale_tail",
                &one,
                3_000_001,
                101.0,
                1_001,
                1_000
            ),
            None
        );
        assert_eq!(
            assert_lookup_eq("one_after_target", &one, 3_000_000, 101.0, 1_001, 5_000),
            None
        );
        assert_eq!(
            assert_lookup_eq("one_horizon_overflow", &one, 999_999, 101.0, 1_000, 5_000),
            None
        );
        assert_eq!(
            assert_lookup_eq(
                "one_horizon_u64_max",
                &one,
                3_000_000,
                101.0,
                u64::MAX,
                5_000
            ),
            None
        );
        assert_eq!(
            assert_lookup_eq("one_bad_cur_mid_zero", &one, 3_000_000, 0.0, 1_000, 5_000),
            None
        );
        assert_eq!(
            assert_lookup_eq("one_bad_cur_mid_neg", &one, 3_000_000, -1.0, 1_000, 5_000),
            None
        );
        assert_eq!(
            assert_lookup_eq(
                "one_bad_cur_mid_nan",
                &one,
                3_000_000,
                f64::NAN,
                1_000,
                5_000
            ),
            None
        );
        assert_eq!(
            assert_lookup_eq(
                "one_bad_cur_mid_inf",
                &one,
                3_000_000,
                f64::INFINITY,
                1_000,
                5_000
            ),
            None
        );
        assert_eq!(
            assert_lookup_eq("one_max_stale_zero", &one, 3_000_000, 101.0, 1_000, 0),
            None
        );
        assert_eq!(
            assert_lookup_eq(
                "one_ret_non_finite",
                &ring_from_samples(&[lead_sample(2_000_000, f64::MIN_POSITIVE, valid)]),
                3_000_000,
                f64::MAX,
                1_000,
                5_000
            ),
            None
        );

        let one_future = ring_from_samples(&[lead_sample(3_000_001, 100.0, valid)]);
        assert_eq!(
            assert_lookup_eq("one_after_now", &one_future, 3_000_000, 101.0, 1_000, 5_000),
            None
        );

        // 2. Égalités de timestamps (== target_us, == now_mono_us, doublons consécutifs valides/invalides).
        let dup_target_valid = ring_from_samples(&[
            lead_sample(2_000_000, 100.0, valid),
            lead_sample(2_000_000, 102.0, valid_meta),
            lead_sample(3_000_000, 103.0, valid),
        ]);
        let r_dup = assert_lookup_eq(
            "dup_target_valid",
            &dup_target_valid,
            3_000_000,
            104.0,
            1_000,
            5_000,
        )
        .unwrap();
        assert_eq!(
            r_dup.to_bits(),
            ((104.0_f64 / 102.0).ln() * 10_000.0).to_bits()
        );

        let dup_target_valid_then_invalid = ring_from_samples(&[
            lead_sample(2_000_000, 100.0, valid),
            lead_sample(2_000_000, 102.0, stale),
            lead_sample(2_000_000, 0.0, valid),
            lead_sample(2_000_000, f64::NAN, valid),
            lead_sample(2_000_000, -5.0, valid),
            lead_sample(2_000_000, f64::INFINITY, valid),
            lead_sample(3_000_000, 103.0, valid),
        ]);
        let r_dup_inv = assert_lookup_eq(
            "dup_target_valid_then_invalid",
            &dup_target_valid_then_invalid,
            3_000_000,
            104.0,
            1_000,
            5_000,
        )
        .unwrap();
        assert_eq!(
            r_dup_inv.to_bits(),
            ((104.0_f64 / 100.0).ln() * 10_000.0).to_bits()
        );

        let dup_now = ring_from_samples(&[
            lead_sample(2_000_000, 100.0, valid),
            lead_sample(3_000_000, 101.0, valid),
            lead_sample(3_000_000, 102.0, valid),
            lead_sample(3_000_000, 0.0, 0),
            lead_sample(3_000_001, 200.0, ntp_valid),
        ]);
        assert!(
            assert_lookup_eq(
                "dup_now_and_after_now_ntp",
                &dup_now,
                3_000_000,
                102.0,
                1_000,
                1_000
            )
            .is_some()
        );

        // Doublons à past_t < target_us avec NTP avant ou après le valide sélectionné.
        let dup_past_ntp_before_valid = ring_from_samples(&[
            lead_sample(1_500_000, 99.0, ntp_valid),
            lead_sample(1_500_000, 100.0, valid),
            lead_sample(3_000_000, 101.0, valid),
        ]);
        assert_eq!(
            assert_lookup_eq(
                "dup_past_ntp_before_valid",
                &dup_past_ntp_before_valid,
                3_000_000,
                101.0,
                1_000,
                5_000
            ),
            None
        );

        let dup_past_ntp_after_valid = ring_from_samples(&[
            lead_sample(1_500_000, 100.0, valid),
            lead_sample(1_500_000, 99.0, ntp),
            lead_sample(3_000_000, 101.0, valid),
        ]);
        assert_eq!(
            assert_lookup_eq(
                "dup_past_ntp_after_valid",
                &dup_past_ntp_after_valid,
                3_000_000,
                101.0,
                1_000,
                5_000
            ),
            None
        );

        let dup_past_valid_invalid_ntp_before = ring_from_samples(&[
            lead_sample(1_500_000, 99.0, ntp),
            lead_sample(1_500_000, 100.0, 0),
            lead_sample(1_500_000, 100.5, valid),
            lead_sample(3_000_000, 101.0, valid),
        ]);
        assert_eq!(
            assert_lookup_eq(
                "dup_past_valid_invalid_ntp_before",
                &dup_past_valid_invalid_ntp_before,
                3_000_000,
                101.0,
                1_000,
                5_000
            ),
            None
        );

        // 3. Trous exacts à max_stale_us vs max_stale_us + 1 (queue, target, pas intermédiaire).
        let exact_tail_ok = ring_from_samples(&[
            lead_sample(1_000_000, 100.0, valid),
            lead_sample(1_500_000, 100.2, valid),
        ]);
        assert!(
            assert_lookup_eq(
                "exact_tail_ok",
                &exact_tail_ok,
                2_500_000,
                100.5,
                1_000,
                1_000
            )
            .is_some()
        );
        assert_eq!(
            assert_lookup_eq(
                "exact_tail_plus1",
                &exact_tail_ok,
                2_500_001,
                100.5,
                1_001,
                1_000
            ),
            None
        );

        // `target_us - past_t = 999_999` avec `next_valid - past_t == 1_000_000` (OK) vs `1_000_001` (None).
        let exact_target_gap_ok = ring_from_samples(&[
            lead_sample(1_000_000, 100.0, valid),
            lead_sample(1_900_000, 100.2, stale),
            lead_sample(2_000_000, 100.5, valid),
            lead_sample(2_500_000, 100.8, valid),
        ]);
        assert!(
            assert_lookup_eq(
                "exact_target_gap_ok",
                &exact_target_gap_ok,
                2_500_000,
                101.0,
                501,
                1_000
            )
            .is_some()
        );
        let exact_target_gap_plus1 = ring_from_samples(&[
            lead_sample(1_000_000, 100.0, valid),
            lead_sample(1_900_000, 100.2, stale),
            lead_sample(2_000_001, 100.5, valid),
            lead_sample(2_500_000, 100.8, valid),
        ]);
        assert_eq!(
            assert_lookup_eq(
                "exact_target_gap_plus1",
                &exact_target_gap_plus1,
                2_500_000,
                101.0,
                501,
                1_000
            ),
            None
        );

        let exact_mid_gap_ok = ring_from_samples(&[
            lead_sample(1_000_000, 100.0, valid),
            lead_sample(1_500_000, 100.1, 0),
            lead_sample(2_000_000, 100.5, valid),
            lead_sample(3_000_000, 101.0, valid),
        ]);
        assert!(
            assert_lookup_eq(
                "exact_mid_gap_ok",
                &exact_mid_gap_ok,
                3_000_000,
                101.0,
                2_000,
                1_000
            )
            .is_some()
        );
        let exact_mid_gap_plus1 = ring_from_samples(&[
            lead_sample(1_000_000, 100.0, valid),
            lead_sample(1_500_000, 100.1, stale),
            lead_sample(2_000_001, 100.5, valid),
            lead_sample(3_000_000, 101.0, valid),
        ]);
        assert_eq!(
            assert_lookup_eq(
                "exact_mid_gap_plus1",
                &exact_mid_gap_plus1,
                3_000_000,
                101.0,
                2_000,
                1_000
            ),
            None
        );

        // 4. Sauts NTP à past_t - 1, past_t, target_us, now_mono_us, now_mono_us + 1.
        for &(label, jump_t, jump_flags, expect_some) in &[
            ("ntp_past_minus_1", 999_999u64, ntp_valid, true),
            ("ntp_past_minus_1_raw", 999_999, ntp, true),
            ("ntp_at_past", 1_000_000, ntp_valid, false),
            ("ntp_at_past_raw", 1_000_000, ntp, false),
            ("ntp_at_target", 2_000_000, ntp_valid, false),
            ("ntp_at_target_raw", 2_000_000, ntp, false),
            ("ntp_at_now", 3_000_000, ntp_valid, false),
            ("ntp_at_now_raw", 3_000_000, ntp, false),
            ("ntp_at_now_plus_1", 3_000_001, ntp_valid, true),
            ("ntp_at_now_plus_1_raw", 3_000_001, ntp, true),
        ] {
            let mut v = vec![
                lead_sample(1_000_000, 100.0, valid),
                lead_sample(2_500_000, 100.5, valid),
                lead_sample(3_000_000, 101.0, valid),
            ];
            v.push(lead_sample(jump_t, 99.5, jump_flags));
            v.sort_by_key(|s| s.t_mono_us);
            let ring = ring_from_samples(&v);
            let res = assert_lookup_eq(label, &ring, 3_000_000, 101.0, 1_000, 5_000);
            assert_eq!(res.is_some(), expect_some, "unexpected result for {label}");
        }

        // 5. Équivalence combinatoire déterministe (incluant wrap-around FixedRing).
        let mut seed = 0x5EED_CAFE_1234_5678_u64;
        for case_idx in 0..400u64 {
            let cap = ((splitmix64(&mut seed) % 32) + 1) as usize;
            let n_push = ((splitmix64(&mut seed) % 64) + 1) as usize;
            let mut ring = FixedRing::<LeadSample>::new(cap).unwrap();
            let mut t = (splitmix64(&mut seed) % 5_000_000) + 1_000_000;
            let mut mid = 100.0_f64;

            for _ in 0..n_push {
                let dt_pick = splitmix64(&mut seed) % 10;
                let dt = match dt_pick {
                    0..=2 => 0, // doublons consécutifs fréquents
                    3..=5 => 200_000,
                    6..=7 => 1_000_000,
                    8 => 5_000_000,
                    _ => 5_000_001,
                };
                t = t.saturating_add(dt);
                let flag_pick = splitmix64(&mut seed) % 12;
                let (flags, s_mid) = match flag_pick {
                    0..=6 => (valid, mid),
                    7 => (valid_meta, mid),
                    8 => (stale, mid),
                    9 => (0, mid),
                    10 => (ntp_valid, mid),
                    _ => match splitmix64(&mut seed) % 5 {
                        0 => (valid, 0.0),
                        1 => (valid, -1.0),
                        2 => (valid, f64::NAN),
                        3 => (valid, f64::INFINITY),
                        _ => (ntp, mid),
                    },
                };
                ring.push(lead_sample(t, s_mid, flags));
                mid += ((splitmix64(&mut seed) % 21) as f64 - 10.0) * 0.01;
                if mid <= 1.0 {
                    mid = 100.0;
                }
            }

            let base_t = ring.latest().map_or(t, |s| s.t_mono_us);
            let now_offsets = [0u64, 1, 500_000, 1_000_000, 5_000_000, 5_000_001];
            let horizons = [1u64, 200, 1_000, 5_000, 10_000];
            let stales = [0u64, 500, 1_000, 5_000];
            let now_base = base_t
                .saturating_add(now_offsets[(splitmix64(&mut seed) as usize) % now_offsets.len()])
                .saturating_sub(if splitmix64(&mut seed).is_multiple_of(4) {
                    500_000
                } else {
                    0
                });
            let horizon_ms = horizons[(splitmix64(&mut seed) as usize) % horizons.len()];
            let max_stale_ms = stales[(splitmix64(&mut seed) as usize) % stales.len()];
            let cur_mid = if case_idx % 20 == 0 {
                f64::NAN
            } else {
                mid + 0.05
            };
            assert_lookup_eq(
                "fuzz_monotonic",
                &ring,
                now_base,
                cur_mid,
                horizon_ms,
                max_stale_ms,
            );
        }
    }

    #[test]
    fn lookup_past_return_bps_full_108k_ring_5000_calls() {
        const CAP: usize = 108_001;
        const STEP_US: u64 = 200_000; // 200 ms

        let mut ring = FixedRing::<LeadSample>::new(CAP).unwrap();
        for i in 0..(CAP as u64) {
            let t = i * STEP_US;
            let mid = 100.0 + (i as f64) * 0.001;
            ring.push(lead_sample(t, mid, LEAD_FLAG_VALID));
        }
        assert!(ring.is_full());
        assert_eq!(ring.len(), CAP);

        let now_us = ((CAP as u64) - 1) * STEP_US;
        let cur_mid = 100.0 + ((CAP as u64) - 1) as f64 * 0.001;
        let ref_200 =
            lookup_past_return_bps_ref_forward(&ring, now_us, cur_mid, 200, 5_000).unwrap();
        let ref_1000 =
            lookup_past_return_bps_ref_forward(&ring, now_us, cur_mid, 1_000, 5_000).unwrap();
        let ref_5000 =
            lookup_past_return_bps_ref_forward(&ring, now_us, cur_mid, 5_000, 5_000).unwrap();

        let start = std::time::Instant::now();
        let mut checksum = 0.0_f64;
        for iter in 0..5_000usize {
            let (h_ms, expected) = match iter % 3 {
                0 => (200, ref_200),
                1 => (1_000, ref_1000),
                _ => (5_000, ref_5000),
            };
            let got = lookup_past_return_bps(&ring, now_us, cur_mid, h_ms, 5_000).unwrap();
            assert_eq!(got.to_bits(), expected.to_bits());
            checksum += got;
        }
        let elapsed = start.elapsed();
        assert!(checksum.is_finite() && checksum > 0.0);
        // Vérification de sortie anticipée en cas de trou stale en queue de ring plein.
        assert_eq!(
            lookup_past_return_bps(&ring, now_us + 5_000_001, cur_mid, 1_000, 5_000),
            None
        );
        eprintln!(
            "lookup_past_return_bps_full_108k_ring_5000_calls elapsed={:?}",
            elapsed
        );
        assert!(
            elapsed < std::time::Duration::from_secs(5),
            "5000 backward lookups on full 108_001 ring took too long: {elapsed:?}"
        );
    }
}
