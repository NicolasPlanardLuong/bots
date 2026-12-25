//! Gestionnaire pur `private_trades` : curseurs séparés (`calibrated` / `uncalibrated`),
//! table dédup unique (`entry.ts = trade.tdt` strictement), plancher monotone
//! `dedup_evicted_below_ms` (mis à jour ssi `evicted_count > 0`), ré-ancrages `R1`/`R2`
//! (zéro double soustraction `delta`), garde `30 j`, rejet des polls post-ré-ancrage,
//! attribution `Exact` et clôture voies `(i)`/`(ii)` (`REQ-EXE-006`).
//!
//! Zéro `unsafe`, zéro `.unwrap()`/`.expect()`/`panic!()`, zéro `HashMap`.

use std::collections::{BTreeMap, BTreeSet};

use domain::FixedDecimal;

use crate::clock::ClockSnapshot;
use crate::config::EngineConfig;
use crate::exec_record::{ClockAlignment, ExecOrderSide};

/// Plafond venue `private_trades` : `30 jours` (`2_592_000_000 ms`, `client.rs:319-324`).
pub const MAX_PRIVATE_TRADE_RANGE_MS: u64 = 2_592_000_000;
/// Borne d'intervalles disjoints conservés pour la preuve continue voie `(ii)`.
const MAX_COVERED_RANGES: usize = 64;

/// Jeton de preuve vérifié autorisant exclusivement la clôture `Terminal -> Idle` par voie `(ii)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WayIiProof {
    _private: (),
}

/// Escalade fail-closed émise par `private_trades` (`REQ-ROL-004 (4)`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PrivateTradesEscalation {
    DedupFloorViolation,
    GapExceeds30Days,
    DedupSaturated,
    PaginationTruncated,
    ClockAlignmentDesync,
}

impl PrivateTradesEscalation {
    #[inline]
    pub const fn code(self) -> &'static str {
        match self {
            Self::DedupFloorViolation => "private_trades_dedup_floor_violation",
            Self::GapExceeds30Days => "private_trades_gap_exceeds_30d",
            Self::DedupSaturated => "private_trades_dedup_saturated",
            Self::PaginationTruncated => "private_trades_pagination_truncated",
            Self::ClockAlignmentDesync => "private_trades_clock_alignment_desync",
        }
    }
}

/// Trade privé normalisé (`tdt` en epoch venue ms).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrivateTradeEvent {
    pub trade_id: Option<String>,
    pub venue_order_id: Option<String>,
    pub client_order_id: Option<String>,
    pub side: Option<ExecOrderSide>,
    pub price: FixedDecimal,
    pub quantity: FixedDecimal,
    /// Horodatage venue exact `trade.tdt` (strictement utilisé comme `entry.ts` dédup).
    pub tdt_venue_ms: u64,
    pub fee_amount: Option<FixedDecimal>,
    pub fee_currency: Option<String>,
}

/// Descripteur d'un poll `private_trades` single-flight en vol capturé à l'émission.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InFlightPrivateTradesPoll {
    pub t_poll_send_mono_us: u64,
    pub t_poll_send_local_ms: u64,
    pub poll_alignment: ClockAlignment,
    pub start_date: u64,
    pub end_date: u64,
    pub eff_overlap_ms: u64,
    pub way_ii_blocked_overlap: bool,
}

/// Résultat du traitement d'une réponse `private_trades`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PollProcessOutcome {
    IgnoredDueToClockChange,
    Accepted {
        new_trades: Vec<PrivateTradeEvent>,
        evicted_count: usize,
        venue_clock_anomaly: bool,
        cutoff_ms: u64,
    },
}

/// Résultat d'une transition d'horloge `on_clock_update` (`R1`/`R2`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClockUpdateOutcome {
    NoReanchor,
    EnteredUncalibrated,
    ReanchoredR1 { new_wm_cal: u64 },
    ReanchoredR2 { delta_ms: u64, new_wm_cal: u64 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct MultisetKey {
    ts: u64,
    price: FixedDecimal,
    quantity: FixedDecimal,
    side: Option<ExecOrderSide>,
}

#[inline]
fn normalize_non_empty_id(raw: Option<&str>) -> Option<&str> {
    raw.map(str::trim).filter(|s| !s.is_empty())
}

/// Table de déduplication **unique partagée** `calibrated`/`uncalibrated` (`entry.ts = trade.tdt`).
#[derive(Debug, Clone)]
pub struct PrivateTradesDedupTable {
    max_entries: usize,
    by_ts_ids: BTreeMap<u64, BTreeSet<String>>,
    by_ts_multi: BTreeMap<u64, BTreeMap<MultisetKey, u64>>,
    total_entries: usize,
    dedup_evicted_below_ms: Option<u64>,
}

impl PrivateTradesDedupTable {
    pub fn new(max_entries: usize) -> Self {
        Self {
            max_entries: max_entries.max(1),
            by_ts_ids: BTreeMap::new(),
            by_ts_multi: BTreeMap::new(),
            total_entries: 0,
            dedup_evicted_below_ms: None,
        }
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.total_entries
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.total_entries == 0
    }

    #[inline]
    pub fn evicted_below_ms(&self) -> Option<u64> {
        self.dedup_evicted_below_ms
    }

    /// Évince strictement `entry.ts < cutoff_ms`.
    /// Met à jour `dedup_evicted_below_ms` **uniquement si `evicted_count > 0`**.
    pub fn evict_strictly_below(&mut self, cutoff_ms: u64) -> usize {
        let mut evicted = 0usize;

        let id_ts_to_drop: Vec<u64> = self
            .by_ts_ids
            .range(..cutoff_ms)
            .map(|(&ts, _)| ts)
            .collect();
        for ts in id_ts_to_drop {
            if let Some(set) = self.by_ts_ids.remove(&ts) {
                evicted = evicted.saturating_add(set.len());
                self.total_entries = self.total_entries.saturating_sub(set.len());
            }
        }

        let multi_ts_to_drop: Vec<u64> = self
            .by_ts_multi
            .range(..cutoff_ms)
            .map(|(&ts, _)| ts)
            .collect();
        for ts in multi_ts_to_drop {
            if let Some(map) = self.by_ts_multi.remove(&ts) {
                let cnt = map.len();
                evicted = evicted.saturating_add(cnt);
                self.total_entries = self.total_entries.saturating_sub(cnt);
            }
        }

        if evicted > 0 {
            let next_floor = self.dedup_evicted_below_ms.unwrap_or(0).max(cutoff_ms);
            self.dedup_evicted_below_ms = Some(next_floor);
        }

        evicted
    }

    /// Filtre et insère un lot de manière **strictement atomique** après une passe unique
    /// d'éviction légale `< cutoff_ms` :
    /// - en passe de staging, aucune mutation de `by_ts_ids`, `by_ts_multi` ni `total_entries` ;
    /// - tout `trade_id` vide/whitespace est normalisé en `None` (routé vers multiset `FixedDecimal` canonique) ;
    /// - tout `tdt_venue_ms < dedup_evicted_below_ms` échoue fail-closed (`DedupFloorViolation`) ;
    /// - si `total_entries + net_new > max_entries`, retourne `Err(DedupSaturated)` sans mutation
    ///   des tables de déduplication.
    pub fn ingest_batch(
        &mut self,
        batch: Vec<PrivateTradeEvent>,
        cutoff_ms: u64,
    ) -> Result<(Vec<PrivateTradeEvent>, usize), PrivateTradesEscalation> {
        let total_evicted = self.evict_strictly_below(cutoff_ms);
        let mut new_trades = Vec::new();
        let mut staged_ids: BTreeMap<u64, BTreeSet<String>> = BTreeMap::new();
        let mut batch_multi_counts: BTreeMap<MultisetKey, u64> = BTreeMap::new();
        let mut staged_multi_new_keys: BTreeSet<MultisetKey> = BTreeSet::new();
        let mut staged_multi_targets: BTreeMap<MultisetKey, u64> = BTreeMap::new();
        let mut net_new = 0usize;

        for mut trade in batch {
            let ts = trade.tdt_venue_ms;
            if self.dedup_evicted_below_ms.is_some_and(|f| ts < f) {
                return Err(PrivateTradesEscalation::DedupFloorViolation);
            }
            if trade
                .trade_id
                .as_deref()
                .is_some_and(|s| s.trim().is_empty())
            {
                trade.trade_id = None;
            }

            if let Some(tid) = normalize_non_empty_id(trade.trade_id.as_deref()) {
                let already_committed =
                    self.by_ts_ids.get(&ts).is_some_and(|set| set.contains(tid));
                let already_staged = staged_ids.get(&ts).is_some_and(|set| set.contains(tid));
                if already_committed || already_staged {
                    continue;
                }
                staged_ids.entry(ts).or_default().insert(tid.to_string());
                net_new = net_new.saturating_add(1);
                new_trades.push(trade);
            } else {
                let key = MultisetKey {
                    ts,
                    price: trade.price,
                    quantity: trade.quantity,
                    side: trade.side,
                };
                let cur_batch_count = batch_multi_counts
                    .entry(key)
                    .and_modify(|c| *c = c.saturating_add(1))
                    .or_insert(1);
                let seen_count = self
                    .by_ts_multi
                    .get(&ts)
                    .and_then(|m| m.get(&key).copied())
                    .unwrap_or(0);
                if *cur_batch_count > seen_count {
                    if seen_count == 0 && staged_multi_new_keys.insert(key) {
                        net_new = net_new.saturating_add(1);
                    }
                    staged_multi_targets.insert(key, *cur_batch_count);
                    new_trades.push(trade);
                }
            }
        }

        let projected = self
            .total_entries
            .checked_add(net_new)
            .ok_or(PrivateTradesEscalation::DedupSaturated)?;
        if projected > self.max_entries {
            return Err(PrivateTradesEscalation::DedupSaturated);
        }

        for (ts, tids) in staged_ids {
            self.by_ts_ids.entry(ts).or_default().extend(tids);
        }
        for (key, target_count) in staged_multi_targets {
            self.by_ts_multi
                .entry(key.ts)
                .or_default()
                .insert(key, target_count);
        }
        self.total_entries = projected;

        Ok((new_trades, total_evicted))
    }
}

/// Candidat local pour attribution `Exact` (`REQ-EXE-006`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttributionCandidate {
    pub index: usize,
    pub client_order_id: String,
    pub venue_order_id: Option<String>,
    pub side: ExecOrderSide,
    pub price: FixedDecimal,
    pub remaining_qty: FixedDecimal,
    pub sent_ts_ms: u64,
    /// `closed_ts_ms` (si `Terminal`) ou horodatage local courant.
    pub end_ts_ms: u64,
}

/// Résultat d'attribution `Exact` d'un fill privé (`REQ-EXE-006`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AttributionResult {
    UnknownSide,
    PrimaryKeyMismatch,
    /// Contradiction entre `venue_order_id` et `client_order_id` fournis sur le même trade.
    InconsistentOrderId,
    Exact {
        candidate_index: usize,
        by_primary_key: bool,
    },
    CollisionNeedsFilledSizeDisambiguation {
        candidate_indices: Vec<usize>,
    },
    Unmatched,
}

/// Attribution `Exact` (clé primaire `order_id`/`client_order_id` prioritaire et stricte, sinon unicité
/// `(side, prix passif compatible, ts_venue in [sent_venue - eps, closed_venue + grace], qty <= remaining)`).
///
/// Dès qu'au moins un ID d'ordre non vide est présent sur le trade :
/// - si les deux IDs sont présents, les **deux** doivent correspondre au même candidat (toute
///   contradiction -> `InconsistentOrderId`) ;
/// - si aucun candidat ne correspond, retourne `Unmatched` (jamais de repli heuristique `(1)-(4)`).
pub fn attribute_trade(
    trade: &PrivateTradeEvent,
    candidates: &[AttributionCandidate],
    clock: &ClockSnapshot,
    post_terminal_grace_ms: u64,
) -> AttributionResult {
    let Some(side) = trade.side else {
        return AttributionResult::UnknownSide;
    };

    let price_compatible = |order_price: FixedDecimal| -> bool {
        match side {
            ExecOrderSide::Buy => trade.price <= order_price,
            ExecOrderSide::Sell => trade.price >= order_price,
        }
    };

    let trade_vid = normalize_non_empty_id(trade.venue_order_id.as_deref());
    let trade_cid = normalize_non_empty_id(trade.client_order_id.as_deref());

    match (trade_vid, trade_cid) {
        (Some(tv), Some(tc)) => {
            if let Some(c) = candidates
                .iter()
                .find(|c| c.venue_order_id.as_deref() == Some(tv) && c.client_order_id == tc)
            {
                if c.side == side && price_compatible(c.price) {
                    return AttributionResult::Exact {
                        candidate_index: c.index,
                        by_primary_key: true,
                    };
                }
                return AttributionResult::PrimaryKeyMismatch;
            }
            let partial_match = candidates
                .iter()
                .any(|c| c.venue_order_id.as_deref() == Some(tv) || c.client_order_id == tc);
            if partial_match {
                return AttributionResult::InconsistentOrderId;
            }
            return AttributionResult::Unmatched;
        }
        (Some(tv), None) => {
            return match candidates
                .iter()
                .find(|c| c.venue_order_id.as_deref() == Some(tv))
            {
                Some(c) if c.side == side && price_compatible(c.price) => {
                    AttributionResult::Exact {
                        candidate_index: c.index,
                        by_primary_key: true,
                    }
                }
                Some(_) => AttributionResult::PrimaryKeyMismatch,
                None => AttributionResult::Unmatched,
            };
        }
        (None, Some(tc)) => {
            return match candidates.iter().find(|c| c.client_order_id == tc) {
                Some(c) if c.side == side && price_compatible(c.price) => {
                    AttributionResult::Exact {
                        candidate_index: c.index,
                        by_primary_key: true,
                    }
                }
                Some(_) => AttributionResult::PrimaryKeyMismatch,
                None => AttributionResult::Unmatched,
            };
        }
        (None, None) => {}
    }

    // Repli unicité (4 critères), uniquement lorsque le trade ne porte aucun ID d'ordre non vide.
    let eps = clock.eps_clock_ms();
    let mut matches = Vec::new();
    for c in candidates {
        if c.side != side || !price_compatible(c.price) || trade.quantity > c.remaining_qty {
            continue;
        }
        let lo = clock.t_venue_ms(c.sent_ts_ms).saturating_sub(eps);
        let hi = clock
            .t_venue_ms(c.end_ts_ms)
            .saturating_add(post_terminal_grace_ms);
        if trade.tdt_venue_ms >= lo && trade.tdt_venue_ms <= hi {
            matches.push(c.index);
        }
    }

    match matches.as_slice() {
        [only] => AttributionResult::Exact {
            candidate_index: *only,
            by_primary_key: false,
        },
        [] => AttributionResult::Unmatched,
        _ => AttributionResult::CollisionNeedsFilledSizeDisambiguation {
            candidate_indices: matches,
        },
    }
}

/// État complet `private_trades` par paire (`REQ-EXE-006`).
#[derive(Debug, Clone)]
pub struct PrivateTradesTracker {
    pub watermark_calibrated_ms: Option<u64>,
    pub watermark_uncalibrated_ms: Option<u64>,
    pub t_uncalibrated_start_local_ms: Option<u64>,
    pub prev_theta_h_ms: Option<i128>,
    pub last_clock_reanchor_mono_us: Option<u64>,
    pub current_alignment: ClockAlignment,
    pub dedup: PrivateTradesDedupTable,
    covered_ranges_cal: Vec<(u64, u64)>,
    last_healthy_cal_poll: Option<InFlightPrivateTradesPoll>,
}

impl PrivateTradesTracker {
    /// Initialise au démarrage selon l'alignement courant à `t_baseline_ms` (`REQ-EXE-006`).
    pub fn new(t_baseline_ms: u64, clock: &ClockSnapshot, dedup_max_entries: usize) -> Self {
        match clock.alignment() {
            ClockAlignment::Calibrated => Self {
                watermark_calibrated_ms: Some(clock.t_venue_ms(t_baseline_ms)),
                watermark_uncalibrated_ms: None,
                t_uncalibrated_start_local_ms: None,
                prev_theta_h_ms: clock.theta_h_i128(),
                last_clock_reanchor_mono_us: None,
                current_alignment: ClockAlignment::Calibrated,
                dedup: PrivateTradesDedupTable::new(dedup_max_entries),
                covered_ranges_cal: Vec::new(),
                last_healthy_cal_poll: None,
            },
            ClockAlignment::Uncalibrated => Self {
                watermark_calibrated_ms: None,
                watermark_uncalibrated_ms: Some(t_baseline_ms),
                t_uncalibrated_start_local_ms: Some(t_baseline_ms),
                prev_theta_h_ms: None,
                last_clock_reanchor_mono_us: None,
                current_alignment: ClockAlignment::Uncalibrated,
                dedup: PrivateTradesDedupTable::new(dedup_max_entries),
                covered_ranges_cal: Vec::new(),
                last_healthy_cal_poll: None,
            },
        }
    }

    /// Applique une mise à jour d'estimateur horloge avec ré-ancrages `R1` et `R2` (`REQ-EXE-006`).
    pub fn on_clock_update(
        &mut self,
        new_clock: &ClockSnapshot,
        now_local_ms: u64,
        now_mono_us: u64,
        cfg: &EngineConfig,
    ) -> Result<ClockUpdateOutcome, PrivateTradesEscalation> {
        match (self.current_alignment, new_clock.alignment()) {
            (ClockAlignment::Calibrated, ClockAlignment::Uncalibrated) => {
                // Conserve `watermark_calibrated_ms` non-None pour protéger le plancher dédup et R1.
                self.last_clock_reanchor_mono_us = Some(now_mono_us);
                self.t_uncalibrated_start_local_ms = Some(now_local_ms);
                self.watermark_uncalibrated_ms = Some(now_local_ms);
                self.covered_ranges_cal.clear();
                self.last_healthy_cal_poll = None;
                self.current_alignment = ClockAlignment::Uncalibrated;
                Ok(ClockUpdateOutcome::EnteredUncalibrated)
            }
            (ClockAlignment::Uncalibrated, ClockAlignment::Uncalibrated) => {
                // Ne jamais écraser `t_uncalibrated_start_local_ms` tant qu'on reste `Uncalibrated`.
                Ok(ClockUpdateOutcome::NoReanchor)
            }
            (ClockAlignment::Uncalibrated, ClockAlignment::Calibrated) => {
                // Ré-ancrage R1 : uncalibrated -> calibrated.
                // Intentionnel (fail-closed, Nit 5) : la mise à jour de `last_clock_reanchor_mono_us`
                // et la purge de `covered_ranges_cal` / `last_healthy_cal_poll` avant tout retour `Err(...)`
                // garantissent l'invalidation immédiate de tout poll en vol et de toute couverture voie `(ii)`
                // antérieure même lorsque le ré-ancrage échoue.
                self.last_clock_reanchor_mono_us = Some(now_mono_us);
                self.covered_ranges_cal.clear();
                self.last_healthy_cal_poll = None;

                let eff_overlap = new_clock.eff_overlap_ms(cfg.private_trades_overlap_ms);
                let bounded_overlap = eff_overlap.min(cfg.dedup_overlap_ms);
                let t_trans_venue = new_clock.t_venue_ms(now_local_ms);
                let t_uncal_start = self.t_uncalibrated_start_local_ms.unwrap_or(now_local_ms);
                let t_uncal_venue = new_clock.t_venue_ms(t_uncal_start);

                let mut new_wm_cal = t_uncal_venue.min(t_trans_venue);
                if let Some(prev_cal) = self.watermark_calibrated_ms {
                    new_wm_cal = new_wm_cal.min(prev_cal);
                }
                let new_start_date = new_wm_cal.saturating_sub(bounded_overlap);

                if t_trans_venue.saturating_sub(new_wm_cal) > MAX_PRIVATE_TRADE_RANGE_MS
                    || t_trans_venue
                        .max(new_start_date)
                        .saturating_sub(new_start_date)
                        > MAX_PRIVATE_TRADE_RANGE_MS
                {
                    return Err(PrivateTradesEscalation::GapExceeds30Days);
                }
                if self
                    .dedup
                    .evicted_below_ms()
                    .is_some_and(|f| new_start_date < f)
                {
                    return Err(PrivateTradesEscalation::DedupFloorViolation);
                }

                self.watermark_calibrated_ms = Some(new_wm_cal);
                self.t_uncalibrated_start_local_ms = None;
                self.watermark_uncalibrated_ms = None;
                self.prev_theta_h_ms = new_clock.theta_h_i128();
                self.current_alignment = ClockAlignment::Calibrated;
                Ok(ClockUpdateOutcome::ReanchoredR1 { new_wm_cal })
            }
            (ClockAlignment::Calibrated, ClockAlignment::Calibrated) => {
                // Ré-ancrage R2 : déclenché dès theta_h_ms > prev_theta_h_ms (zéro double soustraction).
                let Some(new_theta) = new_clock.theta_h_i128() else {
                    return Ok(ClockUpdateOutcome::NoReanchor);
                };
                if let Some(prev_theta) = self.prev_theta_h_ms
                    && new_theta > prev_theta
                {
                    // Intentionnel (fail-closed, Nit 5) : la mise à jour de `last_clock_reanchor_mono_us`
                    // et la purge de `covered_ranges_cal` / `last_healthy_cal_poll` avant tout retour `Err(...)`
                    // garantissent l'invalidation immédiate de tout poll en vol et de toute couverture voie `(ii)`
                    // antérieure même lorsque le ré-ancrage échoue.
                    self.last_clock_reanchor_mono_us = Some(now_mono_us);
                    self.covered_ranges_cal.clear();
                    self.last_healthy_cal_poll = None;

                    let delta = new_theta
                        .saturating_sub(prev_theta)
                        .clamp(0, i128::from(u64::MAX)) as u64;
                    let now_venue = new_clock.t_venue_ms(now_local_ms);
                    let old_wm = self.watermark_calibrated_ms.unwrap_or(now_venue);
                    let new_wm_cal = old_wm.saturating_sub(delta).min(now_venue);
                    let eff_overlap = new_clock.eff_overlap_ms(cfg.private_trades_overlap_ms);
                    let new_start_date =
                        new_wm_cal.saturating_sub(eff_overlap.min(cfg.dedup_overlap_ms));

                    if now_venue.max(new_start_date).saturating_sub(new_start_date)
                        > MAX_PRIVATE_TRADE_RANGE_MS
                    {
                        return Err(PrivateTradesEscalation::GapExceeds30Days);
                    }
                    if self
                        .dedup
                        .evicted_below_ms()
                        .is_some_and(|f| new_start_date < f)
                    {
                        return Err(PrivateTradesEscalation::DedupFloorViolation);
                    }

                    self.watermark_calibrated_ms = Some(new_wm_cal);
                    self.prev_theta_h_ms = Some(new_theta);
                    return Ok(ClockUpdateOutcome::ReanchoredR2 {
                        delta_ms: delta,
                        new_wm_cal,
                    });
                }
                self.prev_theta_h_ms = Some(new_theta);
                Ok(ClockUpdateOutcome::NoReanchor)
            }
        }
    }

    /// Prépare les bornes d'un poll single-flight en appliquant la précondition bloquante
    /// `dedup_evicted_below_ms` (**en `calibrated` ET en `uncalibrated`**) et la garde `30 j`.
    pub fn prepare_poll(
        &self,
        t_poll_send_mono_us: u64,
        t_poll_send_local_ms: u64,
        clock: &ClockSnapshot,
        cfg: &EngineConfig,
    ) -> Result<InFlightPrivateTradesPoll, PrivateTradesEscalation> {
        if clock.alignment() != self.current_alignment {
            return Err(PrivateTradesEscalation::ClockAlignmentDesync);
        }

        let eff_overlap_ms = clock.eff_overlap_ms(cfg.private_trades_overlap_ms);
        let way_ii_blocked_overlap =
            eff_overlap_ms > cfg.dedup_overlap_ms || eff_overlap_ms > MAX_PRIVATE_TRADE_RANGE_MS;

        let (start_date, end_date) = match self.current_alignment {
            ClockAlignment::Calibrated => {
                let wm = self
                    .watermark_calibrated_ms
                    .unwrap_or_else(|| clock.t_venue_ms(t_poll_send_local_ms));
                let bounded_overlap = eff_overlap_ms.min(cfg.dedup_overlap_ms);
                let s = wm.saturating_sub(bounded_overlap);
                let e = s.max(clock.t_venue_ms(t_poll_send_local_ms));
                (s, e)
            }
            ClockAlignment::Uncalibrated => {
                let wm_u = self
                    .watermark_uncalibrated_ms
                    .unwrap_or(t_poll_send_local_ms);
                let s = wm_u.saturating_sub(cfg.private_trades_overlap_ms);
                let e = s.max(t_poll_send_local_ms);
                (s, e)
            }
        };

        // Précondition bloquante avant TOUT poll (calibrated ET uncalibrated).
        if self
            .dedup
            .evicted_below_ms()
            .is_some_and(|f| start_date < f)
        {
            return Err(PrivateTradesEscalation::DedupFloorViolation);
        }
        // Garde venue 30 jours.
        if end_date.saturating_sub(start_date) > MAX_PRIVATE_TRADE_RANGE_MS {
            return Err(PrivateTradesEscalation::GapExceeds30Days);
        }

        Ok(InFlightPrivateTradesPoll {
            t_poll_send_mono_us,
            t_poll_send_local_ms,
            poll_alignment: self.current_alignment,
            start_date,
            end_date,
            eff_overlap_ms,
            way_ii_blocked_overlap,
        })
    }

    /// Calcule `cutoff_ms` selon la formule exacte `REQ-EXE-006`.
    pub fn compute_cutoff_ms(&self, fallback_start_date: u64, dedup_overlap_ms: u64) -> u64 {
        match self.current_alignment {
            ClockAlignment::Calibrated => self
                .watermark_calibrated_ms
                .unwrap_or(fallback_start_date)
                .saturating_sub(dedup_overlap_ms),
            ClockAlignment::Uncalibrated => {
                let uncal_cut = self
                    .watermark_uncalibrated_ms
                    .unwrap_or(fallback_start_date)
                    .saturating_sub(dedup_overlap_ms);
                match self.watermark_calibrated_ms {
                    Some(wm_cal) => uncal_cut.min(wm_cal.saturating_sub(dedup_overlap_ms)),
                    None => uncal_cut,
                }
            }
        }
    }

    /// Traite une réponse `private_trades` (les erreurs indépendantes de l'horloge `429`/`Fatal`/`404`/`400/409/422`/JSON
    /// doivent être traitées par l'appelant avant cet appel).
    pub fn on_poll_response(
        &mut self,
        poll: InFlightPrivateTradesPoll,
        trades: Vec<PrivateTradeEvent>,
        pagination_truncated: bool,
        cfg: &EngineConfig,
    ) -> Result<PollProcessOutcome, PrivateTradesEscalation> {
        // Rejet intégral des réponses en vol antérieures à un ré-ancrage ou changement de mode.
        if self
            .last_clock_reanchor_mono_us
            .is_some_and(|r| poll.t_poll_send_mono_us <= r)
            || poll.poll_alignment != self.current_alignment
        {
            return Ok(PollProcessOutcome::IgnoredDueToClockChange);
        }

        // Poll tronqué : watermark strictement figé.
        if pagination_truncated {
            return Err(PrivateTradesEscalation::PaginationTruncated);
        }

        let venue_clock_anomaly = trades.iter().any(|t| t.tdt_venue_ms > poll.end_date);
        let cutoff_ms = self.compute_cutoff_ms(poll.start_date, cfg.dedup_overlap_ms);
        let (new_trades, evicted_count) = self.dedup.ingest_batch(trades, cutoff_ms)?;

        // Avancement watermark plafonné strictement à `poll.end_date`.
        match self.current_alignment {
            ClockAlignment::Calibrated => {
                let next_wm = self
                    .watermark_calibrated_ms
                    .map_or(poll.end_date, |wm| wm.max(poll.end_date));
                self.watermark_calibrated_ms = Some(next_wm);
                self.record_covered_range(poll.start_date, poll.end_date);
                self.last_healthy_cal_poll = Some(poll);
            }
            ClockAlignment::Uncalibrated => {
                self.watermark_uncalibrated_ms = Some(poll.end_date);
            }
        }

        Ok(PollProcessOutcome::Accepted {
            new_trades,
            evicted_count,
            venue_clock_anomaly,
            cutoff_ms,
        })
    }

    fn record_covered_range(&mut self, lo: u64, hi: u64) {
        if hi < lo {
            return;
        }
        self.covered_ranges_cal.push((lo, hi));
        self.covered_ranges_cal.sort_by_key(|&(a, b)| (a, b));
        let mut merged: Vec<(u64, u64)> = Vec::with_capacity(self.covered_ranges_cal.len());
        for (a, b) in self.covered_ranges_cal.drain(..) {
            if let Some(last) = merged.last_mut()
                && a <= last.1.saturating_add(1)
            {
                last.1 = last.1.max(b);
            } else {
                merged.push((a, b));
            }
        }
        if merged.len() > MAX_COVERED_RANGES {
            let excess = merged.len() - MAX_COVERED_RANGES;
            merged.drain(0..excess);
        }
        self.covered_ranges_cal = merged;
    }

    fn covers_continuously(&self, lo: u64, hi: u64) -> bool {
        self.covered_ranges_cal
            .iter()
            .any(|&(a, b)| a <= lo && hi <= b)
    }

    /// Vérifie intégralement les conditions de la **voie `(ii)`** pour autoriser
    /// `Terminal -> Idle` (`REQ-EXE-001`, `REQ-EXE-006`). Strictement interdite en `Uncalibrated`.
    pub fn verify_terminal_close_way_ii(
        &self,
        sent_ts_ms: u64,
        closed_ts_ms: u64,
        closed_mono_us: u64,
        clock: &ClockSnapshot,
        cfg: &EngineConfig,
    ) -> Option<WayIiProof> {
        if self.current_alignment != ClockAlignment::Calibrated || !clock.is_calibrated() {
            return None;
        }
        let eff_overlap = clock.eff_overlap_ms(cfg.private_trades_overlap_ms);
        if eff_overlap > cfg.dedup_overlap_ms || eff_overlap > MAX_PRIVATE_TRADE_RANGE_MS {
            return None;
        }
        let last_poll = self.last_healthy_cal_poll?;
        if last_poll.poll_alignment != ClockAlignment::Calibrated
            || last_poll.way_ii_blocked_overlap
        {
            return None;
        }
        let grace_ms = cfg.post_terminal_grace_ms;
        if last_poll.t_poll_send_mono_us
            < closed_mono_us.saturating_add(grace_ms.saturating_mul(1_000))
        {
            return None;
        }
        if self
            .last_clock_reanchor_mono_us
            .is_some_and(|r| last_poll.t_poll_send_mono_us <= r)
        {
            return None;
        }
        if last_poll.t_poll_send_local_ms < closed_ts_ms.saturating_add(grace_ms) {
            return None;
        }

        let sent_venue = clock.t_venue_ms(sent_ts_ms);
        let closed_venue = clock.t_venue_ms(closed_ts_ms);
        let cover_lo = sent_venue.saturating_sub(clock.eps_clock_ms());
        let cover_hi = closed_venue.saturating_add(grace_ms);

        if !self.covers_continuously(cover_lo, cover_hi) {
            return None;
        }
        if last_poll.end_date <= cover_hi {
            return None;
        }
        let wm_cal = self.watermark_calibrated_ms?;
        if wm_cal <= cover_hi {
            return None;
        }

        Some(WayIiProof { _private: () })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dec(s: &str) -> FixedDecimal {
        FixedDecimal::parse(s).unwrap()
    }

    fn trade(
        tid: Option<&str>,
        tdt: u64,
        side: ExecOrderSide,
        price: &str,
        qty: &str,
    ) -> PrivateTradeEvent {
        PrivateTradeEvent {
            trade_id: tid.map(str::to_string),
            venue_order_id: None,
            client_order_id: None,
            side: Some(side),
            price: dec(price),
            quantity: dec(qty),
            tdt_venue_ms: tdt,
            fee_amount: None,
            fee_currency: None,
        }
    }

    #[test]
    fn dedup_evicted_floor_only_updates_when_evicted_gt_zero_and_blocks_both_modes() {
        let cfg = EngineConfig::default(); // dedup_overlap_ms = 60_000, priv_overlap = 5_000
        let uncal_clock = ClockSnapshot::from_estimate(false, 0.0, 0.0, 30.0, 4_000);
        let mut tracker = PrivateTradesTracker::new(1_000_000, &uncal_clock, 100);

        // Cold-start Uncalibrated sans éviction -> evicted_below_ms reste None
        let p0 = tracker
            .prepare_poll(1_000_000, 1_000_000, &uncal_clock, &cfg)
            .unwrap();
        let out0 = tracker.on_poll_response(p0, vec![], false, &cfg).unwrap();
        assert!(matches!(
            out0,
            PollProcessOutcome::Accepted {
                evicted_count: 0,
                ..
            }
        ));
        assert_eq!(tracker.dedup.evicted_below_ms(), None);

        // R1 uncalibrated -> calibrated sans faux positif
        let cal_clock = ClockSnapshot::from_estimate(true, 100.0, 5.0, 30.0, 4_000);
        assert!(matches!(
            tracker
                .on_clock_update(&cal_clock, 1_005_000, 2_000_000, &cfg)
                .unwrap(),
            ClockUpdateOutcome::ReanchoredR1 { .. }
        ));
        assert_eq!(tracker.watermark_uncalibrated_ms, None);
        assert_eq!(tracker.watermark_calibrated_ms, Some(999_900));

        // Ingestion d'un vieux trade puis avance wm_cal pour provoquer evicted_count > 0
        let p1 = tracker
            .prepare_poll(3_000_000, 1_100_000, &cal_clock, &cfg)
            .unwrap();
        tracker
            .on_poll_response(
                p1,
                vec![trade(
                    Some("t-old"),
                    950_000,
                    ExecOrderSide::Buy,
                    "100",
                    "0.01",
                )],
                false,
                &cfg,
            )
            .unwrap();
        // wm_cal = 1_099_900 -> cutoff = 1_039_900 > 950_000 -> éviction effective !
        let p2 = tracker
            .prepare_poll(4_000_000, 1_101_000, &cal_clock, &cfg)
            .unwrap();
        let out2 = tracker.on_poll_response(p2, vec![], false, &cfg).unwrap();
        match out2 {
            PollProcessOutcome::Accepted {
                evicted_count,
                cutoff_ms,
                ..
            } => {
                assert_eq!(evicted_count, 1);
                assert_eq!(tracker.dedup.evicted_below_ms(), Some(cutoff_ms));
            }
            _ => panic!("expected Accepted"),
        }

        // Passage en Uncalibrated avec horloge locale en arrière -> prepare_poll bloque start_date < f !
        tracker
            .on_clock_update(&uncal_clock, 1_000_000, 5_000_000, &cfg)
            .unwrap();
        assert_eq!(
            tracker.prepare_poll(6_000_000, 1_000_000, &uncal_clock, &cfg),
            Err(PrivateTradesEscalation::DedupFloorViolation)
        );
        // cutoff_ms en Uncalibrated protège wm_cal - dedup_overlap_ms (wm_cal conservé non-None)
        let cut_uncal = tracker.compute_cutoff_ms(900_000, cfg.dedup_overlap_ms);
        assert!(cut_uncal <= tracker.watermark_calibrated_ms.unwrap() - cfg.dedup_overlap_ms);
    }

    #[test]
    fn r2_no_double_subtraction_and_ignore_stale_inflight_poll() {
        let cfg = EngineConfig::default();
        let c1 = ClockSnapshot::from_estimate(true, 100.0, 5.0, 25.0, 4_000);
        let mut tracker = PrivateTradesTracker::new(1_000_000, &c1, 100);
        assert_eq!(tracker.watermark_calibrated_ms, Some(999_900));

        // Poll en vol émis à mono = 2_000_000
        let stale_poll = tracker
            .prepare_poll(2_000_000, 1_001_000, &c1, &cfg)
            .unwrap();

        // R2 : theta_h passe de 100 -> 600 ms (delta = 500 ms) à now_local = 1_001_200 (now_venue = 1_000_600)
        // old_wm - delta = 999_900 - 500 = 999_400 ; min(999_400, 1_000_600) = 999_400 (ZÉRO double soustraction !)
        let c2 = ClockSnapshot::from_estimate(true, 600.0, 5.0, 25.0, 4_000);
        let r2 = tracker
            .on_clock_update(&c2, 1_001_200, 3_000_000, &cfg)
            .unwrap();
        assert_eq!(
            r2,
            ClockUpdateOutcome::ReanchoredR2 {
                delta_ms: 500,
                new_wm_cal: 999_400
            }
        );

        // Réponse du poll en vol antérieur au ré-ancrage (2_000_000 <= 3_000_000) -> ignorée intégralement
        let ignored = tracker
            .on_poll_response(
                stale_poll,
                vec![trade(
                    Some("t1"),
                    999_950,
                    ExecOrderSide::Buy,
                    "100",
                    "0.01",
                )],
                false,
                &cfg,
            )
            .unwrap();
        assert_eq!(ignored, PollProcessOutcome::IgnoredDueToClockChange);
        assert_eq!(tracker.watermark_calibrated_ms, Some(999_400));
        assert!(tracker.dedup.is_empty());
    }

    #[test]
    fn exact_attribution_and_way_ii_proof_strictness() {
        let cfg = EngineConfig::default(); // post_terminal_grace_ms = 5_000
        let clock = ClockSnapshot::from_estimate(true, 0.0, 0.0, 25.0, 4_000);
        let mut tracker = PrivateTradesTracker::new(1_000_000, &clock, 100);

        let cand = AttributionCandidate {
            index: 0,
            client_order_id: "cid-1".to_string(),
            venue_order_id: Some("vid-1".to_string()),
            side: ExecOrderSide::Buy,
            price: dec("100"),
            remaining_qty: dec("0.02"),
            sent_ts_ms: 1_000_000,
            end_ts_ms: 1_001_000,
        };
        let t_ok = trade(Some("tr-1"), 1_000_500, ExecOrderSide::Buy, "100", "0.01");
        assert_eq!(
            attribute_trade(
                &t_ok,
                std::slice::from_ref(&cand),
                &clock,
                cfg.post_terminal_grace_ms,
            ),
            AttributionResult::Exact {
                candidate_index: 0,
                by_primary_key: false
            }
        );

        let mut t_bad_pk = t_ok.clone();
        t_bad_pk.venue_order_id = Some("vid-1".to_string());
        t_bad_pk.side = Some(ExecOrderSide::Sell);
        assert_eq!(
            attribute_trade(&t_bad_pk, &[cand], &clock, cfg.post_terminal_grace_ms),
            AttributionResult::PrimaryKeyMismatch
        );

        // Voie (ii) refusée avant post_terminal_grace_ms, acceptée après couverture continue
        let closed_mono = 2_000_000;
        let closed_ts = 1_001_000;
        let p_early = tracker
            .prepare_poll(closed_mono + 4_000_000, closed_ts + 4_000, &clock, &cfg)
            .unwrap();
        tracker
            .on_poll_response(p_early, vec![], false, &cfg)
            .unwrap();
        assert!(
            tracker
                .verify_terminal_close_way_ii(1_000_000, closed_ts, closed_mono, &clock, &cfg)
                .is_none()
        );

        let p_ok = tracker
            .prepare_poll(closed_mono + 5_100_000, closed_ts + 5_100, &clock, &cfg)
            .unwrap();
        tracker.on_poll_response(p_ok, vec![], false, &cfg).unwrap();
        assert!(
            tracker
                .verify_terminal_close_way_ii(1_000_000, closed_ts, closed_mono, &clock, &cfg)
                .is_some()
        );

        // Voie (ii) interdite si eff_overlap_ms > dedup_overlap_ms (ex: mad_h_ms = 35_000 => eps = 70_000 > 60_000)
        let wide_mad_clock = ClockSnapshot::from_estimate(true, 0.0, 35_000.0, 25.0, 4_000);
        assert!(
            tracker
                .verify_terminal_close_way_ii(
                    1_000_000,
                    closed_ts,
                    closed_mono,
                    &wide_mad_clock,
                    &cfg
                )
                .is_none()
        );

        // Voie (ii) strictement interdite en Uncalibrated
        let uncal_clock = ClockSnapshot::from_estimate(false, 0.0, 0.0, 25.0, 4_000);
        assert!(
            tracker
                .verify_terminal_close_way_ii(1_000_000, closed_ts, closed_mono, &uncal_clock, &cfg)
                .is_none()
        );
    }

    #[test]
    fn dedup_saturation_pagination_truncated_and_r1_30d_gap_fail_closed() {
        let cfg = EngineConfig::default(); // dedup_overlap_ms = 60_000
        let cal_clock = ClockSnapshot::from_estimate(true, 0.0, 0.0, 25.0, 4_000);
        let mut tracker = PrivateTradesTracker::new(1_000_000, &cal_clock, 2);

        // Lot de 3 entrées dépassant max_entries=2 -> DedupSaturated fail-closed et atomique (0 mutation)
        let p = tracker
            .prepare_poll(1_000_000, 1_001_000, &cal_clock, &cfg)
            .unwrap();
        let res = tracker.on_poll_response(
            p,
            vec![
                trade(Some("t1"), 999_000, ExecOrderSide::Buy, "100", "0.01"),
                trade(Some("t2"), 999_100, ExecOrderSide::Buy, "100", "0.01"),
                trade(Some("t3"), 999_200, ExecOrderSide::Buy, "100", "0.01"),
            ],
            false,
            &cfg,
        );
        assert_eq!(res, Err(PrivateTradesEscalation::DedupSaturated));
        assert_eq!(tracker.dedup.len(), 0);
        assert_eq!(tracker.watermark_calibrated_ms, Some(1_000_000));

        // Poll tronqué : watermark strictement figé
        let wm_before = tracker.watermark_calibrated_ms;
        let p_trunc = tracker
            .prepare_poll(2_000_000, 1_050_000, &cal_clock, &cfg)
            .unwrap();
        assert_eq!(
            tracker.on_poll_response(p_trunc, vec![], true, &cfg),
            Err(PrivateTradesEscalation::PaginationTruncated)
        );
        assert_eq!(tracker.watermark_calibrated_ms, wm_before);

        // R1 avec skew positif fort (t_venue comprimé à 0) et écart > 30 j -> GapExceeds30Days
        let uncal_clock = ClockSnapshot::from_estimate(false, 0.0, 0.0, 25.0, 4_000);
        let mut t_skew = PrivateTradesTracker::new(1_700_000_000_000, &uncal_clock, 100);
        let huge_pos_skew = ClockSnapshot::from_estimate(true, 1e15, 5.0, 25.0, 4_000);
        // Transition après 31 jours -> t_venue(now) reste 0 ici, donc testons un skew ramenant t_uncal à 0
        // et un saut > 30 j via prev_cal = 0 et transition à 31 j :
        t_skew.watermark_calibrated_ms = Some(0);
        let normal_cal = ClockSnapshot::from_estimate(true, 0.0, 5.0, 25.0, 4_000);
        assert_eq!(
            t_skew.on_clock_update(&normal_cal, 1_700_000_000_000, 5_000_000, &cfg),
            Err(PrivateTradesEscalation::GapExceeds30Days)
        );
        // Avec skew positif fort au même instant, t_venue(t_uncal) == 0 sans panique ni wrap-around
        let _ = huge_pos_skew.t_venue_ms(1_700_000_000_000);
    }

    #[test]
    fn calibrated_poll_blocked_by_dedup_evicted_floor() {
        let cfg = EngineConfig::default(); // priv_overlap = 5_000, dedup_overlap = 60_000
        let cal_clock = ClockSnapshot::from_estimate(true, 0.0, 0.0, 25.0, 4_000);
        let mut tracker = PrivateTradesTracker::new(1_000_000, &cal_clock, 100);
        let p1 = tracker
            .prepare_poll(1_000_000, 1_100_000, &cal_clock, &cfg)
            .unwrap();
        tracker
            .on_poll_response(
                p1,
                vec![trade(
                    Some("old"),
                    900_000,
                    ExecOrderSide::Buy,
                    "100",
                    "0.01",
                )],
                false,
                &cfg,
            )
            .unwrap();
        // Force éviction à cutoff = 1_100_000 - 60_000 = 1_040_000
        let p2 = tracker
            .prepare_poll(2_000_000, 1_101_000, &cal_clock, &cfg)
            .unwrap();
        let out = tracker.on_poll_response(p2, vec![], false, &cfg).unwrap();
        assert!(matches!(
            out,
            PollProcessOutcome::Accepted {
                evicted_count: 1,
                ..
            }
        ));
        assert_eq!(tracker.dedup.evicted_below_ms(), Some(1_040_000));

        // Simule recul wm_cal tel que start_date < 1_040_000 en mode calibrated -> bloqué avant poll
        tracker.watermark_calibrated_ms = Some(1_044_000);
        assert_eq!(
            tracker.prepare_poll(3_000_000, 1_102_000, &cal_clock, &cfg),
            Err(PrivateTradesEscalation::DedupFloorViolation)
        );
    }

    #[test]
    fn multiset_dedup_preserves_same_ms_fills_and_dedups_across_polls() {
        let mut tbl = PrivateTradesDedupTable::new(10);
        // Normalisation trade_id vide/whitespace -> None (multiset) + FixedDecimal canonique ("100.0" == "100.00")
        let f_empty = trade(Some(""), 500_000, ExecOrderSide::Buy, "100.0", "0.010");
        let f_ws = trade(Some("   "), 500_000, ExecOrderSide::Buy, "100.00", "0.01");
        let (new1, _) = tbl.ingest_batch(vec![f_empty, f_ws], 400_000).unwrap();
        assert_eq!(new1.len(), 2); // 2 fills identiques distincts dans le même poll
        assert!(new1.iter().all(|t| t.trade_id.is_none()));
        assert_eq!(tbl.len(), 1); // une seule clé canonique dans le multiset

        let f = trade(None, 500_000, ExecOrderSide::Buy, "100", "0.01");
        let (new2, _) = tbl
            .ingest_batch(vec![f.clone(), f.clone()], 400_000)
            .unwrap();
        assert_eq!(new2.len(), 0); // revus à l'identique sur le poll suivant -> dédupliqués
        let (new3, _) = tbl
            .ingest_batch(vec![f.clone(), f.clone(), f], 400_000)
            .unwrap();
        assert_eq!(new3.len(), 1); // 3e fill réel ajouté
    }

    #[test]
    fn ingest_batch_is_atomic_on_saturation_and_blocks_below_evicted_floor() {
        let mut tbl = PrivateTradesDedupTable::new(2);
        let t1 = trade(Some("t1"), 500_000, ExecOrderSide::Buy, "100", "0.01");
        let t2 = trade(Some("t2"), 500_100, ExecOrderSide::Buy, "100", "0.01");
        let t3 = trade(Some("t3"), 500_200, ExecOrderSide::Buy, "100", "0.01");
        let (ins, _) = tbl.ingest_batch(vec![t1], 400_000).unwrap();
        assert_eq!(ins.len(), 1);
        assert_eq!(tbl.len(), 1);

        // Lot [t2, t3] déborde max_entries=2 -> Err(DedupSaturated), t2 NE DOIT PAS être retenu !
        assert_eq!(
            tbl.ingest_batch(vec![t2.clone(), t3], 400_000),
            Err(PrivateTradesEscalation::DedupSaturated)
        );
        assert_eq!(tbl.len(), 1);
        let (retry_t2, _) = tbl.ingest_batch(vec![t2], 400_000).unwrap();
        assert_eq!(retry_t2.len(), 1);
        assert_eq!(tbl.len(), 2);

        // Aucune insertion puis éviction incohérente dans le même lot (old < cutoff suivi de new)
        let mut tbl2 = PrivateTradesDedupTable::new(1);
        let old = trade(Some("old"), 300_000, ExecOrderSide::Buy, "100", "0.01");
        let cur = trade(Some("cur"), 500_000, ExecOrderSide::Buy, "100", "0.01");
        assert_eq!(
            tbl2.ingest_batch(vec![old, cur], 400_000),
            Err(PrivateTradesEscalation::DedupSaturated)
        );
        assert_eq!(tbl2.len(), 0);
        assert_eq!(tbl2.evicted_below_ms(), None);

        // Après éviction effective, tout trade < dedup_evicted_below_ms échoue fail-closed
        let t_old = trade(Some("ev"), 300_000, ExecOrderSide::Buy, "100", "0.01");
        tbl2.ingest_batch(vec![t_old], 200_000).unwrap();
        assert_eq!(tbl2.evict_strictly_below(400_000), 1);
        assert_eq!(tbl2.evicted_below_ms(), Some(400_000));
        let t_late = trade(Some("late"), 399_999, ExecOrderSide::Buy, "100", "0.01");
        assert_eq!(
            tbl2.ingest_batch(vec![t_late], 400_000),
            Err(PrivateTradesEscalation::DedupFloorViolation)
        );
    }

    #[test]
    fn attribute_trade_primary_key_contradiction_unknown_id_collision_and_unknown_side() {
        let clock = ClockSnapshot::from_estimate(true, 0.0, 0.0, 25.0, 4_000);
        let c0 = AttributionCandidate {
            index: 0,
            client_order_id: "cid-0".to_string(),
            venue_order_id: Some("vid-0".to_string()),
            side: ExecOrderSide::Buy,
            price: dec("100"),
            remaining_qty: dec("0.02"),
            sent_ts_ms: 1_000_000,
            end_ts_ms: 1_001_000,
        };
        let c1 = AttributionCandidate {
            index: 1,
            client_order_id: "cid-1".to_string(),
            venue_order_id: Some("vid-1".to_string()),
            side: ExecOrderSide::Buy,
            price: dec("100"),
            remaining_qty: dec("0.02"),
            sent_ts_ms: 1_000_000,
            end_ts_ms: 1_001_000,
        };
        let cands = [c0.clone(), c1];

        // UnknownSide
        let mut t_unk_side = trade(Some("s0"), 1_000_500, ExecOrderSide::Buy, "100", "0.01");
        t_unk_side.side = None;
        assert_eq!(
            attribute_trade(&t_unk_side, &cands, &clock, 5_000),
            AttributionResult::UnknownSide
        );

        // Les deux IDs concordants -> Exact { by_primary_key: true }
        let mut t_both_ok = trade(Some("s1"), 1_000_500, ExecOrderSide::Buy, "100", "0.01");
        t_both_ok.venue_order_id = Some("vid-0".to_string());
        t_both_ok.client_order_id = Some("cid-0".to_string());
        assert_eq!(
            attribute_trade(&t_both_ok, &cands, &clock, 5_000),
            AttributionResult::Exact {
                candidate_index: 0,
                by_primary_key: true
            }
        );

        // Contradiction vid/cid -> InconsistentOrderId (jamais accepté via ||)
        let mut t_contra = t_both_ok.clone();
        t_contra.client_order_id = Some("cid-1".to_string());
        assert_eq!(
            attribute_trade(&t_contra, &cands, &clock, 5_000),
            AttributionResult::InconsistentOrderId
        );
        let mut t_contra_unknown = t_both_ok;
        t_contra_unknown.client_order_id = Some("cid-other".to_string());
        assert_eq!(
            attribute_trade(&t_contra_unknown, &cands, &clock, 5_000),
            AttributionResult::InconsistentOrderId
        );

        // ID externe inconnu (seul ou double) ne retombe JAMAIS sur l'heuristique (1)-(4)
        let mut t_ext_vid = trade(Some("s2"), 1_000_500, ExecOrderSide::Buy, "100", "0.01");
        t_ext_vid.venue_order_id = Some("external-vid".to_string());
        assert_eq!(
            attribute_trade(&t_ext_vid, std::slice::from_ref(&c0), &clock, 5_000),
            AttributionResult::Unmatched
        );
        let mut t_ext_cid = trade(Some("s3"), 1_000_500, ExecOrderSide::Buy, "100", "0.01");
        t_ext_cid.client_order_id = Some("external-cid".to_string());
        assert_eq!(
            attribute_trade(&t_ext_cid, std::slice::from_ref(&c0), &clock, 5_000),
            AttributionResult::Unmatched
        );
        let mut t_ext_both = trade(Some("s4"), 1_000_500, ExecOrderSide::Buy, "100", "0.01");
        t_ext_both.venue_order_id = Some("external-vid".to_string());
        t_ext_both.client_order_id = Some("external-cid".to_string());
        assert_eq!(
            attribute_trade(&t_ext_both, std::slice::from_ref(&c0), &clock, 5_000),
            AttributionResult::Unmatched
        );

        // Collision multi-ordres sans ID -> CollisionNeedsFilledSizeDisambiguation
        let t_coll = trade(Some("s5"), 1_000_500, ExecOrderSide::Buy, "100", "0.01");
        assert_eq!(
            attribute_trade(&t_coll, &cands, &clock, 5_000),
            AttributionResult::CollisionNeedsFilledSizeDisambiguation {
                candidate_indices: vec![0, 1]
            }
        );
    }

    #[test]
    fn clock_desync_r1_r2_failures_venue_anomaly_way_ii_rejections_and_uncal_saturation() {
        let cfg = EngineConfig::default();
        let cal0 = ClockSnapshot::from_estimate(true, 0.0, 5.0, 25.0, 4_000);
        let uncal = ClockSnapshot::from_estimate(false, 0.0, 0.0, 25.0, 4_000);

        // prepare_poll sur ClockAlignmentDesync (les deux sens)
        let tracker_cal = PrivateTradesTracker::new(1_000_000, &cal0, 100);
        assert_eq!(
            tracker_cal.prepare_poll(1_000_000, 1_001_000, &uncal, &cfg),
            Err(PrivateTradesEscalation::ClockAlignmentDesync)
        );
        let mut tracker_uncal = PrivateTradesTracker::new(1_000_000, &uncal, 100);
        assert_eq!(
            tracker_uncal.prepare_poll(1_000_000, 1_001_000, &cal0, &cfg),
            Err(PrivateTradesEscalation::ClockAlignmentDesync)
        );

        // Saturation dédup en Uncalibrated (wm_cal == None)
        let mut sat_uncal = PrivateTradesTracker::new(1_000_000, &uncal, 1);
        let pu = sat_uncal
            .prepare_poll(1_000_000, 1_001_000, &uncal, &cfg)
            .unwrap();
        assert_eq!(
            sat_uncal.on_poll_response(
                pu,
                vec![
                    trade(Some("u1"), 1_000_100, ExecOrderSide::Buy, "100", "0.01"),
                    trade(Some("u2"), 1_000_200, ExecOrderSide::Buy, "100", "0.01"),
                ],
                false,
                &cfg,
            ),
            Err(PrivateTradesEscalation::DedupSaturated)
        );
        assert_eq!(sat_uncal.watermark_calibrated_ms, None);
        assert!(sat_uncal.dedup.is_empty());

        // on_poll_response ignore poll_alignment != current_alignment (sans reanchor)
        let bad_align_poll = InFlightPrivateTradesPoll {
            t_poll_send_mono_us: 9_000_000,
            t_poll_send_local_ms: 1_010_000,
            poll_alignment: ClockAlignment::Calibrated,
            start_date: 1_000_000,
            end_date: 1_010_000,
            eff_overlap_ms: 5_000,
            way_ii_blocked_overlap: false,
        };
        assert_eq!(
            tracker_uncal
                .on_poll_response(bad_align_poll, vec![], false, &cfg)
                .unwrap(),
            PollProcessOutcome::IgnoredDueToClockChange
        );

        // R1 réellement déclenché sur skew positif fort via on_clock_update (t_venue(t_uncal_start) == 0)
        let base_ms: u64 = 1_700_000_000_000;
        let thirty_one_days_ms: u64 = MAX_PRIVATE_TRADE_RANGE_MS + 86_400_000;
        let mut r1_skew = PrivateTradesTracker::new(base_ms, &uncal, 100);
        let strong_pos_skew = ClockSnapshot::from_estimate(true, base_ms as f64, 5.0, 25.0, 4_000);
        assert_eq!(
            r1_skew.on_clock_update(
                &strong_pos_skew,
                base_ms + thirty_one_days_ms,
                5_000_000,
                &cfg
            ),
            Err(PrivateTradesEscalation::GapExceeds30Days)
        );
        assert_eq!(r1_skew.last_clock_reanchor_mono_us, Some(5_000_000));
        assert!(r1_skew.last_healthy_cal_poll.is_none());

        // R1 violant dedup_evicted_below_ms -> Err(DedupFloorViolation)
        let mut r1_floor = PrivateTradesTracker::new(1_000_000, &cal0, 100);
        let p_seed = r1_floor
            .prepare_poll(1_000_000, 1_100_000, &cal0, &cfg)
            .unwrap();
        r1_floor
            .on_poll_response(
                p_seed,
                vec![trade(
                    Some("o1"),
                    950_000,
                    ExecOrderSide::Buy,
                    "100",
                    "0.01",
                )],
                false,
                &cfg,
            )
            .unwrap();
        let p_ev = r1_floor
            .prepare_poll(2_000_000, 1_101_000, &cal0, &cfg)
            .unwrap();
        r1_floor
            .on_poll_response(p_ev, vec![], false, &cfg)
            .unwrap();
        assert_eq!(r1_floor.dedup.evicted_below_ms(), Some(1_040_000));
        r1_floor
            .on_clock_update(&uncal, 1_000_000, 3_000_000, &cfg)
            .unwrap();
        assert_eq!(
            r1_floor.on_clock_update(&cal0, 1_102_000, 4_000_000, &cfg),
            Err(PrivateTradesEscalation::DedupFloorViolation)
        );
        assert_eq!(r1_floor.last_clock_reanchor_mono_us, Some(4_000_000));

        // R2 violant dedup_evicted_below_ms -> Err(DedupFloorViolation)
        let mut r2_floor = PrivateTradesTracker::new(1_000_000, &cal0, 100);
        let q1 = r2_floor
            .prepare_poll(1_000_000, 1_100_000, &cal0, &cfg)
            .unwrap();
        r2_floor
            .on_poll_response(
                q1,
                vec![trade(
                    Some("o2"),
                    950_000,
                    ExecOrderSide::Buy,
                    "100",
                    "0.01",
                )],
                false,
                &cfg,
            )
            .unwrap();
        let q2 = r2_floor
            .prepare_poll(2_000_000, 1_101_000, &cal0, &cfg)
            .unwrap();
        r2_floor.on_poll_response(q2, vec![], false, &cfg).unwrap();
        let cal_shift = ClockSnapshot::from_estimate(true, 100_000.0, 5.0, 25.0, 4_000);
        assert_eq!(
            r2_floor.on_clock_update(&cal_shift, 1_102_000, 3_000_000, &cfg),
            Err(PrivateTradesEscalation::DedupFloorViolation)
        );
        assert_eq!(r2_floor.last_clock_reanchor_mono_us, Some(3_000_000));

        // R2 violant 30 j -> Err(GapExceeds30Days)
        let mut r2_gap = PrivateTradesTracker::new(1_000_000, &cal0, 100);
        let cal_small_shift = ClockSnapshot::from_estimate(true, 10.0, 5.0, 25.0, 4_000);
        assert_eq!(
            r2_gap.on_clock_update(
                &cal_small_shift,
                1_000_000 + thirty_one_days_ms,
                2_000_000,
                &cfg
            ),
            Err(PrivateTradesEscalation::GapExceeds30Days)
        );

        // venue_clock_anomaly : tdt > end_date ne fait pas avancer wm_cal au-delà de end_date
        let mut anom = PrivateTradesTracker::new(1_000_000, &cal0, 100);
        let pa = anom
            .prepare_poll(1_000_000, 1_005_000, &cal0, &cfg)
            .unwrap();
        let out_a = anom
            .on_poll_response(
                pa,
                vec![trade(
                    Some("future"),
                    1_050_000,
                    ExecOrderSide::Buy,
                    "100",
                    "0.01",
                )],
                false,
                &cfg,
            )
            .unwrap();
        assert!(matches!(
            out_a,
            PollProcessOutcome::Accepted {
                venue_clock_anomaly: true,
                ..
            }
        ));
        assert_eq!(anom.watermark_calibrated_ms, Some(1_005_000));

        // verify_terminal_close_way_ii refus ciblés
        let mut w = PrivateTradesTracker::new(1_000_000, &cal0, 100);
        let sent_ts = 1_000_000;
        let closed_ts = 1_001_000;
        let closed_mono = 2_000_000;
        let p_valid = w
            .prepare_poll(closed_mono + 5_100_000, closed_ts + 5_100, &cal0, &cfg)
            .unwrap();
        w.on_poll_response(p_valid, vec![], false, &cfg).unwrap();
        assert!(
            w.verify_terminal_close_way_ii(sent_ts, closed_ts, closed_mono, &cal0, &cfg)
                .is_some()
        );
        // (1) t_poll_send_mono_us <= last_clock_reanchor_mono_us
        let mut w_re = w.clone();
        w_re.last_clock_reanchor_mono_us = Some(closed_mono + 5_100_000);
        assert!(
            w_re.verify_terminal_close_way_ii(sent_ts, closed_ts, closed_mono, &cal0, &cfg)
                .is_none()
        );
        // (2) trou dans covered_ranges_cal
        let mut w_hole = w.clone();
        w_hole.covered_ranges_cal = vec![(995_000, 1_002_000), (1_004_000, 1_010_000)];
        assert!(
            w_hole
                .verify_terminal_close_way_ii(sent_ts, closed_ts, closed_mono, &cal0, &cfg)
                .is_none()
        );
        // (3) wm_cal <= cover_hi
        let mut w_wm = w.clone();
        w_wm.watermark_calibrated_ms = Some(closed_ts + cfg.post_terminal_grace_ms);
        assert!(
            w_wm.verify_terminal_close_way_ii(sent_ts, closed_ts, closed_mono, &cal0, &cfg)
                .is_none()
        );
        // (4) t_poll_send_local_ms < closed_ts_ms + grace_ms (même si mono OK)
        let mut w_local = PrivateTradesTracker::new(1_000_000, &cal0, 100);
        let p_local = w_local
            .prepare_poll(closed_mono + 5_100_000, closed_ts + 4_999, &cal0, &cfg)
            .unwrap();
        w_local
            .on_poll_response(p_local, vec![], false, &cfg)
            .unwrap();
        assert!(
            w_local
                .verify_terminal_close_way_ii(sent_ts, closed_ts, closed_mono, &cal0, &cfg)
                .is_none()
        );
    }
}
