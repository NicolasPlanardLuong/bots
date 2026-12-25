//! Machine à états `RoleAllocator` (`SensorOnly | Quoting | Draining | Quarantined`),
//! 7 déclencheurs canoniques `(1)..(7)`, latch monotone sticky, hystérésis `K_enter`/`K_exit`,
//! véto propre et snapshots `RoleAssignmentSnapshot` versionnés (`REQ-ROL-003..009`).
//!
//! Zéro `unsafe`, zéro `.unwrap()`/`.expect()`/`panic!()`/`slice[i]` hors tests, zéro `HashMap`.

use std::collections::{BTreeMap, BTreeSet};

use domain::TradingPair;

use crate::config::{EngineConfig, ZeroWeightsPolicy};
use crate::exec_record::{
    ClockAlignment, ExecutionRecord, LatchScope, MarkoutSourceKind, PairRoleSnapshot,
    PairRoleState, RoleSnapshotSource,
};
use crate::markout::RoleMarkoutSummary;

/// Clé persistante unique d'une paire quotable ou capteur (indexée par `sub_account_id`, jamais `feed_label`).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PairKey {
    pub sub_account_id: String,
    pub symbol: TradingPair,
}

impl PairKey {
    pub fn new(sub_account_id: impl Into<String>, symbol: TradingPair) -> Self {
        Self {
            sub_account_id: sub_account_id.into(),
            symbol,
        }
    }
}

/// Portée structurelle d'une escalade vers `PairRole::Quarantined` (`REQ-ROL-004`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuarantineScopeKind {
    Pair,
    SubAccount,
    GlobalKillSwitch,
}

/// Politique d'annulation `DELETE` exacte associée à chacun des 7 déclencheurs `(1)..(7)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuarantineDeletePolicy {
    /// Déclencheur `(1)` : côté opposé actif seul (le slot fautif est annulé/réconcilié par son cycle).
    OppositeSideOnly,
    /// Déclencheur `(2)` double-live : annuler `V1`, `V2` et le côté opposé.
    FaultyVersionsAndOpposite,
    /// Déclencheurs `(3)-(4), (6)-(7)` : annulation des deux côtés actifs.
    BothSides,
    /// Déclencheur `(5)` orphelin au démarrage (`startup_orphan_policy = quarantine`) : zéro `DELETE`.
    None,
}

/// Énumération canonique exhaustive des **7 déclencheurs `(1)..(7)`** (`REQ-ROL-004`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuarantineReason {
    /// `(1)` Transition d'un slot vers `OrderState::Quarantined` (hors `404 place_order` sticky `(3)`).
    OrderSlotQuarantined { detail_code: &'static str },
    /// `(2)` Double-live `V1` et `V2` actifs simultanément (`REQ-EXE-005 (1)`).
    DoubleLiveReplace,
    /// `(3)` `HTTP 404` sur `place_order` (paire `i`, **sticky**).
    PlaceOrderNotFound,
    /// `(3)` `HTTP 404` sur `GET /1.0/trades/private/{symbol}` (paire `i`, **sticky**).
    PrivateTradesNotFound,
    /// `(3)` `HTTP 400/409/422` sur `GET /1.0/trades/private/{symbol}` (sub-account, **sticky**).
    PrivateTradesStructuralHttp,
    /// `(3)` Erreur `JsonDeserialize` / parsing / schéma sur `private_trades` (sub-account, **sticky**).
    PrivateTradesSchemaError,
    /// `(3)` `HTTP 502..=504` (GET lecture seule), transitoires / timeout / `429` persistants.
    PersistentTransportTimeout { sub_account_wide: bool },
    /// `(4)` Anomalie `REQ-EXE-006` (side inconnu, collision clé primaire, pagination tronquée,
    /// saturation dédup, trou `> 30 j`, violation `dedup_evicted_below_ms`).
    PrivateTradesAnomaly { detail_code: &'static str },
    /// `(5)` Orphelins au démarrage avec `startup_orphan_policy = quarantine` (paire `i`, **sticky**, 0 `DELETE`).
    StartupOrphan,
    /// `(6)` `ErrorKind::Fatal` (tout état, **sticky** ; sub-account si `Client` partagé affecté).
    FatalError { sub_account_wide: bool },
    /// `(6)` Dépassement `max_drain_duration_secs` en état `Draining` (paire `i`, non-sticky).
    DrainTimeout,
    /// `(7)` Kill-switch journalier global (`GlobalKillSwitch`, **sticky**).
    KillSwitch,
    /// `(7)` Saut NTP / `ErrorKind::Fatal` horloge (**sticky**).
    NtpJump,
    /// `(7)` `consecutive_rejects >= max_consecutive_rejects` (paire `i`, non-sticky).
    ConsecutiveRejects,
    /// `(7)` `InventoryDrift` base atteint `K_drift` (paire `i`, **sticky**).
    InventoryDriftBase,
    /// `(7)` `InventoryDrift` quote atteint `K_drift` (sub-account, **sticky**).
    InventoryDriftQuote,
}

impl QuarantineReason {
    /// Numéro canonique du déclencheur dans `REQ-ROL-004` (`1..=7`).
    #[inline]
    pub const fn trigger_id(self) -> u8 {
        match self {
            Self::OrderSlotQuarantined { .. } => 1,
            Self::DoubleLiveReplace => 2,
            Self::PlaceOrderNotFound
            | Self::PrivateTradesNotFound
            | Self::PrivateTradesStructuralHttp
            | Self::PrivateTradesSchemaError
            | Self::PersistentTransportTimeout { .. } => 3,
            Self::PrivateTradesAnomaly { .. } => 4,
            Self::StartupOrphan => 5,
            Self::FatalError { .. } | Self::DrainTimeout => 6,
            Self::KillSwitch
            | Self::NtpJump
            | Self::ConsecutiveRejects
            | Self::InventoryDriftBase
            | Self::InventoryDriftQuote => 7,
        }
    }

    /// Portée exacte de la quarantaine (`Pair` / `SubAccount` / `GlobalKillSwitch`).
    #[inline]
    pub const fn scope_kind(self) -> QuarantineScopeKind {
        match self {
            Self::KillSwitch => QuarantineScopeKind::GlobalKillSwitch,
            Self::PrivateTradesStructuralHttp
            | Self::PrivateTradesSchemaError
            | Self::InventoryDriftQuote => QuarantineScopeKind::SubAccount,
            Self::PersistentTransportTimeout { sub_account_wide }
            | Self::FatalError { sub_account_wide } => {
                if sub_account_wide {
                    QuarantineScopeKind::SubAccount
                } else {
                    QuarantineScopeKind::Pair
                }
            }
            Self::OrderSlotQuarantined { .. }
            | Self::DoubleLiveReplace
            | Self::PlaceOrderNotFound
            | Self::PrivateTradesNotFound
            | Self::PrivateTradesAnomaly { .. }
            | Self::StartupOrphan
            | Self::DrainTimeout
            | Self::NtpJump
            | Self::ConsecutiveRejects
            | Self::InventoryDriftBase => QuarantineScopeKind::Pair,
        }
    }

    /// Indique si la raison arme le latch *sticky* `operator_ack_required` (`REQ-ROL-008`).
    #[inline]
    pub const fn is_sticky(self) -> bool {
        matches!(
            self,
            Self::PlaceOrderNotFound
                | Self::PrivateTradesNotFound
                | Self::PrivateTradesStructuralHttp
                | Self::PrivateTradesSchemaError
                | Self::StartupOrphan
                | Self::FatalError { .. }
                | Self::KillSwitch
                | Self::NtpJump
                | Self::InventoryDriftBase
                | Self::InventoryDriftQuote
        )
    }

    /// Politique `DELETE` normative exacte (`REQ-ROL-004`).
    #[inline]
    pub const fn delete_policy(self) -> QuarantineDeletePolicy {
        match self {
            Self::OrderSlotQuarantined { .. } => QuarantineDeletePolicy::OppositeSideOnly,
            Self::DoubleLiveReplace => QuarantineDeletePolicy::FaultyVersionsAndOpposite,
            Self::StartupOrphan => QuarantineDeletePolicy::None,
            Self::PlaceOrderNotFound
            | Self::PrivateTradesNotFound
            | Self::PrivateTradesStructuralHttp
            | Self::PrivateTradesSchemaError
            | Self::PersistentTransportTimeout { .. }
            | Self::PrivateTradesAnomaly { .. }
            | Self::FatalError { .. }
            | Self::DrainTimeout
            | Self::KillSwitch
            | Self::NtpJump
            | Self::ConsecutiveRejects
            | Self::InventoryDriftBase
            | Self::InventoryDriftQuote => QuarantineDeletePolicy::BothSides,
        }
    }

    /// Code canonique déterministe pour `reason_codes` / `StickyLatchSet`.
    #[inline]
    pub const fn code(self) -> &'static str {
        match self {
            Self::OrderSlotQuarantined { detail_code } => detail_code,
            Self::DoubleLiveReplace => "double_live_replace",
            Self::PlaceOrderNotFound => "place_order_404_sticky",
            Self::PrivateTradesNotFound => "private_trades_404_sticky",
            Self::PrivateTradesStructuralHttp => "private_trades_structural_http_sticky",
            Self::PrivateTradesSchemaError => "private_trades_schema_error_sticky",
            Self::PersistentTransportTimeout {
                sub_account_wide: true,
            } => "persistent_transport_timeout_sub_account",
            Self::PersistentTransportTimeout {
                sub_account_wide: false,
            } => "persistent_transport_timeout_pair",
            Self::PrivateTradesAnomaly { detail_code } => detail_code,
            Self::StartupOrphan => "startup_orphan_quarantine_sticky",
            Self::FatalError {
                sub_account_wide: true,
            } => "fatal_error_sub_account_sticky",
            Self::FatalError {
                sub_account_wide: false,
            } => "fatal_error_pair_sticky",
            Self::DrainTimeout => "drain_timeout",
            Self::KillSwitch => "kill_switch_global_sticky",
            Self::NtpJump => "ntp_jump_sticky",
            Self::ConsecutiveRejects => "consecutive_rejects",
            Self::InventoryDriftBase => "inventory_drift_base_sticky",
            Self::InventoryDriftQuote => "inventory_drift_quote_sticky",
        }
    }
}

/// Résultat retourné après application d'un déclencheur de quarantaine.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuarantineAction {
    pub latch_scope: LatchScope,
    pub affected_pairs: Vec<PairKey>,
    pub sticky: bool,
    pub newly_latched_sticky: bool,
    pub delete_policy: QuarantineDeletePolicy,
    pub reason_code: &'static str,
    pub trigger_id: u8,
}

/// Entrées d'une évaluation périodique de rôle (`REQ-ROL-006`, `REQ-ROL-007`).
#[derive(Debug, Clone, Copy)]
pub struct RoleEvalInput {
    pub markout: RoleMarkoutSummary,
    pub weights_stale: bool,
    pub has_active_lead: bool,
    pub clock_alignment: ClockAlignment,
    pub pair_active: bool,
    pub now_epoch_ms: u64,
    pub now_mono_us: u64,
}

/// Résultat de complétion de `Draining -> SensorOnly`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DrainCompleteOutcome {
    pub transitioned: bool,
    pub emit_residual_dust_event: bool,
}

/// Résultat d'une tentative de sortie de `PairRole::Quarantined -> SensorOnly` (`REQ-ROL-008`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuarantineRecoveryOutcome {
    RecoveredToSensorOnly { reset_consecutive_rejects: bool },
    BlockedStickyAckRequired,
    PendingConditions,
    NotQuarantined,
}

/// État interne par paire géré par `RoleAllocator`.
#[derive(Debug, Clone)]
pub struct PairRoleEntry {
    pub feed_label: Option<String>,
    pub sensor_only: bool,
    pub state: PairRoleState,
    pub prev_state: Option<PairRoleState>,
    pub operator_ack_required: bool,
    pub enter_streak: u32,
    pub exit_streak: u32,
    pub recover_streak: u32,
    pub veto_cooldown_until_ms: Option<u64>,
    pub quarantined_since_mono_us: Option<u64>,
    pub draining_since_mono_us: Option<u64>,
    pub last_markout: RoleMarkoutSummary,
    pub last_weights_stale: bool,
    pub last_has_active_lead: bool,
    pub last_clock_alignment: ClockAlignment,
    pub reason_codes: Vec<String>,
}

impl PairRoleEntry {
    fn new(feed_label: Option<String>, sensor_only: bool) -> Self {
        Self {
            feed_label,
            sensor_only,
            state: PairRoleState::SensorOnly,
            prev_state: None,
            operator_ack_required: false,
            enter_streak: 0,
            exit_streak: 0,
            recover_streak: 0,
            veto_cooldown_until_ms: None,
            quarantined_since_mono_us: None,
            draining_since_mono_us: None,
            last_markout: RoleMarkoutSummary {
                source_kind: MarkoutSourceKind::PublicProxy,
                n_samples: 0,
                n_blocks: 0,
                n_own_fills: 0,
                mean_bps: None,
                mean_own_bps: None,
                lcb_bps: None,
                cvar_05_bps: None,
            },
            last_weights_stale: true,
            last_has_active_lead: false,
            last_clock_alignment: ClockAlignment::Uncalibrated,
            reason_codes: Vec::new(),
        }
    }

    fn set_state(&mut self, next: PairRoleState) {
        if self.state != next {
            self.prev_state = Some(self.state);
            self.state = next;
        }
    }

    fn push_reason(&mut self, code: &str) {
        if !self.reason_codes.iter().any(|c| c == code) {
            if self.reason_codes.len() >= 16 {
                self.reason_codes.remove(0);
            }
            self.reason_codes.push(code.to_string());
        }
    }
}

/// Indique si une portée de latch couvre la paire `key`.
fn scope_covers(scope: &LatchScope, key: &PairKey) -> bool {
    match scope {
        LatchScope::GlobalKillSwitch => true,
        LatchScope::SubAccount { sub_account_id } => key.sub_account_id == *sub_account_id,
        LatchScope::Pair {
            sub_account_id,
            symbol,
        } => key.sub_account_id == *sub_account_id && key.symbol == *symbol,
    }
}

/// Machine à états centralisée et déterministe de `RoleAllocator` (`REQ-ROL-003..009`).
#[derive(Debug, Clone)]
pub struct RoleAllocator {
    entries: BTreeMap<PairKey, PairRoleEntry>,
    active_sticky_latches: BTreeSet<LatchScope>,
    global_kill_switch_latched: bool,
    snapshot_version: u64,
}

impl RoleAllocator {
    /// Initialise le registre avec épinglage permanent `SensorOnly` pour tout `--sensor-feed`.
    pub fn new(pairs: Vec<(PairKey, Option<String>, bool /*sensor_only*/)>) -> Self {
        let mut entries = BTreeMap::new();
        for (key, feed_label, sensor_only) in pairs {
            entries.insert(key, PairRoleEntry::new(feed_label, sensor_only));
        }
        Self {
            entries,
            active_sticky_latches: BTreeSet::new(),
            global_kill_switch_latched: false,
            snapshot_version: 0,
        }
    }

    pub fn active_sticky_latches(&self) -> &BTreeSet<LatchScope> {
        &self.active_sticky_latches
    }

    pub fn entry(&self, key: &PairKey) -> Option<&PairRoleEntry> {
        self.entries.get(key)
    }

    pub fn state(&self, key: &PairKey) -> Option<PairRoleState> {
        self.entries.get(key).map(|e| e.state)
    }

    pub fn is_sticky_quarantined(&self, key: &PairKey) -> bool {
        self.entries
            .get(key)
            .is_some_and(|e| e.state == PairRoleState::Quarantined && e.operator_ack_required)
    }

    pub fn global_kill_switch_latched(&self) -> bool {
        self.global_kill_switch_latched
    }

    pub fn current_snapshot_version(&self) -> u64 {
        self.snapshot_version
    }

    /// Applique un latch sticky reconstruit au démarrage depuis `exec-*.ndjson` (`REQ-EXE-002`, `REQ-ROL-004`).
    /// Retourne `true` si cette portée exacte n'était pas déjà active dans `active_sticky_latches`.
    pub fn apply_persisted_latch(
        &mut self,
        scope: &LatchScope,
        reason: &str,
        now_mono_us: u64,
    ) -> bool {
        let newly_latched_sticky = self.active_sticky_latches.insert(scope.clone());
        if matches!(scope, LatchScope::GlobalKillSwitch) {
            self.global_kill_switch_latched = true;
        }
        for (key, entry) in &mut self.entries {
            if entry.sensor_only || !scope_covers(scope, key) {
                continue;
            }
            entry.operator_ack_required = true;
            entry.set_state(PairRoleState::Quarantined);
            entry.quarantined_since_mono_us.get_or_insert(now_mono_us);
            entry.draining_since_mono_us = None;
            entry.enter_streak = 0;
            entry.exit_streak = 0;
            entry.recover_streak = 0;
            entry.push_reason(reason);
        }
        newly_latched_sticky
    }

    /// Applique un déclencheur canonique `(1)..(7)` avec latch monotone `operator_ack_required |= is_sticky()`.
    /// `newly_latched_sticky` vaut `true` dès qu'une nouvelle portée exacte est ajoutée à `active_sticky_latches`
    /// (y compris lors d'un élargissement `Pair` -> `SubAccount` ou `GlobalKillSwitch`).
    pub fn escalate_quarantine(
        &mut self,
        source_key: &PairKey,
        reason: QuarantineReason,
        now_mono_us: u64,
    ) -> QuarantineAction {
        let sticky = reason.is_sticky();
        let scope = match reason.scope_kind() {
            QuarantineScopeKind::GlobalKillSwitch => {
                self.global_kill_switch_latched = true;
                LatchScope::GlobalKillSwitch
            }
            QuarantineScopeKind::SubAccount => LatchScope::SubAccount {
                sub_account_id: source_key.sub_account_id.clone(),
            },
            QuarantineScopeKind::Pair => LatchScope::Pair {
                sub_account_id: source_key.sub_account_id.clone(),
                symbol: source_key.symbol.clone(),
            },
        };

        let is_sensor_only_pair = matches!(scope, LatchScope::Pair { .. })
            && self.entries.get(source_key).is_some_and(|e| e.sensor_only);
        let newly_latched_sticky = if sticky && !is_sensor_only_pair {
            self.active_sticky_latches.insert(scope.clone())
        } else {
            false
        };

        let mut affected_pairs = Vec::new();
        for (key, entry) in &mut self.entries {
            if entry.sensor_only || !scope_covers(&scope, key) {
                continue;
            }
            entry.operator_ack_required |= sticky;
            entry.set_state(PairRoleState::Quarantined);
            entry.quarantined_since_mono_us.get_or_insert(now_mono_us);
            entry.draining_since_mono_us = None;
            entry.enter_streak = 0;
            entry.exit_streak = 0;
            entry.recover_streak = 0;
            entry.push_reason(reason.code());
            affected_pairs.push(key.clone());
        }

        QuarantineAction {
            latch_scope: scope,
            affected_pairs,
            sticky,
            newly_latched_sticky,
            delete_policy: reason.delete_policy(),
            reason_code: reason.code(),
            trigger_id: reason.trigger_id(),
        }
    }

    /// Évalue la transition périodique d'une paire (`REQ-ROL-003`, `REQ-ROL-004`, `REQ-ROL-006`, `REQ-ROL-007`).
    pub fn evaluate_transition(
        &mut self,
        key: &PairKey,
        input: RoleEvalInput,
        cfg: &EngineConfig,
    ) -> PairRoleState {
        let Some(entry) = self.entries.get_mut(key) else {
            return PairRoleState::SensorOnly;
        };

        entry.last_markout = input.markout;
        entry.last_weights_stale = input.weights_stale;
        entry.last_has_active_lead = input.has_active_lead;
        entry.last_clock_alignment = input.clock_alignment;

        // Tout flux `--sensor-feed` est épinglé en permanence en `SensorOnly`.
        if entry.sensor_only {
            entry.state = PairRoleState::SensorOnly;
            entry.enter_streak = 0;
            entry.exit_streak = 0;
            return PairRoleState::SensorOnly;
        }

        let veto_active = input.markout.n_own_fills >= cfg.n_own_veto_min
            && input
                .markout
                .mean_own_bps
                .is_none_or(|m| !m.is_finite() || m < cfg.own_veto_bps);

        if veto_active {
            let until = input
                .now_epoch_ms
                .saturating_add(cfg.post_veto_cooldown_secs.saturating_mul(1_000));
            entry.veto_cooldown_until_ms = Some(
                entry
                    .veto_cooldown_until_ms
                    .map_or(until, |prev| prev.max(until)),
            );
            entry.push_reason("own_markout_veto");
        }

        match entry.state {
            PairRoleState::Quarantined | PairRoleState::Draining => entry.state,
            PairRoleState::Quoting => {
                if veto_active {
                    entry.set_state(PairRoleState::Draining);
                    entry.draining_since_mono_us = Some(input.now_mono_us);
                    entry.enter_streak = 0;
                    entry.exit_streak = 0;
                    return entry.state;
                }

                let bad_lcb = input
                    .markout
                    .lcb_bps
                    .is_some_and(|v| !v.is_finite() || v < cfg.theta_exit_bps);
                let bad_cvar = input
                    .markout
                    .cvar_05_bps
                    .is_some_and(|v| !v.is_finite() || v < cfg.cvar_exit_floor_bps);

                if bad_lcb || bad_cvar {
                    entry.exit_streak = entry.exit_streak.saturating_add(1);
                    if entry.exit_streak >= cfg.k_exit {
                        entry.set_state(PairRoleState::Draining);
                        entry.draining_since_mono_us = Some(input.now_mono_us);
                        entry.enter_streak = 0;
                        entry.exit_streak = 0;
                        entry.push_reason(if bad_lcb {
                            "exit_lcb_below_threshold"
                        } else {
                            "exit_cvar_below_floor"
                        });
                    }
                } else {
                    entry.exit_streak = 0;
                }
                entry.state
            }
            PairRoleState::SensorOnly => {
                let sample_floors_ok = match input.markout.source_kind {
                    MarkoutSourceKind::PublicProxy => {
                        input.markout.n_samples >= cfg.min_markout_samples
                            && input.markout.n_blocks >= cfg.min_markout_blocks
                    }
                    MarkoutSourceKind::OwnFills => {
                        input.markout.n_samples >= cfg.min_own_markout_samples
                            && input.markout.n_blocks >= cfg.min_own_markout_blocks
                    }
                };
                let lcb_ok = input
                    .markout
                    .lcb_bps
                    .is_some_and(|v| v.is_finite() && v >= cfg.theta_enter_bps);
                let cvar_ok = input
                    .markout
                    .cvar_05_bps
                    .is_some_and(|v| v.is_finite() && v >= cfg.cvar_floor_bps);
                let cooldown_ok = entry
                    .veto_cooldown_until_ms
                    .is_none_or(|until| input.now_epoch_ms >= until);
                let lead_policy_ok = cfg.zero_weights_policy == ZeroWeightsPolicy::AllowNoLead
                    || input.has_active_lead;

                let all_ok = input.pair_active
                    && !entry.operator_ack_required
                    && sample_floors_ok
                    && lcb_ok
                    && cvar_ok
                    && !veto_active
                    && cooldown_ok
                    && lead_policy_ok;

                if all_ok {
                    entry.enter_streak = entry.enter_streak.saturating_add(1);
                    if entry.enter_streak >= cfg.k_enter {
                        entry.set_state(PairRoleState::Quoting);
                        entry.enter_streak = 0;
                        entry.exit_streak = 0;
                        entry.reason_codes.clear();
                        entry.push_reason("promoted_to_quoting");
                    }
                } else {
                    entry.enter_streak = 0;
                }
                entry.state
            }
        }
    }

    /// Tente de clôturer `Draining -> SensorOnly` (0 ordre ouvert confirmé + plat ou `DustBelowMinOrder`).
    pub fn complete_drain(
        &mut self,
        key: &PairKey,
        open_orders_count: usize,
        is_flat_or_dust: bool,
        has_nonzero_dust: bool,
    ) -> DrainCompleteOutcome {
        let Some(entry) = self.entries.get_mut(key) else {
            return DrainCompleteOutcome {
                transitioned: false,
                emit_residual_dust_event: false,
            };
        };
        if entry.state != PairRoleState::Draining || open_orders_count != 0 || !is_flat_or_dust {
            return DrainCompleteOutcome {
                transitioned: false,
                emit_residual_dust_event: false,
            };
        }
        entry.set_state(PairRoleState::SensorOnly);
        entry.draining_since_mono_us = None;
        entry.enter_streak = 0;
        entry.exit_streak = 0;
        entry.push_reason(if has_nonzero_dust {
            "drained_residual_dust"
        } else {
            "drained_flat"
        });
        DrainCompleteOutcome {
            transitioned: true,
            emit_residual_dust_event: has_nonzero_dust,
        }
    }

    /// Vérifie le timeout `max_drain_duration_secs` en état `Draining` (`REQ-ROL-004 (6)`).
    pub fn check_drain_timeout(
        &mut self,
        key: &PairKey,
        now_mono_us: u64,
        cfg: &EngineConfig,
    ) -> Option<QuarantineAction> {
        let timed_out = self.entries.get(key).is_some_and(|e| {
            e.state == PairRoleState::Draining
                && e.draining_since_mono_us.is_some_and(|since| {
                    now_mono_us.saturating_sub(since)
                        >= cfg.max_drain_duration_secs.saturating_mul(1_000_000)
                })
        });
        if timed_out {
            Some(self.escalate_quarantine(key, QuarantineReason::DrainTimeout, now_mono_us))
        } else {
            None
        }
    }

    /// Tentative de sortie automatique runtime `PairRole::Quarantined -> SensorOnly` (`REQ-ROL-008`).
    ///
    /// Strictement bloquée si `operator_ack_required == true` (sticky).
    /// Exige `(a) exchange_reconciled`, `(b) quarantine_cooldown_secs écoulé`, et `(c) K_recover sondes saines`.
    pub fn try_auto_recover_quarantine(
        &mut self,
        key: &PairKey,
        exchange_reconciled: bool,
        health_probe_ok: bool,
        now_mono_us: u64,
        cfg: &EngineConfig,
    ) -> QuarantineRecoveryOutcome {
        let Some(entry) = self.entries.get_mut(key) else {
            return QuarantineRecoveryOutcome::NotQuarantined;
        };
        if entry.state != PairRoleState::Quarantined {
            return QuarantineRecoveryOutcome::NotQuarantined;
        }
        if entry.operator_ack_required {
            entry.recover_streak = 0;
            return QuarantineRecoveryOutcome::BlockedStickyAckRequired;
        }

        if exchange_reconciled && health_probe_ok {
            entry.recover_streak = entry.recover_streak.saturating_add(1);
        } else {
            entry.recover_streak = 0;
            return QuarantineRecoveryOutcome::PendingConditions;
        }

        let cooldown_ok = entry.quarantined_since_mono_us.is_some_and(|since| {
            now_mono_us.saturating_sub(since)
                >= cfg.quarantine_cooldown_secs.saturating_mul(1_000_000)
        });
        if cooldown_ok && entry.recover_streak >= cfg.k_recover {
            entry.set_state(PairRoleState::SensorOnly);
            entry.quarantined_since_mono_us = None;
            entry.enter_streak = 0;
            entry.exit_streak = 0;
            entry.recover_streak = 0;
            entry.push_reason("quarantine_auto_recovered");
            QuarantineRecoveryOutcome::RecoveredToSensorOnly {
                reset_consecutive_rejects: true,
            }
        } else {
            QuarantineRecoveryOutcome::PendingConditions
        }
    }

    /// Acquittement explicite au démarrage (uniquement après succès complet des étapes `1..6`,
    /// `REQ-EXE-002`, `REQ-ROL-008`). Retire **uniquement** `cleared_scope` de `active_sticky_latches`
    /// et recalcule `operator_ack_required` depuis l'union des portées restantes.
    /// Ramène vers `SensorOnly` uniquement si `!entry.sensor_only && !entry.operator_ack_required`.
    pub fn apply_startup_sticky_ack(&mut self, cleared_scope: &LatchScope) -> Vec<PairKey> {
        self.active_sticky_latches.remove(cleared_scope);
        self.global_kill_switch_latched = self
            .active_sticky_latches
            .contains(&LatchScope::GlobalKillSwitch);

        let mut cleared = Vec::new();
        for (key, entry) in &mut self.entries {
            if entry.sensor_only {
                continue;
            }
            let still_latched = self
                .active_sticky_latches
                .iter()
                .any(|s| scope_covers(s, key));
            let was_ack_required = entry.operator_ack_required;
            entry.operator_ack_required = still_latched;
            if was_ack_required && !still_latched {
                entry.set_state(PairRoleState::SensorOnly);
                entry.quarantined_since_mono_us = None;
                entry.enter_streak = 0;
                entry.exit_streak = 0;
                entry.recover_streak = 0;
                entry.push_reason("startup_sticky_ack_cleared");
                cleared.push(key.clone());
            }
        }
        cleared
    }

    /// Produit un `ExecutionRecord::RoleAssignmentSnapshot` immuable avec `version >= 1` monotone.
    pub fn build_snapshot(
        &mut self,
        source: RoleSnapshotSource,
        computed_at_ms: u64,
        computed_at_mono_us: u64,
        weights: BTreeMap<TradingPair, BTreeMap<TradingPair, f64>>,
    ) -> ExecutionRecord {
        self.snapshot_version = self.snapshot_version.saturating_add(1).max(1);
        let pairs = self
            .entries
            .iter()
            .map(|(key, entry)| PairRoleSnapshot {
                sub_account_id: Some(key.sub_account_id.clone()),
                feed_label: entry.feed_label.clone(),
                symbol: key.symbol.clone(),
                state: entry.state,
                prev_state: entry.prev_state,
                operator_ack_required: entry.operator_ack_required,
                source_kind: entry.last_markout.source_kind,
                n_samples: entry.last_markout.n_samples,
                n_blocks: entry.last_markout.n_blocks,
                n_own_fills: entry.last_markout.n_own_fills,
                mean_bps: entry.last_markout.mean_bps,
                lcb_bps: entry.last_markout.lcb_bps,
                cvar_05_bps: entry.last_markout.cvar_05_bps,
                weights_stale: entry.last_weights_stale,
                has_active_lead: entry.last_has_active_lead,
                clock_alignment: entry.last_clock_alignment,
                veto_cooldown_until_ms: entry.veto_cooldown_until_ms,
                reason_codes: entry.reason_codes.clone(),
            })
            .collect();

        ExecutionRecord::RoleAssignmentSnapshot {
            version: self.snapshot_version,
            computed_at_ms,
            computed_at_mono_us,
            source,
            weights,
            pairs,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SA_1: &str = "sa_0123456789abcdef0123456789abcdef";
    const SA_2: &str = "sa_fedcba9876543210fedcba9876543210";

    fn pk(sa: &str, sym: &str) -> PairKey {
        PairKey::new(sa, TradingPair::parse(sym).unwrap())
    }

    fn good_input(now_epoch_ms: u64, now_mono_us: u64) -> RoleEvalInput {
        RoleEvalInput {
            markout: RoleMarkoutSummary {
                source_kind: MarkoutSourceKind::PublicProxy,
                n_samples: 200,
                n_blocks: 50,
                n_own_fills: 0,
                mean_bps: Some(1.0),
                mean_own_bps: None,
                lcb_bps: Some(0.5),
                cvar_05_bps: Some(-5.0),
            },
            weights_stale: false,
            has_active_lead: true,
            clock_alignment: ClockAlignment::Calibrated,
            pair_active: true,
            now_epoch_ms,
            now_mono_us,
        }
    }

    #[test]
    fn sensor_feed_permanently_pinned_and_hysteresis_with_veto() {
        let p_sensor = pk(SA_1, "SEN-QQQ");
        let p_trade = pk(SA_1, "TRD-QQQ");
        let cfg = EngineConfig::default(); // k_enter = 3, k_exit = 2, n_own_veto_min = 5, own_veto_bps = -3.0
        let mut alloc = RoleAllocator::new(vec![
            (p_sensor.clone(), Some("sensor".to_string()), true),
            (p_trade.clone(), Some("trader".to_string()), false),
        ]);

        // Capteur épinglé à vie même avec 10 évaluations parfaites
        for i in 0..10u64 {
            let st =
                alloc.evaluate_transition(&p_sensor, good_input(1000 + i, i * 1_000_000), &cfg);
            assert_eq!(st, PairRoleState::SensorOnly);
        }

        // Paire quotable : promotion après K_enter = 3 évaluations consécutives
        assert_eq!(
            alloc.evaluate_transition(&p_trade, good_input(1000, 1_000), &cfg),
            PairRoleState::SensorOnly
        );
        assert_eq!(
            alloc.evaluate_transition(&p_trade, good_input(2000, 2_000), &cfg),
            PairRoleState::SensorOnly
        );
        assert_eq!(
            alloc.evaluate_transition(&p_trade, good_input(3000, 3_000), &cfg),
            PairRoleState::Quoting
        );

        // Sortie par K_exit = 2
        let mut bad = good_input(4000, 4_000);
        bad.markout.lcb_bps = Some(-0.5);
        assert_eq!(
            alloc.evaluate_transition(&p_trade, bad, &cfg),
            PairRoleState::Quoting
        );
        assert_eq!(
            alloc.evaluate_transition(&p_trade, bad, &cfg),
            PairRoleState::Draining
        );

        // Draining -> SensorOnly uniquement quand 0 ouvert et plat/dust
        assert!(!alloc.complete_drain(&p_trade, 1, true, false).transitioned);
        let done = alloc.complete_drain(&p_trade, 0, true, true);
        assert!(done.transitioned);
        assert!(done.emit_residual_dust_event);
        assert_eq!(alloc.state(&p_trade), Some(PairRoleState::SensorOnly));

        // Re-promotion puis véto propre anticipé -> Draining immédiat + cooldown 3600 s
        for i in 0..3u64 {
            alloc.evaluate_transition(&p_trade, good_input(5_000 + i, 5_000 + i), &cfg);
        }
        assert_eq!(alloc.state(&p_trade), Some(PairRoleState::Quoting));
        let mut veto_in = good_input(10_000, 10_000);
        veto_in.markout.n_own_fills = 5;
        veto_in.markout.mean_own_bps = Some(-3.5);
        assert_eq!(
            alloc.evaluate_transition(&p_trade, veto_in, &cfg),
            PairRoleState::Draining
        );
        alloc.complete_drain(&p_trade, 0, true, false);
        // Cooldown actif : 3 évaluations saines ne promeuvent pas avant 3600 s
        for i in 0..4u64 {
            assert_eq!(
                alloc.evaluate_transition(&p_trade, good_input(20_000 + i, 20_000 + i), &cfg),
                PairRoleState::SensorOnly
            );
        }
    }

    #[test]
    fn seven_triggers_monotonic_sticky_latch_and_recovery() {
        let p1 = pk(SA_1, "AAA-QQQ");
        let p2 = pk(SA_1, "BBB-QQQ");
        let p3 = pk(SA_2, "CCC-QQQ");
        let cfg = EngineConfig::default();
        let mut alloc = RoleAllocator::new(vec![
            (p1.clone(), None, false),
            (p2.clone(), None, false),
            (p3.clone(), None, false),
        ]);

        // (1) slot quarantined -> Pair, non-sticky, OppositeSideOnly
        let a1 = alloc.escalate_quarantine(
            &p1,
            QuarantineReason::OrderSlotQuarantined {
                detail_code: "slot_timeout",
            },
            1_000_000,
        );
        assert_eq!(a1.trigger_id, 1);
        assert!(!a1.sticky);
        assert_eq!(a1.delete_policy, QuarantineDeletePolicy::OppositeSideOnly);
        assert_eq!(a1.affected_pairs, vec![p1.clone()]);

        // Récupération auto non-sticky (a)+(b)+(c)
        let cooldown_us = cfg.quarantine_cooldown_secs * 1_000_000;
        for _ in 0..4 {
            assert_eq!(
                alloc.try_auto_recover_quarantine(&p1, true, true, 1_000_000 + cooldown_us, &cfg),
                QuarantineRecoveryOutcome::PendingConditions
            );
        }
        assert_eq!(
            alloc.try_auto_recover_quarantine(&p1, true, true, 1_000_000 + cooldown_us, &cfg),
            QuarantineRecoveryOutcome::RecoveredToSensorOnly {
                reset_consecutive_rejects: true
            }
        );

        // (2) double-live -> FaultyVersionsAndOpposite, non-sticky
        let a2 = alloc.escalate_quarantine(&p1, QuarantineReason::DoubleLiveReplace, 2_000_000);
        assert_eq!(a2.trigger_id, 2);
        assert!(!a2.sticky);
        assert_eq!(
            a2.delete_policy,
            QuarantineDeletePolicy::FaultyVersionsAndOpposite
        );

        // (5) startup orphan -> sticky, ZERO DELETE
        let a5 = alloc.escalate_quarantine(&p1, QuarantineReason::StartupOrphan, 3_000_000);
        assert_eq!(a5.trigger_id, 5);
        assert!(a5.sticky);
        assert!(a5.newly_latched_sticky);
        assert_eq!(a5.delete_policy, QuarantineDeletePolicy::None);

        // Une seconde faute non-sticky (4) NE DOIT JAMAIS effacer operator_ack_required
        let a4 = alloc.escalate_quarantine(
            &p1,
            QuarantineReason::PrivateTradesAnomaly {
                detail_code: "dedup_saturated",
            },
            4_000_000,
        );
        assert_eq!(a4.trigger_id, 4);
        assert!(!a4.sticky);
        assert!(alloc.is_sticky_quarantined(&p1));

        // Sortie runtime auto STRICTEMENT bloquée même après cooldown + K_recover
        for _ in 0..10 {
            assert_eq!(
                alloc.try_auto_recover_quarantine(&p1, true, true, 9_999_000_000, &cfg),
                QuarantineRecoveryOutcome::BlockedStickyAckRequired
            );
        }

        // (3) erreur structurelle private_trades -> SubAccount sticky (touche p1 et p2, pas p3)
        // Élargissement Pair -> SubAccount : newly_latched_sticky MUST être true !
        let a3 = alloc.escalate_quarantine(
            &p1,
            QuarantineReason::PrivateTradesStructuralHttp,
            5_000_000,
        );
        assert_eq!(a3.trigger_id, 3);
        assert!(a3.sticky);
        assert!(a3.newly_latched_sticky);
        assert_eq!(a3.affected_pairs, vec![p1.clone(), p2.clone()]);
        assert_eq!(alloc.state(&p3), Some(PairRoleState::SensorOnly));

        // (6) FatalError pair / sub-account sticky
        let a6 = alloc.escalate_quarantine(
            &p3,
            QuarantineReason::FatalError {
                sub_account_wide: false,
            },
            6_000_000,
        );
        assert_eq!(a6.trigger_id, 6);
        assert!(a6.sticky);
        assert!(a6.newly_latched_sticky);

        // (7) KillSwitch -> GlobalKillSwitch sticky (élargissement -> newly_latched_sticky == true)
        let a7 = alloc.escalate_quarantine(&p1, QuarantineReason::KillSwitch, 7_000_000);
        assert_eq!(a7.trigger_id, 7);
        assert!(a7.sticky);
        assert!(a7.newly_latched_sticky);
        assert!(alloc.global_kill_switch_latched());
        assert_eq!(a7.latch_scope, LatchScope::GlobalKillSwitch);

        // Snapshot versionné monotone >= 1
        let snap1 = alloc.build_snapshot(RoleSnapshotSource::LiveUpdate, 100, 100, BTreeMap::new());
        let snap2 = alloc.build_snapshot(RoleSnapshotSource::LiveUpdate, 200, 200, BTreeMap::new());
        match (snap1, snap2) {
            (
                ExecutionRecord::RoleAssignmentSnapshot { version: v1, .. },
                ExecutionRecord::RoleAssignmentSnapshot { version: v2, .. },
            ) => {
                assert_eq!(v1, 1);
                assert_eq!(v2, 2);
            }
            _ => panic!("expected RoleAssignmentSnapshot"),
        }

        // Ack GlobalKillSwitch seul laisse intacts les latchs Pair/SubAccount non acquittés !
        let cleared_global = alloc.apply_startup_sticky_ack(&LatchScope::GlobalKillSwitch);
        assert!(cleared_global.is_empty());
        assert!(!alloc.global_kill_switch_latched());
        assert_eq!(alloc.state(&p1), Some(PairRoleState::Quarantined));
        assert!(alloc.is_sticky_quarantined(&p1));
        assert_eq!(alloc.state(&p2), Some(PairRoleState::Quarantined));
        assert!(alloc.is_sticky_quarantined(&p2));
        assert_eq!(alloc.state(&p3), Some(PairRoleState::Quarantined));
        assert!(alloc.is_sticky_quarantined(&p3));

        // Ack Pair(p1) ne lève PAS SubAccount(SA_1)
        let cleared_p1 = alloc.apply_startup_sticky_ack(&LatchScope::Pair {
            sub_account_id: SA_1.to_string(),
            symbol: p1.symbol.clone(),
        });
        assert!(cleared_p1.is_empty());
        assert!(alloc.is_sticky_quarantined(&p1));

        // Ack SubAccount(SA_1) lève p1 et p2 vers SensorOnly (jamais Quoting), laisse p3 intact
        let cleared_sa1 = alloc.apply_startup_sticky_ack(&LatchScope::SubAccount {
            sub_account_id: SA_1.to_string(),
        });
        assert_eq!(cleared_sa1, vec![p1.clone(), p2.clone()]);
        assert_eq!(alloc.state(&p1), Some(PairRoleState::SensorOnly));
        assert!(!alloc.is_sticky_quarantined(&p1));
        assert_eq!(alloc.state(&p2), Some(PairRoleState::SensorOnly));
        assert!(!alloc.is_sticky_quarantined(&p2));
        assert!(alloc.is_sticky_quarantined(&p3));

        // Ack Pair(p3) lève enfin p3 vers SensorOnly
        let cleared_p3 = alloc.apply_startup_sticky_ack(&LatchScope::Pair {
            sub_account_id: SA_2.to_string(),
            symbol: p3.symbol.clone(),
        });
        assert_eq!(cleared_p3, vec![p3.clone()]);
        assert_eq!(alloc.state(&p3), Some(PairRoleState::SensorOnly));
        assert!(!alloc.is_sticky_quarantined(&p3));
        assert!(alloc.active_sticky_latches().is_empty());
    }

    #[test]
    fn sticky_latch_exact_scope_independence_and_widening() {
        let p1 = pk(SA_1, "AAA-QQQ");
        let p2 = pk(SA_1, "BBB-QQQ");
        let p3 = pk(SA_2, "CCC-QQQ");
        let p_sensor = pk(SA_1, "SEN-QQQ");
        let mut alloc = RoleAllocator::new(vec![
            (p1.clone(), None, false),
            (p2.clone(), None, false),
            (p3.clone(), None, false),
            (p_sensor.clone(), None, true),
        ]);

        // (a) GlobalKillSwitch acquitté laisse intacts Pair(p1) et SubAccount(SA_2) (aligné Nit 4),
        // tout en libérant p2 qui n'avait que GlobalKillSwitch.
        assert!(alloc.apply_persisted_latch(&LatchScope::GlobalKillSwitch, "ks", 100));
        assert!(!alloc.apply_persisted_latch(&LatchScope::GlobalKillSwitch, "ks_dup", 200));
        assert!(alloc.apply_persisted_latch(
            &LatchScope::Pair {
                sub_account_id: SA_1.to_string(),
                symbol: p1.symbol.clone(),
            },
            "startup_orphan",
            300,
        ));
        assert!(alloc.apply_persisted_latch(
            &LatchScope::SubAccount {
                sub_account_id: SA_2.to_string(),
            },
            "schema_err",
            400,
        ));

        let cleared = alloc.apply_startup_sticky_ack(&LatchScope::GlobalKillSwitch);
        assert_eq!(cleared, vec![p2.clone()]);
        assert!(!alloc.global_kill_switch_latched());
        assert_eq!(alloc.state(&p2), Some(PairRoleState::SensorOnly));
        assert!(!alloc.is_sticky_quarantined(&p2));
        assert_eq!(alloc.state(&p1), Some(PairRoleState::Quarantined));
        assert!(alloc.is_sticky_quarantined(&p1));
        assert_eq!(alloc.state(&p3), Some(PairRoleState::Quarantined));
        assert!(alloc.is_sticky_quarantined(&p3));
        // Le flux sensor_only reste épinglé en SensorOnly
        assert_eq!(alloc.state(&p_sensor), Some(PairRoleState::SensorOnly));
        assert!(!alloc.is_sticky_quarantined(&p_sensor));

        // (b) Acquitter Pair(p3) ne lève PAS SubAccount(SA_2)
        let c_pair = alloc.apply_startup_sticky_ack(&LatchScope::Pair {
            sub_account_id: SA_2.to_string(),
            symbol: p3.symbol.clone(),
        });
        assert!(c_pair.is_empty());
        assert!(alloc.is_sticky_quarantined(&p3));

        // (c) Élargissement Pair(p1) -> SubAccount(SA_1) retourne newly_latched_sticky == true
        let dup_pair = alloc.escalate_quarantine(&p1, QuarantineReason::StartupOrphan, 500);
        assert!(!dup_pair.newly_latched_sticky);
        let widen = alloc.escalate_quarantine(&p1, QuarantineReason::InventoryDriftQuote, 600);
        assert!(widen.sticky);
        assert!(widen.newly_latched_sticky);
        assert_eq!(
            widen.latch_scope,
            LatchScope::SubAccount {
                sub_account_id: SA_1.to_string()
            }
        );
        // Doublon SubAccount(SA_1) -> newly_latched_sticky == false
        let dup_sa =
            alloc.escalate_quarantine(&p1, QuarantineReason::PrivateTradesSchemaError, 700);
        assert!(!dup_sa.newly_latched_sticky);
    }

    #[test]
    fn drain_timeout_all_trigger_variants_recover_streak_reset_and_non_finite_exit() {
        let p1 = pk(SA_1, "AAA-QQQ");
        let p2 = pk(SA_1, "BBB-QQQ");
        let p3 = pk(SA_2, "CCC-QQQ");
        let cfg = EngineConfig::default();
        let mut alloc = RoleAllocator::new(vec![
            (p1.clone(), None, false),
            (p2.clone(), None, false),
            (p3.clone(), None, false),
        ]);

        // Promotion p1 -> Quoting puis non-finite lcb_bps / cvar_05_bps -> Draining (Nit 7b fail-closed)
        for i in 0..cfg.k_enter as u64 {
            alloc.evaluate_transition(&p1, good_input(1_000 + i, 1_000 + i), &cfg);
        }
        assert_eq!(alloc.state(&p1), Some(PairRoleState::Quoting));
        let mut nan_lcb = good_input(2_000, 2_000);
        nan_lcb.markout.lcb_bps = Some(f64::NAN);
        assert_eq!(
            alloc.evaluate_transition(&p1, nan_lcb, &cfg),
            PairRoleState::Quoting
        );
        let mut inf_cvar = good_input(3_000, 3_000);
        inf_cvar.markout.cvar_05_bps = Some(f64::NEG_INFINITY);
        assert_eq!(
            alloc.evaluate_transition(&p1, inf_cvar, &cfg),
            PairRoleState::Draining
        );

        // check_drain_timeout avant échéance -> None, à échéance -> DrainTimeout non-sticky
        let max_drain_us = cfg.max_drain_duration_secs * 1_000_000;
        assert!(
            alloc
                .check_drain_timeout(&p1, 3_000 + max_drain_us - 1, &cfg)
                .is_none()
        );
        let dt = alloc
            .check_drain_timeout(&p1, 3_000 + max_drain_us, &cfg)
            .unwrap();
        assert_eq!(dt.trigger_id, 6);
        assert!(!dt.sticky);
        assert_eq!(dt.reason_code, "drain_timeout");
        assert_eq!(alloc.state(&p1), Some(PairRoleState::Quarantined));

        // Reset recover_streak si une sonde échoue ou si l'exchange n'est pas réconcilié
        let cooldown_us = cfg.quarantine_cooldown_secs * 1_000_000;
        let t_ok = 3_000 + max_drain_us + cooldown_us;
        for _ in 0..4 {
            assert_eq!(
                alloc.try_auto_recover_quarantine(&p1, true, true, t_ok, &cfg),
                QuarantineRecoveryOutcome::PendingConditions
            );
        }
        assert_eq!(
            alloc.try_auto_recover_quarantine(&p1, true, false, t_ok, &cfg),
            QuarantineRecoveryOutcome::PendingConditions
        );
        assert_eq!(alloc.entry(&p1).unwrap().recover_streak, 0);
        for _ in 0..4 {
            assert_eq!(
                alloc.try_auto_recover_quarantine(&p1, true, true, t_ok, &cfg),
                QuarantineRecoveryOutcome::PendingConditions
            );
        }
        assert_eq!(
            alloc.try_auto_recover_quarantine(&p1, false, true, t_ok, &cfg),
            QuarantineRecoveryOutcome::PendingConditions
        );
        assert_eq!(alloc.entry(&p1).unwrap().recover_streak, 0);

        // Variantes restantes des déclencheurs (3)/(7)
        let drift_base = alloc.escalate_quarantine(&p1, QuarantineReason::InventoryDriftBase, 100);
        assert!(drift_base.sticky);
        assert_eq!(drift_base.trigger_id, 7);
        assert_eq!(drift_base.affected_pairs, vec![p1.clone()]);

        let drift_quote =
            alloc.escalate_quarantine(&p1, QuarantineReason::InventoryDriftQuote, 200);
        assert!(drift_quote.sticky);
        assert_eq!(drift_quote.trigger_id, 7);
        assert_eq!(drift_quote.affected_pairs, vec![p1.clone(), p2.clone()]);

        let ntp = alloc.escalate_quarantine(&p3, QuarantineReason::NtpJump, 300);
        assert!(ntp.sticky);
        assert_eq!(ntp.trigger_id, 7);
        assert_eq!(ntp.affected_pairs, vec![p3.clone()]);

        let rej = alloc.escalate_quarantine(&p2, QuarantineReason::ConsecutiveRejects, 400);
        assert!(!rej.sticky);
        assert_eq!(rej.trigger_id, 7);

        let pt_404 = alloc.escalate_quarantine(&p2, QuarantineReason::PrivateTradesNotFound, 500);
        assert!(pt_404.sticky);
        assert_eq!(pt_404.trigger_id, 3);
        assert_eq!(pt_404.affected_pairs, vec![p2.clone()]);

        let pt_schema =
            alloc.escalate_quarantine(&p3, QuarantineReason::PrivateTradesSchemaError, 600);
        assert!(pt_schema.sticky);
        assert_eq!(pt_schema.trigger_id, 3);
        assert_eq!(pt_schema.affected_pairs, vec![p3.clone()]);

        let tmo_pair = alloc.escalate_quarantine(
            &p1,
            QuarantineReason::PersistentTransportTimeout {
                sub_account_wide: false,
            },
            700,
        );
        assert!(!tmo_pair.sticky);
        assert_eq!(tmo_pair.trigger_id, 3);
        assert_eq!(tmo_pair.affected_pairs, vec![p1.clone()]);

        let tmo_sa = alloc.escalate_quarantine(
            &p1,
            QuarantineReason::PersistentTransportTimeout {
                sub_account_wide: true,
            },
            800,
        );
        assert!(!tmo_sa.sticky);
        assert_eq!(tmo_sa.trigger_id, 3);
        assert_eq!(tmo_sa.affected_pairs, vec![p1, p2]);
    }

    #[test]
    fn veto_fail_closed_for_none_nan_and_neg_inf_between_veto_min_and_own_min() {
        let cfg = EngineConfig::default();
        assert!(cfg.n_own_veto_min < cfg.n_own_min);
        let n_mid = cfg.n_own_veto_min;
        let cooldown_ms = cfg.post_veto_cooldown_secs * 1_000;

        for (idx, bad_mean) in [None, Some(f64::NAN), Some(f64::NEG_INFINITY)]
            .into_iter()
            .enumerate()
        {
            let p_block = pk(SA_1, "AAA-QQQ");
            let p_quote = pk(SA_1, "BBB-QQQ");
            let mut alloc = RoleAllocator::new(vec![
                (p_block.clone(), None, false),
                (p_quote.clone(), None, false),
            ]);

            let mut veto_in = good_input(10_000 + (idx as u64), 10_000 + (idx as u64));
            veto_in.markout.source_kind = MarkoutSourceKind::PublicProxy;
            veto_in.markout.n_own_fills = n_mid;
            veto_in.markout.mean_own_bps = bad_mean;

            // SensorOnly -> promotion bloquée même après K_enter évaluations + cooldown véto posé
            for step in 0..cfg.k_enter as u64 {
                let mut step_in = veto_in;
                step_in.now_epoch_ms += step * 1_000;
                step_in.now_mono_us += step * 1_000_000;
                assert_eq!(
                    alloc.evaluate_transition(&p_block, step_in, &cfg),
                    PairRoleState::SensorOnly
                );
            }
            let expected_block_cd =
                veto_in.now_epoch_ms + ((cfg.k_enter as u64 - 1) * 1_000) + cooldown_ms;
            assert_eq!(
                alloc.entry(&p_block).unwrap().veto_cooldown_until_ms,
                Some(expected_block_cd)
            );
            assert_eq!(alloc.entry(&p_block).unwrap().enter_streak, 0);

            // Quoting -> Draining immédiat + cooldown véto
            for step in 0..cfg.k_enter as u64 {
                assert_eq!(
                    alloc.evaluate_transition(
                        &p_quote,
                        good_input(1_000 + step, 1_000 + step),
                        &cfg
                    ),
                    if step + 1 == cfg.k_enter as u64 {
                        PairRoleState::Quoting
                    } else {
                        PairRoleState::SensorOnly
                    }
                );
            }
            assert_eq!(
                alloc.evaluate_transition(&p_quote, veto_in, &cfg),
                PairRoleState::Draining
            );
            assert_eq!(
                alloc.entry(&p_quote).unwrap().veto_cooldown_until_ms,
                Some(veto_in.now_epoch_ms + cooldown_ms)
            );
            assert!(alloc.complete_drain(&p_quote, 0, true, false).transitioned);
            for step in 0..cfg.k_enter as u64 {
                assert_eq!(
                    alloc.evaluate_transition(
                        &p_quote,
                        good_input(veto_in.now_epoch_ms + 1_000 + step, 50_000 + step),
                        &cfg
                    ),
                    PairRoleState::SensorOnly
                );
            }
        }
    }

    #[test]
    fn sensor_only_pair_does_not_insert_pair_sticky_latch() {
        let p_sensor = pk(SA_1, "SEN-QQQ");
        let p_trade = pk(SA_1, "TRD-QQQ");
        let mut alloc = RoleAllocator::new(vec![
            (p_sensor.clone(), Some("sensor".to_string()), true),
            (p_trade.clone(), Some("trader".to_string()), false),
        ]);

        // LatchScope::Pair sticky sur un flux épinglé sensor_only -> non inséré dans active_sticky_latches
        let pair_action =
            alloc.escalate_quarantine(&p_sensor, QuarantineReason::StartupOrphan, 100);
        assert!(pair_action.sticky);
        assert!(!pair_action.newly_latched_sticky);
        assert!(pair_action.affected_pairs.is_empty());
        assert!(alloc.active_sticky_latches().is_empty());
        assert_eq!(alloc.state(&p_sensor), Some(PairRoleState::SensorOnly));

        // Un latch SubAccount déclenché depuis le même flux couvre la paire quotable et reste inséré
        let sa_action = alloc.escalate_quarantine(
            &p_sensor,
            QuarantineReason::PrivateTradesStructuralHttp,
            200,
        );
        assert!(sa_action.sticky);
        assert!(sa_action.newly_latched_sticky);
        assert_eq!(sa_action.affected_pairs, vec![p_trade.clone()]);
        assert!(
            alloc
                .active_sticky_latches()
                .contains(&LatchScope::SubAccount {
                    sub_account_id: SA_1.to_string(),
                })
        );
        assert_eq!(alloc.state(&p_trade), Some(PairRoleState::Quarantined));
        assert_eq!(alloc.state(&p_sensor), Some(PairRoleState::SensorOnly));
    }
}
