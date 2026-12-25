//! Configuration typée de la Phase 2 (`SPEC_PHASE2.md` §8.1, §8.3 ; `ARCHITECTURE_PHASE2.md` §6.2).
//!
//! Désérialisation stricte `#[serde(deny_unknown_fields, default)]`, validation complète des bornes
//! individuelles (§8.1) et des 30 invariants croisés (§8.3 `(1)..(30)`) avant toute I/O réseau.
//! Zéro symbole de trading, devise ou chemin hardcodé ; zéro `HashMap` pour le déterminisme JSON.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use domain::{FixedDecimal, TradingPair};

use crate::exec_record::is_valid_sub_account_id;

/// Plafond strict du budget mémoire préalloué (rings + tables dédup) : `320 MiB` (`§8.3 (28)`).
pub const MAX_RAM_BUDGET_BYTES: u128 = 335_544_320;
/// Empreinte mémoire budgétée par échantillon `LeadSample` (`REQ-OPS2-001`).
pub const LEAD_SAMPLE_BUDGET_BYTES: u128 = 24;
/// Empreinte mémoire budgétée par échantillon `MarkoutSample` (`REQ-OPS2-001`).
pub const MARKOUT_SAMPLE_BUDGET_BYTES: u128 = 24;
/// Empreinte mémoire budgétée par entrée de table dédup privée ou publique (`REQ-OPS2-001`).
pub const DEDUP_ENTRY_BUDGET_BYTES: u128 = 128;

/// Mode d'exécution mutuellement exclusif du moteur (`§8.2`).
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum EngineMode {
    Replay,
    DryRun,
    LiveMicro,
}

/// Politique lorsque `!has_active_lead` (`W_i == 0`, `REQ-ROL-003`).
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum ZeroWeightsPolicy {
    Pause,
    AllowNoLead,
}

/// Normalisation du signal composite `s_j(t)` (`REQ-STR-002`).
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum SignalMode {
    DirectBps,
    VolScaledZScore,
}

/// Action défensive lorsque `sum(w_stale) >= leader_stale_weight_cap` (`REQ-STR-001`).
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum StaleLeaderAction {
    Widen,
    CancelBoth,
    Pause,
}

/// Mode de synchronisation disque du WAL NDJSON (`§8.1`, `REQ-OPS2-002`).
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum WalSyncMode {
    Flush,
    PeriodicFsync,
    SyncEveryIntent,
}

/// Mode de modification d'ordre actif (`§8.1`, `REQ-EXE-004`).
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum RequoteMode {
    CancelThenPlace,
    Replace,
}

/// Politique appliquée aux ordres orphelins découverts au démarrage (`§8.1`, `REQ-EXE-007`).
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum StartupOrphanPolicy {
    Quarantine,
    Cancel,
}

/// Descripteur minimal d'un flux quotable `--feed` utilisé pour vérifier `max_pairs` et `(29)/(30)`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QuotingFeedDescriptor {
    pub sub_account_id: String,
    pub symbol: TradingPair,
}

/// Erreur de validation de configuration ou d'invariant croisé `§8.3`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfigError {
    /// Valeur hors bornes individuelles `§8.1`, non finie ou malformée.
    OutOfBounds { field: &'static str, detail: String },
    /// Violation d'un invariant croisé `§8.3` identifié par son numéro exact `1..=30`.
    InvariantViolation { id: u8, detail: String },
    /// Dépassement arithmétique (`u128` ou `U256`) lors de la validation (repli fail-closed).
    Overflow,
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::OutOfBounds { field, detail } => {
                write!(f, "config field '{field}' out of bounds: {detail}")
            }
            Self::InvariantViolation { id, detail } => {
                write!(f, "config invariant ({id}) violated: {detail}")
            }
            Self::Overflow => f.write_str("arithmetic overflow while validating config"),
        }
    }
}

impl std::error::Error for ConfigError {}

/// Construit un `FixedDecimal` littéral positif/nul sans `.unwrap()` ni `.expect()`.
#[inline]
fn fixed_const(mantissa: u128, scale: u8) -> FixedDecimal {
    FixedDecimal::from_parts(mantissa, scale).unwrap_or(FixedDecimal::ZERO)
}

/// Paramètres complets calibrables de la Phase 2 (`SPEC_PHASE2.md` §8.1).
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct EngineConfig {
    // --- Polling & fenêtres dédup ---
    pub book_interval_ms: u64,
    pub trades_interval_ms: u64,
    pub private_trades_interval_ms: u64,
    pub private_trades_overlap_ms: u64,
    pub dedup_overlap_ms: u64,
    pub max_private_trade_pages: u32,
    pub private_trades_dedup_max_entries: usize,
    pub public_trades_dedup_max_entries: usize,
    pub post_terminal_grace_ms: u64,

    // --- RoleAllocator & lead-lag ---
    pub w_lead_secs: u64,
    pub w_markout_secs: u64,
    pub role_eval_interval_secs: u64,
    pub lead_grid_ms: u64,
    pub lead_trigger_bps: f64,
    pub min_lead_triggers: usize,
    pub min_lead_obs: usize,
    pub theta_lead_min: f64,
    pub lambda_lead: f64,
    pub w_zero_eps: f64,
    pub zero_weights_policy: ZeroWeightsPolicy,

    // --- Score de markout & hystérésis des rôles ---
    pub tau_role_s: u64,
    pub z_tail: f64,
    pub theta_enter_bps: f64,
    pub theta_exit_bps: f64,
    pub cvar_floor_bps: f64,
    pub cvar_exit_floor_bps: f64,
    pub min_markout_samples: usize,
    pub min_markout_blocks: usize,
    pub min_own_markout_samples: usize,
    pub min_own_markout_blocks: usize,
    pub min_cvar_samples: usize,
    pub k_enter: u32,
    pub k_exit: u32,
    pub k_recover: u32,
    pub k_drift: u32,
    pub n_own_min: usize,
    pub n_own_veto_min: usize,
    pub own_veto_bps: f64,
    pub post_veto_cooldown_secs: u64,
    pub quarantine_cooldown_secs: u64,
    pub max_drain_duration_secs: u64,
    pub max_bootstrap_age_secs: u64,

    // --- Signal cross-asset & mode dégradé ---
    pub signal_mode: SignalMode,
    pub h_sig_ms: u64,
    pub s_max_bps: f64,
    pub max_alpha_shift_bps: f64,
    pub k_alpha: f64,
    pub leader_stale_weight_cap: f64,
    pub stale_leader_widen_bps: f64,
    pub stale_leader_action: StaleLeaderAction,

    // --- Cotation AS/VR, spreads & volatilité ---
    pub min_spread_ticks: u64,
    pub spread_floor_bps: f64,
    pub half_spread_min_bps: f64,
    pub half_spread_base_bps: f64,
    pub half_spread_max_bps: f64,
    pub hs_vol_k: f64,
    pub tau_ref_s: u64,
    pub gamma_inv: f64,
    pub max_inv_skew_bps: f64,
    pub sigma_ewma_halflife_s: u64,
    pub min_sigma_obs: usize,
    pub sigma_floor_bps: f64,
    pub sigma_max_bps: f64,
    pub t_inv_base_s: u64,
    pub t_inv_soft_s: u64,
    pub tau_eff_max_s: u64,
    pub vr_factor_max: f64,
    pub min_vr_obs: usize,

    // --- Bouclier asymétrique, anti-churn & post-fill ---
    pub alpha_release_bps: f64,
    pub alpha_widen_bps: f64,
    pub alpha_cancel_bps: f64,
    pub shield_widen_base_bps: f64,
    pub shield_widen_slope: f64,
    pub max_shield_widen_bps: f64,
    pub shield_cooldown_ms: u64,
    pub min_requote_delta_ticks: u64,
    pub min_order_lifetime_ms: u64,
    pub min_requote_interval_ms: u64,
    pub adverse_fill_bps: f64,
    pub local_jump_bps: f64,
    pub post_fill_cooldown_ms: u64,
    pub post_fill_widen_bps: f64,

    // --- Plafonds risque monétaires exacts (`FixedDecimal`) ---
    pub max_order_notional_quote: FixedDecimal,
    pub max_abs_inventory_quote: FixedDecimal,
    pub max_gross_exposure_quote: FixedDecimal,
    pub max_daily_loss_quote: FixedDecimal,
    pub q_soft_limit_ratio: FixedDecimal,
    pub q_flat_epsilon: FixedDecimal,

    // --- Coupe-circuits RTT, carnet, horloge, 429 & rejets ---
    pub rtt_recover_ms: u64,
    pub rtt_window_p95_ms: u64,
    pub rtt_spike_ms: u64,
    pub rtt_window_samples: usize,
    pub rtt_recover_ok_count: u32,
    pub max_book_age_ms: u64,
    pub k_book_ok: u32,
    pub ntp_jump_ms: u64,
    pub max_429_per_window: u32,
    pub rate_limit_window_secs: u64,
    pub max_consecutive_rejects: u32,

    // --- Réconciliation, drift & timeouts transport ---
    pub reconcile_interval_secs: u64,
    pub reconcile_timeout_ms: u64,
    pub reconcile_margin_ms: u64,
    pub max_reconcile_pages: u32,
    pub drift_grace_ms: u64,
    pub max_drift_blind_secs: u64,
    pub inv_drift_tolerance_quote: FixedDecimal,
    pub inv_drift_tolerance_base: FixedDecimal,
    pub shutdown_cancel_timeout_secs: u64,
    pub client_connect_timeout_ms: u64,
    pub client_request_timeout_ms: u64,

    // --- WAL, budget RAM, exécution & garde disque ---
    pub wal_sync_mode: WalSyncMode,
    pub wal_sync_interval_ms: u64,
    pub max_lead_samples_per_pair: usize,
    pub max_markout_samples_per_pair: usize,
    pub max_pairs: usize,
    pub post_only_instruction: Option<String>,
    pub price_step_overrides: BTreeMap<TradingPair, FixedDecimal>,
    pub requote_mode: RequoteMode,
    pub startup_orphan_policy: StartupOrphanPolicy,
    pub max_disk_bytes: u64,
    pub min_free_mib: u64,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            book_interval_ms: 200,
            trades_interval_ms: 1_000,
            private_trades_interval_ms: 1_000,
            private_trades_overlap_ms: 5_000,
            dedup_overlap_ms: 60_000,
            max_private_trade_pages: 10,
            private_trades_dedup_max_entries: 50_000,
            public_trades_dedup_max_entries: 50_000,
            post_terminal_grace_ms: 5_000,

            w_lead_secs: 21_600,
            w_markout_secs: 14_400,
            role_eval_interval_secs: 300,
            lead_grid_ms: 200,
            lead_trigger_bps: 5.0,
            min_lead_triggers: 50,
            min_lead_obs: 10_000,
            theta_lead_min: 0.02,
            lambda_lead: 0.25,
            w_zero_eps: 0.01,
            zero_weights_policy: ZeroWeightsPolicy::Pause,

            tau_role_s: 5,
            z_tail: 1.645,
            theta_enter_bps: 0.10,
            theta_exit_bps: -0.25,
            cvar_floor_bps: -15.0,
            cvar_exit_floor_bps: -25.0,
            min_markout_samples: 100,
            min_markout_blocks: 30,
            min_own_markout_samples: 20,
            min_own_markout_blocks: 10,
            min_cvar_samples: 40,
            k_enter: 3,
            k_exit: 2,
            k_recover: 5,
            k_drift: 3,
            n_own_min: 20,
            n_own_veto_min: 5,
            own_veto_bps: -3.0,
            post_veto_cooldown_secs: 3_600,
            quarantine_cooldown_secs: 300,
            max_drain_duration_secs: 1_800,
            max_bootstrap_age_secs: 43_200,

            signal_mode: SignalMode::DirectBps,
            h_sig_ms: 1_000,
            s_max_bps: 25.0,
            max_alpha_shift_bps: 1.5,
            k_alpha: 0.35,
            leader_stale_weight_cap: 0.50,
            stale_leader_widen_bps: 2.0,
            stale_leader_action: StaleLeaderAction::Widen,

            min_spread_ticks: 1,
            spread_floor_bps: 2.0,
            half_spread_min_bps: 2.0,
            half_spread_base_bps: 2.0,
            half_spread_max_bps: 25.0,
            hs_vol_k: 0.50,
            tau_ref_s: 10,
            gamma_inv: 0.05,
            max_inv_skew_bps: 15.0,
            sigma_ewma_halflife_s: 60,
            min_sigma_obs: 30,
            sigma_floor_bps: 0.25,
            sigma_max_bps: 50.0,
            t_inv_base_s: 10,
            t_inv_soft_s: 60,
            tau_eff_max_s: 120,
            vr_factor_max: 4.0,
            min_vr_obs: 300,

            alpha_release_bps: 1.0,
            alpha_widen_bps: 2.0,
            alpha_cancel_bps: 5.0,
            shield_widen_base_bps: 1.5,
            shield_widen_slope: 1.0,
            max_shield_widen_bps: 15.0,
            shield_cooldown_ms: 1_500,
            min_requote_delta_ticks: 2,
            min_order_lifetime_ms: 1_500,
            min_requote_interval_ms: 200,
            adverse_fill_bps: 2.0,
            local_jump_bps: 4.0,
            post_fill_cooldown_ms: 3_000,
            post_fill_widen_bps: 1.5,

            max_order_notional_quote: fixed_const(1, 0),
            max_abs_inventory_quote: fixed_const(5, 0),
            max_gross_exposure_quote: fixed_const(10, 0),
            max_daily_loss_quote: fixed_const(5, 1),
            q_soft_limit_ratio: fixed_const(7, 1),
            q_flat_epsilon: fixed_const(1, 1),

            rtt_recover_ms: 150,
            rtt_window_p95_ms: 250,
            rtt_spike_ms: 500,
            rtt_window_samples: 20,
            rtt_recover_ok_count: 5,
            max_book_age_ms: 1_500,
            k_book_ok: 3,
            ntp_jump_ms: 50,
            max_429_per_window: 5,
            rate_limit_window_secs: 30,
            max_consecutive_rejects: 3,

            reconcile_interval_secs: 30,
            reconcile_timeout_ms: 15_000,
            reconcile_margin_ms: 60_000,
            max_reconcile_pages: 20,
            drift_grace_ms: 5_000,
            max_drift_blind_secs: 300,
            inv_drift_tolerance_quote: fixed_const(5, 2),
            inv_drift_tolerance_base: FixedDecimal::ZERO,
            shutdown_cancel_timeout_secs: 10,
            client_connect_timeout_ms: 2_000,
            client_request_timeout_ms: 4_000,

            wal_sync_mode: WalSyncMode::PeriodicFsync,
            wal_sync_interval_ms: 250,
            max_lead_samples_per_pair: 108_001,
            max_markout_samples_per_pair: 200_000,
            max_pairs: 16,
            post_only_instruction: None,
            price_step_overrides: BTreeMap::new(),
            requote_mode: RequoteMode::CancelThenPlace,
            startup_orphan_policy: StartupOrphanPolicy::Quarantine,
            max_disk_bytes: 12_884_901_888,
            min_free_mib: 2_048,
        }
    }
}

fn check_ord<T: PartialOrd + fmt::Display>(
    field: &'static str,
    val: T,
    min: T,
    max: T,
) -> Result<(), ConfigError> {
    if val < min || val > max {
        return Err(ConfigError::OutOfBounds {
            field,
            detail: format!("{val} not in [{min}, {max}]"),
        });
    }
    Ok(())
}

fn check_f64_closed(field: &'static str, val: f64, min: f64, max: f64) -> Result<(), ConfigError> {
    if !val.is_finite() || val < min || val > max {
        return Err(ConfigError::OutOfBounds {
            field,
            detail: format!("{val} must be finite in [{min}, {max}]"),
        });
    }
    Ok(())
}

fn check_f64_open_low(
    field: &'static str,
    val: f64,
    min_excl: f64,
    max: f64,
) -> Result<(), ConfigError> {
    if !val.is_finite() || val <= min_excl || val > max {
        return Err(ConfigError::OutOfBounds {
            field,
            detail: format!("{val} must be finite in ({min_excl}, {max}]"),
        });
    }
    Ok(())
}

fn check_dec_bound(
    field: &'static str,
    val: FixedDecimal,
    min: (u128, u8),
    max: (u128, u8),
    min_inclusive: bool,
) -> Result<(), ConfigError> {
    let min_d = FixedDecimal::from_parts(min.0, min.1).map_err(|_| ConfigError::Overflow)?;
    let max_d = FixedDecimal::from_parts(max.0, max.1).map_err(|_| ConfigError::Overflow)?;
    let low_ok = if min_inclusive {
        val >= min_d
    } else {
        val > min_d
    };
    if !low_ok || val > max_d {
        let bracket = if min_inclusive { "[" } else { "(" };
        return Err(ConfigError::OutOfBounds {
            field,
            detail: format!("{val} not in {bracket}{min_d}, {max_d}]"),
        });
    }
    Ok(())
}

fn inv_err(id: u8, detail: impl Into<String>) -> ConfigError {
    ConfigError::InvariantViolation {
        id,
        detail: detail.into(),
    }
}

impl EngineConfig {
    /// Délai maximal `Terminal -> OrderState::Quarantined` (`REQ-EXE-001`, `REQ-EXE-006`).
    ///
    /// `max(post_terminal_grace_ms + 2 * private_trades_interval_ms + 2 * client_request_timeout_ms, reconcile_timeout_ms)`
    /// (`15_000 ms` aux valeurs par défaut).
    pub fn terminal_deadline_ms(&self) -> u64 {
        let base = self
            .post_terminal_grace_ms
            .saturating_add(self.private_trades_interval_ms.saturating_mul(2))
            .saturating_add(self.client_request_timeout_ms.saturating_mul(2));
        base.max(self.reconcile_timeout_ms)
    }

    /// Budget RAM global préalloué (rings `W_lead` + `W_markout` + dédup privée/publique, `§8.3 (28)`).
    ///
    /// `323_072_384 B` (`308,11 MiB`) aux valeurs par défaut.
    pub fn ram_budget_bytes(&self) -> Result<u128, ConfigError> {
        let max_pairs = u128::try_from(self.max_pairs).map_err(|_| ConfigError::Overflow)?;
        let lead =
            u128::try_from(self.max_lead_samples_per_pair).map_err(|_| ConfigError::Overflow)?;
        let markout =
            u128::try_from(self.max_markout_samples_per_pair).map_err(|_| ConfigError::Overflow)?;
        let priv_dedup = u128::try_from(self.private_trades_dedup_max_entries)
            .map_err(|_| ConfigError::Overflow)?;
        let pub_dedup = u128::try_from(self.public_trades_dedup_max_entries)
            .map_err(|_| ConfigError::Overflow)?;

        const _: () = assert!(LEAD_SAMPLE_BUDGET_BYTES == MARKOUT_SAMPLE_BUDGET_BYTES);

        let rings_bytes = lead
            .checked_add(markout)
            .and_then(|n| n.checked_mul(LEAD_SAMPLE_BUDGET_BYTES))
            .ok_or(ConfigError::Overflow)?;
        let dedup_bytes = priv_dedup
            .checked_add(pub_dedup)
            .and_then(|n| n.checked_mul(DEDUP_ENTRY_BUDGET_BYTES))
            .ok_or(ConfigError::Overflow)?;
        let per_pair = rings_bytes
            .checked_add(dedup_bytes)
            .ok_or(ConfigError::Overflow)?;
        max_pairs.checked_mul(per_pair).ok_or(ConfigError::Overflow)
    }

    /// Retourne le nom du premier champ `f64` non fini (`NaN` / `±Inf`), s'il en existe un.
    pub(crate) fn first_non_finite_float(&self) -> Option<&'static str> {
        let fields: [(&'static str, f64); 27] = [
            ("lead_trigger_bps", self.lead_trigger_bps),
            ("theta_lead_min", self.theta_lead_min),
            ("lambda_lead", self.lambda_lead),
            ("w_zero_eps", self.w_zero_eps),
            ("z_tail", self.z_tail),
            ("theta_enter_bps", self.theta_enter_bps),
            ("theta_exit_bps", self.theta_exit_bps),
            ("cvar_floor_bps", self.cvar_floor_bps),
            ("cvar_exit_floor_bps", self.cvar_exit_floor_bps),
            ("own_veto_bps", self.own_veto_bps),
            ("s_max_bps", self.s_max_bps),
            ("max_alpha_shift_bps", self.max_alpha_shift_bps),
            ("k_alpha", self.k_alpha),
            ("leader_stale_weight_cap", self.leader_stale_weight_cap),
            ("stale_leader_widen_bps", self.stale_leader_widen_bps),
            ("spread_floor_bps", self.spread_floor_bps),
            ("half_spread_min_bps", self.half_spread_min_bps),
            ("half_spread_base_bps", self.half_spread_base_bps),
            ("half_spread_max_bps", self.half_spread_max_bps),
            ("hs_vol_k", self.hs_vol_k),
            ("gamma_inv", self.gamma_inv),
            ("max_inv_skew_bps", self.max_inv_skew_bps),
            ("sigma_floor_bps", self.sigma_floor_bps),
            ("sigma_max_bps", self.sigma_max_bps),
            ("vr_factor_max", self.vr_factor_max),
            ("alpha_release_bps", self.alpha_release_bps),
            ("alpha_widen_bps", self.alpha_widen_bps),
        ];
        for (name, val) in fields {
            if !val.is_finite() {
                return Some(name);
            }
        }
        let extra: [(&'static str, f64); 7] = [
            ("alpha_cancel_bps", self.alpha_cancel_bps),
            ("shield_widen_base_bps", self.shield_widen_base_bps),
            ("shield_widen_slope", self.shield_widen_slope),
            ("max_shield_widen_bps", self.max_shield_widen_bps),
            ("adverse_fill_bps", self.adverse_fill_bps),
            ("local_jump_bps", self.local_jump_bps),
            ("post_fill_widen_bps", self.post_fill_widen_bps),
        ];
        for (name, val) in extra {
            if !val.is_finite() {
                return Some(name);
            }
        }
        None
    }

    fn validate_individual_bounds(&self) -> Result<(), ConfigError> {
        check_ord("book_interval_ms", self.book_interval_ms, 50, 5_000)?;
        check_ord("trades_interval_ms", self.trades_interval_ms, 200, 10_000)?;
        check_ord(
            "private_trades_interval_ms",
            self.private_trades_interval_ms,
            250,
            10_000,
        )?;
        check_ord(
            "private_trades_overlap_ms",
            self.private_trades_overlap_ms,
            1_000,
            60_000,
        )?;
        check_ord("dedup_overlap_ms", self.dedup_overlap_ms, 5_000, 300_000)?;
        check_ord(
            "max_private_trade_pages",
            self.max_private_trade_pages,
            1,
            100,
        )?;
        check_ord(
            "private_trades_dedup_max_entries",
            self.private_trades_dedup_max_entries,
            5_000,
            200_000,
        )?;
        check_ord(
            "public_trades_dedup_max_entries",
            self.public_trades_dedup_max_entries,
            5_000,
            200_000,
        )?;
        check_ord(
            "post_terminal_grace_ms",
            self.post_terminal_grace_ms,
            500,
            60_000,
        )?;

        check_ord("w_lead_secs", self.w_lead_secs, 1_800, 86_400)?;
        check_ord("w_markout_secs", self.w_markout_secs, 1_800, 86_400)?;
        check_ord(
            "role_eval_interval_secs",
            self.role_eval_interval_secs,
            30,
            3_600,
        )?;
        check_ord("lead_grid_ms", self.lead_grid_ms, 200, 5_000)?;
        check_f64_closed("lead_trigger_bps", self.lead_trigger_bps, 1.0, 50.0)?;
        check_ord("min_lead_triggers", self.min_lead_triggers, 10, 10_000)?;
        check_ord("min_lead_obs", self.min_lead_obs, 500, 400_000)?;
        check_f64_open_low("theta_lead_min", self.theta_lead_min, 0.0, 0.50)?;
        check_f64_open_low("lambda_lead", self.lambda_lead, 0.0, 1.0)?;
        check_f64_closed("w_zero_eps", self.w_zero_eps, 0.001, 0.05)?;

        if !matches!(self.tau_role_s, 1 | 5 | 15) {
            return Err(ConfigError::OutOfBounds {
                field: "tau_role_s",
                detail: format!("{} not in {{1, 5, 15}}", self.tau_role_s),
            });
        }
        check_f64_closed("z_tail", self.z_tail, 1.0, 3.0)?;
        check_f64_closed("theta_enter_bps", self.theta_enter_bps, -5.0, 20.0)?;
        check_f64_closed("theta_exit_bps", self.theta_exit_bps, -10.0, 10.0)?;
        check_f64_closed("cvar_floor_bps", self.cvar_floor_bps, -100.0, 0.0)?;
        check_f64_closed("cvar_exit_floor_bps", self.cvar_exit_floor_bps, -150.0, 0.0)?;
        check_ord("min_markout_samples", self.min_markout_samples, 20, 5_000)?;
        check_ord("min_markout_blocks", self.min_markout_blocks, 10, 1_000)?;
        check_ord(
            "min_own_markout_samples",
            self.min_own_markout_samples,
            5,
            500,
        )?;
        check_ord(
            "min_own_markout_blocks",
            self.min_own_markout_blocks,
            2,
            200,
        )?;
        // Plancher `>= 21` vérifié par l'invariant §8.3 (7) afin de remonter `id: 7`.
        check_ord("min_cvar_samples", self.min_cvar_samples, 0, 500)?;
        check_ord("k_enter", self.k_enter, 1, 20)?;
        check_ord("k_exit", self.k_exit, 1, 20)?;
        check_ord("k_recover", self.k_recover, 1, 20)?;
        // Plancher `>= 2` vérifié par l'invariant §8.3 (23) afin de remonter `id: 23`.
        check_ord("k_drift", self.k_drift, 0, 20)?;
        check_ord("n_own_min", self.n_own_min, 5, 500)?;
        check_ord("n_own_veto_min", self.n_own_veto_min, 1, 50)?;
        check_f64_closed("own_veto_bps", self.own_veto_bps, -50.0, 0.0)?;
        check_ord(
            "post_veto_cooldown_secs",
            self.post_veto_cooldown_secs,
            60,
            86_400,
        )?;
        check_ord(
            "quarantine_cooldown_secs",
            self.quarantine_cooldown_secs,
            30,
            86_400,
        )?;
        check_ord(
            "max_drain_duration_secs",
            self.max_drain_duration_secs,
            60,
            86_400,
        )?;
        check_ord(
            "max_bootstrap_age_secs",
            self.max_bootstrap_age_secs,
            300,
            172_800,
        )?;

        check_ord("h_sig_ms", self.h_sig_ms, 200, 5_000)?;
        check_f64_closed("s_max_bps", self.s_max_bps, 1.0, 100.0)?;
        check_f64_closed("max_alpha_shift_bps", self.max_alpha_shift_bps, 0.0, 10.0)?;
        check_f64_closed("k_alpha", self.k_alpha, 0.0, 2.0)?;
        check_f64_open_low(
            "leader_stale_weight_cap",
            self.leader_stale_weight_cap,
            0.0,
            1.0,
        )?;
        check_f64_closed(
            "stale_leader_widen_bps",
            self.stale_leader_widen_bps,
            0.0,
            25.0,
        )?;

        check_ord("min_spread_ticks", self.min_spread_ticks, 0, 100)?;
        check_f64_closed("spread_floor_bps", self.spread_floor_bps, 0.5, 50.0)?;
        check_f64_closed("half_spread_min_bps", self.half_spread_min_bps, 1.0, 50.0)?;
        check_f64_closed("half_spread_base_bps", self.half_spread_base_bps, 1.0, 25.0)?;
        check_f64_closed("half_spread_max_bps", self.half_spread_max_bps, 5.0, 200.0)?;
        check_f64_closed("hs_vol_k", self.hs_vol_k, 0.0, 5.0)?;
        check_ord("tau_ref_s", self.tau_ref_s, 1, 300)?;
        check_f64_closed("gamma_inv", self.gamma_inv, 0.0, 2.0)?;
        check_f64_closed("max_inv_skew_bps", self.max_inv_skew_bps, 0.0, 100.0)?;
        check_ord("sigma_ewma_halflife_s", self.sigma_ewma_halflife_s, 5, 600)?;
        check_ord("min_sigma_obs", self.min_sigma_obs, 5, 600)?;
        check_f64_closed("sigma_floor_bps", self.sigma_floor_bps, 0.01, 10.0)?;
        check_f64_closed("sigma_max_bps", self.sigma_max_bps, 1.0, 500.0)?;
        check_ord("t_inv_base_s", self.t_inv_base_s, 1, 300)?;
        check_ord("t_inv_soft_s", self.t_inv_soft_s, 5, 3_600)?;
        check_ord("tau_eff_max_s", self.tau_eff_max_s, 10, 3_600)?;
        check_f64_closed("vr_factor_max", self.vr_factor_max, 1.0, 10.0)?;
        check_ord("min_vr_obs", self.min_vr_obs, 60, 10_000)?;

        check_f64_closed("alpha_release_bps", self.alpha_release_bps, 0.0, 20.0)?;
        check_f64_closed("alpha_widen_bps", self.alpha_widen_bps, 0.5, 25.0)?;
        check_f64_closed("alpha_cancel_bps", self.alpha_cancel_bps, 1.0, 50.0)?;
        check_f64_closed(
            "shield_widen_base_bps",
            self.shield_widen_base_bps,
            0.0,
            20.0,
        )?;
        check_f64_closed("shield_widen_slope", self.shield_widen_slope, 0.0, 5.0)?;
        check_f64_closed(
            "max_shield_widen_bps",
            self.max_shield_widen_bps,
            1.0,
            100.0,
        )?;
        check_ord("shield_cooldown_ms", self.shield_cooldown_ms, 200, 30_000)?;
        check_ord(
            "min_requote_delta_ticks",
            self.min_requote_delta_ticks,
            0,
            1_000,
        )?;
        check_ord(
            "min_order_lifetime_ms",
            self.min_order_lifetime_ms,
            0,
            60_000,
        )?;
        check_ord(
            "min_requote_interval_ms",
            self.min_requote_interval_ms,
            50,
            5_000,
        )?;
        check_f64_closed("adverse_fill_bps", self.adverse_fill_bps, 0.5, 50.0)?;
        check_f64_closed("local_jump_bps", self.local_jump_bps, 1.0, 50.0)?;
        check_ord(
            "post_fill_cooldown_ms",
            self.post_fill_cooldown_ms,
            200,
            60_000,
        )?;
        check_f64_closed("post_fill_widen_bps", self.post_fill_widen_bps, 0.0, 25.0)?;

        check_dec_bound(
            "max_order_notional_quote",
            self.max_order_notional_quote,
            (1, 1),
            (10_000, 0),
            true,
        )?;
        check_dec_bound(
            "max_abs_inventory_quote",
            self.max_abs_inventory_quote,
            (1, 1),
            (50_000, 0),
            true,
        )?;
        check_dec_bound(
            "max_gross_exposure_quote",
            self.max_gross_exposure_quote,
            (1, 1),
            (200_000, 0),
            true,
        )?;
        check_dec_bound(
            "max_daily_loss_quote",
            self.max_daily_loss_quote,
            (5, 2),
            (10_000, 0),
            true,
        )?;
        check_dec_bound(
            "q_soft_limit_ratio",
            self.q_soft_limit_ratio,
            (0, 0),
            (1, 0),
            false,
        )?;
        check_dec_bound("q_flat_epsilon", self.q_flat_epsilon, (0, 0), (1, 0), true)?;

        check_ord("rtt_recover_ms", self.rtt_recover_ms, 20, 1_000)?;
        check_ord("rtt_window_p95_ms", self.rtt_window_p95_ms, 50, 2_000)?;
        check_ord("rtt_spike_ms", self.rtt_spike_ms, 100, 5_000)?;
        check_ord("rtt_window_samples", self.rtt_window_samples, 5, 200)?;
        check_ord("rtt_recover_ok_count", self.rtt_recover_ok_count, 1, 50)?;
        check_ord("max_book_age_ms", self.max_book_age_ms, 400, 10_000)?;
        check_ord("k_book_ok", self.k_book_ok, 1, 20)?;
        check_ord("ntp_jump_ms", self.ntp_jump_ms, 10, 500)?;
        check_ord("max_429_per_window", self.max_429_per_window, 1, 100)?;
        check_ord(
            "rate_limit_window_secs",
            self.rate_limit_window_secs,
            5,
            300,
        )?;
        check_ord(
            "max_consecutive_rejects",
            self.max_consecutive_rejects,
            1,
            20,
        )?;

        check_ord(
            "reconcile_interval_secs",
            self.reconcile_interval_secs,
            5,
            300,
        )?;
        check_ord(
            "reconcile_timeout_ms",
            self.reconcile_timeout_ms,
            1_000,
            60_000,
        )?;
        check_ord(
            "reconcile_margin_ms",
            self.reconcile_margin_ms,
            5_000,
            600_000,
        )?;
        check_ord("max_reconcile_pages", self.max_reconcile_pages, 1, 100)?;
        check_ord("drift_grace_ms", self.drift_grace_ms, 1_000, 60_000)?;
        check_ord("max_drift_blind_secs", self.max_drift_blind_secs, 30, 1_800)?;
        check_dec_bound(
            "inv_drift_tolerance_quote",
            self.inv_drift_tolerance_quote,
            (0, 0),
            (100, 0),
            true,
        )?;
        check_dec_bound(
            "inv_drift_tolerance_base",
            self.inv_drift_tolerance_base,
            (0, 0),
            (1_000_000, 0),
            true,
        )?;
        check_ord(
            "shutdown_cancel_timeout_secs",
            self.shutdown_cancel_timeout_secs,
            2,
            60,
        )?;
        check_ord(
            "client_connect_timeout_ms",
            self.client_connect_timeout_ms,
            200,
            10_000,
        )?;
        check_ord(
            "client_request_timeout_ms",
            self.client_request_timeout_ms,
            500,
            30_000,
        )?;

        check_ord("wal_sync_interval_ms", self.wal_sync_interval_ms, 10, 5_000)?;
        check_ord(
            "max_lead_samples_per_pair",
            self.max_lead_samples_per_pair,
            10_000,
            432_001,
        )?;
        check_ord(
            "max_markout_samples_per_pair",
            self.max_markout_samples_per_pair,
            1_000,
            250_000,
        )?;
        check_ord("max_pairs", self.max_pairs, 1, 16)?;

        if let Some(ref instr) = self.post_only_instruction
            && (instr.is_empty() || instr.chars().any(char::is_whitespace))
        {
            return Err(ConfigError::OutOfBounds {
                field: "post_only_instruction",
                detail: "must be non-empty without whitespace".to_string(),
            });
        }
        for (pair, step) in &self.price_step_overrides {
            if step.is_zero() {
                return Err(ConfigError::OutOfBounds {
                    field: "price_step_overrides",
                    detail: format!("{pair}: price_step override must be > 0"),
                });
            }
        }

        if self.max_disk_bytes == 0 {
            return Err(ConfigError::OutOfBounds {
                field: "max_disk_bytes",
                detail: "must be > 0".to_string(),
            });
        }
        if self.min_free_mib < 256 {
            return Err(ConfigError::OutOfBounds {
                field: "min_free_mib",
                detail: format!("{} must be >= 256", self.min_free_mib),
            });
        }

        Ok(())
    }

    /// Valide toutes les bornes individuelles `§8.1`, la validité des descripteurs `quoting_feeds`,
    /// et l'intégralité des **30 invariants croisés `§8.3` `(1)..(30)`**.
    pub fn validate_config_invariants(
        &self,
        quoting_feeds: &[QuotingFeedDescriptor],
    ) -> Result<(), ConfigError> {
        self.validate_individual_bounds()?;

        if quoting_feeds.len() > self.max_pairs {
            return Err(ConfigError::OutOfBounds {
                field: "quoting_feeds",
                detail: format!(
                    "len {} exceeds max_pairs {}",
                    quoting_feeds.len(),
                    self.max_pairs
                ),
            });
        }
        for feed in quoting_feeds {
            if !is_valid_sub_account_id(&feed.sub_account_id) {
                return Err(ConfigError::OutOfBounds {
                    field: "quoting_feeds.sub_account_id",
                    detail: "expected sa_<32 lowercase hex>".to_string(),
                });
            }
        }

        // (1) cvar_exit_floor_bps <= cvar_floor_bps
        if self.cvar_exit_floor_bps > self.cvar_floor_bps {
            return Err(inv_err(1, "cvar_exit_floor_bps must be <= cvar_floor_bps"));
        }
        // (2) theta_exit_bps < theta_enter_bps
        if self.theta_exit_bps >= self.theta_enter_bps {
            return Err(inv_err(2, "theta_exit_bps must be < theta_enter_bps"));
        }
        // (3) N_own_veto_min <= N_own_min
        if self.n_own_veto_min > self.n_own_min {
            return Err(inv_err(3, "n_own_veto_min must be <= n_own_min"));
        }
        // (4) min_own_markout_samples >= N_own_min
        if self.min_own_markout_samples < self.n_own_min {
            return Err(inv_err(4, "min_own_markout_samples must be >= n_own_min"));
        }
        // (5) min_markout_samples >= min_markout_blocks
        if self.min_markout_samples < self.min_markout_blocks {
            return Err(inv_err(
                5,
                "min_markout_samples must be >= min_markout_blocks",
            ));
        }
        // (6) min_own_markout_samples >= min_own_markout_blocks
        if self.min_own_markout_samples < self.min_own_markout_blocks {
            return Err(inv_err(
                6,
                "min_own_markout_samples must be >= min_own_markout_blocks",
            ));
        }
        // (7) min_cvar_samples >= 21
        if self.min_cvar_samples < 21 {
            return Err(inv_err(7, "min_cvar_samples must be >= 21"));
        }
        // (8) half_spread_min_bps <= half_spread_base_bps <= half_spread_max_bps
        if self.half_spread_min_bps > self.half_spread_base_bps
            || self.half_spread_base_bps > self.half_spread_max_bps
        {
            return Err(inv_err(
                8,
                "half_spread_min_bps <= half_spread_base_bps <= half_spread_max_bps required",
            ));
        }
        // (9) spread_floor_bps <= 2 * half_spread_min_bps
        let two_hs_min = 2.0 * self.half_spread_min_bps;
        if !two_hs_min.is_finite() || self.spread_floor_bps > two_hs_min {
            return Err(inv_err(
                9,
                "spread_floor_bps must be <= 2 * half_spread_min_bps",
            ));
        }
        // (10) T_inv_base_s <= tau_eff_max_s
        if self.t_inv_base_s > self.tau_eff_max_s {
            return Err(inv_err(10, "t_inv_base_s must be <= tau_eff_max_s"));
        }
        // (11) alpha_release_bps < alpha_widen_bps < alpha_cancel_bps
        if self.alpha_release_bps >= self.alpha_widen_bps
            || self.alpha_widen_bps >= self.alpha_cancel_bps
        {
            return Err(inv_err(
                11,
                "alpha_release_bps < alpha_widen_bps < alpha_cancel_bps required",
            ));
        }
        // (12) shield_widen_base_bps <= max_shield_widen_bps
        if self.shield_widen_base_bps > self.max_shield_widen_bps {
            return Err(inv_err(
                12,
                "shield_widen_base_bps must be <= max_shield_widen_bps",
            ));
        }
        // (13) sigma_floor_bps <= sigma_max_bps
        if self.sigma_floor_bps > self.sigma_max_bps {
            return Err(inv_err(13, "sigma_floor_bps must be <= sigma_max_bps"));
        }
        // (14) max_order_notional_quote <= q_soft_limit_ratio * max_abs_inventory_quote (exact U256)
        let ord_14 = self
            .q_soft_limit_ratio
            .cmp_mul(self.max_abs_inventory_quote, self.max_order_notional_quote)
            .map_err(|_| ConfigError::Overflow)?;
        if ord_14 == Ordering::Less {
            return Err(inv_err(
                14,
                "max_order_notional_quote must be <= q_soft_limit_ratio * max_abs_inventory_quote",
            ));
        }
        // (15) max_order_notional_quote <= max_abs_inventory_quote <= max_gross_exposure_quote
        if self.max_order_notional_quote > self.max_abs_inventory_quote
            || self.max_abs_inventory_quote > self.max_gross_exposure_quote
        {
            return Err(inv_err(
                15,
                "max_order_notional_quote <= max_abs_inventory_quote <= max_gross_exposure_quote required",
            ));
        }
        // (16) rtt_recover_ms < rtt_window_p95_ms < rtt_spike_ms
        if self.rtt_recover_ms >= self.rtt_window_p95_ms
            || self.rtt_window_p95_ms >= self.rtt_spike_ms
        {
            return Err(inv_err(
                16,
                "rtt_recover_ms < rtt_window_p95_ms < rtt_spike_ms required",
            ));
        }
        // (17) max_book_age_ms > book_interval_ms
        if self.max_book_age_ms <= self.book_interval_ms {
            return Err(inv_err(17, "max_book_age_ms must be > book_interval_ms"));
        }
        // (18) min_lead_obs * max(book_interval_ms, lead_grid_ms) <= w_lead_secs * 1000
        let eff_grid_ms = u128::from(self.book_interval_ms.max(self.lead_grid_ms));
        let min_lead_obs_u128 =
            u128::try_from(self.min_lead_obs).map_err(|_| ConfigError::Overflow)?;
        let w_lead_ms = u128::from(self.w_lead_secs)
            .checked_mul(1_000)
            .ok_or(ConfigError::Overflow)?;
        let lead_span_ms = min_lead_obs_u128
            .checked_mul(eff_grid_ms)
            .ok_or(ConfigError::Overflow)?;
        if lead_span_ms > w_lead_ms {
            return Err(inv_err(
                18,
                "min_lead_obs * max(book_interval_ms, lead_grid_ms) must be <= w_lead_secs * 1000",
            ));
        }
        // (19) min_lead_obs <= max_lead_samples_per_pair
        if self.min_lead_obs > self.max_lead_samples_per_pair {
            return Err(inv_err(
                19,
                "min_lead_obs must be <= max_lead_samples_per_pair",
            ));
        }
        // (20) w_lead_secs * 1000 + book_interval_ms <= max_lead_samples_per_pair * book_interval_ms
        let book_interval_u128 = u128::from(self.book_interval_ms);
        let max_lead_u128 =
            u128::try_from(self.max_lead_samples_per_pair).map_err(|_| ConfigError::Overflow)?;
        let lhs_20 = w_lead_ms
            .checked_add(book_interval_u128)
            .ok_or(ConfigError::Overflow)?;
        let rhs_20 = max_lead_u128
            .checked_mul(book_interval_u128)
            .ok_or(ConfigError::Overflow)?;
        if lhs_20 > rhs_20 {
            return Err(inv_err(
                20,
                "w_lead_secs * 1000 + book_interval_ms must be <= max_lead_samples_per_pair * book_interval_ms",
            ));
        }
        // (21) private_trades_interval_ms <= private_trades_overlap_ms
        if self.private_trades_interval_ms > self.private_trades_overlap_ms {
            return Err(inv_err(
                21,
                "private_trades_interval_ms must be <= private_trades_overlap_ms",
            ));
        }
        // (22) dedup_overlap_ms >= private_trades_overlap_ms
        if self.dedup_overlap_ms < self.private_trades_overlap_ms {
            return Err(inv_err(
                22,
                "dedup_overlap_ms must be >= private_trades_overlap_ms",
            ));
        }
        // (23) K_drift >= 2
        if self.k_drift < 2 {
            return Err(inv_err(23, "k_drift must be >= 2"));
        }
        // (24) max_drift_blind_secs >= reconcile_interval_secs
        if self.max_drift_blind_secs < self.reconcile_interval_secs {
            return Err(inv_err(
                24,
                "max_drift_blind_secs must be >= reconcile_interval_secs",
            ));
        }
        // (25) (K_drift - 1) * drift_grace_ms < max_drift_blind_secs * 1000
        let k_minus_1 = u128::from(self.k_drift.checked_sub(1).ok_or(ConfigError::Overflow)?);
        let lhs_25 = k_minus_1
            .checked_mul(u128::from(self.drift_grace_ms))
            .ok_or(ConfigError::Overflow)?;
        let rhs_25 = u128::from(self.max_drift_blind_secs)
            .checked_mul(1_000)
            .ok_or(ConfigError::Overflow)?;
        if lhs_25 >= rhs_25 {
            return Err(inv_err(
                25,
                "(k_drift - 1) * drift_grace_ms must be < max_drift_blind_secs * 1000",
            ));
        }
        // (26) client_connect_timeout_ms <= client_request_timeout_ms < shutdown_cancel_timeout_secs * 1000
        let shutdown_ms = u128::from(self.shutdown_cancel_timeout_secs)
            .checked_mul(1_000)
            .ok_or(ConfigError::Overflow)?;
        if self.client_connect_timeout_ms > self.client_request_timeout_ms
            || u128::from(self.client_request_timeout_ms) >= shutdown_ms
        {
            return Err(inv_err(
                26,
                "client_connect_timeout_ms <= client_request_timeout_ms < shutdown_cancel_timeout_secs * 1000 required",
            ));
        }
        // (27) client_request_timeout_ms < reconcile_timeout_ms
        if self.client_request_timeout_ms >= self.reconcile_timeout_ms {
            return Err(inv_err(
                27,
                "client_request_timeout_ms must be < reconcile_timeout_ms",
            ));
        }
        // (28) budget RAM global <= 320 MiB (335_544_320 B)
        let ram_bytes = self.ram_budget_bytes()?;
        if ram_bytes > MAX_RAM_BUDGET_BYTES {
            return Err(inv_err(
                28,
                format!("ram_budget_bytes {ram_bytes} exceeds {MAX_RAM_BUDGET_BYTES}"),
            ));
        }
        // (29) devise `quote` homogène sur tous les `--feed` quotables
        if let Some((first, rest)) = quoting_feeds.split_first() {
            let expected_quote = first.symbol.quote();
            for feed in rest {
                if feed.symbol.quote() != expected_quote {
                    return Err(inv_err(
                        29,
                        format!(
                            "heterogeneous quote currencies: '{}' vs '{}'",
                            expected_quote,
                            feed.symbol.quote()
                        ),
                    ));
                }
            }
        }
        // (30) unicité `(sub_account_id, symbol)` et `(sub_account_id, base)` sur `--feed` quotables
        let mut seen_symbols: BTreeSet<(&str, &TradingPair)> = BTreeSet::new();
        let mut seen_bases: BTreeSet<(&str, &str)> = BTreeSet::new();
        for feed in quoting_feeds {
            if !seen_symbols.insert((feed.sub_account_id.as_str(), &feed.symbol)) {
                return Err(inv_err(
                    30,
                    format!(
                        "duplicate (sub_account_id, symbol) for ({}, {})",
                        feed.sub_account_id, feed.symbol
                    ),
                ));
            }
            if !seen_bases.insert((feed.sub_account_id.as_str(), feed.symbol.base())) {
                return Err(inv_err(
                    30,
                    format!(
                        "duplicate (sub_account_id, base) for ({}, {})",
                        feed.sub_account_id,
                        feed.symbol.base()
                    ),
                ));
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SA_1: &str = "sa_0123456789abcdef0123456789abcdef";
    const SA_2: &str = "sa_fedcba9876543210fedcba9876543210";

    fn feed(sa: &str, sym: &str) -> QuotingFeedDescriptor {
        QuotingFeedDescriptor {
            sub_account_id: sa.to_string(),
            symbol: TradingPair::parse(sym).unwrap(),
        }
    }

    fn assert_inv_err(cfg: &EngineConfig, feeds: &[QuotingFeedDescriptor], expected_id: u8) {
        match cfg.validate_config_invariants(feeds) {
            Err(ConfigError::InvariantViolation { id, .. }) => assert_eq!(
                id, expected_id,
                "expected invariant ({expected_id}), got ({id})"
            ),
            other => panic!("expected InvariantViolation({expected_id}), got {other:?}"),
        }
    }

    #[test]
    fn default_config_valid_and_budget_exact() {
        let cfg = EngineConfig::default();
        assert_eq!(cfg.ram_budget_bytes(), Ok(323_072_384));
        assert!(cfg.ram_budget_bytes().unwrap() <= MAX_RAM_BUDGET_BYTES);
        assert_eq!(cfg.terminal_deadline_ms(), 15_000);
        assert!(cfg.validate_config_invariants(&[]).is_ok());
        assert!(
            cfg.validate_config_invariants(&[feed(SA_1, "AAA-BBB"), feed(SA_2, "CCC-BBB")])
                .is_ok()
        );

        let j1 = serde_json::to_string(&cfg).unwrap();
        let j2 = serde_json::to_string(&cfg).unwrap();
        assert_eq!(j1, j2);
        let decoded: EngineConfig = serde_json::from_str(&j1).unwrap();
        assert_eq!(decoded, cfg);
        assert!(decoded.validate_config_invariants(&[]).is_ok());
    }

    #[test]
    fn deny_unknown_fields_rejects_extra_key() {
        let err = serde_json::from_str::<EngineConfig>(r#"{"unknown_param": 123}"#).unwrap_err();
        assert!(err.to_string().contains("unknown field"));

        let empty_ok: EngineConfig = serde_json::from_str("{}").unwrap();
        assert_eq!(empty_ok, EngineConfig::default());

        let bad_feed = serde_json::from_str::<QuotingFeedDescriptor>(
            r#"{"sub_account_id":"sa_0123456789abcdef0123456789abcdef","symbol":"AAA-BBB","extra":true}"#,
        );
        assert!(bad_feed.is_err());
    }

    #[test]
    fn rejects_non_finite_floats_and_section_8_1_bounds() {
        for bad_f in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let cfg = EngineConfig {
                lead_trigger_bps: bad_f,
                ..Default::default()
            };
            assert!(matches!(
                cfg.validate_config_invariants(&[]),
                Err(ConfigError::OutOfBounds {
                    field: "lead_trigger_bps",
                    ..
                })
            ));

            let cfg2 = EngineConfig {
                theta_enter_bps: bad_f,
                ..Default::default()
            };
            assert!(matches!(
                cfg2.validate_config_invariants(&[]),
                Err(ConfigError::OutOfBounds {
                    field: "theta_enter_bps",
                    ..
                })
            ));

            let cfg3 = EngineConfig {
                post_fill_widen_bps: bad_f,
                ..Default::default()
            };
            assert!(matches!(
                cfg3.validate_config_invariants(&[]),
                Err(ConfigError::OutOfBounds {
                    field: "post_fill_widen_bps",
                    ..
                })
            ));
        }

        // Open lower bounds `(0.0, ...]`.
        for (field_name, mutate) in [
            (
                "theta_lead_min",
                Box::new(|c: &mut EngineConfig| c.theta_lead_min = 0.0)
                    as Box<dyn Fn(&mut EngineConfig)>,
            ),
            (
                "lambda_lead",
                Box::new(|c: &mut EngineConfig| c.lambda_lead = 0.0),
            ),
            (
                "leader_stale_weight_cap",
                Box::new(|c: &mut EngineConfig| c.leader_stale_weight_cap = 0.0),
            ),
            (
                "q_soft_limit_ratio",
                Box::new(|c: &mut EngineConfig| c.q_soft_limit_ratio = FixedDecimal::ZERO),
            ),
        ] {
            let mut cfg = EngineConfig::default();
            mutate(&mut cfg);
            assert!(matches!(
                cfg.validate_config_invariants(&[]),
                Err(ConfigError::OutOfBounds { field, .. }) if field == field_name
            ));
        }

        // Discrete set `tau_role_s in {1, 5, 15}`.
        let cfg = EngineConfig {
            tau_role_s: 10,
            ..Default::default()
        };
        assert!(matches!(
            cfg.validate_config_invariants(&[]),
            Err(ConfigError::OutOfBounds {
                field: "tau_role_s",
                ..
            })
        ));

        // `post_only_instruction` validation.
        for bad_instr in ["", "POST ONLY", "POST\tONLY", "POST\nONLY"] {
            let c = EngineConfig {
                post_only_instruction: Some(bad_instr.to_string()),
                ..Default::default()
            };
            assert!(matches!(
                c.validate_config_invariants(&[]),
                Err(ConfigError::OutOfBounds {
                    field: "post_only_instruction",
                    ..
                })
            ));
        }
        let c_ok = EngineConfig {
            post_only_instruction: Some("VERIFIED_MAKER_ONLY".to_string()),
            ..Default::default()
        };
        assert!(c_ok.validate_config_invariants(&[]).is_ok());

        // `price_step_overrides > 0`.
        let mut c_step = EngineConfig::default();
        c_step
            .price_step_overrides
            .insert(TradingPair::parse("AAA-BBB").unwrap(), FixedDecimal::ZERO);
        assert!(matches!(
            c_step.validate_config_invariants(&[]),
            Err(ConfigError::OutOfBounds {
                field: "price_step_overrides",
                ..
            })
        ));

        // `quoting_feeds.len() <= max_pairs` and `sub_account_id` format.
        let c_pairs = EngineConfig {
            max_pairs: 1,
            ..Default::default()
        };
        assert!(matches!(
            c_pairs.validate_config_invariants(&[feed(SA_1, "AAA-BBB"), feed(SA_2, "CCC-BBB")]),
            Err(ConfigError::OutOfBounds {
                field: "quoting_feeds",
                ..
            })
        ));
        assert!(matches!(
            EngineConfig::default().validate_config_invariants(&[feed("bad_sa", "AAA-BBB")]),
            Err(ConfigError::OutOfBounds {
                field: "quoting_feeds.sub_account_id",
                ..
            })
        ));

        // Disk limits.
        let c_disk = EngineConfig {
            max_disk_bytes: 0,
            ..Default::default()
        };
        assert!(matches!(
            c_disk.validate_config_invariants(&[]),
            Err(ConfigError::OutOfBounds {
                field: "max_disk_bytes",
                ..
            })
        ));
        let c_free = EngineConfig {
            min_free_mib: 255,
            ..Default::default()
        };
        assert!(matches!(
            c_free.validate_config_invariants(&[]),
            Err(ConfigError::OutOfBounds {
                field: "min_free_mib",
                ..
            })
        ));
    }

    #[test]
    fn inv_01_cvar_floor_order() {
        let mut cfg = EngineConfig {
            cvar_exit_floor_bps: EngineConfig::default().cvar_floor_bps,
            ..Default::default()
        };
        assert!(cfg.validate_config_invariants(&[]).is_ok());

        cfg.cvar_exit_floor_bps = -14.9;
        assert_inv_err(&cfg, &[], 1);
    }

    #[test]
    fn inv_02_theta_hysteresis() {
        let mut cfg = EngineConfig {
            theta_exit_bps: 0.09,
            ..Default::default()
        };
        assert!(cfg.validate_config_invariants(&[]).is_ok());

        cfg.theta_exit_bps = cfg.theta_enter_bps;
        assert_inv_err(&cfg, &[], 2);
    }

    #[test]
    fn inv_03_own_veto_le_own_min() {
        let mut cfg = EngineConfig {
            n_own_veto_min: EngineConfig::default().n_own_min,
            ..Default::default()
        };
        assert!(cfg.validate_config_invariants(&[]).is_ok());

        cfg.n_own_veto_min = cfg.n_own_min + 1;
        assert_inv_err(&cfg, &[], 3);
    }

    #[test]
    fn inv_04_own_samples_ge_own_min() {
        let mut cfg = EngineConfig {
            min_own_markout_samples: EngineConfig::default().n_own_min,
            ..Default::default()
        };
        assert!(cfg.validate_config_invariants(&[]).is_ok());

        cfg.min_own_markout_samples = cfg.n_own_min - 1;
        assert_inv_err(&cfg, &[], 4);
    }

    #[test]
    fn inv_05_markout_samples_ge_blocks() {
        let mut cfg = EngineConfig {
            min_markout_samples: EngineConfig::default().min_markout_blocks,
            ..Default::default()
        };
        assert!(cfg.validate_config_invariants(&[]).is_ok());

        cfg.min_markout_samples = cfg.min_markout_blocks - 1;
        assert_inv_err(&cfg, &[], 5);
    }

    #[test]
    fn inv_06_own_samples_ge_blocks() {
        let mut cfg = EngineConfig {
            min_own_markout_blocks: EngineConfig::default().min_own_markout_samples,
            ..Default::default()
        };
        assert!(cfg.validate_config_invariants(&[]).is_ok());

        cfg.min_own_markout_blocks = cfg.min_own_markout_samples + 1;
        assert_inv_err(&cfg, &[], 6);
    }

    #[test]
    fn inv_07_min_cvar_samples_ge_21() {
        let mut cfg = EngineConfig {
            min_cvar_samples: 21,
            ..Default::default()
        };
        assert!(cfg.validate_config_invariants(&[]).is_ok());

        cfg.min_cvar_samples = 20;
        assert_inv_err(&cfg, &[], 7);
    }

    #[test]
    fn inv_08_half_spread_order() {
        let mut cfg = EngineConfig {
            half_spread_min_bps: 2.0,
            half_spread_base_bps: 2.0,
            half_spread_max_bps: 5.0,
            ..Default::default()
        };
        assert!(cfg.validate_config_invariants(&[]).is_ok());

        cfg.half_spread_min_bps = 3.0;
        assert_inv_err(&cfg, &[], 8);

        let cfg2 = EngineConfig {
            half_spread_base_bps: 20.0,
            half_spread_max_bps: 19.0,
            ..Default::default()
        };
        assert_inv_err(&cfg2, &[], 8);
    }

    #[test]
    fn inv_09_spread_floor_le_2_hs_min() {
        let mut cfg = EngineConfig {
            spread_floor_bps: 2.0 * EngineConfig::default().half_spread_min_bps,
            ..Default::default()
        };
        assert!(cfg.validate_config_invariants(&[]).is_ok());

        cfg.spread_floor_bps = 2.0 * cfg.half_spread_min_bps + 0.01;
        assert_inv_err(&cfg, &[], 9);
    }

    #[test]
    fn inv_10_t_inv_base_le_tau_eff_max() {
        let mut cfg = EngineConfig {
            t_inv_base_s: EngineConfig::default().tau_eff_max_s,
            ..Default::default()
        };
        assert!(cfg.validate_config_invariants(&[]).is_ok());

        cfg.t_inv_base_s = cfg.tau_eff_max_s + 1;
        assert_inv_err(&cfg, &[], 10);
    }

    #[test]
    fn inv_11_alpha_thresholds_order() {
        let mut cfg = EngineConfig {
            alpha_release_bps: 1.99,
            alpha_widen_bps: 2.0,
            alpha_cancel_bps: 2.01,
            ..Default::default()
        };
        assert!(cfg.validate_config_invariants(&[]).is_ok());

        cfg.alpha_release_bps = cfg.alpha_widen_bps;
        assert_inv_err(&cfg, &[], 11);

        let base = EngineConfig::default();
        let cfg2 = EngineConfig {
            alpha_widen_bps: base.alpha_cancel_bps,
            ..base
        };
        assert_inv_err(&cfg2, &[], 11);
    }

    #[test]
    fn inv_12_shield_widen_base_le_max() {
        let mut cfg = EngineConfig {
            shield_widen_base_bps: EngineConfig::default().max_shield_widen_bps,
            ..Default::default()
        };
        assert!(cfg.validate_config_invariants(&[]).is_ok());

        cfg.shield_widen_base_bps = cfg.max_shield_widen_bps + 0.1;
        assert_inv_err(&cfg, &[], 12);
    }

    #[test]
    fn inv_13_sigma_bounds_order() {
        let mut cfg = EngineConfig {
            sigma_floor_bps: 5.0,
            sigma_max_bps: 5.0,
            ..Default::default()
        };
        assert!(cfg.validate_config_invariants(&[]).is_ok());

        cfg.sigma_floor_bps = 5.1;
        assert_inv_err(&cfg, &[], 13);
    }

    #[test]
    fn inv_14_notional_le_soft_limit() {
        let mut cfg = EngineConfig {
            max_order_notional_quote: FixedDecimal::parse("3.5").unwrap(),
            ..Default::default()
        };
        assert!(cfg.validate_config_invariants(&[]).is_ok());

        cfg.max_order_notional_quote = FixedDecimal::parse("3.5000000001").unwrap();
        assert_inv_err(&cfg, &[], 14);

        // Scale sum > 28 (20 + 20 = 40): exact U256 comparison via `cmp_mul`.
        let high_scale = EngineConfig {
            q_soft_limit_ratio: FixedDecimal::parse("0.70000000000000000001").unwrap(),
            max_abs_inventory_quote: FixedDecimal::parse("5.00000000000000000001").unwrap(),
            max_order_notional_quote: FixedDecimal::parse("3.5").unwrap(),
            ..Default::default()
        };
        assert!(high_scale.validate_config_invariants(&[]).is_ok());
    }

    #[test]
    fn inv_15_exposure_caps_order() {
        let mut cfg = EngineConfig {
            q_soft_limit_ratio: FixedDecimal::parse("1").unwrap(),
            max_order_notional_quote: FixedDecimal::parse("5").unwrap(),
            max_abs_inventory_quote: FixedDecimal::parse("5").unwrap(),
            max_gross_exposure_quote: FixedDecimal::parse("5").unwrap(),
            ..Default::default()
        };
        assert!(cfg.validate_config_invariants(&[]).is_ok());

        cfg.max_gross_exposure_quote = FixedDecimal::parse("4.99").unwrap();
        assert_inv_err(&cfg, &[], 15);
    }

    #[test]
    fn inv_16_rtt_thresholds_order() {
        let mut cfg = EngineConfig {
            rtt_recover_ms: 249,
            rtt_window_p95_ms: 250,
            rtt_spike_ms: 251,
            ..Default::default()
        };
        assert!(cfg.validate_config_invariants(&[]).is_ok());

        cfg.rtt_recover_ms = 250;
        assert_inv_err(&cfg, &[], 16);

        let base = EngineConfig::default();
        let cfg2 = EngineConfig {
            rtt_window_p95_ms: base.rtt_spike_ms,
            ..base
        };
        assert_inv_err(&cfg2, &[], 16);
    }

    #[test]
    fn inv_17_book_age_gt_interval() {
        let mut cfg = EngineConfig {
            book_interval_ms: 400,
            max_book_age_ms: 401,
            lead_grid_ms: 400,
            ..Default::default()
        };
        assert!(cfg.validate_config_invariants(&[]).is_ok());

        cfg.max_book_age_ms = 400;
        assert_inv_err(&cfg, &[], 17);
    }

    #[test]
    fn inv_18_min_lead_obs_fits_w_lead() {
        let mut cfg = EngineConfig {
            w_lead_secs: 2_000,
            min_lead_obs: 10_000,
            lead_grid_ms: 200, // 10_000 * 200 = 2_000_000 == w_lead_secs * 1000
            ..Default::default()
        };
        assert!(cfg.validate_config_invariants(&[]).is_ok());

        cfg.min_lead_obs = 10_001; // 2_000_200 > 2_000_000
        assert_inv_err(&cfg, &[], 18);
    }

    #[test]
    fn inv_19_min_lead_obs_le_ring() {
        let cfg = EngineConfig {
            w_lead_secs: 1_800,
            book_interval_ms: 200,
            max_lead_samples_per_pair: 10_000,
            min_lead_obs: 9_000, // 9_000 * 200 = 1_800_000 == w_lead_ms
            ..Default::default()
        };
        assert!(cfg.validate_config_invariants(&[]).is_ok());

        // (18) passes (10_001 * 200 = 2_000_200 <= 21_600_000), (19) fails.
        let cfg_fail = EngineConfig {
            max_lead_samples_per_pair: 10_000,
            min_lead_obs: 10_001,
            ..Default::default()
        };
        assert_inv_err(&cfg_fail, &[], 19);
    }

    #[test]
    fn inv_20_w_lead_closed_bounds_fit_ring() {
        let mut cfg = EngineConfig::default();
        assert!(cfg.validate_config_invariants(&[]).is_ok()); // 108_001 exact boundary

        cfg.max_lead_samples_per_pair = 108_000;
        assert_inv_err(&cfg, &[], 20);

        // At book_interval_ms = 50 ms, 432_001 caps W_lead at 21_600 s (max_pairs = 1 keeps RAM <= 320 MiB).
        let mut cfg_50 = EngineConfig {
            book_interval_ms: 50,
            max_lead_samples_per_pair: 432_001,
            w_lead_secs: 21_600,
            max_pairs: 1,
            ..Default::default()
        };
        assert!(cfg_50.validate_config_invariants(&[]).is_ok());

        cfg_50.w_lead_secs = 21_601;
        assert_inv_err(&cfg_50, &[], 20);
    }

    #[test]
    fn inv_21_priv_interval_le_overlap() {
        let mut cfg = EngineConfig {
            private_trades_interval_ms: EngineConfig::default().private_trades_overlap_ms,
            ..Default::default()
        };
        assert!(cfg.validate_config_invariants(&[]).is_ok());

        cfg.private_trades_interval_ms = cfg.private_trades_overlap_ms + 1;
        assert_inv_err(&cfg, &[], 21);
    }

    #[test]
    fn inv_22_dedup_overlap_ge_priv() {
        let mut cfg = EngineConfig {
            dedup_overlap_ms: EngineConfig::default().private_trades_overlap_ms,
            ..Default::default()
        };
        assert!(cfg.validate_config_invariants(&[]).is_ok());

        cfg.private_trades_overlap_ms = cfg.dedup_overlap_ms + 1;
        assert_inv_err(&cfg, &[], 22);
    }

    #[test]
    fn inv_23_k_drift_ge_2() {
        let mut cfg = EngineConfig {
            k_drift: 2,
            ..Default::default()
        };
        assert!(cfg.validate_config_invariants(&[]).is_ok());

        cfg.k_drift = 1;
        assert_inv_err(&cfg, &[], 23);
    }

    #[test]
    fn inv_24_drift_blind_ge_reconcile() {
        let mut cfg = EngineConfig {
            max_drift_blind_secs: 30,
            reconcile_interval_secs: 30,
            ..Default::default()
        };
        assert!(cfg.validate_config_invariants(&[]).is_ok());

        cfg.reconcile_interval_secs = 31;
        assert_inv_err(&cfg, &[], 24);
    }

    #[test]
    fn inv_25_k_drift_spacing_lt_blind() {
        let mut cfg = EngineConfig {
            max_drift_blind_secs: 30,
            drift_grace_ms: 5_000,
            k_drift: 6, // (6 - 1) * 5_000 = 25_000 < 30_000
            ..Default::default()
        };
        assert!(cfg.validate_config_invariants(&[]).is_ok());

        cfg.k_drift = 7; // (7 - 1) * 5_000 = 30_000 == 30_000 (not strict <)
        assert_inv_err(&cfg, &[], 25);
    }

    #[test]
    fn inv_26_client_shutdown_timeouts() {
        let mut cfg = EngineConfig {
            client_connect_timeout_ms: 4_000,
            client_request_timeout_ms: 4_000,
            shutdown_cancel_timeout_secs: 5,
            ..Default::default()
        };
        assert!(cfg.validate_config_invariants(&[]).is_ok());

        cfg.client_connect_timeout_ms = 4_001;
        assert_inv_err(&cfg, &[], 26);

        let cfg2 = EngineConfig {
            client_request_timeout_ms: 10_000,
            shutdown_cancel_timeout_secs: 10,
            ..Default::default()
        };
        assert_inv_err(&cfg2, &[], 26);
    }

    #[test]
    fn inv_27_req_timeout_lt_reconcile() {
        let mut cfg = EngineConfig {
            shutdown_cancel_timeout_secs: 20,
            client_request_timeout_ms: 14_999,
            reconcile_timeout_ms: 15_000,
            ..Default::default()
        };
        assert!(cfg.validate_config_invariants(&[]).is_ok());

        cfg.client_request_timeout_ms = 15_000;
        assert_inv_err(&cfg, &[], 27);
    }

    #[test]
    fn inv_28_ram_budget_le_320_mib() {
        let mut cfg = EngineConfig {
            max_markout_samples_per_pair: 232_500,
            ..Default::default()
        };
        // 16 * ((108_001 + 232_500) * 24 + 100_000 * 128) = 335_552_384 > 335_544_320
        assert!(cfg.ram_budget_bytes().unwrap() > MAX_RAM_BUDGET_BYTES);
        assert_inv_err(&cfg, &[], 28);

        cfg.max_markout_samples_per_pair = 232_479;
        // 16 * ((108_001 + 232_479) * 24 + 100_000 * 128) = 335_544_320 exact
        assert_eq!(cfg.ram_budget_bytes(), Ok(MAX_RAM_BUDGET_BYTES));
        assert!(cfg.validate_config_invariants(&[]).is_ok());
    }

    #[test]
    fn inv_29_homogeneous_quote_currency() {
        let cfg = EngineConfig::default();
        assert!(
            cfg.validate_config_invariants(&[feed(SA_1, "AAA-BBB"), feed(SA_2, "CCC-BBB")])
                .is_ok()
        );
        assert_inv_err(&cfg, &[feed(SA_1, "AAA-BBB"), feed(SA_2, "CCC-DDD")], 29);
    }

    #[test]
    fn inv_30_unique_subaccount_symbol_and_base() {
        let cfg = EngineConfig::default();
        // Same symbol across two DISTINCT sub-accounts is valid.
        assert!(
            cfg.validate_config_invariants(&[feed(SA_1, "AAA-BBB"), feed(SA_2, "AAA-BBB")])
                .is_ok()
        );
        // Same (sub_account_id, symbol) is rejected by invariant (30).
        assert_inv_err(&cfg, &[feed(SA_1, "AAA-BBB"), feed(SA_1, "AAA-BBB")], 30);
    }
}
