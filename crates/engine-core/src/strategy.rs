//! Signal composite cross-asset, mode dégradé avec précédence `reduce_only`,
//! double garde spread exacte, modèle AS/VR, plancher continu `REQ-STR-004`,
//! bouclier asymétrique Palier 1/2 (avec bascule de signe pendant cooldown),
//! anti-churn défensif et rétroaction post-fill / saut local (`REQ-STR-001..011`).
//!
//! Zéro `unsafe`, zéro `.unwrap()`/`.expect()`/`panic!()`/`slice[i]` hors tests.

use std::cmp::Ordering;

use domain::{FixedDecimal, PairRules, RoundingMode};

use crate::config::{EngineConfig, SignalMode, StaleLeaderAction, ZeroWeightsPolicy};
use crate::exec_record::{ExecOrderSide, PairRoleState};
use crate::signed_decimal::SignedDecimal;

/// Entrée par leader `j` pour le calcul du signal composite `alpha_i(t)`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct LeaderSignalInput {
    pub weight: f64,
    pub is_stale_or_invalid: bool,
    pub return_h_sig_bps: f64,
    pub sigma_1s_bps: f64,
    pub sigma_warmed_up: bool,
}

/// Résultat du calcul du signal composite cross-asset et du mode dégradé (`REQ-STR-001`, `REQ-STR-002`).
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum AlphaEvalOutcome {
    /// `alpha_i`, `sigma_i` ou `sigma_j` non fini -> annulation bilatérale immédiate + skip cycle.
    NonFiniteCancelBoth,
    /// `Pause` actif hors contexte `reduce_only` -> annulation bilatérale sur place (zéro transition directe `Quoting -> SensorOnly`).
    PausedCancelBoth {
        reason: &'static str,
        stale_weight_sum: f64,
    },
    /// `CancelBoth` explicite sur leader stale.
    StaleCancelBoth { stale_weight_sum: f64 },
    /// Signal valide (éventuellement en mode dégradé élargi `extra_degraded_widen_bps > 0`).
    Ready {
        alpha_bps: f64,
        stale_weight_sum: f64,
        degraded_active: bool,
        degraded_widen_bps: f64,
        /// En contexte `reduce_only` sous mode dégradé : seul le côté réducteur est élargi défensivement.
        reduce_only_precedence_applied: bool,
    },
}

/// Calcule `alpha_i(t) = sum_{j != i} w_{j->i} * s_j(t)` et résout le mode dégradé
/// (`REQ-STR-001`, `REQ-STR-002`, harmonisé avec `REQ-ROL-003`).
#[allow(clippy::too_many_arguments)]
pub fn compute_composite_alpha(
    leaders: &[LeaderSignalInput],
    sigma_i_bps: f64,
    sigma_i_warmed_up: bool,
    has_active_lead: bool,
    role_state: PairRoleState,
    reduce_only: bool,
    cfg: &EngineConfig,
) -> AlphaEvalOutcome {
    if !sigma_i_bps.is_finite()
        || (cfg.signal_mode == SignalMode::VolScaledZScore && sigma_i_bps <= 0.0)
    {
        return AlphaEvalOutcome::NonFiniteCancelBoth;
    }

    let mut alpha = 0.0_f64;
    let mut stale_weight_sum = 0.0_f64;
    let h_ratio = (cfg.h_sig_ms as f64) / 1_000.0;
    let h_sqrt = h_ratio.sqrt();
    if !h_sqrt.is_finite() || h_sqrt <= 0.0 {
        return AlphaEvalOutcome::NonFiniteCancelBoth;
    }

    for leader in leaders {
        if !leader.weight.is_finite() {
            return AlphaEvalOutcome::NonFiniteCancelBoth;
        }
        if leader.weight <= 0.0 {
            continue;
        }
        if leader.is_stale_or_invalid {
            stale_weight_sum += leader.weight;
            // s_j(t) = 0 sans renormalisation
            continue;
        }
        if !leader.return_h_sig_bps.is_finite() || !leader.sigma_1s_bps.is_finite() {
            return AlphaEvalOutcome::NonFiniteCancelBoth;
        }

        let s_j = match cfg.signal_mode {
            SignalMode::DirectBps => leader.return_h_sig_bps.clamp(-cfg.s_max_bps, cfg.s_max_bps),
            SignalMode::VolScaledZScore => {
                if !leader.sigma_warmed_up || !sigma_i_warmed_up {
                    0.0
                } else {
                    let denom = leader.sigma_1s_bps.max(cfg.sigma_floor_bps) * h_sqrt;
                    if !denom.is_finite() || denom <= 0.0 {
                        return AlphaEvalOutcome::NonFiniteCancelBoth;
                    }
                    let scaled = (leader.return_h_sig_bps / denom) * sigma_i_bps;
                    if !scaled.is_finite() {
                        return AlphaEvalOutcome::NonFiniteCancelBoth;
                    }
                    scaled.clamp(-cfg.s_max_bps, cfg.s_max_bps)
                }
            }
        };

        if !s_j.is_finite() {
            return AlphaEvalOutcome::NonFiniteCancelBoth;
        }
        alpha += leader.weight * s_j;
        if !alpha.is_finite() {
            return AlphaEvalOutcome::NonFiniteCancelBoth;
        }
    }

    if !alpha.is_finite() || !stale_weight_sum.is_finite() {
        return AlphaEvalOutcome::NonFiniteCancelBoth;
    }

    let leader_stale_degraded = stale_weight_sum >= cfg.leader_stale_weight_cap;
    let zero_weights_pause =
        !has_active_lead && cfg.zero_weights_policy == ZeroWeightsPolicy::Pause;
    let is_reduce_only_ctx = role_state == PairRoleState::Draining || reduce_only;

    if zero_weights_pause {
        if is_reduce_only_ctx {
            return AlphaEvalOutcome::Ready {
                alpha_bps: alpha,
                stale_weight_sum,
                degraded_active: true,
                degraded_widen_bps: cfg.stale_leader_widen_bps,
                reduce_only_precedence_applied: true,
            };
        }
        return AlphaEvalOutcome::PausedCancelBoth {
            reason: "no_active_lead_pause",
            stale_weight_sum,
        };
    }

    if leader_stale_degraded {
        match cfg.stale_leader_action {
            StaleLeaderAction::Widen => {
                return AlphaEvalOutcome::Ready {
                    alpha_bps: alpha,
                    stale_weight_sum,
                    degraded_active: true,
                    degraded_widen_bps: cfg.stale_leader_widen_bps,
                    reduce_only_precedence_applied: is_reduce_only_ctx,
                };
            }
            StaleLeaderAction::CancelBoth => {
                return AlphaEvalOutcome::StaleCancelBoth { stale_weight_sum };
            }
            StaleLeaderAction::Pause => {
                if is_reduce_only_ctx {
                    return AlphaEvalOutcome::Ready {
                        alpha_bps: alpha,
                        stale_weight_sum,
                        degraded_active: true,
                        degraded_widen_bps: cfg.stale_leader_widen_bps,
                        reduce_only_precedence_applied: true,
                    };
                }
                return AlphaEvalOutcome::PausedCancelBoth {
                    reason: "stale_leader_pause",
                    stale_weight_sum,
                };
            }
        }
    }

    AlphaEvalOutcome::Ready {
        alpha_bps: alpha,
        stale_weight_sum,
        degraded_active: false,
        degraded_widen_bps: 0.0,
        reduce_only_precedence_applied: false,
    }
}

/// Résultat validé de la double garde spread exacte (`REQ-STR-003`).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct SpreadGuardOk {
    pub mid: FixedDecimal,
    pub spread: FixedDecimal,
    pub spread_ticks: u64,
    pub spread_bps: f64,
}

/// Vérifie exactement `spread_ticks > min_spread_ticks && spread_bps >= spread_floor_bps` (`REQ-STR-003`).
pub fn check_spread_guard(
    best_bid: FixedDecimal,
    best_ask: FixedDecimal,
    rules: &PairRules,
    cfg: &EngineConfig,
) -> Option<SpreadGuardOk> {
    if rules.validate().is_err() || best_bid.is_zero() || best_ask <= best_bid {
        return None;
    }
    let spread = best_ask.checked_sub(best_bid).ok()?;
    if spread.is_zero() {
        return None;
    }

    // Comparaison exacte `spread > min_spread_ticks * price_step` via U256 (`cmp_mul`).
    let min_ticks_dec = FixedDecimal::from_parts(u128::from(cfg.min_spread_ticks), 0).ok()?;
    let ticks_gt_min = min_ticks_dec
        .cmp_mul(rules.price_step, spread)
        .is_ok_and(|ord| ord == Ordering::Less);
    if !ticks_gt_min {
        return None;
    }

    let spread_ticks_dec = spread
        .checked_div(rules.price_step, 0, RoundingMode::Floor)
        .ok()?;
    let spread_ticks = u64::try_from(spread_ticks_dec.mantissa()).unwrap_or(u64::MAX);
    if spread_ticks <= cfg.min_spread_ticks {
        return None;
    }

    let two = FixedDecimal::from_parts(2, 0).ok()?;
    let mid_scale = best_bid
        .scale()
        .max(best_ask.scale())
        .max(rules.price_step.scale())
        .saturating_add(1)
        .min(domain::MAX_DECIMAL_SCALE);
    let mid = best_bid
        .checked_add(best_ask)
        .ok()?
        .checked_div(two, mid_scale, RoundingMode::Floor)
        .ok()?;
    if mid.is_zero() {
        return None;
    }

    let spread_f = spread.to_f64_approx();
    let mid_f = mid.to_f64_approx();
    if !spread_f.is_finite() || !mid_f.is_finite() || mid_f <= 0.0 {
        return None;
    }
    let spread_bps = (spread_f / mid_f) * 10_000.0;
    if !spread_bps.is_finite() || spread_bps < cfg.spread_floor_bps {
        return None;
    }

    Some(SpreadGuardOk {
        mid,
        spread,
        spread_ticks,
        spread_bps,
    })
}

/// Suivi monotone de l'âge d'inventaire `age_inv_s` (`REQ-STR-005`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct InventoryAgeTracker {
    non_flat_since_mono_us: Option<u64>,
    active_sign: i8,
}

impl InventoryAgeTracker {
    /// Met à jour l'âge d'inventaire : monotone sur réduction partielle, remis à `0`
    /// uniquement à l'état plat (`<= q_flat_epsilon` / `DustBelowMinOrder`) ou changement de signe.
    pub fn update(
        &mut self,
        inv_base_signed: SignedDecimal,
        is_flat_or_dust: bool,
        now_mono_us: u64,
    ) {
        if is_flat_or_dust || inv_base_signed.is_zero() {
            self.non_flat_since_mono_us = None;
            self.active_sign = 0;
            return;
        }
        let sign: i8 = if inv_base_signed.is_negative() { -1 } else { 1 };
        if self.active_sign != sign {
            self.active_sign = sign;
            self.non_flat_since_mono_us = Some(now_mono_us);
        } else {
            self.non_flat_since_mono_us.get_or_insert(now_mono_us);
        }
    }

    /// Retourne `age_inv_s >= 0.0`.
    pub fn age_inv_s(&self, now_mono_us: u64) -> f64 {
        match self.non_flat_since_mono_us {
            Some(since) => (now_mono_us.saturating_sub(since) as f64) / 1_000_000.0,
            None => 0.0,
        }
    }
}

/// Sortie du modèle AS/VR + demi-spread adaptatif (`REQ-STR-004..006`).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ReservationQuoteBps {
    pub alpha_shift_bps: f64,
    pub inv_skew_bps: f64,
    pub vr_factor: f64,
    pub tau_eff_s: f64,
    pub r_bps: f64,
    pub hs_bps: f64,
    pub target_bid_bps: f64,
    pub target_ask_bps: f64,
}

/// Calcule le prix de réservation AS/VR, `hs_bps` adaptatif et le plancher continu `REQ-STR-004`.
#[allow(clippy::too_many_arguments)]
pub fn compute_reservation_and_offsets_bps(
    alpha_bps: f64,
    sigma_i_bps: f64,
    vr_60s: f64,
    inv_quote_signed: SignedDecimal,
    age_inv_s: f64,
    shield_bid_extra_bps: f64,
    shield_ask_extra_bps: f64,
    cfg: &EngineConfig,
) -> Option<ReservationQuoteBps> {
    if !alpha_bps.is_finite()
        || !sigma_i_bps.is_finite()
        || !age_inv_s.is_finite()
        || !shield_bid_extra_bps.is_finite()
        || !shield_ask_extra_bps.is_finite()
    {
        return None;
    }

    let sigma = sigma_i_bps.clamp(cfg.sigma_floor_bps, cfg.sigma_max_bps);
    let alpha_shift_bps =
        (cfg.k_alpha * alpha_bps).clamp(-cfg.max_alpha_shift_bps, cfg.max_alpha_shift_bps);

    let max_inv_f = cfg.max_abs_inventory_quote.to_f64_approx();
    if !max_inv_f.is_finite() || max_inv_f <= 0.0 {
        return None;
    }
    let inv_f = inv_quote_signed.to_f64_approx();
    if !inv_f.is_finite() {
        return None;
    }
    let q_norm = (inv_f / max_inv_f).clamp(-1.0, 1.0);

    let vr_factor = if vr_60s.is_finite() {
        vr_60s.clamp(1.0, cfg.vr_factor_max)
    } else {
        1.0
    };
    let age_ratio = (age_inv_s / (cfg.t_inv_soft_s.max(1) as f64)).max(0.0);
    let tau_eff_s =
        (cfg.tau_eff_max_s as f64).min((cfg.t_inv_base_s as f64) * vr_factor * (1.0 + age_ratio));

    let inv_skew_bps = (q_norm * cfg.gamma_inv * sigma * sigma * tau_eff_s)
        .clamp(-cfg.max_inv_skew_bps, cfg.max_inv_skew_bps);
    let r_bps = alpha_shift_bps - inv_skew_bps;

    let vol_term = cfg.hs_vol_k * sigma * (tau_eff_s / (cfg.tau_ref_s.max(1) as f64)).sqrt();
    let hs_bps = (cfg.half_spread_base_bps + vol_term)
        .clamp(cfg.half_spread_min_bps, cfg.half_spread_max_bps);

    let (target_bid_bps, target_ask_bps) = apply_continuous_half_spread_floor(
        r_bps,
        hs_bps,
        shield_bid_extra_bps.max(0.0),
        shield_ask_extra_bps.max(0.0),
        cfg.half_spread_min_bps,
    )?;

    if !r_bps.is_finite() || !hs_bps.is_finite() || !tau_eff_s.is_finite() {
        return None;
    }

    Some(ReservationQuoteBps {
        alpha_shift_bps,
        inv_skew_bps,
        vr_factor,
        tau_eff_s,
        r_bps,
        hs_bps,
        target_bid_bps,
        target_ask_bps,
    })
}

/// Plancher continu de demi-spread contre BBO compressé (`REQ-STR-004`).
#[inline]
pub fn apply_continuous_half_spread_floor(
    r_bps: f64,
    hs_bps: f64,
    shield_bid_extra_bps: f64,
    shield_ask_extra_bps: f64,
    half_spread_min_bps: f64,
) -> Option<(f64, f64)> {
    let bid = (r_bps - hs_bps - shield_bid_extra_bps).min(-half_spread_min_bps);
    let ask = (r_bps + hs_bps + shield_ask_extra_bps).max(half_spread_min_bps);
    (bid.is_finite() && ask.is_finite()).then_some((bid, ask))
}

/// État indépendant d'un côté du bouclier asymétrique (`REQ-STR-007`, `REQ-STR-008`).
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct SideShieldState {
    /// `0` = inactif, `1` = Palier 1 (élargissement), `2` = Palier 2 (annulation).
    pub tier: u8,
    pub extra_bps: f64,
    release_since_mono_us: Option<u64>,
}

/// Décision instantanée du bouclier asymétrique pour les deux côtés.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ShieldDecision {
    pub bid_tier: u8,
    pub ask_tier: u8,
    pub bid_extra_bps: f64,
    pub ask_extra_bps: f64,
    pub cancel_bid: bool,
    pub cancel_ask: bool,
}

/// Bouclier asymétrique Palier 1/2 avec timers indépendants et maintien conservatif
/// de l'ancien côté en cas de bascule de signe pendant le cooldown (`REQ-STR-007`, `REQ-STR-008`).
#[derive(Debug, Clone, Copy, Default)]
pub struct AsymmetricShield {
    pub bid: SideShieldState,
    pub ask: SideShieldState,
}

impl AsymmetricShield {
    /// Met à jour les deux côtés du bouclier en fonction de `alpha_bps`.
    pub fn update(
        &mut self,
        alpha_bps: f64,
        now_mono_us: u64,
        cfg: &EngineConfig,
    ) -> ShieldDecision {
        if !alpha_bps.is_finite() {
            self.bid.tier = 2;
            self.bid.release_since_mono_us = None;
            self.ask.tier = 2;
            self.ask.release_since_mono_us = None;
            return ShieldDecision {
                bid_tier: 2,
                ask_tier: 2,
                bid_extra_bps: 0.0,
                ask_extra_bps: 0.0,
                cancel_bid: true,
                cancel_ask: true,
            };
        }

        let abs_alpha = alpha_bps.abs();
        let cooldown_us = cfg.shield_cooldown_ms.saturating_mul(1_000);
        let in_release_zone = abs_alpha <= cfg.alpha_release_bps;
        let expose_ask = alpha_bps > 0.0 && abs_alpha >= cfg.alpha_widen_bps;
        let expose_bid = alpha_bps < 0.0 && abs_alpha >= cfg.alpha_widen_bps;
        let widen_extra = (cfg.shield_widen_base_bps
            + cfg.shield_widen_slope * (abs_alpha - cfg.alpha_widen_bps).max(0.0))
        .min(cfg.max_shield_widen_bps);

        let update_side = |side: &mut SideShieldState, exposed: bool| {
            if exposed {
                side.release_since_mono_us = None;
                if abs_alpha >= cfg.alpha_cancel_bps {
                    side.tier = 2;
                    side.extra_bps = 0.0;
                } else if side.tier < 2 {
                    side.tier = 1;
                    side.extra_bps = side.extra_bps.max(widen_extra);
                }
            } else if side.tier > 0 {
                if in_release_zone {
                    let since = *side.release_since_mono_us.get_or_insert(now_mono_us);
                    if now_mono_us.saturating_sub(since) >= cooldown_us {
                        side.tier = 0;
                        side.extra_bps = 0.0;
                        side.release_since_mono_us = None;
                    }
                } else {
                    // Bascule de signe ou |alpha| > alpha_release_bps :
                    // maintient conservativement la protection de l'ancien côté et réinitialise son cooldown.
                    side.release_since_mono_us = None;
                }
            }
        };

        update_side(&mut self.bid, expose_bid);
        update_side(&mut self.ask, expose_ask);

        ShieldDecision {
            bid_tier: self.bid.tier,
            ask_tier: self.ask.tier,
            bid_extra_bps: if self.bid.tier == 1 {
                self.bid.extra_bps
            } else {
                0.0
            },
            ask_extra_bps: if self.ask.tier == 1 {
                self.ask.extra_bps
            } else {
                0.0
            },
            cancel_bid: self.bid.tier == 2,
            cancel_ask: self.ask.tier == 2,
        }
    }
}

/// Filtre anti-churn (`REQ-STR-010`). Tout mouvement défensif contourne obligatoirement ce filtre.
pub fn should_suppress_requote(
    live_price: FixedDecimal,
    new_price: FixedDecimal,
    price_step: FixedDecimal,
    order_age_ms: u64,
    since_last_pair_requote_ms: u64,
    is_defensive: bool,
    cfg: &EngineConfig,
) -> bool {
    if is_defensive {
        return false;
    }
    if since_last_pair_requote_ms < cfg.min_requote_interval_ms {
        return true;
    }
    let abs_diff = if new_price >= live_price {
        new_price.checked_sub(live_price)
    } else {
        live_price.checked_sub(new_price)
    };
    let Ok(diff) = abs_diff else {
        return false;
    };
    let Ok(min_delta_dec) = FixedDecimal::from_parts(u128::from(cfg.min_requote_delta_ticks), 0)
    else {
        return false;
    };
    let delta_below_threshold = min_delta_dec
        .cmp_mul(price_step, diff)
        .is_ok_and(|o| o == Ordering::Greater);
    delta_below_threshold && order_age_ms < cfg.min_order_lifetime_ms
}

/// Effet courant de rétroaction post-fill / saut local sur un côté (`REQ-STR-011`).
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum PostFillSideEffect {
    None,
    Blocked,
    Widening(f64),
}

/// État de rétroaction post-fill et saut local `(1s OU 5s)` par côté (`REQ-STR-011`).
#[derive(Debug, Clone, Copy, Default)]
pub struct PostFillFeedbackState {
    bid_triggered_mono_us: Option<u64>,
    ask_triggered_mono_us: Option<u64>,
}

impl PostFillFeedbackState {
    /// Réagit à un markout propre rapide (`1 s` ou `5 s`) `< -adverse_fill_bps`.
    pub fn on_own_fill_markout(
        &mut self,
        side: ExecOrderSide,
        horizon_s: u64,
        markout_bps: f64,
        now_mono_us: u64,
        cfg: &EngineConfig,
    ) -> bool {
        if (horizon_s == 1 || horizon_s == 5)
            && markout_bps.is_finite()
            && markout_bps < -cfg.adverse_fill_bps
        {
            match side {
                ExecOrderSide::Buy => self.bid_triggered_mono_us = Some(now_mono_us),
                ExecOrderSide::Sell => self.ask_triggered_mono_us = Some(now_mono_us),
            }
            true
        } else {
            false
        }
    }

    /// Réagit à un saut local `|r_mid_local(1s)| >= local_jump_bps OU |r_mid_local(5s)| >= local_jump_bps`.
    /// Cible les **deux** côtés si `1 s` et `5 s` franchissent le seuil avec des signes opposés.
    /// Retourne `(cancel_bid, cancel_ask)`.
    pub fn on_local_jump(
        &mut self,
        r_1s_bps: Option<f64>,
        r_5s_bps: Option<f64>,
        now_mono_us: u64,
        cfg: &EngineConfig,
    ) -> (bool, bool) {
        let j1_pos = r_1s_bps.is_some_and(|r| r.is_finite() && r >= cfg.local_jump_bps);
        let j1_neg = r_1s_bps.is_some_and(|r| r.is_finite() && r <= -cfg.local_jump_bps);
        let j5_pos = r_5s_bps.is_some_and(|r| r.is_finite() && r >= cfg.local_jump_bps);
        let j5_neg = r_5s_bps.is_some_and(|r| r.is_finite() && r <= -cfg.local_jump_bps);

        let cancel_ask = j1_pos || j5_pos;
        let cancel_bid = j1_neg || j5_neg;

        if cancel_bid {
            self.bid_triggered_mono_us = Some(now_mono_us);
        }
        if cancel_ask {
            self.ask_triggered_mono_us = Some(now_mono_us);
        }
        (cancel_bid, cancel_ask)
    }

    /// Évalue le blocage (`[0, cooldown)`) ou l'élargissement linéaire décroissant (`[cooldown, 2*cooldown)`).
    pub fn side_effect(
        &mut self,
        side: ExecOrderSide,
        now_mono_us: u64,
        cfg: &EngineConfig,
    ) -> PostFillSideEffect {
        let slot = match side {
            ExecOrderSide::Buy => &mut self.bid_triggered_mono_us,
            ExecOrderSide::Sell => &mut self.ask_triggered_mono_us,
        };
        let Some(trig_us) = *slot else {
            return PostFillSideEffect::None;
        };
        let elapsed_ms = now_mono_us.saturating_sub(trig_us) / 1_000;
        let cd = cfg.post_fill_cooldown_ms;
        if elapsed_ms < cd {
            return PostFillSideEffect::Blocked;
        }
        let after_ms = elapsed_ms - cd;
        if after_ms >= cd || cd == 0 {
            *slot = None;
            return PostFillSideEffect::None;
        }
        let factor = (1.0 - (after_ms as f64) / (cd as f64)).clamp(0.0, 1.0);
        let widen = cfg.post_fill_widen_bps * factor;
        if widen.is_finite() && widen > 0.0 {
            PostFillSideEffect::Widening(widen)
        } else {
            PostFillSideEffect::None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pause_and_reduce_only_precedence_plus_non_finite_cancel() {
        let cfg = EngineConfig::default();

        // NaN/Inf dans alpha/sigma -> cancel bilatéral immédiat
        let bad_leader = [LeaderSignalInput {
            weight: 0.5,
            is_stale_or_invalid: false,
            return_h_sig_bps: f64::NAN,
            sigma_1s_bps: 1.0,
            sigma_warmed_up: true,
        }];
        assert_eq!(
            compute_composite_alpha(
                &bad_leader,
                1.0,
                true,
                true,
                PairRoleState::Quoting,
                false,
                &cfg
            ),
            AlphaEvalOutcome::NonFiniteCancelBoth
        );

        // !has_active_lead + Pause : annule les deux côtés en Quoting non reduce_only
        assert!(matches!(
            compute_composite_alpha(&[], 1.0, true, false, PairRoleState::Quoting, false, &cfg),
            AlphaEvalOutcome::PausedCancelBoth { .. }
        ));

        // !has_active_lead + Pause : précédence reduce_only (Quoting && reduce_only == true OU Draining)
        match compute_composite_alpha(&[], 1.0, true, false, PairRoleState::Quoting, true, &cfg) {
            AlphaEvalOutcome::Ready {
                degraded_active,
                degraded_widen_bps,
                reduce_only_precedence_applied,
                ..
            } => {
                assert!(degraded_active);
                assert!(reduce_only_precedence_applied);
                assert_eq!(degraded_widen_bps, cfg.stale_leader_widen_bps);
            }
            other => panic!("expected Ready with reduce_only precedence, got {other:?}"),
        }

        // VolScaledZScore froid -> neutralisation s_j = 0 sans renormalisation
        let mut z_cfg = cfg.clone();
        z_cfg.signal_mode = SignalMode::VolScaledZScore;
        let cold_leader = [LeaderSignalInput {
            weight: 0.8,
            is_stale_or_invalid: false,
            return_h_sig_bps: 10.0,
            sigma_1s_bps: 2.0,
            sigma_warmed_up: false,
        }];
        match compute_composite_alpha(
            &cold_leader,
            1.0,
            true,
            true,
            PairRoleState::Quoting,
            false,
            &z_cfg,
        ) {
            AlphaEvalOutcome::Ready { alpha_bps, .. } => assert_eq!(alpha_bps, 0.0),
            other => panic!("expected neutral cold alpha, got {other:?}"),
        }
    }

    #[test]
    fn continuous_half_spread_floor_shield_sign_flip_and_anti_churn() {
        let cfg = EngineConfig::default(); // hs_min=2.0, widen=2.0, cancel=5.0, release=1.0, cooldown=1500ms

        // Plancher continu REQ-STR-004 : même avec r_bps positif fort, ask >= +2.0 et bid <= -2.0
        let (bid_bps, ask_bps) =
            apply_continuous_half_spread_floor(5.0, 2.0, 0.0, 0.0, 2.0).unwrap();
        assert_eq!(bid_bps, -2.0);
        assert_eq!(ask_bps, 7.0);

        // Bouclier Palier 2 sur ask (+6.0), début cooldown, puis bascule brutale à -6.0 pendant cooldown
        let mut shield = AsymmetricShield::default();
        let d1 = shield.update(6.0, 0, &cfg);
        assert!(d1.cancel_ask && !d1.cancel_bid);

        let d2 = shield.update(0.5, 500_000, &cfg);
        assert!(d2.cancel_ask && !d2.cancel_bid);

        // Bascule de signe à t=1000 ms (cooldown non expiré) : bid annulé ET ask reste protégé
        let d3 = shield.update(-6.0, 1_000_000, &cfg);
        assert!(d3.cancel_bid && d3.cancel_ask);

        // Retour dans la zone release : les deux restent protégés pendant 1500 ms
        let d4 = shield.update(0.2, 2_000_000, &cfg);
        assert!(d4.cancel_bid && d4.cancel_ask);

        // Après 1500 ms continus dans zone release : relâchement des deux côtés
        let d5 = shield.update(0.2, 3_600_000, &cfg);
        assert!(!d5.cancel_bid && !d5.cancel_ask);

        // Anti-churn : supprime mouvement non défensif petit et jeune, contourné si défensif
        let p1 = FixedDecimal::parse("100.00").unwrap();
        let p2 = FixedDecimal::parse("100.01").unwrap();
        let step = FixedDecimal::parse("0.01").unwrap();
        assert!(should_suppress_requote(p1, p2, step, 500, 500, false, &cfg));
        assert!(!should_suppress_requote(p1, p2, step, 500, 500, true, &cfg));
    }

    #[test]
    fn post_fill_and_local_jump_opposite_signs_target_both_sides() {
        let cfg = EngineConfig::default(); // local_jump_bps=4.0, cooldown=3000ms, widen=1.5
        let mut fb = PostFillFeedbackState::default();

        // Signes opposés dépassant local_jump_bps -> les DEUX côtés annulés
        let (cb, ca) = fb.on_local_jump(Some(5.0), Some(-5.0), 1_000_000, &cfg);
        assert!(cb && ca);
        assert_eq!(
            fb.side_effect(ExecOrderSide::Buy, 2_000_000, &cfg),
            PostFillSideEffect::Blocked
        );
        assert_eq!(
            fb.side_effect(ExecOrderSide::Sell, 2_000_000, &cfg),
            PostFillSideEffect::Blocked
        );

        // À mi-parcours après cooldown (3000 ms + 1500 ms = 4500 ms) -> widen = 0.75 bps
        match fb.side_effect(ExecOrderSide::Buy, 1_000_000 + 4_500_000, &cfg) {
            PostFillSideEffect::Widening(w) => assert!((w - 0.75).abs() < 1e-9),
            other => panic!("expected Widening(0.75), got {other:?}"),
        }
        // Expiration après 2 * cooldown (6000 ms)
        assert_eq!(
            fb.side_effect(ExecOrderSide::Buy, 1_000_000 + 6_000_000, &cfg),
            PostFillSideEffect::None
        );

        // Fill propre adverse < -adverse_fill_bps (-2.0) à 1 s cible uniquement son côté
        assert!(fb.on_own_fill_markout(ExecOrderSide::Sell, 1, -2.5, 10_000_000, &cfg));
        assert_eq!(
            fb.side_effect(ExecOrderSide::Sell, 10_500_000, &cfg),
            PostFillSideEffect::Blocked
        );
        assert_eq!(
            fb.side_effect(ExecOrderSide::Buy, 10_500_000, &cfg),
            PostFillSideEffect::None
        );
    }

    #[test]
    fn stale_leader_actions_vol_scaled_sigma_guard_spread_guard_and_inventory_age() {
        use domain::PairStatus;

        let mut cfg = EngineConfig::default(); // leader_stale_weight_cap = 0.50
        let stale_leaders = [LeaderSignalInput {
            weight: 0.6,
            is_stale_or_invalid: true,
            return_h_sig_bps: 10.0,
            sigma_1s_bps: 1.0,
            sigma_warmed_up: true,
        }];

        // StaleLeaderAction::Widen
        cfg.stale_leader_action = StaleLeaderAction::Widen;
        match compute_composite_alpha(
            &stale_leaders,
            1.0,
            true,
            true,
            PairRoleState::Quoting,
            false,
            &cfg,
        ) {
            AlphaEvalOutcome::Ready {
                degraded_active,
                degraded_widen_bps,
                reduce_only_precedence_applied,
                ..
            } => {
                assert!(degraded_active);
                assert_eq!(degraded_widen_bps, cfg.stale_leader_widen_bps);
                assert!(!reduce_only_precedence_applied);
            }
            other => panic!("expected Ready(Widen), got {other:?}"),
        }

        // StaleLeaderAction::CancelBoth
        cfg.stale_leader_action = StaleLeaderAction::CancelBoth;
        assert!(matches!(
            compute_composite_alpha(
                &stale_leaders,
                1.0,
                true,
                true,
                PairRoleState::Quoting,
                false,
                &cfg
            ),
            AlphaEvalOutcome::StaleCancelBoth { .. }
        ));

        // StaleLeaderAction::Pause en Quoting -> PausedCancelBoth ; en Draining -> précédence reduce_only (Ready + Widen)
        cfg.stale_leader_action = StaleLeaderAction::Pause;
        assert!(matches!(
            compute_composite_alpha(
                &stale_leaders,
                1.0,
                true,
                true,
                PairRoleState::Quoting,
                false,
                &cfg
            ),
            AlphaEvalOutcome::PausedCancelBoth {
                reason: "stale_leader_pause",
                ..
            }
        ));
        match compute_composite_alpha(
            &stale_leaders,
            1.0,
            true,
            true,
            PairRoleState::Draining,
            false,
            &cfg,
        ) {
            AlphaEvalOutcome::Ready {
                degraded_active,
                degraded_widen_bps,
                reduce_only_precedence_applied,
                ..
            } => {
                assert!(degraded_active);
                assert!(reduce_only_precedence_applied);
                assert_eq!(degraded_widen_bps, cfg.stale_leader_widen_bps);
            }
            other => panic!("expected Ready with Draining precedence, got {other:?}"),
        }

        // VolScaledZScore avec sigma_i_bps <= 0.0 -> NonFiniteCancelBoth (jamais d'inversion de signe)
        cfg.signal_mode = SignalMode::VolScaledZScore;
        let active_leader = [LeaderSignalInput {
            weight: 0.5,
            is_stale_or_invalid: false,
            return_h_sig_bps: 5.0,
            sigma_1s_bps: 1.0,
            sigma_warmed_up: true,
        }];
        for bad_sigma in [0.0, -0.5, f64::NAN, f64::INFINITY] {
            assert_eq!(
                compute_composite_alpha(
                    &active_leader,
                    bad_sigma,
                    true,
                    true,
                    PairRoleState::Quoting,
                    false,
                    &cfg
                ),
                AlphaEvalOutcome::NonFiniteCancelBoth
            );
        }

        // check_spread_guard (double garde exacte)
        let rules = PairRules::new(
            domain::TradingPair::parse("AAA-QQQ").unwrap(),
            FixedDecimal::parse("0.01").unwrap(),
            FixedDecimal::parse("0.01").unwrap(),
            FixedDecimal::parse("0.01").unwrap(),
            FixedDecimal::parse("0.01").unwrap(),
            FixedDecimal::parse("0.1").unwrap(),
            PairStatus::Active,
        )
        .unwrap();
        let spread_cfg = EngineConfig::default(); // min_spread_ticks = 1, spread_floor_bps = 2.0
        // spread = 1 tick == min_spread_ticks -> None
        assert!(
            check_spread_guard(
                FixedDecimal::parse("100.00").unwrap(),
                FixedDecimal::parse("100.01").unwrap(),
                &rules,
                &spread_cfg
            )
            .is_none()
        );
        // spread = 2 ticks = 0.02 / 100.01 ~= 1.9998 bps < 2.0 -> None
        assert!(
            check_spread_guard(
                FixedDecimal::parse("100.00").unwrap(),
                FixedDecimal::parse("100.02").unwrap(),
                &rules,
                &spread_cfg
            )
            .is_none()
        );
        // spread = 3 ticks = 0.03 / 100.015 ~= 2.999 bps >= 2.0 -> Some
        let ok = check_spread_guard(
            FixedDecimal::parse("100.00").unwrap(),
            FixedDecimal::parse("100.03").unwrap(),
            &rules,
            &spread_cfg,
        )
        .unwrap();
        assert_eq!(ok.spread_ticks, 3);
        assert_eq!(ok.spread, FixedDecimal::parse("0.03").unwrap());
        assert_eq!(ok.mid, FixedDecimal::parse("100.015").unwrap());
        // Carnet dégénéré
        assert!(
            check_spread_guard(
                FixedDecimal::parse("100.05").unwrap(),
                FixedDecimal::parse("100.00").unwrap(),
                &rules,
                &spread_cfg
            )
            .is_none()
        );

        // InventoryAgeTracker : monotone sur réduction partielle, reset à plat/dust ou bascule de signe
        let mut age = InventoryAgeTracker::default();
        assert_eq!(age.age_inv_s(1_000_000), 0.0);
        age.update(SignedDecimal::parse("1.0").unwrap(), false, 1_000_000);
        assert!((age.age_inv_s(4_000_000) - 3.0).abs() < 1e-9);
        // Réduction partielle -> âge reste monotone
        age.update(SignedDecimal::parse("0.5").unwrap(), false, 4_000_000);
        assert!((age.age_inv_s(6_000_000) - 5.0).abs() < 1e-9);
        // Bascule de signe -> reset à 0
        age.update(SignedDecimal::parse("-0.2").unwrap(), false, 6_000_000);
        assert_eq!(age.age_inv_s(6_000_000), 0.0);
        assert!((age.age_inv_s(8_000_000) - 2.0).abs() < 1e-9);
        // Dust -> reset à 0
        age.update(SignedDecimal::parse("-0.01").unwrap(), true, 8_000_000);
        assert_eq!(age.age_inv_s(10_000_000), 0.0);
    }
}
