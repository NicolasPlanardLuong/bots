//! Contrôles de risque exacts `REQ-RSK-001..011` :
//! WAP conservateur en `SignedDecimal`, plafonds d'exposition pire cas (double-quantum `V1+V2`,
//! no-short `baseline_base`, exemption `reduce_only`, `shadow_sell`), `DustBelowMinOrder`,
//! `KillSwitch`, `RttBreaker`, validation BBO robuste + `K_book_ok`, `drift_base`/`drift_quote`
//! scindés avec `FixedDecimal::cmp_mul` fail-closed, et réserves locales monotones `(a)-(d)`.
//!
//! Zéro `unsafe`, zéro float monétaire, zéro `.unwrap()`/`.expect()`/`panic!()`/`slice[i]` hors tests.

use std::cmp::Ordering;
use std::collections::VecDeque;

use domain::{DomainError, FixedDecimal, PairRules, RoundingMode, TradingPair};

use crate::config::EngineConfig;
use crate::exec_record::{ExecOrderSide, PairRoleState};
use crate::signed_decimal::{SignedDecimal, SignedRoundingMode};

/// Échelle décimale interne des calculs WAP conservateurs (`<= 28`).
const WAP_SCALE: u8 = 18;

/// Suivi WAP conservateur en `SignedDecimal` (`REQ-RSK-001`).
/// Arrondi `FloorNegInf` sur PnL réalisé/latent, `CeilPosInf` sur base de coût et frais.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WapTracker {
    pub inv_base: SignedDecimal,
    pub avg_cost_quote: SignedDecimal,
    pub total_cost_quote: SignedDecimal,
    pub realized_pnl_quote: SignedDecimal,
    pub cumulative_fees_quote: FixedDecimal,
    pub cumulative_fees_base: FixedDecimal,
}

impl Default for WapTracker {
    fn default() -> Self {
        Self {
            inv_base: SignedDecimal::ZERO,
            avg_cost_quote: SignedDecimal::ZERO,
            total_cost_quote: SignedDecimal::ZERO,
            realized_pnl_quote: SignedDecimal::ZERO,
            cumulative_fees_quote: FixedDecimal::ZERO,
            cumulative_fees_base: FixedDecimal::ZERO,
        }
    }
}

impl WapTracker {
    /// Met à jour la position bot et le PnL réalisé conservateur sur un fill confirmé.
    pub fn on_fill(
        &mut self,
        side: ExecOrderSide,
        price: FixedDecimal,
        qty: FixedDecimal,
        fee_quote: Option<FixedDecimal>,
        fee_base: Option<FixedDecimal>,
    ) -> Result<SignedDecimal, DomainError> {
        let fq = fee_quote.unwrap_or(FixedDecimal::ZERO);
        let fb = fee_base.unwrap_or(FixedDecimal::ZERO);
        // Vérification atomique des cumuls de frais avant toute mutation de position/PnL.
        let next_cumulative_fees_quote = self.cumulative_fees_quote.checked_add(fq)?;
        let next_cumulative_fees_base = self.cumulative_fees_base.checked_add(fb)?;
        let fq_signed = SignedDecimal::from_unsigned(fq);
        let price_s = SignedDecimal::from_unsigned(price);

        let (next_inv, next_avg_cost, next_total_cost, realized_gross_delta) = match side {
            ExecOrderSide::Buy => {
                // Base nette ajoutée après éventuel frais base.
                let net_buy_qty = if fb <= qty {
                    qty.checked_sub(fb)?
                } else {
                    // Cas exceptionnel fb > qty : reste signé négatif traité conservativement.
                    return Err(DomainError::Underflow);
                };
                let net_buy_s = SignedDecimal::from_unsigned(net_buy_qty);
                let gross_cost = price.checked_mul_rounded(qty, WAP_SCALE, RoundingMode::Ceil)?;
                let new_inv = self.inv_base.checked_add(net_buy_s)?;

                if self.inv_base.is_negative() {
                    // Clôture partielle ou totale d'un short éventuel (rare, Phase 2 sans short).
                    let close_qty = self.inv_base.abs().min(net_buy_s);
                    let pnl_close = self
                        .avg_cost_quote
                        .checked_sub(price_s)?
                        .checked_mul_rounded(
                            close_qty,
                            WAP_SCALE,
                            SignedRoundingMode::FloorNegInf,
                        )?;
                    let (avg_cost, total_cost) = if new_inv.is_zero() {
                        (SignedDecimal::ZERO, SignedDecimal::ZERO)
                    } else if new_inv.is_negative() {
                        (
                            self.avg_cost_quote,
                            self.avg_cost_quote.checked_mul_rounded(
                                new_inv.abs(),
                                WAP_SCALE,
                                SignedRoundingMode::CeilPosInf,
                            )?,
                        )
                    } else {
                        (
                            price_s,
                            price_s.checked_mul_rounded(
                                new_inv,
                                WAP_SCALE,
                                SignedRoundingMode::CeilPosInf,
                            )?,
                        )
                    };
                    (new_inv, avg_cost, total_cost, pnl_close)
                } else {
                    let new_cost = self
                        .total_cost_quote
                        .checked_add(SignedDecimal::from_unsigned(gross_cost))?;
                    if new_inv.is_zero() {
                        (
                            new_inv,
                            SignedDecimal::ZERO,
                            SignedDecimal::ZERO,
                            new_cost.negate(),
                        )
                    } else {
                        let avg_cost = new_cost.checked_div(
                            new_inv,
                            WAP_SCALE,
                            SignedRoundingMode::CeilPosInf,
                        )?;
                        (new_inv, avg_cost, new_cost, SignedDecimal::ZERO)
                    }
                }
            }
            ExecOrderSide::Sell => {
                let qty_s = SignedDecimal::from_unsigned(qty);
                let fb_s = SignedDecimal::from_unsigned(fb);
                let total_out_s = qty_s.checked_add(fb_s)?;
                let new_inv = self.inv_base.checked_sub(total_out_s)?;

                if self.inv_base.is_positive() {
                    let reduced = self.inv_base.min(qty_s);
                    let fee_base_from_inv = self.inv_base.checked_sub(reduced)?.min(fb_s);
                    let pnl_sale = price_s
                        .checked_sub(self.avg_cost_quote)?
                        .checked_mul_rounded(reduced, WAP_SCALE, SignedRoundingMode::FloorNegInf)?;
                    let fee_base_loss = self
                        .avg_cost_quote
                        .checked_mul_rounded(
                            fee_base_from_inv,
                            WAP_SCALE,
                            SignedRoundingMode::CeilPosInf,
                        )?
                        .negate();
                    let pnl = pnl_sale.checked_add(fee_base_loss)?;

                    let (avg_cost, total_cost) = if new_inv.is_zero() {
                        (SignedDecimal::ZERO, SignedDecimal::ZERO)
                    } else if new_inv.is_positive() {
                        (
                            self.avg_cost_quote,
                            self.avg_cost_quote.checked_mul_rounded(
                                new_inv,
                                WAP_SCALE,
                                SignedRoundingMode::CeilPosInf,
                            )?,
                        )
                    } else {
                        (
                            price_s,
                            price_s.checked_mul_rounded(
                                new_inv.abs(),
                                WAP_SCALE,
                                SignedRoundingMode::CeilPosInf,
                            )?,
                        )
                    };
                    (new_inv, avg_cost, total_cost, pnl)
                } else {
                    let added = price.checked_mul_rounded(qty, WAP_SCALE, RoundingMode::Ceil)?;
                    let new_cost = self
                        .total_cost_quote
                        .checked_add(SignedDecimal::from_unsigned(added))?;
                    let avg_cost = new_cost.checked_div(
                        new_inv.abs(),
                        WAP_SCALE,
                        SignedRoundingMode::CeilPosInf,
                    )?;
                    (new_inv, avg_cost, new_cost, SignedDecimal::ZERO)
                }
            }
        };

        let net_realized_delta = realized_gross_delta.checked_sub(fq_signed)?;
        let next_realized_pnl = self.realized_pnl_quote.checked_add(net_realized_delta)?;
        self.inv_base = next_inv;
        self.avg_cost_quote = next_avg_cost;
        self.total_cost_quote = next_total_cost;
        self.realized_pnl_quote = next_realized_pnl;
        self.cumulative_fees_quote = next_cumulative_fees_quote;
        self.cumulative_fees_base = next_cumulative_fees_base;
        Ok(net_realized_delta)
    }

    /// PnL latent conservateur (`FloorNegInf`) valorisé au dernier `mid` valide.
    pub fn unrealized_pnl_quote(&self, mid: FixedDecimal) -> Result<SignedDecimal, DomainError> {
        if self.inv_base.is_zero() {
            return Ok(SignedDecimal::ZERO);
        }
        let mid_s = SignedDecimal::from_unsigned(mid);
        if self.inv_base.is_positive() {
            mid_s.checked_sub(self.avg_cost_quote)?.checked_mul_rounded(
                self.inv_base,
                WAP_SCALE,
                SignedRoundingMode::FloorNegInf,
            )
        } else {
            self.avg_cost_quote.checked_sub(mid_s)?.checked_mul_rounded(
                self.inv_base.abs(),
                WAP_SCALE,
                SignedRoundingMode::FloorNegInf,
            )
        }
    }

    /// PnL total (`realized + unrealized`) conservateur.
    pub fn total_pnl_quote(&self, mid: FixedDecimal) -> Result<SignedDecimal, DomainError> {
        self.realized_pnl_quote
            .checked_add(self.unrealized_pnl_quote(mid)?)
    }
}

/// État d'exposition d'une paire utilisé pour la vérification pire cas `REQ-RSK-002`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PairExposureInput {
    pub pair: TradingPair,
    pub inv_base_signed: SignedDecimal,
    pub mid: Option<FixedDecimal>,
    pub last_valid_mid: Option<FixedDecimal>,
    /// Somme des `remaining_base` de tous les slots Buy non-`Idle` (`V1+V2` pour `Replace` non clos).
    pub resting_buy_base: FixedDecimal,
    /// Somme des `remaining_base` de tous les slots Sell non-`Idle` (`V1+V2` pour `Replace` non clos).
    pub resting_sell_base: FixedDecimal,
    /// Prix maximal parmi tous les ordres non-`Idle` (`V1.price` et `V2.price` inclus).
    pub max_resting_order_price: Option<FixedDecimal>,
}

/// Résultat exact de la garde d'exposition pré-trade (`REQ-RSK-002`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExposureCheckOutcome {
    Allowed { reduce_only_exempt: bool },
    ShadowSellBlockedZeroInventory,
    Rejected(ExposureRejectReason),
}

/// Motif de blocage d'exposition pré-trade (`REQ-RSK-002`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExposureRejectReason {
    ExceedsOrderNotionalCap,
    WouldSellBaselineBase,
    ExceedsPairInventoryCap,
    ExceedsPortfolioGrossCap,
    MissingPriceReferenceForTargetPair,
    MissingPriceReferenceForOtherPair { pair: TradingPair },
    Overflow,
}

fn conservative_price_for_other_pair(
    p: &PairExposureInput,
) -> Result<Option<FixedDecimal>, ExposureRejectReason> {
    let has_exposure = !p.inv_base_signed.is_zero()
        || !p.resting_buy_base.is_zero()
        || !p.resting_sell_base.is_zero();
    if !has_exposure {
        return Ok(None);
    }
    let mid = p.mid.filter(|v| !v.is_zero());
    let last_valid_mid = p.last_valid_mid.filter(|v| !v.is_zero());
    let max_resting_order_price = p.max_resting_order_price.filter(|v| !v.is_zero());
    let price = match (mid, last_valid_mid, max_resting_order_price) {
        (Some(m), _, Some(rp)) => m.max(rp),
        (Some(m), _, None) => m,
        (None, Some(lm), Some(rp)) => lm.max(rp),
        (None, Some(lm), None) => lm,
        (None, None, Some(rp)) => rp,
        (None, None, None) => {
            return Err(ExposureRejectReason::MissingPriceReferenceForOtherPair {
                pair: p.pair.clone(),
            });
        }
    };
    Ok(Some(price))
}

fn worst_pair_base_qty(
    inv: SignedDecimal,
    resting_buy: FixedDecimal,
    resting_sell: FixedDecimal,
) -> Result<FixedDecimal, DomainError> {
    let buy_side = inv
        .checked_add(SignedDecimal::from_unsigned(resting_buy))?
        .abs()
        .magnitude();
    let sell_side = inv
        .checked_sub(SignedDecimal::from_unsigned(resting_sell))?
        .abs()
        .magnitude();
    Ok(buy_side.max(sell_side))
}

/// Vérifie les plafonds `REQ-RSK-002` `(1)-(4)`, l'exemption anti-deadlock `reduce_only`
/// et l'intention virtuelle `shadow_sell` en `--dry-run`/`--replay`.
///
/// Pour un `replace_order`, `candidate_qty` remplace `v1_replaced_remaining` dans le calcul d'admission
/// (tandis que `resting_*` maintient `V1+V2` dès l'entrée en `PendingReplace`).
#[allow(clippy::too_many_arguments)]
pub fn check_exposure_caps(
    target: &PairExposureInput,
    other_pairs: &[PairExposureInput],
    side: ExecOrderSide,
    candidate_price: FixedDecimal,
    candidate_qty: FixedDecimal,
    v1_replaced_remaining: Option<FixedDecimal>,
    is_shadow_mode: bool,
    cfg: &EngineConfig,
) -> ExposureCheckOutcome {
    // Plafond notionnel d'ordre (toujours vérifié, y compris en reduce_only).
    if !candidate_qty
        .cmp_mul(candidate_price, cfg.max_order_notional_quote)
        .is_ok_and(Ordering::is_le)
    {
        return ExposureCheckOutcome::Rejected(ExposureRejectReason::ExceedsOrderNotionalCap);
    }

    let eff_resting_buy = match (side, v1_replaced_remaining) {
        (ExecOrderSide::Buy, Some(v1_rem)) => match target.resting_buy_base.checked_sub(v1_rem) {
            Ok(v) => v,
            Err(_) => return ExposureCheckOutcome::Rejected(ExposureRejectReason::Overflow),
        },
        _ => target.resting_buy_base,
    };
    let eff_resting_sell = match (side, v1_replaced_remaining) {
        (ExecOrderSide::Sell, Some(v1_rem)) => match target.resting_sell_base.checked_sub(v1_rem) {
            Ok(v) => v,
            Err(_) => return ExposureCheckOutcome::Rejected(ExposureRejectReason::Overflow),
        },
        _ => target.resting_sell_base,
    };

    let (next_buy, next_sell) = match side {
        ExecOrderSide::Buy => match eff_resting_buy.checked_add(candidate_qty) {
            Ok(v) => (v, eff_resting_sell),
            Err(_) => return ExposureCheckOutcome::Rejected(ExposureRejectReason::Overflow),
        },
        ExecOrderSide::Sell => match eff_resting_sell.checked_add(candidate_qty) {
            Ok(v) => (eff_resting_buy, v),
            Err(_) => return ExposureCheckOutcome::Rejected(ExposureRejectReason::Overflow),
        },
    };

    // Règle (1) : interdiction absolue de vendre baseline_base.
    let mut is_strict_reduce_only = false;
    if side == ExecOrderSide::Sell {
        if is_shadow_mode && target.inv_base_signed.is_zero() {
            return ExposureCheckOutcome::ShadowSellBlockedZeroInventory;
        }
        let max_sellable = if target.inv_base_signed.is_positive() {
            target.inv_base_signed.magnitude()
        } else {
            FixedDecimal::ZERO
        };
        if next_sell > max_sellable {
            return ExposureCheckOutcome::Rejected(ExposureRejectReason::WouldSellBaselineBase);
        }
        if target.inv_base_signed.is_positive() && !candidate_qty.is_zero() {
            is_strict_reduce_only = true;
        }
    } else if target.inv_base_signed.is_negative()
        && next_buy <= target.inv_base_signed.magnitude()
        && !candidate_qty.is_zero()
    {
        is_strict_reduce_only = true;
    }

    // Exemption anti-deadlock reduce_only / Draining : exempté des plafonds (3) et (4).
    if is_strict_reduce_only {
        return ExposureCheckOutcome::Allowed {
            reduce_only_exempt: true,
        };
    }

    let Some(target_mid) = target.mid.filter(|v| !v.is_zero()) else {
        return ExposureCheckOutcome::Rejected(
            ExposureRejectReason::MissingPriceReferenceForTargetPair,
        );
    };
    let price_target = match target.max_resting_order_price {
        Some(rp) => target_mid.max(candidate_price).max(rp),
        None => target_mid.max(candidate_price),
    };

    let Ok(worst_target_qty) = worst_pair_base_qty(target.inv_base_signed, next_buy, next_sell)
    else {
        return ExposureCheckOutcome::Rejected(ExposureRejectReason::Overflow);
    };

    // Règle (3) : plafond par paire exact via U256 cmp_mul.
    if !worst_target_qty
        .cmp_mul(price_target, cfg.max_abs_inventory_quote)
        .is_ok_and(Ordering::is_le)
    {
        return ExposureCheckOutcome::Rejected(ExposureRejectReason::ExceedsPairInventoryCap);
    }

    // Règle (4) : plafond portefeuille (fail-closed si une autre paire exposée manque de référence prix).
    let mut gross_quote =
        match worst_target_qty.checked_mul_rounded(price_target, WAP_SCALE, RoundingMode::Ceil) {
            Ok(v) => v,
            Err(_) => return ExposureCheckOutcome::Rejected(ExposureRejectReason::Overflow),
        };

    for other in other_pairs {
        let other_price = match conservative_price_for_other_pair(other) {
            Ok(Some(p)) => p,
            Ok(None) => continue,
            Err(reason) => return ExposureCheckOutcome::Rejected(reason),
        };
        let Ok(worst_other_qty) = worst_pair_base_qty(
            other.inv_base_signed,
            other.resting_buy_base,
            other.resting_sell_base,
        ) else {
            return ExposureCheckOutcome::Rejected(ExposureRejectReason::Overflow);
        };
        let Ok(other_quote) =
            worst_other_qty.checked_mul_rounded(other_price, WAP_SCALE, RoundingMode::Ceil)
        else {
            return ExposureCheckOutcome::Rejected(ExposureRejectReason::Overflow);
        };
        gross_quote = match gross_quote.checked_add(other_quote) {
            Ok(v) => v,
            Err(_) => return ExposureCheckOutcome::Rejected(ExposureRejectReason::Overflow),
        };
    }

    if gross_quote > cfg.max_gross_exposure_quote {
        return ExposureCheckOutcome::Rejected(ExposureRejectReason::ExceedsPortfolioGrossCap);
    }

    ExposureCheckOutcome::Allowed {
        reduce_only_exempt: false,
    }
}

/// Indique si le mode unilatéral `reduce_only` doit être actif (`REQ-RSK-003`).
pub fn is_reduce_only_active(
    inv_quote_abs: FixedDecimal,
    role_state: PairRoleState,
    cfg: &EngineConfig,
) -> bool {
    if role_state == PairRoleState::Draining {
        return true;
    }
    // Fail-closed : si cmp_mul déborde, activer reduce_only.
    !cfg.q_soft_limit_ratio
        .cmp_mul(cfg.max_abs_inventory_quote, inv_quote_abs)
        .is_ok_and(Ordering::is_gt)
}

/// Classification d'un résidu d'inventaire (`REQ-RSK-003`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DustClassification {
    Flat,
    DustBelowMinOrder,
    Reducible { max_qty: FixedDecimal },
}

/// Classifie un résidu `|q|` comme `Flat`, `DustBelowMinOrder` ou `Reducible` (`REQ-RSK-003`).
pub fn classify_dust_below_min_order(
    abs_inv_base: FixedDecimal,
    mid: FixedDecimal,
    price_for_bounds: FixedDecimal,
    rules: &PairRules,
) -> DustClassification {
    if abs_inv_base.is_zero() {
        return DustClassification::Flat;
    }
    if abs_inv_base < rules.min_order_size || abs_inv_base < rules.base_step {
        return DustClassification::DustBelowMinOrder;
    }
    if !rules.min_order_size_quote.is_zero()
        && !abs_inv_base
            .cmp_mul(mid, rules.min_order_size_quote)
            .is_ok_and(Ordering::is_ge)
    {
        return DustClassification::DustBelowMinOrder;
    }
    let Ok(q_floor) = rules.quantize_base_size(abs_inv_base, RoundingMode::Floor) else {
        return DustClassification::DustBelowMinOrder;
    };
    if q_floor.is_zero()
        || rules
            .validate_order_bounds(price_for_bounds, q_floor)
            .is_err()
    {
        return DustClassification::DustBelowMinOrder;
    }
    DustClassification::Reducible { max_qty: q_floor }
}

/// Vérifie la condition de déclenchement du kill-switch global (`REQ-RSK-004`).
#[inline]
pub fn is_kill_switch_triggered(
    total_pnl_quote: SignedDecimal,
    max_daily_loss_quote: FixedDecimal,
) -> bool {
    total_pnl_quote <= SignedDecimal::from_unsigned(max_daily_loss_quote).negate()
}

/// Coupe-circuit latence Wi-Fi / RTT (`REQ-RSK-005`).
#[derive(Debug, Clone)]
pub struct RttBreaker {
    samples: VecDeque<u64>,
    max_samples: usize,
    tripped: bool,
    recover_ok_streak: u32,
}

impl RttBreaker {
    pub fn new(rtt_window_samples: usize) -> Self {
        let cap = rtt_window_samples.max(1);
        Self {
            samples: VecDeque::with_capacity(cap),
            max_samples: cap,
            tripped: false,
            recover_ok_streak: 0,
        }
    }

    pub fn is_tripped(&self) -> bool {
        self.tripped
    }

    pub fn record_rtt_ms(&mut self, rtt_ms: u64, cfg: &EngineConfig) -> bool {
        if self.samples.len() >= self.max_samples {
            self.samples.pop_front();
        }
        self.samples.push_back(rtt_ms);

        if self.tripped {
            if rtt_ms <= cfg.rtt_recover_ms {
                self.recover_ok_streak = self.recover_ok_streak.saturating_add(1);
                if self.recover_ok_streak >= cfg.rtt_recover_ok_count {
                    self.tripped = false;
                    self.recover_ok_streak = 0;
                    // Conserve les `rtt_recover_ok_count` derniers échantillons sains (purge uniquement les pics antérieurs).
                    let keep = (cfg.rtt_recover_ok_count as usize).min(self.samples.len());
                    let drop_count = self.samples.len().saturating_sub(keep);
                    for _ in 0..drop_count {
                        self.samples.pop_front();
                    }
                }
            } else {
                self.recover_ok_streak = 0;
            }
            return self.tripped;
        }

        let p95_ms = self.window_p95_ms();
        if rtt_ms > cfg.rtt_spike_ms || p95_ms > cfg.rtt_window_p95_ms {
            self.tripped = true;
            self.recover_ok_streak = 0;
        }
        self.tripped
    }

    pub fn window_p95_ms(&self) -> u64 {
        if self.samples.is_empty() {
            return 0;
        }
        let mut sorted: Vec<u64> = self.samples.iter().copied().collect();
        sorted.sort_unstable();
        let n = sorted.len();
        let h = 0.95 * ((n - 1) as f64);
        let k = h.floor() as usize;
        let frac = h - (k as f64);
        let lo = sorted.get(k).copied().unwrap_or(0) as f64;
        let hi = sorted.get((k + 1).min(n - 1)).copied().unwrap_or(0) as f64;
        let val = (lo + frac * (hi - lo)).ceil();
        if val.is_finite() && (0.0..18_446_744_073_709_551_616.0).contains(&val) {
            val as u64
        } else {
            u64::MAX
        }
    }
}

/// BBO robuste validé (`max(bids)` / `min(asks)`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ValidatedBbo {
    pub best_bid: FixedDecimal,
    pub best_ask: FixedDecimal,
    pub age_ms: u64,
}

/// Raison de rejet d'un `OrderBook` (`REQ-RSK-006`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BookRejectReason {
    Empty,
    OneSided,
    ZeroPrice,
    CrossedOrLocked,
    Stale,
}

/// Validation robuste d'un `OrderBook` indépendant du tri serveur (`REQ-RSK-006`).
pub fn validate_order_book(
    bids: &[(FixedDecimal, FixedDecimal)],
    asks: &[(FixedDecimal, FixedDecimal)],
    age_ms: u64,
    max_book_age_ms: u64,
) -> Result<ValidatedBbo, BookRejectReason> {
    if bids.is_empty() && asks.is_empty() {
        return Err(BookRejectReason::Empty);
    }
    if bids.is_empty() || asks.is_empty() {
        return Err(BookRejectReason::OneSided);
    }
    if bids.iter().any(|(p, _)| p.is_zero()) || asks.iter().any(|(p, _)| p.is_zero()) {
        return Err(BookRejectReason::ZeroPrice);
    }
    let Some(best_bid) = bids.iter().map(|(p, _)| *p).max() else {
        return Err(BookRejectReason::Empty);
    };
    let Some(best_ask) = asks.iter().map(|(p, _)| *p).min() else {
        return Err(BookRejectReason::Empty);
    };
    if best_bid >= best_ask {
        return Err(BookRejectReason::CrossedOrLocked);
    }
    if age_ms > max_book_age_ms {
        return Err(BookRejectReason::Stale);
    }
    Ok(ValidatedBbo {
        best_bid,
        best_ask,
        age_ms,
    })
}

/// Garde `K_book_ok` sur la fraîcheur et l'intégrité du carnet (`REQ-RSK-006`).
#[derive(Debug, Clone, Copy, Default)]
pub struct BookGuard {
    ok_streak: u32,
    healthy: bool,
}

impl BookGuard {
    pub fn is_healthy(&self) -> bool {
        self.healthy
    }

    pub fn observe(
        &mut self,
        result: &Result<ValidatedBbo, BookRejectReason>,
        k_book_ok: u32,
    ) -> bool {
        if result.is_ok() {
            self.ok_streak = self.ok_streak.saturating_add(1);
            if self.ok_streak >= k_book_ok {
                self.healthy = true;
            }
        } else {
            self.ok_streak = 0;
            self.healthy = false;
        }
        self.healthy
    }
}

/// Résultat exact de tolérance `drift_base` / `drift_quote` (`REQ-RSK-010`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DriftToleranceVerdict {
    InTolerance,
    Exceeded,
    /// Uniquement pour `drift_base` lorsque `|drift_base_i| > tol_base_i` ET `mid_i` absent.
    DeferredMissingMid,
}

/// Évalue la tolérance `drift_base` (scope paire) via `FixedDecimal::cmp_mul` fail-closed (`REQ-RSK-010`).
pub fn check_drift_base_tolerance(
    abs_drift_base: FixedDecimal,
    mid: Option<FixedDecimal>,
    tol_base: FixedDecimal,
    tol_quote: FixedDecimal,
) -> DriftToleranceVerdict {
    // Court-circuit immédiat même si `mid` est absent.
    if abs_drift_base <= tol_base {
        return DriftToleranceVerdict::InTolerance;
    }
    match mid {
        Some(m) if !m.is_zero() => {
            if abs_drift_base
                .cmp_mul(m, tol_quote)
                .is_ok_and(Ordering::is_le)
            {
                DriftToleranceVerdict::InTolerance
            } else {
                // Err(Overflow) => fail-closed : tolérance considérée dépassée.
                DriftToleranceVerdict::Exceeded
            }
        }
        _ => DriftToleranceVerdict::DeferredMissingMid,
    }
}

/// Évalue la tolérance `drift_quote` (scope sub-account) en OR booléen pairwise
/// via `FixedDecimal::cmp_mul` fail-closed (`REQ-RSK-010`).
pub fn check_drift_quote_tolerance(
    abs_drift_quote: FixedDecimal,
    pair_mids_and_tol_base: &[(Option<FixedDecimal>, FixedDecimal)],
    tol_quote: FixedDecimal,
) -> bool {
    if abs_drift_quote <= tol_quote {
        return true;
    }
    for &(mid_opt, tol_base_i) in pair_mids_and_tol_base {
        if let Some(m) = mid_opt
            && !m.is_zero()
            && tol_base_i
                .cmp_mul(m, abs_drift_quote)
                .is_ok_and(Ordering::is_ge)
        {
            return true;
        }
    }
    false
}

/// Décision retournée par `DriftMonitor::evaluate` (`REQ-RSK-010`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DriftCheckDecision {
    Healthy {
        k_drift: u32,
    },
    Suspended {
        placements_suspended: bool,
        blind_expired: bool,
    },
    Confirming {
        k_drift: u32,
        placements_suspended: bool,
    },
    Quarantine {
        k_drift: u32,
    },
}

/// Moniteur anti-course, anti-famine et anti-masquage pour `drift_base` ou `drift_quote` (`REQ-RSK-010`).
#[derive(Debug, Clone, Copy, Default)]
pub struct DriftMonitor {
    pub k_drift: u32,
    pub last_conclusive_mono_us: Option<u64>,
    pub last_confirm_increment_mono_us: Option<u64>,
    pub last_fill_or_filled_terminal_mono_us: Option<u64>,
    pub last_probe_mono_us: Option<u64>,
    pub placements_suspended: bool,
}

impl DriftMonitor {
    /// Initialise avec la référence monotone de départ (`t_baseline`).
    pub fn new(started_mono_us: u64) -> Self {
        Self {
            k_drift: 0,
            last_conclusive_mono_us: Some(started_mono_us),
            last_confirm_increment_mono_us: None,
            last_fill_or_filled_terminal_mono_us: None,
            last_probe_mono_us: None,
            placements_suspended: false,
        }
    }

    /// Signale un fill ou une transition terminale potentiellement remplie (jamais `Rejected` ni `Canceled` 0-fill).
    /// **Ne réinitialise jamais `k_drift` !**
    pub fn on_fill_or_potentially_filled_terminal(&mut self, now_mono_us: u64) {
        self.last_fill_or_filled_terminal_mono_us = Some(now_mono_us);
    }

    /// Indique si une nouvelle sonde de drift est autorisée (espacement `>= drift_grace_ms`).
    pub fn can_probe(&self, now_mono_us: u64, drift_grace_ms: u64) -> bool {
        let grace_us = drift_grace_ms.saturating_mul(1_000);
        self.last_probe_mono_us
            .is_none_or(|prev| now_mono_us.saturating_sub(prev) >= grace_us)
    }

    /// Évalue un contrôle drift en appliquant suspension en vol, grâce post-fill,
    /// `max_drift_blind_secs`, espacement minimal `>= drift_grace_ms` et anti-masquage `K_drift`.
    #[allow(clippy::too_many_arguments)]
    pub fn evaluate(
        &mut self,
        verdict: DriftToleranceVerdict,
        has_order_in_flight: bool,
        has_unconfirmed_terminal: bool,
        pagination_truncated: bool,
        now_mono_us: u64,
        cfg: &EngineConfig,
    ) -> DriftCheckDecision {
        let grace_us = cfg.drift_grace_ms.saturating_mul(1_000);
        let blind_us = cfg.max_drift_blind_secs.saturating_mul(1_000_000);
        let in_post_fill_grace = self
            .last_fill_or_filled_terminal_mono_us
            .is_some_and(|t| now_mono_us.saturating_sub(t) < grace_us);
        let blind_expired = self
            .last_conclusive_mono_us
            .is_some_and(|t| now_mono_us.saturating_sub(t) >= blind_us);

        self.last_probe_mono_us = Some(now_mono_us);

        if has_order_in_flight
            || has_unconfirmed_terminal
            || pagination_truncated
            || in_post_fill_grace
            || verdict == DriftToleranceVerdict::DeferredMissingMid
        {
            if blind_expired || self.k_drift > 0 {
                self.placements_suspended = true;
            }
            return DriftCheckDecision::Suspended {
                placements_suspended: self.placements_suspended,
                blind_expired,
            };
        }

        // Contrôle concluant.
        self.last_conclusive_mono_us = Some(now_mono_us);

        match verdict {
            DriftToleranceVerdict::InTolerance => {
                self.k_drift = 0;
                self.last_confirm_increment_mono_us = None;
                self.placements_suspended = false;
                DriftCheckDecision::Healthy { k_drift: 0 }
            }
            DriftToleranceVerdict::Exceeded => {
                self.placements_suspended = true;
                let spacing_ok = self
                    .last_confirm_increment_mono_us
                    .is_none_or(|prev| now_mono_us.saturating_sub(prev) >= grace_us);
                if spacing_ok {
                    self.k_drift = self.k_drift.saturating_add(1);
                    self.last_confirm_increment_mono_us = Some(now_mono_us);
                }
                if self.k_drift >= cfg.k_drift {
                    DriftCheckDecision::Quarantine {
                        k_drift: self.k_drift,
                    }
                } else {
                    DriftCheckDecision::Confirming {
                        k_drift: self.k_drift,
                        placements_suspended: true,
                    }
                }
            }
            DriftToleranceVerdict::DeferredMissingMid => DriftCheckDecision::Suspended {
                placements_suspended: self.placements_suspended,
                blind_expired,
            },
        }
    }
}

/// Gestionnaire monotone/single-flight des snapshots `balances()` (`REQ-RSK-011`).
#[derive(Debug, Clone, Copy, Default)]
pub struct BalanceSnapshotGate {
    pub last_accepted_t_balance_send_mono_us: Option<u64>,
    pub in_flight: bool,
    pub pending_rerun: bool,
}

impl BalanceSnapshotGate {
    /// Démarre un appel `balances()` ou coalesce une relance si déjà en vol.
    pub fn request_start(&mut self) -> bool {
        if self.in_flight {
            self.pending_rerun = true;
            false
        } else {
            self.in_flight = true;
            true
        }
    }

    /// Tente d'accepter un snapshot `balances()` avec rejet monotone strict `resp_send <= prev`.
    /// Retourne `(accepted, should_rerun)`.
    pub fn finish(&mut self, resp_send_mono_us: u64, succeeded: bool) -> (bool, bool) {
        self.in_flight = false;
        let should_rerun = self.pending_rerun;
        self.pending_rerun = false;

        if !succeeded {
            return (false, should_rerun);
        }
        if self
            .last_accepted_t_balance_send_mono_us
            .is_some_and(|prev| resp_send_mono_us <= prev)
        {
            return (false, should_rerun);
        }
        self.last_accepted_t_balance_send_mono_us = Some(resp_send_mono_us);
        (true, should_rerun)
    }
}

/// Descripteur d'une version d'ordre pour le calcul monotone `local_reservations (a)-(d)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReservationVersion {
    pub side: ExecOrderSide,
    pub price: FixedDecimal,
    pub remaining_base: FixedDecimal,
    pub fee_quote_reserved: FixedDecimal,
    pub t_ack_mono_us: Option<u64>,
}

/// Catégorie exacte de slot pour `local_reservations (a)-(c)` (`REQ-RSK-011`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReservationSlot {
    /// `(a)` toujours inclus sans filtre `t_intent_mono_us`.
    PendingPlace(ReservationVersion),
    /// `(a)` toujours inclus (double-comptage conservateur accepté sur `PendingCancel -> Ambiguous`).
    AmbiguousNonReplace(ReservationVersion),
    /// `(a)` chaque version `V_k` incluse ssi `t_ack` absent ou `>= t_balance_send_mono_us`.
    AmbiguousFromReplace {
        v1: ReservationVersion,
        v2: ReservationVersion,
    },
    /// `(a)` inclus ssi `t_ack` absent ou `>= t_balance_send_mono_us`.
    QuarantinedNonReplace(ReservationVersion),
    /// `(a)` chaque version `V_k` incluse ssi `t_ack` absent ou `>= t_balance_send_mono_us`.
    QuarantinedFromReplace {
        v1: ReservationVersion,
        v2: ReservationVersion,
    },
    /// `(a)` inclus ssi `t_ack` absent ou `>= t_balance_send_mono_us`.
    TerminalUnconfirmed(ReservationVersion),
    /// `(b)` `V1+V2` si `V1.t_ack` absent ou `>= t_bal_send`, sinon `V2` seul.
    PendingReplace {
        v1: ReservationVersion,
        v2: ReservationVersion,
    },
    /// `(c)` inclus ssi `t_ack >= t_balance_send_mono_us`.
    Live(ReservationVersion),
    /// `(c)` inclus ssi `t_ack >= t_balance_send_mono_us`.
    PendingCancel(ReservationVersion),
}

/// Fill exécuté pouvant nécessiter une déduction persistante `(d)` jusqu'au prochain `balances()`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PostSnapshotFill {
    pub side: ExecOrderSide,
    pub fill_price: FixedDecimal,
    pub fill_base: FixedDecimal,
    pub fee_quote: FixedDecimal,
    pub fee_base: FixedDecimal,
    pub order_t_ack_mono_us: Option<u64>,
    pub t_fill_detected_mono_us: u64,
}

/// Réserves locales agrégées (`quote` pour `Buy` + frais quote, `base` pour `Sell` + frais base).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LocalReservations {
    pub quote: FixedDecimal,
    pub base: FixedDecimal,
}

impl Default for LocalReservations {
    fn default() -> Self {
        Self {
            quote: FixedDecimal::ZERO,
            base: FixedDecimal::ZERO,
        }
    }
}

fn add_version_reservation(
    acc: &mut LocalReservations,
    v: &ReservationVersion,
) -> Result<(), DomainError> {
    match v.side {
        ExecOrderSide::Buy => {
            let notional =
                v.remaining_base
                    .checked_mul_rounded(v.price, WAP_SCALE, RoundingMode::Ceil)?;
            acc.quote = acc
                .quote
                .checked_add(notional)?
                .checked_add(v.fee_quote_reserved)?;
        }
        ExecOrderSide::Sell => {
            acc.base = acc.base.checked_add(v.remaining_base)?;
            // Frais quote éventuellement réservé d'avance sur Sell
            acc.quote = acc.quote.checked_add(v.fee_quote_reserved)?;
        }
    }
    Ok(())
}

/// Calcule `local_reservations (a)-(d)` pour un snapshot `balances()` envoyé à `t_balance_send_mono_us` (`REQ-RSK-011`).
pub fn compute_local_reservations(
    t_balance_send_mono_us: u64,
    slots: &[ReservationSlot],
    fills: &[PostSnapshotFill],
) -> Result<LocalReservations, DomainError> {
    let mut acc = LocalReservations::default();
    let absent_or_ge = |t: Option<u64>| t.is_none_or(|ack| ack >= t_balance_send_mono_us);
    let some_ge = |t: Option<u64>| t.is_some_and(|ack| ack >= t_balance_send_mono_us);

    for slot in slots {
        match slot {
            // (a)
            ReservationSlot::PendingPlace(v) | ReservationSlot::AmbiguousNonReplace(v) => {
                add_version_reservation(&mut acc, v)?;
            }
            ReservationSlot::AmbiguousFromReplace { v1, v2 }
            | ReservationSlot::QuarantinedFromReplace { v1, v2 } => {
                if absent_or_ge(v1.t_ack_mono_us) {
                    add_version_reservation(&mut acc, v1)?;
                }
                if absent_or_ge(v2.t_ack_mono_us) {
                    add_version_reservation(&mut acc, v2)?;
                }
            }
            ReservationSlot::QuarantinedNonReplace(v) | ReservationSlot::TerminalUnconfirmed(v) => {
                if absent_or_ge(v.t_ack_mono_us) {
                    add_version_reservation(&mut acc, v)?;
                }
            }
            // (b)
            ReservationSlot::PendingReplace { v1, v2 } => {
                if absent_or_ge(v1.t_ack_mono_us) {
                    add_version_reservation(&mut acc, v1)?;
                }
                add_version_reservation(&mut acc, v2)?;
            }
            // (c)
            ReservationSlot::Live(v) | ReservationSlot::PendingCancel(v) => {
                if some_ge(v.t_ack_mono_us) {
                    add_version_reservation(&mut acc, v)?;
                }
            }
        }
    }

    // (d) principal et frais séparés (frais `fee_quote`/`fee_base` indépendants de `order_t_ack_mono_us`).
    for fill in fills {
        let include_principal = some_ge(fill.order_t_ack_mono_us)
            || (fill.order_t_ack_mono_us.is_none()
                && fill.t_fill_detected_mono_us >= t_balance_send_mono_us);
        if include_principal {
            match fill.side {
                ExecOrderSide::Buy => {
                    let principal = fill.fill_base.checked_mul_rounded(
                        fill.fill_price,
                        WAP_SCALE,
                        RoundingMode::Ceil,
                    )?;
                    acc.quote = acc.quote.checked_add(principal)?;
                }
                ExecOrderSide::Sell => {
                    acc.base = acc.base.checked_add(fill.fill_base)?;
                }
            }
        }
        if fill.t_fill_detected_mono_us >= t_balance_send_mono_us {
            acc.quote = acc.quote.checked_add(fill.fee_quote)?;
            acc.base = acc.base.checked_add(fill.fee_base)?;
        }
    }

    Ok(acc)
}

/// Purge les fills `(d)` uniquement lorsque le nouveau snapshot `balances()` accepté les reflète tous.
pub fn retain_fills_after_balance_snapshot(
    fills: &mut Vec<PostSnapshotFill>,
    accepted_t_balance_send_mono_us: u64,
) {
    fills.retain(|fill| {
        let principal_active = fill
            .order_t_ack_mono_us
            .is_some_and(|ack| ack >= accepted_t_balance_send_mono_us)
            || (fill.order_t_ack_mono_us.is_none()
                && fill.t_fill_detected_mono_us >= accepted_t_balance_send_mono_us);
        let fees_active = fill.t_fill_detected_mono_us >= accepted_t_balance_send_mono_us
            && (!fill.fee_quote.is_zero() || !fill.fee_base.is_zero());
        principal_active || fees_active
    });
}

#[cfg(test)]
mod tests {
    use domain::PairStatus;

    use super::*;

    fn dec(s: &str) -> FixedDecimal {
        FixedDecimal::parse(s).unwrap()
    }

    fn pair(s: &str) -> TradingPair {
        TradingPair::parse(s).unwrap()
    }

    fn active_rules() -> PairRules {
        PairRules::new(
            pair("AAA-QQQ"),
            dec("0.001"),
            dec("0.01"),
            dec("0.01"),
            dec("0.01"),
            dec("0.1"),
            PairStatus::Active,
        )
        .unwrap()
    }

    #[test]
    fn wap_conservative_floor_pnl_and_ceil_cost_with_fees() {
        let mut wap = WapTracker::default();
        // Achat 3 @ 10.00 + frais quote 0.05 -> avg_cost = 10, total_cost = 30, realized = -0.05
        let d1 = wap
            .on_fill(
                ExecOrderSide::Buy,
                dec("10"),
                dec("3"),
                Some(dec("0.05")),
                None,
            )
            .unwrap();
        assert_eq!(d1, SignedDecimal::parse("-0.05").unwrap());
        assert_eq!(wap.inv_base, SignedDecimal::parse("3").unwrap());
        assert_eq!(wap.avg_cost_quote, SignedDecimal::parse("10").unwrap());

        // Achat 1 @ 10.01 -> avg_cost = ceil(40.01 / 4) = 10.0025
        wap.on_fill(ExecOrderSide::Buy, dec("10.01"), dec("1"), None, None)
            .unwrap();
        assert_eq!(wap.avg_cost_quote, SignedDecimal::parse("10.0025").unwrap());

        // Vente 2 @ 10.50 avec frais base 0.001 + frais quote 0.02
        let d2 = wap
            .on_fill(
                ExecOrderSide::Sell,
                dec("10.50"),
                dec("2"),
                Some(dec("0.02")),
                Some(dec("0.001")),
            )
            .unwrap();
        // pnl_sale = (10.5 - 10.0025)*2 = 0.995
        // fee_base_loss = -ceil(10.0025 * 0.001) = -0.0100025
        // fee_quote = -0.02 -> total = 0.9649975
        assert_eq!(d2, SignedDecimal::parse("0.9649975").unwrap());
        assert_eq!(wap.inv_base, SignedDecimal::parse("1.999").unwrap());

        // Kill-switch check
        assert!(is_kill_switch_triggered(
            SignedDecimal::parse("-0.50").unwrap(),
            dec("0.50")
        ));
        assert!(!is_kill_switch_triggered(
            SignedDecimal::parse("-0.49").unwrap(),
            dec("0.50")
        ));
    }

    #[test]
    fn exposure_caps_double_quantum_no_short_reduce_only_shadow_sell_and_dust() {
        let cfg = EngineConfig::default(); // order<=1, pair<=5, gross<=10
        let t = PairExposureInput {
            pair: pair("AAA-QQQ"),
            inv_base_signed: SignedDecimal::ZERO,
            mid: Some(dec("100")),
            last_valid_mid: Some(dec("100")),
            resting_buy_base: dec("0.04"), // V1+V2 double-quantum
            resting_sell_base: FixedDecimal::ZERO,
            max_resting_order_price: Some(dec("100")),
        };

        // Buy 0.01 @ 100 -> total 0.05 * 100 = 5.0 <= 5.0 OK
        assert_eq!(
            check_exposure_caps(
                &t,
                &[],
                ExecOrderSide::Buy,
                dec("100"),
                dec("0.01"),
                None,
                false,
                &cfg
            ),
            ExposureCheckOutcome::Allowed {
                reduce_only_exempt: false
            }
        );

        // Buy 0.011 @ 100 (over order notional) -> rejected
        assert_eq!(
            check_exposure_caps(
                &t,
                &[],
                ExecOrderSide::Buy,
                dec("100"),
                dec("0.011"),
                None,
                false,
                &cfg
            ),
            ExposureCheckOutcome::Rejected(ExposureRejectReason::ExceedsOrderNotionalCap)
        );

        // Sell avec inventaire nul : shadow_sell en dry-run, WouldSellBaselineBase en live
        assert_eq!(
            check_exposure_caps(
                &t,
                &[],
                ExecOrderSide::Sell,
                dec("100"),
                dec("0.01"),
                None,
                true,
                &cfg
            ),
            ExposureCheckOutcome::ShadowSellBlockedZeroInventory
        );
        assert_eq!(
            check_exposure_caps(
                &t,
                &[],
                ExecOrderSide::Sell,
                dec("100"),
                dec("0.01"),
                None,
                false,
                &cfg
            ),
            ExposureCheckOutcome::Rejected(ExposureRejectReason::WouldSellBaselineBase)
        );

        // Autre paire exposée sans aucune référence de prix -> fail-closed
        let other_blind = PairExposureInput {
            pair: pair("BBB-QQQ"),
            inv_base_signed: SignedDecimal::parse("1").unwrap(),
            mid: None,
            last_valid_mid: None,
            resting_buy_base: FixedDecimal::ZERO,
            resting_sell_base: FixedDecimal::ZERO,
            max_resting_order_price: None,
        };
        assert_eq!(
            check_exposure_caps(
                &t,
                std::slice::from_ref(&other_blind),
                ExecOrderSide::Buy,
                dec("100"),
                dec("0.01"),
                None,
                false,
                &cfg
            ),
            ExposureCheckOutcome::Rejected(
                ExposureRejectReason::MissingPriceReferenceForOtherPair {
                    pair: pair("BBB-QQQ")
                }
            )
        );

        // Exemption anti-deadlock reduce_only malgré autre paire sans prix et plafond dépassé
        let heavy = PairExposureInput {
            inv_base_signed: SignedDecimal::parse("0.2").unwrap(),
            ..t
        };
        assert_eq!(
            check_exposure_caps(
                &heavy,
                &[other_blind],
                ExecOrderSide::Sell,
                dec("100"),
                dec("0.01"),
                None,
                false,
                &cfg
            ),
            ExposureCheckOutcome::Allowed {
                reduce_only_exempt: true
            }
        );

        // DustBelowMinOrder
        let r = active_rules();
        assert_eq!(
            classify_dust_below_min_order(dec("0.005"), dec("100"), dec("100"), &r),
            DustClassification::DustBelowMinOrder
        );
        assert_eq!(
            classify_dust_below_min_order(dec("0.0259"), dec("100"), dec("100"), &r),
            DustClassification::Reducible {
                max_qty: dec("0.025")
            }
        );
    }

    #[test]
    fn drift_cmp_mul_fail_closed_spacing_and_anti_masking() {
        let cfg = EngineConfig::default(); // k_drift = 3, drift_grace_ms = 5000

        // drift_base <= tol_base court-circuite même sans mid
        assert_eq!(
            check_drift_base_tolerance(dec("0"), None, dec("0"), dec("0.05")),
            DriftToleranceVerdict::InTolerance
        );
        // drift_base > tol_base sans mid -> DeferredMissingMid
        assert_eq!(
            check_drift_base_tolerance(dec("0.001"), None, dec("0"), dec("0.05")),
            DriftToleranceVerdict::DeferredMissingMid
        );
        // Overflow U256 dans cmp_mul -> fail-closed Exceeded / false
        let huge = FixedDecimal::from_parts(u128::MAX, 0).unwrap();
        let tiny = FixedDecimal::from_parts(1, 28).unwrap();
        assert_eq!(
            check_drift_base_tolerance(tiny, Some(tiny), FixedDecimal::ZERO, huge),
            DriftToleranceVerdict::Exceeded
        );
        assert!(!check_drift_quote_tolerance(
            huge,
            &[(Some(tiny), tiny)],
            FixedDecimal::ZERO
        ));

        // DriftMonitor : espacement >= drift_grace_ms (hors grâce fill) et un fill ne réinitialise jamais k_drift
        let mut mon = DriftMonitor::new(0);
        assert_eq!(
            mon.evaluate(
                DriftToleranceVerdict::Exceeded,
                false,
                false,
                false,
                10_000_000,
                &cfg
            ),
            DriftCheckDecision::Confirming {
                k_drift: 1,
                placements_suspended: true
            }
        );

        // Appel trop rapproché (< drift_grace_ms depuis dernier incrément) **hors** in_post_fill_grace :
        // retourne Confirming sans incrémenter k_drift !
        assert_eq!(
            mon.evaluate(
                DriftToleranceVerdict::Exceeded,
                false,
                false,
                false,
                12_000_000,
                &cfg
            ),
            DriftCheckDecision::Confirming {
                k_drift: 1,
                placements_suspended: true
            }
        );
        assert_eq!(mon.k_drift, 1);

        // Fill survenu -> ne remet jamais k_drift à 0 ; durant la grâce fill, retour Suspended
        mon.on_fill_or_potentially_filled_terminal(15_500_000);
        assert_eq!(mon.k_drift, 1);
        assert_eq!(
            mon.evaluate(
                DriftToleranceVerdict::Exceeded,
                false,
                false,
                false,
                16_000_000,
                &cfg
            ),
            DriftCheckDecision::Suspended {
                placements_suspended: true,
                blind_expired: false
            }
        );
        assert_eq!(mon.k_drift, 1);

        // Confirmations espacées >= 5 s (hors grâce fill) -> Quarantine à k_drift == 3
        assert_eq!(
            mon.evaluate(
                DriftToleranceVerdict::Exceeded,
                false,
                false,
                false,
                21_000_000,
                &cfg
            ),
            DriftCheckDecision::Confirming {
                k_drift: 2,
                placements_suspended: true
            }
        );
        assert_eq!(
            mon.evaluate(
                DriftToleranceVerdict::Exceeded,
                false,
                false,
                false,
                26_000_000,
                &cfg
            ),
            DriftCheckDecision::Quarantine { k_drift: 3 }
        );

        // Reset k_drift = 0 sur contrôle concluant InTolerance
        assert_eq!(
            mon.evaluate(
                DriftToleranceVerdict::InTolerance,
                false,
                false,
                false,
                32_000_000,
                &cfg
            ),
            DriftCheckDecision::Healthy { k_drift: 0 }
        );
        assert_eq!(mon.k_drift, 0);
        assert!(!mon.placements_suspended);

        // blind_expired == true après max_drift_blind_secs sans contrôle concluant
        let blind_us = cfg.max_drift_blind_secs * 1_000_000;
        assert_eq!(
            mon.evaluate(
                DriftToleranceVerdict::DeferredMissingMid,
                false,
                false,
                false,
                32_000_000 + blind_us,
                &cfg
            ),
            DriftCheckDecision::Suspended {
                placements_suspended: true,
                blind_expired: true
            }
        );

        // OR pairwise check_drift_quote_tolerance (ignore Some(0), réussit si 2e paire couvre)
        assert!(check_drift_quote_tolerance(
            dec("1.5"),
            &[
                (Some(FixedDecimal::ZERO), dec("10")),
                (Some(dec("100")), dec("0.01")),
                (Some(dec("200")), dec("0.01")), // 0.01 * 200 = 2.0 >= 1.5
            ],
            dec("0.05")
        ));
        assert!(!check_drift_quote_tolerance(
            dec("2.5"),
            &[
                (Some(FixedDecimal::ZERO), dec("10")),
                (Some(dec("100")), dec("0.01")),
                (Some(dec("200")), dec("0.01")),
            ],
            dec("0.05")
        ));
    }

    #[test]
    fn local_reservations_a_to_d_persistence_and_fees() {
        let mut gate = BalanceSnapshotGate::default();
        assert!(gate.request_start());
        assert!(!gate.request_start()); // coalescé
        assert_eq!(gate.finish(1_000, true), (true, true));
        // Rejet monotone si resp_send <= prev
        assert!(gate.request_start());
        assert_eq!(gate.finish(1_000, true), (false, false));

        let v1 = ReservationVersion {
            side: ExecOrderSide::Buy,
            price: dec("10"),
            remaining_base: dec("1"),
            fee_quote_reserved: dec("0"),
            t_ack_mono_us: Some(900), // < t_bal_send=1_000
        };
        let v2 = ReservationVersion {
            side: ExecOrderSide::Buy,
            price: dec("11"),
            remaining_base: dec("1"),
            fee_quote_reserved: dec("0"),
            t_ack_mono_us: None, // absent
        };
        let v_live_after = ReservationVersion {
            side: ExecOrderSide::Sell,
            price: dec("12"),
            remaining_base: dec("2"),
            fee_quote_reserved: dec("0"),
            t_ack_mono_us: Some(1_000), // == t_bal_send -> inclus (c)
        };

        // Fill V1 acké AVANT snapshot (900 < 1000) mais frais détectés APRÈS (1050 >= 1000) :
        // principal exclu, MAIS fee_quote ET fee_base déduits indépendamment de order_t_ack_mono_us !
        let mut fills = vec![PostSnapshotFill {
            side: ExecOrderSide::Buy,
            fill_price: dec("10"),
            fill_base: dec("1"),
            fee_quote: dec("0.05"),
            fee_base: dec("0.01"),
            order_t_ack_mono_us: Some(900),
            t_fill_detected_mono_us: 1_050,
        }];

        let res = compute_local_reservations(
            1_000,
            &[
                ReservationSlot::PendingReplace { v1, v2 }, // V1 déjà reflété -> V2 (11) seul
                ReservationSlot::Live(v_live_after),        // Sell 2 base
            ],
            &fills,
        )
        .unwrap();
        assert_eq!(res.quote, dec("11.05"));
        assert_eq!(res.base, dec("2.01"));

        // Persiste après Terminal -> Idle tant que balances() n'est pas >= 1051
        retain_fills_after_balance_snapshot(&mut fills, 1_000);
        assert_eq!(fills.len(), 1);
        retain_fills_after_balance_snapshot(&mut fills, 1_100);
        assert!(fills.is_empty());
    }

    #[test]
    fn rtt_breaker_and_robust_bbo_book_guard() {
        let cfg = EngineConfig::default(); // spike=500, p95=250, recover=150, ok=5
        let mut breaker = RttBreaker::new(cfg.rtt_window_samples);
        assert!(!breaker.record_rtt_ms(30, &cfg));
        assert!(breaker.record_rtt_ms(501, &cfg)); // spike
        for _ in 0..4 {
            assert!(breaker.record_rtt_ms(100, &cfg));
        }
        assert!(!breaker.record_rtt_ms(100, &cfg));
        assert!(!breaker.record_rtt_ms(100, &cfg));
        // Déclenchement par p95 glissant > 250 ms sans pic > 500 ms
        assert!(!breaker.record_rtt_ms(260, &cfg));
        assert!(breaker.record_rtt_ms(260, &cfg));

        // OrderBook non trié : max(bids) / min(asks)
        let bids = [(dec("99.5"), dec("1")), (dec("99.9"), dec("1"))];
        let asks = [(dec("100.5"), dec("1")), (dec("100.1"), dec("1"))];
        let ok = validate_order_book(&bids, &asks, 100, cfg.max_book_age_ms).unwrap();
        assert_eq!(ok.best_bid, dec("99.9"));
        assert_eq!(ok.best_ask, dec("100.1"));

        let mut guard = BookGuard::default();
        assert!(!guard.observe(&Ok(ok), cfg.k_book_ok));
        assert!(!guard.observe(&Ok(ok), cfg.k_book_ok));
        assert!(guard.observe(&Ok(ok), cfg.k_book_ok));
        assert!(!guard.observe(&Err(BookRejectReason::CrossedOrLocked), cfg.k_book_ok));
    }

    #[test]
    fn exposure_replace_underflow_zero_other_price_rtt_full_window_and_double_quantum_variants() {
        let cfg = EngineConfig::default();

        // v1_replaced_remaining > resting_*_base -> Rejected(Overflow) fail-closed
        let t = PairExposureInput {
            pair: pair("AAA-QQQ"),
            inv_base_signed: SignedDecimal::parse("1").unwrap(),
            mid: Some(dec("100")),
            last_valid_mid: Some(dec("100")),
            resting_buy_base: dec("0.005"),
            resting_sell_base: dec("0.005"),
            max_resting_order_price: Some(dec("100")),
        };
        assert_eq!(
            check_exposure_caps(
                &t,
                &[],
                ExecOrderSide::Buy,
                dec("100"),
                dec("0.01"),
                Some(dec("0.006")),
                false,
                &cfg
            ),
            ExposureCheckOutcome::Rejected(ExposureRejectReason::Overflow)
        );
        assert_eq!(
            check_exposure_caps(
                &t,
                &[],
                ExecOrderSide::Sell,
                dec("100"),
                dec("0.01"),
                Some(dec("0.006")),
                false,
                &cfg
            ),
            ExposureCheckOutcome::Rejected(ExposureRejectReason::Overflow)
        );

        // conservative_price_for_other_pair rejette Some(FixedDecimal::ZERO) comme absent
        let other_zero_only = PairExposureInput {
            pair: pair("BBB-QQQ"),
            inv_base_signed: SignedDecimal::parse("0.01").unwrap(),
            mid: Some(FixedDecimal::ZERO),
            last_valid_mid: Some(FixedDecimal::ZERO),
            resting_buy_base: FixedDecimal::ZERO,
            resting_sell_base: FixedDecimal::ZERO,
            max_resting_order_price: Some(FixedDecimal::ZERO),
        };
        assert_eq!(
            conservative_price_for_other_pair(&other_zero_only),
            Err(ExposureRejectReason::MissingPriceReferenceForOtherPair {
                pair: pair("BBB-QQQ")
            })
        );
        let other_zero_mid_valid_last = PairExposureInput {
            last_valid_mid: Some(dec("123")),
            ..other_zero_only
        };
        assert_eq!(
            conservative_price_for_other_pair(&other_zero_mid_valid_last),
            Ok(Some(dec("123")))
        );

        // RttBreaker : reset recover_ok_streak, p95 > 250 sur fenêtre pleine 20, et réarmement sans re-trip immédiat
        let mut b = RttBreaker::new(cfg.rtt_window_samples);
        assert!(b.record_rtt_ms(600, &cfg)); // spike
        for _ in 0..4 {
            assert!(b.record_rtt_ms(100, &cfg));
        }
        // 5e requête trop lente -> reset streak à 0
        assert!(b.record_rtt_ms(160, &cfg));
        assert_eq!(b.recover_ok_streak, 0);
        // 5 requêtes saines -> réarmement en conservant les 5 derniers échantillons sains
        for _ in 0..4 {
            assert!(b.record_rtt_ms(100, &cfg));
        }
        assert!(!b.record_rtt_ms(100, &cfg));
        assert_eq!(b.samples.len(), cfg.rtt_recover_ok_count as usize);
        // Premier RTT modéré après réarmement NE re-trippe PAS
        assert!(!b.record_rtt_ms(260, &cfg));

        // Fenêtre pleine de 20 échantillons : 18 x 100 ms + 2 x 260 ms -> p95 = 260 > 250 ms
        let mut b20 = RttBreaker::new(cfg.rtt_window_samples);
        for _ in 0..18 {
            assert!(!b20.record_rtt_ms(100, &cfg));
        }
        assert!(!b20.record_rtt_ms(260, &cfg));
        assert!(b20.record_rtt_ms(260, &cfg));
        assert!(b20.window_p95_ms() > cfg.rtt_window_p95_ms);

        // compute_local_reservations variantes double-quantum (a) et (b)
        let v1_none = ReservationVersion {
            side: ExecOrderSide::Buy,
            price: dec("10"),
            remaining_base: dec("1"),
            fee_quote_reserved: dec("0.1"),
            t_ack_mono_us: None,
        };
        let v2_ge = ReservationVersion {
            side: ExecOrderSide::Buy,
            price: dec("12"),
            remaining_base: dec("1"),
            fee_quote_reserved: dec("0"),
            t_ack_mono_us: Some(1_000),
        };
        let v1_ge = ReservationVersion {
            side: ExecOrderSide::Sell,
            price: dec("10"),
            remaining_base: dec("2"),
            fee_quote_reserved: dec("0"),
            t_ack_mono_us: Some(1_000),
        };
        let v2_lt = ReservationVersion {
            side: ExecOrderSide::Sell,
            price: dec("11"),
            remaining_base: dec("3"),
            fee_quote_reserved: dec("0"),
            t_ack_mono_us: Some(500), // < t_bal_send=1_000
        };
        let r = compute_local_reservations(
            1_000,
            &[
                ReservationSlot::AmbiguousFromReplace {
                    v1: v1_none,
                    v2: v2_ge,
                }, // (a) 10.1 + 12 = 22.1 quote
                ReservationSlot::QuarantinedFromReplace {
                    v1: v1_ge,
                    v2: v2_lt,
                }, // (a) v1 >= 1000 inclus (2 base), v2 < 1000 exclu
                ReservationSlot::PendingReplace {
                    v1: v1_none,
                    v2: v2_ge,
                }, // (b) v1 absent -> double-quantum 10.1 + 12 = 22.1 quote
                ReservationSlot::PendingReplace {
                    v1: v1_ge,
                    v2: v2_lt,
                }, // (b) v1 >= 1000 -> double-quantum 2 + 3 = 5 base
            ],
            &[],
        )
        .unwrap();
        assert_eq!(r.quote, dec("44.2"));
        assert_eq!(r.base, dec("7"));
    }

    #[test]
    fn target_mid_zero_rejected_and_wap_fee_overflow_is_atomic() {
        let cfg = EngineConfig::default();
        let target_zero = PairExposureInput {
            pair: pair("AAA-QQQ"),
            inv_base_signed: SignedDecimal::ZERO,
            mid: Some(FixedDecimal::ZERO),
            last_valid_mid: Some(dec("100")),
            resting_buy_base: FixedDecimal::ZERO,
            resting_sell_base: FixedDecimal::ZERO,
            max_resting_order_price: None,
        };
        assert_eq!(
            check_exposure_caps(
                &target_zero,
                &[],
                ExecOrderSide::Buy,
                dec("100"),
                dec("0.01"),
                None,
                false,
                &cfg
            ),
            ExposureCheckOutcome::Rejected(
                ExposureRejectReason::MissingPriceReferenceForTargetPair
            )
        );

        let max_dec = FixedDecimal::from_parts(u128::MAX, 0).unwrap();
        let mut wap_q = WapTracker {
            cumulative_fees_quote: max_dec,
            ..WapTracker::default()
        };
        wap_q
            .on_fill(ExecOrderSide::Buy, dec("10"), dec("1"), None, None)
            .unwrap();
        let before_q = wap_q;
        assert_eq!(
            wap_q.on_fill(
                ExecOrderSide::Buy,
                dec("10"),
                dec("1"),
                Some(dec("1")),
                None
            ),
            Err(DomainError::Overflow)
        );
        assert_eq!(wap_q, before_q);

        let mut wap_b = WapTracker {
            cumulative_fees_base: max_dec,
            ..WapTracker::default()
        };
        wap_b
            .on_fill(ExecOrderSide::Buy, dec("10"), dec("1"), None, None)
            .unwrap();
        let before_b = wap_b;
        assert_eq!(
            wap_b.on_fill(
                ExecOrderSide::Buy,
                dec("10"),
                dec("2"),
                None,
                Some(dec("1"))
            ),
            Err(DomainError::Overflow)
        );
        assert_eq!(wap_b, before_b);
    }
}
