//! Pont entier exact `offset_ppm: i64` strictement hors `crates/domain`,
//! quantification `PairRules`, bornage `post_only`, sizing `Floor` et garde anti-croisement propre
//! incluant `min/max(V1, V2)` (`REQ-STR-009`, `REQ-OPS2-003`).
//!
//! Zéro `format!` depuis `f64`, zéro float monétaire, zéro `unsafe`, zéro `.unwrap()`/`.expect()`.

use std::fmt;

use domain::{DomainError, FixedDecimal, PairRules, RoundingMode};

use crate::exec_record::ExecOrderSide;

/// Seuil strict de `offset_ppm` : `1_000_000 + offset_ppm > 0` (`target > 0`).
pub const MIN_OFFSET_PPM_EXCLUSIVE: i64 = -1_000_000;
/// Borne IEEE-754 exacte `2^63` pour éviter toute saturation `f64 -> i64`.
const STRICT_I64_MAX_PLUS_1_F64: f64 = 9_223_372_036_854_775_808.0;

/// Erreur de calcul de prix / sizing exact.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PricingError {
    NonFiniteOffset,
    OffsetOutOfRange,
    InvalidMid,
    QuantizedPriceZero,
    PostOnlyCrossed,
    SelfCrossed,
    Domain(DomainError),
}

impl From<DomainError> for PricingError {
    fn from(err: DomainError) -> Self {
        Self::Domain(err)
    }
}

impl fmt::Display for PricingError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NonFiniteOffset => f.write_str("target bps offset is non-finite"),
            Self::OffsetOutOfRange => f.write_str("offset_ppm out of legal range (> -1_000_000)"),
            Self::InvalidMid => f.write_str("mid price must be > 0"),
            Self::QuantizedPriceZero => f.write_str("quantized target price rounded down to zero"),
            Self::PostOnlyCrossed => f.write_str("target price cannot satisfy post_only bounds"),
            Self::SelfCrossed => f.write_str("target price would self-cross an opposing order"),
            Self::Domain(e) => write!(f, "domain pricing error: {e}"),
        }
    }
}

impl std::error::Error for PricingError {}

/// Enveloppe de prix d'un slot d'ordre opposé non clos (gère `V1` et `V2` pour `PendingReplace`
/// et `Ambiguous`/`Quarantined` issus d'un `PendingReplace`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RestingPriceRange {
    pub min_price: FixedDecimal,
    pub max_price: FixedDecimal,
}

impl RestingPriceRange {
    /// Construit l'enveloppe exacte `[min(v1, v2), max(v1, v2)]`.
    #[inline]
    pub fn from_versions(v1_price: FixedDecimal, v2_price: Option<FixedDecimal>) -> Self {
        match v2_price {
            Some(v2) => Self {
                min_price: v1_price.min(v2),
                max_price: v1_price.max(v2),
            },
            None => Self {
                min_price: v1_price,
                max_price: v1_price,
            },
        }
    }
}

/// Résultat exact d'un pricing + sizing validé par `PairRules::validate_order_bounds`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PricedOrder {
    pub side: ExecOrderSide,
    pub offset_ppm: i64,
    pub price: FixedDecimal,
    pub base_size: FixedDecimal,
}

/// Convertit `target_bid_bps` vers `offset_ppm: i64` avec arrondi conservateur vers le bas (`floor`).
pub fn bps_to_offset_ppm_bid(target_bid_bps: f64) -> Result<i64, PricingError> {
    if !target_bid_bps.is_finite() {
        return Err(PricingError::NonFiniteOffset);
    }
    let scaled = target_bid_bps * 100.0;
    if !scaled.is_finite() {
        return Err(PricingError::NonFiniteOffset);
    }
    let floored = scaled.floor();
    if !floored.is_finite()
        || floored <= MIN_OFFSET_PPM_EXCLUSIVE as f64
        || floored >= STRICT_I64_MAX_PLUS_1_F64
    {
        return Err(PricingError::OffsetOutOfRange);
    }
    Ok(floored as i64)
}

/// Convertit `target_ask_bps` vers `offset_ppm: i64` avec arrondi conservateur vers le haut (`ceil`).
pub fn bps_to_offset_ppm_ask(target_ask_bps: f64) -> Result<i64, PricingError> {
    if !target_ask_bps.is_finite() {
        return Err(PricingError::NonFiniteOffset);
    }
    let scaled = target_ask_bps * 100.0;
    if !scaled.is_finite() {
        return Err(PricingError::NonFiniteOffset);
    }
    let ceiled = scaled.ceil();
    if !ceiled.is_finite()
        || ceiled <= MIN_OFFSET_PPM_EXCLUSIVE as f64
        || ceiled >= STRICT_I64_MAX_PLUS_1_F64
    {
        return Err(PricingError::OffsetOutOfRange);
    }
    Ok(ceiled as i64)
}

/// Applique un `offset_ppm` exact à `mid` en `FixedDecimal`/`U256`, puis quantifie sur `price_step`.
pub fn apply_offset_ppm(
    mid: FixedDecimal,
    offset_ppm: i64,
    rules: &PairRules,
    mode: RoundingMode,
) -> Result<FixedDecimal, PricingError> {
    rules.validate()?;
    if mid.is_zero() {
        return Err(PricingError::InvalidMid);
    }
    if offset_ppm <= MIN_OFFSET_PPM_EXCLUSIVE {
        return Err(PricingError::OffsetOutOfRange);
    }
    let mult_i128 = 1_000_000_i128
        .checked_add(i128::from(offset_ppm))
        .ok_or(PricingError::OffsetOutOfRange)?;
    let mult_u128 = u128::try_from(mult_i128).map_err(|_| PricingError::OffsetOutOfRange)?;
    let mult = FixedDecimal::from_parts(mult_u128, 6)?;
    let scaled = mid.checked_mul_rounded(mult, rules.price_step.scale(), mode)?;
    let quantized = rules.quantize_price(scaled, mode)?;
    if quantized.is_zero() {
        return Err(PricingError::QuantizedPriceZero);
    }
    Ok(quantized)
}

/// Calcule le prix `post_only` quantifié pour un côté donné (`bid <= best_ask - price_step`,
/// `ask >= best_bid + price_step`).
pub fn compute_post_only_price(
    side: ExecOrderSide,
    mid: FixedDecimal,
    best_bid: FixedDecimal,
    best_ask: FixedDecimal,
    target_bps: f64,
    rules: &PairRules,
) -> Result<(i64, FixedDecimal), PricingError> {
    rules.validate()?;
    if best_bid.is_zero() || best_ask.is_zero() || best_bid >= best_ask {
        return Err(PricingError::PostOnlyCrossed);
    }

    match side {
        ExecOrderSide::Buy => {
            let offset_ppm = bps_to_offset_ppm_bid(target_bps)?;
            let raw_bid = apply_offset_ppm(mid, offset_ppm, rules, RoundingMode::Floor)?;
            let max_bid_raw = best_ask
                .checked_sub(rules.price_step)
                .map_err(|_| PricingError::PostOnlyCrossed)?;
            let max_bid = rules.quantize_price(max_bid_raw, RoundingMode::Floor)?;
            if max_bid.is_zero() {
                return Err(PricingError::QuantizedPriceZero);
            }
            let bid = raw_bid.min(max_bid);
            if bid.is_zero() || bid >= best_ask {
                return Err(PricingError::PostOnlyCrossed);
            }
            Ok((offset_ppm, bid))
        }
        ExecOrderSide::Sell => {
            let offset_ppm = bps_to_offset_ppm_ask(target_bps)?;
            let raw_ask = apply_offset_ppm(mid, offset_ppm, rules, RoundingMode::Ceil)?;
            let min_ask_raw = best_bid.checked_add(rules.price_step)?;
            let min_ask = rules.quantize_price(min_ask_raw, RoundingMode::Ceil)?;
            let ask = raw_ask.max(min_ask);
            if ask.is_zero() || ask <= best_bid {
                return Err(PricingError::PostOnlyCrossed);
            }
            Ok((offset_ppm, ask))
        }
    }
}

/// Calcule la taille `base` exacte en `Floor` sur `base_step` depuis `max_order_notional_quote / target_price`,
/// plafonnée par `cap_base_qty` sans jamais arrondir au-dessus d'un plafond (`REQ-STR-009`).
pub fn compute_order_base_size(
    target_price: FixedDecimal,
    max_order_notional_quote: FixedDecimal,
    cap_base_qty: Option<FixedDecimal>,
    rules: &PairRules,
) -> Result<FixedDecimal, PricingError> {
    rules.validate()?;
    if target_price.is_zero() {
        return Err(PricingError::QuantizedPriceZero);
    }
    let raw_size = max_order_notional_quote.checked_div(
        target_price,
        rules.base_step.scale(),
        RoundingMode::Floor,
    )?;
    let floored = rules.quantize_base_size(raw_size, RoundingMode::Floor)?;
    let capped = match cap_base_qty {
        Some(cap) => rules.quantize_base_size(floored.min(cap), RoundingMode::Floor)?,
        None => floored,
    };
    rules.validate_order_bounds(target_price, capped)?;
    Ok(capped)
}

/// Garde anti-croisement propre stricte (`REQ-STR-009`) :
/// - `new_bid < new_ask` si les deux sont présents ;
/// - `new_bid < min(V1.price, V2.price)` contre tout `ask` opposé non clos ;
/// - `new_ask > max(V1.price, V2.price)` contre tout `bid` opposé non clos.
pub fn check_no_self_cross(
    new_bid: Option<FixedDecimal>,
    new_ask: Option<FixedDecimal>,
    resting_bids: &[RestingPriceRange],
    resting_asks: &[RestingPriceRange],
) -> Result<(), PricingError> {
    if let (Some(bid), Some(ask)) = (new_bid, new_ask)
        && bid >= ask
    {
        return Err(PricingError::SelfCrossed);
    }
    if let Some(bid) = new_bid
        && resting_asks.iter().any(|r| bid >= r.min_price)
    {
        return Err(PricingError::SelfCrossed);
    }
    if let Some(ask) = new_ask
        && resting_bids.iter().any(|r| ask <= r.max_price)
    {
        return Err(PricingError::SelfCrossed);
    }
    Ok(())
}

/// Pipeline complet de pricing, bornage `post_only`, sizing exact et validation anti-croisement.
#[allow(clippy::too_many_arguments)]
pub fn price_and_size_order(
    side: ExecOrderSide,
    mid: FixedDecimal,
    best_bid: FixedDecimal,
    best_ask: FixedDecimal,
    target_bps: f64,
    max_order_notional_quote: FixedDecimal,
    cap_base_qty: Option<FixedDecimal>,
    opposing_resting_ranges: &[RestingPriceRange],
    rules: &PairRules,
) -> Result<PricedOrder, PricingError> {
    let (offset_ppm, price) =
        compute_post_only_price(side, mid, best_bid, best_ask, target_bps, rules)?;
    match side {
        ExecOrderSide::Buy => check_no_self_cross(Some(price), None, &[], opposing_resting_ranges)?,
        ExecOrderSide::Sell => {
            check_no_self_cross(None, Some(price), opposing_resting_ranges, &[])?
        }
    }
    let base_size = compute_order_base_size(price, max_order_notional_quote, cap_base_qty, rules)?;
    Ok(PricedOrder {
        side,
        offset_ppm,
        price,
        base_size,
    })
}

#[cfg(test)]
mod tests {
    use domain::{PairStatus, TradingPair};

    use super::*;

    fn dec(s: &str) -> FixedDecimal {
        FixedDecimal::parse(s).unwrap()
    }

    fn rules() -> PairRules {
        PairRules::new(
            TradingPair::parse("AAA-QQQ").unwrap(),
            dec("0.0001"),
            dec("0.01"),
            dec("0.01"),
            dec("0.001"),
            dec("0.1"),
            PairStatus::Active,
        )
        .unwrap()
    }

    #[test]
    fn offset_ppm_floor_bid_and_ceil_ask_exact() {
        // -2.005 bps -> -200.5 ppm -> floor = -201 ppm (vers l'extérieur bas)
        assert_eq!(bps_to_offset_ppm_bid(-2.005).unwrap(), -201);
        // +2.005 bps -> +200.5 ppm -> ceil = +201 ppm (vers l'extérieur haut)
        assert_eq!(bps_to_offset_ppm_ask(2.005).unwrap(), 201);

        // Bornes invalides : NaN, Inf, <= -10_000 bps (-1_000_000 ppm)
        assert_eq!(
            bps_to_offset_ppm_bid(f64::NAN),
            Err(PricingError::NonFiniteOffset)
        );
        assert_eq!(
            bps_to_offset_ppm_ask(f64::INFINITY),
            Err(PricingError::NonFiniteOffset)
        );
        assert_eq!(
            bps_to_offset_ppm_bid(-10_000.0),
            Err(PricingError::OffsetOutOfRange)
        );
        assert_eq!(
            bps_to_offset_ppm_bid(-10_000.5),
            Err(PricingError::OffsetOutOfRange)
        );

        // Application exacte sans ScaleOverflow même avec mid à très grande échelle
        let r = PairRules::new(
            TradingPair::parse("AAA-QQQ").unwrap(),
            dec("0.0001"),
            FixedDecimal::from_parts(1, 24).unwrap(),
            dec("0.01"),
            dec("0.0001"),
            dec("0"),
            PairStatus::Active,
        )
        .unwrap();
        let mid_hi_scale = FixedDecimal::from_parts(100 * 10u128.pow(24) + 1, 24).unwrap();
        let bid = apply_offset_ppm(mid_hi_scale, -200, &r, RoundingMode::Floor).unwrap();
        let ask = apply_offset_ppm(mid_hi_scale, 200, &r, RoundingMode::Ceil).unwrap();
        assert!(bid < mid_hi_scale && ask > mid_hi_scale);
    }

    #[test]
    fn post_only_bounding_sizing_floor_and_self_cross_v1_v2() {
        let r = rules();
        let mid = dec("100.00");
        let best_bid = dec("99.99");
        let best_ask = dec("100.01");

        // Arrondi exact vers l'extérieur : bid -0.1 bps -> floor(99.999) = 99.99 ; ask +0.1 bps -> ceil(100.001) = 100.01
        let (ppm_b, bid_out) =
            compute_post_only_price(ExecOrderSide::Buy, mid, best_bid, best_ask, -0.1, &r).unwrap();
        assert_eq!(ppm_b, -10);
        assert_eq!(bid_out, dec("99.99"));

        let (ppm_a, ask_out) =
            compute_post_only_price(ExecOrderSide::Sell, mid, best_bid, best_ask, 0.1, &r).unwrap();
        assert_eq!(ppm_a, 10);
        assert_eq!(ask_out, dec("100.01"));

        // Bornage post_only : cible bid agressive (+5 bps -> 100.05) plafonnée à best_ask - price_step = 100.00
        let (ppm_b_clamped, bid) =
            compute_post_only_price(ExecOrderSide::Buy, mid, best_bid, best_ask, 5.0, &r).unwrap();
        assert_eq!(ppm_b_clamped, 500);
        assert_eq!(bid, dec("100.00"));

        // Bornage post_only : cible ask agressive (-5 bps -> 99.95) planchée à best_bid + price_step = 100.00
        let (ppm_a_clamped, ask) =
            compute_post_only_price(ExecOrderSide::Sell, mid, best_bid, best_ask, -5.0, &r)
                .unwrap();
        assert_eq!(ppm_a_clamped, -500);
        assert_eq!(ask, dec("100.00"));

        // Garde anti-croisement sur slot PendingReplace (V1 = 100.05, V2 = 100.02)
        let ask_range = RestingPriceRange::from_versions(dec("100.05"), Some(dec("100.02")));
        assert_eq!(ask_range.min_price, dec("100.02"));
        assert_eq!(ask_range.max_price, dec("100.05"));
        assert!(check_no_self_cross(Some(dec("100.01")), None, &[], &[ask_range]).is_ok());
        assert_eq!(
            check_no_self_cross(Some(dec("100.02")), None, &[], &[ask_range]),
            Err(PricingError::SelfCrossed)
        );

        let bid_range = RestingPriceRange::from_versions(dec("99.90"), Some(dec("99.98")));
        assert!(check_no_self_cross(None, Some(dec("99.99")), &[bid_range], &[]).is_ok());
        assert_eq!(
            check_no_self_cross(None, Some(dec("99.98")), &[bid_range], &[]),
            Err(PricingError::SelfCrossed)
        );

        // Sizing exact Floor sur base_step : 1.0 / 100.00 = 0.0100 ; avec cap 0.00959 -> 0.0095
        let priced = price_and_size_order(
            ExecOrderSide::Buy,
            mid,
            best_bid,
            best_ask,
            -2.0,
            dec("1.0"),
            Some(dec("0.00959")),
            &[],
            &r,
        )
        .unwrap();
        assert_eq!(priced.price, dec("99.98"));
        assert_eq!(priced.base_size, dec("0.0095"));
    }
}
