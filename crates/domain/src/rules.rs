//! Règles d'instrument `PairRules` et opérateurs de quantification d'ordre (`REQ-DOM-009`, `REQ-DOM-010`).

use crate::u256::U256;
use crate::{DomainError, FixedDecimal, RoundingMode, TradingPair};

/// État opérationnel d'une paire sur la venue.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum PairStatus {
    Active,
    Inactive,
    Unknown(String),
}

/// Règles de quantification et bornes d'ordre d'une paire (`REQ-DOM-009`, `REQ-DOM-010`).
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct PairRules {
    pub pair: TradingPair,
    pub base_step: FixedDecimal,
    pub price_step: FixedDecimal,
    pub quote_step: FixedDecimal,
    pub min_order_size: FixedDecimal,
    pub min_order_size_quote: FixedDecimal,
    pub price_step_fallback: bool,
    pub status: PairStatus,
}

impl PairRules {
    /// Construit un `PairRules` validé (`base_step`, `price_step`, `quote_step` strictement positifs).
    pub fn new(
        pair: TradingPair,
        base_step: FixedDecimal,
        price_step: FixedDecimal,
        quote_step: FixedDecimal,
        min_order_size: FixedDecimal,
        min_order_size_quote: FixedDecimal,
        status: PairStatus,
    ) -> Result<Self, DomainError> {
        let rules = Self {
            pair,
            base_step,
            price_step,
            quote_step,
            min_order_size,
            min_order_size_quote,
            price_step_fallback: false,
            status,
        };
        rules.validate()?;
        Ok(rules)
    }

    /// Positionne l'indicateur de repli de `price_step` vers `quote_step` (`REQ-DOM-009`).
    #[inline]
    pub const fn with_price_step_fallback(mut self, fallback: bool) -> Self {
        self.price_step_fallback = fallback;
        self
    }

    /// Vérifie que tous les pas (`base_step`, `price_step`, `quote_step`) sont strictement positifs.
    pub fn validate(&self) -> Result<(), DomainError> {
        if self.base_step.is_zero() {
            return Err(DomainError::InvalidPairRules("base_step must be > 0"));
        }
        if self.price_step.is_zero() {
            return Err(DomainError::InvalidPairRules("price_step must be > 0"));
        }
        if self.quote_step.is_zero() {
            return Err(DomainError::InvalidPairRules("quote_step must be > 0"));
        }
        Ok(())
    }

    /// Quantifie un prix sur `self.price_step` (`REQ-DOM-010`).
    pub fn quantize_price(
        &self,
        price: FixedDecimal,
        mode: RoundingMode,
    ) -> Result<FixedDecimal, DomainError> {
        self.validate()?;
        price.quantize(self.price_step, mode)
    }

    /// Quantifie une taille en devise de base sur `self.base_step` (`REQ-DOM-010`).
    pub fn quantize_base_size(
        &self,
        size: FixedDecimal,
        mode: RoundingMode,
    ) -> Result<FixedDecimal, DomainError> {
        self.validate()?;
        size.quantize(self.base_step, mode)
    }

    /// Quantifie une taille en devise de cotation sur `self.quote_step` (`REQ-DOM-010`).
    pub fn quantize_quote_size(
        &self,
        size: FixedDecimal,
        mode: RoundingMode,
    ) -> Result<FixedDecimal, DomainError> {
        self.validate()?;
        size.quantize(self.quote_step, mode)
    }

    /// Valide statut actif, alignements sur pas et bornes minimales en base et notionnel via `U256` (`REQ-DOM-010`).
    pub fn validate_order_bounds(
        &self,
        price: FixedDecimal,
        base_size: FixedDecimal,
    ) -> Result<(), DomainError> {
        self.validate()?;
        if self.status != PairStatus::Active {
            return Err(DomainError::InactivePair);
        }
        if price.is_zero() {
            return Err(DomainError::ZeroNotAllowed);
        }
        if !price.is_multiple_of(self.price_step)? {
            return Err(DomainError::UnalignedPrice);
        }
        if !base_size.is_multiple_of(self.base_step)? {
            return Err(DomainError::UnalignedSize);
        }
        if base_size < self.min_order_size {
            return Err(DomainError::BelowMinOrderSize);
        }
        if base_size.is_zero() {
            return Err(DomainError::ZeroNotAllowed);
        }

        if !self.min_order_size_quote.is_zero() {
            let notional = U256::mul_u128(price.mantissa(), base_size.mantissa());
            let notional_scale = (price.scale() as u32) + (base_size.scale() as u32);
            let min_notional = U256::from_u128(self.min_order_size_quote.mantissa());
            let min_scale = self.min_order_size_quote.scale() as u32;

            if min_scale > notional_scale {
                if notional <= min_notional {
                    let scaled_notional =
                        notional.checked_mul_u128(10u128.pow(min_scale - notional_scale))?;
                    if scaled_notional < min_notional {
                        return Err(DomainError::BelowMinNotional);
                    }
                }
            } else {
                let scale_diff = notional_scale - min_scale;
                let Ok(pow) = U256::pow10(scale_diff) else {
                    return Err(DomainError::BelowMinNotional);
                };
                let Ok(scaled_min) = min_notional.checked_mul_u256(pow) else {
                    return Err(DomainError::BelowMinNotional);
                };
                if notional < scaled_min {
                    return Err(DomainError::BelowMinNotional);
                }
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_rules() -> PairRules {
        PairRules::new(
            TradingPair::parse("BTC-EUR").unwrap(),
            FixedDecimal::parse("0.0001").unwrap(),
            FixedDecimal::parse("0.01").unwrap(),
            FixedDecimal::parse("0.1").unwrap(),
            FixedDecimal::parse("0.001").unwrap(),
            FixedDecimal::parse("10").unwrap(),
            PairStatus::Active,
        )
        .unwrap()
    }

    #[test]
    fn reject_zero_steps_and_preserve_price_vs_quote_step() {
        let pair = TradingPair::parse("BTC-EUR").unwrap();
        let nz = FixedDecimal::parse("0.01").unwrap();
        assert_eq!(
            PairRules::new(
                pair.clone(),
                FixedDecimal::ZERO,
                nz,
                nz,
                nz,
                nz,
                PairStatus::Active
            ),
            Err(DomainError::InvalidPairRules("base_step must be > 0"))
        );
        assert_eq!(
            PairRules::new(
                pair.clone(),
                nz,
                FixedDecimal::ZERO,
                nz,
                nz,
                nz,
                PairStatus::Active
            ),
            Err(DomainError::InvalidPairRules("price_step must be > 0"))
        );
        assert_eq!(
            PairRules::new(pair, nz, nz, FixedDecimal::ZERO, nz, nz, PairStatus::Active),
            Err(DomainError::InvalidPairRules("quote_step must be > 0"))
        );

        let rules = sample_rules().with_price_step_fallback(true);
        assert!(rules.price_step_fallback);
        assert_eq!(
            rules
                .quantize_price(
                    FixedDecimal::parse("95000.129").unwrap(),
                    RoundingMode::Floor
                )
                .unwrap(),
            FixedDecimal::parse("95000.12").unwrap()
        );
        assert_eq!(
            rules
                .quantize_quote_size(
                    FixedDecimal::parse("95000.129").unwrap(),
                    RoundingMode::Floor
                )
                .unwrap(),
            FixedDecimal::parse("95000.1").unwrap()
        );
        assert_eq!(
            rules
                .quantize_base_size(FixedDecimal::parse("0.12349").unwrap(), RoundingMode::Ceil)
                .unwrap(),
            FixedDecimal::parse("0.1235").unwrap()
        );
    }

    #[test]
    fn validate_order_bounds_checks_all_conditions_and_u256_notional() {
        let mut rules = sample_rules();
        rules.status = PairStatus::Inactive;
        assert_eq!(
            rules.validate_order_bounds(
                FixedDecimal::parse("10000.00").unwrap(),
                FixedDecimal::parse("0.001").unwrap(),
            ),
            Err(DomainError::InactivePair)
        );

        rules.status = PairStatus::Active;
        assert_eq!(
            rules.validate_order_bounds(
                FixedDecimal::parse("10000.005").unwrap(),
                FixedDecimal::parse("0.001").unwrap(),
            ),
            Err(DomainError::UnalignedPrice)
        );
        assert_eq!(
            rules.validate_order_bounds(
                FixedDecimal::parse("10000.00").unwrap(),
                FixedDecimal::parse("0.00105").unwrap(),
            ),
            Err(DomainError::UnalignedSize)
        );
        assert_eq!(
            rules.validate_order_bounds(
                FixedDecimal::parse("10000.00").unwrap(),
                FixedDecimal::parse("0.0009").unwrap(),
            ),
            Err(DomainError::BelowMinOrderSize)
        );
        assert_eq!(
            rules.validate_order_bounds(
                FixedDecimal::parse("5000.00").unwrap(),
                FixedDecimal::parse("0.001").unwrap(),
            ),
            Err(DomainError::BelowMinNotional)
        );
        assert!(
            rules
                .validate_order_bounds(
                    FixedDecimal::parse("10000.00").unwrap(),
                    FixedDecimal::parse("0.001").unwrap(),
                )
                .is_ok()
        );

        // U256 notional edge case: huge product without intermediate overflow
        let high_rules = PairRules::new(
            TradingPair::parse("ETH-EUR").unwrap(),
            FixedDecimal::from_parts(1, 20).unwrap(),
            FixedDecimal::from_parts(1, 20).unwrap(),
            FixedDecimal::from_parts(1, 20).unwrap(),
            FixedDecimal::from_parts(1, 20).unwrap(),
            FixedDecimal::from_parts(1, 28).unwrap(),
            PairStatus::Active,
        )
        .unwrap();
        let big = FixedDecimal::from_parts(10u128.pow(38), 0).unwrap();
        assert!(high_rules.validate_order_bounds(big, big).is_ok());
    }
}
