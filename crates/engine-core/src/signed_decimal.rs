//! Décimal signé exact basé sur `domain::FixedDecimal` (`REQ-RSK-001`, `REQ-OPS2-003`).
//!
//! Garantit l'invariant canonique strict `-0 == +0` (`magnitude.is_zero() => !negative`).
//! Conversion vers `f64` à sens unique uniquement (`to_f64_approx`) ; zéro `from_f64`.

use std::cmp::Ordering;
use std::fmt;

use domain::{DomainError, FixedDecimal, RoundingMode};

/// Mode d'arrondi signé orienté sur la droite réelle (jamais tronqué vers zéro sans intention).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SignedRoundingMode {
    /// Arrondi conservateur vers `-∞` (PnL réalisé / latent).
    FloorNegInf,
    /// Arrondi conservateur vers `+∞` (base de coût et frais WAP).
    CeilPosInf,
}

/// Décimal signé exact normalisé canoniquement (`-0 == +0`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SignedDecimal {
    magnitude: FixedDecimal,
    negative: bool,
}

impl Default for SignedDecimal {
    fn default() -> Self {
        Self::ZERO
    }
}

impl From<FixedDecimal> for SignedDecimal {
    fn from(value: FixedDecimal) -> Self {
        Self::from_unsigned(value)
    }
}

impl Ord for SignedDecimal {
    fn cmp(&self, other: &Self) -> Ordering {
        match (self.negative, other.negative) {
            (true, false) => Ordering::Less,
            (false, true) => Ordering::Greater,
            (false, false) => self.magnitude.cmp(&other.magnitude),
            (true, true) => other.magnitude.cmp(&self.magnitude),
        }
    }
}

impl PartialOrd for SignedDecimal {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl SignedDecimal {
    /// Constante canonique représentant `0` (non négatif).
    pub const ZERO: Self = Self {
        magnitude: FixedDecimal::ZERO,
        negative: false,
    };

    /// Construit un `SignedDecimal` depuis `(magnitude, negative)` en normalisant `-0` en `ZERO`.
    #[inline]
    pub const fn from_parts(magnitude: FixedDecimal, negative: bool) -> Self {
        if magnitude.is_zero() {
            Self::ZERO
        } else {
            Self {
                magnitude,
                negative,
            }
        }
    }

    /// Construit un `SignedDecimal` non négatif depuis un `FixedDecimal`.
    #[inline]
    pub const fn from_unsigned(magnitude: FixedDecimal) -> Self {
        Self::from_parts(magnitude, false)
    }

    /// Parse strict d'une chaîne décimale signée (sans `.trim()`, préfixe `'-'` optionnel uniquement,
    /// zéro `'+'`, zéro notation scientifique, `"-0"` / `"-0.00"` normalisés en `ZERO`).
    pub fn parse(s: &str) -> Result<Self, DomainError> {
        if s.is_empty() {
            return Err(DomainError::EmptyDecimal);
        }
        if let Some(rest) = s.strip_prefix('-') {
            if rest.is_empty() || rest.starts_with('-') || rest.starts_with('+') {
                return Err(DomainError::InvalidDecimalFormat);
            }
            let mag = FixedDecimal::parse(rest)?;
            Ok(Self::from_parts(mag, true))
        } else {
            let mag = FixedDecimal::parse(s)?;
            Ok(Self::from_unsigned(mag))
        }
    }

    /// Magnitude non négative normalisée.
    #[inline]
    pub const fn magnitude(&self) -> FixedDecimal {
        self.magnitude
    }

    /// Indique si la valeur est strictement négative (`< 0`).
    #[inline]
    pub const fn is_negative(&self) -> bool {
        self.negative
    }

    /// Indique si la valeur est exactement nulle (`== 0`).
    #[inline]
    pub const fn is_zero(&self) -> bool {
        self.magnitude.is_zero()
    }

    /// Indique si la valeur est strictement positive (`> 0`).
    #[inline]
    pub const fn is_positive(&self) -> bool {
        !self.negative && !self.magnitude.is_zero()
    }

    /// Valeur absolue sous forme de `SignedDecimal` non négatif.
    #[inline]
    pub const fn abs(self) -> Self {
        Self {
            magnitude: self.magnitude,
            negative: false,
        }
    }

    /// Opposé exact (`ZERO` reste `ZERO` non négatif).
    #[inline]
    pub const fn negate(self) -> Self {
        if self.magnitude.is_zero() {
            Self::ZERO
        } else {
            Self {
                magnitude: self.magnitude,
                negative: !self.negative,
            }
        }
    }

    /// Formate en chaîne canonique exacte sans `"-0"`, zéros traînants ni notation scientifique.
    pub fn to_canonical_string(&self) -> String {
        if self.negative {
            format!("-{}", self.magnitude.to_canonical_string())
        } else {
            self.magnitude.to_canonical_string()
        }
    }

    /// Conversion à sens unique vers `f64` (statistiques / télémétrie non monétaire uniquement).
    #[inline]
    pub fn to_f64_approx(&self) -> f64 {
        let approx = self.magnitude.to_f64_approx();
        if self.negative { -approx } else { approx }
    }

    /// Addition exacte vérifiée.
    pub fn checked_add(self, rhs: Self) -> Result<Self, DomainError> {
        if self.negative == rhs.negative {
            let mag = self.magnitude.checked_add(rhs.magnitude)?;
            Ok(Self::from_parts(mag, self.negative))
        } else {
            match self.magnitude.cmp(&rhs.magnitude) {
                Ordering::Equal => Ok(Self::ZERO),
                Ordering::Greater => {
                    let mag = self.magnitude.checked_sub(rhs.magnitude)?;
                    Ok(Self::from_parts(mag, self.negative))
                }
                Ordering::Less => {
                    let mag = rhs.magnitude.checked_sub(self.magnitude)?;
                    Ok(Self::from_parts(mag, rhs.negative))
                }
            }
        }
    }

    /// Soustraction exacte vérifiée.
    pub fn checked_sub(self, rhs: Self) -> Result<Self, DomainError> {
        self.checked_add(rhs.negate())
    }

    /// Multiplication exacte vérifiée.
    pub fn checked_mul(self, rhs: Self) -> Result<Self, DomainError> {
        let mag = self.magnitude.checked_mul(rhs.magnitude)?;
        Ok(Self::from_parts(mag, self.negative ^ rhs.negative))
    }

    #[inline]
    fn magnitude_rounding_mode(result_negative: bool, mode: SignedRoundingMode) -> RoundingMode {
        match (result_negative, mode) {
            (false, SignedRoundingMode::FloorNegInf) | (true, SignedRoundingMode::CeilPosInf) => {
                RoundingMode::Floor
            }
            (false, SignedRoundingMode::CeilPosInf) | (true, SignedRoundingMode::FloorNegInf) => {
                RoundingMode::Ceil
            }
        }
    }

    /// Multiplication arrondie vers `-∞` (`FloorNegInf`) ou `+∞` (`CeilPosInf`) à `scale_out`.
    pub fn checked_mul_rounded(
        self,
        rhs: Self,
        scale_out: u8,
        mode: SignedRoundingMode,
    ) -> Result<Self, DomainError> {
        let result_negative = self.negative ^ rhs.negative;
        let mag_mode = Self::magnitude_rounding_mode(result_negative, mode);
        let mag = self
            .magnitude
            .checked_mul_rounded(rhs.magnitude, scale_out, mag_mode)?;
        Ok(Self::from_parts(mag, result_negative))
    }

    /// Division arrondie vers `-∞` (`FloorNegInf`) ou `+∞` (`CeilPosInf`) à `scale_out`.
    pub fn checked_div(
        self,
        rhs: Self,
        scale_out: u8,
        mode: SignedRoundingMode,
    ) -> Result<Self, DomainError> {
        let result_negative = self.negative ^ rhs.negative;
        let mag_mode = Self::magnitude_rounding_mode(result_negative, mode);
        let mag = self
            .magnitude
            .checked_div(rhs.magnitude, scale_out, mag_mode)?;
        Ok(Self::from_parts(mag, result_negative))
    }
}

impl fmt::Display for SignedDecimal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_canonical_string())
    }
}

impl serde::Serialize for SignedDecimal {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.to_canonical_string())
    }
}

impl<'de> serde::Deserialize<'de> for SignedDecimal {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct SignedDecimalVisitor;

        impl<'de> serde::de::Visitor<'de> for SignedDecimalVisitor {
            type Value = SignedDecimal;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a canonical signed decimal string")
            }

            fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<Self::Value, E> {
                SignedDecimal::parse(value).map_err(serde::de::Error::custom)
            }
        }

        deserializer.deserialize_str(SignedDecimalVisitor)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};

    use super::*;

    fn hash_of<T: Hash>(v: &T) -> u64 {
        let mut h = DefaultHasher::new();
        v.hash(&mut h);
        h.finish()
    }

    #[test]
    fn zero_normalization_and_ord() {
        let neg_zero = SignedDecimal::from_parts(FixedDecimal::ZERO, true);
        let parsed_neg_zero = SignedDecimal::parse("-0").unwrap();
        let parsed_neg_zero_frac = SignedDecimal::parse("-0.00").unwrap();
        let pos_zero = SignedDecimal::ZERO;

        for z in [neg_zero, parsed_neg_zero, parsed_neg_zero_frac, pos_zero] {
            assert_eq!(z, SignedDecimal::ZERO);
            assert!(!z.is_negative());
            assert!(!z.is_positive());
            assert!(z.is_zero());
            assert_eq!(z.magnitude(), FixedDecimal::ZERO);
            assert_eq!(z.to_canonical_string(), "0");
            assert_eq!(z.to_string(), "0");
            assert_eq!(hash_of(&z), hash_of(&SignedDecimal::ZERO));
            assert_eq!(z.negate(), SignedDecimal::ZERO);
            assert!(!z.negate().is_negative());
            assert!(!z.to_f64_approx().is_sign_negative());
        }

        let m10 = SignedDecimal::parse("-10.50").unwrap();
        let m2 = SignedDecimal::parse("-2.5").unwrap();
        let p2 = SignedDecimal::parse("2.500").unwrap();
        let p10 = SignedDecimal::parse("10.5").unwrap();

        assert!(m10 < m2);
        assert!(m2 < pos_zero);
        assert!(pos_zero < p2);
        assert!(p2 < p10);
        assert_eq!(m2.abs(), p2);
        assert_eq!(m2.negate(), p2);
        assert_eq!(p2.negate(), m2);
        assert_eq!(m10.to_canonical_string(), "-10.5");
        assert!(m10.is_negative());
        assert!(!m10.is_positive());
        assert!(p10.is_positive());
        assert!(!p10.is_negative());
    }

    #[test]
    fn strict_parse_and_rejections() {
        assert_eq!(SignedDecimal::parse(""), Err(DomainError::EmptyDecimal));
        for bad in [
            " 1", "1 ", "- 1", "+1", "+0", ".5", "-.5", "5.", "-5.", "1e-5", "-1e-5", "1E5", "-",
            "--1", "-+1", "1.2.3", "-1.2.3",
        ] {
            assert_eq!(
                SignedDecimal::parse(bad),
                Err(DomainError::InvalidDecimalFormat),
                "expected InvalidDecimalFormat for {bad:?}"
            );
        }

        let too_long = format!("-0.{}1", "0".repeat(28));
        assert_eq!(
            SignedDecimal::parse(&too_long),
            Err(DomainError::ScaleOverflow)
        );
        let max_scale = format!("-0.{}1", "0".repeat(27));
        let parsed = SignedDecimal::parse(&max_scale).unwrap();
        assert!(parsed.is_negative());
        assert_eq!(parsed.to_canonical_string(), max_scale);
    }

    #[test]
    fn checked_add_sub_mul_exact() {
        let a = SignedDecimal::parse("12.34").unwrap();
        let b = SignedDecimal::parse("-20.00").unwrap();
        let c = SignedDecimal::parse("-7.66").unwrap();

        assert_eq!(a.checked_add(b).unwrap(), c);
        assert_eq!(b.checked_add(a).unwrap(), c);
        assert_eq!(a.checked_add(a.negate()).unwrap(), SignedDecimal::ZERO);
        assert!(!a.checked_add(a.negate()).unwrap().is_negative());

        assert_eq!(
            a.checked_sub(b).unwrap(),
            SignedDecimal::parse("32.34").unwrap()
        );
        assert_eq!(
            b.checked_sub(a).unwrap(),
            SignedDecimal::parse("-32.34").unwrap()
        );
        assert_eq!(b.checked_sub(b).unwrap(), SignedDecimal::ZERO);

        assert_eq!(
            a.checked_mul(SignedDecimal::parse("-2").unwrap()).unwrap(),
            SignedDecimal::parse("-24.68").unwrap()
        );
        assert_eq!(
            b.checked_mul(SignedDecimal::parse("-0.5").unwrap())
                .unwrap(),
            SignedDecimal::parse("10").unwrap()
        );
        assert_eq!(
            b.checked_mul(SignedDecimal::ZERO).unwrap(),
            SignedDecimal::ZERO
        );
        assert!(!b.checked_mul(SignedDecimal::ZERO).unwrap().is_negative());
    }

    #[test]
    fn checked_mul_rounded_and_div_signed_modes() {
        let pos_a = SignedDecimal::parse("1.2345").unwrap();
        let neg_a = pos_a.negate();
        let pos_b = SignedDecimal::parse("2.3456").unwrap(); // exact prod = 2.8956432

        assert_eq!(
            pos_a
                .checked_mul_rounded(pos_b, 4, SignedRoundingMode::FloorNegInf)
                .unwrap(),
            SignedDecimal::parse("2.8956").unwrap()
        );
        assert_eq!(
            pos_a
                .checked_mul_rounded(pos_b, 4, SignedRoundingMode::CeilPosInf)
                .unwrap(),
            SignedDecimal::parse("2.8957").unwrap()
        );
        assert_eq!(
            neg_a
                .checked_mul_rounded(pos_b, 4, SignedRoundingMode::FloorNegInf)
                .unwrap(),
            SignedDecimal::parse("-2.8957").unwrap()
        );
        assert_eq!(
            neg_a
                .checked_mul_rounded(pos_b, 4, SignedRoundingMode::CeilPosInf)
                .unwrap(),
            SignedDecimal::parse("-2.8956").unwrap()
        );

        let neg_tiny = SignedDecimal::parse("-0.0001").unwrap();
        let one = SignedDecimal::parse("1").unwrap();
        let floor_tiny = neg_tiny
            .checked_mul_rounded(one, 2, SignedRoundingMode::FloorNegInf)
            .unwrap();
        let ceil_tiny = neg_tiny
            .checked_mul_rounded(one, 2, SignedRoundingMode::CeilPosInf)
            .unwrap();
        assert_eq!(floor_tiny, SignedDecimal::parse("-0.01").unwrap());
        assert_eq!(ceil_tiny, SignedDecimal::ZERO);
        assert!(!ceil_tiny.is_negative());

        // Exact division does not overshoot in either rounding mode.
        let neg_six = SignedDecimal::parse("-6").unwrap();
        let two = SignedDecimal::parse("2").unwrap();
        assert_eq!(
            neg_six
                .checked_div(two, 4, SignedRoundingMode::FloorNegInf)
                .unwrap(),
            SignedDecimal::parse("-3").unwrap()
        );
        assert_eq!(
            neg_six
                .checked_div(two, 4, SignedRoundingMode::CeilPosInf)
                .unwrap(),
            SignedDecimal::parse("-3").unwrap()
        );

        // Non-exact signed division.
        let neg_one = SignedDecimal::parse("-1").unwrap();
        let three = SignedDecimal::parse("3").unwrap();
        assert_eq!(
            neg_one
                .checked_div(three, 6, SignedRoundingMode::FloorNegInf)
                .unwrap(),
            SignedDecimal::parse("-0.333334").unwrap()
        );
        assert_eq!(
            neg_one
                .checked_div(three, 6, SignedRoundingMode::CeilPosInf)
                .unwrap(),
            SignedDecimal::parse("-0.333333").unwrap()
        );
        assert_eq!(
            neg_one
                .checked_div(three.negate(), 6, SignedRoundingMode::FloorNegInf)
                .unwrap(),
            SignedDecimal::parse("0.333333").unwrap()
        );
        assert_eq!(
            neg_one
                .checked_div(three.negate(), 6, SignedRoundingMode::CeilPosInf)
                .unwrap(),
            SignedDecimal::parse("0.333334").unwrap()
        );

        // Division errors.
        assert_eq!(
            one.checked_div(SignedDecimal::ZERO, 4, SignedRoundingMode::FloorNegInf),
            Err(DomainError::DivisionByZero)
        );
        assert_eq!(
            one.checked_div(two, 29, SignedRoundingMode::CeilPosInf),
            Err(DomainError::ScaleOverflow)
        );
        assert_eq!(
            SignedDecimal::ZERO.checked_div(
                SignedDecimal::ZERO,
                4,
                SignedRoundingMode::FloorNegInf
            ),
            Err(DomainError::DivisionByZero)
        );
        assert_eq!(
            SignedDecimal::ZERO.checked_mul_rounded(one, 29, SignedRoundingMode::FloorNegInf),
            Err(DomainError::ScaleOverflow)
        );
    }

    #[test]
    fn serde_round_trip_and_to_f64_approx() {
        for raw in ["0", "-0", "-0.00", "42.500", "-123.4500"] {
            let val = SignedDecimal::parse(raw).unwrap();
            let json = serde_json::to_string(&val).unwrap();
            if raw == "-0" || raw == "-0.00" {
                assert_eq!(json, "\"0\"");
            }
            let decoded: SignedDecimal = serde_json::from_str(&json).unwrap();
            assert_eq!(decoded, val);
            assert_eq!(decoded.is_negative(), val.is_negative());
        }

        assert!(serde_json::from_str::<SignedDecimal>("\"+1.0\"").is_err());
        assert!(serde_json::from_str::<SignedDecimal>("\"1e-3\"").is_err());
        assert!(serde_json::from_str::<SignedDecimal>("1.5").is_err());

        let approx = SignedDecimal::parse("-12.75").unwrap().to_f64_approx();
        assert!((approx + 12.75).abs() < 1e-12);
    }
}
