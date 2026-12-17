//! Représentation décimale exacte `FixedDecimal` et modes d'arrondi (`REQ-DOM-002`, `REQ-DOM-003`, `REQ-DOM-004`, `REQ-DOM-005`, `REQ-DOM-006`, `REQ-DOM-007`, `REQ-DOM-013`).

use std::cmp::Ordering;
use std::fmt;

use crate::DomainError;
use crate::u256::U256;

/// Échelle décimale maximale supportée par `FixedDecimal`.
pub const MAX_DECIMAL_SCALE: u8 = 28;

/// Mode d'arrondi déterministe pour multiplication/division arrondie et quantification.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RoundingMode {
    Floor,
    Ceil,
}

/// Décimal non négatif exact normalisé canoniquement (`scale <= 28`, sans zéros traînants).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct FixedDecimal {
    mantissa: u128,
    scale: u8,
}

impl Ord for FixedDecimal {
    fn cmp(&self, other: &Self) -> Ordering {
        if self.scale == other.scale {
            return self.mantissa.cmp(&other.mantissa);
        }
        let lhs = U256::mul_u128(self.mantissa, 10u128.pow(other.scale as u32));
        let rhs = U256::mul_u128(other.mantissa, 10u128.pow(self.scale as u32));
        lhs.cmp(&rhs)
    }
}

impl PartialOrd for FixedDecimal {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl FixedDecimal {
    /// Constante canonique représentant `0`.
    pub const ZERO: Self = Self {
        mantissa: 0,
        scale: 0,
    };

    fn normalize_u128(mut mantissa: u128, mut scale: u8) -> Result<Self, DomainError> {
        if mantissa == 0 {
            return Ok(Self::ZERO);
        }
        while scale > 0 && mantissa.is_multiple_of(10) {
            mantissa /= 10;
            scale -= 1;
        }
        if scale > MAX_DECIMAL_SCALE {
            return Err(DomainError::ScaleOverflow);
        }
        Ok(Self { mantissa, scale })
    }

    fn normalize_u256(mut val: U256, mut scale: u16) -> Result<Self, DomainError> {
        if val.is_zero() {
            return Ok(Self::ZERO);
        }
        while scale > 0 {
            let (q, rem) = val.div_rem_u64(10);
            if rem == 0 {
                val = q;
                scale -= 1;
            } else {
                break;
            }
        }
        if scale > MAX_DECIMAL_SCALE as u16 {
            return Err(DomainError::ScaleOverflow);
        }
        let mantissa = val.to_u128().ok_or(DomainError::Overflow)?;
        Ok(Self {
            mantissa,
            scale: scale as u8,
        })
    }

    /// Construit un `FixedDecimal` depuis `(mantissa, scale)` en appliquant la normalisation canonique.
    pub fn from_parts(mantissa: u128, scale: u8) -> Result<Self, DomainError> {
        if scale > MAX_DECIMAL_SCALE {
            return Err(DomainError::ScaleOverflow);
        }
        Self::normalize_u128(mantissa, scale)
    }

    /// Parse strict d'une chaîne décimale non négative sans `.trim()` ni notation scientifique (`REQ-DOM-003`).
    pub fn parse(s: &str) -> Result<Self, DomainError> {
        if s.is_empty() {
            return Err(DomainError::EmptyDecimal);
        }
        if s.starts_with('.')
            || s.ends_with('.')
            || !s.bytes().all(|b| b.is_ascii_digit() || b == b'.')
        {
            return Err(DomainError::InvalidDecimalFormat);
        }

        match s.split_once('.') {
            Some((int_part, frac_part)) => {
                if int_part.is_empty() || frac_part.is_empty() || frac_part.contains('.') {
                    return Err(DomainError::InvalidDecimalFormat);
                }
                if frac_part.len() > MAX_DECIMAL_SCALE as usize {
                    return Err(DomainError::ScaleOverflow);
                }
                let mut mantissa = 0u128;
                for b in int_part.bytes().chain(frac_part.bytes()) {
                    let digit = (b - b'0') as u128;
                    mantissa = mantissa
                        .checked_mul(10)
                        .and_then(|v| v.checked_add(digit))
                        .ok_or(DomainError::Overflow)?;
                }
                Self::normalize_u128(mantissa, frac_part.len() as u8)
            }
            None => {
                let mut mantissa = 0u128;
                for b in s.bytes() {
                    let digit = (b - b'0') as u128;
                    mantissa = mantissa
                        .checked_mul(10)
                        .and_then(|v| v.checked_add(digit))
                        .ok_or(DomainError::Overflow)?;
                }
                Self::normalize_u128(mantissa, 0)
            }
        }
    }

    /// Parse strict rejetant en outre toute valeur nulle (`> 0`, `REQ-DOM-003`).
    pub fn parse_positive(s: &str) -> Result<Self, DomainError> {
        let parsed = Self::parse(s)?;
        if parsed.is_zero() {
            return Err(DomainError::ZeroNotAllowed);
        }
        Ok(parsed)
    }

    /// Retourne la mantisse normalisée.
    #[inline]
    pub const fn mantissa(&self) -> u128 {
        self.mantissa
    }

    /// Retourne l'échelle décimale normalisée (`0..=28`).
    #[inline]
    pub const fn scale(&self) -> u8 {
        self.scale
    }

    /// Indique si la valeur est exactement nulle.
    #[inline]
    pub const fn is_zero(&self) -> bool {
        self.mantissa == 0
    }

    /// Formate en chaîne décimale canonique sans zéros traînants ni notation scientifique (`REQ-DOM-004`).
    pub fn to_canonical_string(&self) -> String {
        if self.mantissa == 0 {
            return "0".to_string();
        }
        if self.scale == 0 {
            return self.mantissa.to_string();
        }
        let factor = 10u128.pow(self.scale as u32);
        let int_part = self.mantissa / factor;
        let frac_part = self.mantissa % factor;
        let width = self.scale as usize;
        format!("{int_part}.{frac_part:0width$}")
    }

    /// Conversion à sens unique vers `f64` réservée aux calculs statistiques de `diagnostics` (`REQ-DOM-007`).
    #[inline]
    pub fn to_f64_approx(&self) -> f64 {
        (self.mantissa as f64) / 10f64.powi(self.scale as i32)
    }

    /// Addition exacte vérifiée (`REQ-DOM-005`).
    pub fn checked_add(self, rhs: Self) -> Result<Self, DomainError> {
        let target_scale = self.scale.max(rhs.scale);
        let a = U256::mul_u128(
            self.mantissa,
            10u128.pow((target_scale - self.scale) as u32),
        );
        let b = U256::mul_u128(rhs.mantissa, 10u128.pow((target_scale - rhs.scale) as u32));
        let sum = a.checked_add(b).ok_or(DomainError::Overflow)?;
        Self::normalize_u256(sum, target_scale as u16)
    }

    /// Soustraction exacte vérifiée (`Err(Underflow)` si `self < rhs`, `REQ-DOM-005`).
    pub fn checked_sub(self, rhs: Self) -> Result<Self, DomainError> {
        let target_scale = self.scale.max(rhs.scale);
        let a = U256::mul_u128(
            self.mantissa,
            10u128.pow((target_scale - self.scale) as u32),
        );
        let b = U256::mul_u128(rhs.mantissa, 10u128.pow((target_scale - rhs.scale) as u32));
        let diff = a.checked_sub(b).ok_or(DomainError::Underflow)?;
        Self::normalize_u256(diff, target_scale as u16)
    }

    /// Multiplication exacte via `U256` avec normalisation avant vérification `scale <= 28` et `u128` (`REQ-DOM-005`).
    pub fn checked_mul(self, rhs: Self) -> Result<Self, DomainError> {
        let prod = U256::mul_u128(self.mantissa, rhs.mantissa);
        let raw_scale = (self.scale as u16) + (rhs.scale as u16);
        Self::normalize_u256(prod, raw_scale)
    }

    /// Multiplication arrondie à `scale_out` selon `mode` via `U256` (`REQ-DOM-005`).
    pub fn checked_mul_rounded(
        self,
        rhs: Self,
        scale_out: u8,
        mode: RoundingMode,
    ) -> Result<Self, DomainError> {
        if scale_out > MAX_DECIMAL_SCALE {
            return Err(DomainError::ScaleOverflow);
        }
        let prod = U256::mul_u128(self.mantissa, rhs.mantissa);
        if prod.is_zero() {
            return Ok(Self::ZERO);
        }

        let raw_scale = (self.scale as u16) + (rhs.scale as u16);
        let target_scale = scale_out as u16;
        if raw_scale <= target_scale {
            let diff = (target_scale - raw_scale) as u32;
            let scaled = prod.checked_mul_u128(10u128.pow(diff))?;
            Self::normalize_u256(scaled, target_scale)
        } else {
            let diff = (raw_scale - target_scale) as u32;
            let den = U256::pow10(diff)?;
            let (mut q, rem) = U256::div_rem_u256(prod, den)?;
            if mode == RoundingMode::Ceil && !rem.is_zero() {
                q = q.checked_add(U256::ONE).ok_or(DomainError::Overflow)?;
            }
            Self::normalize_u256(q, target_scale)
        }
    }

    /// Division exacte arrondie à `scale_out` selon `mode` via `U256` (`REQ-DOM-005`).
    pub fn checked_div(
        self,
        rhs: Self,
        scale_out: u8,
        mode: RoundingMode,
    ) -> Result<Self, DomainError> {
        if rhs.is_zero() {
            return Err(DomainError::DivisionByZero);
        }
        if scale_out > MAX_DECIMAL_SCALE {
            return Err(DomainError::ScaleOverflow);
        }
        if self.is_zero() {
            return Ok(Self::ZERO);
        }

        let shift = (scale_out as i32) + (rhs.scale as i32) - (self.scale as i32);
        let den = U256::from_u128(rhs.mantissa);

        let (mut q, rem) = if shift < 0 {
            let neg = (-shift) as u32;
            let scaled_den = U256::mul_u128(rhs.mantissa, 10u128.pow(neg));
            U256::div_rem_u256(U256::from_u128(self.mantissa), scaled_den)?
        } else {
            let shift_u = shift as u32;
            let (q0, mut rem_cur) = U256::div_rem_u256(U256::from_u128(self.mantissa), den)?;
            let pow_total = U256::pow10(shift_u)?;
            let mut q_acc = q0.checked_mul_u256(pow_total)?;

            if shift_u > 0 {
                let k1 = shift_u.min(38);
                let k2 = shift_u - k1;

                let (q1, rem1) =
                    U256::div_rem_u256(rem_cur.checked_mul_u128(10u128.pow(k1))?, den)?;
                let q1_scaled = q1.checked_mul_u128(10u128.pow(k2))?;
                q_acc = q_acc.checked_add(q1_scaled).ok_or(DomainError::Overflow)?;
                rem_cur = rem1;

                if k2 > 0 {
                    let (q2, rem2) =
                        U256::div_rem_u256(rem_cur.checked_mul_u128(10u128.pow(k2))?, den)?;
                    q_acc = q_acc.checked_add(q2).ok_or(DomainError::Overflow)?;
                    rem_cur = rem2;
                }
            }

            (q_acc, rem_cur)
        };

        if mode == RoundingMode::Ceil && !rem.is_zero() {
            q = q.checked_add(U256::ONE).ok_or(DomainError::Overflow)?;
        }
        Self::normalize_u256(q, scale_out as u16)
    }

    /// Quantifie `self` au multiple de `step` le plus proche dans le sens `mode` (`REQ-DOM-006`).
    pub fn quantize(self, step: Self, mode: RoundingMode) -> Result<Self, DomainError> {
        if step.is_zero() {
            return Err(DomainError::DivisionByZero);
        }
        if self.is_zero() {
            return Ok(Self::ZERO);
        }
        let common_scale = self.scale.max(step.scale);
        let a = U256::mul_u128(
            self.mantissa,
            10u128.pow((common_scale - self.scale) as u32),
        );
        let b = U256::mul_u128(
            step.mantissa,
            10u128.pow((common_scale - step.scale) as u32),
        );
        let (mut q, rem) = U256::div_rem_u256(a, b)?;
        if mode == RoundingMode::Ceil && !rem.is_zero() {
            q = q.checked_add(U256::ONE).ok_or(DomainError::Overflow)?;
        }
        let aligned = q.checked_mul_u256(b)?;
        Self::normalize_u256(aligned, common_scale as u16)
    }

    /// Vérifie sans débordement intermédiaire si `self` est un multiple exact de `step`.
    pub(crate) fn is_multiple_of(self, step: Self) -> Result<bool, DomainError> {
        if step.is_zero() {
            return Err(DomainError::DivisionByZero);
        }
        if self.is_zero() {
            return Ok(true);
        }
        let common_scale = self.scale.max(step.scale);
        let a = U256::mul_u128(
            self.mantissa,
            10u128.pow((common_scale - self.scale) as u32),
        );
        let b = U256::mul_u128(
            step.mantissa,
            10u128.pow((common_scale - step.scale) as u32),
        );
        let (_, rem) = U256::div_rem_u256(a, b)?;
        Ok(rem.is_zero())
    }
}

impl fmt::Display for FixedDecimal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_canonical_string())
    }
}

#[cfg(feature = "serde")]
impl serde::Serialize for FixedDecimal {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.to_canonical_string())
    }
}

#[cfg(feature = "serde")]
impl<'de> serde::Deserialize<'de> for FixedDecimal {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct FixedDecimalVisitor;

        impl<'de> serde::de::Visitor<'de> for FixedDecimalVisitor {
            type Value = FixedDecimal;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a non-negative canonical decimal string")
            }

            fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<Self::Value, E> {
                FixedDecimal::parse(value).map_err(serde::de::Error::custom)
            }
        }

        deserializer.deserialize_str(FixedDecimalVisitor)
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
    fn canonical_normalization_eq_ord_and_hash() {
        let a = FixedDecimal::parse("1.5000").unwrap();
        let b = FixedDecimal::parse("1.5").unwrap();
        assert_eq!(a, b);
        assert_eq!(a.mantissa(), 15);
        assert_eq!(a.scale(), 1);
        assert_eq!(hash_of(&a), hash_of(&b));
        assert_eq!(a.to_canonical_string(), "1.5");

        let five = FixedDecimal::parse("5.00").unwrap();
        assert_eq!(five.mantissa(), 5);
        assert_eq!(five.scale(), 0);
        assert_eq!(five.to_canonical_string(), "5");

        let zero = FixedDecimal::parse("0.000").unwrap();
        assert_eq!(zero, FixedDecimal::ZERO);
        assert_eq!(zero.mantissa(), 0);
        assert_eq!(zero.scale(), 0);
        assert_eq!(zero.to_string(), "0");

        let ten = FixedDecimal::parse("10").unwrap();
        let two_half = FixedDecimal::parse("2.5").unwrap();
        assert!(ten > two_half);
        assert!(two_half < ten);
        assert!(FixedDecimal::parse("0.001").unwrap() < FixedDecimal::parse("0.01").unwrap());
    }

    #[test]
    fn strict_parse_and_rejections() {
        assert_eq!(FixedDecimal::parse(""), Err(DomainError::EmptyDecimal));
        assert_eq!(
            FixedDecimal::parse(" 1"),
            Err(DomainError::InvalidDecimalFormat)
        );
        assert_eq!(
            FixedDecimal::parse("1 "),
            Err(DomainError::InvalidDecimalFormat)
        );
        assert_eq!(
            FixedDecimal::parse("1 0"),
            Err(DomainError::InvalidDecimalFormat)
        );
        assert_eq!(
            FixedDecimal::parse(".5"),
            Err(DomainError::InvalidDecimalFormat)
        );
        assert_eq!(
            FixedDecimal::parse("5."),
            Err(DomainError::InvalidDecimalFormat)
        );
        assert_eq!(
            FixedDecimal::parse("-1"),
            Err(DomainError::InvalidDecimalFormat)
        );
        assert_eq!(
            FixedDecimal::parse("+1"),
            Err(DomainError::InvalidDecimalFormat)
        );
        assert_eq!(
            FixedDecimal::parse("1e-5"),
            Err(DomainError::InvalidDecimalFormat)
        );
        assert_eq!(
            FixedDecimal::parse("1E5"),
            Err(DomainError::InvalidDecimalFormat)
        );
        assert_eq!(
            FixedDecimal::parse("1.2.3"),
            Err(DomainError::InvalidDecimalFormat)
        );

        let too_many_frac = format!("0.{}1", "0".repeat(28));
        assert_eq!(
            FixedDecimal::parse(&too_many_frac),
            Err(DomainError::ScaleOverflow)
        );
        let too_many_trailing_zeros = format!("1.{}", "0".repeat(29));
        assert_eq!(
            FixedDecimal::parse(&too_many_trailing_zeros),
            Err(DomainError::ScaleOverflow)
        );

        let max_scale = format!("0.{}1", "0".repeat(27));
        let parsed = FixedDecimal::parse(&max_scale).unwrap();
        assert_eq!(parsed.scale(), 28);
        assert_eq!(parsed.mantissa(), 1);
        assert_eq!(parsed.to_canonical_string(), max_scale);

        assert_eq!(
            FixedDecimal::parse("340282366920938463463374607431768211456"),
            Err(DomainError::Overflow)
        );
        assert_eq!(
            FixedDecimal::parse_positive("0.000"),
            Err(DomainError::ZeroNotAllowed)
        );
        assert!(FixedDecimal::parse_positive("0.0001").is_ok());
    }

    #[test]
    fn checked_add_sub_mul_u256_normalization() {
        let a = FixedDecimal::parse("12.340").unwrap();
        let b = FixedDecimal::parse("0.66").unwrap();
        assert_eq!(
            a.checked_add(b).unwrap(),
            FixedDecimal::parse("13").unwrap()
        );
        assert_eq!(
            a.checked_sub(b).unwrap(),
            FixedDecimal::parse("11.68").unwrap()
        );
        assert_eq!(b.checked_sub(a), Err(DomainError::Underflow));

        // Large intermediate u128 product that fits after U256 normalization:
        // 1e25 * 1e-20 = 1e5, even though 1e25 * 10^20 would overflow u128!
        let big = FixedDecimal::from_parts(10u128.pow(25), 0).unwrap();
        let tiny = FixedDecimal::from_parts(1, 20).unwrap();
        assert_eq!(
            big.checked_mul(tiny).unwrap(),
            FixedDecimal::from_parts(10u128.pow(5), 0).unwrap()
        );

        // Trailing zeros at scale > 28 normalize down to scale <= 28:
        let p1 = FixedDecimal::from_parts(5, 20).unwrap(); // 5e-20
        let p2 = FixedDecimal::from_parts(2, 20).unwrap(); // 2e-20 -> prod = 10e-40 = 1e-39 -> ScaleOverflow
        assert_eq!(p1.checked_mul(p2), Err(DomainError::ScaleOverflow));

        let p3 = FixedDecimal::from_parts(5, 15).unwrap(); // 5e-15
        let p4 = FixedDecimal::from_parts(2, 14).unwrap(); // 2e-14 -> raw scale 29, 10e-29 = 1e-28!
        assert_eq!(
            p3.checked_mul(p4).unwrap(),
            FixedDecimal::from_parts(1, 28).unwrap()
        );

        // Overflow after scale <= 28 check:
        let huge = FixedDecimal::from_parts(u128::MAX, 0).unwrap();
        let two = FixedDecimal::from_parts(2, 0).unwrap();
        assert_eq!(huge.checked_mul(two), Err(DomainError::Overflow));
    }

    #[test]
    fn checked_mul_rounded_and_div() {
        let a = FixedDecimal::parse("1.2345").unwrap();
        let b = FixedDecimal::parse("2.3456").unwrap(); // exact: 2.8956432
        assert_eq!(
            a.checked_mul_rounded(b, 4, RoundingMode::Floor).unwrap(),
            FixedDecimal::parse("2.8956").unwrap()
        );
        assert_eq!(
            a.checked_mul_rounded(b, 4, RoundingMode::Ceil).unwrap(),
            FixedDecimal::parse("2.8957").unwrap()
        );
        assert_eq!(
            a.checked_mul_rounded(b, 29, RoundingMode::Floor),
            Err(DomainError::ScaleOverflow)
        );

        let one = FixedDecimal::parse("1").unwrap();
        let three = FixedDecimal::parse("3").unwrap();
        assert_eq!(
            one.checked_div(three, 6, RoundingMode::Floor).unwrap(),
            FixedDecimal::parse("0.333333").unwrap()
        );
        assert_eq!(
            one.checked_div(three, 6, RoundingMode::Ceil).unwrap(),
            FixedDecimal::parse("0.333334").unwrap()
        );

        // Exact division normalizes trailing zeros:
        let six = FixedDecimal::parse("6").unwrap();
        let two = FixedDecimal::parse("2").unwrap();
        let div_exact = six.checked_div(two, 8, RoundingMode::Ceil).unwrap();
        assert_eq!(div_exact.scale(), 0);
        assert_eq!(div_exact.mantissa(), 3);

        // Large shift (shift = 56): 1 / 1e-28 = 1e28
        let tiny = FixedDecimal::from_parts(1, 28).unwrap();
        assert_eq!(
            one.checked_div(tiny, 28, RoundingMode::Floor).unwrap(),
            FixedDecimal::from_parts(10u128.pow(28), 0).unwrap()
        );

        // Negative shift (shift < 0): 0.0001 / 100 at scale_out = 2
        let small = FixedDecimal::parse("0.0001").unwrap();
        let hundred = FixedDecimal::parse("100").unwrap();
        assert_eq!(
            small.checked_div(hundred, 2, RoundingMode::Floor).unwrap(),
            FixedDecimal::ZERO
        );
        assert_eq!(
            small.checked_div(hundred, 2, RoundingMode::Ceil).unwrap(),
            FixedDecimal::parse("0.01").unwrap()
        );

        assert_eq!(
            one.checked_div(FixedDecimal::ZERO, 2, RoundingMode::Floor),
            Err(DomainError::DivisionByZero)
        );
        assert_eq!(
            one.checked_div(two, 29, RoundingMode::Floor),
            Err(DomainError::ScaleOverflow)
        );
    }

    #[test]
    fn quantize_and_to_f64_approx() {
        let price = FixedDecimal::parse("95000.123").unwrap();
        let step = FixedDecimal::parse("0.05").unwrap();
        assert_eq!(
            price.quantize(step, RoundingMode::Floor).unwrap(),
            FixedDecimal::parse("95000.1").unwrap()
        );
        assert_eq!(
            price.quantize(step, RoundingMode::Ceil).unwrap(),
            FixedDecimal::parse("95000.15").unwrap()
        );

        let exact = FixedDecimal::parse("95000.150").unwrap();
        assert_eq!(
            exact.quantize(step, RoundingMode::Floor).unwrap(),
            FixedDecimal::parse("95000.15").unwrap()
        );
        assert_eq!(
            exact.quantize(step, RoundingMode::Ceil).unwrap(),
            FixedDecimal::parse("95000.15").unwrap()
        );
        assert_eq!(
            price.quantize(FixedDecimal::ZERO, RoundingMode::Floor),
            Err(DomainError::DivisionByZero)
        );

        let approx = FixedDecimal::parse("123.45").unwrap().to_f64_approx();
        assert!((approx - 123.45).abs() < 1e-12);
    }
}
