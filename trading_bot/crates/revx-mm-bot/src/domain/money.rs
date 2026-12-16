//! Checked `u128` fixed-point decimal arithmetic, validated `TradingPair`, and dimensional money newtypes.
//!
//! Traceability:
//! - `REQ-CFG-005`: Validated `TradingPair` (`{ base, quote }`) and dynamic `pair_rules.min_quote_size` floor.
//! - `REQ-VEN-001`, `REQ-VEN-002`: `TradingPair::symbol_dash`, `TradingPair::symbol_slash`, and `PairRules::try_new` (`> 0`).
//! - `REQ-VEN-003`: Zero-float money arithmetic and canonical positive decimal wire string formatting.
//! - `REQ-VEN-004`: Asymmetric `CEIL` buy / `FLOOR` sell `quote_settle_step` settlement and downward buy alignment.

use std::fmt;

/// Validated spot trading pair resolved from `TARGET_BASE_CURRENCY` and `TARGET_FIAT_CURRENCY` (`REQ-CFG-005`, `REQ-VEN-001..002`).
///
/// Invariants: both `base` and `quote` are uppercase ASCII alphanumeric (`'A'..='Z' | '0'..='9'`),
/// length `2..=16`, and `base != quote`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TradingPair {
    base: String,
    quote: String,
}

impl TradingPair {
    /// Minimum permitted ticker length (`2` ASCII characters) (`REQ-CFG-005`).
    pub const MIN_CODE_LEN: usize = 2;

    /// Maximum permitted ticker length (`16` ASCII characters) (`REQ-CFG-005`).
    pub const MAX_CODE_LEN: usize = 16;

    /// Validates `base` and `quote` currency codes (`2..=16` uppercase ASCII alphanumeric, `base != quote`) (`REQ-CFG-005`).
    pub fn try_new(base: impl Into<String>, quote: impl Into<String>) -> Result<Self, String> {
        let base = base.into();
        let quote = quote.into();
        Self::validate_code(&base, "base")?;
        Self::validate_code(&quote, "quote")?;
        if base == quote {
            return Err(format!(
                "base currency `{base}` and quote currency `{quote}` must differ"
            ));
        }
        Ok(Self { base, quote })
    }

    fn validate_code(code: &str, label: &str) -> Result<(), String> {
        if !(Self::MIN_CODE_LEN..=Self::MAX_CODE_LEN).contains(&code.len()) {
            return Err(format!(
                "{label} currency `{code}` length {} outside {}..={}",
                code.len(),
                Self::MIN_CODE_LEN,
                Self::MAX_CODE_LEN
            ));
        }
        if !code
            .bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
        {
            return Err(format!(
                "{label} currency `{code}` must contain only uppercase ASCII alphanumeric characters"
            ));
        }
        Ok(())
    }

    /// Base asset currency ticker (e.g. from `TARGET_BASE_CURRENCY`).
    pub fn base(&self) -> &str {
        &self.base
    }

    /// Quote/fiat currency ticker (e.g. from `TARGET_FIAT_CURRENCY`).
    pub fn quote(&self) -> &str {
        &self.quote
    }

    /// Canonical hyphenated venue symbol `"{BASE}-{QUOTE}"` (`REQ-CFG-005`, `REQ-VEN-001`).
    pub fn symbol_dash(&self) -> String {
        format!("{}-{}", self.base, self.quote)
    }

    /// Slash-delimited pair metadata key `"{BASE}/{QUOTE}"` (`REQ-CFG-005`, `REQ-VEN-002`).
    pub fn symbol_slash(&self) -> String {
        format!("{}/{}", self.base, self.quote)
    }
}

impl fmt::Display for TradingPair {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}-{}", self.base, self.quote)
    }
}

/// Explicit directional rounding mode for price snapping and quantity/notional quantization (`REQ-VEN-003`, `REQ-STR-008`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RoundMode {
    /// Round strictly toward zero (`floor` on unsigned values).
    Down,
    /// Round strictly away from zero (`ceil` on unsigned values).
    Up,
}

/// Checked fixed-point decimal and dimensional money validation errors (`REQ-VEN-002`, `REQ-VEN-003`, `REQ-VEN-004`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MoneyError {
    /// Checked `u128` or scale (`> 28`) arithmetic overflowed.
    Overflow,
    /// Attempted division or quantization by a zero divisor/step.
    DivisionByZero,
    /// Input string violates strict non-negative decimal syntax.
    InvalidDecimalSyntax,
    /// Value must be strictly positive (`> 0`) for venue wire serialization or price/rule construction.
    NonPositiveValue,
    /// Subtrahend exceeded minuend in unsigned balance arithmetic.
    Underflow,
    /// Pair precision or minimum rule is zero/non-positive or inconsistent (`REQ-VEN-002`).
    InvalidPairRules(&'static str),
}

impl fmt::Display for MoneyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Overflow => f.write_str("fixed-decimal arithmetic overflow"),
            Self::DivisionByZero => f.write_str("fixed-decimal division or step by zero"),
            Self::InvalidDecimalSyntax => f.write_str("invalid decimal string syntax"),
            Self::NonPositiveValue => f.write_str("value must be strictly positive"),
            Self::Underflow => f.write_str("unsigned fixed-decimal subtraction underflow"),
            Self::InvalidPairRules(msg) => write!(f, "invalid venue pair rules: {msg}"),
        }
    }
}

impl std::error::Error for MoneyError {}

/// Exact unsigned base-10 fixed-point decimal (`value = mantissa * 10^(-scale)`, `scale <= 28`) (`REQ-VEN-003`).
///
/// Representation invariant: `mantissa == 0 => scale == 0`, and when `scale > 0`, `mantissa % 10 != 0`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct FixedDecimal {
    mantissa: u128,
    scale: u32,
}

impl Ord for FixedDecimal {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        if self.mantissa == 0 && other.mantissa == 0 {
            return std::cmp::Ordering::Equal;
        }
        let pow_self = pow10_u128(self.scale);
        let pow_other = pow10_u128(other.scale);
        match (pow_self, pow_other) {
            (Some(ps), Some(po)) => {
                let int_self = self.mantissa / ps;
                let int_other = other.mantissa / po;
                match int_self.cmp(&int_other) {
                    std::cmp::Ordering::Equal => {
                        let frac_self = self.mantissa % ps;
                        let frac_other = other.mantissa % po;
                        if self.scale == other.scale {
                            frac_self.cmp(&frac_other)
                        } else if self.scale < other.scale {
                            let diff = other.scale - self.scale;
                            match pow10_u128(diff).and_then(|f| frac_self.checked_mul(f)) {
                                Some(scaled) => scaled.cmp(&frac_other),
                                None => std::cmp::Ordering::Greater,
                            }
                        } else {
                            let diff = self.scale - other.scale;
                            match pow10_u128(diff).and_then(|f| frac_other.checked_mul(f)) {
                                Some(scaled) => frac_self.cmp(&scaled),
                                None => std::cmp::Ordering::Less,
                            }
                        }
                    }
                    ord => ord,
                }
            }
            _ => self.mantissa.cmp(&other.mantissa),
        }
    }
}

impl PartialOrd for FixedDecimal {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

const fn pow10_u128(exp: u32) -> Option<u128> {
    if exp > 38 {
        None
    } else {
        10u128.checked_pow(exp)
    }
}

///Exact `u128 * u128 -> u256` represented as `(hi, lo)` where `val = hi * 2^128 + lo`.
const fn mul_u128_wide(a: u128, b: u128) -> (u128, u128) {
    let mask = 0xFFFF_FFFF_FFFF_FFFFu128;
    let a0 = a & mask;
    let a1 = a >> 64;
    let b0 = b & mask;
    let b1 = b >> 64;

    let p00 = a0 * b0;
    let p01 = a0 * b1;
    let p10 = a1 * b0;
    let p11 = a1 * b1;

    let mid = (p00 >> 64) + (p01 & mask) + (p10 & mask);
    let hi = p11 + (p01 >> 64) + (p10 >> 64) + (mid >> 64);
    let lo = (p00 & mask) | (mid << 64);
    (hi, lo)
}

/// Divides 256-bit unsigned `(hi, lo)` by `d > 0`, returning `Some((quotient, remainder > 0))` if quotient fits in `u128`.
fn div_u256_by_u128(hi: u128, lo: u128, d: u128) -> Option<(u128, bool)> {
    if d == 0 || hi >= d {
        return None;
    }
    if hi == 0 {
        return Some((lo / d, !lo.is_multiple_of(d)));
    }
    let mut rem = hi;
    let mut q = 0u128;
    let mut bit = 127i32;
    while bit >= 0 {
        let carry = (rem >> 127) != 0;
        let in_bit = (lo >> (bit as u32)) & 1;
        rem = (rem << 1) | in_bit;
        if carry || rem >= d {
            rem = rem.wrapping_sub(d);
            q |= 1u128 << (bit as u32);
        }
        bit -= 1;
    }
    Some((q, rem != 0))
}

impl FixedDecimal {
    /// Maximum permitted fractional base-10 scale (`REQ-VEN-003`).
    pub const MAX_SCALE: u32 = 28;

    /// Exact additive identity (`0`).
    pub const ZERO: Self = Self {
        mantissa: 0,
        scale: 0,
    };

    /// Constructs a canonical normalized `FixedDecimal` when `scale <= MAX_SCALE` (`REQ-VEN-003`).
    pub const fn from_raw(mut mantissa: u128, mut scale: u32) -> Result<Self, MoneyError> {
        if scale > Self::MAX_SCALE {
            return Err(MoneyError::Overflow);
        }
        if mantissa == 0 {
            return Ok(Self::ZERO);
        }
        while scale > 0 && mantissa.is_multiple_of(10) {
            mantissa /= 10;
            scale -= 1;
        }
        Ok(Self { mantissa, scale })
    }

    /// Constructs a `FixedDecimal` allowing transient input scale `> MAX_SCALE` as long as trailing zeros reduce it to `<= MAX_SCALE`.
    fn from_unnormalized(mut mantissa: u128, mut scale: u32) -> Result<Self, MoneyError> {
        if mantissa == 0 {
            return Ok(Self::ZERO);
        }
        while scale > 0 && mantissa.is_multiple_of(10) {
            mantissa /= 10;
            scale -= 1;
        }
        if scale > Self::MAX_SCALE {
            return Err(MoneyError::Overflow);
        }
        Ok(Self { mantissa, scale })
    }

    /// Returns the unscaled integer mantissa (`REQ-VEN-003`).
    pub const fn mantissa(self) -> u128 {
        self.mantissa
    }

    /// Returns the base-10 fractional scale (`REQ-VEN-003`).
    pub const fn scale(self) -> u32 {
        self.scale
    }

    /// Returns `true` iff `mantissa == 0`.
    pub const fn is_zero(self) -> bool {
        self.mantissa == 0
    }

    /// Analytical `f64` conversion strictly for read-only continuous coordinates ($P_t$, $c_t$, $\ell_t$).
    pub fn to_f64(self) -> f64 {
        if self.mantissa == 0 {
            return 0.0;
        }
        match pow10_u128(self.scale) {
            Some(denom) => {
                let int_part = self.mantissa / denom;
                let frac_part = self.mantissa % denom;
                (int_part as f64) + (frac_part as f64) / (denom as f64)
            }
            None => (self.mantissa as f64) * 10f64.powi(-(self.scale as i32)),
        }
    }

    /// Checked addition of two `FixedDecimal` values (`REQ-VEN-003`).
    pub fn checked_add(self, rhs: Self) -> Result<Self, MoneyError> {
        if self.is_zero() {
            return Ok(rhs);
        }
        if rhs.is_zero() {
            return Ok(self);
        }
        let target_scale = self.scale.max(rhs.scale);
        let lhs_factor = pow10_u128(target_scale - self.scale).ok_or(MoneyError::Overflow)?;
        let rhs_factor = pow10_u128(target_scale - rhs.scale).ok_or(MoneyError::Overflow)?;
        let lhs_m = self
            .mantissa
            .checked_mul(lhs_factor)
            .ok_or(MoneyError::Overflow)?;
        let rhs_m = rhs
            .mantissa
            .checked_mul(rhs_factor)
            .ok_or(MoneyError::Overflow)?;
        let sum = lhs_m.checked_add(rhs_m).ok_or(MoneyError::Overflow)?;
        Self::from_raw(sum, target_scale)
    }

    /// Checked subtraction `self - rhs` (`REQ-VEN-003`).
    pub fn checked_sub(self, rhs: Self) -> Result<Self, MoneyError> {
        if rhs.is_zero() {
            return Ok(self);
        }
        if self < rhs {
            return Err(MoneyError::Underflow);
        }
        let target_scale = self.scale.max(rhs.scale);
        let lhs_factor = pow10_u128(target_scale - self.scale).ok_or(MoneyError::Overflow)?;
        let rhs_factor = pow10_u128(target_scale - rhs.scale).ok_or(MoneyError::Overflow)?;
        let lhs_m = self
            .mantissa
            .checked_mul(lhs_factor)
            .ok_or(MoneyError::Overflow)?;
        let rhs_m = rhs
            .mantissa
            .checked_mul(rhs_factor)
            .ok_or(MoneyError::Overflow)?;
        let diff = lhs_m.checked_sub(rhs_m).ok_or(MoneyError::Underflow)?;
        Self::from_raw(diff, target_scale)
    }

    /// Exact checked multiplication `self * rhs` (`REQ-VEN-003`, `REQ-VEN-004`).
    pub fn checked_mul(self, rhs: Self) -> Result<Self, MoneyError> {
        if self.is_zero() || rhs.is_zero() {
            return Ok(Self::ZERO);
        }
        let raw_scale = self
            .scale
            .checked_add(rhs.scale)
            .ok_or(MoneyError::Overflow)?;
        let (mut hi, mut lo) = mul_u128_wide(self.mantissa, rhs.mantissa);
        let mut scale = raw_scale;
        while hi > 0 && scale > 0 {
            // Divide by 10 only if exact multiple of 10; otherwise product cannot fit in u128 at exact scale.
            let Some((q, rem_nonzero)) = div_u256_by_u128(hi, lo, 10) else {
                // hi >= 10: do two-limb division by 10
                let q_hi = hi / 10;
                let r_hi = hi % 10;
                let Some((q_lo, r_lo_nz)) = div_u256_by_u128(r_hi, lo, 10) else {
                    return Err(MoneyError::Overflow);
                };
                if r_lo_nz {
                    return Err(MoneyError::Overflow);
                }
                hi = q_hi;
                lo = q_lo;
                scale -= 1;
                continue;
            };
            if rem_nonzero {
                return Err(MoneyError::Overflow);
            }
            hi = 0;
            lo = q;
            scale -= 1;
        }
        if hi != 0 {
            return Err(MoneyError::Overflow);
        }
        Self::from_unnormalized(lo, scale)
    }

    /// Exact division `ceil((self * num) / denom)` evaluated at `target_scale` (`<= MAX_SCALE`) (`REQ-STR-008`).
    pub fn mul_ratio_ceil_at_scale(
        self,
        num: u128,
        denom: u128,
        target_scale: u32,
    ) -> Result<Self, MoneyError> {
        if denom == 0 {
            return Err(MoneyError::DivisionByZero);
        }
        if target_scale > Self::MAX_SCALE {
            return Err(MoneyError::Overflow);
        }
        if self.is_zero() || num == 0 {
            return Ok(Self::ZERO);
        }
        let (mut q, rem_nonzero) = if target_scale >= self.scale {
            let scale_up = pow10_u128(target_scale - self.scale).ok_or(MoneyError::Overflow)?;
            let factor = num.checked_mul(scale_up).ok_or(MoneyError::Overflow)?;
            let (hi, lo) = mul_u128_wide(self.mantissa, factor);
            div_u256_by_u128(hi, lo, denom).ok_or(MoneyError::Overflow)?
        } else {
            let scale_down = pow10_u128(self.scale - target_scale).ok_or(MoneyError::Overflow)?;
            let full_denom = denom.checked_mul(scale_down).ok_or(MoneyError::Overflow)?;
            let (hi, lo) = mul_u128_wide(self.mantissa, num);
            div_u256_by_u128(hi, lo, full_denom).ok_or(MoneyError::Overflow)?
        };
        if rem_nonzero {
            q = q.checked_add(1).ok_or(MoneyError::Overflow)?;
        }
        Self::from_raw(q, target_scale)
    }

    /// Exact division `floor((self * num) / denom)` evaluated at `target_scale` (`<= MAX_SCALE`) (`REQ-STR-008`).
    pub fn mul_ratio_floor_at_scale(
        self,
        num: u128,
        denom: u128,
        target_scale: u32,
    ) -> Result<Self, MoneyError> {
        if denom == 0 {
            return Err(MoneyError::DivisionByZero);
        }
        if target_scale > Self::MAX_SCALE {
            return Err(MoneyError::Overflow);
        }
        if self.is_zero() || num == 0 {
            return Ok(Self::ZERO);
        }
        // We want floor(self.mantissa * num * 10^target_scale / (denom * 10^self.scale)) * 10^-target_scale
        if target_scale >= self.scale {
            let scale_up = pow10_u128(target_scale - self.scale).ok_or(MoneyError::Overflow)?;
            let factor = num.checked_mul(scale_up).ok_or(MoneyError::Overflow)?;
            let (hi, lo) = mul_u128_wide(self.mantissa, factor);
            let (q, _) = div_u256_by_u128(hi, lo, denom).ok_or(MoneyError::Overflow)?;
            Self::from_raw(q, target_scale)
        } else {
            let scale_down = pow10_u128(self.scale - target_scale).ok_or(MoneyError::Overflow)?;
            let full_denom = denom.checked_mul(scale_down).ok_or(MoneyError::Overflow)?;
            let (hi, lo) = mul_u128_wide(self.mantissa, num);
            let (q, _) = div_u256_by_u128(hi, lo, full_denom).ok_or(MoneyError::Overflow)?;
            Self::from_raw(q, target_scale)
        }
    }

    /// Parses a strict non-negative decimal token without floating-point conversion (`REQ-VEN-003`, `REQ-SIM-002`).
    pub fn parse_strict(raw: &str) -> Result<Self, MoneyError> {
        if raw.is_empty() || raw.starts_with('.') || raw.ends_with('.') {
            return Err(MoneyError::InvalidDecimalSyntax);
        }
        let mut mantissa: u128 = 0;
        let mut scale: u32 = 0;
        let mut seen_dot = false;
        let mut digit_count: usize = 0;

        for b in raw.bytes() {
            match b {
                b'0'..=b'9' => {
                    digit_count += 1;
                    let d = u128::from(b - b'0');
                    if seen_dot {
                        if d == 0 && mantissa == 0 {
                            // Leading fractional zeros in 0.000...
                            scale = scale.checked_add(1).ok_or(MoneyError::Overflow)?;
                            continue;
                        }
                        scale = scale.checked_add(1).ok_or(MoneyError::Overflow)?;
                    }
                    mantissa = mantissa
                        .checked_mul(10)
                        .and_then(|v| v.checked_add(d))
                        .ok_or(MoneyError::Overflow)?;
                }
                b'.' => {
                    if seen_dot {
                        return Err(MoneyError::InvalidDecimalSyntax);
                    }
                    seen_dot = true;
                }
                _ => return Err(MoneyError::InvalidDecimalSyntax),
            }
        }
        if digit_count == 0 {
            return Err(MoneyError::InvalidDecimalSyntax);
        }
        Self::from_unnormalized(mantissa, scale)
    }

    /// Formats a strictly positive value into a canonical venue decimal string (`REQ-VEN-003`).
    pub fn format_positive_wire(self) -> Result<String, MoneyError> {
        if self.is_zero() {
            return Err(MoneyError::NonPositiveValue);
        }
        Ok(self.format_canonical())
    }

    /// Formats any `FixedDecimal` (including `"0"`) into canonical normalized string form without trailing fractional zeros.
    pub fn format_canonical(self) -> String {
        if self.mantissa == 0 {
            return String::from("0");
        }
        if self.scale == 0 {
            return self.mantissa.to_string();
        }
        if let Some(factor) = pow10_u128(self.scale) {
            let int_part = self.mantissa / factor;
            let frac_part = self.mantissa % factor;
            if frac_part == 0 {
                return int_part.to_string();
            }
            let width = self.scale as usize;
            let raw = format!("{int_part}.{frac_part:0width$}");
            raw.trim_end_matches('0').to_string()
        } else {
            // Unreachable since scale <= 28 <= 38
            self.mantissa.to_string()
        }
    }

    /// Computes exact integer step count `(quotient, has_remainder)` for `self / step`.
    pub fn step_div_rem(self, step: Self) -> Result<(u128, bool), MoneyError> {
        if step.is_zero() {
            return Err(MoneyError::DivisionByZero);
        }
        if self.is_zero() {
            return Ok((0, false));
        }
        let common_scale = self.scale.max(step.scale);
        let val_factor = pow10_u128(common_scale - self.scale).ok_or(MoneyError::Overflow)?;
        let step_factor = pow10_u128(common_scale - step.scale).ok_or(MoneyError::Overflow)?;
        let step_scaled = step
            .mantissa
            .checked_mul(step_factor)
            .ok_or(MoneyError::Overflow)?;
        let (hi, lo) = mul_u128_wide(self.mantissa, val_factor);
        div_u256_by_u128(hi, lo, step_scaled).ok_or(MoneyError::Overflow)
    }

    /// Quantizes `self` to an integer multiple of `step` according to `mode` (`REQ-VEN-003`).
    pub fn quantize(self, step: Self, mode: RoundMode) -> Result<Self, MoneyError> {
        let (mut steps, rem_nonzero) = self.step_div_rem(step)?;
        if matches!(mode, RoundMode::Up) && rem_nonzero {
            steps = steps.checked_add(1).ok_or(MoneyError::Overflow)?;
        }
        if steps == 0 {
            return Ok(Self::ZERO);
        }
        let quantized_m = steps
            .checked_mul(step.mantissa)
            .ok_or(MoneyError::Overflow)?;
        Self::from_raw(quantized_m, step.scale)
    }
}

impl fmt::Display for FixedDecimal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.format_canonical())
    }
}

/// Strictly positive quote-currency price per `1` unit of base asset (`REQ-VEN-002`, `REQ-VEN-003`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Price(FixedDecimal);

impl Price {
    /// Wraps a strictly positive `FixedDecimal` price (`REQ-VEN-002`, `REQ-VEN-003`).
    pub const fn new(raw: FixedDecimal) -> Result<Self, MoneyError> {
        if raw.is_zero() {
            return Err(MoneyError::NonPositiveValue);
        }
        Ok(Self(raw))
    }

    /// Constructs a strictly positive price from raw `(mantissa, scale)` (`REQ-VEN-002`, `REQ-VEN-003`).
    pub const fn from_raw(mantissa: u128, scale: u32) -> Result<Self, MoneyError> {
        match FixedDecimal::from_raw(mantissa, scale) {
            Ok(dec) => Self::new(dec),
            Err(e) => Err(e),
        }
    }

    /// Returns the underlying `FixedDecimal` representation.
    pub const fn as_decimal(self) -> FixedDecimal {
        self.0
    }

    /// Snaps an analytical raw grid price `f64` onto `price_step` using exact `FixedDecimal`
    /// integer division and rounding (`scale >= 12`), eliminating `1 ULP` boundary drift (`REQ-STR-008`, `REQ-VEN-002`).
    pub fn snap_from_raw_f64(
        raw_px: f64,
        price_step: Self,
        mode: RoundMode,
    ) -> Result<Self, MoneyError> {
        if !raw_px.is_finite() || raw_px <= 0.0 {
            return Err(MoneyError::NonPositiveValue);
        }
        let step_dec = price_step.0;
        if step_dec.is_zero() {
            return Err(MoneyError::DivisionByZero);
        }

        // Convert `raw_px` into a decimal string at >= 12 fractional digits (or >= 12 significant
        // digits for sub-unit prices), bounded to fit safely inside `u128` (`<= 34` total digits).
        let int_digits = if raw_px >= 1.0 {
            (raw_px.log10().floor() as i32).max(0) as u32 + 1
        } else {
            1
        };
        let min_sig_frac = if raw_px < 1.0 {
            ((-raw_px.log10().floor()) as i32).max(0) as u32 + 12
        } else {
            12
        };
        let max_safe_scale = 34u32.saturating_sub(int_digits);
        let target_scale = step_dec
            .scale()
            .max(min_sig_frac)
            .min(FixedDecimal::MAX_SCALE)
            .min(max_safe_scale);

        let raw_str = format!("{raw_px:.*}", target_scale as usize);
        let raw_dec = FixedDecimal::parse_strict(&raw_str)?;
        if raw_dec.is_zero() {
            return match mode {
                RoundMode::Down => Err(MoneyError::NonPositiveValue),
                RoundMode::Up => Ok(price_step),
            };
        }
        let quantized = raw_dec.quantize(step_dec, mode)?;
        Self::new(quantized)
    }

    /// Parses a strictly positive venue wire or JSON decimal token into `Price` (`REQ-VEN-003`, `REQ-SIM-002`).
    pub fn parse_wire(raw: &str) -> Result<Self, MoneyError> {
        let dec = FixedDecimal::parse_strict(raw)?;
        Self::new(dec)
    }

    /// Serializes `self` as a canonical positive decimal string (`REQ-VEN-003`).
    pub fn format_wire(self) -> Result<String, MoneyError> {
        self.0.format_positive_wire()
    }
}

impl fmt::Display for Price {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0.format_canonical())
    }
}

/// Non-negative base asset quantity (`REQ-VEN-002`, `REQ-STR-008`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct BaseQty(FixedDecimal);

impl BaseQty {
    /// Zero base asset quantity.
    pub const ZERO: Self = Self(FixedDecimal::ZERO);

    /// Wraps an exact `FixedDecimal` as a non-negative base asset quantity (`REQ-VEN-002`).
    pub const fn new(raw: FixedDecimal) -> Self {
        Self(raw)
    }

    /// Constructs a base quantity from raw `(mantissa, scale)` (`REQ-VEN-002`, `REQ-VEN-003`).
    pub const fn from_raw(mantissa: u128, scale: u32) -> Result<Self, MoneyError> {
        match FixedDecimal::from_raw(mantissa, scale) {
            Ok(dec) => Ok(Self(dec)),
            Err(e) => Err(e),
        }
    }

    /// Returns the underlying `FixedDecimal`.
    pub const fn as_decimal(self) -> FixedDecimal {
        self.0
    }

    /// Returns `true` iff quantity is zero.
    pub const fn is_zero(self) -> bool {
        self.0.is_zero()
    }

    /// Checked addition of two base quantities (`REQ-VEN-003`).
    pub fn checked_add(self, rhs: Self) -> Result<Self, MoneyError> {
        self.0.checked_add(rhs.0).map(Self)
    }

    /// Checked subtraction of two base quantities (`REQ-VEN-003`).
    pub fn checked_sub(self, rhs: Self) -> Result<Self, MoneyError> {
        self.0.checked_sub(rhs.0).map(Self)
    }

    /// Floors `self` strictly downward (`RoundMode::Down`) to `base_step` (`REQ-STR-008`, `REQ-VEN-002`).
    pub fn quantize_down(self, base_step: Self) -> Result<Self, MoneyError> {
        self.0.quantize(base_step.0, RoundMode::Down).map(Self)
    }

    /// Parses a non-negative base balance or order size string (`REQ-VEN-003`).
    pub fn parse_wire(raw: &str) -> Result<Self, MoneyError> {
        FixedDecimal::parse_strict(raw).map(Self)
    }

    /// Formats a strictly positive base order size for venue wire submission (`REQ-VEN-003`).
    pub fn format_wire(self) -> Result<String, MoneyError> {
        self.0.format_positive_wire()
    }
}

impl fmt::Display for BaseQty {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0.format_canonical())
    }
}

/// Non-negative quote-currency notional or cash balance (`REQ-CFG-005`, `REQ-VEN-002`, `REQ-VEN-004`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct QuoteAmount(FixedDecimal);

impl QuoteAmount {
    /// Zero quote amount.
    pub const ZERO: Self = Self(FixedDecimal::ZERO);

    /// Wraps an exact `FixedDecimal` as a non-negative quote amount.
    pub const fn new(raw: FixedDecimal) -> Self {
        Self(raw)
    }

    /// Constructs a quote amount from raw `(mantissa, scale)` (`REQ-VEN-002`, `REQ-VEN-003`).
    pub const fn from_raw(mantissa: u128, scale: u32) -> Result<Self, MoneyError> {
        match FixedDecimal::from_raw(mantissa, scale) {
            Ok(dec) => Ok(Self(dec)),
            Err(e) => Err(e),
        }
    }

    /// Returns the underlying `FixedDecimal`.
    pub const fn as_decimal(self) -> FixedDecimal {
        self.0
    }

    /// Returns `true` iff amount is zero.
    pub const fn is_zero(self) -> bool {
        self.0.is_zero()
    }

    /// Checked addition of two quote amounts (`REQ-VEN-003`).
    pub fn checked_add(self, rhs: Self) -> Result<Self, MoneyError> {
        self.0.checked_add(rhs.0).map(Self)
    }

    /// Checked subtraction of two quote amounts (`REQ-VEN-003`).
    pub fn checked_sub(self, rhs: Self) -> Result<Self, MoneyError> {
        self.0.checked_sub(rhs.0).map(Self)
    }

    /// Quantizes `self` to `step` using `mode` (`REQ-VEN-004`).
    pub fn quantize(self, step: Self, mode: RoundMode) -> Result<Self, MoneyError> {
        self.0.quantize(step.0, mode).map(Self)
    }

    /// Computes exact unrounded quote notional `price * size` (`REQ-VEN-004`, `REQ-STR-008`).
    pub fn raw_notional(price: Price, size: BaseQty) -> Result<Self, MoneyError> {
        price.0.checked_mul(size.0).map(Self)
    }

    /// Computes Revolut X settled buy quote debit `CEIL_{quote_settle_step}(price * size)` (`REQ-VEN-004`).
    pub fn settle_buy_ceil(
        price: Price,
        size: BaseQty,
        quote_settle_step: Self,
    ) -> Result<Self, MoneyError> {
        if quote_settle_step.is_zero() {
            return Err(MoneyError::DivisionByZero);
        }
        let notional = Self::raw_notional(price, size)?;
        notional.quantize(quote_settle_step, RoundMode::Up)
    }

    /// Computes Revolut X settled sell quote credit `FLOOR_{quote_settle_step}(price * size)` (`REQ-VEN-004`).
    pub fn settle_sell_floor(
        price: Price,
        size: BaseQty,
        quote_settle_step: Self,
    ) -> Result<Self, MoneyError> {
        if quote_settle_step.is_zero() {
            return Err(MoneyError::DivisionByZero);
        }
        let notional = Self::raw_notional(price, size)?;
        notional.quantize(quote_settle_step, RoundMode::Down)
    }

    /// Computes `ceil_step(self * safety_bps / 10_000)` on `quote_settle_step` for head-bar safety floors (`REQ-CFG-005`, `REQ-STR-008`).
    pub fn scale_bps_ceil_to_step(
        self,
        safety_bps: u128,
        quote_settle_step: Self,
    ) -> Result<Self, MoneyError> {
        if quote_settle_step.is_zero() {
            return Err(MoneyError::DivisionByZero);
        }
        if self.is_zero() || safety_bps == 0 {
            return Ok(Self::ZERO);
        }
        let scale = self
            .0
            .scale()
            .saturating_add(4)
            .clamp(8, FixedDecimal::MAX_SCALE);
        let scaled = self.0.mul_ratio_ceil_at_scale(safety_bps, 10_000, scale)?;
        Self::new(scaled).quantize(quote_settle_step, RoundMode::Up)
    }

    /// Floors `budget` to `quote_settle_step` and converts downward to `base_step`
    /// so `CEIL_{quote_settle_step}(price * q_buy) <= budget` identically (`REQ-VEN-004`, `REQ-STR-008`).
    pub fn align_buy_base_down(
        budget: Self,
        price: Price,
        base_step: BaseQty,
        quote_settle_step: Self,
    ) -> Result<BaseQty, MoneyError> {
        if base_step.is_zero() || quote_settle_step.is_zero() || price.0.is_zero() {
            return Err(MoneyError::DivisionByZero);
        }
        let b_settle = budget.quantize(quote_settle_step, RoundMode::Down)?;
        if b_settle.is_zero() {
            return Ok(BaseQty::ZERO);
        }
        let step_notional = price.0.checked_mul(base_step.0)?;
        let (steps, _) = b_settle.0.step_div_rem(step_notional)?;
        if steps == 0 {
            return Ok(BaseQty::ZERO);
        }
        let base_m = steps
            .checked_mul(base_step.0.mantissa())
            .ok_or(MoneyError::Overflow)?;
        BaseQty::from_raw(base_m, base_step.0.scale())
    }

    /// Parses a non-negative quote balance string (`REQ-VEN-003`).
    pub fn parse_wire(raw: &str) -> Result<Self, MoneyError> {
        FixedDecimal::parse_strict(raw).map(Self)
    }
}

impl fmt::Display for QuoteAmount {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0.format_canonical())
    }
}

/// Validated venue step and minimum sizing rules for a specific `TradingPair` (`REQ-VEN-002`, `REQ-CFG-005`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PairRules {
    /// Active spot trading pair (`{BASE}-{QUOTE}`).
    pub pair: TradingPair,
    /// Strictly positive quote price tick increment (`> 0`).
    pub price_step: Price,
    /// Strictly positive quote settlement rounding step (`> 0`) (`REQ-VEN-004`).
    pub quote_settle_step: QuoteAmount,
    /// Strictly positive base quantity lot increment (`> 0`).
    pub base_step: BaseQty,
    /// Strictly positive minimum base order size (`> 0`).
    pub min_base_size: BaseQty,
    /// Strictly positive minimum quote order notional (`> 0`).
    pub min_quote_size: QuoteAmount,
}

impl PairRules {
    /// Validates that all step increments and venue order minimums are strictly positive (`> 0`) (`REQ-VEN-002`).
    pub fn try_new(
        pair: TradingPair,
        price_step: Price,
        quote_settle_step: QuoteAmount,
        base_step: BaseQty,
        min_base_size: BaseQty,
        min_quote_size: QuoteAmount,
    ) -> Result<Self, MoneyError> {
        if price_step.as_decimal().is_zero() {
            return Err(MoneyError::InvalidPairRules("price_step must be > 0"));
        }
        if quote_settle_step.is_zero() {
            return Err(MoneyError::InvalidPairRules(
                "quote_settle_step must be > 0",
            ));
        }
        if base_step.is_zero() {
            return Err(MoneyError::InvalidPairRules("base_step must be > 0"));
        }
        if min_base_size.is_zero() {
            return Err(MoneyError::InvalidPairRules("min_base_size must be > 0"));
        }
        if min_quote_size.is_zero() {
            return Err(MoneyError::InvalidPairRules("min_quote_size must be > 0"));
        }
        Ok(Self {
            pair,
            price_step,
            quote_settle_step,
            base_step,
            min_base_size,
            min_quote_size,
        })
    }
}

/// Strategy-visible quote and base balances partitioned into free and bot-reserved pools (`REQ-STR-008`, `REQ-SIM-003`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct BalanceSnapshot {
    /// Unencumbered quote currency available for new buy placements.
    pub free_quote: QuoteAmount,
    /// Quote currency reserved in currently open bot buy orders.
    pub reserved_quote: QuoteAmount,
    /// Unencumbered base asset available for new sell placements.
    pub free_base: BaseQty,
    /// Base asset reserved in currently open bot sell orders.
    pub reserved_base: BaseQty,
}

impl BalanceSnapshot {
    /// Total strategy quote balance (`free_quote + reserved_quote`) (`REQ-STR-008`, `REQ-EVAL-003`).
    pub fn total_quote(&self) -> Result<QuoteAmount, MoneyError> {
        self.free_quote.checked_add(self.reserved_quote)
    }

    /// Total strategy base balance (`free_base + reserved_base`) (`REQ-STR-008`, `REQ-EVAL-003`).
    pub fn total_base(&self) -> Result<BaseQty, MoneyError> {
        self.free_base.checked_add(self.reserved_base)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pair_rules_try_new_validates_strictly_positive_steps_and_mins() {
        let Ok(pair) = TradingPair::try_new("SOL", "USD") else {
            panic!("valid pair");
        };
        let Ok(price_step) = Price::from_raw(1, 2) else {
            panic!("valid price_step");
        };
        let Ok(quote_step) = QuoteAmount::from_raw(1, 2) else {
            panic!("valid quote_step");
        };
        let Ok(base_step) = BaseQty::from_raw(1, 6) else {
            panic!("valid base_step");
        };
        let Ok(min_base) = BaseQty::from_raw(1, 4) else {
            panic!("valid min_base");
        };
        let Ok(min_quote) = QuoteAmount::from_raw(1, 1) else {
            panic!("valid min_quote");
        };

        assert!(
            PairRules::try_new(
                pair.clone(),
                price_step,
                quote_step,
                base_step,
                min_base,
                min_quote,
            )
            .is_ok()
        );

        assert!(matches!(
            PairRules::try_new(
                pair.clone(),
                price_step,
                QuoteAmount::ZERO,
                base_step,
                min_base,
                min_quote,
            ),
            Err(MoneyError::InvalidPairRules(_))
        ));
        assert!(matches!(
            PairRules::try_new(
                pair.clone(),
                price_step,
                quote_step,
                BaseQty::ZERO,
                min_base,
                min_quote,
            ),
            Err(MoneyError::InvalidPairRules(_))
        ));
        assert!(matches!(
            PairRules::try_new(
                pair.clone(),
                price_step,
                quote_step,
                base_step,
                BaseQty::ZERO,
                min_quote,
            ),
            Err(MoneyError::InvalidPairRules(_))
        ));
        assert!(matches!(
            PairRules::try_new(
                pair,
                price_step,
                quote_step,
                base_step,
                min_base,
                QuoteAmount::ZERO,
            ),
            Err(MoneyError::InvalidPairRules(_))
        ));
    }

    #[test]
    fn fixed_decimal_wire_formatting_and_strict_parsing() {
        let d = FixedDecimal::parse_strict("0.0000000100").unwrap();
        assert_eq!(d.mantissa(), 1);
        assert_eq!(d.scale(), 8);
        assert_eq!(d.format_positive_wire().unwrap(), "0.00000001");

        let int_d = FixedDecimal::parse_strict("95000.00").unwrap();
        assert_eq!(int_d.format_positive_wire().unwrap(), "95000");

        let zero = FixedDecimal::parse_strict("0.000").unwrap();
        assert!(zero.is_zero());
        assert_eq!(
            zero.format_positive_wire(),
            Err(MoneyError::NonPositiveValue)
        );

        for invalid in [
            "", ".5", "5.", " 100", "100 ", "+10", "-10", "1e-8", "1.2.3", "abc",
        ] {
            assert!(
                FixedDecimal::parse_strict(invalid).is_err(),
                "expected `{invalid}` to fail strict parsing"
            );
        }
    }

    #[test]
    fn asymmetric_settlement_and_capital_safe_buy_alignment_property() {
        let quote_step = QuoteAmount::parse_wire("0.01").unwrap();
        let base_step = BaseQty::parse_wire("0.00000001").unwrap();

        // Deterministic PRNG property sweep across 500 price/budget combinations (`REQ-VEN-004`).
        let mut seed: u64 = 0x9E37_79B9_7F4A_7C15;
        for _ in 0..500 {
            seed = seed
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            let px_cents = ((seed >> 16) % 9_000_000) + 100; // 1.00 .. 90001.00
            seed = seed
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            let budget_millis = ((seed >> 16) % 500_000) + 1; // 0.001 .. 500.000 (sub-cent fractional!)

            let px = Price::from_raw(u128::from(px_cents), 2).unwrap();
            let budget = QuoteAmount::from_raw(u128::from(budget_millis), 3).unwrap();
            let b_settle = budget.quantize(quote_step, RoundMode::Down).unwrap();

            let q_buy =
                QuoteAmount::align_buy_base_down(budget, px, base_step, quote_step).unwrap();
            let debit = QuoteAmount::settle_buy_ceil(px, q_buy, quote_step).unwrap();
            let credit = QuoteAmount::settle_sell_floor(px, q_buy, quote_step).unwrap();

            assert!(credit <= debit);
            assert!(
                debit <= b_settle,
                "CEIL debit {debit} exceeded settled budget {b_settle}"
            );
            assert!(
                b_settle <= budget,
                "settled budget {b_settle} exceeded raw budget {budget}"
            );
        }
    }

    #[test]
    fn snap_from_raw_f64_is_exact_on_step_multiples_and_safety_floor_rounds_up() {
        let step_001 = Price::parse_wire("0.01").unwrap();
        // Classic binary64 ULP pitfalls: 1220.05 / 0.01 = 122004.99999999999 and 123.45 / 0.01 = 12345.000000000002
        for (raw, expected) in [
            (1220.05_f64, "1220.05"),
            (123.45_f64, "123.45"),
            (0.01_f64 * 122005.0_f64, "1220.05"),
            (100.00_f64, "100"),
            (0.00012345_f64, "0.00012345"),
        ] {
            let step = if raw < 0.01 {
                Price::parse_wire("0.00000001").unwrap()
            } else {
                step_001
            };
            let down = Price::snap_from_raw_f64(raw, step, RoundMode::Down).unwrap();
            let up = Price::snap_from_raw_f64(raw, step, RoundMode::Up).unwrap();
            assert_eq!(down.format_wire().unwrap(), expected);
            assert_eq!(up.format_wire().unwrap(), expected);
        }

        // Verify 1.05x safety floor rounds upward cleanly on quote_settle_step (`AUD-009`):
        let min_q = QuoteAmount::parse_wire("0.10").unwrap();
        let settle_step = QuoteAmount::parse_wire("0.01").unwrap();
        let floored = min_q.scale_bps_ceil_to_step(10_500, settle_step).unwrap();
        assert_eq!(floored, QuoteAmount::parse_wire("0.11").unwrap());
    }
}
