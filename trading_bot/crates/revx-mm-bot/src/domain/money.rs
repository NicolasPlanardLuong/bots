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
        let _ = (self, other);
        todo!("Phase 3: REQ-VEN-003")
    }
}

impl PartialOrd for FixedDecimal {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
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

    /// Parses a strict non-negative decimal token without floating-point conversion (`REQ-VEN-003`, `REQ-SIM-002`).
    pub fn parse_strict(raw: &str) -> Result<Self, MoneyError> {
        let _ = raw;
        todo!("Phase 3: REQ-VEN-003, REQ-SIM-002")
    }

    /// Formats a strictly positive value into a canonical venue decimal string (`REQ-VEN-003`).
    pub fn format_positive_wire(self) -> Result<String, MoneyError> {
        let _ = self;
        todo!("Phase 3: REQ-VEN-003")
    }

    /// Quantizes `self` to an integer multiple of `step` according to `mode` (`REQ-VEN-003`).
    pub fn quantize(self, step: Self, mode: RoundMode) -> Result<Self, MoneyError> {
        let _ = (self, step, mode);
        todo!("Phase 3: REQ-VEN-003")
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

    /// Snaps an analytical raw grid price `f64` onto `price_step` using `mode` (`REQ-STR-008`, `REQ-VEN-002`).
    pub fn snap_from_raw_f64(
        raw_px: f64,
        price_step: Self,
        mode: RoundMode,
    ) -> Result<Self, MoneyError> {
        let _ = (raw_px, price_step, mode);
        todo!("Phase 3: REQ-STR-008, REQ-VEN-002, REQ-VEN-003")
    }

    /// Parses a strictly positive venue wire or JSON decimal token into `Price` (`REQ-VEN-003`, `REQ-SIM-002`).
    pub fn parse_wire(raw: &str) -> Result<Self, MoneyError> {
        let _ = raw;
        todo!("Phase 3: REQ-VEN-003, REQ-SIM-002")
    }

    /// Serializes `self` as a canonical positive decimal string (`REQ-VEN-003`).
    pub fn format_wire(self) -> Result<String, MoneyError> {
        self.0.format_positive_wire()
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
        let _ = (self, rhs);
        todo!("Phase 3: REQ-VEN-003")
    }

    /// Checked subtraction of two base quantities (`REQ-VEN-003`).
    pub fn checked_sub(self, rhs: Self) -> Result<Self, MoneyError> {
        let _ = (self, rhs);
        todo!("Phase 3: REQ-VEN-003")
    }

    /// Floors `self` strictly downward (`RoundMode::Down`) to `base_step` (`REQ-STR-008`, `REQ-VEN-002`).
    pub fn quantize_down(self, base_step: Self) -> Result<Self, MoneyError> {
        let _ = (self, base_step);
        todo!("Phase 3: REQ-STR-008, REQ-VEN-002")
    }

    /// Parses a non-negative base balance or order size string (`REQ-VEN-003`).
    pub fn parse_wire(raw: &str) -> Result<Self, MoneyError> {
        let _ = raw;
        todo!("Phase 3: REQ-VEN-003")
    }

    /// Formats a strictly positive base order size for venue wire submission (`REQ-VEN-003`).
    pub fn format_wire(self) -> Result<String, MoneyError> {
        self.0.format_positive_wire()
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
        let _ = (self, rhs);
        todo!("Phase 3: REQ-VEN-003")
    }

    /// Checked subtraction of two quote amounts (`REQ-VEN-003`).
    pub fn checked_sub(self, rhs: Self) -> Result<Self, MoneyError> {
        let _ = (self, rhs);
        todo!("Phase 3: REQ-VEN-003")
    }

    /// Computes exact unrounded quote notional `price * size` (`REQ-VEN-004`, `REQ-STR-008`).
    pub fn raw_notional(price: Price, size: BaseQty) -> Result<Self, MoneyError> {
        let _ = (price, size);
        todo!("Phase 3: REQ-VEN-004, REQ-STR-008")
    }

    /// Computes Revolut X settled buy quote debit `CEIL_{quote_settle_step}(price * size)` (`REQ-VEN-004`).
    pub fn settle_buy_ceil(
        price: Price,
        size: BaseQty,
        quote_settle_step: Self,
    ) -> Result<Self, MoneyError> {
        let _ = (price, size, quote_settle_step);
        todo!("Phase 3: REQ-VEN-004")
    }

    /// Computes Revolut X settled sell quote credit `FLOOR_{quote_settle_step}(price * size)` (`REQ-VEN-004`).
    pub fn settle_sell_floor(
        price: Price,
        size: BaseQty,
        quote_settle_step: Self,
    ) -> Result<Self, MoneyError> {
        let _ = (price, size, quote_settle_step);
        todo!("Phase 3: REQ-VEN-004")
    }

    /// Floors `budget` to `quote_settle_step` and converts downward to `base_step`
    /// so `CEIL_{quote_settle_step}(price * q_buy) <= budget` identically (`REQ-VEN-004`, `REQ-STR-008`).
    pub fn align_buy_base_down(
        budget: Self,
        price: Price,
        base_step: BaseQty,
        quote_settle_step: Self,
    ) -> Result<BaseQty, MoneyError> {
        let _ = (budget, price, base_step, quote_settle_step);
        todo!("Phase 3: REQ-VEN-004, REQ-STR-008")
    }

    /// Parses a non-negative quote balance string (`REQ-VEN-003`).
    pub fn parse_wire(raw: &str) -> Result<Self, MoneyError> {
        let _ = raw;
        todo!("Phase 3: REQ-VEN-003")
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
}
