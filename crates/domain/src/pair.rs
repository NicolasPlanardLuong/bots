//! Identifiant canonique de paire `TradingPair` (`"BASE-QUOTE"` / `"BASE/QUOTE"`, `REQ-DOM-008`).

use std::fmt;

use crate::DomainError;

/// Paire de trading normalisée (`base`, `quote` alphanumériques ASCII majuscules non vides).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TradingPair {
    base: String,
    quote: String,
}

fn is_valid_asset(part: &str) -> bool {
    !part.is_empty()
        && part
            .bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
}

impl TradingPair {
    /// Parse strictement `"BASE-QUOTE"` ou `"BASE/QUOTE"`.
    pub fn parse(s: &str) -> Result<Self, DomainError> {
        let sep_count = s.bytes().filter(|&b| b == b'-' || b == b'/').count();
        if sep_count != 1 {
            return Err(DomainError::InvalidTradingPair);
        }
        let (base, quote) = s
            .split_once('-')
            .or_else(|| s.split_once('/'))
            .ok_or(DomainError::InvalidTradingPair)?;

        if !is_valid_asset(base) || !is_valid_asset(quote) {
            return Err(DomainError::InvalidTradingPair);
        }

        Ok(Self {
            base: base.to_string(),
            quote: quote.to_string(),
        })
    }

    /// Devise de base.
    #[inline]
    pub fn base(&self) -> &str {
        &self.base
    }

    /// Devise de cotation.
    #[inline]
    pub fn quote(&self) -> &str {
        &self.quote
    }

    /// Formate en `"BASE-QUOTE"` (attendu par `revx_client::Client`).
    pub fn as_hyphenated(&self) -> String {
        format!("{}-{}", self.base, self.quote)
    }

    /// Formate en `"BASE/QUOTE"`.
    pub fn as_slash(&self) -> String {
        format!("{}/{}", self.base, self.quote)
    }
}

impl fmt::Display for TradingPair {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}-{}", self.base, self.quote)
    }
}

#[cfg(feature = "serde")]
impl serde::Serialize for TradingPair {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.as_hyphenated())
    }
}

#[cfg(feature = "serde")]
impl<'de> serde::Deserialize<'de> for TradingPair {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct TradingPairVisitor;

        impl<'de> serde::de::Visitor<'de> for TradingPairVisitor {
            type Value = TradingPair;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a trading pair formatted as BASE-QUOTE or BASE/QUOTE")
            }

            fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<Self::Value, E> {
                TradingPair::parse(value).map_err(serde::de::Error::custom)
            }
        }

        deserializer.deserialize_str(TradingPairVisitor)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_hyphenated_and_slash() {
        let p1 = TradingPair::parse("BTC-EUR").unwrap();
        let p2 = TradingPair::parse("BTC/EUR").unwrap();
        assert_eq!(p1, p2);
        assert_eq!(p1.base(), "BTC");
        assert_eq!(p1.quote(), "EUR");
        assert_eq!(p1.as_hyphenated(), "BTC-EUR");
        assert_eq!(p1.as_slash(), "BTC/EUR");
        assert_eq!(p1.to_string(), "BTC-EUR");

        let alnum = TradingPair::parse("1INCH-USD2").unwrap();
        assert_eq!(alnum.base(), "1INCH");
        assert_eq!(alnum.quote(), "USD2");
    }

    #[test]
    fn reject_invalid_pairs() {
        for bad in [
            "",
            "BTCEUR",
            "btc-eur",
            "BTC-eur",
            "BTC -EUR",
            " BTC-EUR",
            "-EUR",
            "BTC-",
            "BTC--EUR",
            "BTC/EUR-USD",
            "BTC_EUR",
        ] {
            assert_eq!(
                TradingPair::parse(bad),
                Err(DomainError::InvalidTradingPair),
                "expected rejection for {bad:?}"
            );
        }
    }
}
