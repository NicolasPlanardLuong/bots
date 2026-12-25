//! Extracteur tolérant des 4 layouts JSON de `pairs()` sans flottants (`REQ-DOM-009`, `REQ-OBS-005`).

use std::fmt;

use domain::{DomainError, FixedDecimal, MAX_DECIMAL_SCALE, PairRules, PairStatus, TradingPair};
use serde_json::{Map, Value};

/// Erreurs d'extraction et de validation de `GET /1.0/configuration/pairs`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PairsParseError {
    PairNotFound(String),
    InvalidEntryLayout,
    MissingField(&'static str),
    InvalidDecimalField { field: &'static str, detail: String },
    InvalidRules(DomainError),
}

impl fmt::Display for PairsParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::PairNotFound(pair) => write!(f, "pair {pair} not found in pairs configuration"),
            Self::InvalidEntryLayout => write!(f, "unexpected JSON layout for pair entry"),
            Self::MissingField(field) => write!(f, "missing required pair field: {field}"),
            Self::InvalidDecimalField { field, detail } => {
                write!(f, "invalid decimal for field {field}: {detail}")
            }
            Self::InvalidRules(err) => write!(f, "invalid pair rules: {err}"),
        }
    }
}

impl std::error::Error for PairsParseError {}

/// Extrait `venue_ts_ms` optionnel si présent dans la réponse brute de `pairs()`.
pub fn extract_venue_ts_ms(raw: &Value) -> Option<u64> {
    raw.get("metadata")
        .and_then(|m| m.get("timestamp"))
        .and_then(value_to_u64)
}

/// Extrait et valide `PairRules` pour `target_pair` sur les 4 layouts JSON supportés (`REQ-DOM-009`).
/// Convertit tout nombre JSON via `serde_json::Number::to_string()` (jamais `as_f64()`).
pub fn parse_pair_rules(
    raw: &Value,
    target_pair: &TradingPair,
) -> Result<PairRules, PairsParseError> {
    let entry = locate_pair_entry(raw, target_pair)
        .ok_or_else(|| PairsParseError::PairNotFound(target_pair.as_hyphenated()))?;
    let obj = entry
        .as_object()
        .ok_or(PairsParseError::InvalidEntryLayout)?;

    let base_step = parse_required_decimal(obj, "base_step", true)?;
    let quote_step = parse_required_decimal(obj, "quote_step", true)?;

    let (price_step, price_step_fallback) =
        match non_null_field(obj, "price_step").or_else(|| non_null_field(obj, "tick_size")) {
            Some((field_name, val)) => (parse_value_decimal(val, field_name, true)?, false),
            None => (quote_step, true),
        };

    let min_order_size = match non_null_field(obj, "min_order_size") {
        Some((field_name, val)) => parse_value_decimal(val, field_name, false)?,
        None => FixedDecimal::ZERO,
    };

    let min_order_size_quote = match non_null_field(obj, "min_order_size_quote") {
        Some((field_name, val)) => parse_value_decimal(val, field_name, false)?,
        None => FixedDecimal::ZERO,
    };

    let status = parse_status(obj.get("status"));

    let rules = PairRules::new(
        target_pair.clone(),
        base_step,
        price_step,
        quote_step,
        min_order_size,
        min_order_size_quote,
        status,
    )
    .map_err(PairsParseError::InvalidRules)?
    .with_price_step_fallback(price_step_fallback);

    Ok(rules)
}

fn locate_pair_entry<'a>(raw: &'a Value, target_pair: &TradingPair) -> Option<&'a Value> {
    let slash = target_pair.as_slash();
    let hyphen = target_pair.as_hyphenated();

    // 1. Objet racine indexé par "BASE/QUOTE" ou "BASE-QUOTE"
    if let Some(root_obj) = raw.as_object()
        && let Some(found) = root_obj.get(&slash).or_else(|| root_obj.get(&hyphen))
    {
        return Some(found);
    }

    // 2. Objet sous "data" indexé par "BASE/QUOTE" ou "BASE-QUOTE"
    if let Some(data_obj) = raw.get("data").and_then(Value::as_object)
        && let Some(found) = data_obj.get(&slash).or_else(|| data_obj.get(&hyphen))
    {
        return Some(found);
    }

    // 3. Tableau racine d'objets recherché par champ symbole
    if let Some(root_arr) = raw.as_array()
        && let Some(found) = find_in_array(root_arr, target_pair, &slash, &hyphen)
    {
        return Some(found);
    }

    // 4. Tableau sous "data" recherché par champ symbole
    if let Some(data_arr) = raw.get("data").and_then(Value::as_array)
        && let Some(found) = find_in_array(data_arr, target_pair, &slash, &hyphen)
    {
        return Some(found);
    }

    None
}

fn find_in_array<'a>(
    items: &'a [Value],
    target_pair: &TradingPair,
    slash: &str,
    hyphen: &str,
) -> Option<&'a Value> {
    for item in items {
        let Some(obj) = item.as_object() else {
            continue;
        };
        for key in ["symbol", "pair", "name", "market", "id"] {
            if let Some(raw_sym) = obj.get(key).and_then(Value::as_str)
                && (raw_sym == slash
                    || raw_sym == hyphen
                    || TradingPair::parse(raw_sym).ok().as_ref() == Some(target_pair))
            {
                return Some(item);
            }
        }
    }
    None
}

fn non_null_field<'a>(
    obj: &'a Map<String, Value>,
    field: &'static str,
) -> Option<(&'static str, &'a Value)> {
    obj.get(field).filter(|v| !v.is_null()).map(|v| (field, v))
}

fn parse_required_decimal(
    obj: &Map<String, Value>,
    field: &'static str,
    positive_only: bool,
) -> Result<FixedDecimal, PairsParseError> {
    let (_, val) = non_null_field(obj, field).ok_or(PairsParseError::MissingField(field))?;
    parse_value_decimal(val, field, positive_only)
}

fn parse_value_decimal(
    val: &Value,
    field: &'static str,
    positive_only: bool,
) -> Result<FixedDecimal, PairsParseError> {
    let raw_str = match val {
        Value::String(s) => s.clone(),
        Value::Number(n) => expand_json_number_scientific(&n.to_string())
            .map_err(|detail| PairsParseError::InvalidDecimalField { field, detail })?,
        _ => {
            return Err(PairsParseError::InvalidDecimalField {
                field,
                detail: "expected string or JSON number".to_string(),
            });
        }
    };

    let parsed = if positive_only {
        FixedDecimal::parse_positive(&raw_str)
    } else {
        FixedDecimal::parse(&raw_str)
    };
    parsed.map_err(|err| PairsParseError::InvalidDecimalField {
        field,
        detail: err.to_string(),
    })
}

/// Convertit une représentation textuelle de `serde_json::Number` (éventuellement en notation scientifique)
/// en chaîne décimale plane sans jamais passer par `f64`.
pub fn expand_json_number_scientific(raw: &str) -> Result<String, String> {
    const MAX_U128_INT_DIGITS: i64 = 39;
    let max_scale = i64::from(MAX_DECIMAL_SCALE);

    if raw.is_empty() {
        return Err("empty JSON number".to_string());
    }
    if raw.starts_with('-') || raw.starts_with('+') {
        return Err("negative or signed JSON number not allowed".to_string());
    }

    let Some((mantissa_str, exp_str)) = raw.split_once(['e', 'E']) else {
        return Ok(raw.to_string());
    };

    if mantissa_str.is_empty()
        || mantissa_str.starts_with('.')
        || mantissa_str.ends_with('.')
        || !mantissa_str
            .bytes()
            .all(|b| b.is_ascii_digit() || b == b'.')
    {
        return Err("invalid scientific mantissa".to_string());
    }

    let (int_part, frac_part) = match mantissa_str.split_once('.') {
        Some((i, f)) => {
            if i.is_empty() || f.is_empty() || f.contains('.') {
                return Err("invalid decimal point in mantissa".to_string());
            }
            (i, f)
        }
        None => (mantissa_str, ""),
    };

    let exp = exp_str
        .parse::<i32>()
        .map_err(|_| "invalid or overflowing scientific exponent".to_string())?;

    let mut digits = Vec::with_capacity(int_part.len() + frac_part.len());
    digits.extend_from_slice(int_part.as_bytes());
    digits.extend_from_slice(frac_part.as_bytes());

    let Some(first_nz) = digits.iter().position(|&b| b != b'0') else {
        return Ok("0".to_string());
    };
    let last_nz = digits.iter().rposition(|&b| b != b'0').unwrap_or(first_nz);
    let sig = digits
        .get(first_nz..=last_nz)
        .ok_or_else(|| "invalid significant digit range".to_string())?;
    let trailing_zeros = digits.len().saturating_sub(1).saturating_sub(last_nz);

    let frac_len_i64 =
        i64::try_from(frac_part.len()).map_err(|_| "fractional length overflow".to_string())?;
    let tz_i64 =
        i64::try_from(trailing_zeros).map_err(|_| "trailing zero count overflow".to_string())?;
    let total_exp10 = i64::from(exp)
        .checked_sub(frac_len_i64)
        .and_then(|v| v.checked_add(tz_i64))
        .ok_or_else(|| "exponent arithmetic overflow".to_string())?;

    if total_exp10 >= 0 {
        let sig_len_i64 =
            i64::try_from(sig.len()).map_err(|_| "mantissa length overflow".to_string())?;
        if sig_len_i64.saturating_add(total_exp10) > MAX_U128_INT_DIGITS {
            return Err("integer part exceeds u128 capacity".to_string());
        }
        let zeros = total_exp10 as usize;
        let mut out = String::with_capacity(sig.len() + zeros);
        for &b in sig {
            out.push(char::from(b));
        }
        for _ in 0..zeros {
            out.push('0');
        }
        Ok(out)
    } else {
        let scale = total_exp10
            .checked_neg()
            .ok_or_else(|| "exponent negation overflow".to_string())?;
        if scale > max_scale {
            return Err("fractional scale exceeds maximum 28".to_string());
        }
        let scale_usize = scale as usize;
        if sig.len() > scale_usize {
            let dot_pos = sig.len() - scale_usize;
            if dot_pos > MAX_U128_INT_DIGITS as usize {
                return Err("integer part exceeds u128 capacity".to_string());
            }
            let (sig_int, sig_frac) = sig
                .split_at_checked(dot_pos)
                .ok_or_else(|| "invalid decimal split position".to_string())?;
            let mut out = String::with_capacity(sig.len() + 1);
            for &b in sig_int {
                out.push(char::from(b));
            }
            out.push('.');
            for &b in sig_frac {
                out.push(char::from(b));
            }
            Ok(out)
        } else {
            let leading_zeros = scale_usize - sig.len();
            let mut out = String::with_capacity(2 + leading_zeros + sig.len());
            out.push_str("0.");
            for _ in 0..leading_zeros {
                out.push('0');
            }
            for &b in sig {
                out.push(char::from(b));
            }
            Ok(out)
        }
    }
}

fn parse_status(val: Option<&Value>) -> PairStatus {
    match val.and_then(Value::as_str) {
        Some(s) if s.eq_ignore_ascii_case("active") => PairStatus::Active,
        Some(s) if s.eq_ignore_ascii_case("inactive") => PairStatus::Inactive,
        Some(s) => PairStatus::Unknown(s.to_string()),
        None => PairStatus::Unknown("unspecified".to_string()),
    }
}

fn value_to_u64(val: &Value) -> Option<u64> {
    match val {
        Value::Number(n) => n.as_u64(),
        Value::String(s) => s.trim().parse::<u64>().ok(),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn parses_all_four_json_layouts_and_exact_json_numbers() {
        let pair = TradingPair::parse("AAA-BBB").unwrap();

        // Layout 1: root object keyed by "AAA/BBB" with exact JSON numbers and tick_size
        let root_obj = json!({
            "AAA/BBB": {
                "base_step": 0.0001,
                "tick_size": "0.01",
                "quote_step": 0.1,
                "min_order_size": 0.001,
                "min_order_size_quote": 10.25,
                "status": "active"
            }
        });
        let r1 = parse_pair_rules(&root_obj, &pair).unwrap();
        assert!(!r1.price_step_fallback);
        assert_eq!(r1.base_step, FixedDecimal::parse("0.0001").unwrap());
        assert_eq!(r1.price_step, FixedDecimal::parse("0.01").unwrap());
        assert_eq!(r1.quote_step, FixedDecimal::parse("0.1").unwrap());
        assert_eq!(r1.min_order_size, FixedDecimal::parse("0.001").unwrap());
        assert_eq!(
            r1.min_order_size_quote,
            FixedDecimal::parse("10.25").unwrap()
        );
        assert_eq!(r1.status, PairStatus::Active);

        // Layout 2: data object keyed by "AAA-BBB" without price_step/tick_size -> fallback to quote_step
        let data_obj = json!({
            "data": {
                "AAA-BBB": {
                    "base_step": "0.001",
                    "quote_step": "0.05",
                    "min_order_size": "0.01",
                    "min_order_size_quote": "5",
                    "status": "inactive"
                }
            },
            "metadata": { "timestamp": 1700000000123u64 }
        });
        let r2 = parse_pair_rules(&data_obj, &pair).unwrap();
        assert!(r2.price_step_fallback);
        assert_eq!(r2.price_step, FixedDecimal::parse("0.05").unwrap());
        assert_eq!(r2.status, PairStatus::Inactive);
        assert_eq!(extract_venue_ts_ms(&data_obj), Some(1_700_000_000_123));

        // Layout 3: root array searched by symbol field
        let root_arr = json!([
            {
                "symbol": "CCC/DDD",
                "base_step": "1",
                "quote_step": "0.1"
            },
            {
                "symbol": "AAA/BBB",
                "base_step": "0.01",
                "price_step": "0.001",
                "quote_step": "0.1",
                "min_order_size": "0.1",
                "min_order_size_quote": "1",
                "status": "active"
            }
        ]);
        let r3 = parse_pair_rules(&root_arr, &pair).unwrap();
        assert!(!r3.price_step_fallback);
        assert_eq!(r3.price_step, FixedDecimal::parse("0.001").unwrap());

        // Layout 4: data array searched by pair/name field
        let data_arr = json!({
            "data": [
                {
                    "pair": "AAA-BBB",
                    "base_step": "0.0001",
                    "quote_step": "0.01",
                    "min_order_size": "0.001",
                    "min_order_size_quote": "10",
                    "status": "halted"
                }
            ]
        });
        let r4 = parse_pair_rules(&data_arr, &pair).unwrap();
        assert!(r4.price_step_fallback);
        assert_eq!(r4.status, PairStatus::Unknown("halted".to_string()));
    }

    #[test]
    fn rejects_missing_pair_zero_steps_and_bad_decimals() {
        let pair = TradingPair::parse("AAA-BBB").unwrap();
        let missing = json!({"data": []});
        assert!(matches!(
            parse_pair_rules(&missing, &pair),
            Err(PairsParseError::PairNotFound(_))
        ));

        let zero_step = json!({
            "AAA/BBB": {
                "base_step": "0",
                "quote_step": "0.1",
                "status": "active"
            }
        });
        assert!(matches!(
            parse_pair_rules(&zero_step, &pair),
            Err(PairsParseError::InvalidDecimalField {
                field: "base_step",
                ..
            })
        ));
    }

    #[test]
    fn expands_scientific_json_numbers_while_keeping_string_parsing_strict() {
        let pair = TradingPair::parse("AAA-BBB").unwrap();

        let sci_numbers: Value = serde_json::from_str(
            r#"{
                "AAA/BBB": {
                    "base_step": 1e-8,
                    "price_step": 1.25e-6,
                    "quote_step": 1e-5,
                    "min_order_size": 0.00001,
                    "min_order_size_quote": 1e5,
                    "status": "active"
                }
            }"#,
        )
        .unwrap();
        let rules = parse_pair_rules(&sci_numbers, &pair).unwrap();
        assert_eq!(rules.base_step, FixedDecimal::parse("0.00000001").unwrap());
        assert_eq!(rules.price_step, FixedDecimal::parse("0.00000125").unwrap());
        assert_eq!(rules.quote_step, FixedDecimal::parse("0.00001").unwrap());
        assert_eq!(
            rules.min_order_size,
            FixedDecimal::parse("0.00001").unwrap()
        );
        assert_eq!(
            rules.min_order_size_quote,
            FixedDecimal::parse("100000").unwrap()
        );

        // Pathological exponents rejected without large allocation
        assert!(expand_json_number_scientific("1e1000000").is_err());
        assert!(expand_json_number_scientific("1e-1000000").is_err());
        assert!(expand_json_number_scientific("1e-29").is_err());
        assert!(expand_json_number_scientific("1e39").is_err());
        assert!(expand_json_number_scientific("-1e-5").is_err());
        assert_eq!(expand_json_number_scientific("1e-8").unwrap(), "0.00000001");
        assert_eq!(
            expand_json_number_scientific("1.25e-6").unwrap(),
            "0.00000125"
        );
        assert_eq!(
            expand_json_number_scientific("123.45e-1").unwrap(),
            "12.345"
        );
        assert_eq!(expand_json_number_scientific("1e5").unwrap(), "100000");

        // String scientific notation must remain strictly rejected per REQ-DOM-003
        let sci_string = json!({
            "AAA/BBB": {
                "base_step": "1e-8",
                "quote_step": "0.1",
                "status": "active"
            }
        });
        assert!(matches!(
            parse_pair_rules(&sci_string, &pair),
            Err(PairsParseError::InvalidDecimalField {
                field: "base_step",
                ..
            })
        ));
    }
}
