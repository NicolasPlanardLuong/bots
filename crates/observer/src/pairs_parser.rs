//! Ré-export compatible de `support::pairs_parser` (`REQ-DOM-009`, `REQ-OBS-005`).

pub use support::pairs_parser::*;

#[cfg(test)]
mod tests {
    use domain::{FixedDecimal, PairStatus, TradingPair};
    use serde_json::{Value, json};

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
