use std::time::{Duration, SystemTime, UNIX_EPOCH};

use revx_client::{
    ActiveOrdersQuery, CandleInterval, CandleQuery, Client, ClientOrderId, Error,
    HistoricalOrdersQuery, JsonResponse, LimitOrder, OrderConfig, PlaceOrder, ReplaceOrder, Side,
    Size, TimeInForce, TradeQuery,
};
use serde_json::Value;

async fn wait_until_visible(client: &Client, venue_order_id: &str) -> Result<JsonResponse, Error> {
    let mut attempt = 0u8;
    loop {
        match client.order(venue_order_id).await {
            Err(Error::Api { status: 404, .. }) if attempt < 5 => {
                attempt += 1;
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
            result => return result,
        }
    }
}

/// Parses a strict non-negative decimal string into `(unscaled_mantissa, fractional_digits)`.
fn parse_fixed_decimal(s: &str) -> Option<(u128, u32)> {
    let s = s.trim();
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit() || b == b'.') {
        return None;
    }
    match s.split_once('.') {
        Some((int_part, frac_part)) => {
            if int_part.is_empty() || frac_part.is_empty() || frac_part.contains('.') {
                return None;
            }
            let digits = format!("{int_part}{frac_part}");
            let mantissa = digits.parse::<u128>().ok()?;
            Some((mantissa, frac_part.len() as u32))
        }
        None => Some((s.parse::<u128>().ok()?, 0)),
    }
}

/// Compares two fixed-point decimals `a` and `b` without floating-point rounding.
fn fixed_lt(a: (u128, u32), b: (u128, u32)) -> Option<bool> {
    let common = a.1.max(b.1);
    let a_scaled = a.0.checked_mul(10u128.checked_pow(common - a.1)?)?;
    let b_scaled = b.0.checked_mul(10u128.checked_pow(common - b.1)?)?;
    Some(a_scaled < b_scaled)
}

/// Computes the minimum base size >= `max(min_base, ceil(min_quote / price))` rounded up to
/// an integer multiple of `base_step`, using checked `u128` fixed-point arithmetic.
fn compute_min_base_size(
    min_base_str: &str,
    min_quote_str: &str,
    price_str: &str,
    base_step_str: &str,
) -> Option<String> {
    let (min_base_m, min_base_s) = parse_fixed_decimal(min_base_str)?;
    let (min_quote_m, min_quote_s) = parse_fixed_decimal(min_quote_str)?;
    let (price_m, price_s) = parse_fixed_decimal(price_str)?;
    let (step_m, step_s) = parse_fixed_decimal(base_step_str)?;
    if price_m == 0 || step_m == 0 {
        return None;
    }

    let decimals = min_base_s.max(step_s);
    let min_base_scaled = min_base_m.checked_mul(10u128.checked_pow(decimals - min_base_s)?)?;
    let step_scaled = step_m.checked_mul(10u128.checked_pow(decimals - step_s)?)?;

    let num = min_quote_m.checked_mul(10u128.checked_pow(decimals.checked_add(price_s)?)?)?;
    let den = price_m.checked_mul(10u128.checked_pow(min_quote_s)?)?;
    let min_from_quote_scaled = num.div_ceil(den);

    let required_scaled = min_base_scaled.max(min_from_quote_scaled);
    let rounded_scaled = required_scaled
        .div_ceil(step_scaled)
        .checked_mul(step_scaled)?;

    let scale_factor = 10u128.checked_pow(decimals)?;
    let int_part = rounded_scaled / scale_factor;
    if decimals == 0 {
        Some(int_part.to_string())
    } else {
        let frac_part = rounded_scaled % scale_factor;
        let width = decimals as usize;
        Some(format!("{int_part}.{frac_part:0width$}"))
    }
}

/// Extracts available balance for `currency` from Revolut X `GET /api/1.0/balances` response.
fn available_balance(balances: &Value, currency: &str) -> Option<(u128, u32)> {
    let entries = balances
        .as_array()
        .or_else(|| balances.get("data").and_then(Value::as_array))?;

    for entry in entries {
        let Some(entry_ccy) = entry.get("currency").and_then(Value::as_str) else {
            continue;
        };
        if entry_ccy.eq_ignore_ascii_case(currency) {
            let avail_str = entry.get("available").and_then(Value::as_str)?;
            return parse_fixed_decimal(avail_str);
        }
    }
    Some((0, 0))
}

#[tokio::test]
#[ignore = "requires live REVX_API_KEY and SIGNING_KEY_PATH"]
async fn live_read_endpoints_parse_production_responses() -> Result<(), Error> {
    let client = Client::from_env()?;
    let symbol = "BTC-USD";
    let now_u128 = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| Error::Clock)?
        .as_millis();
    let now = u64::try_from(now_u128).map_err(|_| Error::Clock)?;

    client.order_book(symbol, Some(2)).await?;
    client
        .candles(
            symbol,
            CandleQuery {
                interval: Some(CandleInterval::Min1),
                since: Some(now.saturating_sub(120_000)),
                until: Some(now),
            },
        )
        .await?;
    client
        .trades(
            symbol,
            TradeQuery {
                start_date: Some(now.saturating_sub(60_000)),
                end_date: Some(now),
                limit: Some(1),
                ..Default::default()
            },
        )
        .await?;
    client
        .private_trades(
            symbol,
            TradeQuery {
                limit: Some(1),
                ..Default::default()
            },
        )
        .await?;
    client.pairs().await?;
    client.currencies().await?;
    client.balances().await?;
    client
        .active_orders(ActiveOrdersQuery {
            limit: Some(1),
            ..Default::default()
        })
        .await?;
    client
        .historical_orders(HistoricalOrdersQuery {
            limit: Some(1),
            ..Default::default()
        })
        .await?;

    Ok(())
}

#[tokio::test]
#[ignore = "requires live REVX_API_KEY and SIGNING_KEY_PATH"]
async fn live_order_lifecycle_places_replaces_and_cleans_up() -> Result<(), Error> {
    let client = Client::from_env()?;
    let symbol = "BTC-USD";

    let pairs = client.pairs().await?;
    let pair_entry = pairs
        .get("BTC/USD")
        .or_else(|| pairs.get("BTC-USD"))
        .or_else(|| {
            pairs
                .get("data")
                .and_then(|d| d.get("BTC/USD").or_else(|| d.get("BTC-USD")))
        });
    let Some(rules) = pair_entry.and_then(Value::as_object) else {
        eprintln!("[live-test] WARN: BTC/USD pair missing from configuration; skipping");
        return Ok(());
    };
    if rules.get("status").and_then(Value::as_str) != Some("active") {
        eprintln!("[live-test] WARN: BTC/USD pair is not active; skipping");
        return Ok(());
    }

    let (Some(min_base_str), Some(min_quote_str), Some(base_step_str)) = (
        rules.get("min_order_size").and_then(Value::as_str),
        rules.get("min_order_size_quote").and_then(Value::as_str),
        rules.get("base_step").and_then(Value::as_str),
    ) else {
        return Err(Error::InvalidRequest(
            "BTC/USD pair rules missing sizing fields".into(),
        ));
    };

    let book = client.order_book(symbol, Some(5)).await?;
    let (Some(best_bid), Some(best_ask)) = (book.data.bids.first(), book.data.asks.first()) else {
        eprintln!("[live-test] WARN: empty order book for {symbol}; skipping");
        return Ok(());
    };
    let Some(deeper_bid) = book.data.bids.get(2).or_else(|| book.data.bids.get(1)) else {
        eprintln!("[live-test] WARN: insufficient bid depth for passive test order; skipping");
        return Ok(());
    };
    let replace_bid = book.data.bids.get(1).unwrap_or(deeper_bid);
    if deeper_bid.price == replace_bid.price {
        eprintln!("[live-test] WARN: duplicate bid price levels; skipping replace lifecycle");
        return Ok(());
    }

    let (Some(bid_dec), Some(ask_dec)) = (
        parse_fixed_decimal(&best_bid.price),
        parse_fixed_decimal(&best_ask.price),
    ) else {
        return Err(Error::InvalidRequest("invalid top-of-book prices".into()));
    };
    if !fixed_lt(bid_dec, ask_dec).unwrap_or(false) {
        eprintln!("[live-test] WARN: refusing to place order on a crossed book");
        return Ok(());
    }

    let price = deeper_bid.price.clone();
    let Some(base_size) = compute_min_base_size(min_base_str, min_quote_str, &price, base_step_str)
    else {
        return Err(Error::InvalidRequest(
            "failed to compute minimum order size".into(),
        ));
    };

    let balances = client.balances().await?;
    if let (Some(avail_usd), Some((price_m, price_s)), Some((size_m, size_s))) = (
        available_balance(&balances, "USD"),
        parse_fixed_decimal(&price),
        parse_fixed_decimal(&base_size),
    ) && let Some(notional_m) = price_m.checked_mul(size_m)
    {
        let notional_dec = (notional_m, price_s.saturating_add(size_s));
        if fixed_lt(avail_usd, notional_dec).unwrap_or(false) {
            eprintln!(
                "[live-test] WARN: insufficient available USD balance for test order ({base_size} BTC @ ${price}); skipping placement"
            );
            return Ok(());
        }
    }

    let placed = match client
        .place_order(PlaceOrder {
            client_order_id: ClientOrderId::new(),
            symbol: symbol.into(),
            side: Side::Buy,
            order_configuration: OrderConfig::Limit(LimitOrder {
                size: Size::base(base_size),
                price,
                time_in_force: Some(TimeInForce::Gtc),
                execution_instructions: None,
            }),
        })
        .await
    {
        Ok(receipt) => receipt,
        Err(err) if err.is_order_rejected() => {
            eprintln!("[live-test] WARN: venue rejected test order ({err}); skipping lifecycle");
            return Ok(());
        }
        Err(err) => return Err(err),
    };

    let mut order_id = placed.data.venue_order_id;

    let lifecycle = async {
        let details = wait_until_visible(&client, &order_id).await?;
        let fetched_id = details
            .data
            .get("id")
            .or_else(|| details.data.get("venue_order_id"))
            .and_then(Value::as_str);
        if fetched_id != Some(order_id.as_str()) {
            return Err(Error::InvalidRequest("created order ID mismatch".into()));
        }

        let replaced = client
            .replace_order(
                &order_id,
                ReplaceOrder {
                    client_order_id: ClientOrderId::new(),
                    price: Some(replace_bid.price.clone()),
                    ..Default::default()
                },
            )
            .await?;
        order_id = replaced.data.venue_order_id;
        wait_until_visible(&client, &order_id).await?;
        Ok::<(), Error>(())
    }
    .await;

    let cancel_res = client.cancel_order(&order_id).await;
    if let Err(ref err) = cancel_res {
        eprintln!("[live-test] WARN: cleanup cancel_order({order_id}) returned: {err}");
    }

    if let Err(ref err) = lifecycle
        && err.is_ambiguous_execution()
    {
        let _ = client.cancel_all_orders().await;
    }

    lifecycle?;
    if let Err(err) = cancel_res
        && !err.is_order_rejected()
    {
        return Err(err);
    }

    Ok(())
}
