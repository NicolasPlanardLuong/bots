# Revolut X Trading Bot Engineering Guide (`revx_client`)

This repository uses the `revx_client` async Rust crate to interact with the **Revolut X Crypto Exchange REST API**.

> **Engineering Philosophy:** Trading bots operate in adversarial, asynchronous environments where network partitions, rate limits, partial fills, and exchange-side eventual consistency are routine. Every bot built on `revx_client` MUST follow the canonical patterns in this document. Never introduce floating-point pricing, panicking unwraps, or unguarded order retries.

---

## 1. Non-Negotiable Invariants (Golden Rules)

1. **Zero Floating-Point Arithmetic for Money:**
   Never use `f64` or `f32` to compute prices, order sizes, step rounding, or notional balances. All Revolut X amounts are exact decimal strings (`"95000.50"`, `"0.001"`). Use checked `u128` fixed-point scaling (see Section 5.3) or `rust_decimal`.
2. **Strict Decimal String Formatting:**
   `revx_client` rejects invalid decimals locally before making any network call (`ErrorKind::InvalidRequest`). Price and size strings MUST:
   - Be strictly positive ($> 0$).
   - Contain no leading/trailing whitespace (`" 100 "` is invalid).
   - Contain no leading or trailing decimal points (`".5"` and `"5."` are invalid; use `"0.5"` and `"5"`).
3. **Never Panic in a Trading Loop:**
   Do not use `.unwrap()`, `.expect()`, or indexing (`book.bids[0]`) in live strategy or execution paths. Always handle empty books (`bids.first()`) and route every `Result<_, revx_client::Error>` through `err.classify()`.
4. **Never Blindly Retry Mutating Calls on `AmbiguousExecution`:**
   If `place_order`, `replace_order`, or `cancel_order` returns an error where `err.is_ambiguous_execution()` is `true` (mid-flight timeout, `502`/`503`/`504`, or response deserialization failure), **the order may already be live on the matching engine**. Reconcile state via `active_orders`, `historical_orders`, or `order` before placing any replacement order.
5. **Always Track the New `venue_order_id` After `replace_order`:**
   On Revolut X, `replace_order` returns a `PlaceOrder`/`ReplaceOrder` receipt (`OrderReceipt`) with a **new** `venue_order_id`. Immediately replace your locally tracked order ID with `receipt.data.venue_order_id`.
6. **Fresh UUID v4 `ClientOrderId` on Every Order & Replacement:**
   `ClientOrderId::new()` generates a validated UUID v4. Never reuse a `ClientOrderId` across distinct orders or `ReplaceOrder` calls, and never pass non-v4 UUIDs.
7. **Honor `Retry-After` on Rate Limits (HTTP 429):**
   Revolut X returns `Retry-After` values in milliseconds (e.g., `"20"` means $20\text{ ms}$). Always sleep for `err.retry_after().unwrap_or(Duration::from_millis(250))` when `err.classify() == ErrorKind::RateLimited`.
8. **Account for Post-Placement Eventual Consistency:**
   Immediately calling `client.order(&venue_order_id)` after `place_order` or `replace_order` can transiently return HTTP `404` (`err.is_not_found()`). Poll with a short backoff (e.g., 5 attempts spaced by $150\text{--}250\text{ ms}$) before assuming the order disappeared.

---

## 2. Client Initialization & Multi-Bot Isolation

`Client` wraps an `Arc` internally and is cheaply cloneable (`client.clone()`). Share one `Client` instance across all Tokio tasks for the same API key so HTTP connection pooling (`tcp_nodelay: true`, keep-alive) is preserved.

### Environment Variables
- `REVX_API_KEY`: Revolut X API key (automatically redacted in `Debug` output).
- `SIGNING_KEY_PATH`: Path to the PKCS#8 Ed25519 private key `.pem` file. Supports `~/` expansion and resolves relative paths against the `.env` file's parent directory.
- `REVX_BASE_URL` *(optional)*: Defaults to `https://revx.revolut.com/api/`.

### Loading Patterns
```rust
use revx_client::{Client, ClientConfig};
use std::time::Duration;

// 1. Single-bot binary: walks up ancestor directories to find `.env`,
//    falling back to process environment variables without mutating global env.
let client = Client::from_env()?;

// 2. Multi-bot process: load isolated credentials per strategy without race conditions.
let btc_client = Client::from_env_file("bots/btc.env")?;
let eth_client = Client::from_env_file("bots/eth.env")?;

// 3. Custom transport timeouts (default: 3s connect, 5s request).
let tuned_client = Client::from_env_with_config(ClientConfig {
    connect_timeout: Duration::from_secs(2),
    request_timeout: Duration::from_secs(4),
    ..Default::default()
})?;
```

---

## 3. Complete `revx_client` API Reference & Venue Quirks

| Method | Endpoint | Return Type | Critical Notes & Venue Quirks |
| :--- | :--- | :--- | :--- |
| `order_book(symbol, limit)` | `GET /1.0/order-book/{symbol}` | `ApiResponse<OrderBook>` | `asks` or `bids` may be empty (one-sided book). `limit` must be $\ge 1$ if `Some`. |
| `candles(symbol, CandleQuery)` | `GET /1.0/candles/{symbol}` | `ApiResponse<Vec<Candle>>` | `until` must be $\ge$ `since`. Intervals: `Min1`..`Day28`. |
| `trades(symbol, TradeQuery)` | `GET /1.0/trades/all/{symbol}` | `ApiResponse<Vec<Trade>>` | `end_date - start_date` must be $\ge 0$ and $\le 30\text{ days}$ ($2\,592\,000\,000\text{ ms}$). |
| `private_trades(symbol, TradeQuery)` | `GET /1.0/trades/private/{symbol}` | `ApiResponse<Vec<Trade>>` | Authenticated fills for `symbol`. Same $30\text{-day}$ max window. |
| `pairs()` | `GET /1.0/configuration/pairs` | `serde_json::Value` | **Quirk:** Keys may use `"BTC/USD"` or `"BTC-USD"` and may be top-level or nested under `"data"`. |
| `currencies()` | `GET /1.0/configuration/currencies` | `serde_json::Value` | Currency precision and metadata. |
| `balances()` | `GET /1.0/balances` | `serde_json::Value` | Entries contain `"currency"`, `"available"`, `"reserved"`, `"total"` as decimal strings. |
| `active_orders(ActiveOrdersQuery)` | `GET /1.0/orders/active` | `JsonResponse` | Filter by `symbols`, `order_states`, `order_types`, `side`, `cursor`, `limit`. |
| `historical_orders(HistoricalOrdersQuery)` | `GET /1.0/orders/historical` | `JsonResponse` | Supports `start_date` and `end_date` ($end\_date \ge start\_date$). |
| `order(venue_order_id)` | `GET /1.0/orders/{id}` | `JsonResponse` | Returns `404` (`is_not_found()`) if unknown or not yet indexed. |
| `place_order(PlaceOrder)` | `POST /1.0/orders` | `ApiResponse<OrderReceipt>` | Supports `Market`, `Limit`, `Conditional`, and `Tpsl` configurations. |
| `replace_order(id, ReplaceOrder)` | `PUT /1.0/orders/{id}` | `ApiResponse<OrderReceipt>` | Returns a **new** `venue_order_id`. Uses tri-state `Patch<T>` for `take_profit`/`stop_loss`. |
| `cancel_order(venue_order_id)` | `DELETE /1.0/orders/{id}` | `Result<(), Error>` | Returns `404` (`is_order_rejected()`) if already filled or canceled. |
| `cancel_all_orders()` | `DELETE /1.0/orders` | `Result<(), Error>` | Emergency kill-switch for all open orders on the account. |

### Domain Types Quick Reference
- **Symbols:** Always pass hyphenated pairs (`"BTC-USD"`, `"ETH-EUR"`) to `Client` methods.
- **`Side`:** `Side::Buy`, `Side::Sell`. (`Side::Unknown` exists only as a resilient deserialization fallback for market data and is rejected if sent in requests.)
- **`Size`:** `Size::base("0.005")` (`base_size`) or `Size::quote("100.00")` (`quote_size`).
- **`TimeInForce`:** `TimeInForce::Gtc` (Good-Til-Canceled) or `TimeInForce::Ioc` (Immediate-Or-Cancel).
- **`ReplaceOrder` & `Patch<T>`:**
  - `Patch::Unchanged` (default): field is omitted from JSON.
  - `Patch::Set(Trigger { .. })`: updates the trigger.
  - `Patch::Clear`: serializes as `null` to remove the trigger.
  - At least one field on `ReplaceOrder` must be modified, and `take_profit` and `stop_loss` cannot both be `Patch::Clear`.

---

## 4. Error Classification & Recovery Matrix

Every `revx_client::Error` maps deterministically to an `ErrorKind` via `err.classify()`. Bots MUST structure their error handling around this matrix:

| `ErrorKind` | Trigger Conditions | Helper Predicates | Mandatory Bot Action |
| :--- | :--- | :--- | :--- |
| `Fatal` | Invalid API key/PEM, missing env var, bad base URL, clock skew, HTTP `3xx`, `401`, `403`, `405`, `410` | `err.is_fatal()` | **Halt quoting immediately**, cancel open orders if possible, and emit a critical alert. |
| `RateLimited` | HTTP `429` | `err.retry_after()` | Log warning, `tokio::time::sleep(err.retry_after().unwrap_or(Duration::from_millis(250))).await`, and continue loop. |
| `Transient` | Connect error, HTTP `408`, `425`, `500`, `501`, `505+`, or network error on `GET` | `err.is_transient()` | Log warning, apply exponential backoff with jitter, and retry idempotent reads. |
| `AmbiguousExecution` | Timeout/body/decode error after connection, HTTP `502..=504`, or `JsonDeserialize` | `err.is_ambiguous_execution()` | **DO NOT blindly place a duplicate order.** Query `active_orders` / `historical_orders` by `client_order_id` to check if the order landed. |
| `OrderRejected` | HTTP `400`, `404`, `409`, `422` | `err.is_order_rejected()`, `err.is_not_found()`, `err.is_insufficient_funds()` | Log warning, reconcile local order state (e.g., mark order closed on `404` or pause side on `is_insufficient_funds()`), and continue. |
| `InvalidRequest` | Local validation failure (zero/negative decimal, bad symbol, empty `ReplaceOrder`) | `err.is_invalid_request()` | Log bug/warning, skip the malformed quote for this tick, and continue without halting. |

---

## 5. Canonical Reference Implementations ("Good Plants")

Copy and adapt these proven patterns when building new bots.

### 5.1 Non-Halting Order Placement & Error Dispatcher

```rust
use revx_client::{Client, ClientOrderId, Error, ErrorKind, OrderReceipt, PlaceOrder};
use std::time::Duration;
use tracing::{error, info, warn};

pub enum ExecutionOutcome {
    Placed(OrderReceipt),
    NeedsReconciliation(ClientOrderId),
    Skipped,
    HaltBot,
}

pub async fn submit_order_safely(client: &Client, order: PlaceOrder) -> ExecutionOutcome {
    let cid = order.client_order_id;
    match client.place_order(order).await {
        Ok(resp) => {
            info!(
                venue_order_id = %resp.data.venue_order_id,
                client_order_id = %resp.data.client_order_id,
                state = %resp.data.state,
                "order accepted"
            );
            ExecutionOutcome::Placed(resp.data)
        }
        Err(err) => match err.classify() {
            ErrorKind::Fatal => {
                error!(%err, "fatal client/auth error; halting bot");
                ExecutionOutcome::HaltBot
            }
            ErrorKind::RateLimited => {
                let wait = err.retry_after().unwrap_or(Duration::from_millis(250));
                warn!(?wait, "rate limited on place_order; backing off");
                tokio::time::sleep(wait).await;
                ExecutionOutcome::Skipped
            }
            ErrorKind::AmbiguousExecution => {
                warn!(%err, client_order_id = %cid, "ambiguous execution; reconciling before retry");
                ExecutionOutcome::NeedsReconciliation(cid)
            }
            ErrorKind::OrderRejected => {
                if err.is_insufficient_funds() {
                    warn!(%err, "insufficient available balance; skipping side");
                } else {
                    warn!(%err, "venue rejected order");
                }
                ExecutionOutcome::Skipped
            }
            ErrorKind::InvalidRequest => {
                warn!(%err, "local validation rejected order; check rounding/sizing");
                ExecutionOutcome::Skipped
            }
            ErrorKind::Transient => {
                warn!(%err, "transient error on place_order");
                ExecutionOutcome::Skipped
            }
        },
    }
}
```

### 5.2 Reconciling Ambiguous Execution by `ClientOrderId`

When `submit_order_safely` returns `ExecutionOutcome::NeedsReconciliation(cid)`, locate the order in active or recent historical orders before taking further action:

```rust
use revx_client::{ActiveOrdersQuery, Client, ClientOrderId, Error, HistoricalOrdersQuery};
use serde_json::Value;

pub async fn find_order_by_client_id(
    client: &Client,
    symbol: &str,
    target_cid: ClientOrderId,
) -> Result<Option<Value>, Error> {
    let target = target_cid.to_string();

    let active = client
        .active_orders(ActiveOrdersQuery {
            symbols: Some(vec![symbol.to_string()]),
            limit: Some(100),
            ..Default::default()
        })
        .await?;

    if let Some(orders) = active.data.as_array()
        && let Some(found) = orders.iter().find(|o| {
            o.get("client_order_id").and_then(Value::as_str) == Some(target.as_str())
        })
    {
        return Ok(Some(found.clone()));
    }

    let hist = client
        .historical_orders(HistoricalOrdersQuery {
            symbols: Some(vec![symbol.to_string()]),
            limit: Some(50),
            ..Default::default()
        })
        .await?;

    if let Some(orders) = hist.data.as_array()
        && let Some(found) = orders.iter().find(|o| {
            o.get("client_order_id").and_then(Value::as_str) == Some(target.as_str())
        })
    {
        return Ok(Some(found.clone()));
    }

    Ok(None)
}
```

### 5.3 Exact Fixed-Point Decimal Math & Exchange Rules

Always load `min_order_size`, `min_order_size_quote`, `base_step`, and `quote_step` (or tick size) from `client.pairs()` on startup and quantize every price and size using checked `u128` arithmetic:

```rust
use serde_json::Value;

/// Parses a strict non-negative decimal string into `(unscaled_mantissa, fractional_digits)`.
pub fn parse_fixed_decimal(s: &str) -> Option<(u128, u32)> {
    let s = s.trim();
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit() || b == b'.') {
        return None;
    }
    match s.split_once('.') {
        Some((int_part, frac_part)) => {
            if int_part.is_empty() || frac_part.is_empty() || frac_part.contains('.') {
                return None;
            }
            let mantissa = format!("{int_part}{frac_part}").parse::<u128>().ok()?;
            Some((mantissa, frac_part.len() as u32))
        }
        None => Some((s.parse::<u128>().ok()?, 0)),
    }
}

/// Formats `(mantissa, scale)` back into a clean decimal string without trailing zeros.
pub fn format_fixed_decimal(mantissa: u128, scale: u32) -> Option<String> {
    if scale == 0 {
        return Some(mantissa.to_string());
    }
    let factor = 10u128.checked_pow(scale)?;
    let int_part = mantissa / factor;
    let frac_part = mantissa % factor;
    if frac_part == 0 {
        return Some(int_part.to_string());
    }
    let width = scale as usize;
    let raw = format!("{int_part}.{frac_part:0width$}");
    Some(raw.trim_end_matches('0').to_string())
}

/// Rounds `value_str` down to an exact integer multiple of `step_str`.
pub fn quantize_down(value_str: &str, step_str: &str) -> Option<String> {
    let (val_m, val_s) = parse_fixed_decimal(value_str)?;
    let (step_m, step_s) = parse_fixed_decimal(step_str)?;
    if step_m == 0 {
        return None;
    }
    let scale = val_s.max(step_s);
    let val_scaled = val_m.checked_mul(10u128.checked_pow(scale - val_s)?)?;
    let step_scaled = step_m.checked_mul(10u128.checked_pow(scale - step_s)?)?;
    let quantized = (val_scaled / step_scaled).checked_mul(step_scaled)?;
    format_fixed_decimal(quantized, scale)
}

/// Extracts pair configuration handling both `"BTC-USD"` and `"BTC/USD"` keys.
pub fn lookup_pair_rules<'a>(pairs_json: &'a Value, base: &str, quote: &str) -> Option<&'a Value> {
    let slash_key = format!("{base}/{quote}");
    let hyphen_key = format!("{base}-{quote}");
    pairs_json
        .get(&slash_key)
        .or_else(|| pairs_json.get(&hyphen_key))
        .or_else(|| {
            pairs_json
                .get("data")
                .and_then(|d| d.get(&slash_key).or_else(|| d.get(&hyphen_key)))
        })
}
```

### 5.4 Eventual-Consistency Order Lookup

```rust
use revx_client::{Client, Error, JsonResponse};
use std::time::Duration;

pub async fn wait_until_order_visible(
    client: &Client,
    venue_order_id: &str,
) -> Result<JsonResponse, Error> {
    let mut attempt = 0u8;
    loop {
        match client.order(venue_order_id).await {
            Err(err) if err.is_not_found() && attempt < 5 => {
                attempt += 1;
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            other => return other,
        }
    }
}
```

---

## 6. Forbidden Anti-Patterns ("Weeds" to Reject)

AI agents reviewing or generating code in this repository MUST flag and eliminate these anti-patterns:

- **Float-to-string formatting for orders:** `format!("{:.4}", price)` or `size_f64.to_string()` (causes precision drift, scientific notation like `"1e-5"`, or step violations).
- **Retrying `place_order` inside a loop on `Err(_)`:** Always inspect `err.classify()` first; blind retries on `AmbiguousExecution` create double fills.
- **Keeping the old `venue_order_id` after `replace_order`:** Subsequent `cancel_order` or `replace_order` calls will fail with `404 Not Found`.
- **Ignoring `Retry-After` or sleeping fixed seconds on `429`:** Revolut X rate-limit windows are often sub-second (`20ms`–`350ms`); use `err.retry_after()`.
- **Assuming `order_book` always has both sides:** Both `book.data.bids` and `book.data.asks` can be empty during thin liquidity or maintenance.
- **Calling `std::env::set_var` in async tests or multi-bot runners:** Use `Client::from_env_file` or `Client::with_base_url`.
- **Panicking on non-fatal API errors:** `422` (post-only cross, insufficient funds, min notional) and `404` (already filled before cancel) are normal market events—never crash the bot on them.

---

## 7. Testing Standards for New Trading Bots

1. **Deterministic Unit Tests:** Test strategy signal generation, fixed-point quantization, inventory limits, and state transitions purely in memory without network calls.
2. **HTTP Mock Integration Tests (`wiremock`):** Spin up a `wiremock::MockServer`, construct `Client::with_base_url("test-key", signing_key, &format!("{}/api/", server.uri()))`, and verify:
   - Outgoing JSON payloads (`client_order_id`, `symbol`, `side`, `order_configuration`).
   - Behavior under simulated `429` (`Retry-After: 25`), `504` (`AmbiguousExecution` reconciliation flow), `422` (`OrderRejected`), and `401` (`Fatal` shutdown).
3. **Live Exchange Tests:** Gate any test touching production endpoints behind:
   ```rust
   #[tokio::test]
   #[ignore = "requires live REVX_API_KEY and SIGNING_KEY_PATH"]
   async fn live_strategy_smoke_test() -> Result<(), revx_client::Error> { ... }
   ```
   Live tests must verify `status == "active"`, check `balances()` beforehand, place passive limit orders deep in the book away from the spread, and guarantee cleanup via `cancel_order` (falling back to `cancel_all_orders()` on `is_ambiguous_execution()`).