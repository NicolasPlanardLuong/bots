//! `VenuePort` port trait and `RevxVenueAdapter` over the frozen `revx_client::Client` crate.
//!
//! Traceability:
//! - `REQ-VEN-001`: Constructs `OrderConfig::Limit(LimitOrder { size: Size::BaseSize(..), price, time_in_force: Some(TimeInForce::Gtc), execution_instructions: Some(vec!["POST_ONLY".into()]) })` on `pair.symbol_dash()`.
//! - `REQ-VEN-002`: Loads and validates `pair.symbol_dash()` / `pair.symbol_slash()` `status == "active"` and step/min rules via `client.pairs()`.
//! - `REQ-VEN-005..007`: Translates `OrderReceipt`, `HTTP 404`, `HTTP 422`, `HTTP 429` (`err.retry_after()`), `AmbiguousExecution`, and `Fatal` errors into pure `VenueEvent`s.
//! - `REQ-EXEC-001..005`: Bridges pure `ClientCid` <-> `revx_client::ClientOrderId`.

use std::fmt;
use std::future::Future;

use revx_client::{
    ActiveOrdersQuery, Client, ClientOrderId, Error as RevxError, ErrorKind, HistoricalOrdersQuery,
    LimitOrder, OrderConfig, PlaceOrder, ReplaceOrder, Side, Size, TimeInForce,
};
use serde_json::Value;

use crate::config::POST_ONLY_INSTRUCTION;
use crate::domain::{
    BalanceSnapshot, BarSide, BaseQty, BookTick, ClientCid, DomainTypeError, EndpointFamily,
    FixedDecimal, MoneyError, MutationOp, ObservedOrderSnapshot, PairRules, Price, QuoteAmount,
    TradingPair, TsMs, VenueCommand, VenueEvent, VenueOrderId,
};

/// Errors occurring during live startup pair-rule inspection or client initialization (`REQ-VEN-002`, `REQ-EXEC-005`).
#[derive(Debug)]
pub enum LiveAdapterError {
    /// Underlying `revx_client::Error` returned by transport or key loading.
    Client(RevxError),
    /// Configured trading pair missing, inactive, or lacking valid positive step/minimum metadata (`REQ-VEN-002`).
    InvalidPairMetadata(String),
    /// Decimal conversion error on venue wire fields (`REQ-VEN-003`).
    Money(MoneyError),
    /// Domain identifier validation failure.
    Domain(DomainTypeError),
}

impl fmt::Display for LiveAdapterError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Client(e) => write!(f, "revx_client error: {e}"),
            Self::InvalidPairMetadata(msg) => write!(f, "invalid venue pair metadata: {msg}"),
            Self::Money(e) => write!(f, "venue money parse error: {e}"),
            Self::Domain(e) => write!(f, "venue domain validation error: {e}"),
        }
    }
}

impl std::error::Error for LiveAdapterError {}

impl From<RevxError> for LiveAdapterError {
    fn from(value: RevxError) -> Self {
        Self::Client(value)
    }
}

impl From<MoneyError> for LiveAdapterError {
    fn from(value: MoneyError) -> Self {
        Self::Money(value)
    }
}

impl From<DomainTypeError> for LiveAdapterError {
    fn from(value: DomainTypeError) -> Self {
        Self::Domain(value)
    }
}

/// Asynchronous boundary port decoupling `LiveRunner` from concrete HTTP sockets (`REQ-VEN-001..007`, `REQ-EXEC-001..005`).
pub trait VenuePort: Send {
    /// Fetches `GET /1.0/configuration/pairs`, verifies `pair` (`symbol_dash` / `symbol_slash`) is `"active"`,
    /// and resolves validated `PairRules` (`REQ-VEN-002`).
    fn load_pair_rules(
        &mut self,
        pair: &TradingPair,
    ) -> impl Future<Output = Result<PairRules, LiveAdapterError>> + Send;

    /// Fetches `GET /1.0/order-book/{pair.symbol_dash()}`, returning `Ok(Some(tick))` on valid BBO,
    /// `Ok(None)` on empty/degenerate book (`REQ-STR-001`), or `Err(event)` on `429` / `Transient` / `Fatal`
    /// transport outcomes (`REQ-VEN-006`, `REQ-EXEC-002`, `REQ-EXEC-005`).
    fn poll_book_tick(
        &mut self,
        pair: &TradingPair,
        now: TsMs,
    ) -> impl Future<Output = Result<Option<BookTick>, VenueEvent>> + Send;

    /// Executes a single `VenueCommand` emitted by `OrderReconciler` and translates the outcome into a pure `VenueEvent`
    /// (`REQ-VEN-001`, `REQ-VEN-005..007`, `REQ-EXEC-001..005`).
    fn execute_command(
        &mut self,
        now: TsMs,
        cmd: VenueCommand,
    ) -> impl Future<Output = VenueEvent> + Send;
}

/// Production Revolut X adapter wrapping frozen `revx_client::Client` and the active `TradingPair` (`REQ-VEN-001..007`, `REQ-EXEC-001..005`).
#[derive(Debug, Clone)]
pub struct RevxVenueAdapter {
    client: Client,
    pair: TradingPair,
}

impl RevxVenueAdapter {
    /// Wraps an initialized `revx_client::Client` and validated `TradingPair`.
    pub const fn new(client: Client, pair: TradingPair) -> Self {
        Self { client, pair }
    }

    /// Borrows the underlying `revx_client::Client`.
    pub const fn client(&self) -> &Client {
        &self.client
    }

    /// Borrows the configured `TradingPair`.
    pub const fn pair(&self) -> &TradingPair {
        &self.pair
    }

    /// Maps domain `BarSide` strictly to `revx_client::Side` (`Buy` / `Sell`) (`REQ-VEN-001`).
    pub const fn to_revx_side(side: BarSide) -> Side {
        match side {
            BarSide::Buy => Side::Buy,
            BarSide::Sell => Side::Sell,
        }
    }

    /// Converts a pure `ClientCid` into a validated `revx_client::ClientOrderId` (`REQ-EXEC-001`).
    pub fn to_revx_client_order_id(cid: ClientCid) -> Result<ClientOrderId, LiveAdapterError> {
        let hyphenated = cid.to_hyphenated_string();
        ClientOrderId::parse(&hyphenated).map_err(LiveAdapterError::Client)
    }

    /// Builds a `POST_ONLY` `TimeInForce::Gtc` `PlaceOrder` for `pair.symbol_dash()` (`REQ-VEN-001`, `REQ-VEN-003`).
    pub fn build_post_only_limit_order(
        pair: &TradingPair,
        cid: ClientCid,
        side: BarSide,
        price: Price,
        base_size: BaseQty,
    ) -> Result<PlaceOrder, LiveAdapterError> {
        let client_order_id = Self::to_revx_client_order_id(cid)?;
        Ok(PlaceOrder {
            client_order_id,
            symbol: pair.symbol_dash(),
            side: Self::to_revx_side(side),
            order_configuration: OrderConfig::Limit(LimitOrder {
                size: Size::BaseSize(base_size.format_wire()?),
                price: price.format_wire()?,
                time_in_force: Some(TimeInForce::Gtc),
                execution_instructions: Some(vec![POST_ONLY_INSTRUCTION.to_string()]),
            }),
        })
    }

    /// Builds a `ReplaceOrder` (`PUT /1.0/orders/{id}`) carrying a fresh UUID v4 `ClientOrderId` (`REQ-VEN-007`, `REQ-EXEC-003`).
    pub fn build_replace_limit_order(
        new_cid: ClientCid,
        price: Price,
        base_size: BaseQty,
    ) -> Result<ReplaceOrder, LiveAdapterError> {
        let client_order_id = Self::to_revx_client_order_id(new_cid)?;
        Ok(ReplaceOrder {
            client_order_id,
            size: Some(Size::BaseSize(base_size.format_wire()?)),
            price: Some(price.format_wire()?),
            ..ReplaceOrder::default()
        })
    }

    /// Parses `PairRules` from Revolut X `GET /1.0/configuration/pairs` (and optional `currencies`) JSON (`REQ-VEN-002`).
    pub fn extract_pair_rules_from_json(
        pair: &TradingPair,
        pairs_json: &Value,
        currencies_json: Option<&Value>,
    ) -> Result<PairRules, LiveAdapterError> {
        let entry = lookup_pair_entry(pairs_json, pair).ok_or_else(|| {
            LiveAdapterError::InvalidPairMetadata(format!(
                "trading pair `{}` (`{}`) not found in `/1.0/configuration/pairs`",
                pair.symbol_dash(),
                pair.symbol_slash()
            ))
        })?;

        let status = entry
            .get("status")
            .and_then(Value::as_str)
            .unwrap_or("missing");
        if !status.eq_ignore_ascii_case("active") {
            return Err(LiveAdapterError::InvalidPairMetadata(format!(
                "trading pair `{}` status is `{status}` (expected `active`)",
                pair.symbol_dash()
            )));
        }

        let price_step_dec = extract_decimal_field(
            entry,
            &["quote_step", "price_step", "tick_size"],
            &["quote_scale", "price_scale"],
        )
        .ok_or_else(|| {
            LiveAdapterError::InvalidPairMetadata(format!(
                "missing positive price/quote step metadata for `{}`",
                pair.symbol_dash()
            ))
        })?;
        let price_step = Price::new(price_step_dec)?;

        let base_step_dec = extract_decimal_field(
            entry,
            &["base_step", "lot_size", "step_size"],
            &["base_scale", "size_scale"],
        )
        .ok_or_else(|| {
            LiveAdapterError::InvalidPairMetadata(format!(
                "missing positive `base_step` metadata for `{}`",
                pair.symbol_dash()
            ))
        })?;
        let base_step = BaseQty::new(base_step_dec);

        let min_base_dec =
            extract_decimal_field(entry, &["min_order_size", "min_base_size", "min_size"], &[])
                .ok_or_else(|| {
                    LiveAdapterError::InvalidPairMetadata(format!(
                        "missing positive `min_order_size` metadata for `{}`",
                        pair.symbol_dash()
                    ))
                })?;
        let min_base_size = BaseQty::new(min_base_dec);

        let min_quote_dec = extract_decimal_field(
            entry,
            &["min_order_size_quote", "min_quote_size", "min_notional"],
            &[],
        )
        .ok_or_else(|| {
            LiveAdapterError::InvalidPairMetadata(format!(
                "missing positive `min_order_size_quote` metadata for `{}`",
                pair.symbol_dash()
            ))
        })?;
        let min_quote_size = QuoteAmount::new(min_quote_dec);

        let quote_settle_dec = extract_decimal_field(
            entry,
            &["quote_settle_step", "settlement_step"],
            &["quote_settlement_scale"],
        )
        .or_else(|| currencies_json.and_then(|cjs| lookup_currency_step(cjs, pair.quote())))
        .unwrap_or(price_step_dec);
        let quote_settle_step = QuoteAmount::new(quote_settle_dec);

        PairRules::try_new(
            pair.clone(),
            price_step,
            quote_settle_step,
            base_step,
            min_base_size,
            min_quote_size,
        )
        .map_err(LiveAdapterError::Money)
    }

    /// Parses `BalanceSnapshot` for `pair` from Revolut X `GET /1.0/balances` JSON (`REQ-STR-008`, `REQ-EXEC-003`).
    pub fn parse_balances_json(
        pair: &TradingPair,
        balances_json: &Value,
    ) -> Result<BalanceSnapshot, LiveAdapterError> {
        let arr = balances_json
            .as_array()
            .or_else(|| balances_json.get("data").and_then(Value::as_array))
            .ok_or_else(|| {
                LiveAdapterError::InvalidPairMetadata(String::from(
                    "expected array in `/1.0/balances` response",
                ))
            })?;

        let mut free_quote = QuoteAmount::ZERO;
        let mut reserved_quote = QuoteAmount::ZERO;
        let mut free_base = BaseQty::ZERO;
        let mut reserved_base = BaseQty::ZERO;

        for item in arr {
            let Some(ccy) = item.get("currency").and_then(Value::as_str) else {
                continue;
            };
            let avail_dec =
                json_value_to_decimal(item.get("available")).unwrap_or(FixedDecimal::ZERO);
            let res_dec = json_value_to_decimal(item.get("reserved")).unwrap_or(FixedDecimal::ZERO);

            if ccy.eq_ignore_ascii_case(pair.quote()) {
                free_quote = QuoteAmount::new(avail_dec);
                reserved_quote = QuoteAmount::new(res_dec);
            } else if ccy.eq_ignore_ascii_case(pair.base()) {
                free_base = BaseQty::new(avail_dec);
                reserved_base = BaseQty::new(res_dec);
            }
        }

        Ok(BalanceSnapshot {
            free_quote,
            reserved_quote,
            free_base,
            reserved_base,
        })
    }

    /// Parses an `ObservedOrderSnapshot` from a single Revolut X order JSON object (`REQ-EXEC-003..005`).
    pub fn parse_order_snapshot(obj: &Value) -> Option<ObservedOrderSnapshot> {
        let raw_id = obj
            .get("venue_order_id")
            .or_else(|| obj.get("id"))
            .and_then(Value::as_str)?;
        let venue_order_id = VenueOrderId::new(raw_id).ok()?;

        let client_order_id = obj
            .get("client_order_id")
            .and_then(Value::as_str)
            .and_then(|s| ClientCid::parse_hyphenated(s).ok());

        let side_str = obj.get("side").and_then(Value::as_str)?;
        let side = if side_str.eq_ignore_ascii_case("buy") {
            BarSide::Buy
        } else if side_str.eq_ignore_ascii_case("sell") {
            BarSide::Sell
        } else {
            return None;
        };

        let limit_cfg = obj.get("order_configuration").and_then(|c| c.get("limit"));

        let price_dec = json_value_to_decimal(
            obj.get("price")
                .or_else(|| obj.get("limit_price"))
                .or_else(|| limit_cfg.and_then(|l| l.get("price"))),
        )?;
        let price = Price::new(price_dec).ok()?;

        let orig_dec = json_value_to_decimal(
            obj.get("base_size")
                .or_else(|| obj.get("size"))
                .or_else(|| obj.get("quantity"))
                .or_else(|| obj.get("original_size"))
                .or_else(|| limit_cfg.and_then(|l| l.get("base_size"))),
        )?;
        let original_base_size = BaseQty::new(orig_dec);

        let Some(state_str) = obj
            .get("state")
            .or_else(|| obj.get("status"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            tracing::warn!(
                order_id = raw_id,
                "order JSON payload missing required `state`/`status` field; refusing silent active fallback"
            );
            return None;
        };

        let state_lower = state_str.to_ascii_lowercase();
        let is_terminal_filled = matches!(state_lower.as_str(), "filled" | "completed");
        let is_active = match state_lower.as_str() {
            "new" | "open" | "active" | "pending" | "pending_new" | "partially_filled"
            | "resting" => true,
            "filled" | "completed" | "cancelled" | "canceled" | "rejected" | "expired"
            | "inactive" | "closed" | "done" | "replaced" => false,
            other => {
                tracing::warn!(
                    order_id = raw_id,
                    state = other,
                    "unrecognized venue order `state`/`status`; triggering explicit reconciliation"
                );
                return None;
            }
        };

        let filled_dec = json_value_to_decimal(
            obj.get("filled_size")
                .or_else(|| obj.get("filled_base_size"))
                .or_else(|| obj.get("executed_size"))
                .or_else(|| obj.get("filled_quantity")),
        )
        .unwrap_or(if is_terminal_filled {
            orig_dec
        } else {
            FixedDecimal::ZERO
        });
        let filled_base_size = BaseQty::new(filled_dec);

        Some(ObservedOrderSnapshot {
            venue_order_id,
            client_order_id,
            side,
            price,
            original_base_size,
            filled_base_size,
            is_active,
        })
    }

    fn classify_read_error(err: RevxError, family: EndpointFamily, now: TsMs) -> VenueEvent {
        match err.classify() {
            ErrorKind::Fatal => VenueEvent::FatalError {
                reason: err.to_string(),
                at: now,
            },
            ErrorKind::RateLimited => VenueEvent::RateLimited429 {
                family,
                retry_after_ms: err.retry_after().map(|d| d.as_millis() as u64),
                at: now,
            },
            _ => VenueEvent::TransientReadError {
                family,
                message: err.to_string(),
                at: now,
            },
        }
    }
}

fn lookup_pair_entry<'a>(pairs_json: &'a Value, pair: &TradingPair) -> Option<&'a Value> {
    let slash = pair.symbol_slash();
    let dash = pair.symbol_dash();

    if let Some(found) = pairs_json.get(&slash).or_else(|| pairs_json.get(&dash)) {
        return Some(found);
    }
    if let Some(data) = pairs_json.get("data") {
        if let Some(found) = data.get(&slash).or_else(|| data.get(&dash)) {
            return Some(found);
        }
        if let Some(arr) = data.as_array() {
            for item in arr {
                if pair_item_matches(item, pair, &slash, &dash) {
                    return Some(item);
                }
            }
        }
    }
    if let Some(arr) = pairs_json.as_array() {
        for item in arr {
            if pair_item_matches(item, pair, &slash, &dash) {
                return Some(item);
            }
        }
    }
    None
}

fn pair_item_matches(item: &Value, pair: &TradingPair, slash: &str, dash: &str) -> bool {
    if let Some(sym) = item
        .get("symbol")
        .or_else(|| item.get("pair"))
        .or_else(|| item.get("id"))
        .and_then(Value::as_str)
        && (sym.eq_ignore_ascii_case(slash) || sym.eq_ignore_ascii_case(dash))
    {
        return true;
    }
    let base_ok = item
        .get("base")
        .or_else(|| item.get("base_currency"))
        .and_then(Value::as_str)
        .is_some_and(|b| b.eq_ignore_ascii_case(pair.base()));
    let quote_ok = item
        .get("quote")
        .or_else(|| item.get("quote_currency"))
        .and_then(Value::as_str)
        .is_some_and(|q| q.eq_ignore_ascii_case(pair.quote()));
    base_ok && quote_ok
}

fn lookup_currency_step(currencies_json: &Value, currency: &str) -> Option<FixedDecimal> {
    let entry = currencies_json
        .get(currency)
        .or_else(|| currencies_json.get("data").and_then(|d| d.get(currency)))
        .or_else(|| {
            currencies_json
                .as_array()
                .or_else(|| currencies_json.get("data").and_then(Value::as_array))
                .and_then(|arr| {
                    arr.iter().find(|item| {
                        item.get("currency")
                            .or_else(|| item.get("code"))
                            .or_else(|| item.get("symbol"))
                            .and_then(Value::as_str)
                            .is_some_and(|c| c.eq_ignore_ascii_case(currency))
                    })
                })
        })?;

    extract_decimal_field(
        entry,
        &["step", "settlement_step", "min_increment"],
        &["scale", "decimals", "precision"],
    )
}

fn extract_decimal_field(
    obj: &Value,
    decimal_keys: &[&str],
    scale_keys: &[&str],
) -> Option<FixedDecimal> {
    for &key in decimal_keys {
        if let Some(dec) = json_value_to_decimal(obj.get(key))
            && !dec.is_zero()
        {
            return Some(dec);
        }
    }
    for &skey in scale_keys {
        if let Some(scale_val) = obj.get(skey) {
            let scale_u32 = scale_val
                .as_u64()
                .and_then(|n| u32::try_from(n).ok())
                .or_else(|| {
                    scale_val
                        .as_str()
                        .and_then(|s| s.trim().parse::<u32>().ok())
                });
            if let Some(sc) = scale_u32
                && let Ok(dec) = FixedDecimal::from_raw(1, sc)
            {
                return Some(dec);
            }
        }
    }
    None
}

fn json_value_to_decimal(val: Option<&Value>) -> Option<FixedDecimal> {
    let v = val?;
    if let Some(s) = v.as_str() {
        FixedDecimal::parse_strict(s.trim()).ok()
    } else if v.is_number() {
        let rendered = v.to_string();
        FixedDecimal::parse_strict(&rendered).ok()
    } else {
        None
    }
}

impl VenuePort for RevxVenueAdapter {
    async fn load_pair_rules(&mut self, pair: &TradingPair) -> Result<PairRules, LiveAdapterError> {
        let pairs_json = self.client.pairs().await?;
        // Only query `currencies()` if `pairs_json` lacks explicit quote settlement precision.
        let currencies_json = self.client.currencies().await.ok();
        Self::extract_pair_rules_from_json(pair, &pairs_json, currencies_json.as_ref())
    }

    async fn poll_book_tick(
        &mut self,
        pair: &TradingPair,
        now: TsMs,
    ) -> Result<Option<BookTick>, VenueEvent> {
        let symbol = pair.symbol_dash();
        match self.client.order_book(&symbol, Some(5)).await {
            Ok(resp) => {
                let (Some(best_bid_lvl), Some(best_ask_lvl)) =
                    (resp.data.bids.first(), resp.data.asks.first())
                else {
                    return Ok(None);
                };
                let (Ok(bid), Ok(ask)) = (
                    Price::parse_wire(&best_bid_lvl.price),
                    Price::parse_wire(&best_ask_lvl.price),
                ) else {
                    return Ok(None);
                };
                let tick_ts = resp
                    .metadata
                    .and_then(|m| m.timestamp)
                    .or(best_bid_lvl.published_at)
                    .or(best_ask_lvl.published_at)
                    .map_or(now, TsMs::from_millis);
                Ok(BookTick::try_new(tick_ts, bid, ask).ok())
            }
            Err(err) => Err(Self::classify_read_error(
                err,
                EndpointFamily::MarketData,
                now,
            )),
        }
    }

    async fn execute_command(&mut self, now: TsMs, cmd: VenueCommand) -> VenueEvent {
        match cmd {
            VenueCommand::PlaceLimit {
                slot,
                client_order_id,
                side,
                price,
                base_size,
            } => {
                let req = match Self::build_post_only_limit_order(
                    &self.pair,
                    client_order_id,
                    side,
                    price,
                    base_size,
                ) {
                    Ok(r) => r,
                    Err(err) => {
                        tracing::warn!(
                            pair = %self.pair,
                            slot = slot.get(),
                            client_order_id = %client_order_id.to_hyphenated_string(),
                            ?side,
                            price = %price,
                            base_size = %base_size,
                            insufficient_funds = false,
                            reason = %err,
                            "POST place_order rejected locally"
                        );
                        return VenueEvent::PlaceRejected {
                            slot,
                            client_order_id,
                            insufficient_funds: false,
                            at: now,
                        };
                    }
                };
                match self.client.place_order(req).await {
                    Ok(resp) => match VenueOrderId::new(resp.data.venue_order_id) {
                        Ok(venue_order_id) => VenueEvent::PlaceAccepted {
                            slot,
                            client_order_id,
                            venue_order_id,
                            at: now,
                        },
                        Err(_) => VenueEvent::AmbiguousMutation {
                            slot: Some(slot),
                            family: EndpointFamily::OrdersMutate,
                            client_order_id: Some(client_order_id),
                            venue_order_id: None,
                            at: now,
                        },
                    },
                    Err(err) => match err.classify() {
                        ErrorKind::Fatal => VenueEvent::FatalError {
                            reason: err.to_string(),
                            at: now,
                        },
                        ErrorKind::RateLimited => VenueEvent::MutationTransientFailure {
                            slot: Some(slot),
                            op: MutationOp::Place,
                            client_order_id: Some(client_order_id),
                            venue_order_id: None,
                            is_rate_limited: true,
                            retry_after_ms: err.retry_after().map(|d| d.as_millis() as u64),
                            message: err.to_string(),
                            at: now,
                        },
                        ErrorKind::AmbiguousExecution | ErrorKind::Transient => {
                            tracing::warn!(
                                pair = %self.pair,
                                slot = slot.get(),
                                client_order_id = %client_order_id.to_hyphenated_string(),
                                ?side,
                                price = %price,
                                base_size = %base_size,
                                status = ?err.status_code(),
                                reason = %err,
                                "POST place_order uncertain outcome (timeout/408/5xx); entering PendingReconcile"
                            );
                            VenueEvent::AmbiguousMutation {
                                slot: Some(slot),
                                family: EndpointFamily::OrdersMutate,
                                client_order_id: Some(client_order_id),
                                venue_order_id: None,
                                at: now,
                            }
                        }
                        ErrorKind::OrderRejected => {
                            let insufficient_funds = err.is_insufficient_funds();
                            tracing::warn!(
                                pair = %self.pair,
                                slot = slot.get(),
                                client_order_id = %client_order_id.to_hyphenated_string(),
                                ?side,
                                price = %price,
                                base_size = %base_size,
                                status = ?err.status_code(),
                                insufficient_funds,
                                reason = %err,
                                "POST place_order rejected by venue"
                            );
                            VenueEvent::PlaceRejected {
                                slot,
                                client_order_id,
                                insufficient_funds,
                                at: now,
                            }
                        }
                        ErrorKind::InvalidRequest => {
                            tracing::warn!(
                                pair = %self.pair,
                                slot = slot.get(),
                                client_order_id = %client_order_id.to_hyphenated_string(),
                                ?side,
                                price = %price,
                                base_size = %base_size,
                                status = ?err.status_code(),
                                insufficient_funds = false,
                                reason = %err,
                                "POST place_order invalid request"
                            );
                            VenueEvent::PlaceRejected {
                                slot,
                                client_order_id,
                                insufficient_funds: false,
                                at: now,
                            }
                        }
                    },
                }
            }

            VenueCommand::ReplaceLimit {
                slot,
                target_venue_order_id,
                new_client_order_id,
                price,
                base_size,
            } => {
                let patch =
                    match Self::build_replace_limit_order(new_client_order_id, price, base_size) {
                        Ok(p) => p,
                        Err(_) => {
                            return VenueEvent::ReplaceRejected422 {
                                slot,
                                venue_order_id: target_venue_order_id,
                                insufficient_funds: false,
                                at: now,
                            };
                        }
                    };
                match self
                    .client
                    .replace_order(target_venue_order_id.as_str(), patch)
                    .await
                {
                    Ok(resp) => match VenueOrderId::new(resp.data.venue_order_id) {
                        Ok(new_venue_order_id) => VenueEvent::ReplaceAccepted {
                            slot,
                            new_client_order_id,
                            old_venue_order_id: target_venue_order_id,
                            new_venue_order_id,
                            at: now,
                        },
                        Err(_) => VenueEvent::AmbiguousMutation {
                            slot: Some(slot),
                            family: EndpointFamily::OrdersMutate,
                            client_order_id: Some(new_client_order_id),
                            venue_order_id: Some(target_venue_order_id),
                            at: now,
                        },
                    },
                    Err(err) => match err.classify() {
                        ErrorKind::Fatal => VenueEvent::FatalError {
                            reason: err.to_string(),
                            at: now,
                        },
                        ErrorKind::RateLimited => VenueEvent::MutationTransientFailure {
                            slot: Some(slot),
                            op: MutationOp::Replace,
                            client_order_id: Some(new_client_order_id),
                            venue_order_id: Some(target_venue_order_id),
                            is_rate_limited: true,
                            retry_after_ms: err.retry_after().map(|d| d.as_millis() as u64),
                            message: err.to_string(),
                            at: now,
                        },
                        ErrorKind::AmbiguousExecution => VenueEvent::AmbiguousMutation {
                            slot: Some(slot),
                            family: EndpointFamily::OrdersMutate,
                            client_order_id: Some(new_client_order_id),
                            venue_order_id: Some(target_venue_order_id),
                            at: now,
                        },
                        ErrorKind::OrderRejected => {
                            if err.is_not_found() {
                                VenueEvent::OrderNotFound404 {
                                    slot: Some(slot),
                                    venue_order_id: target_venue_order_id,
                                    at: now,
                                }
                            } else {
                                tracing::warn!(
                                    pair = %self.pair,
                                    slot = slot.get(),
                                    venue_order_id = target_venue_order_id.as_str(),
                                    status = ?err.status_code(),
                                    insufficient_funds = err.is_insufficient_funds(),
                                    reason = %err,
                                    "PUT replace_order rejected"
                                );
                                VenueEvent::ReplaceRejected422 {
                                    slot,
                                    venue_order_id: target_venue_order_id,
                                    insufficient_funds: err.is_insufficient_funds(),
                                    at: now,
                                }
                            }
                        }
                        ErrorKind::InvalidRequest | ErrorKind::Transient => {
                            VenueEvent::MutationTransientFailure {
                                slot: Some(slot),
                                op: MutationOp::Replace,
                                client_order_id: Some(new_client_order_id),
                                venue_order_id: Some(target_venue_order_id),
                                is_rate_limited: false,
                                retry_after_ms: None,
                                message: err.to_string(),
                                at: now,
                            }
                        }
                    },
                }
            }

            VenueCommand::CancelOrder {
                slot,
                venue_order_id,
            } => match self.client.cancel_order(venue_order_id.as_str()).await {
                Ok(()) => VenueEvent::CancelAccepted {
                    slot,
                    venue_order_id,
                    was_not_found_404: false,
                    at: now,
                },
                Err(err) => match err.classify() {
                    ErrorKind::Fatal => VenueEvent::FatalError {
                        reason: err.to_string(),
                        at: now,
                    },
                    ErrorKind::RateLimited => VenueEvent::MutationTransientFailure {
                        slot,
                        op: MutationOp::Cancel,
                        client_order_id: None,
                        venue_order_id: Some(venue_order_id),
                        is_rate_limited: true,
                        retry_after_ms: err.retry_after().map(|d| d.as_millis() as u64),
                        message: err.to_string(),
                        at: now,
                    },
                    ErrorKind::OrderRejected if err.is_not_found() => {
                        // `HTTP 404` on `DELETE /1.0/orders/{id}` -> must verify potential fill before Idle (`AUD-002`).
                        VenueEvent::CancelAccepted {
                            slot,
                            venue_order_id,
                            was_not_found_404: true,
                            at: now,
                        }
                    }
                    ErrorKind::AmbiguousExecution => VenueEvent::AmbiguousMutation {
                        slot,
                        family: EndpointFamily::OrdersMutate,
                        client_order_id: None,
                        venue_order_id: Some(venue_order_id),
                        at: now,
                    },
                    ErrorKind::OrderRejected => VenueEvent::CancelAccepted {
                        slot,
                        venue_order_id,
                        was_not_found_404: true,
                        at: now,
                    },
                    ErrorKind::InvalidRequest | ErrorKind::Transient => {
                        VenueEvent::MutationTransientFailure {
                            slot,
                            op: MutationOp::Cancel,
                            client_order_id: None,
                            venue_order_id: Some(venue_order_id),
                            is_rate_limited: false,
                            retry_after_ms: None,
                            message: err.to_string(),
                            at: now,
                        }
                    }
                },
            },

            VenueCommand::CancelAllOrders => match self.client.cancel_all_orders().await {
                Ok(()) => VenueEvent::CancelAllAccepted { at: now },
                Err(err) => match err.classify() {
                    ErrorKind::Fatal => VenueEvent::FatalError {
                        reason: err.to_string(),
                        at: now,
                    },
                    ErrorKind::RateLimited => VenueEvent::MutationTransientFailure {
                        slot: None,
                        op: MutationOp::CancelAll,
                        client_order_id: None,
                        venue_order_id: None,
                        is_rate_limited: true,
                        retry_after_ms: err.retry_after().map(|d| d.as_millis() as u64),
                        message: err.to_string(),
                        at: now,
                    },
                    _ => VenueEvent::MutationTransientFailure {
                        slot: None,
                        op: MutationOp::CancelAll,
                        client_order_id: None,
                        venue_order_id: None,
                        is_rate_limited: false,
                        retry_after_ms: None,
                        message: err.to_string(),
                        at: now,
                    },
                },
            },

            VenueCommand::QueryOrder {
                slot,
                venue_order_id,
            } => match self.client.order(venue_order_id.as_str()).await {
                Ok(resp) => match Self::parse_order_snapshot(&resp.data) {
                    Some(snapshot) => VenueEvent::OrderFound {
                        slot: Some(slot),
                        snapshot,
                        at: now,
                    },
                    None => {
                        tracing::warn!(
                            pair = %self.pair,
                            slot = slot.get(),
                            venue_order_id = venue_order_id.as_str(),
                            "unparseable `/1.0/orders/{{id}}` payload; returning TransientReadError for reconciliation"
                        );
                        VenueEvent::TransientReadError {
                            family: EndpointFamily::OrdersRead,
                            message: String::from(
                                "unparseable `/1.0/orders/{id}` payload (missing/unknown state)",
                            ),
                            at: now,
                        }
                    }
                },
                Err(err) => {
                    if err.is_not_found() {
                        VenueEvent::OrderNotFound404 {
                            slot: Some(slot),
                            venue_order_id,
                            at: now,
                        }
                    } else {
                        Self::classify_read_error(err, EndpointFamily::OrdersRead, now)
                    }
                }
            },

            VenueCommand::QueryActiveOrders => {
                // Query account-wide active orders (up to 300 cap) to enforce `< 296` account cap
                // while filtering matching `self.pair.symbol_dash()` orders for `ShadowBook` (`REQ-VEN-005`).
                match self
                    .client
                    .active_orders(ActiveOrdersQuery {
                        limit: Some(300),
                        ..ActiveOrdersQuery::default()
                    })
                    .await
                {
                    Ok(resp) => {
                        let arr = resp.data.as_array();
                        let total_account_active = arr.map_or(0, Vec::len);
                        let target_sym = self.pair.symbol_dash();
                        let target_slash = self.pair.symbol_slash();
                        let mut orders = Vec::new();
                        if let Some(items) = arr {
                            for item in items {
                                let sym_ok =
                                    item.get("symbol").and_then(Value::as_str).is_none_or(|s| {
                                        s.eq_ignore_ascii_case(&target_sym)
                                            || s.eq_ignore_ascii_case(&target_slash)
                                    });
                                if sym_ok {
                                    let Some(snap) = Self::parse_order_snapshot(item) else {
                                        tracing::warn!(
                                            pair = %self.pair,
                                            "unparseable order entry in `/1.0/orders/active`; returning TransientReadError"
                                        );
                                        return VenueEvent::TransientReadError {
                                            family: EndpointFamily::OrdersRead,
                                            message: String::from(
                                                "unparseable order entry in `/1.0/orders/active`",
                                            ),
                                            at: now,
                                        };
                                    };
                                    orders.push(snap);
                                }
                            }
                        }
                        VenueEvent::ActiveOrdersReport {
                            orders,
                            total_account_active,
                            at: now,
                        }
                    }
                    Err(err) => Self::classify_read_error(err, EndpointFamily::OrdersRead, now),
                }
            }

            VenueCommand::QueryHistoricalOrders {
                slot,
                client_order_id,
            } => {
                match self
                    .client
                    .historical_orders(HistoricalOrdersQuery {
                        symbols: Some(vec![self.pair.symbol_dash()]),
                        limit: Some(100),
                        ..HistoricalOrdersQuery::default()
                    })
                    .await
                {
                    Ok(resp) => {
                        let mut found = None;
                        if let Some(items) = resp.data.as_array() {
                            for item in items {
                                let matches_cid = item
                                    .get("client_order_id")
                                    .and_then(Value::as_str)
                                    .and_then(|s| ClientCid::parse_hyphenated(s).ok())
                                    == Some(client_order_id);
                                match Self::parse_order_snapshot(item) {
                                    Some(snap) => {
                                        if snap.client_order_id == Some(client_order_id) {
                                            found = Some(snap);
                                            break;
                                        }
                                    }
                                    None if matches_cid => {
                                        tracing::warn!(
                                            pair = %self.pair,
                                            slot = slot.get(),
                                            client_order_id = %client_order_id.to_hyphenated_string(),
                                            "unparseable matching order in `/1.0/orders/historical`; returning TransientReadError"
                                        );
                                        return VenueEvent::TransientReadError {
                                            family: EndpointFamily::OrdersRead,
                                            message: String::from(
                                                "unparseable matching order entry in `/1.0/orders/historical`",
                                            ),
                                            at: now,
                                        };
                                    }
                                    None => {}
                                }
                            }
                        }
                        VenueEvent::HistoricalLookupReport {
                            slot,
                            client_order_id,
                            found,
                            at: now,
                        }
                    }
                    Err(err) => Self::classify_read_error(err, EndpointFamily::OrdersRead, now),
                }
            }

            VenueCommand::QueryBalances => match self.client.balances().await {
                Ok(val) => match Self::parse_balances_json(&self.pair, &val) {
                    Ok(balances) => VenueEvent::BalancesReport { balances, at: now },
                    Err(e) => VenueEvent::TransientReadError {
                        family: EndpointFamily::AccountRead,
                        message: e.to_string(),
                        at: now,
                    },
                },
                Err(err) => Self::classify_read_error(err, EndpointFamily::AccountRead, now),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::SlotIdx;
    use ed25519_dalek::SigningKey;
    use serde_json::json;
    use wiremock::matchers::{body_json, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    fn make_adapter(server: &MockServer) -> (RevxVenueAdapter, TradingPair) {
        let signing_key = SigningKey::from_bytes(&[9u8; 32]);
        let client = Client::with_base_url(
            "test-secret-api-key",
            signing_key,
            &format!("{}/api/", server.uri()),
        )
        .unwrap();
        // Verify Debug redaction on Client (`REVX_API_KEY` never exposed):
        assert!(!format!("{client:?}").contains("test-secret-api-key"));
        let pair = TradingPair::try_new("SOL", "USD").unwrap();
        (RevxVenueAdapter::new(client, pair.clone()), pair)
    }

    #[tokio::test]
    async fn wiremock_load_pair_rules_resolves_slash_and_dash_and_rejects_inactive() {
        let server = MockServer::start().await;
        let (mut adapter, pair) = make_adapter(&server);

        Mock::given(method("GET"))
            .and(path("/api/1.0/configuration/pairs"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "data": {
                    "SOL/USD": {
                        "status": "active",
                        "quote_step": "0.01",
                        "base_step": "0.001",
                        "min_order_size": "0.01",
                        "min_order_size_quote": "1"
                    }
                }
            })))
            .mount(&server)
            .await;

        Mock::given(method("GET"))
            .and(path("/api/1.0/configuration/currencies"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "data": [{"currency": "USD", "scale": 2}]
            })))
            .mount(&server)
            .await;

        let rules = adapter.load_pair_rules(&pair).await.unwrap();
        assert_eq!(rules.price_step, Price::parse_wire("0.01").unwrap());
        assert_eq!(
            rules.quote_settle_step,
            QuoteAmount::parse_wire("0.01").unwrap()
        );
        assert_eq!(rules.base_step, BaseQty::parse_wire("0.001").unwrap());
        assert_eq!(rules.min_base_size, BaseQty::parse_wire("0.01").unwrap());
        assert_eq!(rules.min_quote_size, QuoteAmount::parse_wire("1").unwrap());

        // Inactive pair rejected (`REQ-VEN-002`):
        let bad_json = json!({"SOL-USD": {"status": "suspended", "quote_step": "0.01", "base_step": "0.001", "min_order_size": "0.01", "min_order_size_quote": "1"}});
        assert!(matches!(
            RevxVenueAdapter::extract_pair_rules_from_json(&pair, &bad_json, None),
            Err(LiveAdapterError::InvalidPairMetadata(_))
        ));
    }

    #[tokio::test]
    async fn wiremock_place_replace_422_429_504_404_and_401_classification() {
        let server = MockServer::start().await;
        let (mut adapter, _pair) = make_adapter(&server);

        let slot = SlotIdx::from_usize(99).unwrap();
        let cid1 = ClientCid::stamp_random_v4([0x11; 16]);
        let cid2 = ClientCid::stamp_random_v4([0x22; 16]);
        let px1 = Price::parse_wire("140.25").unwrap();
        let px2 = Price::parse_wire("140.5").unwrap();
        let qty = BaseQty::parse_wire("0.25").unwrap();

        // 1. POST /1.0/orders verifies exact POST_ONLY + gtc + base_size wire JSON (`REQ-VEN-001`):
        Mock::given(method("POST"))
            .and(path("/api/1.0/orders"))
            .and(body_json(json!({
                "client_order_id": cid1.to_hyphenated_string(),
                "symbol": "SOL-USD",
                "side": "buy",
                "order_configuration": {
                    "limit": {
                        "base_size": "0.25",
                        "price": "140.25",
                        "time_in_force": "gtc",
                        "execution_instructions": ["POST_ONLY"]
                    }
                }
            })))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "data": {
                    "venue_order_id": "v-100",
                    "client_order_id": cid1.to_hyphenated_string(),
                    "state": "new"
                }
            })))
            .mount(&server)
            .await;

        let placed = adapter
            .execute_command(
                TsMs::from_millis(1_000),
                VenueCommand::PlaceLimit {
                    slot,
                    client_order_id: cid1,
                    side: BarSide::Buy,
                    price: px1,
                    base_size: qty,
                },
            )
            .await;
        assert_eq!(
            placed,
            VenueEvent::PlaceAccepted {
                slot,
                client_order_id: cid1,
                venue_order_id: VenueOrderId::new("v-100").unwrap(),
                at: TsMs::from_millis(1_000),
            }
        );

        // 2. PUT /1.0/orders/v-100 returns newly minted venue_order_id `v-200` (`REQ-VEN-007`):
        Mock::given(method("PUT"))
            .and(path("/api/1.0/orders/v-100"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "data": {
                    "venue_order_id": "v-200",
                    "client_order_id": cid2.to_hyphenated_string(),
                    "state": "new"
                }
            })))
            .mount(&server)
            .await;

        let replaced = adapter
            .execute_command(
                TsMs::from_millis(1_200),
                VenueCommand::ReplaceLimit {
                    slot,
                    target_venue_order_id: VenueOrderId::new("v-100").unwrap(),
                    new_client_order_id: cid2,
                    price: px2,
                    base_size: qty,
                },
            )
            .await;
        assert_eq!(
            replaced,
            VenueEvent::ReplaceAccepted {
                slot,
                new_client_order_id: cid2,
                old_venue_order_id: VenueOrderId::new("v-100").unwrap(),
                new_venue_order_id: VenueOrderId::new("v-200").unwrap(),
                at: TsMs::from_millis(1_200),
            }
        );

        // 3. PUT /1.0/orders/v-200 rejected HTTP 422 -> ReplaceRejected422 (`REQ-VEN-007`, `REQ-EXEC-003`):
        Mock::given(method("PUT"))
            .and(path("/api/1.0/orders/v-200"))
            .respond_with(
                ResponseTemplate::new(422)
                    .set_body_json(json!({"message": "order partially filled"})),
            )
            .mount(&server)
            .await;
        let rej422 = adapter
            .execute_command(
                TsMs::from_millis(1_400),
                VenueCommand::ReplaceLimit {
                    slot,
                    target_venue_order_id: VenueOrderId::new("v-200").unwrap(),
                    new_client_order_id: ClientCid::stamp_random_v4([0x33; 16]),
                    price: px1,
                    base_size: qty,
                },
            )
            .await;
        assert!(matches!(rej422, VenueEvent::ReplaceRejected422 { .. }));

        // 4. DELETE /1.0/orders/v-200 returning HTTP 404 -> CancelAccepted (`REQ-EXEC-001`):
        Mock::given(method("DELETE"))
            .and(path("/api/1.0/orders/v-200"))
            .respond_with(ResponseTemplate::new(404).set_body_json(json!({"message": "not found"})))
            .mount(&server)
            .await;
        let del404 = adapter
            .execute_command(
                TsMs::from_millis(1_550),
                VenueCommand::CancelOrder {
                    slot: Some(slot),
                    venue_order_id: VenueOrderId::new("v-200").unwrap(),
                },
            )
            .await;
        assert!(matches!(del404, VenueEvent::CancelAccepted { .. }));

        // 5. HTTP 429 with Retry-After: 35 (ms) -> RateLimited429(Some(35)) (`REQ-VEN-006`):
        Mock::given(method("GET"))
            .and(path("/api/1.0/balances"))
            .respond_with(
                ResponseTemplate::new(429)
                    .insert_header("Retry-After", "35")
                    .set_body_string("too many requests"),
            )
            .mount(&server)
            .await;
        let rl = adapter
            .execute_command(TsMs::from_millis(1_700), VenueCommand::QueryBalances)
            .await;
        assert_eq!(
            rl,
            VenueEvent::RateLimited429 {
                family: EndpointFamily::AccountRead,
                retry_after_ms: Some(35),
                at: TsMs::from_millis(1_700),
            }
        );

        // 6. HTTP 504 on POST -> AmbiguousMutation (`REQ-EXEC-005`):
        server.reset().await;
        Mock::given(method("POST"))
            .and(path("/api/1.0/orders"))
            .respond_with(ResponseTemplate::new(504).set_body_string("gateway timeout"))
            .mount(&server)
            .await;
        let amb = adapter
            .execute_command(
                TsMs::from_millis(2_000),
                VenueCommand::PlaceLimit {
                    slot,
                    client_order_id: cid1,
                    side: BarSide::Buy,
                    price: px1,
                    base_size: qty,
                },
            )
            .await;
        assert!(matches!(amb, VenueEvent::AmbiguousMutation { .. }));

        // 7. HTTP 401 -> FatalError (`REQ-EXEC-005`):
        server.reset().await;
        Mock::given(method("GET"))
            .and(path("/api/1.0/orders/active"))
            .respond_with(ResponseTemplate::new(401).set_body_string("unauthorized"))
            .mount(&server)
            .await;
        let fatal = adapter
            .execute_command(TsMs::from_millis(2_200), VenueCommand::QueryActiveOrders)
            .await;
        assert!(matches!(fatal, VenueEvent::FatalError { .. }));
    }

    #[tokio::test]
    async fn wiremock_post_500_408_ambiguous_delete_404_429_and_strict_order_state_parsing() {
        let server = MockServer::start().await;
        let (mut adapter, _pair) = make_adapter(&server);

        let slot = SlotIdx::from_usize(98).unwrap();
        let cid = ClientCid::stamp_random_v4([0x44; 16]);
        let px = Price::parse_wire("140.00").unwrap();
        let qty = BaseQty::parse_wire("0.20").unwrap();

        // 1. POST /1.0/orders returning HTTP 500 or HTTP 408 MUST map to AmbiguousMutation (`AUD-012`):
        for status in [500u16, 408u16] {
            server.reset().await;
            Mock::given(method("POST"))
                .and(path("/api/1.0/orders"))
                .respond_with(ResponseTemplate::new(status).set_body_string("server error"))
                .mount(&server)
                .await;
            let evt = adapter
                .execute_command(
                    TsMs::from_millis(3_000),
                    VenueCommand::PlaceLimit {
                        slot,
                        client_order_id: cid,
                        side: BarSide::Buy,
                        price: px,
                        base_size: qty,
                    },
                )
                .await;
            assert_eq!(
                evt,
                VenueEvent::AmbiguousMutation {
                    slot: Some(slot),
                    family: EndpointFamily::OrdersMutate,
                    client_order_id: Some(cid),
                    venue_order_id: None,
                    at: TsMs::from_millis(3_000),
                }
            );
        }

        // 2. DELETE /1.0/orders/{id} returning 404 -> CancelAccepted { was_not_found_404: true },
        //    and returning 429 -> MutationTransientFailure { is_rate_limited: true, retry_after_ms }:
        server.reset().await;
        Mock::given(method("DELETE"))
            .and(path("/api/1.0/orders/v-404"))
            .respond_with(ResponseTemplate::new(404).set_body_string("not found"))
            .mount(&server)
            .await;
        let del404 = adapter
            .execute_command(
                TsMs::from_millis(3_100),
                VenueCommand::CancelOrder {
                    slot: Some(slot),
                    venue_order_id: VenueOrderId::new("v-404").unwrap(),
                },
            )
            .await;
        assert_eq!(
            del404,
            VenueEvent::CancelAccepted {
                slot: Some(slot),
                venue_order_id: VenueOrderId::new("v-404").unwrap(),
                was_not_found_404: true,
                at: TsMs::from_millis(3_100),
            }
        );

        Mock::given(method("DELETE"))
            .and(path("/api/1.0/orders/v-429"))
            .respond_with(
                ResponseTemplate::new(429)
                    .insert_header("Retry-After", "180")
                    .set_body_string("rate limited"),
            )
            .mount(&server)
            .await;
        let del429 = adapter
            .execute_command(
                TsMs::from_millis(3_200),
                VenueCommand::CancelOrder {
                    slot: Some(slot),
                    venue_order_id: VenueOrderId::new("v-429").unwrap(),
                },
            )
            .await;
        assert!(matches!(
            del429,
            VenueEvent::MutationTransientFailure {
                slot: Some(s),
                op: MutationOp::Cancel,
                is_rate_limited: true,
                retry_after_ms: Some(180),
                ..
            } if s == slot
        ));

        // 3. Missing or unrecognized `state`/`status` MUST NOT default to `is_active = true` (`AUD-014`):
        let missing_state = json!({
            "venue_order_id": "v-missing",
            "side": "buy",
            "price": "140.00",
            "base_size": "0.20"
        });
        assert!(RevxVenueAdapter::parse_order_snapshot(&missing_state).is_none());

        let unknown_state = json!({
            "venue_order_id": "v-unknown",
            "side": "buy",
            "price": "140.00",
            "base_size": "0.20",
            "state": "mystery_state"
        });
        assert!(RevxVenueAdapter::parse_order_snapshot(&unknown_state).is_none());

        server.reset().await;
        Mock::given(method("GET"))
            .and(path("/api/1.0/orders/v-missing"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "data": missing_state
            })))
            .mount(&server)
            .await;
        let query_missing = adapter
            .execute_command(
                TsMs::from_millis(3_300),
                VenueCommand::QueryOrder {
                    slot,
                    venue_order_id: VenueOrderId::new("v-missing").unwrap(),
                },
            )
            .await;
        assert!(matches!(
            query_missing,
            VenueEvent::TransientReadError {
                family: EndpointFamily::OrdersRead,
                ..
            }
        ));
    }
}
