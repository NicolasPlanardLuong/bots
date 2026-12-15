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
    Client, ClientOrderId, Error as RevxError, LimitOrder, OrderConfig, PlaceOrder, ReplaceOrder,
    Side, Size, TimeInForce,
};

use crate::config::POST_ONLY_INSTRUCTION;
use crate::domain::{
    BarSide, BaseQty, BookTick, ClientCid, DomainTypeError, MoneyError, PairRules, Price,
    TradingPair, TsMs, VenueCommand, VenueEvent,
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
        let _ = cid;
        todo!("Phase 4: REQ-EXEC-001")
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
}

impl VenuePort for RevxVenueAdapter {
    async fn load_pair_rules(&mut self, pair: &TradingPair) -> Result<PairRules, LiveAdapterError> {
        let _ = (&self.client, &self.pair, pair);
        todo!("Phase 4: REQ-VEN-002")
    }

    async fn poll_book_tick(
        &mut self,
        pair: &TradingPair,
        now: TsMs,
    ) -> Result<Option<BookTick>, VenueEvent> {
        let _ = (&self.client, &self.pair, pair, now);
        todo!("Phase 4: REQ-STR-001, REQ-VEN-006, REQ-EXEC-002")
    }

    async fn execute_command(&mut self, now: TsMs, cmd: VenueCommand) -> VenueEvent {
        let _ = (&self.client, &self.pair, now, cmd);
        todo!("Phase 4: REQ-VEN-001, REQ-VEN-005..007, REQ-EXEC-001..005")
    }
}
