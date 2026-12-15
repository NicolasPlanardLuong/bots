use std::fmt;

use serde::{
    Deserialize, Deserializer, Serialize, Serializer,
    de::{Error as DeError, Visitor},
};
use serde_json::Value;
use uuid::{Uuid, Version};

use crate::Error;

pub(crate) fn validate_identifier<'a>(
    field: &'static str,
    value: &'a str,
) -> Result<&'a str, Error> {
    if value.is_empty()
        || value == "."
        || value == ".."
        || value.contains(['/', '\\', '?', '#'])
        || value.chars().any(|c| c.is_whitespace() || c.is_control())
    {
        return Err(Error::InvalidRequest(format!(
            "{field} must be a non-empty identifier without whitespace, control characters, or path delimiters"
        )));
    }
    Ok(value)
}

pub(crate) fn is_valid_positive_decimal(value: &str) -> bool {
    if value.is_empty() || value.trim() != value || value.starts_with('.') || value.ends_with('.') {
        return false;
    }

    let mut has_nonzero = false;
    let mut dot_count = 0u8;
    for b in value.bytes() {
        match b {
            b'0' => {}
            b'1'..=b'9' => has_nonzero = true,
            b'.' => {
                dot_count += 1;
                if dot_count > 1 {
                    return false;
                }
            }
            _ => return false,
        }
    }

    has_nonzero
}

fn deserialize_u64_flexible<'de, D>(deserializer: D) -> Result<u64, D::Error>
where
    D: Deserializer<'de>,
{
    struct U64Visitor;

    impl<'de> Visitor<'de> for U64Visitor {
        type Value = u64;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("a non-negative integer or numeric string")
        }

        fn visit_u64<E: DeError>(self, value: u64) -> Result<Self::Value, E> {
            Ok(value)
        }

        fn visit_u128<E: DeError>(self, value: u128) -> Result<Self::Value, E> {
            u64::try_from(value)
                .map_err(|_| E::custom(format!("u128 out of range for u64: {value}")))
        }

        fn visit_i64<E: DeError>(self, value: i64) -> Result<Self::Value, E> {
            u64::try_from(value)
                .map_err(|_| E::custom(format!("negative integer for u64: {value}")))
        }

        fn visit_str<E: DeError>(self, value: &str) -> Result<Self::Value, E> {
            value
                .trim()
                .parse::<u64>()
                .map_err(|_| E::custom(format!("invalid u64 string: {value:?}")))
        }
    }

    deserializer.deserialize_any(U64Visitor)
}

fn deserialize_opt_u64_flexible<'de, D>(deserializer: D) -> Result<Option<u64>, D::Error>
where
    D: Deserializer<'de>,
{
    struct OptU64Visitor;

    impl<'de> Visitor<'de> for OptU64Visitor {
        type Value = Option<u64>;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("an optional non-negative integer or numeric string")
        }

        fn visit_none<E: DeError>(self) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_unit<E: DeError>(self) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_some<D2: Deserializer<'de>>(
            self,
            deserializer: D2,
        ) -> Result<Self::Value, D2::Error> {
            deserialize_u64_flexible(deserializer).map(Some)
        }
    }

    deserializer.deserialize_option(OptU64Visitor)
}

// ---------------------------------------------------------------------------
// Envelope & Pagination
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Deserialize)]
pub struct ApiResponse<T> {
    pub data: T,
    #[serde(default)]
    pub metadata: Option<ResponseMetadata>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ResponseMetadata {
    #[serde(default, deserialize_with = "deserialize_opt_u64_flexible")]
    pub timestamp: Option<u64>,
    #[serde(default)]
    pub next_cursor: Option<String>,
}

pub type JsonResponse = ApiResponse<Value>;

// ---------------------------------------------------------------------------
// Primitives & Domain Enums
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Side {
    Buy,
    Sell,
    /// Fallback variant for unrecognized venue side strings in market data.
    Unknown,
}

impl Side {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Buy => "buy",
            Self::Sell => "sell",
            Self::Unknown => "unknown",
        }
    }

    pub const fn is_known(self) -> bool {
        matches!(self, Self::Buy | Self::Sell)
    }
}

impl Serialize for Side {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for Side {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = String::deserialize(deserializer)?;
        if raw.eq_ignore_ascii_case("buy") {
            Ok(Self::Buy)
        } else if raw.eq_ignore_ascii_case("sell") {
            Ok(Self::Sell)
        } else {
            Ok(Self::Unknown)
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TimeInForce {
    Gtc,
    Ioc,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u32)]
pub enum CandleInterval {
    Min1 = 1,
    Min5 = 5,
    Min15 = 15,
    Min30 = 30,
    Hour1 = 60,
    Hour4 = 240,
    Day1 = 1440,
    Day2 = 2880,
    Day4 = 5760,
    Week1 = 10080,
    Week2 = 20160,
    Day28 = 40320,
}

impl fmt::Display for CandleInterval {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", *self as u32)
    }
}

impl TryFrom<u32> for CandleInterval {
    type Error = Error;

    fn try_from(minutes: u32) -> Result<Self, Self::Error> {
        match minutes {
            1 => Ok(Self::Min1),
            5 => Ok(Self::Min5),
            15 => Ok(Self::Min15),
            30 => Ok(Self::Min30),
            60 => Ok(Self::Hour1),
            240 => Ok(Self::Hour4),
            1440 => Ok(Self::Day1),
            2880 => Ok(Self::Day2),
            5760 => Ok(Self::Day4),
            10080 => Ok(Self::Week1),
            20160 => Ok(Self::Week2),
            40320 => Ok(Self::Day28),
            _ => Err(Error::InvalidRequest(format!(
                "unsupported candle interval in minutes: {minutes}"
            ))),
        }
    }
}

/// Validated UUID v4 client order identifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ClientOrderId(pub Uuid);

impl ClientOrderId {
    pub fn new() -> Self {
        Self(Uuid::new_v4())
    }

    pub fn parse(value: &str) -> Result<Self, Error> {
        let uuid = Uuid::parse_str(value)
            .map_err(|_| Error::InvalidRequest("client_order_id must be a valid UUID v4".into()))?;
        if uuid.get_version() != Some(Version::Random) {
            return Err(Error::InvalidRequest(
                "client_order_id must be a UUID v4".into(),
            ));
        }
        Ok(Self(uuid))
    }

    pub(crate) fn is_valid(&self) -> bool {
        self.0.get_version() == Some(Version::Random)
    }
}

impl Default for ClientOrderId {
    fn default() -> Self {
        Self::new()
    }
}

impl TryFrom<Uuid> for ClientOrderId {
    type Error = Error;

    fn try_from(id: Uuid) -> Result<Self, Self::Error> {
        if id.get_version() != Some(Version::Random) {
            return Err(Error::InvalidRequest(
                "client_order_id must be a UUID v4".into(),
            ));
        }
        Ok(Self(id))
    }
}

impl fmt::Display for ClientOrderId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl Serialize for ClientOrderId {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.0.to_string())
    }
}

impl<'de> Deserialize<'de> for ClientOrderId {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = String::deserialize(deserializer)?;
        Self::parse(&raw).map_err(DeError::custom)
    }
}

/// Mutually exclusive order size denominated in either base or quote currency.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Size {
    BaseSize(String),
    QuoteSize(String),
}

impl Size {
    pub fn base(size: impl Into<String>) -> Self {
        Self::BaseSize(size.into())
    }

    pub fn quote(size: impl Into<String>) -> Self {
        Self::QuoteSize(size.into())
    }

    pub(crate) fn is_valid(&self) -> bool {
        match self {
            Self::BaseSize(s) | Self::QuoteSize(s) => is_valid_positive_decimal(s),
        }
    }
}

/// Tri-state field update for order replacement (`Unchanged` = omitted, `Clear` = `null`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum Patch<T> {
    #[default]
    Unchanged,
    Set(T),
    Clear,
}

impl<T> Patch<T> {
    pub const fn is_unchanged(&self) -> bool {
        matches!(self, Self::Unchanged)
    }

    pub const fn is_clear(&self) -> bool {
        matches!(self, Self::Clear)
    }
}

impl<T: Serialize> Serialize for Patch<T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Unchanged => Err(serde::ser::Error::custom(
                "Patch::Unchanged must be omitted via #[serde(skip_serializing_if = \"Patch::is_unchanged\")]",
            )),
            Self::Clear => serializer.serialize_none(),
            Self::Set(value) => value.serialize(serializer),
        }
    }
}

// ---------------------------------------------------------------------------
// Market Data
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Deserialize)]
pub struct OrderBook {
    #[serde(default)]
    pub asks: Vec<PriceLevel>,
    #[serde(default)]
    pub bids: Vec<PriceLevel>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct PriceLevel {
    #[serde(rename = "aid", default)]
    pub asset_id: Option<String>,
    #[serde(rename = "anm", default)]
    pub asset_name: Option<String>,
    #[serde(rename = "s", default)]
    pub side: Option<String>,
    #[serde(rename = "p")]
    pub price: String,
    #[serde(rename = "pc", default)]
    pub price_currency: Option<String>,
    #[serde(rename = "pn", default)]
    pub price_notation: Option<String>,
    #[serde(rename = "q")]
    pub quantity: String,
    #[serde(rename = "qc", default)]
    pub quantity_currency: Option<String>,
    #[serde(rename = "qn", default)]
    pub quantity_notation: Option<String>,
    #[serde(rename = "ve", default)]
    pub venue: Option<String>,
    #[serde(rename = "no", default)]
    pub order_count: Option<String>,
    #[serde(rename = "ts", default)]
    pub trading_system: Option<String>,
    #[serde(
        rename = "pdt",
        default,
        deserialize_with = "deserialize_opt_u64_flexible"
    )]
    pub published_at: Option<u64>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Candle {
    #[serde(deserialize_with = "deserialize_u64_flexible")]
    pub start: u64,
    pub open: String,
    pub high: String,
    pub low: String,
    pub close: String,
    pub volume: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Trade {
    #[serde(rename = "tdt", deserialize_with = "deserialize_u64_flexible")]
    pub timestamp: u64,
    #[serde(rename = "aid", default)]
    pub asset_id: Option<String>,
    #[serde(rename = "anm", default)]
    pub asset_name: Option<String>,
    #[serde(rename = "p")]
    pub price: String,
    #[serde(rename = "pc", default)]
    pub price_currency: Option<String>,
    #[serde(rename = "pn", default)]
    pub price_notation: Option<String>,
    #[serde(rename = "q")]
    pub quantity: String,
    #[serde(rename = "qc", default)]
    pub quantity_currency: Option<String>,
    #[serde(rename = "qn", default)]
    pub quantity_notation: Option<String>,
    #[serde(rename = "ve", default)]
    pub venue: Option<String>,
    #[serde(
        rename = "pdt",
        default,
        deserialize_with = "deserialize_opt_u64_flexible"
    )]
    pub published_at: Option<u64>,
    #[serde(rename = "vp", default)]
    pub publication_venue: Option<String>,
    #[serde(rename = "tid", default)]
    pub trade_id: Option<String>,
    #[serde(rename = "s", default)]
    pub side: Option<Side>,
}

// ---------------------------------------------------------------------------
// Query Filters
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, Default)]
pub struct CandleQuery {
    pub interval: Option<CandleInterval>,
    pub since: Option<u64>,
    pub until: Option<u64>,
}

#[derive(Debug, Clone, Default)]
pub struct TradeQuery {
    pub start_date: Option<u64>,
    pub end_date: Option<u64>,
    pub cursor: Option<String>,
    pub limit: Option<u32>,
}

#[derive(Debug, Clone, Default)]
pub struct ActiveOrdersQuery {
    pub symbols: Option<Vec<String>>,
    pub order_states: Option<Vec<String>>,
    pub order_types: Option<Vec<String>>,
    pub side: Option<Side>,
    pub cursor: Option<String>,
    pub limit: Option<u32>,
}

#[derive(Debug, Clone, Default)]
pub struct HistoricalOrdersQuery {
    pub symbols: Option<Vec<String>>,
    pub order_states: Option<Vec<String>>,
    pub order_types: Option<Vec<String>>,
    pub side: Option<Side>,
    pub start_date: Option<u64>,
    pub end_date: Option<u64>,
    pub cursor: Option<String>,
    pub limit: Option<u32>,
}

// ---------------------------------------------------------------------------
// Order Requests & Responses
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize)]
pub struct PlaceOrder {
    pub client_order_id: ClientOrderId,
    pub symbol: String,
    pub side: Side,
    pub order_configuration: OrderConfig,
}

impl PlaceOrder {
    pub fn market(symbol: impl Into<String>, side: Side, size: Size) -> Self {
        Self {
            client_order_id: ClientOrderId::new(),
            symbol: symbol.into(),
            side,
            order_configuration: OrderConfig::Market(size),
        }
    }

    pub fn limit(
        symbol: impl Into<String>,
        side: Side,
        size: Size,
        price: impl Into<String>,
    ) -> Self {
        Self {
            client_order_id: ClientOrderId::new(),
            symbol: symbol.into(),
            side,
            order_configuration: OrderConfig::Limit(LimitOrder {
                size,
                price: price.into(),
                time_in_force: None,
                execution_instructions: None,
            }),
        }
    }

    pub(crate) fn validate(&self) -> Result<(), Error> {
        if !self.client_order_id.is_valid() {
            return Err(Error::InvalidRequest(
                "client_order_id must be a valid UUID v4".into(),
            ));
        }
        validate_identifier("symbol", &self.symbol)?;
        if !self.side.is_known() {
            return Err(Error::InvalidRequest(
                "order side must be Buy or Sell".into(),
            ));
        }
        if !self.order_configuration.is_valid() {
            return Err(Error::InvalidRequest(
                "order configuration contains invalid or non-positive numeric fields".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderConfig {
    Market(Size),
    Limit(LimitOrder),
    Conditional(ConditionalOrder),
    Tpsl(TpslOrder),
}

impl OrderConfig {
    pub(crate) fn is_valid(&self) -> bool {
        match self {
            Self::Market(size) => size.is_valid(),
            Self::Limit(o) => {
                o.size.is_valid()
                    && is_valid_positive_decimal(&o.price)
                    && o.execution_instructions.as_ref().is_none_or(|ins| {
                        !ins.is_empty() && ins.iter().all(|s| !s.trim().is_empty())
                    })
            }
            Self::Conditional(o) => {
                o.size.is_valid()
                    && is_valid_positive_decimal(&o.trigger_price)
                    && o.limit_price
                        .as_deref()
                        .is_none_or(is_valid_positive_decimal)
            }
            Self::Tpsl(o) => is_valid_positive_decimal(&o.base_size) && o.legs.is_valid(),
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct LimitOrder {
    #[serde(flatten)]
    pub size: Size,
    pub price: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub time_in_force: Option<TimeInForce>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub execution_instructions: Option<Vec<String>>,
}

impl Default for LimitOrder {
    fn default() -> Self {
        Self {
            size: Size::BaseSize(String::new()),
            price: String::new(),
            time_in_force: None,
            execution_instructions: None,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct ConditionalOrder {
    #[serde(flatten)]
    pub size: Size,
    pub trigger_price: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit_price: Option<String>,
}

impl Default for ConditionalOrder {
    fn default() -> Self {
        Self {
            size: Size::BaseSize(String::new()),
            trigger_price: String::new(),
            limit_price: None,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct Trigger {
    pub trigger_price: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit_price: Option<String>,
}

impl Trigger {
    pub(crate) fn is_valid(&self) -> bool {
        is_valid_positive_decimal(&self.trigger_price)
            && self
                .limit_price
                .as_deref()
                .is_none_or(is_valid_positive_decimal)
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct TpslOrder {
    pub base_size: String,
    #[serde(flatten)]
    pub legs: TpslLegs,
}

#[derive(Debug, Clone, Serialize)]
#[serde(untagged)]
pub enum TpslLegs {
    Both {
        take_profit: Trigger,
        stop_loss: Trigger,
    },
    TakeProfit {
        take_profit: Trigger,
    },
    StopLoss {
        stop_loss: Trigger,
    },
}

impl TpslLegs {
    pub(crate) fn is_valid(&self) -> bool {
        match self {
            Self::Both {
                take_profit,
                stop_loss,
            } => take_profit.is_valid() && stop_loss.is_valid(),
            Self::TakeProfit { take_profit } => take_profit.is_valid(),
            Self::StopLoss { stop_loss } => stop_loss.is_valid(),
        }
    }
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct ReplaceOrder {
    pub client_order_id: ClientOrderId,
    #[serde(flatten, skip_serializing_if = "Option::is_none")]
    pub size: Option<Size>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub price: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub time_in_force: Option<TimeInForce>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub execution_instructions: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub conditional: Option<Trigger>,
    #[serde(skip_serializing_if = "Patch::is_unchanged")]
    pub take_profit: Patch<Trigger>,
    #[serde(skip_serializing_if = "Patch::is_unchanged")]
    pub stop_loss: Patch<Trigger>,
}

impl ReplaceOrder {
    pub fn new() -> Self {
        Self::default()
    }

    pub(crate) fn validate(&self) -> Result<(), Error> {
        if !self.client_order_id.is_valid() {
            return Err(Error::InvalidRequest(
                "client_order_id must be a valid UUID v4".into(),
            ));
        }

        let has_mutation = self.size.is_some()
            || self.price.is_some()
            || self.time_in_force.is_some()
            || self.execution_instructions.is_some()
            || self.conditional.is_some()
            || !self.take_profit.is_unchanged()
            || !self.stop_loss.is_unchanged();

        if !has_mutation {
            return Err(Error::InvalidRequest(
                "replacement must modify at least one order field".into(),
            ));
        }

        if self.take_profit.is_clear() && self.stop_loss.is_clear() {
            return Err(Error::InvalidRequest(
                "take_profit and stop_loss cannot both be cleared".into(),
            ));
        }

        let valid = self.size.as_ref().is_none_or(Size::is_valid)
            && self.price.as_deref().is_none_or(is_valid_positive_decimal)
            && self
                .execution_instructions
                .as_ref()
                .is_none_or(|ins| ins.iter().all(|s| !s.trim().is_empty()))
            && self.conditional.as_ref().is_none_or(Trigger::is_valid)
            && match &self.take_profit {
                Patch::Set(t) => t.is_valid(),
                _ => true,
            }
            && match &self.stop_loss {
                Patch::Set(t) => t.is_valid(),
                _ => true,
            };

        if !valid {
            return Err(Error::InvalidRequest(
                "replacement contains invalid or non-positive numeric fields".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct OrderReceipt {
    pub venue_order_id: String,
    pub client_order_id: String,
    pub state: String,
}
