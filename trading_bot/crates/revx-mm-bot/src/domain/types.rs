//! Compile-time grid index, order-intent, and Sans-I/O venue protocol value types.
//!
//! Traceability:
//! - `REQ-CFG-001`: Fixed `[Option<QuoteIntent>; 2]` per side (`DesiredBook`).
//! - `REQ-CFG-002`: `NB_BARS = 200`, `BarNum` (`1..=200`), `SlotIdx` (`0..200`), `TRIANGULAR_DENOM = 20_100`.
//! - `REQ-VEN-001`, `REQ-VEN-006`, `REQ-VEN-007`: Outbound `VenueCommand` and inbound `VenueEvent` unions.
//! - `REQ-STR-001`, `REQ-STR-004`, `REQ-STR-008..010`: `BookTick`, `GridSlot`, `ActiveSlotMask`, `ConfirmedFill`.
//! - `REQ-EXEC-001..005`: Pure UUID v4 `ClientCid`, `VenueOrderId`, `EndpointFamily`, `ObservedOrderSnapshot`.

use std::fmt;

use crate::domain::money::{BalanceSnapshot, BaseQty, Price};

/// Locked virtual grid cardinality (`N = 200`) (`REQ-CFG-002`).
pub const NB_BARS: usize = 200;

/// Locked maximum active passive orders per side (`2` per side, `<= 4` total) (`REQ-CFG-001`).
pub const ACTIVE_ORDERS_PER_SIDE: usize = 2;

/// Exact triangular weight denominator `sum_{n=1}^{200} n = 20,100` (`REQ-CFG-002`).
pub const TRIANGULAR_DENOM: u128 = 20_100;

/// Domain invariant construction errors (`REQ-CFG-002`, `REQ-STR-001`, `REQ-STR-004`, `REQ-EXEC-001`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DomainTypeError {
    /// `BarNum` must lie in `1..=200`.
    InvalidBarNum(u16),
    /// `SlotIdx` must lie in `0..200`.
    InvalidSlotIdx(usize),
    /// `GridSlots` initialization violated the `{1..=200}` permutation bijection invariant.
    NonBijectiveGridSlots,
    /// Order book top-of-book is empty, non-positive, locked, or crossed (`best_ask <= best_bid`).
    DegenerateBookTick,
    /// Client order identifier bytes do not carry RFC 4122 UUID v4 version/variant bits.
    InvalidUuidV4,
    /// Venue order identifier string is empty or contains invalid characters.
    InvalidVenueOrderId,
}

impl fmt::Display for DomainTypeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidBarNum(n) => write!(f, "bar number {n} outside 1..=200"),
            Self::InvalidSlotIdx(k) => write!(f, "slot index {k} outside 0..200"),
            Self::NonBijectiveGridSlots => {
                f.write_str("grid slots do not form a bijection of 1..=200")
            }
            Self::DegenerateBookTick => {
                f.write_str("degenerate book tick (requires 0 < best_bid < best_ask)")
            }
            Self::InvalidUuidV4 => f.write_str("client order key must be a valid UUID v4"),
            Self::InvalidVenueOrderId => f.write_str("venue order id must be non-empty"),
        }
    }
}

impl std::error::Error for DomainTypeError {}

/// Explicit millisecond timestamp passed as a pure value into Sans-I/O state machines (`REQ-STR-001`, `REQ-EXEC-004`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct TsMs(u64);

impl TsMs {
    /// Wraps a millisecond timestamp value.
    pub const fn from_millis(ms: u64) -> Self {
        Self(ms)
    }

    /// Extracts the underlying millisecond integer.
    pub const fn as_millis(self) -> u64 {
        self.0
    }

    /// Signed millisecond difference `self - earlier` (`REQ-STR-001`, `REQ-EXEC-004`).
    pub const fn signed_delta_ms(self, earlier: Self) -> i128 {
        (self.0 as i128) - (earlier.0 as i128)
    }

    /// Saturating millisecond addition `self + delta_ms` (`REQ-EXEC-002`, `REQ-EXEC-004`).
    pub const fn saturating_add_ms(self, delta_ms: u64) -> Self {
        Self(self.0.saturating_add(delta_ms))
    }
}

/// Strict two-state strategy order side (`REQ-VEN-001`, `REQ-STR-004`, `REQ-STR-009`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BarSide {
    /// Passive bid resting strictly below best ask $A_t$.
    Buy,
    /// Passive ask resting strictly above best bid $B_t$.
    Sell,
}

impl BarSide {
    /// Flips `Buy -> Sell` and `Sell -> Buy` on fill (`REQ-STR-009`).
    pub const fn flip(self) -> Self {
        match self {
            Self::Buy => Self::Sell,
            Self::Sell => Self::Buy,
        }
    }
}

/// Validated triangular bar weight index in `1..=200` (`REQ-CFG-002`, `REQ-STR-004`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BarNum(u16);

impl BarNum {
    /// Smallest valid bar number (`1`).
    pub const MIN: u16 = 1;
    /// Largest valid bar number (`200`).
    pub const MAX: u16 = NB_BARS as u16;

    /// Validates that `raw` lies in `1..=200` (`REQ-CFG-002`).
    pub const fn new(raw: u16) -> Result<Self, DomainTypeError> {
        if raw >= Self::MIN && raw <= Self::MAX {
            Ok(Self(raw))
        } else {
            Err(DomainTypeError::InvalidBarNum(raw))
        }
    }

    /// Returns the validated integer in `1..=200`.
    pub const fn get(self) -> u16 {
        self.0
    }
}

/// Validated grid slot index in `0..200` (`REQ-CFG-002`, `REQ-STR-004`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SlotIdx(u8);

impl SlotIdx {
    /// Number of valid grid slots (`200`).
    pub const COUNT: usize = NB_BARS;

    /// Validates that `idx < 200` (`REQ-CFG-002`).
    pub const fn from_usize(idx: usize) -> Result<Self, DomainTypeError> {
        if idx < Self::COUNT {
            Ok(Self(idx as u8))
        } else {
            Err(DomainTypeError::InvalidSlotIdx(idx))
        }
    }

    /// Validates a `u16` slot index in `0..200`.
    pub const fn new(raw: u16) -> Result<Self, DomainTypeError> {
        Self::from_usize(raw as usize)
    }

    /// Returns the slot index as `usize` in `0..200`.
    pub const fn as_usize(self) -> usize {
        self.0 as usize
    }

    /// Returns the slot index as `u8` in `0..200`.
    pub const fn get(self) -> u8 {
        self.0
    }

    /// Fixed symmetric log-offset $u_k = (k - 99.5)\Delta$ (`REQ-STR-004`).
    pub fn log_offset_ln(self, step_ln: f64) -> f64 {
        (f64::from(self.0) - 99.5) * step_ln
    }
}

/// Persistent per-node virtual grid state (`REQ-STR-004`, `REQ-STR-009`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GridSlot {
    /// Current passive side assigned to this node.
    pub side: BarSide,
    /// Unique triangular bar weight number in `1..=200`.
    pub bar_num: BarNum,
    /// Hysteresis latch set on fill until mid clears by `0.5 * delta_t` + BBO passive + non-losing fill gate (`REQ-STR-009`).
    pub pending_rearm: bool,
    /// Quantized execution price of the most recent fill on this slot (`None` prior to first fill) (`REQ-STR-009`).
    pub last_fill_price: Option<Price>,
}

/// Bitmap of slots currently holding active or pending-reconciliation venue orders (`REQ-STR-010`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ActiveSlotMask([bool; NB_BARS]);

impl ActiveSlotMask {
    /// Empty active-order mask (zero active slots).
    pub const fn empty() -> Self {
        Self([false; NB_BARS])
    }

    /// Returns `true` iff `slot` currently holds an active or pending-reconciliation venue order.
    pub const fn is_active(&self, slot: SlotIdx) -> bool {
        self.0[slot.as_usize()]
    }

    /// Marks or clears `slot` as active.
    pub const fn set(&mut self, slot: SlotIdx, active: bool) {
        self.0[slot.as_usize()] = active;
    }
}

impl Default for ActiveSlotMask {
    fn default() -> Self {
        Self::empty()
    }
}

/// Validated uncrossed top-of-book snapshot ($0 < B_t < A_t$) (`REQ-STR-001`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BookTick {
    ts: TsMs,
    best_bid: Price,
    best_ask: Price,
}

impl BookTick {
    /// Validates strict uncrossed book inequality `best_bid < best_ask` (`REQ-STR-001`).
    pub fn try_new(ts: TsMs, best_bid: Price, best_ask: Price) -> Result<Self, DomainTypeError> {
        if best_bid >= best_ask {
            return Err(DomainTypeError::DegenerateBookTick);
        }
        let bid_f = best_bid.as_decimal().to_f64();
        let ask_f = best_ask.as_decimal().to_f64();
        if !bid_f.is_finite() || !ask_f.is_finite() || bid_f <= 0.0 || ask_f <= bid_f {
            return Err(DomainTypeError::DegenerateBookTick);
        }
        Ok(Self {
            ts,
            best_bid,
            best_ask,
        })
    }

    /// Tick timestamp in milliseconds.
    pub const fn ts(&self) -> TsMs {
        self.ts
    }

    /// Best bid price $B_t$.
    pub const fn best_bid(&self) -> Price {
        self.best_bid
    }

    /// Best ask price $A_t$.
    pub const fn best_ask(&self) -> Price {
        self.best_ask
    }

    /// Analytical mid price $P_t = (B_t + A_t) / 2$ (`REQ-STR-001`).
    pub fn mid_f64(&self) -> f64 {
        0.5 * (self.best_bid.as_decimal().to_f64() + self.best_ask.as_decimal().to_f64())
    }

    /// Analytical top-of-book log-spread $\ell_t = \ln(A_t / B_t) > 0$ (`REQ-STR-001`, `REQ-STR-002`).
    pub fn ln_spread(&self) -> f64 {
        let bid_f = self.best_bid.as_decimal().to_f64();
        let ask_f = self.best_ask.as_decimal().to_f64();
        (ask_f / bid_f).ln()
    }
}

/// Single passive maker limit-order intent emitted by the strategy core (`REQ-VEN-001`, `REQ-STR-008`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QuoteIntent {
    /// Owning virtual grid slot $k \in \{0..200\}$.
    pub slot: SlotIdx,
    /// Bar weight number $n_k \in \{1..=200\}$ active at emission time.
    pub bar_num: BarNum,
    /// Passive order side (`Buy` or `Sell`).
    pub side: BarSide,
    /// Quantized limit price satisfying `POST_ONLY` BBO bounds (`REQ-STR-008`).
    pub price: Price,
    /// Downward-quantized base quantity satisfying `min_base_size` and `min_quote_size` (`REQ-STR-008`, `REQ-VEN-004`).
    pub base_size: BaseQty,
}

/// Fixed-capacity target quote book (`<= 2` buys, `<= 2` sells; zero heap allocation) (`REQ-CFG-001`, `REQ-STR-008`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct DesiredBook {
    /// Up to `2` nearest eligible `Buy` passive order intents (`REQ-CFG-001`).
    pub buys: [Option<QuoteIntent>; ACTIVE_ORDERS_PER_SIDE],
    /// Up to `2` nearest eligible `Sell` passive order intents (`REQ-CFG-001`).
    pub sells: [Option<QuoteIntent>; ACTIVE_ORDERS_PER_SIDE],
}

impl DesiredBook {
    /// Empty desired book (`0` buy orders, `0` sell orders).
    pub const fn empty() -> Self {
        Self {
            buys: [None; ACTIVE_ORDERS_PER_SIDE],
            sells: [None; ACTIVE_ORDERS_PER_SIDE],
        }
    }
}

/// Confirmed full maker fill event applied to the virtual grid state machine (`REQ-STR-009`, `REQ-VEN-004`, `REQ-EVAL-001`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConfirmedFill {
    /// Filled virtual grid slot $k$.
    pub slot: SlotIdx,
    /// Executed side prior to flip.
    pub side: BarSide,
    /// Executed maker limit price.
    pub price: Price,
    /// Executed base asset quantity.
    pub base_size: BaseQty,
    /// Execution timestamp.
    pub ts: TsMs,
}

/// Pure 16-byte RFC 4122 UUID v4 client order identifier (`REQ-VEN-007`, `REQ-EXEC-001`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ClientCid([u8; 16]);

impl ClientCid {
    /// Validates RFC 4122 version-4 (`0b0100`) and variant-1 (`0b10`) bits (`REQ-EXEC-001`).
    pub const fn from_v4_bytes(bytes: [u8; 16]) -> Result<Self, DomainTypeError> {
        let version_ok = (bytes[6] >> 4) == 0x04;
        let variant_ok = (bytes[8] & 0b1100_0000) == 0b1000_0000;
        if version_ok && variant_ok {
            Ok(Self(bytes))
        } else {
            Err(DomainTypeError::InvalidUuidV4)
        }
    }

    /// Stamp raw random bytes with RFC 4122 UUID v4 version and variant bits (`REQ-EXEC-001`).
    pub const fn stamp_random_v4(mut entropy: [u8; 16]) -> Self {
        entropy[6] = (entropy[6] & 0x0f) | 0x40;
        entropy[8] = (entropy[8] & 0x3f) | 0x80;
        Self(entropy)
    }

    /// Raw 16-byte big-endian UUID payload.
    pub const fn as_bytes(&self) -> &[u8; 16] {
        &self.0
    }

    /// Formats `self` into a lowercase 36-character hyphenated UUID v4 string (`REQ-EXEC-001`).
    pub fn to_hyphenated_string(&self) -> String {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        let mut out = String::with_capacity(36);
        for (i, &byte) in self.0.iter().enumerate() {
            if matches!(i, 4 | 6 | 8 | 10) {
                out.push('-');
            }
            out.push(char::from(HEX[usize::from(byte >> 4)]));
            out.push(char::from(HEX[usize::from(byte & 0x0f)]));
        }
        out
    }

    /// Parses a 36-character hyphenated RFC 4122 UUID v4 string (`REQ-EXEC-001`).
    pub fn parse_hyphenated(raw: &str) -> Result<Self, DomainTypeError> {
        let bytes = raw.as_bytes();
        if bytes.len() != 36
            || bytes[8] != b'-'
            || bytes[13] != b'-'
            || bytes[18] != b'-'
            || bytes[23] != b'-'
        {
            return Err(DomainTypeError::InvalidUuidV4);
        }
        let mut out = [0u8; 16];
        let mut src_idx = 0usize;
        for slot in &mut out {
            if matches!(src_idx, 8 | 13 | 18 | 23) {
                src_idx += 1;
            }
            let hi = decode_hex_nibble(bytes[src_idx]).ok_or(DomainTypeError::InvalidUuidV4)?;
            let lo = decode_hex_nibble(bytes[src_idx + 1]).ok_or(DomainTypeError::InvalidUuidV4)?;
            *slot = (hi << 4) | lo;
            src_idx += 2;
        }
        Self::from_v4_bytes(out)
    }
}

const fn decode_hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// Non-empty venue-assigned order identifier (`REQ-VEN-007`, `REQ-EXEC-003`).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct VenueOrderId(String);

impl VenueOrderId {
    /// Validates a non-empty venue order ID (`REQ-VEN-007`).
    pub fn new(raw: impl Into<String>) -> Result<Self, DomainTypeError> {
        let s = raw.into();
        if s.trim().is_empty() {
            return Err(DomainTypeError::InvalidVenueOrderId);
        }
        Ok(Self(s))
    }

    /// Borrows the venue order ID string slice.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// REST rate-limit endpoint families (`~10 req/s` venue limit, `9 req/s` client pacing) (`REQ-VEN-006`, `REQ-EXEC-002`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(usize)]
pub enum EndpointFamily {
    /// Public order-book / market-data reads.
    MarketData = 0,
    /// Authenticated active/historical/single order reads.
    OrdersRead = 1,
    /// Authenticated `POST` / `PUT` / `DELETE` order mutations.
    OrdersMutate = 2,
    /// Authenticated balances and pair configuration reads.
    AccountRead = 3,
}

impl EndpointFamily {
    /// Total number of paced endpoint families.
    pub const COUNT: usize = 4;
}

/// Pure snapshot of a venue order observed via `GET /orders/{id}`, `active_orders`, or `historical_orders` (`REQ-EXEC-003..005`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObservedOrderSnapshot {
    /// Venue-assigned order identifier.
    pub venue_order_id: VenueOrderId,
    /// Optional UUID v4 client order identifier echoed by the venue.
    pub client_order_id: Option<ClientCid>,
    /// Order side (`Buy` or `Sell`).
    pub side: BarSide,
    /// Limit price.
    pub price: Price,
    /// Original submitted base asset size.
    pub original_base_size: BaseQty,
    /// Cumulative filled base asset size (`> 0` indicates partial or full fill).
    pub filled_base_size: BaseQty,
    /// `true` iff the order remains open/resting on the venue book.
    pub is_active: bool,
}

/// Pure outbound command emitted by the Sans-I/O `OrderReconciler` (`REQ-VEN-001`, `REQ-EXEC-001..005`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VenueCommand {
    /// Place a `POST_ONLY` `Gtc` maker limit order on the configured trading pair (`POST /1.0/orders`) (`REQ-VEN-001`, `REQ-EXEC-001`).
    PlaceLimit {
        slot: SlotIdx,
        client_order_id: ClientCid,
        side: BarSide,
        price: Price,
        base_size: BaseQty,
    },
    /// Replace price/size of an existing resting order (`PUT /1.0/orders/{id}`) minting a new ID (`REQ-VEN-007`, `REQ-EXEC-003`).
    ReplaceLimit {
        slot: SlotIdx,
        target_venue_order_id: VenueOrderId,
        new_client_order_id: ClientCid,
        price: Price,
        base_size: BaseQty,
    },
    /// Cancel a single resting order (`DELETE /1.0/orders/{id}`) (`REQ-EXEC-001`, `REQ-EXEC-003`).
    CancelOrder {
        slot: Option<SlotIdx>,
        venue_order_id: VenueOrderId,
    },
    /// Emergency account-wide cancel kill-switch (`DELETE /1.0/orders`) (`REQ-EXEC-005`).
    CancelAllOrders,
    /// Poll a specific order by `venue_order_id` (`GET /1.0/orders/{id}`) (`REQ-EXEC-003`, `REQ-EXEC-004`).
    QueryOrder {
        slot: SlotIdx,
        venue_order_id: VenueOrderId,
    },
    /// Poll active orders for the configured trading pair (`GET /1.0/orders/active`) (`REQ-VEN-005`, `REQ-EXEC-005`).
    QueryActiveOrders,
    /// Poll recent historical orders to resolve an ambiguous mutation by `ClientCid` (`GET /1.0/orders/historical`) (`REQ-EXEC-005`).
    QueryHistoricalOrders {
        slot: SlotIdx,
        client_order_id: ClientCid,
    },
    /// Poll account quote and base balances (`GET /1.0/balances`) (`REQ-EXEC-003`).
    QueryBalances,
}

impl VenueCommand {
    /// Maps each command to its rate-limit `EndpointFamily` (`REQ-VEN-006`, `REQ-EXEC-002`).
    pub const fn endpoint_family(&self) -> EndpointFamily {
        match self {
            Self::PlaceLimit { .. }
            | Self::ReplaceLimit { .. }
            | Self::CancelOrder { .. }
            | Self::CancelAllOrders => EndpointFamily::OrdersMutate,
            Self::QueryOrder { .. }
            | Self::QueryActiveOrders
            | Self::QueryHistoricalOrders { .. } => EndpointFamily::OrdersRead,
            Self::QueryBalances => EndpointFamily::AccountRead,
        }
    }
}

/// Mutating order command category for deterministic transient/429 recovery (`AUD-005`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MutationOp {
    /// `POST /1.0/orders`
    Place,
    /// `PUT /1.0/orders/{id}`
    Replace,
    /// `DELETE /1.0/orders/{id}`
    Cancel,
    /// `DELETE /1.0/orders`
    CancelAll,
}

/// Pure inbound venue outcome consumed by the Sans-I/O `OrderReconciler` (`REQ-VEN-006..007`, `REQ-EXEC-001..005`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VenueEvent {
    /// `POST /1.0/orders` accepted; enters `600 ms` `PendingVisibility` window (`REQ-EXEC-001`, `REQ-EXEC-004`).
    PlaceAccepted {
        slot: SlotIdx,
        client_order_id: ClientCid,
        venue_order_id: VenueOrderId,
        at: TsMs,
    },
    /// `PUT /1.0/orders/{id}` accepted with a newly minted `new_venue_order_id` (`REQ-VEN-007`, `REQ-EXEC-003`).
    ReplaceAccepted {
        slot: SlotIdx,
        new_client_order_id: ClientCid,
        old_venue_order_id: VenueOrderId,
        new_venue_order_id: VenueOrderId,
        at: TsMs,
    },
    /// `DELETE /1.0/orders/{id}` succeeded (`was_not_found_404 = false`) or returned `404`/rejected (`was_not_found_404 = true`) (`REQ-EXEC-001`, `REQ-EXEC-003`, `AUD-002`).
    CancelAccepted {
        slot: Option<SlotIdx>,
        venue_order_id: VenueOrderId,
        was_not_found_404: bool,
        at: TsMs,
    },
    /// `DELETE /1.0/orders` emergency kill-switch completed (`REQ-EXEC-005`).
    CancelAllAccepted { at: TsMs },
    /// `PUT /1.0/orders/{id}` rejected with `HTTP 422` (partial fill or `POST_ONLY` cross) (`REQ-VEN-007`, `REQ-EXEC-003`).
    ReplaceRejected422 {
        slot: SlotIdx,
        venue_order_id: VenueOrderId,
        insufficient_funds: bool,
        at: TsMs,
    },
    /// `POST /1.0/orders` rejected locally or by venue (`HTTP 400/409/422`) (`REQ-EXEC-001`).
    PlaceRejected {
        slot: SlotIdx,
        client_order_id: ClientCid,
        insufficient_funds: bool,
        at: TsMs,
    },
    /// `GET /1.0/orders/{id}` returned order details (`REQ-EXEC-003`, `REQ-EXEC-004`).
    OrderFound {
        slot: Option<SlotIdx>,
        snapshot: ObservedOrderSnapshot,
        at: TsMs,
    },
    /// `GET /1.0/orders/{id}` returned `HTTP 404` (`REQ-VEN-007`, `REQ-EXEC-004`).
    OrderNotFound404 {
        slot: Option<SlotIdx>,
        venue_order_id: VenueOrderId,
        at: TsMs,
    },
    /// `GET /1.0/orders/active` snapshot (`REQ-VEN-005`, `REQ-EXEC-004`, `REQ-EXEC-005`).
    ActiveOrdersReport {
        orders: Vec<ObservedOrderSnapshot>,
        total_account_active: usize,
        at: TsMs,
    },
    /// `GET /1.0/orders/historical` lookup result for ambiguous `ClientCid` recovery (`REQ-EXEC-005`).
    HistoricalLookupReport {
        slot: SlotIdx,
        client_order_id: ClientCid,
        found: Option<ObservedOrderSnapshot>,
        at: TsMs,
    },
    /// `GET /1.0/balances` report (`REQ-EXEC-003`).
    BalancesReport { balances: BalanceSnapshot, at: TsMs },
    /// `HTTP 429` rate-limit backoff notification with optional millisecond `Retry-After` (`REQ-VEN-006`, `REQ-EXEC-002`).
    RateLimited429 {
        family: EndpointFamily,
        retry_after_ms: Option<u64>,
        at: TsMs,
    },
    /// Mid-flight timeout, `HTTP 502..=504`, or decode error on a mutating call (`REQ-EXEC-005`).
    AmbiguousMutation {
        slot: Option<SlotIdx>,
        family: EndpointFamily,
        client_order_id: Option<ClientCid>,
        venue_order_id: Option<VenueOrderId>,
        at: TsMs,
    },
    /// Non-fatal `HTTP 429` or transient (`408`/`500`/`505+`) failure on an `OrdersMutate` call (`AUD-005`).
    MutationTransientFailure {
        slot: Option<SlotIdx>,
        op: MutationOp,
        client_order_id: Option<ClientCid>,
        venue_order_id: Option<VenueOrderId>,
        is_rate_limited: bool,
        retry_after_ms: Option<u64>,
        message: String,
        at: TsMs,
    },
    /// Non-fatal transient failure on an idempotent `GET` read.
    TransientReadError {
        family: EndpointFamily,
        message: String,
        at: TsMs,
    },
    /// Fatal authentication, clock, redirect, or configuration error requiring immediate halt (`REQ-EXEC-005`).
    FatalError { reason: String, at: TsMs },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bar_num_and_slot_idx_enforce_bounds_and_log_offsets() {
        assert!(BarNum::new(0).is_err());
        assert!(BarNum::new(201).is_err());
        assert_eq!(BarNum::new(1).unwrap().get(), 1);
        assert_eq!(BarNum::new(200).unwrap().get(), 200);

        assert!(SlotIdx::from_usize(200).is_err());
        let s0 = SlotIdx::from_usize(0).unwrap();
        let s199 = SlotIdx::from_usize(199).unwrap();
        assert!((s0.log_offset_ln(1e-4) - (-0.00995)).abs() < 1e-12);
        assert!((s199.log_offset_ln(1e-4) - 0.00995).abs() < 1e-12);
    }

    #[test]
    fn book_tick_rejects_locked_or_crossed_books() {
        let p100 = Price::parse_wire("100").unwrap();
        let p101 = Price::parse_wire("101").unwrap();
        let ts = TsMs::from_millis(1_000);

        assert!(BookTick::try_new(ts, p100, p100).is_err());
        assert!(BookTick::try_new(ts, p101, p100).is_err());

        let tick = BookTick::try_new(ts, p100, p101).unwrap();
        assert!((tick.mid_f64() - 100.5).abs() < 1e-12);
        assert!(tick.ln_spread() > 0.0);
    }

    #[test]
    fn client_cid_round_trips_rfc4122_uuid_v4() {
        let cid = ClientCid::stamp_random_v4([
            0x12, 0x34, 0x56, 0x78, 0x9a, 0xbc, 0xff, 0xee, 0x00, 0x11, 0x22, 0x33, 0x44, 0x55,
            0x66, 0x77,
        ]);
        let s = cid.to_hyphenated_string();
        assert_eq!(s.len(), 36);
        let parsed = ClientCid::parse_hyphenated(&s).unwrap();
        assert_eq!(parsed, cid);

        // Non-v4 version byte rejected:
        assert!(ClientCid::parse_hyphenated("550e8400-e29b-11d4-a716-446655440000").is_err());
    }
}
