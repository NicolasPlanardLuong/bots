//! Non-blocking per-endpoint-family `9 req/s` client pacer and `HTTP 429` millisecond backoff tracker.
//!
//! Traceability:
//! - `REQ-VEN-006`: `~10 req/s` venue limit per family, `9 req/s` (`112 ms`) client pacing, ms `Retry-After`.
//! - `REQ-EXEC-002`: Non-blocking per-family `next_allowed_at` deadlines without stalling the core loop.

use crate::config::{CLIENT_MIN_INTERVAL_MS, DEFAULT_RETRY_AFTER_MS};
use crate::domain::{EndpointFamily, TsMs};

/// Per-endpoint-family logical-clock rate limiter (`9 req/s` + `HTTP 429` deadlines) (`REQ-VEN-006`, `REQ-EXEC-002`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FamilyPacer {
    next_allowed_at: [TsMs; EndpointFamily::COUNT],
}

impl FamilyPacer {
    /// Minimum spacing between requests in the same `EndpointFamily` (`112 ms`) (`REQ-VEN-006`).
    pub const MIN_INTERVAL_MS: u64 = CLIENT_MIN_INTERVAL_MS;

    /// Fallback `HTTP 429` backoff duration when `Retry-After` is absent (`250 ms`) (`REQ-VEN-006`, `REQ-EXEC-002`).
    pub const FALLBACK_RETRY_AFTER_MS: u64 = DEFAULT_RETRY_AFTER_MS;

    /// Creates a `FamilyPacer` with all endpoint families immediately available at `TsMs(0)`.
    pub const fn new() -> Self {
        Self {
            next_allowed_at: [TsMs::from_millis(0); EndpointFamily::COUNT],
        }
    }

    /// Returns `true` iff `family` is ready to issue a request at logical timestamp `now` (`REQ-EXEC-002`).
    pub const fn can_send(&self, family: EndpointFamily, now: TsMs) -> bool {
        now.as_millis() >= self.next_allowed_at[family as usize].as_millis()
    }

    /// Returns the earliest timestamp at which `family` may transmit (`REQ-EXEC-002`).
    pub const fn next_allowed_at(&self, family: EndpointFamily) -> TsMs {
        self.next_allowed_at[family as usize]
    }

    /// Advances `family` deadline by `MIN_INTERVAL_MS` (`112 ms`) upon dispatching a call (`REQ-VEN-006`, `REQ-EXEC-002`).
    pub fn record_sent(&mut self, family: EndpointFamily, now: TsMs) {
        let _ = (self, family, now);
        todo!("Phase 4: REQ-VEN-006, REQ-EXEC-002")
    }

    /// Applies non-blocking `HTTP 429` backoff `now + retry_after_ms.unwrap_or(250)` to `family` (`REQ-VEN-006`, `REQ-EXEC-002`).
    pub fn record_rate_limited(
        &mut self,
        family: EndpointFamily,
        now: TsMs,
        retry_after_ms: Option<u64>,
    ) {
        let _ = (self, family, now, retry_after_ms);
        todo!("Phase 4: REQ-VEN-006, REQ-EXEC-002")
    }
}

impl Default for FamilyPacer {
    fn default() -> Self {
        Self::new()
    }
}
