//! Exact 60-second sliding-window top-of-book log-spread deadband $\delta_t$.
//!
//! Traceability:
//! - `REQ-CFG-004`: `DEADBAND_WINDOW_SECS = 60` (`60,000 ms`).
//! - `REQ-STR-001`: Non-monotonic timestamp guard ($\Delta t \le 0$ preserves existing window untouched).
//! - `REQ-STR-002`: $O(1)$ amortized `VecDeque` arithmetic mean over $\tau \in (t - 60\text{ s}, t]$ and $\delta_0$ bootstrap.

use std::collections::VecDeque;

use crate::config::DEADBAND_WINDOW_MS;
use crate::domain::TsMs;

/// Exact 60-second trailing arithmetic mean of $\ln(A_\tau / B_\tau)$ (`REQ-STR-002`, `REQ-CFG-004`).
#[derive(Debug, Clone)]
pub struct DeadbandWindow {
    #[allow(dead_code)] // Phase 2 stub
    samples: VecDeque<(TsMs, f64)>,
    #[allow(dead_code)] // Phase 2 stub
    running_sum: f64,
    #[allow(dead_code)] // Phase 2 stub
    kahan_comp: f64,
    #[allow(dead_code)] // Phase 2 stub
    eviction_count: u64,
    max_ts: Option<TsMs>,
    current_delta: Option<f64>,
}

impl DeadbandWindow {
    /// Sliding window span in milliseconds (`60,000 ms`) (`REQ-CFG-004`).
    pub const WINDOW_MS: u64 = DEADBAND_WINDOW_MS;

    /// Constructs an empty 60-second spread deadband accumulator (`REQ-STR-002`).
    pub fn new() -> Self {
        Self {
            samples: VecDeque::new(),
            running_sum: 0.0,
            kahan_comp: 0.0,
            eviction_count: 0,
            max_ts: None,
            current_delta: None,
        }
    }

    /// Ingests a validated `(ts, ln_spread)` observation, evicting $\tau \le t - 60\text{ s}$ first
    /// when $\Delta t > 0$, or preserving state unchanged when $\Delta t \le 0$ (`REQ-STR-001`, `REQ-STR-002`).
    pub fn observe(&mut self, ts: TsMs, ln_spread: f64) -> f64 {
        let _ = (self, ts, ln_spread);
        todo!("Phase 3: REQ-STR-001, REQ-STR-002")
    }

    /// Returns the most recent deadband $\delta_t$ (`None` prior to first valid tick).
    pub const fn current(&self) -> Option<f64> {
        self.current_delta
    }

    /// Returns the highest monotonic timestamp accepted so far (`REQ-STR-001`).
    pub const fn max_ts(&self) -> Option<TsMs> {
        self.max_ts
    }

    /// Active sample count inside $(t_{\max} - 60\,000,\; t_{\max}]$.
    pub fn len(&self) -> usize {
        self.samples.len()
    }

    /// Returns `true` iff no valid tick has been ingested yet.
    pub fn is_empty(&self) -> bool {
        self.samples.is_empty()
    }
}

impl Default for DeadbandWindow {
    fn default() -> Self {
        Self::new()
    }
}
