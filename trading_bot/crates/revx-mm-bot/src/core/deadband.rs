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
    samples: VecDeque<(TsMs, f64)>,
    running_sum: f64,
    kahan_comp: f64,
    eviction_count: u64,
    max_ts: Option<TsMs>,
    current_delta: Option<f64>,
}

impl DeadbandWindow {
    /// Sliding window span in milliseconds (`60,000 ms`) (`REQ-CFG-004`).
    pub const WINDOW_MS: u64 = DEADBAND_WINDOW_MS;

    /// Periodic exact summation resync interval in pops (`4,096`) (`REQ-STR-002`).
    pub const RECOMPUTE_POP_INTERVAL: u64 = 4_096;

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

    fn kahan_add(&mut self, value: f64) {
        let y = value - self.kahan_comp;
        let t = self.running_sum + y;
        self.kahan_comp = (t - self.running_sum) - y;
        self.running_sum = t;
    }

    fn recompute_exact_sum(&mut self) {
        self.running_sum = 0.0;
        self.kahan_comp = 0.0;
        let mut sum = 0.0f64;
        let mut comp = 0.0f64;
        for &(_, val) in &self.samples {
            let y = val - comp;
            let t = sum + y;
            comp = (t - sum) - y;
            sum = t;
        }
        self.running_sum = sum;
        self.kahan_comp = comp;
    }

    /// Ingests a validated `(ts, ln_spread)` observation, evicting $\tau \le t - 60\text{ s}$ first
    /// when $\Delta t > 0$, or preserving state unchanged when $\Delta t \le 0$ (`REQ-STR-001`, `REQ-STR-002`).
    pub fn observe(&mut self, ts: TsMs, ln_spread: f64) -> f64 {
        if let Some(prev_max) = self.max_ts {
            if ts.signed_delta_ms(prev_max) <= 0 {
                return self.current_delta.unwrap_or(ln_spread);
            }
        } else {
            self.max_ts = Some(ts);
            self.samples.push_back((ts, ln_spread));
            self.running_sum = ln_spread;
            self.kahan_comp = 0.0;
            self.current_delta = Some(ln_spread);
            return ln_spread;
        }

        self.max_ts = Some(ts);

        let mut need_recompute = false;
        while let Some(&(front_ts, front_val)) = self.samples.front() {
            if front_ts.as_millis().saturating_add(Self::WINDOW_MS) <= ts.as_millis() {
                self.samples.pop_front();
                self.kahan_add(-front_val);
                self.eviction_count = self.eviction_count.wrapping_add(1);
                if self
                    .eviction_count
                    .is_multiple_of(Self::RECOMPUTE_POP_INTERVAL)
                {
                    need_recompute = true;
                }
            } else {
                break;
            }
        }

        let emptied_by_gap = self.samples.is_empty();
        self.samples.push_back((ts, ln_spread));
        if emptied_by_gap {
            self.running_sum = ln_spread;
            self.kahan_comp = 0.0;
        } else {
            self.kahan_add(ln_spread);
            if need_recompute {
                self.recompute_exact_sum();
            }
        }

        let count = self.samples.len() as f64;
        let mean = (self.running_sum / count).max(0.0);
        self.current_delta = Some(mean);
        mean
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deadband_window_bootstraps_evicts_handles_gaps_and_ignores_non_monotonic() {
        let mut db = DeadbandWindow::new();
        assert!(db.is_empty());

        // Bootstrap at t=100_000 ms (`REQ-STR-002`)
        let d0 = db.observe(TsMs::from_millis(100_000), 0.0020);
        assert!((d0 - 0.0020).abs() < 1e-12);
        assert_eq!(db.len(), 1);

        // Monotonic tick within 60s window
        let d1 = db.observe(TsMs::from_millis(130_000), 0.0040);
        assert!((d1 - 0.0030).abs() < 1e-12);
        assert_eq!(db.len(), 2);

        // Non-monotonic / duplicate timestamp leaves window and max_ts untouched (`REQ-STR-001`)
        let d_dup = db.observe(TsMs::from_millis(130_000), 0.9999);
        assert!((d_dup - 0.0030).abs() < 1e-12);
        assert_eq!(db.len(), 2);
        let d_old = db.observe(TsMs::from_millis(120_000), 0.9999);
        assert!((d_old - 0.0030).abs() < 1e-12);
        assert_eq!(db.max_ts(), Some(TsMs::from_millis(130_000)));

        // Exact 60_000 ms boundary evicts t=100_000 (`tau + 60_000 <= t`)
        let d2 = db.observe(TsMs::from_millis(160_000), 0.0060);
        assert_eq!(db.len(), 2);
        assert!((d2 - 0.0050).abs() < 1e-12);

        // Multi-hour data gap > 60s evicts all prior entries before pushing new sample
        let d_gap = db.observe(TsMs::from_millis(9_000_000), 0.0015);
        assert_eq!(db.len(), 1);
        assert!((d_gap - 0.0015).abs() < 1e-12);
    }

    #[test]
    fn deadband_window_recomputes_without_summation_drift_across_10k_ticks() {
        let mut db = DeadbandWindow::new();
        for i in 1..=10_000u64 {
            let spread = 0.001 + ((i % 7) as f64) * 0.0001;
            let _ = db.observe(TsMs::from_millis(i * 100), spread);
        }
        // Window covers (1_000_000 - 60_000, 1_000_000] => 600 samples
        assert_eq!(db.len(), 600);
        let mut exact = 0.0;
        for i in 9_401..=10_000u64 {
            exact += 0.001 + ((i % 7) as f64) * 0.0001;
        }
        exact /= 600.0;
        assert!((db.current().unwrap() - exact).abs() < 1e-13);
    }
}
