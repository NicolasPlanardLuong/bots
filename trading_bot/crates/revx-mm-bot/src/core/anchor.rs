//! Deadband-frozen 24-hour continuous-time exponential moving average anchor $M_t$.
//!
//! Traceability:
//! - `REQ-CFG-003`: `EMA_HORIZON_SECS = 86_400` (24-hour decay time constant).
//! - `REQ-STR-001`: $\Delta t \le 0$ forces $\alpha = 0$ ($M_t = M_{t-1}$).
//! - `REQ-STR-003`: Continuous-time EWMA $\alpha(\Delta t) = 1 - e^{-\Delta t / 86400}$, frozen while $|\ln(P_t / M_{t-1})| \le \frac{1}{2}\delta_t$.

use crate::config::EMA_HORIZON_SECS;
use crate::core::engine::EngineError;
use crate::domain::TsMs;

/// Deadband-frozen 24-hour continuous-time EMA anchor state (`REQ-STR-003`, `REQ-CFG-003`).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct EmaAnchor {
    value: Option<f64>,
    last_max_ts: Option<TsMs>,
}

impl EmaAnchor {
    /// Decay horizon in seconds (`86,400 s`) (`REQ-CFG-003`).
    pub const HORIZON_SECS: u64 = EMA_HORIZON_SECS;

    /// Initializes the anchor with an optional positive warmup seed $M_0 > 0$ (`REQ-STR-003`).
    pub fn new(seed: Option<f64>) -> Result<Self, EngineError> {
        if let Some(m0) = seed
            && (!m0.is_finite() || m0 <= 0.0)
        {
            return Err(EngineError::InvalidAnchorSeed(m0));
        }
        Ok(Self {
            value: seed,
            last_max_ts: None,
        })
    }

    /// Updates $M_t$ from validated mid $P_t$ and deadband $\delta_t$, freezing while
    /// $\Delta t \le 0$ or $|\ln(P_t / M_{t-1})| \le \frac{1}{2}\delta_t$ (`REQ-STR-001`, `REQ-STR-003`).
    pub fn update(&mut self, ts: TsMs, mid_px: f64, deadband_ln: f64) -> f64 {
        let Some(prev_max) = self.last_max_ts else {
            self.last_max_ts = Some(ts);
            let m0 = match self.value {
                Some(seed) => seed,
                None => {
                    self.value = Some(mid_px);
                    mid_px
                }
            };
            return m0;
        };

        let m_prev = self.value.unwrap_or(mid_px);
        let delta_ms = ts.signed_delta_ms(prev_max);
        if delta_ms <= 0 {
            self.value = Some(m_prev);
            return m_prev;
        }

        self.last_max_ts = Some(ts);
        let ln_dist = (mid_px / m_prev).ln().abs();
        if ln_dist <= 0.5 * deadband_ln {
            self.value = Some(m_prev);
            return m_prev;
        }

        let dt_secs = (delta_ms as f64) / 1_000.0;
        let alpha = 1.0 - (-dt_secs / (Self::HORIZON_SECS as f64)).exp();
        let m_next = m_prev + alpha * (mid_px - m_prev);
        self.value = Some(m_next);
        m_next
    }

    /// Current anchor price $M_t$ (`None` before first tick when unseeded).
    pub const fn current(&self) -> Option<f64> {
        self.value
    }

    /// Maximum monotonic timestamp processed by the anchor.
    pub const fn last_max_ts(&self) -> Option<TsMs> {
        self.last_max_ts
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ema_anchor_freezes_inside_half_deadband_and_decays_outside() {
        assert!(EmaAnchor::new(Some(0.0)).is_err());
        assert!(EmaAnchor::new(Some(-1.0)).is_err());
        assert!(EmaAnchor::new(Some(f64::NAN)).is_err());

        let mut anchor = EmaAnchor::new(None).unwrap();
        let m0 = anchor.update(TsMs::from_millis(1_000), 100.0, 0.0040);
        assert!((m0 - 100.0).abs() < 1e-12);

        // Inside half deadband (|ln(100.15 / 100.0)| = 0.0014988 <= 0.0020): frozen
        let m1 = anchor.update(TsMs::from_millis(61_000), 100.15, 0.0040);
        assert!((m1 - 100.0).abs() < 1e-12);

        // Non-monotonic timestamp: frozen even outside deadband
        let m_dup = anchor.update(TsMs::from_millis(61_000), 120.0, 0.0040);
        assert!((m_dup - 100.0).abs() < 1e-12);

        // Outside half deadband after dt = 86,400 s (24h => alpha = 1 - e^-1):
        let m2 = anchor.update(TsMs::from_millis(86_461_000), 110.0, 0.0040);
        let expected_alpha = 1.0 - (-1.0f64).exp();
        let expected_m2 = 100.0 + expected_alpha * 10.0;
        assert!((m2 - expected_m2).abs() < 1e-10);
    }
}
