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
        let _ = (self, ts, mid_px, deadband_ln);
        todo!("Phase 3: REQ-STR-001, REQ-STR-003")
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
