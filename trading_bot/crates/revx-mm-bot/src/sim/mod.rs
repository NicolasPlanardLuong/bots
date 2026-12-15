//! Offline deterministic `StrictCross` replay simulator and 50/50 benchmark evaluation runner.
//!
//! Traceability: `REQ-SIM-001`, `REQ-SIM-002`, `REQ-SIM-003`, `REQ-EVAL-001`, `REQ-EVAL-002`, `REQ-EVAL-003`.

pub mod exchange;
pub mod metrics;
pub mod reader;

pub use exchange::{RestingSimOrder, SimExchange};
pub use metrics::{BenchmarkTracker, EvaluationReport, InvariantAuditSummary, MetricsCollector};
pub use reader::{DatasetManifest, ManifestFileEntry, ManifestReader, RawJsonlTick};

use std::fmt;

use crate::config::SimRunConfig;
use crate::core::EngineError;

/// Offline replay execution and dataset integrity errors (`REQ-SIM-002`, `REQ-SIM-003`).
#[derive(Debug)]
pub enum SimError {
    /// Filesystem I/O failure reading `MANIFEST.json` or daily `.jsonl` files.
    Io(std::io::Error),
    /// Manifest schema mismatch, SHA-256 digest mismatch, or tick-count discrepancy (`REQ-SIM-002`).
    ManifestIntegrity(String),
    /// Dataset or JSONL record `symbol` does not match `pair.symbol_dash()` (`REQ-SIM-002`).
    SymbolMismatch {
        /// Expected `pair.symbol_dash()`.
        expected: String,
        /// Observed dataset `symbol`.
        actual: String,
    },
    /// Malformed JSONL record or unparseable raw decimal lexeme (`REQ-SIM-002`).
    MalformedRecord {
        path: String,
        line: usize,
        reason: String,
    },
    /// Core strategy or decimal accounting error (`REQ-SIM-001`, `REQ-SIM-003`).
    Engine(EngineError),
    /// Replay invariant assertion violated during simulation (`REQ-EVAL-003`).
    InvariantViolation(String),
}

impl fmt::Display for SimError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => write!(f, "simulation file I/O error: {e}"),
            Self::ManifestIntegrity(msg) => {
                write!(f, "market_data manifest integrity failure: {msg}")
            }
            Self::SymbolMismatch { expected, actual } => {
                write!(
                    f,
                    "dataset symbol mismatch: expected `{expected}`, observed `{actual}`"
                )
            }
            Self::MalformedRecord { path, line, reason } => {
                write!(f, "malformed JSONL record at {path}:{line}: {reason}")
            }
            Self::Engine(e) => write!(f, "strategy engine error during replay: {e}"),
            Self::InvariantViolation(msg) => write!(f, "replay invariant violation: {msg}"),
        }
    }
}

impl std::error::Error for SimError {}

impl From<std::io::Error> for SimError {
    fn from(value: std::io::Error) -> Self {
        Self::Io(value)
    }
}

impl From<EngineError> for SimError {
    fn from(value: EngineError) -> Self {
        Self::Engine(value)
    }
}

/// Runs a deterministic offline replay over `market_data/MANIFEST.json` using the shared
/// `StrategyEngine` (`REQ-SIM-001..003`, `REQ-EVAL-001..003`).
pub fn run_simulation(config: &SimRunConfig) -> Result<EvaluationReport, SimError> {
    let _ = config;
    todo!(
        "Phase 3: REQ-SIM-001, REQ-SIM-002, REQ-SIM-003, REQ-EVAL-001, REQ-EVAL-002, REQ-EVAL-003"
    )
}
