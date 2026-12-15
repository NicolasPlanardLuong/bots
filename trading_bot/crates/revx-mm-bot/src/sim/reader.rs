//! Exogenous `market_data_v1` `MANIFEST.json` verifier and raw-lexeme JSONL tick reader.
//!
//! Traceability:
//! - `REQ-SIM-002`: Verifies `schema == "market_data_v1"`, SHA-256 digests, `tick_count`,
//!   `symbol == pair.symbol_dash()`, and parses raw JSON numeric lexemes (`best_bid`, `best_ask`)
//!   directly into `Price` without `f64` drift.
//! - `REQ-VEN-003`: Strict fixed-point decimal parsing.

use std::path::{Path, PathBuf};

use crate::domain::{Price, TradingPair, TsMs};
use crate::sim::SimError;

/// Single daily JSONL file descriptor from `market_data/MANIFEST.json` (`REQ-SIM-002`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManifestFileEntry {
    /// Relative path from workspace root.
    pub path: PathBuf,
    /// Calendar date string (`YYYY-MM-DD`).
    pub date: String,
    /// Instrument symbol (validated against `pair.symbol_dash()`).
    pub symbol: String,
    /// Lowercase hex SHA-256 digest of the `.jsonl` file (`REQ-SIM-002`).
    pub sha256_hex: String,
    /// Expected number of JSONL records in this file.
    pub tick_count: u64,
    /// Minimum timestamp in milliseconds within this file.
    pub min_ts_ms: u64,
    /// Maximum timestamp in milliseconds within this file.
    pub max_ts_ms: u64,
}

/// Parsed `market_data/MANIFEST.json` root index (`REQ-SIM-002`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DatasetManifest {
    /// Dataset schema identifier (must equal `"market_data_v1"`).
    pub schema: String,
    /// Total expected ticks across all daily files.
    pub total_ticks: u64,
    /// Ordered daily JSONL file descriptors.
    pub files: Vec<ManifestFileEntry>,
}

/// Raw top-of-book record parsed directly from `market_data_v1` JSONL lexemes (`REQ-SIM-002`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RawJsonlTick {
    /// Observation timestamp (`ts_ms`).
    pub ts: TsMs,
    /// Exact best bid parsed from raw JSON decimal token (`REQ-SIM-002`).
    pub best_bid: Option<Price>,
    /// Exact best ask parsed from raw JSON decimal token (`REQ-SIM-002`).
    pub best_ask: Option<Price>,
}

/// Pure-`std` `MANIFEST.json` validator and streaming JSONL tick loader (`REQ-SIM-002`).
pub struct ManifestReader;

impl ManifestReader {
    /// Expected dataset schema tag (`REQ-SIM-002`).
    pub const EXPECTED_SCHEMA: &'static str = "market_data_v1";

    /// Loads `MANIFEST.json`, verifies `entry.symbol == pair.symbol_dash()`, and checks SHA-256 digests (`REQ-SIM-002`).
    pub fn load_and_verify(
        manifest_path: &Path,
        pair: &TradingPair,
    ) -> Result<DatasetManifest, SimError> {
        let _ = (manifest_path, pair);
        todo!("Phase 3: REQ-SIM-002")
    }

    /// Parses a single `market_data_v1` JSONL line verifying `symbol == pair.symbol_dash()` and
    /// extracting raw numeric lexemes into `Price` (`REQ-SIM-002`).
    pub fn parse_jsonl_line(
        path: &str,
        line_no: usize,
        line: &str,
        pair: &TradingPair,
    ) -> Result<RawJsonlTick, SimError> {
        let _ = (path, line_no, line, pair);
        todo!("Phase 3: REQ-SIM-002")
    }
}
