//! Exogenous `market_data_v1` `MANIFEST.json` verifier and raw-lexeme JSONL tick reader.
//!
//! Traceability:
//! - `REQ-SIM-002`: Verifies `schema == "market_data_v1"`, SHA-256 digests, `tick_count`,
//!   `symbol == pair.symbol_dash()`, and parses raw JSON numeric lexemes (`best_bid`, `best_ask`)
//!   directly into `Price` without `f64` drift.
//! - `REQ-VEN-003`: Strict fixed-point decimal parsing.

use std::fs::File;
use std::io::{BufRead, BufReader, Read};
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

    /// Resolves a manifest entry's relative `.jsonl` path against `manifest_path`.
    pub fn resolve_entry_path(manifest_path: &Path, entry_path: &Path) -> PathBuf {
        if entry_path.is_absolute() {
            return entry_path.to_path_buf();
        }
        if let Some(manifest_dir) = manifest_path.parent() {
            if let Some(workspace_root) = manifest_dir.parent() {
                let candidate = workspace_root.join(entry_path);
                if candidate.is_file() {
                    return candidate;
                }
            }
            let sibling = manifest_dir.join(entry_path);
            if sibling.is_file() {
                return sibling;
            }
            if let Some(fname) = entry_path.file_name() {
                let by_name = manifest_dir.join(fname);
                if by_name.is_file() {
                    return by_name;
                }
            }
            if let Some(workspace_root) = manifest_dir.parent() {
                return workspace_root.join(entry_path);
            }
        }
        entry_path.to_path_buf()
    }

    /// Computes pure-`std` FIPS 180-4 SHA-256 hex digest of an arbitrary byte slice (`REQ-SIM-002`).
    pub fn sha256_hex_bytes(data: &[u8]) -> String {
        let mut hasher = Sha256State::new();
        hasher.update(data);
        hasher.finalize_hex()
    }

    /// Streams a file to compute its SHA-256 hex digest and non-empty JSONL line count (`REQ-SIM-002`).
    fn hash_and_count_file(file_path: &Path) -> Result<(String, u64), SimError> {
        let mut file = File::open(file_path)?;
        let mut hasher = Sha256State::new();
        let mut buf = [0u8; 64 * 1024];
        let mut line_count: u64 = 0;
        let mut current_line_non_ws = false;

        loop {
            let n = file.read(&mut buf)?;
            if n == 0 {
                break;
            }
            let chunk = &buf[..n];
            hasher.update(chunk);
            for &b in chunk {
                if b == b'\n' {
                    if current_line_non_ws {
                        line_count += 1;
                        current_line_non_ws = false;
                    }
                } else if !b.is_ascii_whitespace() {
                    current_line_non_ws = true;
                }
            }
        }
        if current_line_non_ws {
            line_count += 1;
        }
        Ok((hasher.finalize_hex(), line_count))
    }

    /// Loads `MANIFEST.json`, verifies `entry.symbol == pair.symbol_dash()`, and checks SHA-256 digests (`REQ-SIM-002`).
    pub fn load_and_verify(
        manifest_path: &Path,
        pair: &TradingPair,
    ) -> Result<DatasetManifest, SimError> {
        let raw = std::fs::read_to_string(manifest_path)?;
        let manifest = parse_manifest_json(&raw)?;
        if manifest.schema != Self::EXPECTED_SCHEMA {
            return Err(SimError::ManifestIntegrity(format!(
                "unsupported manifest schema `{}` (expected `{}`)",
                manifest.schema,
                Self::EXPECTED_SCHEMA
            )));
        }

        let expected_symbol = pair.symbol_dash();
        let mut sum_ticks: u64 = 0;

        for entry in &manifest.files {
            if entry.symbol != expected_symbol {
                return Err(SimError::SymbolMismatch {
                    expected: expected_symbol,
                    actual: entry.symbol.clone(),
                });
            }
            let resolved_path = Self::resolve_entry_path(manifest_path, &entry.path);
            let (actual_sha256, actual_lines) = Self::hash_and_count_file(&resolved_path)?;
            if !actual_sha256.eq_ignore_ascii_case(&entry.sha256_hex) {
                return Err(SimError::ManifestIntegrity(format!(
                    "SHA-256 mismatch for `{}`: expected `{}`, computed `{actual_sha256}`",
                    resolved_path.display(),
                    entry.sha256_hex
                )));
            }
            if actual_lines != entry.tick_count {
                return Err(SimError::ManifestIntegrity(format!(
                    "tick_count mismatch for `{}`: manifest={}, actual={actual_lines}",
                    resolved_path.display(),
                    entry.tick_count
                )));
            }
            sum_ticks = sum_ticks.saturating_add(entry.tick_count);
        }

        if sum_ticks != manifest.total_ticks {
            return Err(SimError::ManifestIntegrity(format!(
                "total_ticks mismatch: manifest={}, sum(files)={sum_ticks}",
                manifest.total_ticks
            )));
        }

        Ok(manifest)
    }

    /// Streams verified JSONL ticks across all files in `manifest` (`REQ-SIM-002`).
    pub fn stream_ticks<F>(
        manifest_path: &Path,
        manifest: &DatasetManifest,
        pair: &TradingPair,
        mut on_tick: F,
    ) -> Result<u64, SimError>
    where
        F: FnMut(RawJsonlTick) -> Result<(), SimError>,
    {
        let mut total_processed: u64 = 0;
        let mut line_buf = String::with_capacity(256);

        for entry in &manifest.files {
            let resolved_path = Self::resolve_entry_path(manifest_path, &entry.path);
            let path_label = resolved_path.display().to_string();
            let file = File::open(&resolved_path)?;
            let mut reader = BufReader::with_capacity(64 * 1024, file);
            let mut file_ticks: u64 = 0;
            let mut line_no: usize = 0;

            loop {
                line_buf.clear();
                let bytes_read = reader.read_line(&mut line_buf)?;
                if bytes_read == 0 {
                    break;
                }
                line_no += 1;
                let trimmed = line_buf.trim();
                if trimmed.is_empty() {
                    continue;
                }
                let tick = Self::parse_jsonl_line(&path_label, line_no, trimmed, pair)?;
                on_tick(tick)?;
                file_ticks += 1;
                total_processed += 1;
            }

            if file_ticks != entry.tick_count {
                return Err(SimError::ManifestIntegrity(format!(
                    "streamed tick count mismatch for `{path_label}`: expected {}, read {file_ticks}",
                    entry.tick_count
                )));
            }
        }

        Ok(total_processed)
    }

    /// Parses a single `market_data_v1` JSONL line verifying `symbol == pair.symbol_dash()` and
    /// extracting raw numeric lexemes into `Price` (`REQ-SIM-002`).
    pub fn parse_jsonl_line(
        path: &str,
        line_no: usize,
        line: &str,
        pair: &TradingPair,
    ) -> Result<RawJsonlTick, SimError> {
        let trimmed = line.trim();
        let Some(inner) = trimmed.strip_prefix('{').and_then(|s| s.strip_suffix('}')) else {
            return Err(SimError::MalformedRecord {
                path: path.to_string(),
                line: line_no,
                reason: String::from("JSONL record must be a JSON object `{...}`"),
            });
        };

        let mut schema_val: Option<&str> = None;
        let mut ts_val: Option<u64> = None;
        let mut symbol_val: Option<&str> = None;
        let mut bid_val: Option<Option<Price>> = None;
        let mut ask_val: Option<Option<Price>> = None;

        let mut cursor = inner;
        while !cursor.trim_start().is_empty() {
            cursor = cursor.trim_start();
            let (key, after_key) =
                parse_json_str_slice(cursor).ok_or_else(|| SimError::MalformedRecord {
                    path: path.to_string(),
                    line: line_no,
                    reason: String::from("expected quoted JSON field name"),
                })?;
            let after_colon = after_key
                .trim_start()
                .strip_prefix(':')
                .ok_or_else(|| SimError::MalformedRecord {
                    path: path.to_string(),
                    line: line_no,
                    reason: format!("missing `:` after key `{key}`"),
                })?
                .trim_start();

            let (raw_token, is_quoted, rest) =
                next_json_scalar_token(after_colon).ok_or_else(|| SimError::MalformedRecord {
                    path: path.to_string(),
                    line: line_no,
                    reason: format!("malformed value for key `{key}`"),
                })?;

            match key {
                "schema" => {
                    if !is_quoted {
                        return Err(SimError::MalformedRecord {
                            path: path.to_string(),
                            line: line_no,
                            reason: String::from("`schema` must be a JSON string"),
                        });
                    }
                    schema_val = Some(raw_token);
                }
                "ts_ms" => {
                    if is_quoted {
                        return Err(SimError::MalformedRecord {
                            path: path.to_string(),
                            line: line_no,
                            reason: String::from("`ts_ms` must be a JSON integer"),
                        });
                    }
                    let ts = raw_token
                        .parse::<u64>()
                        .map_err(|_| SimError::MalformedRecord {
                            path: path.to_string(),
                            line: line_no,
                            reason: format!("invalid `ts_ms` integer `{raw_token}`"),
                        })?;
                    ts_val = Some(ts);
                }
                "symbol" => {
                    if !is_quoted {
                        return Err(SimError::MalformedRecord {
                            path: path.to_string(),
                            line: line_no,
                            reason: String::from("`symbol` must be a JSON string"),
                        });
                    }
                    symbol_val = Some(raw_token);
                }
                "best_bid" => {
                    if !is_quoted && raw_token == "null" {
                        bid_val = Some(None);
                    } else {
                        let px = Price::parse_wire(raw_token).map_err(|e| {
                            SimError::MalformedRecord {
                                path: path.to_string(),
                                line: line_no,
                                reason: format!("invalid `best_bid` decimal `{raw_token}`: {e}"),
                            }
                        })?;
                        bid_val = Some(Some(px));
                    }
                }
                "best_ask" => {
                    if !is_quoted && raw_token == "null" {
                        ask_val = Some(None);
                    } else {
                        let px = Price::parse_wire(raw_token).map_err(|e| {
                            SimError::MalformedRecord {
                                path: path.to_string(),
                                line: line_no,
                                reason: format!("invalid `best_ask` decimal `{raw_token}`: {e}"),
                            }
                        })?;
                        ask_val = Some(Some(px));
                    }
                }
                _ => {}
            }

            let rest_trimmed = rest.trim_start();
            if let Some(after_comma) = rest_trimmed.strip_prefix(',') {
                if after_comma.trim_start().is_empty() {
                    return Err(SimError::MalformedRecord {
                        path: path.to_string(),
                        line: line_no,
                        reason: String::from("trailing comma in JSON object"),
                    });
                }
                cursor = after_comma;
            } else if rest_trimmed.is_empty() {
                cursor = rest_trimmed;
            } else {
                return Err(SimError::MalformedRecord {
                    path: path.to_string(),
                    line: line_no,
                    reason: String::from("unexpected trailing tokens in JSON object"),
                });
            }
        }

        if let Some(schema) = schema_val
            && schema != Self::EXPECTED_SCHEMA
        {
            return Err(SimError::MalformedRecord {
                path: path.to_string(),
                line: line_no,
                reason: format!("unexpected record schema `{schema}`"),
            });
        }

        let symbol = symbol_val.ok_or_else(|| SimError::MalformedRecord {
            path: path.to_string(),
            line: line_no,
            reason: String::from("missing `symbol` field"),
        })?;
        let expected_sym = pair.symbol_dash();
        if symbol != expected_sym {
            return Err(SimError::SymbolMismatch {
                expected: expected_sym,
                actual: symbol.to_string(),
            });
        }

        let ts_ms = ts_val.ok_or_else(|| SimError::MalformedRecord {
            path: path.to_string(),
            line: line_no,
            reason: String::from("missing `ts_ms` field"),
        })?;
        let best_bid = bid_val.ok_or_else(|| SimError::MalformedRecord {
            path: path.to_string(),
            line: line_no,
            reason: String::from("missing `best_bid` field"),
        })?;
        let best_ask = ask_val.ok_or_else(|| SimError::MalformedRecord {
            path: path.to_string(),
            line: line_no,
            reason: String::from("missing `best_ask` field"),
        })?;

        Ok(RawJsonlTick {
            ts: TsMs::from_millis(ts_ms),
            best_bid,
            best_ask,
        })
    }
}

fn parse_json_str_slice(s: &str) -> Option<(&str, &str)> {
    let rest = s.strip_prefix('"')?;
    let mut escaped = false;
    for (idx, b) in rest.bytes().enumerate() {
        if escaped {
            escaped = false;
            continue;
        }
        if b == b'\\' {
            // market_data_v1 identifiers/paths are plain ASCII without escape sequences
            escaped = true;
            continue;
        }
        if b == b'"' {
            return Some((&rest[..idx], &rest[idx + 1..]));
        }
    }
    None
}

fn next_json_scalar_token(s: &str) -> Option<(&str, bool, &str)> {
    if s.starts_with('"') {
        let (val, rest) = parse_json_str_slice(s)?;
        Some((val, true, rest))
    } else {
        let end = s
            .find(|c: char| c == ',' || c == '}' || c == ']' || c.is_ascii_whitespace())
            .unwrap_or(s.len());
        if end == 0 {
            return None;
        }
        Some((&s[..end], false, &s[end..]))
    }
}

/// Pure-`std` parser for `market_data/MANIFEST.json` (`REQ-SIM-002`).
fn parse_manifest_json(raw: &str) -> Result<DatasetManifest, SimError> {
    let s = raw.trim();
    let Some(body) = s.strip_prefix('{').and_then(|v| v.strip_suffix('}')) else {
        return Err(SimError::ManifestIntegrity(String::from(
            "MANIFEST.json root must be a JSON object",
        )));
    };

    let mut schema: Option<String> = None;
    let mut total_ticks: Option<u64> = None;
    let mut files: Option<Vec<ManifestFileEntry>> = None;

    let mut cursor = body;
    while !cursor.trim_start().is_empty() {
        cursor = cursor.trim_start();
        let (key, after_key) = parse_json_str_slice(cursor).ok_or_else(|| {
            SimError::ManifestIntegrity(String::from("expected quoted key in MANIFEST.json"))
        })?;
        let after_colon = after_key
            .trim_start()
            .strip_prefix(':')
            .ok_or_else(|| {
                SimError::ManifestIntegrity(format!("missing `:` after `{key}` in MANIFEST.json"))
            })?
            .trim_start();

        let rest = if after_colon.starts_with('[') {
            let (arr_body, after_arr) =
                extract_balanced(after_colon, b'[', b']').ok_or_else(|| {
                    SimError::ManifestIntegrity(format!(
                        "unclosed array for `{key}` in MANIFEST.json"
                    ))
                })?;
            if key == "files" {
                files = Some(parse_manifest_files_array(arr_body)?);
            }
            after_arr
        } else if after_colon.starts_with('{') {
            let (_, after_obj) = extract_balanced(after_colon, b'{', b'}').ok_or_else(|| {
                SimError::ManifestIntegrity(format!("unclosed object for `{key}` in MANIFEST.json"))
            })?;
            after_obj
        } else {
            let (tok, is_quoted, after_tok) =
                next_json_scalar_token(after_colon).ok_or_else(|| {
                    SimError::ManifestIntegrity(format!("invalid scalar value for `{key}`"))
                })?;
            match key {
                "schema" => {
                    if !is_quoted {
                        return Err(SimError::ManifestIntegrity(String::from(
                            "`schema` must be a string",
                        )));
                    }
                    schema = Some(tok.to_string());
                }
                "total_ticks" => {
                    let n = tok.parse::<u64>().map_err(|_| {
                        SimError::ManifestIntegrity(format!("invalid `total_ticks`: `{tok}`"))
                    })?;
                    total_ticks = Some(n);
                }
                _ => {}
            }
            after_tok
        };

        let rest_trimmed = rest.trim_start();
        if let Some(after_comma) = rest_trimmed.strip_prefix(',') {
            cursor = after_comma;
        } else if rest_trimmed.is_empty() {
            cursor = rest_trimmed;
        } else {
            return Err(SimError::ManifestIntegrity(String::from(
                "unexpected token in MANIFEST.json root object",
            )));
        }
    }

    Ok(DatasetManifest {
        schema: schema.ok_or_else(|| {
            SimError::ManifestIntegrity(String::from("MANIFEST.json missing `schema`"))
        })?,
        total_ticks: total_ticks.ok_or_else(|| {
            SimError::ManifestIntegrity(String::from("MANIFEST.json missing `total_ticks`"))
        })?,
        files: files.ok_or_else(|| {
            SimError::ManifestIntegrity(String::from("MANIFEST.json missing `files` array"))
        })?,
    })
}

fn extract_balanced(s: &str, open: u8, close: u8) -> Option<(&str, &str)> {
    let bytes = s.as_bytes();
    if bytes.first().copied() != Some(open) {
        return None;
    }
    let mut depth = 0usize;
    let mut in_str = false;
    let mut escaped = false;

    for (i, &b) in bytes.iter().enumerate() {
        if in_str {
            if escaped {
                escaped = false;
            } else if b == b'\\' {
                escaped = true;
            } else if b == b'"' {
                in_str = false;
            }
            continue;
        }
        if b == b'"' {
            in_str = true;
        } else if b == open {
            depth += 1;
        } else if b == close {
            depth -= 1;
            if depth == 0 {
                return Some((&s[1..i], &s[i + 1..]));
            }
        }
    }
    None
}

fn parse_manifest_files_array(arr_body: &str) -> Result<Vec<ManifestFileEntry>, SimError> {
    let mut entries = Vec::new();
    let mut cursor = arr_body.trim();
    while !cursor.is_empty() {
        let (obj_body, after_obj) = extract_balanced(cursor, b'{', b'}').ok_or_else(|| {
            SimError::ManifestIntegrity(String::from("expected file entry object in `files`"))
        })?;
        entries.push(parse_manifest_file_entry(obj_body)?);
        let rest = after_obj.trim_start();
        if let Some(after_comma) = rest.strip_prefix(',') {
            cursor = after_comma.trim_start();
        } else if rest.is_empty() {
            break;
        } else {
            return Err(SimError::ManifestIntegrity(String::from(
                "unexpected token in `files` array",
            )));
        }
    }
    Ok(entries)
}

fn parse_manifest_file_entry(obj_body: &str) -> Result<ManifestFileEntry, SimError> {
    let mut path: Option<PathBuf> = None;
    let mut date: Option<String> = None;
    let mut symbol: Option<String> = None;
    let mut sha256_hex: Option<String> = None;
    let mut tick_count: Option<u64> = None;
    let mut min_ts_ms: u64 = 0;
    let mut max_ts_ms: u64 = 0;

    let mut cursor = obj_body;
    while !cursor.trim_start().is_empty() {
        cursor = cursor.trim_start();
        let (key, after_key) = parse_json_str_slice(cursor).ok_or_else(|| {
            SimError::ManifestIntegrity(String::from("expected key in manifest file entry"))
        })?;
        let after_colon = after_key
            .trim_start()
            .strip_prefix(':')
            .ok_or_else(|| {
                SimError::ManifestIntegrity(format!("missing `:` after `{key}` in file entry"))
            })?
            .trim_start();
        let (tok, is_quoted, rest) = next_json_scalar_token(after_colon).ok_or_else(|| {
            SimError::ManifestIntegrity(format!("invalid scalar for `{key}` in file entry"))
        })?;

        match key {
            "path" if is_quoted => path = Some(PathBuf::from(tok)),
            "date" if is_quoted => date = Some(tok.to_string()),
            "symbol" if is_quoted => symbol = Some(tok.to_string()),
            "sha256" if is_quoted => sha256_hex = Some(tok.to_string()),
            "tick_count" if !is_quoted => {
                tick_count = Some(tok.parse::<u64>().map_err(|_| {
                    SimError::ManifestIntegrity(format!("invalid `tick_count`: `{tok}`"))
                })?);
            }
            "min_ts_ms" if !is_quoted => {
                min_ts_ms = tok.parse::<u64>().map_err(|_| {
                    SimError::ManifestIntegrity(format!("invalid `min_ts_ms`: `{tok}`"))
                })?;
            }
            "max_ts_ms" if !is_quoted => {
                max_ts_ms = tok.parse::<u64>().map_err(|_| {
                    SimError::ManifestIntegrity(format!("invalid `max_ts_ms`: `{tok}`"))
                })?;
            }
            _ => {}
        }

        let rest_trimmed = rest.trim_start();
        if let Some(after_comma) = rest_trimmed.strip_prefix(',') {
            cursor = after_comma;
        } else if rest_trimmed.is_empty() {
            cursor = rest_trimmed;
        } else {
            return Err(SimError::ManifestIntegrity(String::from(
                "unexpected token in manifest file entry",
            )));
        }
    }

    let sha = sha256_hex.ok_or_else(|| {
        SimError::ManifestIntegrity(String::from("manifest file entry missing `sha256`"))
    })?;
    if sha.len() != 64 || !sha.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(SimError::ManifestIntegrity(format!(
            "invalid 64-hex SHA-256 digest `{sha}`"
        )));
    }

    Ok(ManifestFileEntry {
        path: path.ok_or_else(|| {
            SimError::ManifestIntegrity(String::from("manifest file entry missing `path`"))
        })?,
        date: date.unwrap_or_default(),
        symbol: symbol.ok_or_else(|| {
            SimError::ManifestIntegrity(String::from("manifest file entry missing `symbol`"))
        })?,
        sha256_hex: sha,
        tick_count: tick_count.ok_or_else(|| {
            SimError::ManifestIntegrity(String::from("manifest file entry missing `tick_count`"))
        })?,
        min_ts_ms,
        max_ts_ms,
    })
}

/// Pure-`std` FIPS 180-4 SHA-256 implementation (`REQ-SIM-002`).
struct Sha256State {
    state: [u32; 8],
    buf: [u8; 64],
    buf_len: usize,
    total_bytes: u64,
}

impl Sha256State {
    const H0: [u32; 8] = [
        0x6a09_e667,
        0xbb67_ae85,
        0x3c6e_f372,
        0xa54f_f53a,
        0x510e_527f,
        0x9b05_688c,
        0x1f83_d9ab,
        0x5be0_cd19,
    ];

    const K: [u32; 64] = [
        0x428a_2f98,
        0x7137_4491,
        0xb5c0_fbcf,
        0xe9b5_dba5,
        0x3956_c25b,
        0x59f1_11f1,
        0x923f_82a4,
        0xab1c_5ed5,
        0xd807_aa98,
        0x1283_5b01,
        0x2431_85be,
        0x550c_7dc3,
        0x72be_5d74,
        0x80de_b1fe,
        0x9bdc_06a7,
        0xc19b_f174,
        0xe49b_69c1,
        0xefbe_4786,
        0x0fc1_9dc6,
        0x240c_a1cc,
        0x2de9_2c6f,
        0x4a74_84aa,
        0x5cb0_a9dc,
        0x76f9_88da,
        0x983e_5152,
        0xa831_c66d,
        0xb003_27c8,
        0xbf59_7fc7,
        0xc6e0_0bf3,
        0xd5a7_9147,
        0x06ca_6351,
        0x1429_2967,
        0x27b7_0a85,
        0x2e1b_2138,
        0x4d2c_6dfc,
        0x5338_0d13,
        0x650a_7354,
        0x766a_0abb,
        0x81c2_c92e,
        0x9272_2c85,
        0xa2bf_e8a1,
        0xa81a_664b,
        0xc24b_8b70,
        0xc76c_51a3,
        0xd192_e819,
        0xd699_0624,
        0xf40e_3585,
        0x106a_a070,
        0x19a4_c116,
        0x1e37_6c08,
        0x2748_774c,
        0x34b0_bcb5,
        0x391c_0cb3,
        0x4ed8_aa4a,
        0x5b9c_ca4f,
        0x682e_6ff3,
        0x748f_82ee,
        0x78a5_636f,
        0x84c8_7814,
        0x8cc7_0208,
        0x90be_fffa,
        0xa450_6ceb,
        0xbef9_a3f7,
        0xc671_78f2,
    ];

    const fn new() -> Self {
        Self {
            state: Self::H0,
            buf: [0u8; 64],
            buf_len: 0,
            total_bytes: 0,
        }
    }

    fn update(&mut self, mut data: &[u8]) {
        self.total_bytes = self.total_bytes.wrapping_add(data.len() as u64);
        if self.buf_len > 0 {
            let need = 64 - self.buf_len;
            if data.len() < need {
                self.buf[self.buf_len..self.buf_len + data.len()].copy_from_slice(data);
                self.buf_len += data.len();
                return;
            }
            self.buf[self.buf_len..64].copy_from_slice(&data[..need]);
            let block = self.buf;
            self.compress_block(&block);
            self.buf_len = 0;
            data = &data[need..];
        }

        while data.len() >= 64 {
            let mut block = [0u8; 64];
            block.copy_from_slice(&data[..64]);
            self.compress_block(&block);
            data = &data[64..];
        }

        if !data.is_empty() {
            self.buf[..data.len()].copy_from_slice(data);
            self.buf_len = data.len();
        }
    }

    fn compress_block(&mut self, block: &[u8; 64]) {
        let mut w = [0u32; 64];
        for (i, slot) in w.iter_mut().enumerate().take(16) {
            let base = i * 4;
            *slot = u32::from_be_bytes([
                block[base],
                block[base + 1],
                block[base + 2],
                block[base + 3],
            ]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }

        let mut a = self.state[0];
        let mut b = self.state[1];
        let mut c = self.state[2];
        let mut d = self.state[3];
        let mut e = self.state[4];
        let mut f = self.state[5];
        let mut g = self.state[6];
        let mut h = self.state[7];

        for (&wi, &ki) in w.iter().zip(Self::K.iter()) {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let temp1 = h
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(ki)
                .wrapping_add(wi);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let temp2 = s0.wrapping_add(maj);

            h = g;
            g = f;
            f = e;
            e = d.wrapping_add(temp1);
            d = c;
            c = b;
            b = a;
            a = temp1.wrapping_add(temp2);
        }

        self.state[0] = self.state[0].wrapping_add(a);
        self.state[1] = self.state[1].wrapping_add(b);
        self.state[2] = self.state[2].wrapping_add(c);
        self.state[3] = self.state[3].wrapping_add(d);
        self.state[4] = self.state[4].wrapping_add(e);
        self.state[5] = self.state[5].wrapping_add(f);
        self.state[6] = self.state[6].wrapping_add(g);
        self.state[7] = self.state[7].wrapping_add(h);
    }

    fn finalize_hex(mut self) -> String {
        let bit_len = self.total_bytes.wrapping_mul(8);
        self.buf[self.buf_len] = 0x80;
        self.buf_len += 1;

        if self.buf_len > 56 {
            for b in &mut self.buf[self.buf_len..64] {
                *b = 0;
            }
            let block = self.buf;
            self.compress_block(&block);
            self.buf_len = 0;
        }
        for b in &mut self.buf[self.buf_len..56] {
            *b = 0;
        }
        self.buf[56..64].copy_from_slice(&bit_len.to_be_bytes());
        let final_block = self.buf;
        self.compress_block(&final_block);

        const HEX: &[u8; 16] = b"0123456789abcdef";
        let mut out = String::with_capacity(64);
        for word in self.state {
            for byte in word.to_be_bytes() {
                out.push(char::from(HEX[usize::from(byte >> 4)]));
                out.push(char::from(HEX[usize::from(byte & 0x0f)]));
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sha256_fips_180_4_test_vectors() {
        assert_eq!(
            ManifestReader::sha256_hex_bytes(b""),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert_eq!(
            ManifestReader::sha256_hex_bytes(b"abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        assert_eq!(
            ManifestReader::sha256_hex_bytes(
                b"abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq"
            ),
            "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1"
        );
    }

    #[test]
    fn parse_jsonl_line_validates_symbol_and_parses_raw_decimal_lexemes() {
        let pair = TradingPair::try_new("SOL", "USD").unwrap();
        let line = r#"{"schema":"market_data_v1","ts_ms":1796073195265,"symbol":"SOL-USD","best_bid":145.12,"best_ask":145.34}"#;
        let tick = ManifestReader::parse_jsonl_line("test.jsonl", 1, line, &pair).unwrap();
        assert_eq!(tick.ts, TsMs::from_millis(1_796_073_195_265));
        assert_eq!(tick.best_bid, Some(Price::parse_wire("145.12").unwrap()));
        assert_eq!(tick.best_ask, Some(Price::parse_wire("145.34").unwrap()));

        // Mismatched symbol fails deterministically with SymbolMismatch (`REQ-SIM-002`):
        let wrong_pair = TradingPair::try_new("AVAX", "USD").unwrap();
        let err = ManifestReader::parse_jsonl_line("test.jsonl", 1, line, &wrong_pair).unwrap_err();
        assert!(matches!(err, SimError::SymbolMismatch { .. }));
    }
}
