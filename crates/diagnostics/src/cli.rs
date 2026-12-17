//! Parseur CLI manuel `std::env::args()` sans symbole hardcodé (`REQ-DIA-001`, `REQ-DIA-010`, `REQ-OPS-001`).

use std::fmt;
use std::path::PathBuf;

use domain::TradingPair;

pub const DEFAULT_SEED: u64 = 0x5EED_C0DE_2026_1217;

/// Configuration validée de `diagnostics` (`REQ-DIA-001`, `REQ-DIA-010`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiagnosticsConfig {
    pub session_dir: PathBuf,
    pub out_md: PathBuf,
    pub out_json: PathBuf,
    pub seed: u64,
    pub leader_symbol: Option<TradingPair>,
}

/// Résultat du parsing CLI.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CliAction {
    Run(DiagnosticsConfig),
    Help(String),
}

/// Erreurs de parsing CLI.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CliError {
    MissingSessionDir,
    MissingValue(&'static str),
    UnknownArgument(String),
    EmptyPath(&'static str),
    InvalidSeed(String),
    InvalidSymbol(String),
}

impl fmt::Display for CliError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingSessionDir => write!(f, "--session-dir <PATH> is required"),
            Self::MissingValue(flag) => write!(f, "missing value for {flag}"),
            Self::UnknownArgument(arg) => write!(f, "unknown or unexpected argument: {arg}"),
            Self::EmptyPath(flag) => write!(f, "{flag} must not be empty"),
            Self::InvalidSeed(val) => write!(f, "invalid u64 for --seed: {val}"),
            Self::InvalidSymbol(sym) => {
                write!(f, "invalid trading pair for --leader-symbol: {sym}")
            }
        }
    }
}

impl std::error::Error for CliError {}

/// Texte d'aide affiché par `--help` (aucun symbole de trading codé en dur).
pub fn usage_text() -> String {
    [
        "diagnostics — Offline streaming NDJSON session analyzer",
        "",
        "USAGE:",
        "  diagnostics --session-dir <PATH> [OPTIONS]",
        "",
        "OPTIONS:",
        "  --session-dir <PATH>       NDJSON session directory (required)",
        "  --out-md <PATH>            Markdown output path [default: <session-dir>/report.md]",
        "  --out-json <PATH>          JSON output path [default: <session-dir>/report.json]",
        "  --seed <U64>               Deterministic SplitMix64 seed (dec or 0x hex) [default: 0x5EED_C0DE_2026_1217]",
        "  --leader-symbol <SYMBOL>   Leader pair for post-leader reaction [default: first feed in SessionStart]",
        "  -h, --help                 Show this help message",
    ]
    .join("\n")
}

/// Parse les arguments de `std::env::args()` (en sautant le nom du binaire en position 0).
pub fn parse_env_args() -> Result<CliAction, CliError> {
    parse_args(std::env::args().skip(1))
}

/// Parse une séquence d'arguments sans nom de programme en tête (`REQ-DIA-001`, `REQ-DIA-010`).
pub fn parse_args<I>(args: I) -> Result<CliAction, CliError>
where
    I: IntoIterator<Item = String>,
{
    let mut session_dir: Option<PathBuf> = None;
    let mut out_md: Option<PathBuf> = None;
    let mut out_json: Option<PathBuf> = None;
    let mut seed: u64 = DEFAULT_SEED;
    let mut leader_symbol: Option<TradingPair> = None;

    let mut iter = args.into_iter();
    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "-h" | "--help" => return Ok(CliAction::Help(usage_text())),
            "--session-dir" => {
                let raw = iter.next().ok_or(CliError::MissingValue("--session-dir"))?;
                if raw.trim().is_empty() {
                    return Err(CliError::EmptyPath("--session-dir"));
                }
                session_dir = Some(PathBuf::from(raw));
            }
            "--out-md" => {
                let raw = iter.next().ok_or(CliError::MissingValue("--out-md"))?;
                if raw.trim().is_empty() {
                    return Err(CliError::EmptyPath("--out-md"));
                }
                out_md = Some(PathBuf::from(raw));
            }
            "--out-json" => {
                let raw = iter.next().ok_or(CliError::MissingValue("--out-json"))?;
                if raw.trim().is_empty() {
                    return Err(CliError::EmptyPath("--out-json"));
                }
                out_json = Some(PathBuf::from(raw));
            }
            "--seed" => {
                let raw = iter.next().ok_or(CliError::MissingValue("--seed"))?;
                seed = parse_u64_seed(&raw)?;
            }
            "--leader-symbol" => {
                let raw = iter
                    .next()
                    .ok_or(CliError::MissingValue("--leader-symbol"))?;
                let pair = TradingPair::parse(&raw).map_err(|_| CliError::InvalidSymbol(raw))?;
                leader_symbol = Some(pair);
            }
            _ => return Err(CliError::UnknownArgument(arg)),
        }
    }

    let session_dir = session_dir.ok_or(CliError::MissingSessionDir)?;
    let out_md = out_md.unwrap_or_else(|| session_dir.join("report.md"));
    let out_json = out_json.unwrap_or_else(|| session_dir.join("report.json"));

    Ok(CliAction::Run(DiagnosticsConfig {
        session_dir,
        out_md,
        out_json,
        seed,
        leader_symbol,
    }))
}

fn parse_u64_seed(raw: &str) -> Result<u64, CliError> {
    let cleaned: String = raw.chars().filter(|&c| c != '_').collect();
    if cleaned.is_empty() {
        return Err(CliError::InvalidSeed(raw.to_string()));
    }
    if let Some(hex) = cleaned
        .strip_prefix("0x")
        .or_else(|| cleaned.strip_prefix("0X"))
    {
        if hex.is_empty() {
            return Err(CliError::InvalidSeed(raw.to_string()));
        }
        u64::from_str_radix(hex, 16).map_err(|_| CliError::InvalidSeed(raw.to_string()))
    } else {
        cleaned
            .parse::<u64>()
            .map_err(|_| CliError::InvalidSeed(raw.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn vec_args(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| (*s).to_string()).collect()
    }

    #[test]
    fn defaults_and_hex_seed_parsing() {
        let action = parse_args(vec_args(&["--session-dir", "/tmp/sess1"])).unwrap();
        let cfg = match action {
            CliAction::Run(c) => c,
            CliAction::Help(_) => panic!("expected Run"),
        };
        assert_eq!(cfg.session_dir, PathBuf::from("/tmp/sess1"));
        assert_eq!(cfg.out_md, PathBuf::from("/tmp/sess1/report.md"));
        assert_eq!(cfg.out_json, PathBuf::from("/tmp/sess1/report.json"));
        assert_eq!(cfg.seed, DEFAULT_SEED);
        assert_eq!(cfg.leader_symbol, None);

        let custom = parse_args(vec_args(&[
            "--session-dir",
            "/tmp/sess2",
            "--out-md",
            "/tmp/r.md",
            "--out-json",
            "/tmp/r.json",
            "--seed",
            "0x5EED_C0DE_2026_1217",
            "--leader-symbol",
            "AAA/BBB",
        ]))
        .unwrap();
        let cfg2 = match custom {
            CliAction::Run(c) => c,
            CliAction::Help(_) => panic!("expected Run"),
        };
        assert_eq!(cfg2.seed, DEFAULT_SEED);
        assert_eq!(
            cfg2.leader_symbol.as_ref().map(TradingPair::as_hyphenated),
            Some("AAA-BBB".to_string())
        );
    }

    #[test]
    fn rejects_missing_or_invalid_arguments() {
        assert_eq!(parse_args(vec_args(&[])), Err(CliError::MissingSessionDir));
        assert_eq!(
            parse_args(vec_args(&["--session-dir", "   "])),
            Err(CliError::EmptyPath("--session-dir"))
        );
        assert_eq!(
            parse_args(vec_args(&["--session-dir", "/tmp/s", "--seed", "not_num"])),
            Err(CliError::InvalidSeed("not_num".to_string()))
        );
        assert_eq!(
            parse_args(vec_args(&[
                "--session-dir",
                "/tmp/s",
                "--leader-symbol",
                "invalid"
            ])),
            Err(CliError::InvalidSymbol("invalid".to_string()))
        );
        assert_eq!(
            parse_args(vec_args(&["--session-dir", "/tmp/s", "--bogus"])),
            Err(CliError::UnknownArgument("--bogus".to_string()))
        );
    }
}
