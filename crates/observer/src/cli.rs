//! Parseur CLI manuel `std::env::args()` et validation pré-réseau des flux (`REQ-OBS-001`, `REQ-OBS-002`, `REQ-OPS-001`).

use std::collections::HashSet;
use std::fmt;
use std::path::PathBuf;

use domain::TradingPair;

pub const DEFAULT_OUT_DIR: &str = "data/revx-observe";
pub const DEFAULT_BOOK_INTERVAL_MS: u64 = 200;
pub const DEFAULT_TRADES_INTERVAL_MS: u64 = 1000;
pub const DEFAULT_HEALTH_INTERVAL_SECS: u64 = 60;
pub const DEFAULT_DEPTH: u32 = 20;
pub const DEFAULT_MAX_DISK_BYTES: u64 = 12_884_901_888; // 12 GiB
pub const DEFAULT_MIN_FREE_MIB_LONG: u64 = 2048;
pub const DEFAULT_MIN_FREE_MIB_SHORT: u64 = 256;
pub const LONG_DURATION_THRESHOLD_SECS: u64 = 3600;

/// Configuration d'un flux sub-account isolé (`--feed <LABEL>:<SYMBOL>:<ENV_FILE>`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FeedConfig {
    pub label: String,
    pub symbol: TradingPair,
    pub env_file: PathBuf,
}

/// Configuration globale validée de `observer` (`REQ-OBS-001`, `REQ-OBS-002`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObserverConfig {
    pub feeds: Vec<FeedConfig>,
    pub out_dir: PathBuf,
    pub book_interval_ms: u64,
    pub trades_interval_ms: u64,
    pub health_interval_secs: u64,
    pub depth: u32,
    pub duration_secs: Option<u64>,
    pub min_free_mib: u64,
    pub max_disk_bytes: u64,
    pub fail_fast: bool,
}

impl ObserverConfig {
    /// Vérifie l'existence et l'ouvrabilité de chaque fichier `.env` avant toute requête réseau (`REQ-OBS-002`).
    /// Ne lit ni ne journalise jamais le contenu ni le chemin complet du fichier.
    pub fn validate_env_files(&self) -> Result<(), CliError> {
        for feed in &self.feeds {
            match std::fs::File::open(&feed.env_file) {
                Ok(file) => {
                    let meta = file
                        .metadata()
                        .map_err(|_| CliError::EnvFileUnreadable(feed.label.clone()))?;
                    if !meta.is_file() {
                        return Err(CliError::EnvFileUnreadable(feed.label.clone()));
                    }
                }
                Err(_) => return Err(CliError::EnvFileUnreadable(feed.label.clone())),
            }
        }
        Ok(())
    }
}

/// Résultat du parsing CLI.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CliAction {
    Run(ObserverConfig),
    Help(String),
}

/// Erreurs de parsing ou de validation pré-réseau de la CLI.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CliError {
    MissingFeeds,
    MissingValue(&'static str),
    UnknownArgument(String),
    MalformedFeed(String),
    InvalidLabel(String),
    DuplicateLabel(String),
    InvalidSymbol(String),
    InvalidInteger { flag: &'static str, value: String },
    ZeroNotAllowed(&'static str),
    EmptyOutDir,
    EnvFileUnreadable(String),
}

impl fmt::Display for CliError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingFeeds => write!(
                f,
                "at least one --feed <LABEL>:<SYMBOL>:<ENV_FILE> is required"
            ),
            Self::MissingValue(flag) => write!(f, "missing value for {flag}"),
            Self::UnknownArgument(arg) => write!(f, "unknown or unexpected argument: {arg}"),
            Self::MalformedFeed(label_hint) => write!(
                f,
                "malformed --feed specification (expected <LABEL>:<SYMBOL>:<ENV_FILE>): {label_hint}"
            ),
            Self::InvalidLabel(label) => write!(f, "invalid feed label: {label:?}"),
            Self::DuplicateLabel(label) => write!(f, "duplicate feed label: {label}"),
            Self::InvalidSymbol(sym) => write!(f, "invalid trading pair symbol: {sym}"),
            Self::InvalidInteger { flag, value } => {
                write!(f, "invalid integer for {flag}: {value}")
            }
            Self::ZeroNotAllowed(flag) => write!(f, "{flag} must be >= 1"),
            Self::EmptyOutDir => write!(f, "--out-dir must not be empty"),
            Self::EnvFileUnreadable(label) => {
                write!(
                    f,
                    "env file for feed '{label}' does not exist or is unreadable"
                )
            }
        }
    }
}

impl std::error::Error for CliError {}

/// Texte d'aide affiché par `--help` (aucun symbole ni chemin de secret codé en dur).
pub fn usage_text() -> String {
    [
        "observer — Read-only Revolut X market & transport observer",
        "",
        "USAGE:",
        "  observer --feed <LABEL>:<SYMBOL>:<ENV_FILE> [--feed ...] [OPTIONS]",
        "",
        "OPTIONS:",
        "  --feed <LABEL>:<SYMBOL>:<ENV_FILE>  Isolated sub-account feed (repeatable 1..N)",
        "  --out-dir <PATH>                    Output root directory [default: data/revx-observe]",
        "  --book-interval-ms <U64>            Order book polling cadence in ms [default: 200]",
        "  --trades-interval-ms <U64>          Trades polling cadence in ms [default: 1000]",
        "  --health-interval-secs <U64>        Health probe cadence in secs [default: 60]",
        "  --depth <U32>                       Order book depth limit >= 1 [default: 20]",
        "  --duration-secs <U64>               Optional run duration in seconds",
        "  --min-free-mib <U64>                Min free disk MiB [default: 2048 if duration >= 3600 or unset, else 256]",
        "  --max-disk-bytes <U64>              Session disk cap in bytes [default: 12884901888]",
        "  --fail-fast                         Stop entire session on first Fatal feed error",
        "  -h, --help                          Show this help message",
    ]
    .join("\n")
}

/// Parse les arguments de `std::env::args()` (en sautant le nom du binaire en position 0).
pub fn parse_env_args() -> Result<CliAction, CliError> {
    parse_args(std::env::args().skip(1))
}

/// Parse une séquence d'arguments sans nom de programme en tête (`REQ-OBS-001`, `REQ-OBS-002`).
pub fn parse_args<I>(args: I) -> Result<CliAction, CliError>
where
    I: IntoIterator<Item = String>,
{
    let mut feeds: Vec<FeedConfig> = Vec::new();
    let mut seen_labels: HashSet<String> = HashSet::new();
    let mut out_dir = PathBuf::from(DEFAULT_OUT_DIR);
    let mut book_interval_ms = DEFAULT_BOOK_INTERVAL_MS;
    let mut trades_interval_ms = DEFAULT_TRADES_INTERVAL_MS;
    let mut health_interval_secs = DEFAULT_HEALTH_INTERVAL_SECS;
    let mut depth = DEFAULT_DEPTH;
    let mut duration_secs: Option<u64> = None;
    let mut min_free_mib: Option<u64> = None;
    let mut max_disk_bytes = DEFAULT_MAX_DISK_BYTES;
    let mut fail_fast = false;

    let mut iter = args.into_iter();
    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "-h" | "--help" => return Ok(CliAction::Help(usage_text())),
            "--fail-fast" => fail_fast = true,
            "--feed" => {
                let raw = iter.next().ok_or(CliError::MissingValue("--feed"))?;
                let feed = parse_feed_spec(&raw)?;
                if !seen_labels.insert(feed.label.clone()) {
                    return Err(CliError::DuplicateLabel(feed.label));
                }
                feeds.push(feed);
            }
            "--out-dir" => {
                let val = iter.next().ok_or(CliError::MissingValue("--out-dir"))?;
                if val.trim().is_empty() {
                    return Err(CliError::EmptyOutDir);
                }
                out_dir = PathBuf::from(val);
            }
            "--book-interval-ms" => {
                book_interval_ms = parse_nonzero_u64(&mut iter, "--book-interval-ms")?;
            }
            "--trades-interval-ms" => {
                trades_interval_ms = parse_nonzero_u64(&mut iter, "--trades-interval-ms")?;
            }
            "--health-interval-secs" => {
                health_interval_secs = parse_nonzero_u64(&mut iter, "--health-interval-secs")?;
            }
            "--depth" => {
                let raw = iter.next().ok_or(CliError::MissingValue("--depth"))?;
                let val = raw.parse::<u32>().map_err(|_| CliError::InvalidInteger {
                    flag: "--depth",
                    value: raw,
                })?;
                if val == 0 {
                    return Err(CliError::ZeroNotAllowed("--depth"));
                }
                depth = val;
            }
            "--duration-secs" => {
                duration_secs = Some(parse_nonzero_u64(&mut iter, "--duration-secs")?);
            }
            "--min-free-mib" => {
                let raw = iter
                    .next()
                    .ok_or(CliError::MissingValue("--min-free-mib"))?;
                let val = raw.parse::<u64>().map_err(|_| CliError::InvalidInteger {
                    flag: "--min-free-mib",
                    value: raw,
                })?;
                min_free_mib = Some(val);
            }
            "--max-disk-bytes" => {
                max_disk_bytes = parse_nonzero_u64(&mut iter, "--max-disk-bytes")?;
            }
            _ => return Err(CliError::UnknownArgument(arg)),
        }
    }

    if feeds.is_empty() {
        return Err(CliError::MissingFeeds);
    }

    let resolved_min_free_mib = min_free_mib.unwrap_or(match duration_secs {
        Some(d) if d < LONG_DURATION_THRESHOLD_SECS => DEFAULT_MIN_FREE_MIB_SHORT,
        _ => DEFAULT_MIN_FREE_MIB_LONG,
    });

    Ok(CliAction::Run(ObserverConfig {
        feeds,
        out_dir,
        book_interval_ms,
        trades_interval_ms,
        health_interval_secs,
        depth,
        duration_secs,
        min_free_mib: resolved_min_free_mib,
        max_disk_bytes,
        fail_fast,
    }))
}

fn parse_nonzero_u64<I>(iter: &mut I, flag: &'static str) -> Result<u64, CliError>
where
    I: Iterator<Item = String>,
{
    let raw = iter.next().ok_or(CliError::MissingValue(flag))?;
    let val = raw
        .parse::<u64>()
        .map_err(|_| CliError::InvalidInteger { flag, value: raw })?;
    if val == 0 {
        return Err(CliError::ZeroNotAllowed(flag));
    }
    Ok(val)
}

fn parse_feed_spec(raw: &str) -> Result<FeedConfig, CliError> {
    let mut parts = raw.splitn(3, ':');
    let label = parts
        .next()
        .ok_or_else(|| CliError::MalformedFeed("<empty>".to_string()))?;
    let symbol_raw = parts
        .next()
        .ok_or_else(|| CliError::MalformedFeed(label.to_string()))?;
    let env_raw = parts
        .next()
        .ok_or_else(|| CliError::MalformedFeed(label.to_string()))?;

    if !is_valid_label(label) {
        return Err(CliError::InvalidLabel(label.to_string()));
    }
    let symbol = TradingPair::parse(symbol_raw)
        .map_err(|_| CliError::InvalidSymbol(symbol_raw.to_string()))?;
    if env_raw.trim().is_empty() {
        return Err(CliError::MalformedFeed(label.to_string()));
    }

    Ok(FeedConfig {
        label: label.to_string(),
        symbol,
        env_file: PathBuf::from(env_raw),
    })
}

fn is_valid_label(label: &str) -> bool {
    !label.is_empty()
        && !label.chars().any(|c| c.is_whitespace() || c.is_control())
        && !label.contains(['/', '\\', ':'])
}

#[cfg(test)]
mod tests {
    use super::*;

    fn vec_args(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| (*s).to_string()).collect()
    }

    #[test]
    fn defaults_short_and_long_duration_min_free_mib() {
        let short = match parse_args(vec_args(&[
            "--feed",
            "f1:AAA-BBB:/tmp/a.env",
            "--duration-secs",
            "300",
        ]))
        .unwrap()
        {
            CliAction::Run(cfg) => cfg,
            CliAction::Help(_) => panic!("expected Run"),
        };
        assert_eq!(short.book_interval_ms, 200);
        assert_eq!(short.trades_interval_ms, 1000);
        assert_eq!(short.health_interval_secs, 60);
        assert_eq!(short.depth, 20);
        assert_eq!(short.min_free_mib, 256);
        assert_eq!(short.max_disk_bytes, 12_884_901_888);
        assert!(!short.fail_fast);

        let long = match parse_args(vec_args(&[
            "--feed",
            "f1:AAA/BBB:/tmp/a.env",
            "--duration-secs",
            "3600",
            "--fail-fast",
        ]))
        .unwrap()
        {
            CliAction::Run(cfg) => cfg,
            CliAction::Help(_) => panic!("expected Run"),
        };
        assert_eq!(long.min_free_mib, 2048);
        assert!(long.fail_fast);
        assert_eq!(long.feeds[0].symbol.as_hyphenated(), "AAA-BBB");

        let unbounded = match parse_args(vec_args(&["--feed", "f1:AAA-BBB:/tmp/a.env"])).unwrap() {
            CliAction::Run(cfg) => cfg,
            CliAction::Help(_) => panic!("expected Run"),
        };
        assert_eq!(unbounded.min_free_mib, 2048);
    }

    #[test]
    fn rejects_invalid_args_duplicates_zeroes_and_missing_env() {
        assert_eq!(parse_args(vec_args(&[])), Err(CliError::MissingFeeds));
        assert_eq!(
            parse_args(vec_args(&[
                "--feed",
                "bot1:AAA-BBB:/tmp/1.env",
                "--feed",
                "bot1:CCC-DDD:/tmp/2.env",
            ])),
            Err(CliError::DuplicateLabel("bot1".to_string()))
        );
        assert_eq!(
            parse_args(vec_args(&["--feed", "bot1:badpair:/tmp/1.env"])),
            Err(CliError::InvalidSymbol("badpair".to_string()))
        );
        assert_eq!(
            parse_args(vec_args(&[
                "--feed",
                "bot1:AAA-BBB:/tmp/1.env",
                "--depth",
                "0"
            ])),
            Err(CliError::ZeroNotAllowed("--depth"))
        );
        assert_eq!(
            parse_args(vec_args(&[
                "--feed",
                "bot1:AAA-BBB:/tmp/1.env",
                "--book-interval-ms",
                "0"
            ])),
            Err(CliError::ZeroNotAllowed("--book-interval-ms"))
        );
        assert_eq!(
            parse_args(vec_args(&["--feed", "bot1:AAA-BBB:/tmp/1.env", "--bogus"])),
            Err(CliError::UnknownArgument("--bogus".to_string()))
        );
        assert_eq!(
            parse_args(vec_args(&["--feed", "only_two:AAA-BBB"])),
            Err(CliError::MalformedFeed("only_two".to_string()))
        );

        let missing_env = match parse_args(vec_args(&[
            "--feed",
            "bot1:AAA-BBB:/tmp/definitely_missing_observer_env_999999.env",
        ]))
        .unwrap()
        {
            CliAction::Run(cfg) => cfg,
            CliAction::Help(_) => panic!("expected Run"),
        };
        assert_eq!(
            missing_env.validate_env_files(),
            Err(CliError::EnvFileUnreadable("bot1".to_string()))
        );
    }

    #[test]
    fn help_flag_returns_usage_without_errors() {
        let action = parse_args(vec_args(&["--help"])).unwrap();
        assert!(matches!(action, CliAction::Help(_)));
    }
}
