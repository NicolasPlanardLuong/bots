//! Parseur CLI manuel `std::env::args()` & résolution stricte **Nit 2** de `--ack-quarantine`.
//!
//! Conforme à `SPEC_PHASE2.md` §8.2, `ARCHITECTURE_PHASE2.md` §5 Nit 2, `REQ-EXE-002..004`,
//! `REQ-EXE-007`, `REQ-EXE-010` et `REQ-RSK-004`.
//! Zéro `clap`/`lexopt` ; zéro chemin secret ou symbole de trading hardcodé.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::path::{Path, PathBuf};

use domain::{FixedDecimal, TradingPair};
use engine_core::{
    ConfigError, EngineConfig, EngineMode, LatchScope, QuotingFeedDescriptor, RequoteMode,
    StartupOrphanPolicy, WalSyncMode,
};

use crate::env_loader::SubAccountId;

/// Répertoire de sortie par défaut (`SPEC_PHASE2.md` §8.2).
pub const DEFAULT_OUT_DIR: &str = "data/revx-exec";

/// Spécification brute d'un flux `--feed` ou `--sensor-feed` (`<LABEL>:<SYMBOL>:<ENV_FILE>`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FeedSpec {
    pub label: String,
    pub symbol: TradingPair,
    pub env_file: PathBuf,
    pub sensor_only: bool,
}

/// Flux résolu avec `sub_account_id` dérivé (`sa_<32 hex>`) pour validation `(29)/(30)` et **Nit 2**.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedFeed {
    pub label: String,
    pub symbol: TradingPair,
    pub sub_account_id: SubAccountId,
}

/// Forme syntaxique exacte d'un drapeau `--ack-quarantine` (`ARCHITECTURE_PHASE2.md` §5 Nit 2).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AckQuarantineSelector {
    Symbol(TradingPair),
    FeedSymbol { label: String, symbol: TradingPair },
    FeedAll { label: String },
    All,
}

impl AckQuarantineSelector {
    pub fn parse(raw: &str) -> Result<Self, CliError> {
        if raw.is_empty() || raw.chars().any(char::is_whitespace) {
            return Err(CliError::InvalidAckSelector(raw.to_string()));
        }
        if raw == "ALL" {
            return Ok(Self::All);
        }
        if let Some((label, target)) = raw.split_once(':') {
            if target.contains(':') || !is_valid_label(label) || target.is_empty() {
                return Err(CliError::InvalidAckSelector(raw.to_string()));
            }
            if target == "ALL" {
                return Ok(Self::FeedAll {
                    label: label.to_string(),
                });
            }
            let symbol = TradingPair::parse(target)
                .map_err(|_| CliError::InvalidAckSelector(raw.to_string()))?;
            return Ok(Self::FeedSymbol {
                label: label.to_string(),
                symbol,
            });
        }
        let symbol =
            TradingPair::parse(raw).map_err(|_| CliError::InvalidAckSelector(raw.to_string()))?;
        Ok(Self::Symbol(symbol))
    }
}

/// Plan résolu et univoque des latchs sticky éligibles à une levée à l'étape 7.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ResolvedAckPlan {
    pub pair_scopes: BTreeSet<LatchScope>,
    pub sub_account_scopes: BTreeSet<LatchScope>,
    pub clear_global_kill_switch: bool,
}

impl ResolvedAckPlan {
    /// Détermine si un latch sticky actif est couvert par les acquittements explicites opérateur.
    ///
    /// - Un ack `Pair` ne lève **jamais** un latch `SubAccount` ni `GlobalKillSwitch`.
    /// - `--ack-quarantine ALL` / `<LABEL>:ALL` ne lèvent **jamais** `GlobalKillSwitch`.
    pub fn allows_clearing(&self, scope: &LatchScope) -> bool {
        match scope {
            LatchScope::GlobalKillSwitch => self.clear_global_kill_switch,
            LatchScope::SubAccount { .. } => self.sub_account_scopes.contains(scope),
            LatchScope::Pair { sub_account_id, .. } => {
                self.pair_scopes.contains(scope)
                    || self.sub_account_scopes.contains(&LatchScope::SubAccount {
                        sub_account_id: sub_account_id.clone(),
                    })
            }
        }
    }

    /// Retourne le nom du drapeau CLI responsable de la levée d'une portée donnée.
    pub const fn ack_flag_for(scope: &LatchScope) -> &'static str {
        match scope {
            LatchScope::GlobalKillSwitch => "--ack-kill-switch",
            LatchScope::Pair { .. } | LatchScope::SubAccount { .. } => "--ack-quarantine",
        }
    }
}

/// Arguments complets validés (hors résolution `.env` / `sub_account_id` réalisée à l'étape 2).
#[derive(Debug, Clone, PartialEq)]
pub struct EngineCliArgs {
    pub mode: EngineMode,
    pub config_path: Option<PathBuf>,
    pub engine: EngineConfig,
    pub quoting_feeds: Vec<FeedSpec>,
    pub sensor_feeds: Vec<FeedSpec>,
    pub out_dir: PathBuf,
    pub bootstrap_dir: Option<PathBuf>,
    pub duration_secs: Option<u64>,
    pub confirm_post_only_verified: bool,
    pub confirm_replace_verified: bool,
    pub confirm_price_step_verified: bool,
    /// Opt-in `cancel_all_orders()` sur kill-switch (sub-account mono-paire vérifié uniquement).
    pub allow_killswitch_cancel_all: bool,
    /// Opt-in `cancel_all_orders()` à l'arrêt (**distinct** de `--allow-killswitch-cancel-all`).
    pub cancel_all_on_shutdown_fallback: bool,
    pub ack_quarantine: Vec<AckQuarantineSelector>,
    pub ack_kill_switch: bool,
}

impl EngineCliArgs {
    /// Valide les préconditions sécurité `--live-micro` indépendantes du réseau et les invariants `1..=30`.
    pub fn validate_with_sub_accounts(
        &self,
        quoting_feeds: &[QuotingFeedDescriptor],
    ) -> Result<(), CliError> {
        self.engine
            .validate_config_invariants(quoting_feeds)
            .map_err(CliError::Config)?;
        self.validate_live_safety_flags()
    }

    pub fn validate_live_safety_flags(&self) -> Result<(), CliError> {
        if self.mode == EngineMode::LiveMicro {
            if !self.confirm_post_only_verified {
                return Err(CliError::MissingSafetyFlag("--confirm-post-only-verified"));
            }
            if self.engine.post_only_instruction.is_none() {
                return Err(CliError::MissingPostOnlyInstruction);
            }
            if self.engine.requote_mode == RequoteMode::Replace && !self.confirm_replace_verified {
                return Err(CliError::MissingSafetyFlag("--confirm-replace-verified"));
            }
        }
        Ok(())
    }
}

/// Résultat du parsing CLI.
#[derive(Debug, Clone, PartialEq)]
pub enum CliAction {
    Run(Box<EngineCliArgs>),
    Help(String),
}

/// Erreurs fail-closed de parsing ou de résolution **Nit 2** (sans jamais exposer de chemin `.env`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CliError {
    MissingMode,
    ConflictingMode,
    DuplicateFlag(&'static str),
    MissingValue(&'static str),
    UnknownArgument(String),
    MissingFeeds,
    MalformedFeed(&'static str),
    InvalidLabel(String),
    DuplicateLabel(String),
    InvalidSymbol(String),
    InvalidPriceStepOverride(String),
    DuplicatePriceStepOverride(TradingPair),
    InvalidPostOnlyInstruction,
    InvalidInteger {
        flag: &'static str,
        value: String,
    },
    ZeroNotAllowed(&'static str),
    InvalidEnumValue {
        flag: &'static str,
        value: String,
    },
    EmptyOutDir,
    EmptyValue(&'static str),
    ConfigReadFailed,
    ConfigParseFailed(String),
    Config(ConfigError),
    MissingSafetyFlag(&'static str),
    MissingPostOnlyInstruction,
    InvalidAckSelector(String),
    AckUnknownFeedLabel(String),
    AckTargetsSensorFeed(String),
    AckFeedSymbolMismatch {
        label: String,
        configured: TradingPair,
        requested: TradingPair,
    },
    AckUnknownSymbol(TradingPair),
    AckAmbiguousSymbol {
        symbol: TradingPair,
        sub_account_count: usize,
    },
}

impl fmt::Display for CliError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingMode => {
                f.write_str("one mode is required: --replay | --dry-run | --live-micro")
            }
            Self::ConflictingMode => {
                f.write_str("modes --replay, --dry-run and --live-micro are mutually exclusive")
            }
            Self::DuplicateFlag(flag) => write!(f, "duplicate flag: {flag}"),
            Self::MissingValue(flag) => write!(f, "missing value for {flag}"),
            Self::UnknownArgument(arg) => write!(f, "unknown argument: {arg}"),
            Self::MissingFeeds => {
                f.write_str("at least one --feed <LABEL>:<SYMBOL>:<ENV_FILE> is required")
            }
            Self::MalformedFeed(flag) => {
                write!(f, "malformed {flag} (expected <LABEL>:<SYMBOL>:<ENV_FILE>)")
            }
            Self::InvalidLabel(label) => write!(f, "invalid feed label: {label:?}"),
            Self::DuplicateLabel(label) => write!(f, "duplicate feed label: {label}"),
            Self::InvalidSymbol(sym) => write!(f, "invalid trading pair symbol: {sym}"),
            Self::InvalidPriceStepOverride(raw) => {
                write!(f, "invalid --price-step-override: {raw}")
            }
            Self::DuplicatePriceStepOverride(symbol) => {
                write!(f, "duplicate --price-step-override for symbol '{symbol}'")
            }
            Self::InvalidPostOnlyInstruction => f.write_str(
                "--post-only-instruction must be non-empty without whitespace or control chars",
            ),
            Self::InvalidInteger { flag, value } => {
                write!(f, "invalid integer for {flag}: {value}")
            }
            Self::ZeroNotAllowed(flag) => write!(f, "{flag} must be >= 1"),
            Self::InvalidEnumValue { flag, value } => {
                write!(f, "invalid value for {flag}: {value}")
            }
            Self::EmptyOutDir => f.write_str("--out-dir must not be empty"),
            Self::EmptyValue(flag) => write!(f, "{flag} value must not be empty"),
            Self::ConfigReadFailed => f.write_str("failed to read --config JSON file"),
            Self::ConfigParseFailed(msg) => write!(f, "failed to parse --config JSON: {msg}"),
            Self::Config(err) => write!(f, "{err}"),
            Self::MissingSafetyFlag(flag) => {
                write!(
                    f,
                    "{flag} is required in --live-micro with this configuration"
                )
            }
            Self::MissingPostOnlyInstruction => {
                f.write_str("--post-only-instruction is required in --live-micro")
            }
            Self::InvalidAckSelector(raw) => {
                write!(f, "invalid --ack-quarantine selector: {raw:?}")
            }
            Self::AckUnknownFeedLabel(label) => {
                write!(
                    f,
                    "--ack-quarantine references unknown feed label '{label}'"
                )
            }
            Self::AckTargetsSensorFeed(label) => write!(
                f,
                "--ack-quarantine cannot target --sensor-feed label '{label}'"
            ),
            Self::AckFeedSymbolMismatch {
                label,
                configured,
                requested,
            } => write!(
                f,
                "--ack-quarantine '{label}:{requested}' mismatches configured symbol '{configured}'"
            ),
            Self::AckUnknownSymbol(symbol) => {
                write!(f, "--ack-quarantine references unknown symbol '{symbol}'")
            }
            Self::AckAmbiguousSymbol {
                symbol,
                sub_account_count,
            } => write!(
                f,
                "--ack-quarantine '{symbol}' is ambiguous across {sub_account_count} sub-accounts; use <FEED_LABEL>:<SYMBOL>"
            ),
        }
    }
}

impl std::error::Error for CliError {}

/// Texte d'aide affiché par `--help` (aucun symbole ni chemin de secret hardcodé).
pub fn usage_text() -> String {
    [
        "Usage: engine (--replay | --dry-run | --live-micro) [OPTIONS] --feed <LABEL>:<SYMBOL>:<ENV_FILE>...",
        "",
        "Options:",
        "  --config <PATH>                       JSON EngineConfig (deny_unknown_fields), overridable by CLI flags",
        "  --feed <LABEL>:<SYMBOL>:<ENV_FILE>    Repeatable quotable feed (>= 1)",
        "  --sensor-feed <LABEL>:<SYMBOL>:<ENV>  Repeatable read-only sensor feed (pinned SensorOnly)",
        "  --out-dir <PATH>                      Execution NDJSON & .exec.lock dir (default: data/revx-exec)",
        "  --bootstrap-dir <PATH>                Optional Phase 1 NDJSON bootstrap directory",
        "  --duration-secs <U64>                 Optional max run duration in seconds (>= 1)",
        "  --max-disk-bytes <U64>                WAL disk quota override",
        "  --min-free-mib <U64>                  Prestart df -Pk minimum free MiB override",
        "  --wal-sync-mode <MODE>                flush | periodic_fsync | sync_every_intent",
        "  --wal-sync-interval-ms <U64>          Periodic fsync interval in ms",
        "  --post-only-instruction <STR>         Post-only execution instruction literal",
        "  --requote-mode <MODE>                 cancel_then_place | replace",
        "  --startup-orphan-policy <POLICY>      quarantine | cancel",
        "  --price-step-override <SYMBOL>:<STEP> Repeatable exact price_step override (> 0)",
        "  --confirm-post-only-verified          Permanent Gate D0a/D0b safety lock for --live-micro",
        "  --confirm-replace-verified            Required if --requote-mode replace in --live-micro",
        "  --confirm-price-step-verified         Required if price_step_fallback without override",
        "  --allow-killswitch-cancel-all         Opt-in cancel_all_orders() on KillSwitch (mono-pair only)",
        "  --cancel-all-on-shutdown-fallback     Distinct opt-in cancel_all_orders() on shutdown (mono-pair only)",
        "  --ack-quarantine <SELECTOR>           Repeatable: <SYMBOL | FEED_LABEL:SYMBOL | FEED_LABEL:ALL | ALL>",
        "  --ack-kill-switch                     Clear persisted GlobalKillSwitch latch after steps 1..6",
        "  --client-connect-timeout-ms <U64>     HTTP connect timeout override",
        "  --client-request-timeout-ms <U64>     HTTP request timeout override",
        "  -h, --help                            Show this help message",
    ]
    .join("\n")
}

fn is_valid_label(label: &str) -> bool {
    !label.is_empty()
        && label
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

fn parse_feed_spec(flag: &'static str, raw: &str, sensor_only: bool) -> Result<FeedSpec, CliError> {
    let mut parts = raw.splitn(3, ':');
    let label = parts.next().ok_or(CliError::MalformedFeed(flag))?;
    let symbol_raw = parts.next().ok_or(CliError::MalformedFeed(flag))?;
    let env_raw = parts.next().ok_or(CliError::MalformedFeed(flag))?;

    if !is_valid_label(label) {
        return Err(CliError::InvalidLabel(label.to_string()));
    }
    let symbol = TradingPair::parse(symbol_raw)
        .map_err(|_| CliError::InvalidSymbol(symbol_raw.to_string()))?;
    if env_raw.trim().is_empty() {
        return Err(CliError::MalformedFeed(flag));
    }

    Ok(FeedSpec {
        label: label.to_string(),
        symbol,
        env_file: PathBuf::from(env_raw),
        sensor_only,
    })
}

fn parse_price_step_override(raw: &str) -> Result<(TradingPair, FixedDecimal), CliError> {
    let (sym_raw, step_raw) = raw
        .split_once(':')
        .ok_or_else(|| CliError::InvalidPriceStepOverride(raw.to_string()))?;
    let pair = TradingPair::parse(sym_raw)
        .map_err(|_| CliError::InvalidPriceStepOverride(raw.to_string()))?;
    let step = FixedDecimal::parse_positive(step_raw)
        .map_err(|_| CliError::InvalidPriceStepOverride(raw.to_string()))?;
    Ok((pair, step))
}

fn parse_u64(flag: &'static str, raw: &str) -> Result<u64, CliError> {
    raw.parse::<u64>().map_err(|_| CliError::InvalidInteger {
        flag,
        value: raw.to_string(),
    })
}

fn parse_wal_sync_mode(raw: &str) -> Result<WalSyncMode, CliError> {
    match raw {
        "flush" => Ok(WalSyncMode::Flush),
        "periodic_fsync" => Ok(WalSyncMode::PeriodicFsync),
        "sync_every_intent" => Ok(WalSyncMode::SyncEveryIntent),
        _ => Err(CliError::InvalidEnumValue {
            flag: "--wal-sync-mode",
            value: raw.to_string(),
        }),
    }
}

fn parse_requote_mode(raw: &str) -> Result<RequoteMode, CliError> {
    match raw {
        "cancel_then_place" | "CancelThenPlace" => Ok(RequoteMode::CancelThenPlace),
        "replace" | "Replace" => Ok(RequoteMode::Replace),
        _ => Err(CliError::InvalidEnumValue {
            flag: "--requote-mode",
            value: raw.to_string(),
        }),
    }
}

fn parse_startup_orphan_policy(raw: &str) -> Result<StartupOrphanPolicy, CliError> {
    match raw {
        "quarantine" => Ok(StartupOrphanPolicy::Quarantine),
        "cancel" => Ok(StartupOrphanPolicy::Cancel),
        _ => Err(CliError::InvalidEnumValue {
            flag: "--startup-orphan-policy",
            value: raw.to_string(),
        }),
    }
}

fn set_mode(slot: &mut Option<EngineMode>, mode: EngineMode) -> Result<(), CliError> {
    if slot.is_some() {
        return Err(CliError::ConflictingMode);
    }
    *slot = Some(mode);
    Ok(())
}

fn next_value<I: Iterator<Item = String>>(
    iter: &mut I,
    flag: &'static str,
) -> Result<String, CliError> {
    iter.next().ok_or(CliError::MissingValue(flag))
}

fn load_config_file(path: &Path) -> Result<EngineConfig, CliError> {
    let raw = std::fs::read_to_string(path).map_err(|_| CliError::ConfigReadFailed)?;
    serde_json::from_str::<EngineConfig>(&raw)
        .map_err(|e| CliError::ConfigParseFailed(e.to_string()))
}

/// Parse les arguments issus de `std::env::args()`.
pub fn parse_env_args() -> Result<CliAction, CliError> {
    parse_args(std::env::args().skip(1))
}

/// Parse manuellement une séquence d'arguments CLI (indépendant de l'environnement processus).
///
/// Les drapeaux CLI explicites surchargent toujours `--config <PATH>`, quel que soit leur ordre.
pub fn parse_args(args: impl IntoIterator<Item = String>) -> Result<CliAction, CliError> {
    let mut iter = args.into_iter();
    let mut mode: Option<EngineMode> = None;
    let mut config_path: Option<PathBuf> = None;
    let mut quoting_feeds: Vec<FeedSpec> = Vec::new();
    let mut sensor_feeds: Vec<FeedSpec> = Vec::new();
    let mut seen_labels: BTreeSet<String> = BTreeSet::new();
    let mut out_dir: Option<PathBuf> = None;
    let mut bootstrap_dir: Option<PathBuf> = None;
    let mut duration_secs: Option<u64> = None;

    let mut ov_max_disk_bytes: Option<u64> = None;
    let mut ov_min_free_mib: Option<u64> = None;
    let mut ov_wal_sync_mode: Option<WalSyncMode> = None;
    let mut ov_wal_sync_interval_ms: Option<u64> = None;
    let mut ov_post_only_instruction: Option<String> = None;
    let mut ov_requote_mode: Option<RequoteMode> = None;
    let mut ov_startup_orphan_policy: Option<StartupOrphanPolicy> = None;
    let mut ov_price_step_overrides: BTreeMap<TradingPair, FixedDecimal> = BTreeMap::new();
    let mut ov_connect_timeout_ms: Option<u64> = None;
    let mut ov_request_timeout_ms: Option<u64> = None;

    let mut confirm_post_only_verified = false;
    let mut confirm_replace_verified = false;
    let mut confirm_price_step_verified = false;
    let mut allow_killswitch_cancel_all = false;
    let mut cancel_all_on_shutdown_fallback = false;
    let mut ack_quarantine: Vec<AckQuarantineSelector> = Vec::new();
    let mut ack_kill_switch = false;

    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "-h" | "--help" => return Ok(CliAction::Help(usage_text())),
            "--replay" => set_mode(&mut mode, EngineMode::Replay)?,
            "--dry-run" => set_mode(&mut mode, EngineMode::DryRun)?,
            "--live-micro" => set_mode(&mut mode, EngineMode::LiveMicro)?,
            "--config" => {
                if config_path.is_some() {
                    return Err(CliError::DuplicateFlag("--config"));
                }
                let val = next_value(&mut iter, "--config")?;
                if val.trim().is_empty() {
                    return Err(CliError::EmptyValue("--config"));
                }
                config_path = Some(PathBuf::from(val));
            }
            "--feed" => {
                let val = next_value(&mut iter, "--feed")?;
                let spec = parse_feed_spec("--feed", &val, false)?;
                if !seen_labels.insert(spec.label.clone()) {
                    return Err(CliError::DuplicateLabel(spec.label));
                }
                quoting_feeds.push(spec);
            }
            "--sensor-feed" => {
                let val = next_value(&mut iter, "--sensor-feed")?;
                let spec = parse_feed_spec("--sensor-feed", &val, true)?;
                if !seen_labels.insert(spec.label.clone()) {
                    return Err(CliError::DuplicateLabel(spec.label));
                }
                sensor_feeds.push(spec);
            }
            "--out-dir" => {
                let val = next_value(&mut iter, "--out-dir")?;
                if val.trim().is_empty() {
                    return Err(CliError::EmptyOutDir);
                }
                out_dir = Some(PathBuf::from(val));
            }
            "--bootstrap-dir" => {
                let val = next_value(&mut iter, "--bootstrap-dir")?;
                if val.trim().is_empty() {
                    return Err(CliError::EmptyValue("--bootstrap-dir"));
                }
                bootstrap_dir = Some(PathBuf::from(val));
            }
            "--duration-secs" => {
                let val = next_value(&mut iter, "--duration-secs")?;
                let parsed = parse_u64("--duration-secs", &val)?;
                if parsed == 0 {
                    return Err(CliError::ZeroNotAllowed("--duration-secs"));
                }
                duration_secs = Some(parsed);
            }
            "--max-disk-bytes" => {
                let val = next_value(&mut iter, "--max-disk-bytes")?;
                ov_max_disk_bytes = Some(parse_u64("--max-disk-bytes", &val)?);
            }
            "--min-free-mib" => {
                let val = next_value(&mut iter, "--min-free-mib")?;
                ov_min_free_mib = Some(parse_u64("--min-free-mib", &val)?);
            }
            "--wal-sync-mode" => {
                let val = next_value(&mut iter, "--wal-sync-mode")?;
                ov_wal_sync_mode = Some(parse_wal_sync_mode(&val)?);
            }
            "--wal-sync-interval-ms" => {
                let val = next_value(&mut iter, "--wal-sync-interval-ms")?;
                ov_wal_sync_interval_ms = Some(parse_u64("--wal-sync-interval-ms", &val)?);
            }
            "--post-only-instruction" => {
                let val = next_value(&mut iter, "--post-only-instruction")?;
                if val.is_empty() || val.chars().any(|c| c.is_whitespace() || c.is_control()) {
                    return Err(CliError::InvalidPostOnlyInstruction);
                }
                ov_post_only_instruction = Some(val);
            }
            "--requote-mode" => {
                let val = next_value(&mut iter, "--requote-mode")?;
                ov_requote_mode = Some(parse_requote_mode(&val)?);
            }
            "--startup-orphan-policy" => {
                let val = next_value(&mut iter, "--startup-orphan-policy")?;
                ov_startup_orphan_policy = Some(parse_startup_orphan_policy(&val)?);
            }
            "--price-step-override" => {
                let val = next_value(&mut iter, "--price-step-override")?;
                let (pair, step) = parse_price_step_override(&val)?;
                if ov_price_step_overrides.contains_key(&pair) {
                    return Err(CliError::DuplicatePriceStepOverride(pair));
                }
                ov_price_step_overrides.insert(pair, step);
            }
            "--confirm-post-only-verified" => confirm_post_only_verified = true,
            "--confirm-replace-verified" => confirm_replace_verified = true,
            "--confirm-price-step-verified" => confirm_price_step_verified = true,
            "--allow-killswitch-cancel-all" => allow_killswitch_cancel_all = true,
            "--cancel-all-on-shutdown-fallback" => cancel_all_on_shutdown_fallback = true,
            "--ack-quarantine" => {
                let val = next_value(&mut iter, "--ack-quarantine")?;
                ack_quarantine.push(AckQuarantineSelector::parse(&val)?);
            }
            "--ack-kill-switch" => ack_kill_switch = true,
            "--client-connect-timeout-ms" => {
                let val = next_value(&mut iter, "--client-connect-timeout-ms")?;
                ov_connect_timeout_ms = Some(parse_u64("--client-connect-timeout-ms", &val)?);
            }
            "--client-request-timeout-ms" => {
                let val = next_value(&mut iter, "--client-request-timeout-ms")?;
                ov_request_timeout_ms = Some(parse_u64("--client-request-timeout-ms", &val)?);
            }
            _ => return Err(CliError::UnknownArgument(arg)),
        }
    }

    let mode = mode.ok_or(CliError::MissingMode)?;
    if quoting_feeds.is_empty() {
        return Err(CliError::MissingFeeds);
    }

    let mut engine = match config_path.as_deref() {
        Some(path) => load_config_file(path)?,
        None => EngineConfig::default(),
    };

    // Apply CLI overrides AFTER loading --config (order-independent).
    if let Some(v) = ov_max_disk_bytes {
        engine.max_disk_bytes = v;
    }
    if let Some(v) = ov_min_free_mib {
        engine.min_free_mib = v;
    }
    if let Some(v) = ov_wal_sync_mode {
        engine.wal_sync_mode = v;
    }
    if let Some(v) = ov_wal_sync_interval_ms {
        engine.wal_sync_interval_ms = v;
    }
    if let Some(v) = ov_post_only_instruction {
        engine.post_only_instruction = Some(v);
    }
    if let Some(v) = ov_requote_mode {
        engine.requote_mode = v;
    }
    if let Some(v) = ov_startup_orphan_policy {
        engine.startup_orphan_policy = v;
    }
    for (pair, step) in ov_price_step_overrides {
        engine.price_step_overrides.insert(pair, step);
    }
    if let Some(v) = ov_connect_timeout_ms {
        engine.client_connect_timeout_ms = v;
    }
    if let Some(v) = ov_request_timeout_ms {
        engine.client_request_timeout_ms = v;
    }

    if let Some(ref instr) = engine.post_only_instruction
        && (instr.is_empty() || instr.chars().any(|c| c.is_whitespace() || c.is_control()))
    {
        return Err(CliError::InvalidPostOnlyInstruction);
    }

    // Validate bounds & invariants (1..=28) before any network I/O.
    engine
        .validate_config_invariants(&[])
        .map_err(CliError::Config)?;

    let parsed = EngineCliArgs {
        mode,
        config_path,
        engine,
        quoting_feeds,
        sensor_feeds,
        out_dir: out_dir.unwrap_or_else(|| PathBuf::from(DEFAULT_OUT_DIR)),
        bootstrap_dir,
        duration_secs,
        confirm_post_only_verified,
        confirm_replace_verified,
        confirm_price_step_verified,
        allow_killswitch_cancel_all,
        cancel_all_on_shutdown_fallback,
        ack_quarantine,
        ack_kill_switch,
    };
    parsed.validate_live_safety_flags()?;

    Ok(CliAction::Run(Box::new(parsed)))
}

/// Résolution stricte **Nit 2** de `--ack-quarantine` sur les feeds quotables résolus.
///
/// - `<SYMBOL>` : refuse fail-closed si inconnu ou ambigu (`>= 2` sub-accounts distincts).
///   Ne lève jamais `SubAccount` ni `GlobalKillSwitch`.
/// - `<FEED_LABEL>:<SYMBOL>` : refuse fail-closed si label inconnu, `--sensor-feed`, ou
///   `feed.symbol != symbol` (zéro repli sur un autre feed). Ne lève jamais `SubAccount`.
/// - `<FEED_LABEL>:ALL` : refuse fail-closed si label inconnu ou `--sensor-feed`.
///   Ne lève jamais `GlobalKillSwitch`.
/// - `ALL` : lève `Pair` et `SubAccount` de tous les sub-accounts `--feed` chargés.
///   Ne lève jamais `GlobalKillSwitch` (exige `--ack-kill-switch`).
pub fn resolve_ack_quarantine(
    selectors: &[AckQuarantineSelector],
    ack_kill_switch: bool,
    quoting_feeds: &[ResolvedFeed],
    sensor_feeds: &[ResolvedFeed],
) -> Result<ResolvedAckPlan, CliError> {
    let mut plan = ResolvedAckPlan {
        pair_scopes: BTreeSet::new(),
        sub_account_scopes: BTreeSet::new(),
        clear_global_kill_switch: ack_kill_switch,
    };

    for selector in selectors {
        match selector {
            AckQuarantineSelector::All => {
                if quoting_feeds.is_empty() {
                    return Err(CliError::MissingFeeds);
                }
                for feed in quoting_feeds {
                    plan.sub_account_scopes.insert(LatchScope::SubAccount {
                        sub_account_id: feed.sub_account_id.to_string(),
                    });
                }
            }
            AckQuarantineSelector::FeedAll { label } => {
                if sensor_feeds.iter().any(|f| &f.label == label) {
                    return Err(CliError::AckTargetsSensorFeed(label.clone()));
                }
                let feed = quoting_feeds
                    .iter()
                    .find(|f| &f.label == label)
                    .ok_or_else(|| CliError::AckUnknownFeedLabel(label.clone()))?;
                plan.sub_account_scopes.insert(LatchScope::SubAccount {
                    sub_account_id: feed.sub_account_id.to_string(),
                });
            }
            AckQuarantineSelector::FeedSymbol { label, symbol } => {
                if sensor_feeds.iter().any(|f| &f.label == label) {
                    return Err(CliError::AckTargetsSensorFeed(label.clone()));
                }
                let feed = quoting_feeds
                    .iter()
                    .find(|f| &f.label == label)
                    .ok_or_else(|| CliError::AckUnknownFeedLabel(label.clone()))?;
                if &feed.symbol != symbol {
                    return Err(CliError::AckFeedSymbolMismatch {
                        label: label.clone(),
                        configured: feed.symbol.clone(),
                        requested: symbol.clone(),
                    });
                }
                plan.pair_scopes.insert(LatchScope::Pair {
                    sub_account_id: feed.sub_account_id.to_string(),
                    symbol: symbol.clone(),
                });
            }
            AckQuarantineSelector::Symbol(symbol) => {
                let matching_sas: BTreeSet<&SubAccountId> = quoting_feeds
                    .iter()
                    .filter(|f| &f.symbol == symbol)
                    .map(|f| &f.sub_account_id)
                    .collect();
                match matching_sas.len() {
                    0 => return Err(CliError::AckUnknownSymbol(symbol.clone())),
                    1 => {
                        if let Some(sa) = matching_sas.into_iter().next() {
                            plan.pair_scopes.insert(LatchScope::Pair {
                                sub_account_id: sa.to_string(),
                                symbol: symbol.clone(),
                            });
                        }
                    }
                    count => {
                        return Err(CliError::AckAmbiguousSymbol {
                            symbol: symbol.clone(),
                            sub_account_count: count,
                        });
                    }
                }
            }
        }
    }

    Ok(plan)
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::sync::atomic::{AtomicU64, Ordering};

    use super::*;

    const SA_1: &str = "sa_0123456789abcdef0123456789abcdef";
    const SA_2: &str = "sa_fedcba9876543210fedcba9876543210";
    const SA_SENSOR: &str = "sa_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    static NEXT_TMP_ID: AtomicU64 = AtomicU64::new(1);

    fn argv(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| (*s).to_string()).collect()
    }

    fn rf(label: &str, sym: &str, sa: &str) -> ResolvedFeed {
        ResolvedFeed {
            label: label.to_string(),
            symbol: TradingPair::parse(sym).unwrap(),
            sub_account_id: SubAccountId::parse(sa).unwrap(),
        }
    }

    #[test]
    fn enforces_exclusive_modes_and_distinct_cancel_all_flags() {
        assert_eq!(
            parse_args(argv(&["--feed", "a:AAA-BBB:f.env"])).unwrap_err(),
            CliError::MissingMode
        );
        assert_eq!(
            parse_args(argv(&[
                "--replay",
                "--dry-run",
                "--feed",
                "a:AAA-BBB:f.env"
            ]))
            .unwrap_err(),
            CliError::ConflictingMode
        );

        let CliAction::Run(a1) = parse_args(argv(&[
            "--dry-run",
            "--feed",
            "a:AAA-BBB:f.env",
            "--allow-killswitch-cancel-all",
        ]))
        .unwrap() else {
            panic!("expected Run");
        };
        assert!(a1.allow_killswitch_cancel_all);
        assert!(!a1.cancel_all_on_shutdown_fallback);

        let CliAction::Run(a2) = parse_args(argv(&[
            "--dry-run",
            "--feed",
            "a:AAA-BBB:f.env",
            "--cancel-all-on-shutdown-fallback",
        ]))
        .unwrap() else {
            panic!("expected Run");
        };
        assert!(!a2.allow_killswitch_cancel_all);
        assert!(a2.cancel_all_on_shutdown_fallback);

        // --live-micro requires --confirm-post-only-verified and --post-only-instruction.
        assert!(matches!(
            parse_args(argv(&["--live-micro", "--feed", "a:AAA-BBB:f.env"])),
            Err(CliError::MissingSafetyFlag("--confirm-post-only-verified"))
        ));
        assert!(matches!(
            parse_args(argv(&[
                "--live-micro",
                "--confirm-post-only-verified",
                "--feed",
                "a:AAA-BBB:f.env",
            ])),
            Err(CliError::MissingPostOnlyInstruction)
        ));
        assert!(matches!(
            parse_args(argv(&[
                "--live-micro",
                "--confirm-post-only-verified",
                "--post-only-instruction",
                "post_only",
                "--requote-mode",
                "replace",
                "--feed",
                "a:AAA-BBB:f.env",
            ])),
            Err(CliError::MissingSafetyFlag("--confirm-replace-verified"))
        ));
    }

    #[test]
    fn config_file_is_overridden_by_cli_flags_regardless_of_order() {
        let id = NEXT_TMP_ID.fetch_add(1, Ordering::Relaxed);
        let cfg_path =
            std::env::temp_dir().join(format!("engine_cli_cfg_{}_{}.json", std::process::id(), id));
        fs::write(
            &cfg_path,
            r#"{
                "wal_sync_mode": "flush",
                "wal_sync_interval_ms": 500,
                "min_free_mib": 1024,
                "post_only_instruction": "from_cfg",
                "client_connect_timeout_ms": 1500,
                "client_request_timeout_ms": 3000
            }"#,
        )
        .unwrap();

        let CliAction::Run(parsed) = parse_args(argv(&[
            "--live-micro",
            "--post-only-instruction",
            "from_cli",
            "--wal-sync-mode",
            "periodic_fsync",
            "--wal-sync-interval-ms",
            "200",
            "--config",
            cfg_path.to_str().unwrap(),
            "--feed",
            "a:AAA-BBB:a.env",
            "--sensor-feed",
            "s:CCC-BBB:s.env",
            "--price-step-override",
            "AAA-BBB:0.01",
            "--duration-secs",
            "60",
            "--max-disk-bytes",
            "100000",
            "--min-free-mib",
            "512",
            "--startup-orphan-policy",
            "cancel",
            "--confirm-post-only-verified",
            "--confirm-price-step-verified",
            "--client-connect-timeout-ms",
            "1000",
            "--client-request-timeout-ms",
            "2500",
            "--ack-quarantine",
            "a:AAA-BBB",
            "--ack-kill-switch",
        ]))
        .unwrap() else {
            let _ = fs::remove_file(&cfg_path);
            panic!("expected Run");
        };
        let _ = fs::remove_file(&cfg_path);

        assert_eq!(parsed.mode, EngineMode::LiveMicro);
        assert_eq!(
            parsed.engine.post_only_instruction.as_deref(),
            Some("from_cli")
        );
        assert_eq!(parsed.engine.wal_sync_mode, WalSyncMode::PeriodicFsync);
        assert_eq!(parsed.engine.wal_sync_interval_ms, 200);
        assert_eq!(parsed.engine.min_free_mib, 512);
        assert_eq!(parsed.engine.max_disk_bytes, 100_000);
        assert_eq!(
            parsed.engine.startup_orphan_policy,
            StartupOrphanPolicy::Cancel
        );
        assert_eq!(parsed.engine.client_connect_timeout_ms, 1000);
        assert_eq!(parsed.engine.client_request_timeout_ms, 2500);
        assert_eq!(
            parsed
                .engine
                .price_step_overrides
                .get(&TradingPair::parse("AAA-BBB").unwrap()),
            Some(&FixedDecimal::parse("0.01").unwrap())
        );
        assert_eq!(parsed.quoting_feeds.len(), 1);
        assert_eq!(parsed.sensor_feeds.len(), 1);
        assert!(parsed.sensor_feeds[0].sensor_only);
        assert!(parsed.confirm_price_step_verified);
        assert!(parsed.ack_kill_switch);
    }

    #[test]
    fn nit2_ack_quarantine_resolution_is_strict_and_fail_closed() {
        let p_a = TradingPair::parse("AAA-BBB").unwrap();
        let p_b = TradingPair::parse("CCC-BBB").unwrap();
        let p_s = TradingPair::parse("SSS-BBB").unwrap();

        let quoting = vec![
            rf("label_a", "AAA-BBB", SA_1),
            rf("label_b", "CCC-BBB", SA_2),
        ];
        let sensors = vec![rf("sensor_1", "SSS-BBB", SA_SENSOR)];

        // 1. Reject <LABEL_A>:<SYMBOL_OF_B> (no fallback to label_b!).
        let err_mismatch = resolve_ack_quarantine(
            &[AckQuarantineSelector::parse("label_a:CCC-BBB").unwrap()],
            false,
            &quoting,
            &sensors,
        )
        .unwrap_err();
        assert!(matches!(
            err_mismatch,
            CliError::AckFeedSymbolMismatch { label, .. } if label == "label_a"
        ));

        // 2. Reject <UNKNOWN_LABEL>:<SYMBOL>.
        let err_unknown = resolve_ack_quarantine(
            &[AckQuarantineSelector::parse("unknown_lbl:AAA-BBB").unwrap()],
            false,
            &quoting,
            &sensors,
        )
        .unwrap_err();
        assert!(matches!(err_unknown, CliError::AckUnknownFeedLabel(_)));

        // 3. Reject <SENSOR_LABEL>:<SYMBOL> and <SENSOR_LABEL>:ALL.
        assert!(matches!(
            resolve_ack_quarantine(
                &[AckQuarantineSelector::parse("sensor_1:SSS-BBB").unwrap()],
                false,
                &quoting,
                &sensors,
            ),
            Err(CliError::AckTargetsSensorFeed(_))
        ));
        assert!(matches!(
            resolve_ack_quarantine(
                &[AckQuarantineSelector::parse("sensor_1:ALL").unwrap()],
                false,
                &quoting,
                &sensors,
            ),
            Err(CliError::AckTargetsSensorFeed(_))
        ));

        // 4. Reject unknown <SYMBOL>.
        assert!(matches!(
            resolve_ack_quarantine(
                &[AckQuarantineSelector::parse("ZZZ-BBB").unwrap()],
                false,
                &quoting,
                &sensors,
            ),
            Err(CliError::AckUnknownSymbol(_))
        ));

        // 5. Reject ambiguous <SYMBOL> across 2 distinct sub-accounts.
        let ambiguous_quoting = vec![
            rf("label_a", "AAA-BBB", SA_1),
            rf("label_b", "AAA-BBB", SA_2),
        ];
        assert!(matches!(
            resolve_ack_quarantine(
                &[AckQuarantineSelector::parse("AAA-BBB").unwrap()],
                false,
                &ambiguous_quoting,
                &sensors,
            ),
            Err(CliError::AckAmbiguousSymbol {
                sub_account_count: 2,
                ..
            })
        ));

        // 6. Pair ack MUST NOT clear SubAccount or GlobalKillSwitch.
        let pair_plan = resolve_ack_quarantine(
            &[AckQuarantineSelector::parse("label_a:AAA-BBB").unwrap()],
            false,
            &quoting,
            &sensors,
        )
        .unwrap();
        assert!(pair_plan.allows_clearing(&LatchScope::Pair {
            sub_account_id: SA_1.to_string(),
            symbol: p_a.clone(),
        }));
        assert!(!pair_plan.allows_clearing(&LatchScope::SubAccount {
            sub_account_id: SA_1.to_string(),
        }));
        assert!(!pair_plan.allows_clearing(&LatchScope::Pair {
            sub_account_id: SA_2.to_string(),
            symbol: p_b.clone(),
        }));
        assert!(!pair_plan.allows_clearing(&LatchScope::GlobalKillSwitch));

        // 7. <SYMBOL> unambiguous resolves to Pair only (never SubAccount).
        let sym_plan = resolve_ack_quarantine(
            &[AckQuarantineSelector::parse("AAA-BBB").unwrap()],
            false,
            &quoting,
            &sensors,
        )
        .unwrap();
        assert!(sym_plan.allows_clearing(&LatchScope::Pair {
            sub_account_id: SA_1.to_string(),
            symbol: p_a.clone(),
        }));
        assert!(!sym_plan.allows_clearing(&LatchScope::SubAccount {
            sub_account_id: SA_1.to_string(),
        }));

        // 8. <FEED_LABEL>:ALL clears Pair & SubAccount of that sub-account only, never GlobalKillSwitch.
        let feed_all_plan = resolve_ack_quarantine(
            &[AckQuarantineSelector::parse("label_a:ALL").unwrap()],
            false,
            &quoting,
            &sensors,
        )
        .unwrap();
        assert!(feed_all_plan.allows_clearing(&LatchScope::Pair {
            sub_account_id: SA_1.to_string(),
            symbol: p_a.clone(),
        }));
        assert!(feed_all_plan.allows_clearing(&LatchScope::SubAccount {
            sub_account_id: SA_1.to_string(),
        }));
        assert!(!feed_all_plan.allows_clearing(&LatchScope::SubAccount {
            sub_account_id: SA_2.to_string(),
        }));
        assert!(!feed_all_plan.allows_clearing(&LatchScope::GlobalKillSwitch));

        // 9. ALL clears all loaded quoting sub-accounts, NEVER GlobalKillSwitch.
        let all_plan = resolve_ack_quarantine(
            &[AckQuarantineSelector::parse("ALL").unwrap()],
            false,
            &quoting,
            &sensors,
        )
        .unwrap();
        assert!(all_plan.allows_clearing(&LatchScope::SubAccount {
            sub_account_id: SA_1.to_string(),
        }));
        assert!(all_plan.allows_clearing(&LatchScope::SubAccount {
            sub_account_id: SA_2.to_string(),
        }));
        assert!(all_plan.allows_clearing(&LatchScope::Pair {
            sub_account_id: SA_2.to_string(),
            symbol: p_b,
        }));
        assert!(!all_plan.allows_clearing(&LatchScope::GlobalKillSwitch));

        // Sensor symbol must not be resolved via bare <SYMBOL> either.
        assert!(matches!(
            resolve_ack_quarantine(
                &[AckQuarantineSelector::Symbol(p_s)],
                false,
                &quoting,
                &sensors,
            ),
            Err(CliError::AckUnknownSymbol(_))
        ));
    }

    #[test]
    fn rejects_invalid_ack_selectors_and_unknown_config_fields() {
        for bad in ["", " ", "a:b:AAA-BBB", ":AAA-BBB", "label:", "bad symbol"] {
            assert!(
                AckQuarantineSelector::parse(bad).is_err(),
                "expected rejection for selector {bad:?}"
            );
        }

        let id = NEXT_TMP_ID.fetch_add(1, Ordering::Relaxed);
        let cfg_path = std::env::temp_dir().join(format!(
            "engine_cli_bad_cfg_{}_{}.json",
            std::process::id(),
            id
        ));
        fs::write(&cfg_path, r#"{"unknown_field": 123}"#).unwrap();
        let res = parse_args(argv(&[
            "--replay",
            "--config",
            cfg_path.to_str().unwrap(),
            "--feed",
            "a:AAA-BBB:a.env",
        ]));
        let _ = fs::remove_file(&cfg_path);
        assert!(matches!(res, Err(CliError::ConfigParseFailed(_))));
    }

    #[test]
    fn usage_text_control_chars_and_duplicate_price_step_override_are_enforced() {
        let help = usage_text();
        assert!(help.contains("--requote-mode <MODE>"));
        assert!(!help.contains("--requote-mode=replace"));
        assert!(help.contains("--requote-mode replace"));

        for bad_instr in [
            "",
            "post only",
            "post\tonly",
            "post\x07only",
            "post\x00only",
        ] {
            assert_eq!(
                parse_args(argv(&[
                    "--dry-run",
                    "--feed",
                    "a:AAA-BBB:a.env",
                    "--post-only-instruction",
                    bad_instr,
                ]))
                .unwrap_err(),
                CliError::InvalidPostOnlyInstruction,
                "expected rejection for instruction {bad_instr:?}"
            );
        }

        let err = parse_args(argv(&[
            "--dry-run",
            "--feed",
            "a:AAA-BBB:a.env",
            "--price-step-override",
            "AAA-BBB:0.01",
            "--price-step-override",
            "AAA-BBB:0.02",
        ]))
        .unwrap_err();
        assert_eq!(
            err,
            CliError::DuplicatePriceStepOverride(TradingPair::parse("AAA-BBB").unwrap())
        );

        // Overriding a --config entry once on the CLI remains allowed.
        let id = NEXT_TMP_ID.fetch_add(1, Ordering::Relaxed);
        let cfg_path = std::env::temp_dir().join(format!(
            "engine_cli_step_override_{}_{}.json",
            std::process::id(),
            id
        ));
        fs::write(&cfg_path, r#"{"price_step_overrides":{"AAA-BBB":"0.05"}}"#).unwrap();
        let CliAction::Run(parsed) = parse_args(argv(&[
            "--dry-run",
            "--config",
            cfg_path.to_str().unwrap(),
            "--feed",
            "a:AAA-BBB:a.env",
            "--price-step-override",
            "AAA-BBB:0.01",
        ]))
        .unwrap() else {
            let _ = fs::remove_file(&cfg_path);
            panic!("expected Run");
        };
        let _ = fs::remove_file(&cfg_path);
        assert_eq!(
            parsed
                .engine
                .price_step_overrides
                .get(&TradingPair::parse("AAA-BBB").unwrap()),
            Some(&FixedDecimal::parse("0.01").unwrap())
        );
    }
}
