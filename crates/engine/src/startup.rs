//! Séquence de démarrage séquentielle stricte `1..7` (`--live-micro`) et sous-ensembles
//! lecture seule / hors-ligne (`--dry-run` / `--replay`).
//!
//! Conforme à `REQ-EXE-002`, `REQ-EXE-003..004`, `REQ-EXE-007`, `REQ-RSK-004`, `REQ-ROL-010`,
//! `REQ-OPS2-006`, `ARCHITECTURE_PHASE2.md` §4.3 & §5 Nit 1–2 & Nit 4.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use domain::{PairRules, TradingPair};
use engine_core::{
    ConfigError, EngineMode, ExecFeedMetadata, ExecutionRecord, LatchScope, PairKey,
    QuarantineReason, QuotingFeedDescriptor, RoleAllocator, StartupOrphanPolicy,
};
use revx_client::ClientConfig;
use support::pairs_parser::parse_pair_rules;
use support::redact::redact_error;
use support::time::{ClockOrigin, current_epoch_ms};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::actor::{CurrencyBalance, ParsedVenueOrder, RuntimeReadError, SubAccountRuntime};
use crate::bootstrap::{BootstrapFallbackReason, BootstrapOutcome, load_bootstrap_dir};
use crate::cli::{CliError, EngineCliArgs, ResolvedAckPlan, ResolvedFeed, resolve_ack_quarantine};
use crate::env_loader::{EnvLoadError, SubAccountCredentials, SubAccountId, load_strict_env};
use crate::raw_private_trades::RawPrivateTradesAdapter;
use crate::replay_scan::{ReplayScanError, ReplayedState, scan_exec_dir};
use crate::sink::{LiveOrderSink, MarketReadPort};
use crate::wal::{
    ExecLockGuard, MAX_SESSION_NONCE, MIN_SESSION_NONCE, WalConfig, WalError, WalEvent, WalHandles,
    WalOutcome, check_prestart_disk, format_session_id, spawn_wal_writer,
};

/// Horloge epoch injectable en millisecondes (tests déterministes `NtpJump`).
pub type EpochClockMs = Arc<dyn Fn() -> u64 + Send + Sync>;

/// Retourne l'horodatage epoch en ms via l'horloge injectable ou `support::time::current_epoch_ms()`.
#[inline]
pub(crate) fn now_epoch_ms(clock: &Option<EpochClockMs>) -> u64 {
    clock.as_ref().map_or_else(current_epoch_ms, |f| f())
}

/// Options complémentaires de démarrage (ex. activation de `RawPrivateTradesAdapter` post-Gate D0b
/// ou horloge epoch injectable pour les tests déterministes `NtpJump`).
#[derive(Clone, Default)]
pub struct StartupOptions {
    pub use_raw_private_trades: bool,
    pub epoch_clock_ms: Option<EpochClockMs>,
}

impl fmt::Debug for StartupOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StartupOptions")
            .field("use_raw_private_trades", &self.use_raw_private_trades)
            .field("epoch_clock_ms", &self.epoch_clock_ms.is_some())
            .finish()
    }
}

/// Flux initialisé avec règles de venue vérifiées et orphelins éventuels détectés à l'étape 5.
#[derive(Debug, Clone)]
pub struct StartedFeed {
    pub label: String,
    pub symbol: TradingPair,
    pub sub_account_id: Option<SubAccountId>,
    pub sensor_only: bool,
    pub pair_rules: Option<PairRules>,
    pub startup_orphans: Vec<ParsedVenueOrder>,
    pub mono_pair_verified: bool,
}

/// État complet produit par une exécution réussie de la séquence de démarrage `1..7`.
pub struct StartupContext {
    pub args: EngineCliArgs,
    pub lock_guard: ExecLockGuard,
    pub origin: ClockOrigin,
    pub started_epoch_ms: u64,
    pub session_id: String,
    pub wal: WalHandles,
    pub disk_limit_rx: watch::Receiver<bool>,
    pub wal_handle: JoinHandle<WalOutcome>,
    pub replayed: ReplayedState,
    pub ack_plan: ResolvedAckPlan,
    pub sub_accounts: BTreeMap<SubAccountId, Arc<SubAccountRuntime>>,
    pub live_sinks: BTreeMap<SubAccountId, Arc<LiveOrderSink>>,
    pub feeds: Vec<StartedFeed>,
    pub baseline_balances: BTreeMap<SubAccountId, (u64, u64, BTreeMap<String, CurrencyBalance>)>,
    pub role_allocator: RoleAllocator,
    pub bootstrap: BootstrapOutcome,
    pub newly_latched_startup_orphans: Vec<LatchScope>,
    pub cleared_latches: Vec<LatchScope>,
    pub orphan_quarantined_pairs: BTreeSet<PairKey>,
    pub epoch_clock_ms: Option<EpochClockMs>,
}

/// Erreurs bloquantes de la séquence de démarrage (messages expurgés sans secret ni chemin `.env`/`.pem`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StartupError {
    LockOrWal(WalError),
    Cli(CliError),
    Config(ConfigError),
    Env(EnvLoadError),
    ConflictingBaseUrlForSubAccount(SubAccountId),
    TooManyPairs {
        unique_symbols: usize,
        max_pairs: usize,
    },
    MissingReplayDir,
    ReplayScan(ReplayScanError),
    GlobalKillSwitchActive,
    ClientBuildFailed(String),
    RawAdapterBuildFailed,
    PairsFetchFailed {
        sub_account_id: SubAccountId,
        detail_redacted: String,
    },
    PairRulesParseFailed {
        symbol: TradingPair,
        detail: String,
    },
    UnverifiedPriceStepFallback {
        symbol: TradingPair,
    },
    BalancesCheckFailed(RuntimeReadError),
    ActiveOrdersCheckFailed {
        symbol: TradingPair,
        error: RuntimeReadError,
    },
    ActiveOrdersPaginationTruncated {
        symbol: TradingPair,
    },
    OrphanCancelIncomplete {
        remaining_count: usize,
        truncated: bool,
        fatal: bool,
        verify_error_redacted: Option<String>,
    },
    SessionNonceExhausted,
}

impl fmt::Display for StartupError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::LockOrWal(e) => write!(f, "startup step 1/WAL error: {e}"),
            Self::Cli(e) => write!(f, "startup step 2 CLI error: {e}"),
            Self::Config(e) => write!(f, "startup step 2 config error: {e}"),
            Self::Env(e) => write!(f, "startup step 2 env error: {e}"),
            Self::ConflictingBaseUrlForSubAccount(sa) => write!(
                f,
                "conflicting REVX_BASE_URL across feeds sharing sub_account_id {sa}"
            ),
            Self::TooManyPairs {
                unique_symbols,
                max_pairs,
            } => write!(
                f,
                "total unique symbols ({unique_symbols}) exceeds cfg.max_pairs ({max_pairs})"
            ),
            Self::MissingReplayDir => {
                f.write_str("--bootstrap-dir <PATH> is required in --replay mode")
            }
            Self::ReplayScan(e) => write!(f, "startup step 3 replay_scan failed: {e}"),
            Self::GlobalKillSwitchActive => f.write_str(
                "GlobalKillSwitch sticky latch is active; refusing --live-micro startup without --ack-kill-switch (0 exchange calls, 0 StickyLatchCleared)",
            ),
            Self::ClientBuildFailed(msg) => write!(f, "failed to initialize revx client: {msg}"),
            Self::RawAdapterBuildFailed => {
                f.write_str("failed to initialize RawPrivateTradesAdapter")
            }
            Self::PairsFetchFailed {
                sub_account_id,
                detail_redacted,
            } => write!(
                f,
                "pairs() check failed for {sub_account_id}: {detail_redacted}"
            ),
            Self::PairRulesParseFailed { symbol, detail } => {
                write!(f, "failed to parse PairRules for {symbol}: {detail}")
            }
            Self::UnverifiedPriceStepFallback { symbol } => write!(
                f,
                "pair {symbol} has price_step_fallback=true without --price-step-override or --confirm-price-step-verified"
            ),
            Self::BalancesCheckFailed(e) => write!(f, "balances() startup check failed: {e}"),
            Self::ActiveOrdersCheckFailed { symbol, error } => {
                write!(f, "active_orders() check failed for {symbol}: {error}")
            }
            Self::ActiveOrdersPaginationTruncated { symbol } => {
                write!(f, "active_orders() pagination truncated for {symbol}")
            }
            Self::OrphanCancelIncomplete {
                remaining_count,
                truncated,
                fatal,
                verify_error_redacted,
            } => write!(
                f,
                "startup orphan cancel incomplete (remaining={remaining_count}, truncated={truncated}, fatal={fatal}, verify_error={verify_error_redacted:?})"
            ),
            Self::SessionNonceExhausted => {
                f.write_str("session nonce exhausted within current millisecond (1..=9999)")
            }
        }
    }
}

impl std::error::Error for StartupError {}

/// Choisit un `session_id` unique (nonce `1..=9999`) non présent dans `out_dir`.
fn allocate_session_id(out_dir: &std::path::Path, epoch_ms: u64) -> Result<String, StartupError> {
    let pid = std::process::id();
    for nonce in MIN_SESSION_NONCE..=MAX_SESSION_NONCE {
        let candidate = format_session_id(epoch_ms, pid, nonce).map_err(StartupError::LockOrWal)?;
        if !out_dir.join(&candidate).exists() {
            return Ok(candidate);
        }
    }
    Err(StartupError::SessionNonceExhausted)
}

/// Construit le `ClientConfig` conforme à `REQ-RSK-005` (`tcp_nodelay = true`).
pub fn build_client_config(args: &EngineCliArgs) -> ClientConfig {
    ClientConfig {
        connect_timeout: Duration::from_millis(args.engine.client_connect_timeout_ms),
        request_timeout: Duration::from_millis(args.engine.client_request_timeout_ms),
        tcp_nodelay: true,
        ..Default::default()
    }
}

/// Exécute la séquence séquentielle stricte `1..7` en `--live-micro` et le sous-ensemble adapté
/// en `--dry-run` / `--replay`.
pub async fn run_startup(
    args: EngineCliArgs,
    options: StartupOptions,
) -> Result<StartupContext, StartupError> {
    let origin = ClockOrigin::now();
    let started_epoch_ms = now_epoch_ms(&options.epoch_clock_ms);

    // -----------------------------------------------------------------------
    // Étape 1 : Acquisition non bloquante `.exec.lock` + garde disque `df -Pk`.
    // Échec -> sortie non-zéro immédiate (zéro relecture, zéro réseau).
    // -----------------------------------------------------------------------
    let lock_guard = ExecLockGuard::acquire(&args.out_dir).map_err(StartupError::LockOrWal)?;
    check_prestart_disk(&args.out_dir, args.engine.min_free_mib)
        .map_err(StartupError::LockOrWal)?;

    // -----------------------------------------------------------------------
    // Étape 2 : Validation config `30/30` invariants §8.3, verrous sécurité CLI,
    // chargement strict `.env`/PEM, dérivation `sub_account_id`, garde `<= cfg.max_pairs`
    // (vigilance Lot 4D Nit 2 avant bootstrap/rings) et résolution univoque Nit 2.
    // -----------------------------------------------------------------------
    args.engine
        .validate_config_invariants(&[])
        .map_err(StartupError::Config)?;
    args.validate_live_safety_flags()
        .map_err(StartupError::Cli)?;

    let mut all_unique_symbols: BTreeSet<TradingPair> = BTreeSet::new();
    for spec in args.quoting_feeds.iter().chain(args.sensor_feeds.iter()) {
        all_unique_symbols.insert(spec.symbol.clone());
    }
    if all_unique_symbols.len() > args.engine.max_pairs {
        return Err(StartupError::TooManyPairs {
            unique_symbols: all_unique_symbols.len(),
            max_pairs: args.engine.max_pairs,
        });
    }

    if args.mode == EngineMode::Replay {
        if args.bootstrap_dir.is_none() {
            return Err(StartupError::MissingReplayDir);
        }
        // Valider l'homogénéité de devise `quote` (invariant (29)) même sans `.env`.
        if let Some((first, rest)) = args.quoting_feeds.split_first() {
            let expected_quote = first.symbol.quote();
            for feed in rest {
                if feed.symbol.quote() != expected_quote {
                    return Err(StartupError::Config(ConfigError::InvariantViolation {
                        id: 29,
                        detail: format!(
                            "heterogeneous quote currencies: '{}' vs '{}'",
                            expected_quote,
                            feed.symbol.quote()
                        ),
                    }));
                }
            }
        }
        let session_id = allocate_session_id(&args.out_dir, started_epoch_ms)?;
        let (wal, disk_limit_rx, wal_handle) = spawn_wal_writer(WalConfig {
            out_dir: args.out_dir.clone(),
            session_id: session_id.clone(),
            max_disk_bytes: args.engine.max_disk_bytes,
            wal_sync_mode: args.engine.wal_sync_mode,
            wal_sync_interval_ms: args.engine.wal_sync_interval_ms,
            is_replay: true,
        })
        .map_err(StartupError::LockOrWal)?;

        let mut feeds = Vec::with_capacity(args.quoting_feeds.len() + args.sensor_feeds.len());
        let mut alloc_entries =
            Vec::with_capacity(args.quoting_feeds.len() + args.sensor_feeds.len());
        let mut start_feeds_meta =
            Vec::with_capacity(args.quoting_feeds.len() + args.sensor_feeds.len());
        for spec in args.quoting_feeds.iter().chain(args.sensor_feeds.iter()) {
            feeds.push(StartedFeed {
                label: spec.label.clone(),
                symbol: spec.symbol.clone(),
                sub_account_id: None,
                sensor_only: spec.sensor_only,
                pair_rules: None,
                startup_orphans: Vec::new(),
                mono_pair_verified: false,
            });
            alloc_entries.push((
                PairKey::new("", spec.symbol.clone()),
                Some(spec.label.clone()),
                spec.sensor_only,
            ));
            start_feeds_meta.push(ExecFeedMetadata {
                sub_account_id: None,
                feed_label: spec.label.clone(),
                symbol: spec.symbol.clone(),
                sensor_only: spec.sensor_only,
            });
        }
        let role_allocator = RoleAllocator::new(alloc_entries);
        if let Err(err) =
            emit_engine_start(&wal, &origin, started_epoch_ms, &args, start_feeds_meta).await
        {
            let _ = wal.finish(None).await;
            let _ = wal_handle.await;
            return Err(err);
        }

        return Ok(StartupContext {
            args,
            lock_guard,
            origin,
            started_epoch_ms,
            session_id,
            wal,
            disk_limit_rx,
            wal_handle,
            replayed: ReplayedState::default(),
            ack_plan: ResolvedAckPlan::default(),
            sub_accounts: BTreeMap::new(),
            live_sinks: BTreeMap::new(),
            feeds,
            baseline_balances: BTreeMap::new(),
            role_allocator,
            bootstrap: BootstrapOutcome::ColdFallback {
                reason: BootstrapFallbackReason::EmptyWindow,
            },
            newly_latched_startup_orphans: Vec::new(),
            cleared_latches: Vec::new(),
            orphan_quarantined_pairs: BTreeSet::new(),
            epoch_clock_ms: options.epoch_clock_ms,
        });
    }

    // Modes LiveMicro et DryRun : chargement `.env`/PEM strict unique.
    let mut creds_by_sa: BTreeMap<SubAccountId, SubAccountCredentials> = BTreeMap::new();
    let mut resolved_quoting: Vec<ResolvedFeed> = Vec::with_capacity(args.quoting_feeds.len());
    let mut resolved_sensor: Vec<ResolvedFeed> = Vec::with_capacity(args.sensor_feeds.len());
    let mut quoting_descriptors: Vec<QuotingFeedDescriptor> =
        Vec::with_capacity(args.quoting_feeds.len());
    let mut all_feed_counts: BTreeMap<SubAccountId, usize> = BTreeMap::new();
    let mut quoting_feed_counts: BTreeMap<SubAccountId, usize> = BTreeMap::new();

    for spec in args.quoting_feeds.iter().chain(args.sensor_feeds.iter()) {
        let creds = load_strict_env(&spec.env_file).map_err(StartupError::Env)?;
        let sa_id = creds.sub_account_id().clone();
        if let Some(existing) = creds_by_sa.get(&sa_id) {
            if existing.base_url() != creds.base_url() {
                return Err(StartupError::ConflictingBaseUrlForSubAccount(sa_id));
            }
        } else {
            creds_by_sa.insert(sa_id.clone(), creds);
        }

        *all_feed_counts.entry(sa_id.clone()).or_insert(0) += 1;
        let rf = ResolvedFeed {
            label: spec.label.clone(),
            symbol: spec.symbol.clone(),
            sub_account_id: sa_id.clone(),
        };
        if spec.sensor_only {
            resolved_sensor.push(rf);
        } else {
            *quoting_feed_counts.entry(sa_id.clone()).or_insert(0) += 1;
            quoting_descriptors.push(QuotingFeedDescriptor {
                sub_account_id: sa_id.to_string(),
                symbol: spec.symbol.clone(),
            });
            resolved_quoting.push(rf);
        }
    }

    // Validation complète 30/30 invariants §8.3 + drapeaux de sécurité permanents.
    args.validate_with_sub_accounts(&quoting_descriptors)
        .map_err(StartupError::Cli)?;

    // Résolution stricte Nit 2 de --ack-quarantine.
    let ack_plan = resolve_ack_quarantine(
        &args.ack_quarantine,
        args.ack_kill_switch,
        &resolved_quoting,
        &resolved_sensor,
    )
    .map_err(StartupError::Cli)?;

    // -----------------------------------------------------------------------
    // Étape 3 : Relecture streaming fail-closed `<out_dir>/**/exec-*.ndjson`.
    // Échec -> sortie non-zéro immédiate (zéro réseau).
    // -----------------------------------------------------------------------
    let replayed = scan_exec_dir(&args.out_dir).map_err(StartupError::ReplayScan)?;

    // -----------------------------------------------------------------------
    // Étape 4 : Blocage immédiat si `GlobalKillSwitch` actif sans `--ack-kill-switch`.
    // En `--live-micro` : zéro appel exchange, zéro `StickyLatchCleared`.
    // -----------------------------------------------------------------------
    if args.mode == EngineMode::LiveMicro
        && replayed.global_kill_switch_active()
        && !args.ack_kill_switch
    {
        return Err(StartupError::GlobalKillSwitchActive);
    }

    // -----------------------------------------------------------------------
    // Étape 5 : Contrôles structurels exchange strictement lecture seule :
    //   - `pairs()` + `price_step_fallback` vs override / `--confirm-price-step-verified`
    //   - `balances()` / auth + capture `baseline_base`/`baseline_quote`
    //   - `active_orders()` paginé par symbole
    // -----------------------------------------------------------------------
    let client_cfg = build_client_config(&args);
    let mut sub_accounts: BTreeMap<SubAccountId, Arc<SubAccountRuntime>> = BTreeMap::new();
    let mut live_sinks: BTreeMap<SubAccountId, Arc<LiveOrderSink>> = BTreeMap::new();

    for (sa_id, creds) in &creds_by_sa {
        let client = creds
            .build_revx_client(client_cfg)
            .map_err(|e| StartupError::ClientBuildFailed(redact_error(&e).message_redacted))?;
        let read_port = if options.use_raw_private_trades {
            let raw_adapter = RawPrivateTradesAdapter::from_credentials(creds, client_cfg)
                .map_err(|_| StartupError::RawAdapterBuildFailed)?;
            MarketReadPort::with_raw_private_trades(client.clone(), raw_adapter)
        } else {
            MarketReadPort::new(client.clone())
        };
        let mono_pair_verified = quoting_feed_counts.get(sa_id).copied().unwrap_or(0) == 1
            && all_feed_counts.get(sa_id).copied().unwrap_or(0) == 1;
        let next_seq = replayed.next_seq_for(sa_id);
        sub_accounts.insert(
            sa_id.clone(),
            Arc::new(SubAccountRuntime::new(
                sa_id.clone(),
                read_port,
                origin.clone(),
                &args.engine,
                next_seq,
                mono_pair_verified,
            )),
        );
        // LiveOrderSink instancié EXCLUSIVEMENT en Mode::LiveMicro (frontière structurelle).
        if args.mode == EngineMode::LiveMicro {
            live_sinks.insert(sa_id.clone(), Arc::new(LiveOrderSink::new(client)));
        }
    }

    // 5a. Cache `pairs()` par sub_account_id.
    let mut pairs_json_by_sa: BTreeMap<SubAccountId, serde_json::Value> = BTreeMap::new();
    for (sa_id, rt) in &sub_accounts {
        let raw_pairs = rt.read_port.pairs().await.map_err(|e| {
            let r = redact_error(&e);
            StartupError::PairsFetchFailed {
                sub_account_id: sa_id.clone(),
                detail_redacted: format!("{} (status={:?})", r.kind_label, r.http_status),
            }
        })?;
        pairs_json_by_sa.insert(sa_id.clone(), raw_pairs);
    }

    // 5b. `balances()` / auth + capture baseline.
    let mut baseline_balances: BTreeMap<
        SubAccountId,
        (u64, u64, BTreeMap<String, CurrencyBalance>),
    > = BTreeMap::new();
    for (sa_id, rt) in &sub_accounts {
        let t_send_mono_us = origin.mono_us();
        let t_send_epoch_ms = now_epoch_ms(&options.epoch_clock_ms);
        let raw_bal = rt
            .read_port
            .balances()
            .await
            .map_err(|e| StartupError::BalancesCheckFailed(RuntimeReadError::from_revx(&e)))?;
        let parsed = crate::actor::parse_balances_json(&raw_bal)
            .map_err(StartupError::BalancesCheckFailed)?;
        let snap = crate::actor::BalanceSnapshot {
            t_send_mono_us,
            t_send_epoch_ms,
            by_currency: parsed.clone(),
        };
        let _ = rt.try_accept_balance_snapshot(snap);
        baseline_balances.insert(sa_id.clone(), (t_send_epoch_ms, t_send_mono_us, parsed));
    }

    // 5c. Validation `PairRules` + `active_orders()` paginé par symbole.
    let mut started_feeds: Vec<StartedFeed> =
        Vec::with_capacity(resolved_quoting.len() + resolved_sensor.len());
    for rf in resolved_quoting.iter().chain(resolved_sensor.iter()) {
        let sensor_only = resolved_sensor
            .iter()
            .any(|s| s.label == rf.label && s.symbol == rf.symbol);
        let raw_pairs = pairs_json_by_sa
            .get(&rf.sub_account_id)
            .ok_or(StartupError::RawAdapterBuildFailed)?;
        let mut rules = parse_pair_rules(raw_pairs, &rf.symbol).map_err(|e| {
            StartupError::PairRulesParseFailed {
                symbol: rf.symbol.clone(),
                detail: e.to_string(),
            }
        })?;
        if let Some(&override_step) = args.engine.price_step_overrides.get(&rf.symbol) {
            rules.price_step = override_step;
            rules.price_step_fallback = false;
        } else if args.mode == EngineMode::LiveMicro
            && !sensor_only
            && rules.price_step_fallback
            && !args.confirm_price_step_verified
        {
            return Err(StartupError::UnverifiedPriceStepFallback {
                symbol: rf.symbol.clone(),
            });
        }

        let startup_orphans = if !sensor_only {
            let rt = sub_accounts
                .get(&rf.sub_account_id)
                .ok_or(StartupError::RawAdapterBuildFailed)?;
            let active = rt
                .fetch_active_orders_paginated(Some(&rf.symbol), args.engine.max_reconcile_pages)
                .await
                .map_err(|error| StartupError::ActiveOrdersCheckFailed {
                    symbol: rf.symbol.clone(),
                    error,
                })?;
            if active.truncated && args.mode == EngineMode::LiveMicro {
                return Err(StartupError::ActiveOrdersPaginationTruncated {
                    symbol: rf.symbol.clone(),
                });
            }
            active.orders
        } else {
            Vec::new()
        };

        let mono_pair_verified = quoting_feed_counts
            .get(&rf.sub_account_id)
            .copied()
            .unwrap_or(0)
            == 1
            && all_feed_counts
                .get(&rf.sub_account_id)
                .copied()
                .unwrap_or(0)
                == 1;

        started_feeds.push(StartedFeed {
            label: rf.label.clone(),
            symbol: rf.symbol.clone(),
            sub_account_id: Some(rf.sub_account_id.clone()),
            sensor_only,
            pair_rules: Some(rules),
            startup_orphans,
            mono_pair_verified,
        });
    }

    // Construire `RoleAllocator` avec tous les `--sensor-feed` épinglés `SensorOnly`.
    let alloc_entries: Vec<(PairKey, Option<String>, bool)> = started_feeds
        .iter()
        .filter_map(|f| {
            f.sub_account_id.as_ref().map(|sa| {
                (
                    PairKey::new(sa.to_string(), f.symbol.clone()),
                    Some(f.label.clone()),
                    f.sensor_only,
                )
            })
        })
        .collect();
    let mut role_allocator = RoleAllocator::new(alloc_entries);

    // Ouvrir le WAL uniquement après succès complet des étapes 1..5.
    let session_id = allocate_session_id(&args.out_dir, started_epoch_ms)?;
    let (wal, disk_limit_rx, wal_handle) = spawn_wal_writer(WalConfig {
        out_dir: args.out_dir.clone(),
        session_id: session_id.clone(),
        max_disk_bytes: args.engine.max_disk_bytes,
        wal_sync_mode: args.engine.wal_sync_mode,
        wal_sync_interval_ms: args.engine.wal_sync_interval_ms,
        is_replay: false,
    })
    .map_err(StartupError::LockOrWal)?;

    let mut newly_latched_startup_orphans = Vec::new();
    let mut orphan_quarantined_pairs = BTreeSet::new();
    let mut cleared_latches = Vec::new();

    if args.mode == EngineMode::LiveMicro {
        // Rejouer d'abord les latchs persistés à l'étape 3 dans `RoleAllocator`.
        replayed.apply_to_role_allocator(&mut role_allocator, origin.mono_us());

        // -------------------------------------------------------------------
        // Étape 6 : Application `startup_orphan_policy` (`quarantine` vs `cancel`).
        // -------------------------------------------------------------------
        match args.engine.startup_orphan_policy {
            StartupOrphanPolicy::Quarantine => {
                for feed in &started_feeds {
                    if feed.sensor_only || feed.startup_orphans.is_empty() {
                        continue;
                    }
                    let Some(ref sa_id) = feed.sub_account_id else {
                        continue;
                    };
                    let pk = PairKey::new(sa_id.to_string(), feed.symbol.clone());
                    let now_us = origin.mono_us();
                    let now_ms = now_epoch_ms(&options.epoch_clock_ms);
                    let action = role_allocator.escalate_quarantine(
                        &pk,
                        QuarantineReason::StartupOrphan,
                        now_us,
                    );
                    orphan_quarantined_pairs.insert(pk);
                    // ZÉRO DELETE émis en mode `quarantine`.
                    if action.newly_latched_sticky {
                        let scope = action.latch_scope.clone();
                        if let Err(wal_err) = wal
                            .write_sticky_latch(WalEvent {
                                mono_us: now_us,
                                epoch_ms: now_ms,
                                sub_account_id: Some(sa_id.to_string()),
                                feed_label: Some(feed.label.clone()),
                                record: ExecutionRecord::StickyLatchSet {
                                    scope: scope.clone(),
                                    reason: QuarantineReason::StartupOrphan.code().to_string(),
                                    ts_ms: now_ms,
                                },
                            })
                            .await
                        {
                            let _ = wal.finish(None).await;
                            let _ = wal_handle.await;
                            return Err(StartupError::LockOrWal(wal_err));
                        }
                        newly_latched_startup_orphans.push(scope);
                    }
                }
            }
            StartupOrphanPolicy::Cancel => {
                let mut orphans_by_sa: BTreeMap<SubAccountId, Vec<String>> = BTreeMap::new();
                for feed in &started_feeds {
                    if feed.sensor_only || feed.startup_orphans.is_empty() {
                        continue;
                    }
                    if let Some(ref sa_id) = feed.sub_account_id {
                        let list = orphans_by_sa.entry(sa_id.clone()).or_default();
                        for o in &feed.startup_orphans {
                            list.push(o.venue_order_id.clone());
                        }
                    }
                }
                let deadline = tokio::time::Instant::now()
                    + Duration::from_secs(args.engine.shutdown_cancel_timeout_secs);
                let mut any_fatal = false;
                let mut remaining_by_sa_after_cancel: BTreeMap<SubAccountId, usize> =
                    BTreeMap::new();
                for (sa_id, vids) in orphans_by_sa {
                    let (Some(rt), Some(sink)) = (sub_accounts.get(&sa_id), live_sinks.get(&sa_id))
                    else {
                        let _ = wal.finish(None).await;
                        let _ = wal_handle.await;
                        return Err(StartupError::RawAdapterBuildFailed);
                    };
                    let (_, rem, fatal) =
                        rt.cancel_orders_concurrent_arc(sink, vids, deadline).await;
                    any_fatal |= fatal;
                    remaining_by_sa_after_cancel.insert(sa_id, rem.len());
                }

                // Preuve d'absence paginée avant étape 7 (sans double-comptage de `remaining_total`).
                let mut any_truncated = false;
                let mut verify_remaining_total = 0usize;
                let mut verify_failed_sas: BTreeSet<SubAccountId> = BTreeSet::new();
                let mut verify_error_redacted: Option<String> = None;
                for feed in &mut started_feeds {
                    if feed.sensor_only {
                        continue;
                    }
                    let Some(ref sa_id) = feed.sub_account_id else {
                        continue;
                    };
                    let Some(rt) = sub_accounts.get(sa_id) else {
                        continue;
                    };
                    let verify = rt
                        .fetch_active_orders_paginated(
                            Some(&feed.symbol),
                            args.engine.max_reconcile_pages,
                        )
                        .await;
                    match verify {
                        Ok(res) => {
                            any_truncated |= res.truncated;
                            verify_remaining_total =
                                verify_remaining_total.saturating_add(res.orders.len());
                            feed.startup_orphans = res.orders;
                        }
                        Err(err) => {
                            any_fatal = true;
                            verify_failed_sas.insert(sa_id.clone());
                            if verify_error_redacted.is_none() {
                                verify_error_redacted = Some(format!("{err}"));
                            }
                        }
                    }
                }

                let mut remaining_total = verify_remaining_total;
                for sa_id in verify_failed_sas {
                    remaining_total = remaining_total.saturating_add(
                        remaining_by_sa_after_cancel
                            .get(&sa_id)
                            .copied()
                            .unwrap_or(0),
                    );
                }

                if any_fatal || any_truncated || remaining_total > 0 {
                    // Échec étape 6 -> arrêt sans jamais écrire StickyLatchCleared (étape 7).
                    let _ = wal.finish(None).await;
                    let _ = wal_handle.await;
                    return Err(StartupError::OrphanCancelIncomplete {
                        remaining_count: remaining_total,
                        truncated: any_truncated,
                        fatal: any_fatal,
                        verify_error_redacted,
                    });
                }
            }
        }

        // -------------------------------------------------------------------
        // Étape 7 : Uniquement après succès complet des étapes 1..6, écrire
        // `StickyLatchCleared` (`flush()+sync_data()` immédiat) pour les seuls
        // latchs reconstruits à l'étape 3 qui sont acquittés ET non restés
        // sticky à l'étape 6.
        // -------------------------------------------------------------------
        let mut eligible_to_clear: Vec<LatchScope> = Vec::new();
        for scope in &replayed.active_sticky_latches {
            if !ack_plan.allows_clearing(scope) {
                continue;
            }
            if let LatchScope::Pair {
                sub_account_id,
                symbol,
            } = scope
            {
                let pk = PairKey::new(sub_account_id.clone(), symbol.clone());
                if orphan_quarantined_pairs.contains(&pk) {
                    // Paire porteuse d'un orphelin en mode quarantine : zéro StickyLatchCleared.
                    continue;
                }
            }
            eligible_to_clear.push(scope.clone());
        }

        for scope in eligible_to_clear {
            let envelope_sa = match &scope {
                LatchScope::GlobalKillSwitch => None,
                LatchScope::SubAccount { sub_account_id }
                | LatchScope::Pair { sub_account_id, .. } => Some(sub_account_id.clone()),
            };
            let now_us = origin.mono_us();
            let now_ms = now_epoch_ms(&options.epoch_clock_ms);
            if let Err(wal_err) = wal
                .write_sticky_latch(WalEvent {
                    mono_us: now_us,
                    epoch_ms: now_ms,
                    sub_account_id: envelope_sa,
                    feed_label: None,
                    record: ExecutionRecord::StickyLatchCleared {
                        scope: scope.clone(),
                        ack_flag: ResolvedAckPlan::ack_flag_for(&scope).to_string(),
                        ts_ms: now_ms,
                    },
                })
                .await
            {
                let _ = wal.finish(None).await;
                let _ = wal_handle.await;
                return Err(StartupError::LockOrWal(wal_err));
            }
            role_allocator.apply_startup_sticky_ack(&scope);
            cleared_latches.push(scope);
        }
    }

    // Bootstrap optionnel (`ColdFallback` sûr, jamais bloquant).
    let bootstrap = match args.bootstrap_dir.as_deref() {
        Some(dir) => load_bootstrap_dir(dir, &args.engine, &all_unique_symbols, started_epoch_ms),
        None => BootstrapOutcome::ColdFallback {
            reason: BootstrapFallbackReason::DirMissingOrUnreadable,
        },
    };

    // Émettre `EngineStart` (`sub_account_id: None`, Nit 1).
    let start_feeds_meta: Vec<ExecFeedMetadata> = started_feeds
        .iter()
        .map(|f| ExecFeedMetadata {
            sub_account_id: f.sub_account_id.as_ref().map(|sa| sa.to_string()),
            feed_label: f.label.clone(),
            symbol: f.symbol.clone(),
            sensor_only: f.sensor_only,
        })
        .collect();
    if let Err(err) =
        emit_engine_start(&wal, &origin, started_epoch_ms, &args, start_feeds_meta).await
    {
        let _ = wal.finish(None).await;
        let _ = wal_handle.await;
        return Err(err);
    }

    Ok(StartupContext {
        args,
        lock_guard,
        origin,
        started_epoch_ms,
        session_id,
        wal,
        disk_limit_rx,
        wal_handle,
        replayed,
        ack_plan,
        sub_accounts,
        live_sinks,
        feeds: started_feeds,
        baseline_balances,
        role_allocator,
        bootstrap,
        newly_latched_startup_orphans,
        cleared_latches,
        orphan_quarantined_pairs,
        epoch_clock_ms: options.epoch_clock_ms,
    })
}

async fn emit_engine_start(
    wal: &WalHandles,
    origin: &ClockOrigin,
    started_epoch_ms: u64,
    args: &EngineCliArgs,
    feeds: Vec<ExecFeedMetadata>,
) -> Result<(), StartupError> {
    wal.send_control(WalEvent {
        mono_us: origin.mono_us(),
        epoch_ms: started_epoch_ms,
        sub_account_id: None,
        feed_label: None,
        record: ExecutionRecord::EngineStart {
            mode: args.mode,
            started_epoch_ms,
            wal_sync_mode: args.engine.wal_sync_mode,
            wal_sync_interval_ms: args.engine.wal_sync_interval_ms,
            requote_mode: args.engine.requote_mode,
            startup_orphan_policy: args.engine.startup_orphan_policy,
            post_only_instruction: args.engine.post_only_instruction.clone(),
            price_step_overrides: args.engine.price_step_overrides.clone(),
            max_disk_bytes: args.engine.max_disk_bytes,
            min_free_mib: args.engine.min_free_mib,
            feeds,
            config: Box::new(args.engine.clone()),
        },
    })
    .await
    .map_err(StartupError::LockOrWal)
}
