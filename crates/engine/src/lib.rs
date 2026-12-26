#![forbid(unsafe_code)]

//! Bibliothèque et runtime du moteur d'exécution Phase 2 (`Lots 4D + 4E`).
//!
//! Fournit le chargeur `.env` strict unique (`sa_<32 hex>`), l'adaptateur lecture seule
//! `RawPrivateTradesAdapter` (`GET /1.0/trades/private/{symbol}`), les ports structurels
//! `OrderSink` / `MarketReadPort`, le WAL durable découplé avec verrou `.exec.lock`,
//! la relecture streaming `exec-*.ndjson`, le bootstrap streaming Phase 1, le parseur CLI
//! avec résolution stricte **Nit 2** de `--ack-quarantine`, ainsi que l'acteur par sub-account,
//! la séquence séquentielle de démarrage `1..7` et l'orchestration runtime / arrêt propre vérifié.
//!
//! Zéro dépendance vers `observer` ou `diagnostics` ; zéro `unsafe` ; zéro panic hors tests.

pub mod actor;
pub mod bootstrap;
pub mod cli;
pub mod env_loader;
pub mod raw_private_trades;
pub mod replay_scan;
pub mod runtime;
pub mod sink;
pub mod startup;
pub mod wal;

pub use actor::{
    ACTOR_CANCEL_CHANNEL_CAPACITY, ACTOR_ORDER_CHANNEL_CAPACITY, ActorCancelOutcome,
    ActorFaultNotice, ActorOrderOutcome, BalanceSnapshot, CANONICAL_PAGE_LIMIT, CancelCommand,
    CandidateTarget, CurrencyBalance, ORDER_LOOKUP_404_MAX_RETRIES,
    ORDER_LOOKUP_404_RETRY_DELAY_MS, OrderCommand, PaginatedOrders, PaginatedPrivateTrades,
    ParsedVenueOrder, PrivateTradesPollFailure, ReplacedV1Record, ReplacedV1Tracker,
    RuntimeReadError, SingleFlightResult, SubAccountActor, SubAccountActorHandle,
    SubAccountMetrics, SubAccountRuntime, attribute_private_trade_trimmed,
    build_trimmed_attribution_candidates, handle_private_trades_error, parse_balances_json,
    parse_order_book_levels, parse_venue_order, revx_error_to_mutator_class,
    run_private_trades_tracker_poll, sink_error_to_mutator_class,
};
pub use bootstrap::{
    BOOTSTRAP_TRADE_SIDE_KNOWN, BOOTSTRAP_TRADE_SIDE_SELL, BOOTSTRAP_VENUE_TS_ABSENT,
    BootstrapData, BootstrapFallbackReason, BootstrapOutcome, BootstrapTradeSample,
};
pub use cli::{
    AckQuarantineSelector, CliAction, CliError, DEFAULT_OUT_DIR, EngineCliArgs, FeedSpec,
    ResolvedAckPlan, ResolvedFeed, parse_args, parse_env_args, resolve_ack_quarantine, usage_text,
};
pub use env_loader::{
    DEFAULT_BASE_URL, EnvLoadError, SUB_ACCOUNT_DOMAIN_SEP, SubAccountCredentials, SubAccountId,
    load_strict_env,
};
pub use raw_private_trades::{
    DEFAULT_RETRY_AFTER_MS, MAX_PRIVATE_TRADE_RANGE_MS, PrivateTradesErrorClass,
    RawPrivateTradesAdapter, RawPrivateTradesError, RawPrivateTradesResponse, parse_retry_after_ms,
};
pub use replay_scan::{ReplayScanError, ReplayedState, scan_exec_dir};
pub use runtime::{
    EngineRunSummary, RuntimeError, SharedRoleSnapshot, run_engine, run_verified_shutdown,
    summarize_latencies_us,
};
pub use sink::{
    DryRunOrderSink, MarketReadPort, OrderSink, ReplayOrderSink, SinkError, SinkOutcome,
    VerifiedPlaceOrder, VerifiedReplaceOrder, validate_post_only_instruction,
};
pub use startup::{
    EpochClockMs, StartedFeed, StartupContext, StartupError, StartupOptions, build_client_config,
    run_startup,
};
pub use wal::{
    EXEC_LOCK_FILENAME, ExecLockGuard, MAX_SESSION_NONCE, MIN_SESSION_NONCE,
    WAL_CTRL_CHANNEL_CAPACITY, WAL_DATA_CHANNEL_CAPACITY, WAL_FLUSH_INTERVAL_MS,
    WAL_FLUSH_LINE_THRESHOLD, WalConfig, WalError, WalEvent, WalHandles, WalOutcome,
    check_prestart_disk, exec_bucket_filename, format_session_id, spawn_wal_writer,
};
