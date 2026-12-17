#![forbid(unsafe_code)]

//! Crate `observer` — collecteur multi-flux lecture seule vers NDJSON (`REQ-OBS-001`..`012`, `REQ-OPS-001`, `REQ-OPS-002`).

pub mod cli;
pub mod disk;
pub mod feed;
pub mod pairs_parser;
pub mod redact;
pub mod trades_dedup;
pub mod writer;

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::time::Duration;

use domain::{ErrorCountSummary, FeedMetadata, ObservationRecord, ShutdownReason, TradingPair};
use revx_client::Client;
use tokio::sync::{oneshot, watch};
use tokio::task::JoinHandle;

use crate::cli::ObserverConfig;
use crate::feed::{
    AtomicErrorCounts, FeedRuntime, ObserverShared, fetch_initial_pair_rules, run_health_worker,
    run_master_ticker, run_order_book_worker, run_trades_worker, sleep_until_shutdown,
};
use crate::writer::{
    ClockOrigin, WriterCommand, WriterOutcome, current_epoch_ms, generate_session_id, spawn_writer,
    trigger_shutdown,
};

const SHUTDOWN_DRAIN_TIMEOUT_SECS: u64 = 5;
static SESSION_SEQ_COUNTER: AtomicU32 = AtomicU32::new(1);

/// Flux pré-construit injecté dans l'orchestrateur (`Client` réel ou mock `wiremock`).
#[derive(Clone)]
pub struct PreparedFeed {
    pub label: String,
    pub symbol: TradingPair,
    pub client: Client,
}

/// Résumé complet d'une exécution `observer`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObserverRunReport {
    pub session_id: String,
    pub session_dir: PathBuf,
    pub shutdown_reason: ShutdownReason,
    pub total_records: u64,
    pub dropped_records: u64,
    pub fatal_feeds_count: u32,
    pub skipped_ticks: u64,
    pub error_counts: ErrorCountSummary,
    pub bytes_written: u64,
    pub writer_io_error: bool,
}

/// Orchestre une session complète `observer` à partir de clients déjà instanciés (`REQ-OBS-003`..`012`).
pub async fn run_with_clients(
    config: ObserverConfig,
    prepared_feeds: Vec<PreparedFeed>,
    shutdown_tx: watch::Sender<Option<ShutdownReason>>,
) -> Result<ObserverRunReport, std::io::Error> {
    let clock = ClockOrigin::now();
    let started_epoch_ms = current_epoch_ms();
    let seq_hint = SESSION_SEQ_COUNTER.fetch_add(1, Ordering::Relaxed);
    let session_id = generate_session_id(started_epoch_ms, seq_hint);
    let dropped_records = Arc::new(AtomicU64::new(0));

    let (writer_handles, session_dir, writer_handle) = spawn_writer(
        config.out_dir.clone(),
        session_id.clone(),
        config.max_disk_bytes,
        clock.clone(),
        shutdown_tx.clone(),
    )?;

    let total_feeds = u32::try_from(prepared_feeds.len()).unwrap_or(u32::MAX);
    let shared = Arc::new(ObserverShared {
        clock: clock.clone(),
        session_id: session_id.clone(),
        started_epoch_ms,
        total_feeds,
        fail_fast: config.fail_fast,
        dropped_records: Arc::clone(&dropped_records),
        skipped_ticks: AtomicU64::new(0),
        fatal_feeds_count: AtomicU32::new(0),
        error_counts: AtomicErrorCounts::default(),
        data_tx: writer_handles.data_tx,
        ctrl_tx: writer_handles.ctrl_tx,
        shutdown_tx: shutdown_tx.clone(),
    });

    let feed_meta: Vec<FeedMetadata> = prepared_feeds
        .iter()
        .map(|f| FeedMetadata {
            label: f.label.clone(),
            symbol: f.symbol.clone(),
        })
        .collect();

    let session_start = ObservationRecord::SessionStart {
        started_epoch_ms,
        book_interval_ms: config.book_interval_ms,
        trades_interval_ms: config.trades_interval_ms,
        health_interval_secs: config.health_interval_secs,
        depth: config.depth,
        duration_secs: config.duration_secs,
        fail_fast: config.fail_fast,
        max_disk_bytes: config.max_disk_bytes,
        min_free_mib: config.min_free_mib,
        feeds: feed_meta,
    };
    let _ = shared
        .ctrl_tx
        .send(WriterCommand::Control(session_start))
        .await;

    let duration_handle = config.duration_secs.map(|secs| {
        let mut rx = shutdown_tx.subscribe();
        let tx = shutdown_tx.clone();
        tokio::spawn(async move {
            if sleep_until_shutdown(Duration::from_secs(secs), &mut rx).await {
                trigger_shutdown(&tx, ShutdownReason::CompletedDuration);
            }
        })
    });

    let runtimes: Vec<Arc<FeedRuntime>> = prepared_feeds
        .into_iter()
        .map(|f| {
            Arc::new(FeedRuntime::new(
                f.label,
                f.symbol,
                f.client,
                Arc::clone(&shared),
            ))
        })
        .collect();

    let mut init_handles: Vec<(Arc<FeedRuntime>, JoinHandle<bool>)> =
        Vec::with_capacity(runtimes.len());
    for rt in runtimes {
        let rt_clone = Arc::clone(&rt);
        let handle = tokio::spawn(async move { fetch_initial_pair_rules(&rt_clone).await });
        init_handles.push((rt, handle));
    }

    let mut active_runtimes: Vec<Arc<FeedRuntime>> = Vec::new();
    for (rt, handle) in init_handles {
        if let Ok(true) = handle.await {
            active_runtimes.push(rt);
        }
    }

    let mut worker_handles: Vec<JoinHandle<()>> = Vec::new();

    let mut shutdown_rx = shutdown_tx.subscribe();
    if shutdown_rx.borrow().is_none() && !active_runtimes.is_empty() {
        let (tick_tx, tick_rx) = watch::channel((0u64, 0u64));
        let ticker_shutdown_rx = shutdown_tx.subscribe();
        let ticker_clock = clock.clone();
        let book_interval_ms = config.book_interval_ms;
        worker_handles.push(tokio::spawn(async move {
            run_master_ticker(book_interval_ms, ticker_clock, tick_tx, ticker_shutdown_rx).await;
        }));
        for rt in &active_runtimes {
            let ob_rx = tick_rx.clone();
            let rt_ob = Arc::clone(rt);
            let depth = config.depth;
            worker_handles.push(tokio::spawn(async move {
                run_order_book_worker(rt_ob, depth, ob_rx).await;
            }));

            let rt_tr = Arc::clone(rt);
            let trades_ms = config.trades_interval_ms;
            worker_handles.push(tokio::spawn(async move {
                run_trades_worker(rt_tr, trades_ms).await;
            }));

            let rt_hl = Arc::clone(rt);
            let health_secs = config.health_interval_secs;
            worker_handles.push(tokio::spawn(async move {
                run_health_worker(rt_hl, health_secs).await;
            }));
        }
        drop(tick_rx);
    } else if active_runtimes.is_empty() && shutdown_rx.borrow().is_none() {
        let reason = if config.fail_fast {
            ShutdownReason::FailFastFatal
        } else {
            ShutdownReason::AllFeedsFatal
        };
        trigger_shutdown(&shutdown_tx, reason);
    }

    while shutdown_rx.borrow().is_none() {
        if shutdown_rx.changed().await.is_err() {
            break;
        }
    }

    let final_reason = shutdown_rx
        .borrow()
        .unwrap_or(ShutdownReason::SignalInterrupt);

    if let Some(h) = duration_handle {
        h.abort();
        let _ = h.await;
    }

    let drain_deadline = Duration::from_secs(SHUTDOWN_DRAIN_TIMEOUT_SECS);
    let _ = tokio::time::timeout(drain_deadline, async {
        for handle in &mut worker_handles {
            let _ = handle.await;
        }
    })
    .await;

    for handle in worker_handles {
        if !handle.is_finished() {
            handle.abort();
            let _ = handle.await;
        }
    }

    let fatal_feeds_count = shared.fatal_feeds_count.load(Ordering::Acquire);
    let dropped = shared.dropped_records.load(Ordering::Relaxed);
    let skipped = shared.skipped_ticks.load(Ordering::Relaxed);
    let error_counts = shared.error_counts.snapshot();
    let ended_epoch_ms = current_epoch_ms();

    let end_record = ObservationRecord::SessionEnd {
        ended_epoch_ms,
        shutdown_reason: final_reason,
        total_records: 0,
        dropped_records: dropped,
        fatal_feeds_count,
        skipped_ticks: skipped,
        error_counts,
    };

    let (ack_tx, ack_rx) = oneshot::channel::<WriterOutcome>();
    let _ = shared
        .ctrl_tx
        .send(WriterCommand::FlushAndFinish {
            end_record,
            ack: ack_tx,
        })
        .await;

    let outcome = ack_rx.await.unwrap_or(WriterOutcome {
        total_records: 0,
        bytes_written: 0,
        io_error: true,
        disk_limit_reached: false,
    });
    let _ = writer_handle.await;

    let effective_reason = if outcome.io_error {
        ShutdownReason::WriterIoError
    } else {
        final_reason
    };

    Ok(ObserverRunReport {
        session_id,
        session_dir,
        shutdown_reason: effective_reason,
        total_records: outcome.total_records,
        dropped_records: dropped,
        fatal_feeds_count,
        skipped_ticks: skipped,
        error_counts,
        bytes_written: outcome.bytes_written,
        writer_io_error: outcome.io_error,
    })
}
