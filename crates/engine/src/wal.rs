//! Verrou exclusif `.exec.lock`, `session_id` ordonnable 38 chars et écrivain WAL NDJSON découplé.
//!
//! Conforme à `REQ-EXE-002`, `REQ-TEL-001..003`, `REQ-TEL-006`, `REQ-OPS2-002` et `ARCHITECTURE_PHASE2.md` §3.2–§3.3.
//! - Verrou `.exec.lock` via `std::fs::File::try_lock()` (zéro `unsafe`, jamais supprimé au `Drop`).
//! - `ctrl_tx` (fiable, cap `128`) vs `data_tx` (borné, cap `4096`, `try_send` pour `StrategyDecision` seul).
//! - `OrderIntent` : `write_all` + `flush()` avant `oneshot` en `{Flush, PeriodicFsync}` (`sync_data()` avant `oneshot`
//!   en `SyncEveryIntent` uniquement).
//! - `StickyLatchSet` / `StickyLatchCleared` : `flush()` + `sync_data()` immédiat sur fd cloné (`spawn_blocking`)
//!   avant accusé `oneshot`, quel que soit le `wal_sync_mode`.
//! - `PeriodicFsync` : `sync_data()` découplé sur fd cloné via worker dédié (`spawn_blocking`), jamais sur la
//!   boucle `flush() + oneshot` (et dernière passe `sync_data()` sur l'ancien fd à chaque rotation et à l'arrêt).

use std::fmt;
use std::fs::{File, OpenOptions, TryLockError};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use engine_core::{
    EXEC_SCHEMA_VERSION, ExecRecordError, ExecutionRecord, ExecutionRecordEnvelope, SESSION_ID_LEN,
    WalSyncMode, is_valid_session_id,
};
use support::disk::{DiskCheckError, ensure_out_dir_and_check_free_space};
use support::time::utc_hour_bucket;
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::MissedTickBehavior;

pub const WAL_CTRL_CHANNEL_CAPACITY: usize = 128;
pub const WAL_DATA_CHANNEL_CAPACITY: usize = 4096;
pub const WAL_FLUSH_LINE_THRESHOLD: usize = 64;
pub const WAL_FLUSH_INTERVAL_MS: u64 = 1000;
pub const EXEC_LOCK_FILENAME: &str = ".exec.lock";
pub const MIN_SESSION_NONCE: u16 = 1;
pub const MAX_SESSION_NONCE: u16 = 9999;

/// Erreurs du sous-système WAL / `.exec.lock` (messages expurgés sans chemin sensible).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WalError {
    LockHeld,
    LockIo(String),
    NonceOverflow(u16),
    InvalidSessionId,
    InvalidConfig(&'static str),
    InvalidRecordForChannel(&'static str),
    DiskCheck(DiskCheckError),
    Io(String),
    Record(ExecRecordError),
    ChannelClosed,
}

impl fmt::Display for WalError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::LockHeld => f.write_str("execution lock (.exec.lock) is already held"),
            Self::LockIo(kind) => write!(f, "failed to acquire execution lock: {kind}"),
            Self::NonceOverflow(n) => {
                write!(
                    f,
                    "session nonce {n} out of allowed range [{MIN_SESSION_NONCE}, {MAX_SESSION_NONCE}]"
                )
            }
            Self::InvalidSessionId => f.write_str("invalid session_id format (expected 38 chars)"),
            Self::InvalidConfig(msg) => write!(f, "invalid WAL config: {msg}"),
            Self::InvalidRecordForChannel(msg) => write!(f, "invalid WAL record routing: {msg}"),
            Self::DiskCheck(err) => write!(f, "WAL prestart disk check failed: {err}"),
            Self::Io(kind) => write!(f, "WAL I/O error: {kind}"),
            Self::Record(err) => write!(f, "WAL record validation error: {err}"),
            Self::ChannelClosed => f.write_str("WAL writer channel closed"),
        }
    }
}

impl std::error::Error for WalError {}

/// Garde RAII du verrou exclusif non bloquant `<out_dir>/.exec.lock`.
///
/// Ne supprime **jamais** `.exec.lock` au `Drop` afin d'éviter la course AB-BA sur inodes distincts.
#[derive(Debug)]
pub struct ExecLockGuard {
    _file: File,
}

impl ExecLockGuard {
    /// Crée/ouvre `<out_dir>/.exec.lock` et acquiert le verrou exclusif non bloquant via `File::try_lock()`.
    pub fn acquire(out_dir: &Path) -> Result<Self, WalError> {
        std::fs::create_dir_all(out_dir).map_err(|e| WalError::LockIo(e.kind().to_string()))?;
        let lock_path = out_dir.join(EXEC_LOCK_FILENAME);
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(lock_path)
            .map_err(|e| WalError::LockIo(e.kind().to_string()))?;

        match file.try_lock() {
            Ok(()) => Ok(Self { _file: file }),
            Err(TryLockError::WouldBlock) => Err(WalError::LockHeld),
            Err(TryLockError::Error(err)) => Err(WalError::LockIo(err.kind().to_string())),
        }
    }
}

/// Contrôle pré-démarrage de l'espace disque libre via `support::disk::ensure_out_dir_and_check_free_space`.
pub fn check_prestart_disk(out_dir: &Path, min_free_mib: u64) -> Result<u64, WalError> {
    ensure_out_dir_and_check_free_space(out_dir, min_free_mib).map_err(WalError::DiskCheck)
}

/// Formate un `session_id` fixe de exactement `38` caractères :
/// `YYYYMMDDTHHMMSS.mmmZ-p{pid:010}-n{nonce:04}` (`nonce in 1..=9999`).
pub fn format_session_id(epoch_ms: u64, pid: u32, nonce: u16) -> Result<String, WalError> {
    if !(MIN_SESSION_NONCE..=MAX_SESSION_NONCE).contains(&nonce) {
        return Err(WalError::NonceOverflow(nonce));
    }
    let (year, month, day, hour, minute, second) = support::time::utc_components(epoch_ms);
    let ms = epoch_ms % 1000;
    if !(0..=9999).contains(&year) {
        return Err(WalError::InvalidSessionId);
    }
    let sid = format!(
        "{year:04}{month:02}{day:02}T{hour:02}{minute:02}{second:02}.{ms:03}Z-p{pid:010}-n{nonce:04}"
    );
    if sid.len() != SESSION_ID_LEN || !is_valid_session_id(&sid) {
        return Err(WalError::InvalidSessionId);
    }
    Ok(sid)
}

/// Nom de fichier horaire UTC `exec-YYYYMMDD-HH.ndjson` (`REQ-TEL-001`).
pub fn exec_bucket_filename(bucket: (i64, u32, u32, u32)) -> String {
    let (year, month, day, hour) = bucket;
    format!("exec-{year:04}{month:02}{day:02}-{hour:02}.ndjson")
}

/// Configuration d'ouverture de la tâche `WalWriter`.
#[derive(Debug, Clone)]
pub struct WalConfig {
    pub out_dir: PathBuf,
    pub session_id: String,
    pub max_disk_bytes: u64,
    pub wal_sync_mode: WalSyncMode,
    pub wal_sync_interval_ms: u64,
    pub is_replay: bool,
}

/// Événement à persister dans le flux NDJSON `exec-*.ndjson`.
#[derive(Debug, Clone)]
pub struct WalEvent {
    pub mono_us: u64,
    pub epoch_ms: u64,
    pub sub_account_id: Option<String>,
    pub feed_label: Option<String>,
    pub record: ExecutionRecord,
}

/// Commandes envoyées sur le canal de contrôle fiable (`cap = 128`).
#[derive(Debug)]
enum WalCtrlCommand {
    Control(WalEvent),
    OrderIntentDurable {
        event: WalEvent,
        ack: oneshot::Sender<Result<u64, WalError>>,
    },
    StickyLatchDurable {
        event: WalEvent,
        ack: oneshot::Sender<Result<u64, WalError>>,
    },
    FlushAndFinish {
        end_event: Option<WalEvent>,
        ack: oneshot::Sender<Result<WalOutcome, WalError>>,
    },
}

/// Bilan final retourné par `WalWriter` à la fermeture.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalOutcome {
    pub total_records: u64,
    pub bytes_written: u64,
    pub dropped_records: u64,
    pub sync_count: u64,
    pub io_error: bool,
    pub disk_limit_reached: bool,
}

/// Handles clonables vers la tâche unique `WalWriter`.
#[derive(Clone)]
pub struct WalHandles {
    ctrl_tx: mpsc::Sender<WalCtrlCommand>,
    data_tx: mpsc::Sender<WalEvent>,
    dropped_records: Arc<AtomicU64>,
    sync_count: Arc<AtomicU64>,
}

impl WalHandles {
    /// Envoie un événement fiable (non droppé, bufferisé + flush `<= 1000 ms` ou `<= 64` lignes).
    ///
    /// Rejette explicitement toute variante disposant d'un canal ou d'un protocole de durabilité dédié.
    pub async fn send_control(&self, event: WalEvent) -> Result<(), WalError> {
        if matches!(
            &event.record,
            ExecutionRecord::StickyLatchSet { .. }
                | ExecutionRecord::StickyLatchCleared { .. }
                | ExecutionRecord::OrderIntent { .. }
                | ExecutionRecord::StrategyDecision { .. }
                | ExecutionRecord::EngineEnd { .. }
        ) {
            return Err(WalError::InvalidRecordForChannel(
                "send_control rejects variants with a dedicated WAL channel/protocol",
            ));
        }
        self.ctrl_tx
            .send(WalCtrlCommand::Control(event))
            .await
            .map_err(|_| WalError::ChannelClosed)
    }

    /// Persiste un `OrderIntent` avant `POST`/`PUT` (`flush()` + `oneshot`, ou `sync_data()` en `SyncEveryIntent`).
    pub async fn write_order_intent(&self, event: WalEvent) -> Result<u64, WalError> {
        if !matches!(&event.record, ExecutionRecord::OrderIntent { .. }) {
            return Err(WalError::InvalidRecordForChannel(
                "write_order_intent accepts only ExecutionRecord::OrderIntent",
            ));
        }
        let (ack_tx, ack_rx) = oneshot::channel();
        self.ctrl_tx
            .send(WalCtrlCommand::OrderIntentDurable { event, ack: ack_tx })
            .await
            .map_err(|_| WalError::ChannelClosed)?;
        ack_rx.await.map_err(|_| WalError::ChannelClosed)?
    }

    /// Persiste un `StickyLatchSet` ou `StickyLatchCleared` avec `flush()` + `sync_data()` immédiat avant `oneshot`.
    pub async fn write_sticky_latch(&self, event: WalEvent) -> Result<u64, WalError> {
        if !matches!(
            &event.record,
            ExecutionRecord::StickyLatchSet { .. } | ExecutionRecord::StickyLatchCleared { .. }
        ) {
            return Err(WalError::InvalidRecordForChannel(
                "write_sticky_latch accepts only StickyLatchSet or StickyLatchCleared",
            ));
        }
        let (ack_tx, ack_rx) = oneshot::channel();
        self.ctrl_tx
            .send(WalCtrlCommand::StickyLatchDurable { event, ack: ack_tx })
            .await
            .map_err(|_| WalError::ChannelClosed)?;
        ack_rx.await.map_err(|_| WalError::ChannelClosed)?
    }

    /// Tente d'envoyer un `StrategyDecision` sur le canal borné `data_tx` (`cap = 4096`).
    /// Incrémente `dropped_records` sans jamais bloquer si le canal est plein.
    pub fn try_send_strategy_decision(&self, event: WalEvent) -> Result<bool, WalError> {
        if !matches!(&event.record, ExecutionRecord::StrategyDecision { .. }) {
            return Err(WalError::InvalidRecordForChannel(
                "data_tx accepts only ExecutionRecord::StrategyDecision",
            ));
        }
        match self.data_tx.try_send(event) {
            Ok(()) => Ok(true),
            Err(TrySendError::Full(_)) | Err(TrySendError::Closed(_)) => {
                self.dropped_records.fetch_add(1, Ordering::Relaxed);
                Ok(false)
            }
        }
    }

    /// Envoie un `StrategyDecision` avec backpressure asynchrone sans jamais dropper.
    ///
    /// **Réservé exclusivement au mode `EngineMode::Replay`** pour garantir `dropped_records == 0`
    /// et un déterminisme strict au-delà de `WAL_DATA_CHANNEL_CAPACITY` (`4096`).
    pub async fn send_replay_strategy_decision(&self, event: WalEvent) -> Result<(), WalError> {
        if !matches!(&event.record, ExecutionRecord::StrategyDecision { .. }) {
            return Err(WalError::InvalidRecordForChannel(
                "data_tx accepts only ExecutionRecord::StrategyDecision",
            ));
        }
        self.data_tx
            .send(event)
            .await
            .map_err(|_| WalError::ChannelClosed)
    }

    #[inline]
    pub fn dropped_records(&self) -> u64 {
        self.dropped_records.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn sync_count(&self) -> u64 {
        self.sync_count.load(Ordering::Relaxed)
    }

    /// Flush final, écriture optionnelle de `EngineEnd`, arrêt du worker `periodic_fsync` et `sync_data()` final.
    pub async fn finish(&self, end_event: Option<WalEvent>) -> Result<WalOutcome, WalError> {
        if let Some(ref ev) = end_event
            && !matches!(&ev.record, ExecutionRecord::EngineEnd { .. })
        {
            return Err(WalError::InvalidRecordForChannel(
                "finish end_event must be ExecutionRecord::EngineEnd",
            ));
        }
        let (ack_tx, ack_rx) = oneshot::channel();
        self.ctrl_tx
            .send(WalCtrlCommand::FlushAndFinish {
                end_event,
                ack: ack_tx,
            })
            .await
            .map_err(|_| WalError::ChannelClosed)?;
        ack_rx.await.map_err(|_| WalError::ChannelClosed)?
    }
}

struct ActiveBucket {
    key: (i64, u32, u32, u32),
    writer: BufWriter<File>,
    sync_file: Arc<File>,
}

struct WalWriterCore {
    session_dir: PathBuf,
    session_id: String,
    max_disk_bytes: u64,
    wal_sync_mode: WalSyncMode,
    is_replay: bool,
    next_seq_id: u64,
    records_written: u64,
    bytes_written: u64,
    lines_since_flush: usize,
    active_bucket: Option<ActiveBucket>,
    io_error: Arc<AtomicBool>,
    sync_count: Arc<AtomicU64>,
    disk_limit_reached: bool,
    disk_limit_tx: watch::Sender<bool>,
    sync_fd_tx: Option<watch::Sender<Option<Arc<File>>>>,
    pending_rotation_syncs: JoinSet<Result<(), std::io::Error>>,
}

impl WalWriterCore {
    fn ensure_bucket(&mut self, epoch_ms: u64) -> Result<(), WalError> {
        let target_key = utc_hour_bucket(epoch_ms);
        let needs_rotate = match self.active_bucket.as_ref() {
            Some(cur) => cur.key != target_key,
            None => true,
        };
        if !needs_rotate {
            return Ok(());
        }

        if let Some(mut old) = self.active_bucket.take() {
            old.writer.flush().map_err(|e| {
                self.io_error.store(true, Ordering::Relaxed);
                WalError::Io(e.kind().to_string())
            })?;
            let old_sync_file = old.sync_file;
            let sync_count = Arc::clone(&self.sync_count);
            // Découplé : dernière passe `sync_data()` sur l'ancien fd sans bloquer le nouveau bucket.
            self.pending_rotation_syncs.spawn_blocking(move || {
                let res = old_sync_file.sync_data();
                if res.is_ok() {
                    sync_count.fetch_add(1, Ordering::Relaxed);
                }
                res
            });
        }

        let file_path = self.session_dir.join(exec_bucket_filename(target_key));
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(file_path)
            .map_err(|e| {
                self.io_error.store(true, Ordering::Relaxed);
                WalError::Io(e.kind().to_string())
            })?;
        let sync_file = Arc::new(file.try_clone().map_err(|e| {
            self.io_error.store(true, Ordering::Relaxed);
            WalError::Io(e.kind().to_string())
        })?);

        if let Some(tx) = &self.sync_fd_tx {
            let _ = tx.send(Some(Arc::clone(&sync_file)));
        }

        self.active_bucket = Some(ActiveBucket {
            key: target_key,
            writer: BufWriter::new(file),
            sync_file,
        });
        self.lines_since_flush = 0;
        Ok(())
    }

    fn write_event(&mut self, event: WalEvent, force_write: bool) -> Result<Option<u64>, WalError> {
        if self.io_error.load(Ordering::Relaxed) {
            return Err(WalError::Io("prior WAL I/O error".to_string()));
        }
        if !force_write && self.disk_limit_reached {
            return Ok(None);
        }

        let seq_id = self.next_seq_id;
        let envelope = ExecutionRecordEnvelope {
            exec_schema_version: EXEC_SCHEMA_VERSION,
            session_id: self.session_id.clone(),
            seq_id,
            mono_us: event.mono_us,
            epoch_ms: event.epoch_ms,
            sub_account_id: event.sub_account_id,
            feed_label: event.feed_label,
            record: event.record,
        };
        let line = envelope.to_ndjson_line(self.is_replay).map_err(|err| {
            // Validation failure rejects only the invalid envelope; avoid corrupting the file.
            WalError::Record(err)
        })?;

        self.ensure_bucket(event.epoch_ms)?;

        let line_bytes = (line.len() as u64).saturating_add(1);
        if let Some(bucket) = self.active_bucket.as_mut() {
            if let Err(err) = bucket.writer.write_all(line.as_bytes()) {
                self.io_error.store(true, Ordering::Relaxed);
                return Err(WalError::Io(err.kind().to_string()));
            }
            if let Err(err) = bucket.writer.write_all(b"\n") {
                self.io_error.store(true, Ordering::Relaxed);
                return Err(WalError::Io(err.kind().to_string()));
            }
        }

        self.next_seq_id = self.next_seq_id.saturating_add(1);
        self.records_written = self.records_written.saturating_add(1);
        self.bytes_written = self.bytes_written.saturating_add(line_bytes);
        self.lines_since_flush = self.lines_since_flush.saturating_add(1);

        if self.lines_since_flush >= WAL_FLUSH_LINE_THRESHOLD {
            self.flush()?;
        }

        if self.bytes_written >= self.max_disk_bytes && !self.disk_limit_reached {
            self.disk_limit_reached = true;
            let _ = self.disk_limit_tx.send(true);
        }

        Ok(Some(seq_id))
    }

    fn flush(&mut self) -> Result<(), WalError> {
        if let Some(bucket) = self.active_bucket.as_mut() {
            if let Err(err) = bucket.writer.flush() {
                self.io_error.store(true, Ordering::Relaxed);
                return Err(WalError::Io(err.kind().to_string()));
            }
            self.lines_since_flush = 0;
        }
        Ok(())
    }

    async fn sync_active_immediate(&self) -> Result<(), WalError> {
        let Some(bucket) = self.active_bucket.as_ref() else {
            return Ok(());
        };
        let sync_file = Arc::clone(&bucket.sync_file);
        let sync_count = Arc::clone(&self.sync_count);
        let io_error = Arc::clone(&self.io_error);
        let res = tokio::task::spawn_blocking(move || {
            let r = sync_file.sync_data();
            if r.is_ok() {
                sync_count.fetch_add(1, Ordering::Relaxed);
            }
            r
        })
        .await;
        match res {
            Ok(Ok(())) => Ok(()),
            Ok(Err(err)) => {
                io_error.store(true, Ordering::Relaxed);
                Err(WalError::Io(err.kind().to_string()))
            }
            Err(_) => {
                io_error.store(true, Ordering::Relaxed);
                Err(WalError::Io("sync_data task aborted".to_string()))
            }
        }
    }

    fn drain_rotation_sync_errors(&mut self) {
        while let Some(res) = self.pending_rotation_syncs.try_join_next() {
            if !matches!(res, Ok(Ok(()))) {
                self.io_error.store(true, Ordering::Relaxed);
            }
        }
    }

    async fn finalize(
        mut self,
        sync_worker: Option<JoinHandle<()>>,
        dropped_records: Arc<AtomicU64>,
    ) -> WalOutcome {
        let _ = self.flush();

        // Arrêter le worker `periodic_fsync` en signalant `None` puis en fermant `sync_fd_tx`.
        if let Some(tx) = self.sync_fd_tx.take() {
            let _ = tx.send(None);
            drop(tx);
        }
        if let Some(worker) = sync_worker {
            let _ = worker.await;
        }

        // Attendre toutes les passes `sync_data()` de rotation horaire.
        while let Some(res) = self.pending_rotation_syncs.join_next().await {
            if !matches!(res, Ok(Ok(()))) {
                self.io_error.store(true, Ordering::Relaxed);
            }
        }

        // Dernière passe `sync_data()` sur le bucket actif avant fermeture.
        if self.active_bucket.is_some() && self.sync_active_immediate().await.is_err() {
            self.io_error.store(true, Ordering::Relaxed);
        }
        self.active_bucket = None;

        WalOutcome {
            total_records: self.records_written,
            bytes_written: self.bytes_written,
            dropped_records: dropped_records.load(Ordering::Relaxed),
            sync_count: self.sync_count.load(Ordering::Relaxed),
            io_error: self.io_error.load(Ordering::Relaxed),
            disk_limit_reached: self.disk_limit_reached,
        }
    }
}

fn spawn_periodic_sync_worker(
    mut fd_rx: watch::Receiver<Option<Arc<File>>>,
    interval_ms: u64,
    sync_count: Arc<AtomicU64>,
    io_error: Arc<AtomicBool>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_millis(interval_ms));
        ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
        // Ignore the immediate initial tick before any file is opened.
        ticker.tick().await;

        loop {
            tokio::select! {
                _ = ticker.tick() => {
                    let file_opt = fd_rx.borrow().clone();
                    if let Some(file) = file_opt {
                        let count = Arc::clone(&sync_count);
                        let err_flag = Arc::clone(&io_error);
                        let res = tokio::task::spawn_blocking(move || {
                            let r = file.sync_data();
                            if r.is_ok() {
                                count.fetch_add(1, Ordering::Relaxed);
                            }
                            r
                        })
                        .await;
                        if !matches!(res, Ok(Ok(()))) {
                            err_flag.store(true, Ordering::Relaxed);
                        }
                    }
                }
                changed = fd_rx.changed() => {
                    if changed.is_err() {
                        break;
                    }
                    if fd_rx.borrow().is_none() {
                        break;
                    }
                }
            }
        }
    })
}

/// Démarre la tâche unique `WalWriter` (canaux fiable `128` + borné `4096` + worker `periodic_fsync` découplé).
pub fn spawn_wal_writer(
    cfg: WalConfig,
) -> Result<(WalHandles, watch::Receiver<bool>, JoinHandle<WalOutcome>), WalError> {
    if !is_valid_session_id(&cfg.session_id) {
        return Err(WalError::InvalidSessionId);
    }
    if cfg.max_disk_bytes == 0 {
        return Err(WalError::InvalidConfig("max_disk_bytes must be > 0"));
    }
    if cfg.wal_sync_mode == WalSyncMode::PeriodicFsync && cfg.wal_sync_interval_ms == 0 {
        return Err(WalError::InvalidConfig(
            "wal_sync_interval_ms must be > 0 in periodic_fsync mode",
        ));
    }

    let session_dir = cfg.out_dir.join(&cfg.session_id);
    std::fs::create_dir_all(&session_dir).map_err(|e| WalError::Io(e.kind().to_string()))?;

    let (ctrl_tx, mut ctrl_rx) = mpsc::channel::<WalCtrlCommand>(WAL_CTRL_CHANNEL_CAPACITY);
    let (data_tx, mut data_rx) = mpsc::channel::<WalEvent>(WAL_DATA_CHANNEL_CAPACITY);
    let (disk_limit_tx, disk_limit_rx) = watch::channel(false);

    let dropped_records = Arc::new(AtomicU64::new(0));
    let sync_count = Arc::new(AtomicU64::new(0));
    let io_error = Arc::new(AtomicBool::new(false));

    let (sync_fd_tx, sync_worker) = if cfg.wal_sync_mode == WalSyncMode::PeriodicFsync {
        let (tx, rx) = watch::channel::<Option<Arc<File>>>(None);
        let worker = spawn_periodic_sync_worker(
            rx,
            cfg.wal_sync_interval_ms,
            Arc::clone(&sync_count),
            Arc::clone(&io_error),
        );
        (Some(tx), Some(worker))
    } else {
        (None, None)
    };

    let mut core = WalWriterCore {
        session_dir,
        session_id: cfg.session_id,
        max_disk_bytes: cfg.max_disk_bytes,
        wal_sync_mode: cfg.wal_sync_mode,
        is_replay: cfg.is_replay,
        next_seq_id: 1,
        records_written: 0,
        bytes_written: 0,
        lines_since_flush: 0,
        active_bucket: None,
        io_error,
        sync_count: Arc::clone(&sync_count),
        disk_limit_reached: false,
        disk_limit_tx,
        sync_fd_tx,
        pending_rotation_syncs: JoinSet::new(),
    };

    let dropped_for_task = Arc::clone(&dropped_records);
    let handle = tokio::spawn(async move {
        let mut flush_ticker = tokio::time::interval(Duration::from_millis(WAL_FLUSH_INTERVAL_MS));
        flush_ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
        flush_ticker.tick().await;

        let mut finish_ack: Option<oneshot::Sender<Result<WalOutcome, WalError>>> = None;

        loop {
            core.drain_rotation_sync_errors();

            tokio::select! {
                biased;
                cmd_opt = ctrl_rx.recv() => {
                    match cmd_opt {
                        Some(WalCtrlCommand::Control(event)) => {
                            // Défense interne : aucune variante à protocole dédié (notamment
                            // `StickyLatchSet`/`StickyLatchCleared`) ne peut contourner son chemin durable.
                            if matches!(
                                &event.record,
                                ExecutionRecord::StickyLatchSet { .. }
                                    | ExecutionRecord::StickyLatchCleared { .. }
                                    | ExecutionRecord::OrderIntent { .. }
                                    | ExecutionRecord::StrategyDecision { .. }
                                    | ExecutionRecord::EngineEnd { .. }
                            ) {
                                continue;
                            }
                            let _ = core.write_event(event, false);
                        }
                        Some(WalCtrlCommand::OrderIntentDurable { event, ack }) => {
                            let res = match core.write_event(event, true) {
                                Ok(Some(seq_id)) => {
                                    if let Err(err) = core.flush() {
                                        Err(err)
                                    } else if core.wal_sync_mode == WalSyncMode::SyncEveryIntent {
                                        core.sync_active_immediate().await.map(|()| seq_id)
                                    } else {
                                        Ok(seq_id)
                                    }
                                }
                                Ok(None) => Err(WalError::Io("order intent unexpectedly skipped".to_string())),
                                Err(err) => Err(err),
                            };
                            let _ = ack.send(res);
                        }
                        Some(WalCtrlCommand::StickyLatchDurable { event, ack }) => {
                            let res = match core.write_event(event, true) {
                                Ok(Some(seq_id)) => {
                                    if let Err(err) = core.flush() {
                                        Err(err)
                                    } else {
                                        core.sync_active_immediate().await.map(|()| seq_id)
                                    }
                                }
                                Ok(None) => Err(WalError::Io("sticky latch unexpectedly skipped".to_string())),
                                Err(err) => Err(err),
                            };
                            let _ = ack.send(res);
                        }
                        Some(WalCtrlCommand::FlushAndFinish { end_event, ack }) => {
                            if let Some(ref ev) = end_event
                                && !matches!(&ev.record, ExecutionRecord::EngineEnd { .. })
                            {
                                let _ = ack.send(Err(WalError::InvalidRecordForChannel(
                                    "FlushAndFinish end_event must be ExecutionRecord::EngineEnd",
                                )));
                                continue;
                            }
                            while let Ok(event) = data_rx.try_recv() {
                                if matches!(&event.record, ExecutionRecord::StrategyDecision { .. })
                                {
                                    let _ = core.write_event(event, false);
                                }
                            }
                            if let Some(mut ev) = end_event {
                                core.drain_rotation_sync_errors();
                                if let ExecutionRecord::EngineEnd {
                                    ref mut total_records,
                                    ref mut writer_io_error,
                                    ref mut dropped_records,
                                    ..
                                } = ev.record
                                {
                                    *total_records = core.records_written.saturating_add(1);
                                    *writer_io_error = core.io_error.load(Ordering::Relaxed);
                                    *dropped_records = dropped_for_task.load(Ordering::Relaxed);
                                }
                                let _ = core.write_event(ev, true);
                            }
                            finish_ack = Some(ack);
                            break;
                        }
                        None => {
                            while let Ok(event) = data_rx.try_recv() {
                                if matches!(&event.record, ExecutionRecord::StrategyDecision { .. })
                                {
                                    let _ = core.write_event(event, false);
                                }
                            }
                            break;
                        }
                    }
                }
                data_opt = data_rx.recv() => {
                    if let Some(event) = data_opt
                        && matches!(&event.record, ExecutionRecord::StrategyDecision { .. })
                    {
                        let _ = core.write_event(event, false);
                    }
                }
                _ = flush_ticker.tick() => {
                    if core.lines_since_flush > 0 {
                        let _ = core.flush();
                    }
                }
            }
        }

        let outcome = core.finalize(sync_worker, dropped_for_task).await;
        if let Some(ack) = finish_ack {
            let _ = ack.send(Ok(outcome.clone()));
        }
        outcome
    });

    Ok((
        WalHandles {
            ctrl_tx,
            data_tx,
            dropped_records,
            sync_count,
        },
        disk_limit_rx,
        handle,
    ))
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::sync::atomic::AtomicU64;

    use domain::{FixedDecimal, TradingPair};
    use engine_core::exec_record::EngineShutdownReason;
    use engine_core::{
        ExecErrorCountSummary, ExecOrderSide, LatchScope, LatencySummaryUs, OrderIntentKind,
        PairRoleState,
    };

    use super::*;

    const SA_1: &str = "sa_0123456789abcdef0123456789abcdef";
    static NEXT_TMP_ID: AtomicU64 = AtomicU64::new(1);

    struct TempDir {
        path: PathBuf,
    }

    impl TempDir {
        fn new(label: &str) -> Self {
            let id = NEXT_TMP_ID.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "engine_wal_test_{label}_{}_{}",
                std::process::id(),
                id
            ));
            let _ = fs::remove_dir_all(&path);
            fs::create_dir_all(&path).unwrap();
            Self { path }
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.path);
        }
    }

    fn order_intent_event(epoch_ms: u64, seq: u64) -> WalEvent {
        WalEvent {
            mono_us: epoch_ms.saturating_mul(1000),
            epoch_ms,
            sub_account_id: Some(SA_1.to_string()),
            feed_label: Some("alpha".to_string()),
            record: ExecutionRecord::OrderIntent {
                symbol: TradingPair::parse("AAA-BBB").unwrap(),
                client_order_id: format!("550e8400-e29b-41d4-a716-{seq:012}"),
                parent_client_order_id: None,
                local_order_seq: seq,
                intent_kind: OrderIntentKind::Place,
                side: ExecOrderSide::Buy,
                price: Some(FixedDecimal::parse("100.0").unwrap()),
                quantity: Some(FixedDecimal::parse("0.1").unwrap()),
                post_only_instruction: Some("post_only".to_string()),
                reduce_only: false,
                t_intent_mono_us: 1000,
                intent_ts_ms: epoch_ms,
            },
        }
    }

    fn sticky_set_event(epoch_ms: u64) -> WalEvent {
        WalEvent {
            mono_us: epoch_ms.saturating_mul(1000),
            epoch_ms,
            sub_account_id: Some(SA_1.to_string()),
            feed_label: Some("alpha".to_string()),
            record: ExecutionRecord::StickyLatchSet {
                scope: LatchScope::Pair {
                    sub_account_id: SA_1.to_string(),
                    symbol: TradingPair::parse("AAA-BBB").unwrap(),
                },
                reason: "place_order_404_sticky".to_string(),
                ts_ms: epoch_ms,
            },
        }
    }

    fn sticky_cleared_event(epoch_ms: u64) -> WalEvent {
        WalEvent {
            mono_us: epoch_ms.saturating_mul(1000),
            epoch_ms,
            sub_account_id: Some(SA_1.to_string()),
            feed_label: Some("alpha".to_string()),
            record: ExecutionRecord::StickyLatchCleared {
                scope: LatchScope::Pair {
                    sub_account_id: SA_1.to_string(),
                    symbol: TradingPair::parse("AAA-BBB").unwrap(),
                },
                ack_flag: "--ack-quarantine".to_string(),
                ts_ms: epoch_ms,
            },
        }
    }

    fn strategy_decision_event(epoch_ms: u64) -> WalEvent {
        WalEvent {
            mono_us: epoch_ms.saturating_mul(1000),
            epoch_ms,
            sub_account_id: Some(SA_1.to_string()),
            feed_label: Some("alpha".to_string()),
            record: ExecutionRecord::StrategyDecision {
                symbol: TradingPair::parse("AAA-BBB").unwrap(),
                role_state: PairRoleState::Quoting,
                t_book_recv_mono_us: 1000,
                mid: FixedDecimal::parse("100.0").unwrap(),
                spread_ticks: 2,
                spread_bps: 3.0,
                alpha_bps: 0.5,
                sigma_bps: 1.0,
                vr_factor: 1.2,
                tau_eff_s: 12.0,
                r_bps: 0.1,
                hs_bps: 2.0,
                bid_shield_tier: 0,
                ask_shield_tier: 0,
                reduce_only: false,
                action: "hold".to_string(),
                shadow_sell: false,
                blocked_by_zero_inventory: false,
                reason_codes: vec![],
            },
        }
    }

    fn engine_end_event(epoch_ms: u64, total_records: u64, dropped: u64) -> WalEvent {
        WalEvent {
            mono_us: epoch_ms.saturating_mul(1000),
            epoch_ms,
            sub_account_id: None,
            feed_label: None,
            record: ExecutionRecord::EngineEnd {
                ended_epoch_ms: epoch_ms,
                shutdown_reason: EngineShutdownReason::CompletedDuration,
                total_records,
                dropped_records: dropped,
                fatal_feeds_count: 0,
                kill_switch_triggered: false,
                writer_io_error: false,
                residual_open_orders_count: 0,
                role_counts: Default::default(),
                shield_tier1_count: 0,
                shield_tier2_cancels: 0,
                reject_counts_by_status: Default::default(),
                rate_limit_429_count: 0,
                total_retry_after_ms: 0,
                reconciled_ambiguous_count: 0,
                reconciled_transient_count: 0,
                pagination_truncated_count: 0,
                residual_dust_count: 0,
                decision_to_send_latency_us: LatencySummaryUs::default(),
                error_counts: ExecErrorCountSummary::default(),
            },
        }
    }

    #[test]
    fn exec_lock_rejects_concurrent_acquisition_and_is_never_deleted() {
        let tmp = TempDir::new("lock");
        let lock_file = tmp.path.join(EXEC_LOCK_FILENAME);

        let g1 = ExecLockGuard::acquire(&tmp.path).unwrap();
        assert!(lock_file.exists());
        assert_eq!(
            ExecLockGuard::acquire(&tmp.path).unwrap_err(),
            WalError::LockHeld
        );

        drop(g1);
        // Must NOT be unlinked on drop.
        assert!(lock_file.exists());

        // Re-acquisition succeeds immediately after release.
        let _g2 = ExecLockGuard::acquire(&tmp.path).unwrap();
        assert!(lock_file.exists());
    }

    #[test]
    fn format_session_id_is_38_chars_and_rejects_invalid_nonce() {
        let sid = format_session_id(1_700_000_000_123, 42, 1).unwrap();
        assert_eq!(sid.len(), SESSION_ID_LEN);
        assert!(is_valid_session_id(&sid));
        assert!(sid.ends_with("-p0000000042-n0001"));

        let sid_max = format_session_id(1_700_000_000_999, u32::MAX, 9999).unwrap();
        assert_eq!(sid_max.len(), SESSION_ID_LEN);
        assert!(is_valid_session_id(&sid_max));
        assert!(sid_max.ends_with("-n9999"));

        assert_eq!(
            format_session_id(1_700_000_000_000, 1, 0).unwrap_err(),
            WalError::NonceOverflow(0)
        );
        assert_eq!(
            format_session_id(1_700_000_000_000, 1, 10_000).unwrap_err(),
            WalError::NonceOverflow(10_000)
        );
    }

    #[tokio::test]
    async fn order_intent_flushes_without_sync_in_periodic_mode_while_sticky_latch_syncs_immediately()
     {
        let tmp = TempDir::new("durability");
        let epoch_ms = 1_700_000_000_000;
        let sid = format_session_id(epoch_ms, std::process::id(), 1).unwrap();

        let (handles, _disk_rx, task) = spawn_wal_writer(WalConfig {
            out_dir: tmp.path.clone(),
            session_id: sid.clone(),
            max_disk_bytes: 1024 * 1024,
            wal_sync_mode: WalSyncMode::PeriodicFsync,
            wal_sync_interval_ms: 5_000,
            is_replay: false,
        })
        .unwrap();

        // OrderIntent in PeriodicFsync flushes + acks WITHOUT calling sync_data synchronously.
        let seq1 = handles
            .write_order_intent(order_intent_event(epoch_ms, 1))
            .await
            .unwrap();
        assert_eq!(seq1, 1);
        assert_eq!(handles.sync_count(), 0);

        let bucket_path = tmp
            .path
            .join(&sid)
            .join(exec_bucket_filename(utc_hour_bucket(epoch_ms)));
        let content_after_intent = fs::read_to_string(&bucket_path).unwrap();
        assert_eq!(content_after_intent.lines().count(), 1);

        // StickyLatchSet triggers immediate sync_data() even with 5000 ms periodic interval.
        let seq2 = handles
            .write_sticky_latch(sticky_set_event(epoch_ms + 100))
            .await
            .unwrap();
        assert_eq!(seq2, 2);
        assert_eq!(handles.sync_count(), 1);

        // StickyLatchCleared also triggers immediate sync_data().
        let seq3 = handles
            .write_sticky_latch(sticky_cleared_event(epoch_ms + 200))
            .await
            .unwrap();
        assert_eq!(seq3, 3);
        assert_eq!(handles.sync_count(), 2);

        let outcome = handles
            .finish(Some(engine_end_event(epoch_ms + 300, 3, 0)))
            .await
            .unwrap();
        assert!(!outcome.io_error);
        assert!(!outcome.disk_limit_reached);
        assert_eq!(outcome.total_records, 4);
        assert!(outcome.sync_count >= 3); // 2 sticky + 1 final sync
        let _ = task.await.unwrap();
    }

    #[tokio::test]
    async fn periodic_fsync_runs_asynchronously_on_cloned_fd() {
        let tmp = TempDir::new("periodic");
        let epoch_ms = 1_700_000_000_000;
        let sid = format_session_id(epoch_ms, std::process::id(), 2).unwrap();

        let (handles, _disk_rx, task) = spawn_wal_writer(WalConfig {
            out_dir: tmp.path.clone(),
            session_id: sid,
            max_disk_bytes: 1024 * 1024,
            wal_sync_mode: WalSyncMode::PeriodicFsync,
            wal_sync_interval_ms: 40,
            is_replay: false,
        })
        .unwrap();

        let _ = handles
            .write_order_intent(order_intent_event(epoch_ms, 1))
            .await
            .unwrap();
        assert_eq!(handles.sync_count(), 0);

        tokio::time::sleep(Duration::from_millis(180)).await;
        assert!(handles.sync_count() >= 1);

        let outcome = handles.finish(None).await.unwrap();
        assert!(!outcome.io_error);
        let _ = task.await.unwrap();
    }

    #[tokio::test]
    async fn sync_every_intent_syncs_before_oneshot_returns() {
        let tmp = TempDir::new("sync_every");
        let epoch_ms = 1_700_000_000_000;
        let sid = format_session_id(epoch_ms, std::process::id(), 3).unwrap();

        let (handles, _disk_rx, task) = spawn_wal_writer(WalConfig {
            out_dir: tmp.path.clone(),
            session_id: sid,
            max_disk_bytes: 1024 * 1024,
            wal_sync_mode: WalSyncMode::SyncEveryIntent,
            wal_sync_interval_ms: 250,
            is_replay: false,
        })
        .unwrap();

        let _ = handles
            .write_order_intent(order_intent_event(epoch_ms, 1))
            .await
            .unwrap();
        assert_eq!(handles.sync_count(), 1);

        let outcome = handles.finish(None).await.unwrap();
        assert!(!outcome.io_error);
        assert!(outcome.sync_count >= 2);
        let _ = task.await.unwrap();
    }

    #[tokio::test]
    async fn hourly_rotation_and_max_disk_bytes_quota_and_dropped_strategy_decisions() {
        let tmp = TempDir::new("rotate_quota");
        let h1_ms = 1_700_000_000_000; // 2023-11-14 22:13:20 UTC
        let h2_ms = h1_ms + 3_600_000; // 2023-11-14 23:13:20 UTC
        let sid = format_session_id(h1_ms, std::process::id(), 4).unwrap();

        let (handles, mut disk_rx, task) = spawn_wal_writer(WalConfig {
            out_dir: tmp.path.clone(),
            session_id: sid.clone(),
            max_disk_bytes: 400, // crossed right after first record
            wal_sync_mode: WalSyncMode::Flush,
            wal_sync_interval_ms: 250,
            is_replay: false,
        })
        .unwrap();

        // First forced OrderIntent triggers disk_limit_reached.
        let _ = handles
            .write_order_intent(order_intent_event(h1_ms, 1))
            .await
            .unwrap();
        assert!(*disk_rx.borrow_and_update());

        // Forced StickyLatchSet in the next hour rotates bucket AND still writes despite quota.
        let _ = handles
            .write_sticky_latch(sticky_set_event(h2_ms))
            .await
            .unwrap();

        // Non-forced StrategyDecision is skipped after disk_limit_reached.
        let _ = handles.try_send_strategy_decision(strategy_decision_event(h2_ms + 10));

        let outcome = handles
            .finish(Some(engine_end_event(h2_ms + 20, 2, 0)))
            .await
            .unwrap();
        assert!(outcome.disk_limit_reached);
        assert!(!outcome.io_error);
        assert_eq!(outcome.total_records, 3); // intent + sticky + end (decision skipped)
        assert!(outcome.sync_count >= 3); // rotation old fd + sticky + final

        let f1 = tmp
            .path
            .join(&sid)
            .join(exec_bucket_filename(utc_hour_bucket(h1_ms)));
        let f2 = tmp
            .path
            .join(&sid)
            .join(exec_bucket_filename(utc_hour_bucket(h2_ms)));
        assert!(f1.exists());
        assert!(f2.exists());
        let _ = task.await.unwrap();
    }

    #[tokio::test]
    async fn full_data_channel_increments_dropped_records_without_blocking() {
        let (ctrl_tx, _ctrl_rx) = mpsc::channel(WAL_CTRL_CHANNEL_CAPACITY);
        let (data_tx, _data_rx) = mpsc::channel(2);
        let handles = WalHandles {
            ctrl_tx,
            data_tx,
            dropped_records: Arc::new(AtomicU64::new(0)),
            sync_count: Arc::new(AtomicU64::new(0)),
        };

        let ev = strategy_decision_event(1_700_000_000_000);
        assert_eq!(handles.try_send_strategy_decision(ev.clone()), Ok(true));
        assert_eq!(handles.try_send_strategy_decision(ev.clone()), Ok(true));
        assert_eq!(handles.try_send_strategy_decision(ev), Ok(false));
        assert_eq!(handles.dropped_records(), 1);
    }

    #[tokio::test]
    async fn send_control_and_flush_and_finish_enforce_dedicated_channels() {
        let tmp = TempDir::new("channel_routing");
        let epoch_ms = 1_700_000_000_000;
        let sid = format_session_id(epoch_ms, std::process::id(), 5).unwrap();

        let (handles, _disk_rx, task) = spawn_wal_writer(WalConfig {
            out_dir: tmp.path.clone(),
            session_id: sid.clone(),
            max_disk_bytes: 1024 * 1024,
            wal_sync_mode: WalSyncMode::PeriodicFsync,
            wal_sync_interval_ms: 5_000,
            is_replay: false,
        })
        .unwrap();

        let rejected_control_events = [
            sticky_set_event(epoch_ms),
            sticky_cleared_event(epoch_ms + 1),
            order_intent_event(epoch_ms + 2, 1),
            strategy_decision_event(epoch_ms + 3),
            engine_end_event(epoch_ms + 4, 0, 0),
        ];
        for ev in rejected_control_events {
            assert!(
                matches!(
                    handles.send_control(ev).await,
                    Err(WalError::InvalidRecordForChannel(_))
                ),
                "send_control must reject dedicated-channel record"
            );
        }

        // finish() must reject any non-EngineEnd record.
        assert!(matches!(
            handles
                .finish(Some(order_intent_event(epoch_ms + 5, 2)))
                .await,
            Err(WalError::InvalidRecordForChannel(_))
        ));

        // Internal writer arm must also ignore sticky latches sent via WalCtrlCommand::Control.
        handles
            .ctrl_tx
            .send(WalCtrlCommand::Control(sticky_set_event(epoch_ms + 6)))
            .await
            .unwrap();
        handles
            .ctrl_tx
            .send(WalCtrlCommand::Control(sticky_cleared_event(epoch_ms + 7)))
            .await
            .unwrap();

        // Internal writer arm must reject non-EngineEnd in FlushAndFinish without stopping.
        let (bad_ack_tx, bad_ack_rx) = oneshot::channel();
        handles
            .ctrl_tx
            .send(WalCtrlCommand::FlushAndFinish {
                end_event: Some(sticky_set_event(epoch_ms + 8)),
                ack: bad_ack_tx,
            })
            .await
            .unwrap();
        assert!(matches!(
            bad_ack_rx.await.unwrap(),
            Err(WalError::InvalidRecordForChannel(_))
        ));

        // Only the valid final EngineEnd should have been written.
        let outcome = handles
            .finish(Some(engine_end_event(epoch_ms + 9, 0, 0)))
            .await
            .unwrap();
        assert!(!outcome.io_error);
        assert_eq!(outcome.total_records, 1);
        let _ = task.await.unwrap();
    }
}
