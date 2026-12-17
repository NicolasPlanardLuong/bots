//! Écrivain NDJSON unique, canaux fiable/borné, rotation horaire UTC et garde `--max-disk-bytes` (`REQ-OBS-010`, `REQ-OBS-011`).

use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use domain::{ObservationRecord, RecordEnvelope, SCHEMA_VERSION, ShutdownReason};
use tokio::sync::{mpsc, oneshot, watch};

pub const CTRL_CHANNEL_CAPACITY: usize = 64;
pub const DATA_CHANNEL_CAPACITY: usize = 4096;
pub const FLUSH_LINE_THRESHOLD: usize = 64;
pub const FLUSH_INTERVAL_MS: u64 = 1000;

/// Horloge monotone partagée relative au démarrage du processus collecteur.
#[derive(Debug, Clone)]
pub struct ClockOrigin {
    start: Instant,
}

impl ClockOrigin {
    pub fn now() -> Self {
        Self {
            start: Instant::now(),
        }
    }

    #[inline]
    pub fn mono_us(&self) -> u64 {
        u64::try_from(self.start.elapsed().as_micros()).unwrap_or(u64::MAX)
    }
}

/// Horodatage Unix UTC en millisecondes sans panique.
#[inline]
pub fn current_epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

/// Convertit un horodatage Unix UTC en millisecondes en `(année, mois, jour, heure, minute, seconde)`.
pub fn utc_components(epoch_ms: u64) -> (i64, u32, u32, u32, u32, u32) {
    let total_secs = epoch_ms / 1000;
    let second = (total_secs % 60) as u32;
    let minute = ((total_secs / 60) % 60) as u32;
    let hour = ((total_secs / 3600) % 24) as u32;
    let days = (total_secs / 86_400) as i64;

    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + i64::from(m <= 2);

    (year, m as u32, d as u32, hour, minute, second)
}

/// Clé de seau horaire UTC `(année, mois, jour, heure)` dérivée de `epoch_ms`.
#[inline]
pub fn utc_hour_bucket(epoch_ms: u64) -> (i64, u32, u32, u32) {
    let (year, month, day, hour, _, _) = utc_components(epoch_ms);
    (year, month, day, hour)
}

/// Nom de fichier horaire UTC `YYYYMMDD-HH.ndjson` (`REQ-OBS-010`).
pub fn bucket_filename(bucket: (i64, u32, u32, u32)) -> String {
    let (year, month, day, hour) = bucket;
    format!("{year:04}{month:02}{day:02}-{hour:02}.ndjson")
}

/// Génère un identifiant de session horodaté UTC unique.
pub fn generate_session_id(started_epoch_ms: u64, seq_hint: u32) -> String {
    let (year, month, day, hour, minute, second) = utc_components(started_epoch_ms);
    let ms_part = started_epoch_ms % 1000;
    format!(
        "{year:04}{month:02}{day:02}T{hour:02}{minute:02}{second:02}.{ms_part:03}Z-p{}-n{seq_hint}",
        std::process::id()
    )
}

/// Déclenche un arrêt propre avec la première raison observée.
pub fn trigger_shutdown(
    shutdown_tx: &watch::Sender<Option<ShutdownReason>>,
    reason: ShutdownReason,
) {
    shutdown_tx.send_if_modified(|current| {
        if current.is_none() {
            *current = Some(reason);
            true
        } else {
            false
        }
    });
}

/// Commandes fiables envoyées sur le canal de contrôle (`SessionStart`, `PairRulesSnapshot`, `SessionEnd`).
#[derive(Debug)]
pub enum WriterCommand {
    Control(ObservationRecord),
    FlushAndFinish {
        end_record: ObservationRecord,
        ack: oneshot::Sender<WriterOutcome>,
    },
}

/// Bilan final retourné par l'écrivain NDJSON à l'arrêt de la session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WriterOutcome {
    pub total_records: u64,
    pub bytes_written: u64,
    pub io_error: bool,
    pub disk_limit_reached: bool,
}

struct ActiveBucket {
    key: (i64, u32, u32, u32),
    writer: BufWriter<File>,
}

/// Noyau synchrone de l'écrivain NDJSON (assignation `seq_id`, rotation UTC, flush & garde `--max-disk-bytes`).
pub struct NdjsonWriterCore {
    session_dir: PathBuf,
    session_id: String,
    max_disk_bytes: u64,
    next_seq_id: u64,
    records_written: u64,
    bytes_written: u64,
    lines_since_flush: usize,
    active_bucket: Option<ActiveBucket>,
    io_error: bool,
    disk_limit_reached: bool,
}

impl NdjsonWriterCore {
    pub fn new(
        out_dir: &Path,
        session_id: String,
        max_disk_bytes: u64,
    ) -> Result<Self, std::io::Error> {
        let session_dir = out_dir.join(&session_id);
        std::fs::create_dir_all(&session_dir)?;
        Ok(Self {
            session_dir,
            session_id,
            max_disk_bytes,
            next_seq_id: 1,
            records_written: 0,
            bytes_written: 0,
            lines_since_flush: 0,
            active_bucket: None,
            io_error: false,
            disk_limit_reached: false,
        })
    }

    pub fn session_dir(&self) -> &Path {
        &self.session_dir
    }

    pub fn bytes_written(&self) -> u64 {
        self.bytes_written
    }

    pub fn records_written(&self) -> u64 {
        self.records_written
    }

    pub fn next_seq_id(&self) -> u64 {
        self.next_seq_id
    }

    pub fn disk_limit_reached(&self) -> bool {
        self.disk_limit_reached
    }

    pub fn io_error(&self) -> bool {
        self.io_error
    }

    /// Écrit un enregistrement de données ou de contrôle (ignoré si `disk_limit_reached` ou `io_error`, sauf `force_control`).
    pub fn write_record(
        &mut self,
        mono_us: u64,
        epoch_ms: u64,
        record: ObservationRecord,
        force_write: bool,
    ) -> Result<bool, std::io::Error> {
        if self.io_error {
            return Ok(false);
        }
        if !force_write && self.disk_limit_reached {
            return Ok(false);
        }

        let seq_id = self.next_seq_id;
        let envelope = RecordEnvelope {
            schema_version: SCHEMA_VERSION,
            session_id: self.session_id.clone(),
            seq_id,
            mono_us,
            epoch_ms,
            record,
        };

        let json_line = match serde_json::to_string(&envelope) {
            Ok(line) => line,
            Err(err) => {
                self.io_error = true;
                return Err(std::io::Error::new(std::io::ErrorKind::InvalidData, err));
            }
        };

        if let Err(err) = self.ensure_bucket(epoch_ms) {
            self.io_error = true;
            return Err(err);
        }

        let line_bytes = (json_line.len() as u64).saturating_add(1);
        if let Some(bucket) = self.active_bucket.as_mut() {
            if let Err(err) = bucket.writer.write_all(json_line.as_bytes()) {
                self.io_error = true;
                return Err(err);
            }
            if let Err(err) = bucket.writer.write_all(b"\n") {
                self.io_error = true;
                return Err(err);
            }
        }

        self.next_seq_id = self.next_seq_id.saturating_add(1);
        self.records_written = self.records_written.saturating_add(1);
        self.bytes_written = self.bytes_written.saturating_add(line_bytes);
        self.lines_since_flush = self.lines_since_flush.saturating_add(1);

        if self.lines_since_flush >= FLUSH_LINE_THRESHOLD
            && let Err(err) = self.flush()
        {
            self.io_error = true;
            return Err(err);
        }

        if self.bytes_written >= self.max_disk_bytes {
            self.disk_limit_reached = true;
            return Ok(true);
        }

        Ok(false)
    }

    pub fn flush(&mut self) -> Result<(), std::io::Error> {
        if let Some(bucket) = self.active_bucket.as_mut() {
            if let Err(err) = bucket.writer.flush() {
                self.io_error = true;
                return Err(err);
            }
            self.lines_since_flush = 0;
        }
        Ok(())
    }

    pub fn finish(&mut self) -> Result<(), std::io::Error> {
        let res = self.flush();
        self.active_bucket = None;
        res
    }

    fn ensure_bucket(&mut self, epoch_ms: u64) -> Result<(), std::io::Error> {
        let target_key = utc_hour_bucket(epoch_ms);
        let needs_rotate = match self.active_bucket.as_ref() {
            Some(cur) => cur.key != target_key,
            None => true,
        };
        if !needs_rotate {
            return Ok(());
        }

        if let Some(mut old) = self.active_bucket.take() {
            old.writer.flush()?;
        }

        let file_path = self.session_dir.join(bucket_filename(target_key));
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(file_path)?;
        self.active_bucket = Some(ActiveBucket {
            key: target_key,
            writer: BufWriter::new(file),
        });
        self.lines_since_flush = 0;
        Ok(())
    }
}

/// Handles de communication vers l'écrivain NDJSON unique.
#[derive(Clone)]
pub struct WriterHandles {
    pub ctrl_tx: mpsc::Sender<WriterCommand>,
    pub data_tx: mpsc::Sender<ObservationRecord>,
}

/// Démarre la tâche écrivain unique et retourne ses canaux + `JoinHandle`.
pub fn spawn_writer(
    out_dir: PathBuf,
    session_id: String,
    max_disk_bytes: u64,
    clock: ClockOrigin,
    shutdown_tx: watch::Sender<Option<ShutdownReason>>,
) -> Result<(WriterHandles, PathBuf, tokio::task::JoinHandle<()>), std::io::Error> {
    let core = NdjsonWriterCore::new(&out_dir, session_id, max_disk_bytes)?;
    let session_dir = core.session_dir().to_path_buf();
    let (ctrl_tx, ctrl_rx) = mpsc::channel(CTRL_CHANNEL_CAPACITY);
    let (data_tx, data_rx) = mpsc::channel(DATA_CHANNEL_CAPACITY);

    let handle = tokio::spawn(run_writer_task(core, ctrl_rx, data_rx, clock, shutdown_tx));

    Ok((WriterHandles { ctrl_tx, data_tx }, session_dir, handle))
}

async fn run_writer_task(
    mut core: NdjsonWriterCore,
    mut ctrl_rx: mpsc::Receiver<WriterCommand>,
    mut data_rx: mpsc::Receiver<ObservationRecord>,
    clock: ClockOrigin,
    shutdown_tx: watch::Sender<Option<ShutdownReason>>,
) {
    let mut flush_interval = tokio::time::interval(Duration::from_millis(FLUSH_INTERVAL_MS));
    flush_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    let mut data_closed = false;

    loop {
        tokio::select! {
            biased;
            cmd = ctrl_rx.recv() => {
                match cmd {
                    Some(WriterCommand::Control(record)) => {
                        write_and_handle_status(&mut core, &clock, record, true, &shutdown_tx);
                    }
                    Some(WriterCommand::FlushAndFinish { mut end_record, ack }) => {
                        while let Ok(rec) = data_rx.try_recv() {
                            write_and_handle_status(&mut core, &clock, rec, false, &shutdown_tx);
                        }
                        if let ObservationRecord::SessionEnd { ref mut total_records, .. } = end_record {
                            *total_records = if core.io_error() {
                                core.records_written()
                            } else {
                                core.next_seq_id()
                            };
                        }
                        write_and_handle_status(&mut core, &clock, end_record, true, &shutdown_tx);
                        if core.finish().is_err() {
                            trigger_shutdown(&shutdown_tx, ShutdownReason::WriterIoError);
                        }
                        let _ = ack.send(WriterOutcome {
                            total_records: core.records_written(),
                            bytes_written: core.bytes_written(),
                            io_error: core.io_error(),
                            disk_limit_reached: core.disk_limit_reached(),
                        });
                        break;
                    }
                    None => {
                        while let Ok(rec) = data_rx.try_recv() {
                            write_and_handle_status(&mut core, &clock, rec, false, &shutdown_tx);
                        }
                        let _ = core.finish();
                        break;
                    }
                }
            }
            rec = data_rx.recv(), if !data_closed => {
                match rec {
                    Some(record) => {
                        write_and_handle_status(&mut core, &clock, record, false, &shutdown_tx);
                    }
                    None => {
                        data_closed = true;
                    }
                }
            }
            _ = flush_interval.tick() => {
                if core.flush().is_err() {
                    trigger_shutdown(&shutdown_tx, ShutdownReason::WriterIoError);
                }
            }
        }
    }
}

fn write_and_handle_status(
    core: &mut NdjsonWriterCore,
    clock: &ClockOrigin,
    record: ObservationRecord,
    force_write: bool,
    shutdown_tx: &watch::Sender<Option<ShutdownReason>>,
) {
    let mono_us = clock.mono_us();
    let epoch_ms = current_epoch_ms();
    match core.write_record(mono_us, epoch_ms, record, force_write) {
        Ok(true) => trigger_shutdown(shutdown_tx, ShutdownReason::DiskLimitReached),
        Ok(false) => {}
        Err(_) => trigger_shutdown(shutdown_tx, ShutdownReason::WriterIoError),
    }
}

#[cfg(test)]
mod tests {
    use domain::{ErrorCountSummary, FeedMetadata, TradingPair};

    use super::*;

    #[test]
    fn utc_hour_bucket_handles_midnight_and_leap_day() {
        assert_eq!(utc_hour_bucket(0), (1970, 1, 1, 0));
        assert_eq!(bucket_filename((1970, 1, 1, 0)), "19700101-00.ndjson");

        // 2000-02-29 23:59:59 UTC = 951868799 s
        let leap_eve = 951_868_799_000;
        assert_eq!(utc_hour_bucket(leap_eve), (2000, 2, 29, 23));
        assert_eq!(utc_hour_bucket(leap_eve + 1000), (2000, 3, 1, 0));
    }

    #[test]
    fn writer_core_rotates_hourly_assigns_seq_id_and_enforces_disk_limit() {
        let base =
            std::env::temp_dir().join(format!("observer_writer_test_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);

        let mut core = NdjsonWriterCore::new(&base, "sess-rot".to_string(), 600).unwrap();
        let pair = TradingPair::parse("AAA-BBB").unwrap();

        let rec1 = ObservationRecord::SessionStart {
            started_epoch_ms: 1_700_006_399_000, // 2023-11-14 23:59:59 UTC
            book_interval_ms: 200,
            trades_interval_ms: 1000,
            health_interval_secs: 60,
            depth: 20,
            duration_secs: Some(10),
            fail_fast: true,
            max_disk_bytes: 600,
            min_free_mib: 1,
            feeds: vec![FeedMetadata {
                label: "f1".to_string(),
                symbol: pair,
            }],
        };

        let hit1 = core
            .write_record(10, 1_700_006_399_000, rec1, true)
            .unwrap();
        assert!(!hit1);

        // Next record crosses UTC hour boundary -> rotates to 20231115-00.ndjson and hits 600B cap
        let rec2 = ObservationRecord::SessionEnd {
            ended_epoch_ms: 1_700_006_400_500, // 2023-11-15 00:00:00.500 UTC
            shutdown_reason: ShutdownReason::DiskLimitReached,
            total_records: 2,
            dropped_records: 0,
            fatal_feeds_count: 0,
            skipped_ticks: 0,
            error_counts: ErrorCountSummary::default(),
        };
        let hit2 = core
            .write_record(20, 1_700_006_400_500, rec2, true)
            .unwrap();
        assert!(hit2);
        assert!(core.disk_limit_reached());
        core.finish().unwrap();

        let f1 = std::fs::read_to_string(base.join("sess-rot/20231114-23.ndjson")).unwrap();
        let f2 = std::fs::read_to_string(base.join("sess-rot/20231115-00.ndjson")).unwrap();
        let env1: RecordEnvelope = serde_json::from_str(f1.trim()).unwrap();
        let env2: RecordEnvelope = serde_json::from_str(f2.trim()).unwrap();
        assert_eq!(env1.seq_id, 1);
        assert_eq!(env2.seq_id, 2);
        assert!(env1.is_valid());
        assert!(env2.is_valid());

        let _ = std::fs::remove_dir_all(&base);
    }
}
