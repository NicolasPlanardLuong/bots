//! Relecture streaming fail-closed de `<out_dir>/**/exec-*.ndjson`.
//!
//! Conforme à `REQ-EXE-002`, `REQ-TEL-001` et `ARCHITECTURE_PHASE2.md` §4.2.
//! - Lecture streaming `BufReader` avec tampon de ligne réutilisé (zéro chargement complet en RAM).
//! - Tri déterministe par `(session_id: &str, exec_filename: &str, seq_id: u64)` avec comparaison numérique `u64`.
//! - Rejet fail-closed de tout fichier tronqué/corrompu, JSON invalide, `exec_schema_version != 1`,
//!   `seq_id == 0` ou non strictement croissant dans un fichier, `session_id` invalide ou violation Nit 1.
//! - Indexation exclusive par `sub_account_id` (renommage `--feed` totalement neutre).

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};

use domain::TradingPair;
use engine_core::{
    ExecRecordError, ExecutionRecord, ExecutionRecordEnvelope, LatchScope, RoleAllocator,
};

use crate::env_loader::SubAccountId;

/// Erreurs fail-closed de la passe de relecture `exec-*.ndjson`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReplayScanError {
    Io(String),
    TruncatedFile {
        file_name: String,
        line_no: u64,
    },
    InvalidJson {
        file_name: String,
        line_no: u64,
    },
    RecordValidation {
        file_name: String,
        line_no: u64,
        error: ExecRecordError,
    },
    NonMonotonicSeqId {
        file_name: String,
        prev_seq_id: u64,
        seq_id: u64,
    },
    SessionIdMismatch {
        file_name: String,
        expected: String,
        found: String,
    },
    DuplicateRecordKey {
        session_id: String,
        file_name: String,
        seq_id: u64,
    },
    SeqIdOverflow,
}

impl fmt::Display for ReplayScanError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(kind) => write!(f, "replay_scan I/O error: {kind}"),
            Self::TruncatedFile { file_name, line_no } => {
                write!(f, "truncated NDJSON line in {file_name}:{line_no}")
            }
            Self::InvalidJson { file_name, line_no } => {
                write!(f, "invalid JSON in {file_name}:{line_no}")
            }
            Self::RecordValidation {
                file_name,
                line_no,
                error,
            } => write!(f, "invalid record in {file_name}:{line_no}: {error}"),
            Self::NonMonotonicSeqId {
                file_name,
                prev_seq_id,
                seq_id,
            } => write!(
                f,
                "non-monotonic seq_id in {file_name}: {seq_id} <= {prev_seq_id}"
            ),
            Self::SessionIdMismatch {
                file_name,
                expected,
                found,
            } => write!(
                f,
                "session_id mismatch in {file_name}: expected {expected}, found {found}"
            ),
            Self::DuplicateRecordKey {
                session_id,
                file_name,
                seq_id,
            } => write!(
                f,
                "duplicate record key ({session_id}, {file_name}, {seq_id})"
            ),
            Self::SeqIdOverflow => f.write_str("local_order_seq overflowed u64::MAX"),
        }
    }
}

impl std::error::Error for ReplayScanError {}

/// État minimal reconstruit au démarrage depuis `<out_dir>/**/exec-*.ndjson`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ReplayedState {
    pub files_scanned: usize,
    pub records_scanned: u64,
    pub next_local_order_seq: BTreeMap<SubAccountId, u64>,
    pub active_sticky_latches: BTreeSet<LatchScope>,
}

impl ReplayedState {
    /// Prochain `local_order_seq` monotone pour `sub_account_id` (`max + 1`, ou `1` si inconnu).
    #[inline]
    pub fn next_seq_for(&self, sub_account_id: &SubAccountId) -> u64 {
        self.next_local_order_seq
            .get(sub_account_id)
            .copied()
            .unwrap_or(1)
    }

    #[inline]
    pub fn global_kill_switch_active(&self) -> bool {
        self.active_sticky_latches
            .contains(&LatchScope::GlobalKillSwitch)
    }

    /// Liste triée des latchs `SubAccount` actifs.
    pub fn sub_account_latches(&self) -> Vec<SubAccountId> {
        let mut out = Vec::new();
        for scope in &self.active_sticky_latches {
            if let LatchScope::SubAccount { sub_account_id } = scope
                && let Ok(sa) = SubAccountId::parse(sub_account_id)
            {
                out.push(sa);
            }
        }
        out
    }

    /// Liste triée des latchs `Pair` actifs.
    pub fn pair_latches(&self) -> Vec<(SubAccountId, TradingPair)> {
        let mut out = Vec::new();
        for scope in &self.active_sticky_latches {
            if let LatchScope::Pair {
                sub_account_id,
                symbol,
            } = scope
                && let Ok(sa) = SubAccountId::parse(sub_account_id)
            {
                out.push((sa, symbol.clone()));
            }
        }
        out
    }

    /// Vérifie si `(sub_account_id, symbol)` est couvert par un latch `Pair`, `SubAccount` ou `GlobalKillSwitch`.
    pub fn is_pair_latched(&self, sub_account_id: &SubAccountId, symbol: &TradingPair) -> bool {
        self.global_kill_switch_active()
            || self
                .active_sticky_latches
                .contains(&LatchScope::SubAccount {
                    sub_account_id: sub_account_id.to_string(),
                })
            || self.active_sticky_latches.contains(&LatchScope::Pair {
                sub_account_id: sub_account_id.to_string(),
                symbol: symbol.clone(),
            })
    }

    /// Rejoue tous les latchs sticky reconstruits dans `engine_core::RoleAllocator`.
    pub fn apply_to_role_allocator(&self, allocator: &mut RoleAllocator, now_mono_us: u64) {
        for scope in &self.active_sticky_latches {
            let _ = allocator.apply_persisted_latch(scope, "persisted_sticky_latch", now_mono_us);
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum ReplayEventKind {
    OrderSeq {
        sub_account_id: SubAccountId,
        local_order_seq: u64,
    },
    LatchSet {
        scope: LatchScope,
    },
    LatchCleared {
        scope: LatchScope,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ReplayEvent {
    session_id: String,
    exec_filename: String,
    seq_id: u64,
    kind: ReplayEventKind,
}

fn is_exec_ndjson_name(name: &str) -> bool {
    name.starts_with("exec-") && name.ends_with(".ndjson")
}

fn collect_exec_files(dir: &Path, out: &mut Vec<(String, PathBuf)>) -> Result<(), ReplayScanError> {
    let entries = std::fs::read_dir(dir).map_err(|e| ReplayScanError::Io(e.kind().to_string()))?;
    for entry_res in entries {
        let entry = entry_res.map_err(|e| ReplayScanError::Io(e.kind().to_string()))?;
        let path = entry.path();
        let file_type = entry
            .file_type()
            .map_err(|e| ReplayScanError::Io(e.kind().to_string()))?;
        if file_type.is_dir() {
            collect_exec_files(&path, out)?;
        } else if file_type.is_file()
            && let Some(name) = path.file_name().and_then(|n| n.to_str())
            && is_exec_ndjson_name(name)
        {
            out.push((name.to_string(), path));
        }
    }
    Ok(())
}

/// Scanne récursivement `<out_dir>/**/exec-*.ndjson` en streaming `BufReader`,
/// trie par `(session_id, exec_filename, seq_id: u64)` et reconstruit `ReplayedState` fail-closed.
pub fn scan_exec_dir(out_dir: &Path) -> Result<ReplayedState, ReplayScanError> {
    if !out_dir.exists() {
        return Ok(ReplayedState::default());
    }

    let mut files = Vec::new();
    collect_exec_files(out_dir, &mut files)?;
    files.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));

    let mut events: Vec<ReplayEvent> = Vec::new();
    let mut records_scanned: u64 = 0;
    let mut line_buf = String::with_capacity(4096);

    for (file_name, path) in &files {
        let file = File::open(path).map_err(|e| ReplayScanError::Io(e.kind().to_string()))?;
        let mut reader = BufReader::new(file);
        let mut line_no: u64 = 0;
        let mut prev_seq_id: Option<u64> = None;
        let mut file_session_id: Option<String> = None;

        loop {
            line_buf.clear();
            let bytes_read = reader
                .read_line(&mut line_buf)
                .map_err(|e| ReplayScanError::Io(e.kind().to_string()))?;
            if bytes_read == 0 {
                break;
            }
            line_no = line_no.saturating_add(1);

            if !line_buf.ends_with('\n') {
                return Err(ReplayScanError::TruncatedFile {
                    file_name: file_name.clone(),
                    line_no,
                });
            }

            let trimmed = line_buf.trim_end_matches(['\n', '\r']);
            if trimmed.is_empty() {
                return Err(ReplayScanError::InvalidJson {
                    file_name: file_name.clone(),
                    line_no,
                });
            }

            let envelope: ExecutionRecordEnvelope =
                serde_json::from_str(trimmed).map_err(|_| ReplayScanError::InvalidJson {
                    file_name: file_name.clone(),
                    line_no,
                })?;

            // Validation stricte (exec_schema_version == 1, seq_id >= 1, session_id 38 chars, Nit 1, zéro NaN/Inf).
            envelope
                .validate(false)
                .map_err(|error| ReplayScanError::RecordValidation {
                    file_name: file_name.clone(),
                    line_no,
                    error,
                })?;

            if let Some(prev) = prev_seq_id
                && envelope.seq_id <= prev
            {
                return Err(ReplayScanError::NonMonotonicSeqId {
                    file_name: file_name.clone(),
                    prev_seq_id: prev,
                    seq_id: envelope.seq_id,
                });
            }
            prev_seq_id = Some(envelope.seq_id);

            match &file_session_id {
                Some(expected) if expected != &envelope.session_id => {
                    return Err(ReplayScanError::SessionIdMismatch {
                        file_name: file_name.clone(),
                        expected: expected.clone(),
                        found: envelope.session_id,
                    });
                }
                None => file_session_id = Some(envelope.session_id.clone()),
                _ => {}
            }

            records_scanned = records_scanned.saturating_add(1);

            match envelope.record {
                ExecutionRecord::OrderIntent {
                    local_order_seq, ..
                }
                | ExecutionRecord::OrderLifecycleEvent {
                    local_order_seq, ..
                } => {
                    if let Some(sa_raw) = envelope.sub_account_id {
                        let sub_account_id = SubAccountId::parse(&sa_raw).map_err(|_| {
                            ReplayScanError::RecordValidation {
                                file_name: file_name.clone(),
                                line_no,
                                error: ExecRecordError::InvalidSubAccountId,
                            }
                        })?;
                        events.push(ReplayEvent {
                            session_id: envelope.session_id,
                            exec_filename: file_name.clone(),
                            seq_id: envelope.seq_id,
                            kind: ReplayEventKind::OrderSeq {
                                sub_account_id,
                                local_order_seq,
                            },
                        });
                    }
                }
                ExecutionRecord::StickyLatchSet { scope, .. } => {
                    events.push(ReplayEvent {
                        session_id: envelope.session_id,
                        exec_filename: file_name.clone(),
                        seq_id: envelope.seq_id,
                        kind: ReplayEventKind::LatchSet { scope },
                    });
                }
                ExecutionRecord::StickyLatchCleared { scope, .. } => {
                    events.push(ReplayEvent {
                        session_id: envelope.session_id,
                        exec_filename: file_name.clone(),
                        seq_id: envelope.seq_id,
                        kind: ReplayEventKind::LatchCleared { scope },
                    });
                }
                _ => {}
            }
        }
    }

    // Tri chronologique déterministe : (session_id, exec_filename, seq_id: u64 numérique).
    events.sort_by(|a, b| {
        a.session_id
            .cmp(&b.session_id)
            .then_with(|| a.exec_filename.cmp(&b.exec_filename))
            .then_with(|| a.seq_id.cmp(&b.seq_id))
    });

    // Détection fail-closed de toute clé (session_id, exec_filename, seq_id) dupliquée.
    for pair in events.windows(2) {
        if let (Some(prev), Some(cur)) = (pair.first(), pair.get(1))
            && prev.session_id == cur.session_id
            && prev.exec_filename == cur.exec_filename
            && prev.seq_id == cur.seq_id
        {
            return Err(ReplayScanError::DuplicateRecordKey {
                session_id: cur.session_id.clone(),
                file_name: cur.exec_filename.clone(),
                seq_id: cur.seq_id,
            });
        }
    }

    let mut next_local_order_seq: BTreeMap<SubAccountId, u64> = BTreeMap::new();
    let mut active_sticky_latches: BTreeSet<LatchScope> = BTreeSet::new();

    for ev in events {
        match ev.kind {
            ReplayEventKind::OrderSeq {
                sub_account_id,
                local_order_seq,
            } => {
                let next = local_order_seq
                    .checked_add(1)
                    .ok_or(ReplayScanError::SeqIdOverflow)?;
                let entry = next_local_order_seq.entry(sub_account_id).or_insert(1);
                *entry = (*entry).max(next);
            }
            ReplayEventKind::LatchSet { scope } => {
                active_sticky_latches.insert(scope);
            }
            ReplayEventKind::LatchCleared { scope } => {
                active_sticky_latches.remove(&scope);
            }
        }
    }

    Ok(ReplayedState {
        files_scanned: files.len(),
        records_scanned,
        next_local_order_seq,
        active_sticky_latches,
    })
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::io::Write;
    use std::sync::atomic::{AtomicU64, Ordering};

    use domain::FixedDecimal;
    use engine_core::{
        EXEC_SCHEMA_VERSION, ExecOrderSide, OrderIntentKind, PairKey, PairRoleState,
    };

    use super::*;

    const SA_1: &str = "sa_0123456789abcdef0123456789abcdef";
    const SA_2: &str = "sa_fedcba9876543210fedcba9876543210";
    const SESS_1: &str = "20261225T100000.000Z-p0000000100-n0001";
    const SESS_2: &str = "20261225T100000.000Z-p0000000100-n0002";
    static NEXT_TMP_ID: AtomicU64 = AtomicU64::new(1);

    struct TempDir {
        path: PathBuf,
    }

    impl TempDir {
        fn new(label: &str) -> Self {
            let id = NEXT_TMP_ID.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "engine_replay_scan_{label}_{}_{}",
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

    fn write_env_line(path: &Path, env: &ExecutionRecordEnvelope) {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).unwrap();
        }
        let line = env.to_ndjson_line(false).unwrap();
        let mut f = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .unwrap();
        writeln!(f, "{line}").unwrap();
    }

    fn mk_env(
        session_id: &str,
        seq_id: u64,
        sub_account_id: Option<&str>,
        feed_label: Option<&str>,
        record: ExecutionRecord,
    ) -> ExecutionRecordEnvelope {
        ExecutionRecordEnvelope {
            exec_schema_version: EXEC_SCHEMA_VERSION,
            session_id: session_id.to_string(),
            seq_id,
            mono_us: seq_id * 1000,
            epoch_ms: 1_700_000_000_000 + seq_id,
            sub_account_id: sub_account_id.map(str::to_string),
            feed_label: feed_label.map(str::to_string),
            record,
        }
    }

    #[test]
    fn sorts_numerically_by_seq_id_and_ignores_feed_label_rename() {
        let tmp = TempDir::new("numeric_sort");
        let p_aaa = TradingPair::parse("AAA-BBB").unwrap();
        let p_ccc = TradingPair::parse("CCC-BBB").unwrap();

        // In session 1: seq 9 sets Pair latch; seq 10 clears it!
        // Lexicographic ordering ("10" < "9") would wrongly leave the latch active.
        let f1 = tmp.path.join(SESS_1).join("exec-20261225-10.ndjson");
        write_env_line(
            &f1,
            &mk_env(
                SESS_1,
                9,
                Some(SA_1),
                Some("old_feed_name"),
                ExecutionRecord::StickyLatchSet {
                    scope: LatchScope::Pair {
                        sub_account_id: SA_1.to_string(),
                        symbol: p_aaa.clone(),
                    },
                    reason: "place_order_404_sticky".to_string(),
                    ts_ms: 100,
                },
            ),
        );
        write_env_line(
            &f1,
            &mk_env(
                SESS_1,
                10,
                Some(SA_1),
                Some("renamed_feed"),
                ExecutionRecord::StickyLatchCleared {
                    scope: LatchScope::Pair {
                        sub_account_id: SA_1.to_string(),
                        symbol: p_aaa.clone(),
                    },
                    ack_flag: "--ack-quarantine".to_string(),
                    ts_ms: 101,
                },
            ),
        );
        write_env_line(
            &f1,
            &mk_env(
                SESS_1,
                11,
                Some(SA_1),
                Some("old_feed_name"),
                ExecutionRecord::OrderIntent {
                    symbol: p_aaa.clone(),
                    client_order_id: "550e8400-e29b-41d4-a716-446655440001".to_string(),
                    parent_client_order_id: None,
                    local_order_seq: 41,
                    intent_kind: OrderIntentKind::Place,
                    side: ExecOrderSide::Buy,
                    price: Some(FixedDecimal::parse("10.0").unwrap()),
                    quantity: Some(FixedDecimal::parse("1.0").unwrap()),
                    post_only_instruction: Some("post_only".to_string()),
                    reduce_only: false,
                    t_intent_mono_us: 11_000,
                    intent_ts_ms: 110,
                },
            ),
        );

        // Session 2 sets SubAccount latch for SA_2, Pair latch for SA_1/CCC-BBB, and GlobalKillSwitch.
        // Also tests renamed feed label on SA_1 does not reset local_order_seq.
        let f2 = tmp.path.join(SESS_2).join("exec-20261225-10.ndjson");
        write_env_line(
            &f2,
            &mk_env(
                SESS_2,
                1,
                Some(SA_1),
                Some("completely_different_label"),
                ExecutionRecord::StickyLatchSet {
                    scope: LatchScope::Pair {
                        sub_account_id: SA_1.to_string(),
                        symbol: p_ccc.clone(),
                    },
                    reason: "startup_orphan_quarantine_sticky".to_string(),
                    ts_ms: 200,
                },
            ),
        );
        write_env_line(
            &f2,
            &mk_env(
                SESS_2,
                2,
                Some(SA_2),
                Some("feed_b"),
                ExecutionRecord::StickyLatchSet {
                    scope: LatchScope::SubAccount {
                        sub_account_id: SA_2.to_string(),
                    },
                    reason: "private_trades_schema_error_sticky".to_string(),
                    ts_ms: 201,
                },
            ),
        );
        write_env_line(
            &f2,
            &mk_env(
                SESS_2,
                3,
                None,
                None,
                ExecutionRecord::StickyLatchSet {
                    scope: LatchScope::GlobalKillSwitch,
                    reason: "kill_switch_global_sticky".to_string(),
                    ts_ms: 202,
                },
            ),
        );

        let state = scan_exec_dir(&tmp.path).unwrap();
        assert_eq!(state.files_scanned, 2);
        assert_eq!(state.records_scanned, 6);

        let sa1 = SubAccountId::parse(SA_1).unwrap();
        let sa2 = SubAccountId::parse(SA_2).unwrap();
        assert_eq!(state.next_seq_for(&sa1), 42);
        assert_eq!(state.next_seq_for(&sa2), 1);

        assert!(state.global_kill_switch_active());
        assert_eq!(state.sub_account_latches(), vec![sa2.clone()]);
        assert_eq!(state.pair_latches(), vec![(sa1.clone(), p_ccc.clone())]);

        // Clearing Pair (9->10) must NOT remain active, and applying to RoleAllocator respects exact scopes.
        let mut alloc = RoleAllocator::new(vec![
            (
                PairKey::new(SA_1, p_aaa.clone()),
                Some("renamed".to_string()),
                false,
            ),
            (
                PairKey::new(SA_1, p_ccc.clone()),
                Some("renamed_c".to_string()),
                false,
            ),
            (
                PairKey::new(SA_2, p_aaa.clone()),
                Some("other_sa".to_string()),
                false,
            ),
        ]);
        state.apply_to_role_allocator(&mut alloc, 5000);
        assert!(alloc.global_kill_switch_latched());
        assert_eq!(
            alloc.state(&PairKey::new(SA_1, p_ccc)),
            Some(PairRoleState::Quarantined)
        );
        assert_eq!(
            alloc.state(&PairKey::new(SA_2, p_aaa.clone())),
            Some(PairRoleState::Quarantined)
        );
    }

    #[test]
    fn rejects_truncated_corrupt_bad_schema_non_monotonic_and_nit1_violations() {
        // Absent dir returns empty default state.
        let missing = std::env::temp_dir().join("engine_replay_scan_definitely_missing_xyz");
        let _ = fs::remove_dir_all(&missing);
        assert_eq!(scan_exec_dir(&missing).unwrap(), ReplayedState::default());

        // Truncated line (missing trailing newline).
        let t1 = TempDir::new("trunc");
        let f1 = t1.path.join(SESS_1).join("exec-20261225-10.ndjson");
        fs::create_dir_all(f1.parent().unwrap()).unwrap();
        fs::write(&f1, "{\"exec_schema_version\":1").unwrap();
        assert!(matches!(
            scan_exec_dir(&t1.path),
            Err(ReplayScanError::TruncatedFile { .. })
        ));

        // Invalid JSON.
        let t2 = TempDir::new("bad_json");
        let f2 = t2.path.join(SESS_1).join("exec-20261225-10.ndjson");
        fs::create_dir_all(f2.parent().unwrap()).unwrap();
        fs::write(&f2, "{bad json}\n").unwrap();
        assert!(matches!(
            scan_exec_dir(&t2.path),
            Err(ReplayScanError::InvalidJson { .. })
        ));

        // Wrong exec_schema_version.
        let t3 = TempDir::new("bad_ver");
        let f3 = t3.path.join(SESS_1).join("exec-20261225-10.ndjson");
        let mut bad_ver = mk_env(
            SESS_1,
            1,
            None,
            None,
            ExecutionRecord::StickyLatchSet {
                scope: LatchScope::GlobalKillSwitch,
                reason: "ks".to_string(),
                ts_ms: 1,
            },
        );
        bad_ver.exec_schema_version = 2;
        fs::create_dir_all(f3.parent().unwrap()).unwrap();
        fs::write(
            &f3,
            format!("{}\n", serde_json::to_string(&bad_ver).unwrap()),
        )
        .unwrap();
        assert!(matches!(
            scan_exec_dir(&t3.path),
            Err(ReplayScanError::RecordValidation {
                error: ExecRecordError::InvalidSchemaVersion(2),
                ..
            })
        ));

        // Non-monotonic seq_id within same file.
        let t4 = TempDir::new("non_mono");
        let f4 = t4.path.join(SESS_1).join("exec-20261225-10.ndjson");
        let e1 = mk_env(
            SESS_1,
            5,
            None,
            None,
            ExecutionRecord::StickyLatchSet {
                scope: LatchScope::GlobalKillSwitch,
                reason: "ks".to_string(),
                ts_ms: 1,
            },
        );
        let e2 = mk_env(
            SESS_1,
            5,
            None,
            None,
            ExecutionRecord::StickyLatchCleared {
                scope: LatchScope::GlobalKillSwitch,
                ack_flag: "--ack-kill-switch".to_string(),
                ts_ms: 2,
            },
        );
        write_env_line(&f4, &e1);
        write_env_line(&f4, &e2);
        assert!(matches!(
            scan_exec_dir(&t4.path),
            Err(ReplayScanError::NonMonotonicSeqId {
                prev_seq_id: 5,
                seq_id: 5,
                ..
            })
        ));

        // Nit 1 violation: GlobalKillSwitch with Some(sub_account_id).
        let t5 = TempDir::new("nit1");
        let f5 = t5.path.join(SESS_1).join("exec-20261225-10.ndjson");
        let bad_nit1 = mk_env(
            SESS_1,
            1,
            Some(SA_1),
            None,
            ExecutionRecord::StickyLatchSet {
                scope: LatchScope::GlobalKillSwitch,
                reason: "ks".to_string(),
                ts_ms: 1,
            },
        );
        fs::create_dir_all(f5.parent().unwrap()).unwrap();
        fs::write(
            &f5,
            format!("{}\n", serde_json::to_string(&bad_nit1).unwrap()),
        )
        .unwrap();
        assert!(matches!(
            scan_exec_dir(&t5.path),
            Err(ReplayScanError::RecordValidation {
                error: ExecRecordError::SubAccountScopeMismatch { .. },
                ..
            })
        ));

        // seq_id == 0 rejected.
        let t6 = TempDir::new("zero_seq");
        let f6 = t6.path.join(SESS_1).join("exec-20261225-10.ndjson");
        let zero_seq = mk_env(
            SESS_1,
            0,
            None,
            None,
            ExecutionRecord::StickyLatchSet {
                scope: LatchScope::GlobalKillSwitch,
                reason: "ks".to_string(),
                ts_ms: 1,
            },
        );
        fs::create_dir_all(f6.parent().unwrap()).unwrap();
        fs::write(
            &f6,
            format!("{}\n", serde_json::to_string(&zero_seq).unwrap()),
        )
        .unwrap();
        assert!(matches!(
            scan_exec_dir(&t6.path),
            Err(ReplayScanError::RecordValidation {
                error: ExecRecordError::InvalidSeqId(0),
                ..
            })
        ));
    }
}
