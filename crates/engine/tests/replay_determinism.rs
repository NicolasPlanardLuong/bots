//! Test d'intégration déterminisme `--replay` multi-paires (`REQ-EXE-009`, `REQ-OPS2-005`).
//!
//! Deux exécutions `--replay` identiques sur la même session Phase 1 synthétique doivent produire
//! des séquences `RoleAssignmentSnapshot` et `StrategyDecision` strictement identiques
//! (hors horodatages muraux / `session_id`), zéro appel réseau, zéro fill/PnL simulé.

use std::fs;
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use domain::{
    BookLevelRecord, FixedDecimal, ObservationRecord, PairRules, PairStatus, RecordEnvelope,
    SCHEMA_VERSION, TradeSide, TradingPair,
};
use engine::cli::{CliAction, parse_args};
use engine::replay_scan::{ReplayScanError, scan_exec_dir};
use engine::runtime::run_engine;
use engine::startup::StartupOptions;
use engine_core::{ExecRecordError, ExecutionRecord, ExecutionRecordEnvelope};
use support::time::{current_epoch_ms, utc_hour_bucket};

static NEXT_TMP_ID: AtomicU64 = AtomicU64::new(1);

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(label: &str) -> Self {
        let id = NEXT_TMP_ID.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "engine_replay_det_{label}_{}_{}",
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

fn write_phase1_line(path: &Path, env: &RecordEnvelope) {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).unwrap();
    }
    let mut f = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .unwrap();
    writeln!(f, "{}", serde_json::to_string(env).unwrap()).unwrap();
}

fn build_synthetic_phase1_session(dir: &Path) {
    let file = dir
        .join("20261225T100000.000Z-p00001-n1")
        .join("20261225-10.ndjson");
    let aaa = TradingPair::parse("AAA-QQQ").unwrap();
    let bbb = TradingPair::parse("BBB-QQQ").unwrap();
    let base_epoch = 1_750_000_000_000u64;
    let mut seq = 1u64;

    for i in 0..40u64 {
        let t_ms = base_epoch + i * 200;
        let t_us = i * 200_000 + 1_000;
        let bid_a = format!("100.{:02}", (i % 5));
        let ask_a = format!("100.{:02}", 10 + (i % 5));
        let bid_b = format!("50.{:02}", (i % 4));
        let ask_b = format!("50.{:02}", 8 + (i % 4));

        for (label, sym, bid, ask) in [
            ("feed_a", aaa.clone(), bid_a, ask_a),
            ("feed_b", bbb.clone(), bid_b, ask_b),
        ] {
            write_phase1_line(
                &file,
                &RecordEnvelope {
                    schema_version: SCHEMA_VERSION,
                    session_id: "20261225T100000.000Z-p00001-n1".into(),
                    seq_id: seq,
                    mono_us: t_us,
                    epoch_ms: t_ms,
                    record: ObservationRecord::OrderBookSample {
                        feed_label: label.into(),
                        symbol: sym,
                        tick_seq_id: i + 1,
                        t_tick_mono_us: t_us,
                        t_send_mono_us: t_us,
                        t_recv_mono_us: t_us + 25_000,
                        t_send_epoch_ms: t_ms,
                        t_recv_epoch_ms: t_ms + 25,
                        venue_ts_ms: Some(t_ms + 12),
                        depth_limit: 5,
                        bids: vec![BookLevelRecord {
                            price: bid,
                            quantity: "1.5".into(),
                            order_count: None,
                            published_at: None,
                        }],
                        asks: vec![BookLevelRecord {
                            price: ask,
                            quantity: "1.5".into(),
                            order_count: None,
                            published_at: None,
                        }],
                    },
                },
            );
            seq += 1;
        }

        if i % 4 == 0 {
            write_phase1_line(
                &file,
                &RecordEnvelope {
                    schema_version: SCHEMA_VERSION,
                    session_id: "20261225T100000.000Z-p00001-n1".into(),
                    seq_id: seq,
                    mono_us: t_us + 50_000,
                    epoch_ms: t_ms + 50,
                    record: ObservationRecord::TradeSample {
                        feed_label: "feed_a".into(),
                        symbol: aaa.clone(),
                        t_send_mono_us: t_us + 40_000,
                        t_recv_mono_us: t_us + 50_000,
                        t_send_epoch_ms: t_ms + 40,
                        t_recv_epoch_ms: t_ms + 50,
                        venue_ts_ms: Some(t_ms + 45),
                        timestamp: t_ms + 45,
                        trade_id: Some(format!("tr-{i}")),
                        price: "100.05".into(),
                        quantity: "0.2".into(),
                        side: Some(if i % 8 == 0 {
                            TradeSide::Buy
                        } else {
                            TradeSide::Sell
                        }),
                        published_at: None,
                    },
                },
            );
            seq += 1;
        }
    }
}

fn list_exec_files(out_dir: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    fn walk(d: &Path, out: &mut Vec<PathBuf>) {
        if let Ok(rd) = fs::read_dir(d) {
            for e in rd.flatten() {
                let p = e.path();
                if p.is_dir() {
                    walk(&p, out);
                } else if p
                    .file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| n.starts_with("exec-") && n.ends_with(".ndjson"))
                {
                    out.push(p);
                }
            }
        }
    }
    walk(out_dir, &mut files);
    files.sort();
    files
}

fn load_exec_envelopes(out_dir: &Path) -> Vec<ExecutionRecordEnvelope> {
    let files = list_exec_files(out_dir);
    let mut envs = Vec::new();
    for f in files {
        let content = fs::read_to_string(f).unwrap();
        for line in content.lines() {
            if !line.trim().is_empty() {
                let env: ExecutionRecordEnvelope = serde_json::from_str(line).unwrap();
                env.validate(true).unwrap();
                envs.push(env);
            }
        }
    }
    envs
}

fn assert_replay_envelope_sequence(envs: &[ExecutionRecordEnvelope]) {
    let first = envs.first().expect("expected non-empty replay output");
    let sid = &first.session_id;
    for (expected_seq, env) in (1u64..).zip(envs.iter()) {
        assert_eq!(&env.session_id, sid, "session_id must stay constant");
        assert_eq!(env.seq_id, expected_seq, "seq_id must be contiguous 1..=N");
    }
}

fn assert_replay_exec_files_follow_session_epoch(out_dir: &Path, expected_start_epoch_ms: u64) {
    let files = list_exec_files(out_dir);
    assert!(
        !files.is_empty(),
        "expected at least one exec-*.ndjson file"
    );
    let expected_bucket = utc_hour_bucket(expected_start_epoch_ms);
    let expected_name = format!(
        "exec-{:04}{:02}{:02}-{:02}.ndjson",
        expected_bucket.0, expected_bucket.1, expected_bucket.2, expected_bucket.3
    );
    let wall_bucket = utc_hour_bucket(current_epoch_ms());
    let wall_date_prefix = format!(
        "exec-{:04}{:02}{:02}-",
        wall_bucket.0, wall_bucket.1, wall_bucket.2
    );
    for f in &files {
        let name = f.file_name().and_then(|n| n.to_str()).unwrap();
        assert!(
            !name.starts_with(&wall_date_prefix),
            "unexpected wall-clock exec file created in --replay: {name}"
        );
        assert_eq!(name, expected_name, "unexpected replay exec bucket {name}");
    }
}

fn load_exec_records(out_dir: &Path) -> Vec<ExecutionRecord> {
    load_exec_envelopes(out_dir)
        .into_iter()
        .map(|e| e.record)
        .collect()
}

fn build_high_volume_phase1_session(dir: &Path, ticks_per_pair: u64) {
    let session_dir = dir.join("20261225T110000.000Z-p00002-n1");
    fs::create_dir_all(&session_dir).unwrap();
    let file_path = session_dir.join("20261225-11.ndjson");
    let mut writer = BufWriter::new(fs::File::create(file_path).unwrap());

    let aaa = TradingPair::parse("AAA-QQQ").unwrap();
    let bbb = TradingPair::parse("BBB-QQQ").unwrap();
    let base_epoch = 1_750_000_000_000u64;
    let sid = "20261225T110000.000Z-p00002-n1".to_string();
    let mut seq = 1u64;

    let mut emit = |env: &RecordEnvelope| {
        writeln!(writer, "{}", serde_json::to_string(env).unwrap()).unwrap();
    };

    // Emit PairRulesSnapshot with distinctive price_step = 0.05 (vs fallback 0.0001).
    for (label, sym, p_step) in [
        ("feed_a", aaa.clone(), "0.05"),
        ("feed_b", bbb.clone(), "0.02"),
    ] {
        let rules = PairRules::new(
            sym.clone(),
            FixedDecimal::parse("0.01").unwrap(),
            FixedDecimal::parse(p_step).unwrap(),
            FixedDecimal::parse("0.01").unwrap(),
            FixedDecimal::parse("0.01").unwrap(),
            FixedDecimal::parse("0.50").unwrap(),
            PairStatus::Active,
        )
        .unwrap();
        emit(&RecordEnvelope {
            schema_version: SCHEMA_VERSION,
            session_id: sid.clone(),
            seq_id: seq,
            mono_us: 100,
            epoch_ms: base_epoch,
            record: ObservationRecord::PairRulesSnapshot {
                feed_label: label.into(),
                symbol: sym,
                venue_ts_ms: Some(base_epoch),
                rules,
                raw_payload_json: "{}".into(),
            },
        });
        seq += 1;
    }

    for i in 0..ticks_per_pair {
        let t_ms = base_epoch + (i + 1) * 200;
        let t_us = (i + 1) * 200_000 + 1_000;
        let off = i % 3;
        let bid_a = format!("100.{:02}", off * 5);
        let ask_a = format!("100.{:02}", off * 5 + 20); // spread = 0.20 => 4 ticks at step 0.05 (vs 2000 at 0.0001)
        let bid_b = format!("50.{:02}", off * 2);
        let ask_b = format!("50.{:02}", off * 2 + 10); // spread = 0.10 => 5 ticks at step 0.02 (vs 1000 at 0.0001)

        for (label, sym, bid, ask) in [
            ("feed_a", aaa.clone(), bid_a, ask_a),
            ("feed_b", bbb.clone(), bid_b, ask_b),
        ] {
            emit(&RecordEnvelope {
                schema_version: SCHEMA_VERSION,
                session_id: sid.clone(),
                seq_id: seq,
                mono_us: t_us,
                epoch_ms: t_ms,
                record: ObservationRecord::OrderBookSample {
                    feed_label: label.into(),
                    symbol: sym,
                    tick_seq_id: i + 1,
                    t_tick_mono_us: t_us,
                    t_send_mono_us: t_us,
                    t_recv_mono_us: t_us + 15_000,
                    t_send_epoch_ms: t_ms,
                    t_recv_epoch_ms: t_ms + 15,
                    venue_ts_ms: Some(t_ms + 8),
                    depth_limit: 5,
                    bids: vec![BookLevelRecord {
                        price: bid,
                        quantity: "2.0".into(),
                        order_count: None,
                        published_at: None,
                    }],
                    asks: vec![BookLevelRecord {
                        price: ask,
                        quantity: "2.0".into(),
                        order_count: None,
                        published_at: None,
                    }],
                },
            });
            seq += 1;
        }
    }
    writer.flush().unwrap();
}

#[tokio::test]
async fn double_replay_produces_identical_role_snapshots_and_strategy_decisions() {
    let tmp = TempDir::new("double");
    let session_dir = tmp.path.join("phase1");
    build_synthetic_phase1_session(&session_dir);
    let out1 = tmp.path.join("out1");
    let out2 = tmp.path.join("out2");

    let run_once = |out_dir: &Path| {
        let session_s = session_dir.display().to_string();
        let out_s = out_dir.display().to_string();
        async move {
            let CliAction::Run(args) = parse_args(vec![
                "--replay".into(),
                "--feed".into(),
                "f1:AAA-QQQ:unused.env".into(),
                "--sensor-feed".into(),
                "s1:BBB-QQQ:unused.env".into(),
                "--bootstrap-dir".into(),
                session_s,
                "--out-dir".into(),
                out_s,
                "--min-free-mib".into(),
                "256".into(),
            ])
            .unwrap() else {
                panic!("expected Run");
            };
            let summary = run_engine(*args, StartupOptions::default(), None)
                .await
                .unwrap();
            assert_eq!(summary.exit_code(), 0);
            assert_eq!(summary.dropped_records, 0);
        }
    };

    run_once(&out1).await;
    run_once(&out2).await;

    assert_replay_exec_files_follow_session_epoch(&out1, 1_750_000_000_000);
    assert_replay_exec_files_follow_session_epoch(&out2, 1_750_000_000_000);

    let e1 = load_exec_envelopes(&out1);
    assert_replay_envelope_sequence(&e1);
    // `replay_scan::scan_exec_dir` enforces Nit 1 (`validate(false)`), so it rejects `--replay` output.
    assert!(matches!(
        scan_exec_dir(&out1),
        Err(ReplayScanError::RecordValidation {
            error: ExecRecordError::SubAccountScopeMismatch { .. },
            ..
        })
    ));
    let start1 = e1.first().unwrap();
    assert!(matches!(start1.record, ExecutionRecord::EngineStart { .. }));
    assert_eq!(start1.epoch_ms, 1_750_000_000_000);
    let snap_v1 = e1.get(1).unwrap();
    assert!(matches!(
        snap_v1.record,
        ExecutionRecord::RoleAssignmentSnapshot { version: 1, .. }
    ));
    assert_eq!(snap_v1.epoch_ms, 1_750_000_000_000);
    let end1 = e1.last().unwrap();
    assert_eq!(end1.epoch_ms, 1_750_000_007_825);
    assert!(matches!(
        end1.record,
        ExecutionRecord::EngineEnd {
            ended_epoch_ms: 1_750_000_007_825,
            ..
        }
    ));

    let r1: Vec<ExecutionRecord> = e1.into_iter().map(|e| e.record).collect();
    let r2 = load_exec_records(&out2);

    let snaps1: Vec<_> = r1
        .iter()
        .filter(|r| matches!(r, ExecutionRecord::RoleAssignmentSnapshot { .. }))
        .collect();
    let snaps2: Vec<_> = r2
        .iter()
        .filter(|r| matches!(r, ExecutionRecord::RoleAssignmentSnapshot { .. }))
        .collect();
    assert!(!snaps1.is_empty());
    assert_eq!(snaps1, snaps2);

    let decs1: Vec<_> = r1
        .iter()
        .filter(|r| matches!(r, ExecutionRecord::StrategyDecision { .. }))
        .collect();
    let decs2: Vec<_> = r2
        .iter()
        .filter(|r| matches!(r, ExecutionRecord::StrategyDecision { .. }))
        .collect();
    assert!(!decs1.is_empty());
    assert_eq!(decs1, decs2);

    // Zero simulated fills, intents or sticky latches in --replay.
    for rec in &r1 {
        assert!(!matches!(
            rec,
            ExecutionRecord::OrderIntent { .. }
                | ExecutionRecord::OrderLifecycleEvent { .. }
                | ExecutionRecord::OwnFillEvent { .. }
                | ExecutionRecord::OwnMarkoutEvent { .. }
                | ExecutionRecord::StickyLatchSet { .. }
                | ExecutionRecord::StickyLatchCleared { .. }
        ));
    }
}

#[tokio::test]
async fn high_volume_replay_over_5000_books_has_zero_drops_consumes_pair_rules_and_is_deterministic()
 {
    let tmp = TempDir::new("high_vol");
    let session_dir = tmp.path.join("phase1");
    // 2_600 ticks * 2 pairs = 5_200 OrderBookSample (> 5_000) -> 5_200 StrategyDecision (> 4_096 WAL cap).
    build_high_volume_phase1_session(&session_dir, 2_600);
    let out1 = tmp.path.join("out1");
    let out2 = tmp.path.join("out2");

    let run_once = |out_dir: &Path| {
        let session_s = session_dir.display().to_string();
        let out_s = out_dir.display().to_string();
        async move {
            let CliAction::Run(args) = parse_args(vec![
                "--replay".into(),
                "--feed".into(),
                "f1:AAA-QQQ:unused.env".into(),
                "--sensor-feed".into(),
                "s1:BBB-QQQ:unused.env".into(),
                "--bootstrap-dir".into(),
                session_s,
                "--out-dir".into(),
                out_s,
                "--min-free-mib".into(),
                "256".into(),
            ])
            .unwrap() else {
                panic!("expected Run");
            };
            let summary = run_engine(*args, StartupOptions::default(), None)
                .await
                .unwrap();
            assert_eq!(summary.exit_code(), 0);
            assert_eq!(summary.dropped_records, 0);
            summary
        }
    };

    let s1 = run_once(&out1).await;
    let s2 = run_once(&out2).await;
    assert_eq!(s1.dropped_records, 0);
    assert_eq!(s2.dropped_records, 0);
    assert_eq!(s1.total_records, s2.total_records);

    assert_replay_exec_files_follow_session_epoch(&out1, 1_750_000_000_000);
    assert_replay_exec_files_follow_session_epoch(&out2, 1_750_000_000_000);

    let e1 = load_exec_envelopes(&out1);
    let e2 = load_exec_envelopes(&out2);
    assert_eq!(e1.len() as u64, s1.total_records);
    assert_eq!(e2.len() as u64, s2.total_records);
    assert_replay_envelope_sequence(&e1);
    assert_replay_envelope_sequence(&e2);
    assert!(matches!(
        scan_exec_dir(&out1),
        Err(ReplayScanError::RecordValidation {
            error: ExecRecordError::SubAccountScopeMismatch { .. },
            ..
        })
    ));

    let normalize_event = |e: &ExecutionRecordEnvelope| -> String {
        let mut copy = e.clone();
        copy.session_id.clear();
        serde_json::to_string(&copy).unwrap()
    };

    let snaps1: Vec<String> = e1
        .iter()
        .filter(|e| matches!(e.record, ExecutionRecord::RoleAssignmentSnapshot { .. }))
        .map(normalize_event)
        .collect();
    let snaps2: Vec<String> = e2
        .iter()
        .filter(|e| matches!(e.record, ExecutionRecord::RoleAssignmentSnapshot { .. }))
        .map(normalize_event)
        .collect();
    assert!(!snaps1.is_empty());
    // Snapshot v1 carries the session's initial epoch_ms deterministically (no wall-clock stripping).
    assert_eq!(snaps1, snaps2);
    let start1 = e1.first().unwrap();
    assert_eq!(start1.epoch_ms, 1_750_000_000_000);
    assert!(matches!(
        start1.record,
        ExecutionRecord::EngineStart {
            started_epoch_ms: 1_750_000_000_000,
            ..
        }
    ));
    let snap_v1 = e1.get(1).unwrap();
    assert_eq!(snap_v1.epoch_ms, 1_750_000_000_000);

    let decs1_raw: Vec<String> = e1
        .iter()
        .filter(|e| matches!(e.record, ExecutionRecord::StrategyDecision { .. }))
        .map(normalize_event)
        .collect();
    let decs2_raw: Vec<String> = e2
        .iter()
        .filter(|e| matches!(e.record, ExecutionRecord::StrategyDecision { .. }))
        .map(normalize_event)
        .collect();
    assert_eq!(
        decs1_raw.len(),
        5_200,
        "expected all 5_200 StrategyDecisions (> 4_096)"
    );
    assert_eq!(decs1_raw, decs2_raw);

    // Verify PairRulesSnapshot was effectively consumed (spread_ticks == 4 for AAA-QQQ, 5 for BBB-QQQ).
    let aaa = TradingPair::parse("AAA-QQQ").unwrap();
    let bbb = TradingPair::parse("BBB-QQQ").unwrap();
    let mut aaa_count = 0usize;
    let mut bbb_count = 0usize;
    for env in &e1 {
        if let ExecutionRecord::StrategyDecision {
            ref symbol,
            spread_ticks,
            ..
        } = env.record
        {
            if *symbol == aaa {
                assert_eq!(
                    spread_ticks, 4,
                    "AAA-QQQ must use PairRulesSnapshot price_step=0.05"
                );
                aaa_count += 1;
            } else if *symbol == bbb {
                assert_eq!(
                    spread_ticks, 5,
                    "BBB-QQQ must use PairRulesSnapshot price_step=0.02"
                );
                bbb_count += 1;
            }
        }
    }
    assert_eq!(aaa_count, 2_600);
    assert_eq!(bbb_count, 2_600);

    // Verify EngineEnd reports zero drops, exact total_records, and deterministic last_replayed_epoch_ms.
    let end_env = e1.last().unwrap();
    assert_eq!(end_env.epoch_ms, 1_750_000_520_015);
    let end_rec = match end_env.record {
        ExecutionRecord::EngineEnd {
            ended_epoch_ms,
            total_records,
            dropped_records,
            writer_io_error,
            ..
        } => (
            ended_epoch_ms,
            total_records,
            dropped_records,
            writer_io_error,
        ),
        _ => panic!("EngineEnd must be the final record"),
    };
    assert_eq!(end_rec, (1_750_000_520_015, s1.total_records, 0, false));
}
