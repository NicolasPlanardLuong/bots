//! Tests synthétiques déterministes pour `crates/diagnostics` (`REQ-OPS-004`, `REQ-DIA-001`..`012`).

use std::fs::{self, File};
use std::io::Write;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use diagnostics::cli::{CliAction, DEFAULT_SEED, DiagnosticsConfig, parse_args};
use diagnostics::leadlag::LeadLagError;
use diagnostics::report::{render_json, render_markdown};
use diagnostics::{DiagnosticsError, analyze_session, run_diagnostics};
use domain::{
    BookLevelRecord, ErrorCountSummary, FeedMetadata, FixedDecimal, HealthBalancesResult,
    HealthOrdersResult, ObservationRecord, PairRules, PairStatus, RecordEnvelope, SCHEMA_VERSION,
    ShutdownReason, TradeSide, TradingPair,
};

static TEST_DIR_SEQ: AtomicU64 = AtomicU64::new(1);

fn temp_session_dir(name: &str) -> PathBuf {
    let seq = TEST_DIR_SEQ.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "revx_diag_test_{name}_{}_{}",
        std::process::id(),
        seq
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn make_rules(pair_str: &str, price_step: &str) -> PairRules {
    PairRules::new(
        TradingPair::parse(pair_str).unwrap(),
        FixedDecimal::parse("0.001").unwrap(),
        FixedDecimal::parse(price_step).unwrap(),
        FixedDecimal::parse("0.01").unwrap(),
        FixedDecimal::parse("0.001").unwrap(),
        FixedDecimal::parse("1.00").unwrap(),
        PairStatus::Active,
    )
    .unwrap()
}

fn book_lvl(price: &str, qty: &str, oc: Option<&str>) -> BookLevelRecord {
    BookLevelRecord {
        price: price.to_string(),
        quantity: qty.to_string(),
        order_count: oc.map(|s| s.to_string()),
        published_at: None,
    }
}

fn write_ndjson_file(
    path: &std::path::Path,
    envelopes: &[RecordEnvelope],
    trailing_corrupt: Option<&str>,
) {
    let mut f = File::create(path).unwrap();
    for env in envelopes {
        let line = serde_json::to_string(env).unwrap();
        writeln!(f, "{line}").unwrap();
    }
    if let Some(bad) = trailing_corrupt {
        write!(f, "{bad}").unwrap();
    }
    f.flush().unwrap();
}

fn env(seq_id: u64, mono_us: u64, epoch_ms: u64, record: ObservationRecord) -> RecordEnvelope {
    RecordEnvelope {
        schema_version: SCHEMA_VERSION,
        session_id: "20261217T100000Z-test".to_string(),
        seq_id,
        mono_us,
        epoch_ms,
        record,
    }
}

fn default_cfg(session_dir: PathBuf) -> DiagnosticsConfig {
    DiagnosticsConfig {
        out_md: session_dir.join("report.md"),
        out_json: session_dir.join("report.json"),
        session_dir,
        seed: DEFAULT_SEED,
        leader_symbol: None,
    }
}

#[test]
fn e2e_multi_file_truncated_eof_byte_determinism_and_no_nan() {
    let dir = temp_session_dir("e2e_det");
    let pair_a = TradingPair::parse("AAA-EUR").unwrap();
    let pair_b = TradingPair::parse("BBB-EUR").unwrap();
    let pair_c = TradingPair::parse("CCC-EUR").unwrap();
    let base_epoch: u64 = 1_700_000_000_000;

    let mut seq = 1u64;
    let mut file1 = Vec::new();
    let mut file2 = Vec::new();

    file1.push(env(
        seq,
        100,
        base_epoch,
        ObservationRecord::SessionStart {
            started_epoch_ms: base_epoch,
            book_interval_ms: 200,
            trades_interval_ms: 1000,
            health_interval_secs: 60,
            depth: 10,
            duration_secs: Some(180),
            fail_fast: false,
            max_disk_bytes: 1_000_000_000,
            min_free_mib: 256,
            feeds: vec![
                FeedMetadata {
                    label: "feed_a".to_string(),
                    symbol: pair_a.clone(),
                },
                FeedMetadata {
                    label: "feed_b".to_string(),
                    symbol: pair_b.clone(),
                },
                FeedMetadata {
                    label: "feed_c".to_string(),
                    symbol: pair_c.clone(),
                },
            ],
        },
    ));
    seq += 1;

    file1.push(env(
        seq,
        200,
        base_epoch,
        ObservationRecord::PairRulesSnapshot {
            feed_label: "feed_a".to_string(),
            symbol: pair_a.clone(),
            venue_ts_ms: Some(base_epoch),
            rules: make_rules("AAA-EUR", "0.1"),
            raw_payload_json: "{}".to_string(),
        },
    ));
    seq += 1;

    file1.push(env(
        seq,
        300,
        base_epoch,
        ObservationRecord::PairRulesSnapshot {
            feed_label: "feed_b".to_string(),
            symbol: pair_b.clone(),
            venue_ts_ms: Some(base_epoch),
            rules: make_rules("BBB-EUR", "0.01"),
            raw_payload_json: "{}".to_string(),
        },
    ));
    seq += 1;

    file1.push(env(
        seq,
        400,
        base_epoch,
        ObservationRecord::PairRulesSnapshot {
            feed_label: "feed_c".to_string(),
            symbol: pair_c.clone(),
            venue_ts_ms: Some(base_epoch),
            rules: make_rules("CCC-EUR", "0.01"),
            raw_payload_json: "{}".to_string(),
        },
    ));
    seq += 1;

    // 620 ticks at 200 ms = 124 seconds across two hourly files (covers 12 x 10s bootstrap blocks)
    for i in 0..620u64 {
        let tick_mono = 1_000_000 + i * 200_000;
        let send_mono = tick_mono + 500;
        let rtt_a = if i == 10 {
            350_000
        } else {
            4_000 + (i % 5) * 1_000
        };
        let recv_mono = send_mono + rtt_a;
        let t_epoch = base_epoch + i * 200;
        let mid_a = 100.0 + ((i % 4) as f64) * 0.2 + (i as f64) * 0.002;
        let half_sp_a = if i % 3 == 0 { 0.15 } else { 0.05 };
        let bid_a = format!("{:.2}", mid_a - half_sp_a);
        let ask_a = format!("{:.2}", mid_a + half_sp_a);
        let (qty_bid, qty_ask) = match i % 5 {
            0 => ("4.0", "0.5"),
            1 => ("2.0", "0.5"),
            2 => ("1.0", "1.0"),
            3 => ("0.5", "2.0"),
            _ => ("0.5", "4.0"),
        };

        let rec_a = env(
            seq,
            recv_mono,
            t_epoch,
            ObservationRecord::OrderBookSample {
                feed_label: "feed_a".to_string(),
                symbol: pair_a.clone(),
                tick_seq_id: i + 1,
                t_tick_mono_us: tick_mono,
                t_send_mono_us: send_mono,
                t_recv_mono_us: recv_mono,
                t_send_epoch_ms: t_epoch,
                t_recv_epoch_ms: t_epoch + (rtt_a / 1000),
                venue_ts_ms: Some(t_epoch - 20), // skew = +22 ms (normal)
                depth_limit: 10,
                bids: vec![book_lvl(&bid_a, qty_bid, Some("2"))],
                asks: vec![book_lvl(&ask_a, qty_ask, Some("3"))],
            },
        );
        seq += 1;

        let mid_b = 50.0 + ((i % 3) as f64) * 0.05;
        let rtt_b = if i == 10 { 360_000 } else { 4_500 };
        let send_b = send_mono + 200;
        let recv_b = send_b + rtt_b;
        let rec_b = env(
            seq,
            recv_b,
            t_epoch,
            ObservationRecord::OrderBookSample {
                feed_label: "feed_b".to_string(),
                symbol: pair_b.clone(),
                tick_seq_id: i + 1,
                t_tick_mono_us: tick_mono,
                t_send_mono_us: send_b,
                t_recv_mono_us: recv_b,
                t_send_epoch_ms: t_epoch,
                t_recv_epoch_ms: t_epoch + (rtt_b / 1000),
                venue_ts_ms: Some(t_epoch - 15),
                depth_limit: 10,
                bids: vec![book_lvl(&format!("{:.2}", mid_b - 0.01), "10.0", None)],
                asks: vec![book_lvl(&format!("{:.2}", mid_b + 0.01), "10.0", None)],
            },
        );
        seq += 1;

        let mid_c = 25.0 + ((i % 2) as f64) * 0.02;
        let rtt_c = if i == 10 { 370_000 } else { 5_000 };
        let send_c = send_mono + 400;
        let recv_c = send_c + rtt_c;
        let rec_c = env(
            seq,
            recv_c,
            t_epoch,
            ObservationRecord::OrderBookSample {
                feed_label: "feed_c".to_string(),
                symbol: pair_c.clone(),
                tick_seq_id: i + 1,
                t_tick_mono_us: tick_mono,
                t_send_mono_us: send_c,
                t_recv_mono_us: recv_c,
                t_send_epoch_ms: t_epoch,
                t_recv_epoch_ms: t_epoch + (rtt_c / 1000),
                venue_ts_ms: Some(t_epoch - 10),
                depth_limit: 10,
                bids: vec![book_lvl(&format!("{:.2}", mid_c - 0.01), "10.0", None)],
                asks: vec![book_lvl(&format!("{:.2}", mid_c + 0.01), "10.0", None)],
            },
        );
        seq += 1;

        if i < 310 {
            file1.push(rec_a);
            file1.push(rec_b);
            file1.push(rec_c);
        } else {
            file2.push(rec_a);
            file2.push(rec_b);
            file2.push(rec_c);
        }
    }

    // Invalid books in file2 (after valid range) to verify domain guards and zero NaN
    let inv_t = base_epoch + 125_000;
    let inv_m = 1_000_000 + 625 * 200_000;
    file2.push(env(
        seq,
        inv_m,
        inv_t,
        ObservationRecord::OrderBookSample {
            feed_label: "feed_a".to_string(),
            symbol: pair_a.clone(),
            tick_seq_id: 626,
            t_tick_mono_us: inv_m,
            t_send_mono_us: inv_m,
            t_recv_mono_us: inv_m + 1000,
            t_send_epoch_ms: inv_t,
            t_recv_epoch_ms: inv_t + 1,
            venue_ts_ms: Some(inv_t - 20),
            depth_limit: 10,
            bids: vec![book_lvl("101.0", "1.0", None)],
            asks: vec![book_lvl("100.5", "1.0", None)], // crossed
        },
    ));
    seq += 1;
    file2.push(env(
        seq,
        inv_m + 200_000,
        inv_t + 200,
        ObservationRecord::OrderBookSample {
            feed_label: "feed_a".to_string(),
            symbol: pair_a.clone(),
            tick_seq_id: 627,
            t_tick_mono_us: inv_m + 200_000,
            t_send_mono_us: inv_m + 200_000,
            t_recv_mono_us: inv_m + 201_000,
            t_send_epoch_ms: inv_t + 200,
            t_recv_epoch_ms: inv_t + 201,
            venue_ts_ms: Some(inv_t + 180),
            depth_limit: 10,
            bids: vec![book_lvl("0", "1.0", None)], // zero_price
            asks: vec![book_lvl("100.5", "1.0", None)],
        },
    ));
    seq += 1;
    file2.push(env(
        seq,
        inv_m + 400_000,
        inv_t + 400,
        ObservationRecord::OrderBookSample {
            feed_label: "feed_a".to_string(),
            symbol: pair_a.clone(),
            tick_seq_id: 628,
            t_tick_mono_us: inv_m + 400_000,
            t_send_mono_us: inv_m + 400_000,
            t_recv_mono_us: inv_m + 401_000,
            t_send_epoch_ms: inv_t + 400,
            t_recv_epoch_ms: inv_t + 401,
            venue_ts_ms: Some(inv_t + 380),
            depth_limit: 10,
            bids: vec![], // one_sided
            asks: vec![book_lvl("100.5", "1.0", None)],
        },
    ));
    seq += 1;
    file2.push(env(
        seq,
        inv_m + 600_000,
        inv_t + 600,
        ObservationRecord::OrderBookSample {
            feed_label: "feed_a".to_string(),
            symbol: pair_a.clone(),
            tick_seq_id: 629,
            t_tick_mono_us: inv_m + 600_000,
            t_send_mono_us: inv_m + 600_000,
            t_recv_mono_us: inv_m + 601_000,
            t_send_epoch_ms: inv_t + 600,
            t_recv_epoch_ms: inv_t + 601,
            venue_ts_ms: Some(inv_t + 580),
            depth_limit: 10,
            bids: vec![book_lvl("100.0", "0", None)], // zero_volume
            asks: vec![book_lvl("100.5", "0", None)],
        },
    ));
    seq += 1;

    // Trades spanning 12 x 10s blocks for bootstrap CI (staggered across 200ms OBI buckets)
    for b in 0..12u64 {
        let tr_ts = base_epoch + b * 10_000 + 2_000 + (b % 5) * 200;
        file2.push(env(
            seq,
            10_000_000 + b * 1000,
            tr_ts,
            ObservationRecord::TradeSample {
                feed_label: "feed_a".to_string(),
                symbol: pair_a.clone(),
                t_send_mono_us: 10_000_000 + b * 1000,
                t_recv_mono_us: 10_005_000 + b * 1000,
                t_send_epoch_ms: tr_ts,
                t_recv_epoch_ms: tr_ts + 5,
                venue_ts_ms: None,
                timestamp: tr_ts,
                trade_id: Some(format!("t-{b}")),
                price: "100.1".to_string(),
                quantity: if b % 3 == 0 {
                    "0.5".to_string()
                } else if b % 3 == 1 {
                    "2.0".to_string()
                } else {
                    "15.0".to_string()
                },
                side: Some(if b % 2 == 0 {
                    TradeSide::Buy
                } else {
                    TradeSide::Sell
                }),
                published_at: None,
            },
        ));
        seq += 1;
    }

    // Health probe (with 1 error on balances & active_orders + matching TransportErrorEvents to test I1) & 429 events
    file2.push(env(
        seq,
        15_000_000,
        base_epoch + 32_000,
        ObservationRecord::AccountHealthProbe {
            feed_label: "feed_a".to_string(),
            t_send_mono_us: 15_000_000,
            t_recv_mono_us: 15_010_000,
            t_send_epoch_ms: base_epoch + 32_000,
            t_recv_epoch_ms: base_epoch + 32_010,
            balances: HealthBalancesResult {
                ok: false,
                rtt_us: 4000,
                entries_count: None,
                error_kind: Some("Transient".to_string()),
            },
            active_orders: HealthOrdersResult {
                ok: false,
                rtt_us: 5000,
                order_count: None,
                error_kind: Some("Transient".to_string()),
            },
        },
    ));
    seq += 1;

    file2.push(env(
        seq,
        15_001_000,
        base_epoch + 32_001,
        ObservationRecord::TransportErrorEvent {
            feed_label: "feed_a".to_string(),
            symbol: None,
            endpoint: "balances".to_string(),
            t_send_mono_us: 14_997_000,
            t_err_mono_us: 15_001_000,
            t_err_epoch_ms: base_epoch + 32_001,
            rtt_us: 4000,
            error_kind: "Transient".to_string(),
            http_status: Some(503),
            retry_after_ms: None,
            message_redacted: "http_error_503".to_string(),
        },
    ));
    seq += 1;

    file2.push(env(
        seq,
        15_002_000,
        base_epoch + 32_002,
        ObservationRecord::TransportErrorEvent {
            feed_label: "feed_a".to_string(),
            symbol: None,
            endpoint: "active_orders".to_string(),
            t_send_mono_us: 14_997_000,
            t_err_mono_us: 15_002_000,
            t_err_epoch_ms: base_epoch + 32_002,
            rtt_us: 5000,
            error_kind: "Transient".to_string(),
            http_status: Some(503),
            retry_after_ms: None,
            message_redacted: "http_error_503".to_string(),
        },
    ));
    seq += 1;

    file2.push(env(
        seq,
        16_000_000,
        base_epoch + 33_000,
        ObservationRecord::TransportErrorEvent {
            feed_label: "feed_a".to_string(),
            symbol: Some(pair_a.clone()),
            endpoint: "order_book".to_string(),
            t_send_mono_us: 15_990_000,
            t_err_mono_us: 16_000_000,
            t_err_epoch_ms: base_epoch + 33_000,
            rtt_us: 10_000,
            error_kind: "RateLimited".to_string(),
            http_status: Some(429),
            retry_after_ms: Some(300),
            message_redacted: "rate_limited".to_string(),
        },
    ));
    seq += 1;

    file2.push(env(
        seq,
        16_400_000,
        base_epoch + 33_400,
        ObservationRecord::TransportErrorEvent {
            feed_label: "feed_b".to_string(),
            symbol: Some(pair_b.clone()),
            endpoint: "order_book".to_string(),
            t_send_mono_us: 16_390_000,
            t_err_mono_us: 16_400_000,
            t_err_epoch_ms: base_epoch + 33_400,
            rtt_us: 10_000,
            error_kind: "RateLimited".to_string(),
            http_status: Some(429),
            retry_after_ms: Some(500),
            message_redacted: "rate_limited".to_string(),
        },
    ));
    seq += 1;

    file2.push(env(
        seq,
        20_000_000,
        base_epoch + 35_000,
        ObservationRecord::SessionEnd {
            ended_epoch_ms: base_epoch + 35_000,
            shutdown_reason: ShutdownReason::CompletedDuration,
            total_records: seq,
            dropped_records: 0,
            fatal_feeds_count: 0,
            skipped_ticks: 0,
            error_counts: ErrorCountSummary::default(),
        },
    ));

    write_ndjson_file(&dir.join("20261217-10.ndjson"), &file1, None);
    // Append a truncated JSON line at EOF of the second file
    write_ndjson_file(
        &dir.join("20261217-11.ndjson"),
        &file2,
        Some("{\"schema_version\":1,\"session_id\":\"trunc"),
    );

    let cfg1 = DiagnosticsConfig {
        session_dir: dir.clone(),
        out_md: dir.join("run1.md"),
        out_json: dir.join("run1.json"),
        seed: DEFAULT_SEED,
        leader_symbol: None,
    };
    let cfg2 = DiagnosticsConfig {
        session_dir: dir.clone(),
        out_md: dir.join("run2.md"),
        out_json: dir.join("run2.json"),
        seed: DEFAULT_SEED,
        leader_symbol: None,
    };

    let rep1 = run_diagnostics(&cfg1).unwrap();
    let rep2 = run_diagnostics(&cfg2).unwrap();

    assert_eq!(
        rep1.volet_1_transport.files_read,
        vec!["20261217-10.ndjson", "20261217-11.ndjson"]
    );
    assert_eq!(rep1.volet_1_transport.malformed_lines, 1);
    assert_eq!(rep1.volet_1_transport.truncated_eof_lines, 1);
    assert_eq!(rep1.volet_1_transport.rate_limit_429.total_429_events, 2);
    assert_eq!(
        rep1.volet_1_transport
            .rate_limit_429
            .cooccurring_events_1000ms,
        2
    );
    assert_eq!(
        rep1.volet_8_leadlag.leader_symbol.as_deref(),
        Some("AAA-EUR")
    );
    // Correlated spikes across >= 3 feeds (tick 11 & 250ms window)
    assert!(
        rep1.volet_1_transport
            .correlated_spikes
            .correlated_tick_seq_events
            >= 1
    );
    assert!(
        rep1.volet_1_transport
            .correlated_spikes
            .correlated_window_250ms_episodes
            >= 1
    );

    // No double counting of balances / active_orders errors (I1)
    let bal_err = rep1
        .volet_1_transport
        .endpoint_rtts
        .iter()
        .find(|r| r.feed_label == "feed_a" && r.endpoint == "balances")
        .unwrap();
    assert_eq!(bal_err.error_count, 1);
    let ord_err = rep1
        .volet_1_transport
        .endpoint_rtts
        .iter()
        .find(|r| r.feed_label == "feed_a" && r.endpoint == "active_orders")
        .unwrap();
    assert_eq!(ord_err.error_count, 1);

    // Markout bootstrap CI (n_blocks >= 10) + size/spread/OBI stratifications (I2)
    let mk_a = rep1
        .volet_6_markout
        .pairs
        .iter()
        .find(|p| p.symbol == "AAA-EUR")
        .unwrap();
    let mk_h1 = mk_a.horizons.iter().find(|h| h.horizon_secs == 1).unwrap();
    assert_eq!(mk_h1.overall.count, 12);
    assert_eq!(mk_h1.overall.n_blocks, 12);
    let ci = mk_h1
        .overall
        .ci_95_bps
        .expect("12 blocks >= 10 must yield CI");
    assert!(ci[0] <= ci[1]);
    for sz in &mk_h1.by_size_eur {
        assert!(sz.count >= 4, "stratum {} must be populated", sz.stratum);
    }
    for sp in &mk_h1.by_spread_regime {
        assert!(
            sp.count >= 1,
            "spread regime {} must be populated",
            sp.stratum
        );
    }
    let non_empty_obi_bins = mk_h1.by_obi_decile.iter().filter(|d| d.count > 0).count();
    assert!(non_empty_obi_bins >= 2);

    let bs_a = rep1
        .volet_3_book_structure
        .iter()
        .find(|b| b.symbol == "AAA-EUR")
        .unwrap();
    assert_eq!(bs_a.crossed_or_locked_count, 1);
    assert_eq!(bs_a.zero_price_count, 1);
    assert_eq!(bs_a.one_sided_or_empty_count, 1);
    assert_eq!(bs_a.zero_volume_count, 1);

    // Byte-for-byte determinism check (REQ-DIA-012)
    let json1 = fs::read_to_string(&cfg1.out_json).unwrap();
    let json2 = fs::read_to_string(&cfg2.out_json).unwrap();
    let md1 = fs::read_to_string(&cfg1.out_md).unwrap();
    let md2 = fs::read_to_string(&cfg2.out_md).unwrap();
    assert_eq!(json1, json2);
    assert_eq!(md1, md2);
    assert!(!json1.contains("NaN") && !json1.contains("Infinity"));
    assert!(!md1.contains("NaN") && !md1.contains("Inf"));
    assert_eq!(rep1.volet_6_markout.seed, rep2.volet_6_markout.seed);

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn clock_calibration_ntp_jump_and_uncalibrated_fallback() {
    let dir = temp_session_dir("clock_markout");
    let pair = TradingPair::parse("XYZ-EUR").unwrap();
    let base_epoch: u64 = 1_700_000_000_000;

    let mut seq = 1u64;
    let mut records = Vec::new();
    records.push(env(
        seq,
        10,
        base_epoch,
        ObservationRecord::SessionStart {
            started_epoch_ms: base_epoch,
            book_interval_ms: 1000,
            trades_interval_ms: 1000,
            health_interval_secs: 60,
            depth: 5,
            duration_secs: Some(60),
            fail_fast: false,
            max_disk_bytes: 1_000_000,
            min_free_mib: 64,
            feeds: vec![FeedMetadata {
                label: "f1".to_string(),
                symbol: pair.clone(),
            }],
        },
    ));
    seq += 1;

    // 1) Frozen venue_ts_ms -> uncalibrated fallback + warning
    for i in 0..10u64 {
        let t_epoch = base_epoch + i * 1000;
        let t_mono = 1_000_000 + i * 1_000_000;
        records.push(env(
            seq,
            t_mono,
            t_epoch,
            ObservationRecord::OrderBookSample {
                feed_label: "f1".to_string(),
                symbol: pair.clone(),
                tick_seq_id: i + 1,
                t_tick_mono_us: t_mono,
                t_send_mono_us: t_mono,
                t_recv_mono_us: t_mono + 10_000,
                t_send_epoch_ms: t_epoch,
                t_recv_epoch_ms: t_epoch + 10,
                venue_ts_ms: Some(base_epoch), // frozen!
                depth_limit: 5,
                bids: vec![book_lvl("99.5", "1.0", None)],
                asks: vec![book_lvl("100.5", "1.0", None)],
            },
        ));
        seq += 1;
    }
    write_ndjson_file(&dir.join("20261217-10.ndjson"), &records, None);
    let rep_frozen = analyze_session(&default_cfg(dir.clone())).unwrap();
    assert_eq!(
        rep_frozen.volet_2_clock.feeds[0].clock_alignment,
        "uncalibrated"
    );
    assert_eq!(
        rep_frozen.volet_6_markout.pairs[0].clock_alignment,
        "uncalibrated"
    );
    assert!(rep_frozen.volet_6_markout.pairs[0].warning.is_some());

    // 2) Calibrated venue_ts_ms + strict pre-trade guard (no future leakage) + NTP jump exclusion
    let dir2 = temp_session_dir("clock_strict_guard");
    let mut seq2 = 1u64;
    let mut recs2 = Vec::new();
    recs2.push(env(
        seq2,
        10,
        base_epoch,
        ObservationRecord::SessionStart {
            started_epoch_ms: base_epoch,
            book_interval_ms: 500,
            trades_interval_ms: 1000,
            health_interval_secs: 60,
            depth: 5,
            duration_secs: Some(60),
            fail_fast: false,
            max_disk_bytes: 1_000_000,
            min_free_mib: 64,
            feeds: vec![FeedMetadata {
                label: "f1".to_string(),
                symbol: pair.clone(),
            }],
        },
    ));
    seq2 += 1;

    // Skew = +100 ms: t_recv_epoch = venue_ts + 100
    // Sample 1 at venue_ts = base + 500 (t_recv_epoch = base + 600) -> mid = 100.0
    // Sample 2 at venue_ts = base + 1000 (t_recv_epoch = base + 1100) -> mid = 999.0 (FUTURE relative to trade at base + 1000!)
    // Sample 3 at venue_ts = base + 2000 (t_recv_epoch = base + 2100) -> mid = 102.0 (+200 bps at tau=1s)
    // Sample 4 at venue_ts = base + 6000 with NTP jump +500ms on local epoch clock -> mid = 105.0
    let samples = [
        (
            base_epoch + 500,
            base_epoch + 600,
            1_000_000u64,
            "99.5",
            "100.5",
        ),
        (
            base_epoch + 1000,
            base_epoch + 1100,
            1_500_000,
            "998.5",
            "999.5",
        ),
        (
            base_epoch + 2000,
            base_epoch + 2100,
            2_500_000,
            "101.5",
            "102.5",
        ),
        (
            base_epoch + 6000,
            base_epoch + 6600,
            6_500_000,
            "104.5",
            "105.5",
        ), // NTP jump +500 ms!
    ];
    for (i, &(v_ts, r_epoch, r_mono, b, a)) in samples.iter().enumerate() {
        recs2.push(env(
            seq2,
            r_mono,
            r_epoch,
            ObservationRecord::OrderBookSample {
                feed_label: "f1".to_string(),
                symbol: pair.clone(),
                tick_seq_id: (i as u64) + 1,
                t_tick_mono_us: r_mono,
                t_send_mono_us: r_mono,
                t_recv_mono_us: r_mono + 2_000,
                t_send_epoch_ms: r_epoch,
                t_recv_epoch_ms: r_epoch,
                venue_ts_ms: Some(v_ts),
                depth_limit: 5,
                bids: vec![book_lvl(b, "1.0", None)],
                asks: vec![book_lvl(a, "1.0", None)],
            },
        ));
        seq2 += 1;
    }

    // Buy trade at t_i = base_epoch + 1000, price = 100.0
    // Sample 2 has venue_ts == t_i (1000), so strict pre-trade guard MUST exclude Sample 2 (999.0) and use Sample 1 (100.0)!
    // At tau = 1s (t_i + 1s = base_epoch + 2000), post_book = Sample 3 (mid = 102.0).
    // Markout = (-1) * (102.0 - 100.0)/100.0 * 10_000 = -200.0 bps.
    // At tau = 5s (t_i + 5s = base_epoch + 6000), interval crosses the +500 ms NTP jump -> MUST be excluded!
    recs2.push(env(
        seq2,
        1_600_000,
        base_epoch + 1100,
        ObservationRecord::TradeSample {
            feed_label: "f1".to_string(),
            symbol: pair,
            t_send_mono_us: 1_550_000,
            t_recv_mono_us: 1_600_000,
            t_send_epoch_ms: base_epoch + 1100,
            t_recv_epoch_ms: base_epoch + 1100,
            venue_ts_ms: None,
            timestamp: base_epoch + 1000,
            trade_id: Some("tr1".to_string()),
            price: "100.0".to_string(),
            quantity: "1.0".to_string(),
            side: Some(TradeSide::Buy),
            published_at: None,
        },
    ));

    write_ndjson_file(&dir2.join("20261217-10.ndjson"), &recs2, None);
    let rep2 = analyze_session(&default_cfg(dir2.clone())).unwrap();
    assert_eq!(rep2.volet_1_transport.ntp_jumps_total, 1);
    assert_eq!(rep2.volet_2_clock.feeds[0].ntp_jumps_count, 1);
    let mk = &rep2.volet_6_markout.pairs[0];
    assert_eq!(mk.clock_alignment, "calibrated");
    let h1 = mk.horizons.iter().find(|h| h.horizon_secs == 1).unwrap();
    assert_eq!(h1.overall.count, 1);
    assert!((h1.overall.mean_bps.unwrap() - (-200.0)).abs() < 1e-6);

    let h5 = mk.horizons.iter().find(|h| h.horizon_secs == 5).unwrap();
    assert_eq!(h5.overall.count, 0);
    assert_eq!(h5.excluded_ntp_jump, 1);

    let _ = fs::remove_dir_all(&dir);
    let _ = fs::remove_dir_all(&dir2);
}

#[test]
fn leadlag_sign_lag_hy_out_of_unit_bounds_and_post_leader_symmetry() {
    // Part A: B(t) = A(t - 1000 ms) => Delta > 0 and delta > 0 when A leads B
    let dir = temp_session_dir("leadlag_sign");
    let pair_a = TradingPair::parse("AAA-EUR").unwrap();
    let pair_b = TradingPair::parse("BBB-EUR").unwrap();
    let base_epoch: u64 = 1_700_000_000_000;

    let mut seq = 1u64;
    let mut recs = Vec::new();
    recs.push(env(
        seq,
        10,
        base_epoch,
        ObservationRecord::SessionStart {
            started_epoch_ms: base_epoch,
            book_interval_ms: 200,
            trades_interval_ms: 1000,
            health_interval_secs: 60,
            depth: 5,
            duration_secs: Some(60),
            fail_fast: false,
            max_disk_bytes: 1_000_000,
            min_free_mib: 64,
            feeds: vec![
                FeedMetadata {
                    label: "fa".to_string(),
                    symbol: pair_a.clone(),
                },
                FeedMetadata {
                    label: "fb".to_string(),
                    symbol: pair_b.clone(),
                },
            ],
        },
    ));
    seq += 1;

    // Build synthetic log-price trajectory for A with strong moves (both up and down > 10 bps)
    // and set B(t) = A(t - 1000ms) -> shift by 5 ticks of 200ms!
    let mut prices_a = Vec::new();
    let mut p = 100.0_f64;
    for i in 0..100usize {
        if i == 15 {
            p *= 1.003; // +30 bps up shock
        } else if i == 35 {
            p *= 0.996; // -40 bps down shock
        } else if i == 55 {
            p *= 1.0025; // +25 bps up shock
        } else if i == 75 {
            p *= 0.9975; // -25 bps down shock
        } else {
            p *= if i % 2 == 0 { 1.0001 } else { 0.9999 };
        }
        prices_a.push(p);
    }

    for i in 0..100usize {
        let tick_mono = 2_000_000 + (i as u64) * 200_000;
        let t_epoch = base_epoch + (i as u64) * 200;
        let pa = prices_a[i];
        let pb = prices_a[i.saturating_sub(5)];
        recs.push(env(
            seq,
            tick_mono,
            t_epoch,
            ObservationRecord::OrderBookSample {
                feed_label: "fa".to_string(),
                symbol: pair_a.clone(),
                tick_seq_id: (i as u64) + 1,
                t_tick_mono_us: tick_mono,
                t_send_mono_us: tick_mono,
                t_recv_mono_us: tick_mono,
                t_send_epoch_ms: t_epoch,
                t_recv_epoch_ms: t_epoch,
                venue_ts_ms: Some(t_epoch),
                depth_limit: 5,
                bids: vec![book_lvl(&format!("{:.6}", pa - 0.005), "1.0", None)],
                asks: vec![book_lvl(&format!("{:.6}", pa + 0.005), "1.0", None)],
            },
        ));
        seq += 1;
        recs.push(env(
            seq,
            tick_mono,
            t_epoch,
            ObservationRecord::OrderBookSample {
                feed_label: "fb".to_string(),
                symbol: pair_b.clone(),
                tick_seq_id: (i as u64) + 1,
                t_tick_mono_us: tick_mono,
                t_send_mono_us: tick_mono,
                t_recv_mono_us: tick_mono,
                t_send_epoch_ms: t_epoch,
                t_recv_epoch_ms: t_epoch,
                venue_ts_ms: Some(t_epoch),
                depth_limit: 5,
                bids: vec![book_lvl(&format!("{:.6}", pb - 0.005), "1.0", None)],
                asks: vec![book_lvl(&format!("{:.6}", pb + 0.005), "1.0", None)],
            },
        ));
        seq += 1;
    }

    write_ndjson_file(&dir.join("20261217-10.ndjson"), &recs, None);

    // Unknown --leader-symbol must return explicit error
    let mut bad_cfg = default_cfg(dir.clone());
    bad_cfg.leader_symbol = Some(TradingPair::parse("ZZZ-EUR").unwrap());
    let err = analyze_session(&bad_cfg).unwrap_err();
    assert!(matches!(
        err,
        DiagnosticsError::LeadLag(LeadLagError::UnknownLeaderSymbol(_))
    ));

    let rep = analyze_session(&default_cfg(dir.clone())).unwrap();
    let ab = rep
        .volet_8_leadlag
        .ordered_pairs
        .iter()
        .find(|p| p.symbol_a == "AAA-EUR" && p.symbol_b == "BBB-EUR")
        .unwrap();

    // Since B(t) = A(t - 1000ms), positive lag +1000ms in sync & HY must exceed lag -1000ms
    let sync_pos500 = ab
        .sync_cross_corr
        .iter()
        .find(|r| r.delta_ms == 500)
        .and_then(|r| r.corr);
    assert_eq!(sync_pos500, None); // 500 ms is not a multiple of 200 ms!

    let sync_pos1000 = ab
        .sync_cross_corr
        .iter()
        .find(|r| r.delta_ms == 1000)
        .and_then(|r| r.corr)
        .unwrap();
    let sync_neg1000 = ab
        .sync_cross_corr
        .iter()
        .find(|r| r.delta_ms == -1000)
        .and_then(|r| r.corr)
        .unwrap();
    assert!(sync_pos1000 > 0.9 && sync_pos1000 > sync_neg1000);

    let hy_pos1000 = ab
        .hayashi_yoshida
        .iter()
        .find(|r| r.delta_ms == 1000)
        .and_then(|r| r.corr_hy)
        .unwrap();
    let hy_neg1000 = ab
        .hayashi_yoshida
        .iter()
        .find(|r| r.delta_ms == -1000)
        .and_then(|r| r.corr_hy)
        .unwrap();
    assert!(hy_pos1000 > 0.9 && hy_pos1000 > hy_neg1000);

    // Post-leader reaction (both positive and negative shocks must contribute positively to signed R_B)
    let react_10 = rep
        .volet_8_leadlag
        .post_leader_reactions
        .iter()
        .find(|r| r.follower_symbol == "BBB-EUR" && (r.threshold_bps - 10.0).abs() < 1e-6)
        .unwrap();
    assert!(react_10.triggers_total >= 4);
    let r_1000 = react_10
        .horizons
        .iter()
        .find(|h| h.horizon_ms == 1000)
        .unwrap();
    assert!(r_1000.mean_bps.unwrap() > 15.0);

    // Part B: Asynchronous Hayashi-Yoshida |rho_HY| > 1.0 -> out_of_unit_bounds == true
    let dir_oob = temp_session_dir("hy_oob");
    let mut seq_oob = 1u64;
    let mut recs_oob = Vec::new();
    recs_oob.push(env(
        seq_oob,
        10,
        base_epoch,
        ObservationRecord::SessionStart {
            started_epoch_ms: base_epoch,
            book_interval_ms: 200,
            trades_interval_ms: 1000,
            health_interval_secs: 60,
            depth: 5,
            duration_secs: Some(60),
            fail_fast: false,
            max_disk_bytes: 1_000_000,
            min_free_mib: 64,
            feeds: vec![
                FeedMetadata {
                    label: "fa".to_string(),
                    symbol: pair_a.clone(),
                },
                FeedMetadata {
                    label: "fb".to_string(),
                    symbol: pair_b.clone(),
                },
            ],
        },
    ));
    seq_oob += 1;

    // A intervals: (0, 200ms] return +ln(1.01), (200ms, 400ms] return +ln(1.01)
    // B intervals: (0, 100ms] return +ln(1.01), (100ms, 400ms] return +ln(1.01)
    // Overlap sum = 3 * r^2, denom = 2 * r^2 => rho_HY(0) = 1.5 > 1.0!
    let a_pts = [
        (1_000_000u64, 100.0),
        (1_200_000, 101.0),
        (1_400_000, 102.01),
    ];
    let b_pts = [
        (1_000_000u64, 100.0),
        (1_100_000, 101.0),
        (1_400_000, 102.01),
    ];
    for (mono, mid) in a_pts {
        recs_oob.push(env(
            seq_oob,
            mono,
            base_epoch,
            ObservationRecord::OrderBookSample {
                feed_label: "fa".to_string(),
                symbol: pair_a.clone(),
                tick_seq_id: seq_oob,
                t_tick_mono_us: mono,
                t_send_mono_us: mono,
                t_recv_mono_us: mono,
                t_send_epoch_ms: base_epoch,
                t_recv_epoch_ms: base_epoch,
                venue_ts_ms: None,
                depth_limit: 5,
                bids: vec![book_lvl(&format!("{:.4}", mid - 0.01), "1.0", None)],
                asks: vec![book_lvl(&format!("{:.4}", mid + 0.01), "1.0", None)],
            },
        ));
        seq_oob += 1;
    }
    for (mono, mid) in b_pts {
        recs_oob.push(env(
            seq_oob,
            mono,
            base_epoch,
            ObservationRecord::OrderBookSample {
                feed_label: "fb".to_string(),
                symbol: pair_b.clone(),
                tick_seq_id: seq_oob,
                t_tick_mono_us: mono,
                t_send_mono_us: mono,
                t_recv_mono_us: mono,
                t_send_epoch_ms: base_epoch,
                t_recv_epoch_ms: base_epoch,
                venue_ts_ms: None,
                depth_limit: 5,
                bids: vec![book_lvl(&format!("{:.4}", mid - 0.01), "1.0", None)],
                asks: vec![book_lvl(&format!("{:.4}", mid + 0.01), "1.0", None)],
            },
        ));
        seq_oob += 1;
    }
    write_ndjson_file(&dir_oob.join("20261217-10.ndjson"), &recs_oob, None);
    let rep_oob = analyze_session(&default_cfg(dir_oob.clone())).unwrap();
    let ab_oob = rep_oob
        .volet_8_leadlag
        .ordered_pairs
        .iter()
        .find(|p| p.symbol_a == "AAA-EUR" && p.symbol_b == "BBB-EUR")
        .unwrap();
    let hy0 = ab_oob
        .hayashi_yoshida
        .iter()
        .find(|r| r.delta_ms == 0)
        .unwrap();
    assert!((hy0.corr_hy.unwrap() - 1.5).abs() < 1e-6);
    assert!(hy0.out_of_unit_bounds);

    let json_str = render_json(&rep_oob).unwrap();
    let md_str = render_markdown(&rep_oob);
    assert!(!json_str.contains("NaN") && !md_str.contains("NaN"));

    let _ = fs::remove_dir_all(&dir);
    let _ = fs::remove_dir_all(&dir_oob);
}

#[test]
fn vr_and_obi_edge_cases_random_walk_oscillation_and_empty_bins() {
    let dir = temp_session_dir("vr_obi");
    let pair = TradingPair::parse("MMM-EUR").unwrap();
    let base_epoch: u64 = 1_700_000_000_000;

    let mut seq = 1u64;
    let mut recs = Vec::new();
    recs.push(env(
        seq,
        10,
        base_epoch,
        ObservationRecord::SessionStart {
            started_epoch_ms: base_epoch,
            book_interval_ms: 1000,
            trades_interval_ms: 1000,
            health_interval_secs: 60,
            depth: 5,
            duration_secs: Some(60),
            fail_fast: false,
            max_disk_bytes: 1_000_000,
            min_free_mib: 64,
            feeds: vec![FeedMetadata {
                label: "fm".to_string(),
                symbol: pair.clone(),
            }],
        },
    ));
    seq += 1;

    // Alternating oscillating series -> negative lag-1 autocorrelation => VR(5s) < 1.0
    // Inject an internal > 5000 ms hole at i == 15 to verify excluded_stale_or_hole > 0 (I2).
    // Plus constant OBI = 0.0 on all samples => ties assigned to smallest decile, other bins count = 0 / mean = None!
    for i in 0..30u64 {
        let hole_offset_us = if i >= 15 { 8_000_000 } else { 0 };
        let hole_offset_ms = if i >= 15 { 8_000 } else { 0 };
        let t_mono = 1_000_000 + i * 1_000_000 + hole_offset_us;
        let t_epoch = base_epoch + i * 1000 + hole_offset_ms;
        let mid = if i % 2 == 0 { 100.0 } else { 101.0 };
        recs.push(env(
            seq,
            t_mono,
            t_epoch,
            ObservationRecord::OrderBookSample {
                feed_label: "fm".to_string(),
                symbol: pair.clone(),
                tick_seq_id: i + 1,
                t_tick_mono_us: t_mono,
                t_send_mono_us: t_mono,
                t_recv_mono_us: t_mono,
                t_send_epoch_ms: t_epoch,
                t_recv_epoch_ms: t_epoch,
                venue_ts_ms: None,
                depth_limit: 5,
                bids: vec![book_lvl(&format!("{:.2}", mid - 0.1), "1.0", None)],
                asks: vec![book_lvl(&format!("{:.2}", mid + 0.1), "1.0", None)],
            },
        ));
        seq += 1;
    }

    write_ndjson_file(&dir.join("20261217-10.ndjson"), &recs, None);
    let rep = analyze_session(&default_cfg(dir.clone())).unwrap();
    let mdyn = &rep.volet_4_mid_dynamics[0];
    let h5 = mdyn.horizons.iter().find(|h| h.horizon_secs == 5).unwrap();
    assert!(h5.excluded_stale_or_hole > 0);
    assert!(h5.variance_ratio.unwrap() < 0.5);
    let h300 = mdyn
        .horizons
        .iter()
        .find(|h| h.horizon_secs == 300)
        .unwrap();
    assert_eq!(h300.variance_ratio, None);

    let obi1 = &rep.volet_7_obi_predictability[0].levels[0];
    let obi_h1 = obi1.horizons.iter().find(|h| h.horizon_secs == 1).unwrap();
    // All ties at 0.0 go to D1 (decile 1); D2..D10 must have count = 0 and mean_dm_bps = None!
    assert!(obi_h1.deciles[0].count > 0);
    for dec in &obi_h1.deciles[1..] {
        assert_eq!(dec.count, 0);
        assert_eq!(dec.mean_dm_bps, None);
    }

    // Also test parse_args help
    let help = parse_args(vec!["--help".to_string()]).unwrap();
    assert!(matches!(help, CliAction::Help(_)));

    let _ = fs::remove_dir_all(&dir);
}
