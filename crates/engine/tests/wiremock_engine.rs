//! Suite d'intégration `wiremock` du moteur Phase 2 (`Lots 4E + 4E-2`).
//!
//! Utilise exclusivement des symboles neutres (`AAA-BBB`, `CCC-BBB`, `DDD-BBB`), des clés Ed25519
//! éphémères générées en mémoire, et des serveurs `wiremock::MockServer` isolés par sub-account.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use domain::{
    BookLevelRecord, FixedDecimal, ObservationRecord, RecordEnvelope, SCHEMA_VERSION, TradingPair,
};
use ed25519_dalek::{SigningKey, pkcs8::EncodePrivateKey};
use engine::actor::{
    ActorCancelOutcome, ActorOrderOutcome, CancelCommand, OrderCommand, SingleFlightResult,
    SubAccountActor, SubAccountRuntime,
};
use engine::cli::{CliAction, CliError, parse_args};
use engine::env_loader::load_strict_env;
use engine::raw_private_trades::RawPrivateTradesAdapter;
use engine::runtime::{run_engine, run_verified_shutdown};
use engine::sink::{LiveOrderSink, MarketReadPort, VerifiedPlaceOrder, VerifiedReplaceOrder};
use engine::startup::{StartupError, StartupOptions, run_startup};
use engine::wal::{WalConfig, format_session_id, spawn_wal_writer};
use engine_core::exec_record::EngineShutdownReason;
use engine_core::{
    AmbiguousOrigin, EXEC_SCHEMA_VERSION, EngineConfig, ExecOrderSide, ExecutionRecord,
    ExecutionRecordEnvelope, LatchScope, OrderVersion, PairRoleState, QuarantineReason,
    ReconcileDecision, RequoteMode, RiskEventKind, SignalMode, WalSyncMode, ZeroWeightsPolicy,
};
use revx_client::ClientConfig;
use serde_json::{Value, json};
use support::time::{ClockOrigin, current_epoch_ms};
use tokio::sync::{oneshot, watch};
use wiremock::matchers::{method, path, query_param};
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

static NEXT_TMP_ID: AtomicU64 = AtomicU64::new(1);

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(label: &str) -> Self {
        let id = NEXT_TMP_ID.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "engine_wiremock_{label}_{}_{}",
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

fn write_sub_account_env(
    dir: &Path,
    name: &str,
    api_key: &str,
    seed_byte: u8,
    base_url: &str,
) -> PathBuf {
    let sk = SigningKey::from_bytes(&[seed_byte; 32]);
    let pem = sk.to_pkcs8_pem(Default::default()).unwrap();
    let pem_path = dir.join(format!("{name}.pem"));
    fs::write(&pem_path, pem.as_bytes()).unwrap();
    let env_path = dir.join(format!("{name}.env"));
    fs::write(
        &env_path,
        format!(
            "REVX_API_KEY={api_key}\nSIGNING_KEY_PATH={name}.pem\nREVX_BASE_URL={base_url}/api/\n"
        ),
    )
    .unwrap();
    env_path
}

fn write_exec_line(
    out_dir: &Path,
    session_id: &str,
    file_name: &str,
    env: &ExecutionRecordEnvelope,
) {
    let dir = out_dir.join(session_id);
    fs::create_dir_all(&dir).unwrap();
    let line = env.to_ndjson_line(false).unwrap();
    let mut f = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(dir.join(file_name))
        .unwrap();
    writeln!(f, "{line}").unwrap();
}

fn read_all_exec_envelopes(out_dir: &Path) -> Vec<ExecutionRecordEnvelope> {
    fn walk(dir: &Path, files: &mut Vec<PathBuf>) {
        if let Ok(entries) = fs::read_dir(dir) {
            for e in entries.flatten() {
                let p = e.path();
                if p.is_dir() {
                    walk(&p, files);
                } else if p
                    .file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| n.starts_with("exec-") && n.ends_with(".ndjson"))
                {
                    files.push(p);
                }
            }
        }
    }
    let mut files = Vec::new();
    walk(out_dir, &mut files);
    files.sort();
    let mut out = Vec::new();
    for f in files {
        let content = fs::read_to_string(f).unwrap();
        for line in content.lines() {
            if !line.trim().is_empty() {
                let env: ExecutionRecordEnvelope = serde_json::from_str(line).unwrap();
                env.validate(false).unwrap();
                out.push(env);
            }
        }
    }
    out
}

fn pairs_response_for(symbol_slash: &str, price_step_fallback: bool) -> serde_json::Value {
    if price_step_fallback {
        json!({
            "data": {
                symbol_slash: {
                    "base_step": "0.001",
                    "quote_step": "0.01",
                    "min_order_size": "0.01",
                    "min_order_size_quote": "0.1",
                    "status": "active"
                }
            }
        })
    } else {
        json!({
            "data": {
                symbol_slash: {
                    "base_step": "0.001",
                    "price_step": "0.01",
                    "quote_step": "0.01",
                    "min_order_size": "0.01",
                    "min_order_size_quote": "0.1",
                    "status": "active"
                }
            }
        })
    }
}

fn balances_response(base_ccy: &str, quote_ccy: &str) -> serde_json::Value {
    json!([
        {"currency": base_ccy, "available": "1.0", "reserved": "0.0", "total": "1.0"},
        {"currency": quote_ccy, "available": "100.0", "reserved": "0.0", "total": "100.0"}
    ])
}

async fn count_methods(server: &MockServer, target_methods: &[&str]) -> usize {
    server
        .received_requests()
        .await
        .unwrap_or_default()
        .iter()
        .filter(|r| target_methods.contains(&r.method.as_str()))
        .count()
}

fn fast_client_cfg() -> ClientConfig {
    ClientConfig {
        connect_timeout: Duration::from_secs(2),
        request_timeout: Duration::from_secs(4),
        tcp_nodelay: true,
        ..Default::default()
    }
}

fn argv(items: Vec<String>) -> Vec<String> {
    items
}

fn fast_quoting_cfg() -> EngineConfig {
    EngineConfig {
        book_interval_ms: 200,
        trades_interval_ms: 500,
        private_trades_interval_ms: 250,
        private_trades_overlap_ms: 1_000,
        dedup_overlap_ms: 60_000,
        post_terminal_grace_ms: 500,
        w_lead_secs: 1_800,
        w_markout_secs: 1_800,
        role_eval_interval_secs: 30,
        lead_grid_ms: 200,
        lead_trigger_bps: 5.0,
        min_lead_triggers: 10,
        min_lead_obs: 500,
        theta_lead_min: 0.02,
        lambda_lead: 1.0,
        w_zero_eps: 0.01,
        zero_weights_policy: ZeroWeightsPolicy::AllowNoLead,
        tau_role_s: 1,
        theta_enter_bps: 0.0,
        theta_exit_bps: -0.5,
        cvar_floor_bps: -15.0,
        cvar_exit_floor_bps: -25.0,
        min_markout_samples: 20,
        min_markout_blocks: 10,
        min_own_markout_samples: 5,
        min_own_markout_blocks: 2,
        min_cvar_samples: 21,
        k_enter: 1,
        k_exit: 1,
        k_recover: 1,
        k_drift: 2,
        n_own_min: 5,
        n_own_veto_min: 1,
        own_veto_bps: -0.1,
        min_sigma_obs: 5,
        min_requote_delta_ticks: 0,
        min_order_lifetime_ms: 0,
        min_requote_interval_ms: 50,
        post_fill_cooldown_ms: 200,
        max_order_notional_quote: FixedDecimal::parse("10.0").unwrap(),
        max_abs_inventory_quote: FixedDecimal::parse("22.0").unwrap(),
        max_gross_exposure_quote: FixedDecimal::parse("50.0").unwrap(),
        max_daily_loss_quote: FixedDecimal::parse("10.0").unwrap(),
        q_soft_limit_ratio: FixedDecimal::parse("0.7").unwrap(),
        reconcile_interval_secs: 5,
        reconcile_timeout_ms: 15_000,
        drift_grace_ms: 1_000,
        max_drift_blind_secs: 30,
        inv_drift_tolerance_base: FixedDecimal::parse("10.0").unwrap(),
        inv_drift_tolerance_quote: FixedDecimal::parse("100.0").unwrap(),
        shutdown_cancel_timeout_secs: 5,
        client_connect_timeout_ms: 1_000,
        client_request_timeout_ms: 2_000,
        max_lead_samples_per_pair: 10_000,
        max_markout_samples_per_pair: 1_000,
        private_trades_dedup_max_entries: 5_000,
        public_trades_dedup_max_entries: 5_000,
        max_pairs: 2,
        min_free_mib: 256,
        wal_sync_mode: WalSyncMode::Flush,
        ..Default::default()
    }
}

fn pairs_response_multi(entries: &[(&str, &str, &str, &str, &str)]) -> serde_json::Value {
    let mut map = serde_json::Map::new();
    for &(sym_slash, base_step, price_step, min_size, min_quote) in entries {
        map.insert(
            sym_slash.to_string(),
            json!({
                "base_step": base_step,
                "price_step": price_step,
                "quote_step": price_step,
                "min_order_size": min_size,
                "min_order_size_quote": min_quote,
                "status": "active"
            }),
        );
    }
    json!({ "data": map })
}

fn balances_response_custom(items: &[(&str, &str)]) -> serde_json::Value {
    let arr: Vec<Value> = items
        .iter()
        .map(|&(ccy, total)| {
            json!({
                "currency": ccy,
                "available": total,
                "reserved": "0.0",
                "total": total
            })
        })
        .collect();
    Value::Array(arr)
}

fn write_correlated_lead_bootstrap(dir: &Path, leader: &str, follower: &str) {
    let sid = "20261225T090000.000Z-p00099-n1".to_string();
    let sdir = dir.join(&sid);
    fs::create_dir_all(&sdir).unwrap();
    let mut f = fs::File::create(sdir.join("20261225-09.ndjson")).unwrap();
    let now_ms = current_epoch_ms();
    let ticks = 600u64;
    let start_ms = now_ms.saturating_sub(5_000 + ticks * 200);
    let leader_pair = TradingPair::parse(leader).unwrap();
    let follower_pair = TradingPair::parse(follower).unwrap();
    let mut seq = 1u64;

    let price_for = |t: u64| -> (&'static str, &'static str) {
        if (t / 10).is_multiple_of(2) {
            ("100.00", "100.10")
        } else {
            ("100.30", "100.40")
        }
    };

    for i in 0..ticks {
        let t_ms = start_ms + i * 200;
        let t_us = i * 200_000 + 1_000;
        let (lb, la) = price_for(i);
        // Follower reacts 1 tick (+200 ms) after leader -> strong positive HY lag correlation.
        let (fb, fa) = price_for(i.saturating_sub(1));
        for (label, sym, bid, ask) in [
            ("lead", leader_pair.clone(), lb, la),
            ("follow", follower_pair.clone(), fb, fa),
        ] {
            let env = RecordEnvelope {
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
                    t_recv_mono_us: t_us + 5_000,
                    t_send_epoch_ms: t_ms,
                    t_recv_epoch_ms: t_ms + 5,
                    venue_ts_ms: None,
                    depth_limit: 5,
                    bids: vec![BookLevelRecord {
                        price: bid.into(),
                        quantity: "2.0".into(),
                        order_count: None,
                        published_at: None,
                    }],
                    asks: vec![BookLevelRecord {
                        price: ask.into(),
                        quantity: "2.0".into(),
                        order_count: None,
                        published_at: None,
                    }],
                },
            };
            writeln!(f, "{}", serde_json::to_string(&env).unwrap()).unwrap();
            seq += 1;
        }
    }
}

fn find_exec_lines(out_dir: &Path) -> Vec<String> {
    fn walk(dir: &Path, files: &mut Vec<PathBuf>) {
        if let Ok(entries) = fs::read_dir(dir) {
            for e in entries.flatten() {
                let p = e.path();
                if p.is_dir() {
                    walk(&p, files);
                } else if p
                    .file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| n.starts_with("exec-") && n.ends_with(".ndjson"))
                {
                    files.push(p);
                }
            }
        }
    }
    let mut files = Vec::new();
    walk(out_dir, &mut files);
    files.sort();
    let mut lines = Vec::new();
    for f in files {
        let content = fs::read_to_string(f).unwrap();
        for l in content.lines() {
            if !l.trim().is_empty() {
                lines.push(l.to_string());
            }
        }
    }
    lines
}

fn try_read_exec_envelopes(out_dir: &Path) -> Vec<ExecutionRecordEnvelope> {
    find_exec_lines(out_dir)
        .into_iter()
        .filter_map(|line| serde_json::from_str::<ExecutionRecordEnvelope>(&line).ok())
        .collect()
}

fn extract_place_order_fields(req: &Request) -> (String, String, String, String) {
    let v: Value = serde_json::from_slice(&req.body).unwrap();
    let cid = v["client_order_id"].as_str().unwrap().to_string();
    let side = v["side"].as_str().unwrap().to_ascii_lowercase();
    let lim = &v["order_configuration"]["limit"];
    let price = lim["price"].as_str().unwrap().to_string();
    let qty = lim["base_size"].as_str().unwrap().to_string();
    (cid, side, price, qty)
}

fn mk_test_runtime(
    env_path: &Path,
    use_raw_private: bool,
    mono_pair_verified: bool,
) -> (Arc<SubAccountRuntime>, Arc<LiveOrderSink>) {
    let creds = load_strict_env(env_path).unwrap();
    let cfg_client = fast_client_cfg();
    let client = creds.build_revx_client(cfg_client).unwrap();
    let read_port = if use_raw_private {
        let raw = RawPrivateTradesAdapter::from_credentials(&creds, cfg_client).unwrap();
        MarketReadPort::with_raw_private_trades(client.clone(), raw)
    } else {
        MarketReadPort::new(client.clone())
    };
    let rt = Arc::new(SubAccountRuntime::new(
        creds.sub_account_id().clone(),
        read_port,
        ClockOrigin::now(),
        &EngineConfig::default(),
        1,
        mono_pair_verified,
    ));
    (rt, Arc::new(LiveOrderSink::new(client)))
}

#[tokio::test]
async fn step4_global_kill_switch_blocks_with_zero_http_and_zero_cleared_latch() {
    let tmp = TempDir::new("step4_ks");
    let server = MockServer::start().await;
    let env_path = write_sub_account_env(&tmp.path, "sa1", "key-step4", 1, &server.uri());
    let out_dir = tmp.path.join("out");

    let sid = format_session_id(current_epoch_ms(), 100, 1).unwrap();
    write_exec_line(
        &out_dir,
        &sid,
        "exec-20261225-10.ndjson",
        &ExecutionRecordEnvelope {
            exec_schema_version: EXEC_SCHEMA_VERSION,
            session_id: sid.clone(),
            seq_id: 1,
            mono_us: 1000,
            epoch_ms: 1_700_000_000_000,
            sub_account_id: None,
            feed_label: None,
            record: ExecutionRecord::StickyLatchSet {
                scope: LatchScope::GlobalKillSwitch,
                reason: "kill_switch_global_sticky".to_string(),
                ts_ms: 1_700_000_000_000,
            },
        },
    );

    let CliAction::Run(args) = parse_args(argv(vec![
        "--live-micro".into(),
        "--feed".into(),
        format!("p1:AAA-BBB:{}", env_path.display()),
        "--out-dir".into(),
        out_dir.display().to_string(),
        "--post-only-instruction".into(),
        "post_only".into(),
        "--confirm-post-only-verified".into(),
        "--min-free-mib".into(),
        "256".into(),
    ]))
    .unwrap() else {
        panic!("expected Run");
    };

    let err = run_startup(*args, StartupOptions::default())
        .await
        .err()
        .expect("must fail at step 4");
    assert_eq!(err, StartupError::GlobalKillSwitchActive);
    assert_eq!(server.received_requests().await.unwrap().len(), 0);

    let records = read_all_exec_envelopes(&out_dir);
    assert!(
        !records
            .iter()
            .any(|e| matches!(e.record, ExecutionRecord::StickyLatchCleared { .. })),
        "zero StickyLatchCleared permitted when blocked at step 4"
    );
}

#[tokio::test]
async fn step2_and_step5_safety_gates_reject_missing_flags_fallback_and_max_pairs() {
    let tmp = TempDir::new("safety_gates");
    let server = MockServer::start().await;
    let env_path = write_sub_account_env(&tmp.path, "sa1", "key-gates", 2, &server.uri());
    let out_dir = tmp.path.join("out");

    // Missing --confirm-post-only-verified -> rejected at CLI/step 2.
    assert_eq!(
        parse_args(argv(vec![
            "--live-micro".into(),
            "--feed".into(),
            format!("p1:AAA-BBB:{}", env_path.display()),
            "--post-only-instruction".into(),
            "post_only".into(),
        ]))
        .unwrap_err(),
        CliError::MissingSafetyFlag("--confirm-post-only-verified")
    );

    // Replace mode without --confirm-replace-verified -> rejected.
    assert_eq!(
        parse_args(argv(vec![
            "--live-micro".into(),
            "--feed".into(),
            format!("p1:AAA-BBB:{}", env_path.display()),
            "--post-only-instruction".into(),
            "post_only".into(),
            "--requote-mode".into(),
            "replace".into(),
            "--confirm-post-only-verified".into(),
        ]))
        .unwrap_err(),
        CliError::MissingSafetyFlag("--confirm-replace-verified")
    );

    // Unique symbols > cfg.max_pairs -> rejected at step 2 before any HTTP call.
    let cfg_path = tmp.path.join("cfg_1pair.json");
    let cfg = EngineConfig {
        max_pairs: 1,
        ..Default::default()
    };
    fs::write(&cfg_path, serde_json::to_string(&cfg).unwrap()).unwrap();
    let env_s = write_sub_account_env(&tmp.path, "sas", "key-sensor", 3, &server.uri());
    let CliAction::Run(mut args_max) = parse_args(argv(vec![
        "--live-micro".into(),
        "--config".into(),
        cfg_path.display().to_string(),
        "--feed".into(),
        format!("p1:AAA-BBB:{}", env_path.display()),
        "--sensor-feed".into(),
        format!("s1:CCC-BBB:{}", env_s.display()),
        "--out-dir".into(),
        out_dir.display().to_string(),
        "--post-only-instruction".into(),
        "post_only".into(),
        "--confirm-post-only-verified".into(),
        "--min-free-mib".into(),
        "256".into(),
    ]))
    .unwrap() else {
        panic!("expected Run");
    };
    assert_eq!(
        run_startup(*args_max.clone(), StartupOptions::default())
            .await
            .err(),
        Some(StartupError::TooManyPairs {
            unique_symbols: 2,
            max_pairs: 1
        })
    );
    assert_eq!(server.received_requests().await.unwrap().len(), 0);

    // price_step_fallback == true without override nor --confirm-price-step-verified -> rejected at step 5.
    Mock::given(method("GET"))
        .and(path("/api/1.0/configuration/pairs"))
        .respond_with(ResponseTemplate::new(200).set_body_json(pairs_response_for("AAA/BBB", true)))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/balances"))
        .respond_with(ResponseTemplate::new(200).set_body_json(balances_response("AAA", "BBB")))
        .mount(&server)
        .await;
    args_max.sensor_feeds.clear();
    args_max.engine.max_pairs = 1;
    let err_fb = run_startup(*args_max, StartupOptions::default())
        .await
        .err()
        .expect("must fail on unverified price_step_fallback");
    assert!(matches!(
        err_fb,
        StartupError::UnverifiedPriceStepFallback { .. }
    ));
}

/// Test dédié obligatoire **Nit 4** (`ARCHITECTURE_PHASE2.md` §5 Nit 4) exercé via `run_engine`
/// de bout en bout (y compris l'arrêt propre sans `DELETE` sur l'orphelin étape 6 et le second redémarrage).
#[tokio::test]
async fn ack_kill_switch_clears_global_latch_but_keeps_orphan_pair_quarantined_without_delete() {
    let tmp = TempDir::new("nit4");
    let srv_p1 = MockServer::start().await;
    let srv_p2 = MockServer::start().await;

    let env_p1 = write_sub_account_env(&tmp.path, "p1", "api-key-nit4-sa1", 10, &srv_p1.uri());
    let env_p2 = write_sub_account_env(&tmp.path, "p2", "api-key-nit4-sa2", 20, &srv_p2.uri());
    let sa1_id = load_strict_env(&env_p1).unwrap().sub_account_id().clone();
    let sa2_id = load_strict_env(&env_p2).unwrap().sub_account_id().clone();
    let p1_pair = TradingPair::parse("AAA-BBB").unwrap();
    let p2_pair = TradingPair::parse("CCC-BBB").unwrap();
    let out_dir = tmp.path.join("exec_out");

    // Précondition : GlobalKillSwitch persisté dans exec-*.ndjson valide.
    let sid = format_session_id(current_epoch_ms().saturating_sub(1000), 200, 1).unwrap();
    write_exec_line(
        &out_dir,
        &sid,
        "exec-20261225-10.ndjson",
        &ExecutionRecordEnvelope {
            exec_schema_version: EXEC_SCHEMA_VERSION,
            session_id: sid.clone(),
            seq_id: 1,
            mono_us: 1000,
            epoch_ms: 1_700_000_000_000,
            sub_account_id: None,
            feed_label: None,
            record: ExecutionRecord::StickyLatchSet {
                scope: LatchScope::GlobalKillSwitch,
                reason: "kill_switch_global_sticky".to_string(),
                ts_ms: 1_700_000_000_000,
            },
        },
    );

    // Mocks P1 : 1 orphelin actif sur AAA-BBB.
    Mock::given(method("GET"))
        .and(path("/api/1.0/configuration/pairs"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(pairs_response_for("AAA/BBB", false)),
        )
        .mount(&srv_p1)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/balances"))
        .respond_with(ResponseTemplate::new(200).set_body_json(balances_response("AAA", "BBB")))
        .mount(&srv_p1)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/orders/active"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "data": [{
                "venue_order_id": "orphan-p1-1",
                "client_order_id": "550e8400-e29b-41d4-a716-446655440099",
                "symbol": "AAA-BBB",
                "side": "buy",
                "price": "100.00",
                "quantity": "0.1",
                "state": "active"
            }],
            "metadata": {"next_cursor": null}
        })))
        .mount(&srv_p1)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/order-book/AAA-BBB"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "data": {"bids": [{"p": "100.00", "q": "1.0"}], "asks": [{"p": "100.10", "q": "1.0"}]},
            "metadata": {"timestamp": null}
        })))
        .mount(&srv_p1)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/trades/all/AAA-BBB"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"data": [], "metadata": {"next_cursor": null}})),
        )
        .mount(&srv_p1)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/trades/private/AAA-BBB"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"data": [], "metadata": {"next_cursor": null}})),
        )
        .mount(&srv_p1)
        .await;

    // Mocks P2 : 0 orphelin sur CCC-BBB.
    Mock::given(method("GET"))
        .and(path("/api/1.0/configuration/pairs"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(pairs_response_for("CCC/BBB", false)),
        )
        .mount(&srv_p2)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/balances"))
        .respond_with(ResponseTemplate::new(200).set_body_json(balances_response("CCC", "BBB")))
        .mount(&srv_p2)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/orders/active"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "data": [],
            "metadata": {"next_cursor": null}
        })))
        .mount(&srv_p2)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/order-book/CCC-BBB"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "data": {"bids": [{"p": "50.00", "q": "1.0"}], "asks": [{"p": "50.10", "q": "1.0"}]},
            "metadata": {"timestamp": null}
        })))
        .mount(&srv_p2)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/trades/all/CCC-BBB"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"data": [], "metadata": {"next_cursor": null}})),
        )
        .mount(&srv_p2)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/trades/private/CCC-BBB"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"data": [], "metadata": {"next_cursor": null}})),
        )
        .mount(&srv_p2)
        .await;

    // Invocation 1 : run_engine end-to-end avec --ack-kill-switch et arrêt propre après 1 s.
    let CliAction::Run(args1) = parse_args(argv(vec![
        "--live-micro".into(),
        "--feed".into(),
        format!("p1:AAA-BBB:{}", env_p1.display()),
        "--feed".into(),
        format!("p2:CCC-BBB:{}", env_p2.display()),
        "--out-dir".into(),
        out_dir.display().to_string(),
        "--startup-orphan-policy".into(),
        "quarantine".into(),
        "--post-only-instruction".into(),
        "post_only".into(),
        "--confirm-post-only-verified".into(),
        "--ack-kill-switch".into(),
        "--duration-secs".into(),
        "1".into(),
        "--min-free-mib".into(),
        "256".into(),
    ]))
    .unwrap() else {
        panic!("expected Run");
    };

    let summary1 = run_engine(*args1, StartupOptions::default(), None)
        .await
        .expect("Nit 4 first run_engine must pass steps 1..7 and shutdown cleanly");
    assert_eq!(summary1.cleared_latches, 1);
    assert_eq!(summary1.startup_orphan_latches, 1);
    assert_eq!(summary1.residual_open_orders_count, 1);
    assert_eq!(
        summary1
            .role_counts
            .get(&PairRoleState::Quarantined)
            .copied(),
        Some(1)
    );
    assert_eq!(
        summary1
            .role_counts
            .get(&PairRoleState::SensorOnly)
            .copied(),
        Some(1)
    );

    // 1. Zéro DELETE / POST / PUT sur les deux serveurs (y compris à l'arrêt propre!).
    assert_eq!(count_methods(&srv_p1, &["DELETE", "POST", "PUT"]).await, 0);
    assert_eq!(count_methods(&srv_p2, &["DELETE", "POST", "PUT"]).await, 0);

    // 2, 3 & 4. Vérification exacte des enregistrements NDJSON persistés (Nit 1 inclus).
    let recs1 = read_all_exec_envelopes(&out_dir);
    let expected_p1_scope = LatchScope::Pair {
        sub_account_id: sa1_id.to_string(),
        symbol: p1_pair.clone(),
    };
    assert!(recs1.iter().any(|e| {
        e.sub_account_id.as_deref() == Some(sa1_id.as_str())
            && matches!(
                &e.record,
                ExecutionRecord::StickyLatchSet { scope, .. } if scope == &expected_p1_scope
            )
    }));
    assert!(!recs1.iter().any(|e| {
        matches!(
            &e.record,
            ExecutionRecord::StickyLatchCleared { scope, .. } if scope == &expected_p1_scope
        )
    }));
    assert!(recs1.iter().any(|e| {
        e.sub_account_id.is_none()
            && matches!(
                &e.record,
                ExecutionRecord::StickyLatchCleared {
                    scope: LatchScope::GlobalKillSwitch,
                    ack_flag,
                    ..
                } if ack_flag == "--ack-kill-switch"
            )
    }));
    assert!(recs1.iter().any(|e| {
        if let ExecutionRecord::RoleAssignmentSnapshot { ref pairs, .. } = e.record {
            let p1_ok = pairs.iter().any(|p| {
                p.sub_account_id.as_deref() == Some(sa1_id.as_str())
                    && p.symbol == p1_pair
                    && p.state == PairRoleState::Quarantined
                    && p.operator_ack_required
            });
            let p2_ok = pairs.iter().any(|p| {
                p.sub_account_id.as_deref() == Some(sa2_id.as_str())
                    && p.symbol == p2_pair
                    && p.state == PairRoleState::SensorOnly
                    && !p.operator_ack_required
            });
            p1_ok && p2_ok
        } else {
            false
        }
    }));

    // 5. Second redémarrage run_engine SANS --ack-kill-switch ni --ack-quarantine :
    // franchit étape 4 mais maintient P1 en Quarantined sticky (étape 3) avec 0 DELETE/POST/PUT.
    let CliAction::Run(args2) = parse_args(argv(vec![
        "--live-micro".into(),
        "--feed".into(),
        format!("p1:AAA-BBB:{}", env_p1.display()),
        "--feed".into(),
        format!("p2:CCC-BBB:{}", env_p2.display()),
        "--out-dir".into(),
        out_dir.display().to_string(),
        "--startup-orphan-policy".into(),
        "quarantine".into(),
        "--post-only-instruction".into(),
        "post_only".into(),
        "--confirm-post-only-verified".into(),
        "--duration-secs".into(),
        "1".into(),
        "--min-free-mib".into(),
        "256".into(),
    ]))
    .unwrap() else {
        panic!("expected Run");
    };
    let summary2 = run_engine(*args2, StartupOptions::default(), None)
        .await
        .expect("second restart run_engine must pass step 4 and shutdown cleanly");
    assert_eq!(summary2.cleared_latches, 0);
    assert_eq!(summary2.residual_open_orders_count, 1);
    assert_eq!(
        summary2
            .role_counts
            .get(&PairRoleState::Quarantined)
            .copied(),
        Some(1)
    );
    assert_eq!(
        summary2
            .role_counts
            .get(&PairRoleState::SensorOnly)
            .copied(),
        Some(1)
    );
    assert_eq!(count_methods(&srv_p1, &["DELETE", "POST", "PUT"]).await, 0);
    assert_eq!(count_methods(&srv_p2, &["DELETE", "POST", "PUT"]).await, 0);
}

#[tokio::test]
async fn rate_limit_429_cooldown_is_shared_per_subaccount_and_isolated_across_subaccounts() {
    let tmp = TempDir::new("rl429");
    let srv1 = MockServer::start().await;
    let srv2 = MockServer::start().await;
    let env1 = write_sub_account_env(&tmp.path, "sa1", "k-rl-1", 31, &srv1.uri());
    let env2 = write_sub_account_env(&tmp.path, "sa2", "k-rl-2", 32, &srv2.uri());
    let (rt1, sink1) = mk_test_runtime(&env1, false, false);
    let (rt2, sink2) = mk_test_runtime(&env2, false, true);

    Mock::given(method("POST"))
        .and(path("/api/1.0/orders"))
        .respond_with(
            ResponseTemplate::new(429)
                .insert_header("Retry-After", "800")
                .set_body_string("rate limited"),
        )
        .mount(&srv1)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/1.0/orders"))
        .respond_with(|req: &Request| {
            let (cid, _, _, _) = extract_place_order_fields(req);
            ResponseTemplate::new(200).set_body_json(json!({
                "data": {"venue_order_id": "v-sa2-1", "client_order_id": cid, "state": "active"}
            }))
        })
        .mount(&srv2)
        .await;

    let out_dir = tmp.path.join("wal");
    let sid = format_session_id(current_epoch_ms(), 300, 1).unwrap();
    let (wal, _dl, wal_h) = spawn_wal_writer(WalConfig {
        out_dir,
        session_id: sid,
        max_disk_bytes: 1_000_000,
        wal_sync_mode: WalSyncMode::Flush,
        wal_sync_interval_ms: 250,
        is_replay: false,
    })
    .unwrap();
    let (_sd_tx, sd_rx) = watch::channel(None);
    let (handle1, task1) = SubAccountActor::spawn(
        Arc::clone(&rt1),
        sink1,
        wal.clone(),
        EngineConfig::default(),
        Arc::new(Mutex::new(Vec::new())),
        None,
        sd_rx.clone(),
        true,
    );
    let (handle2, task2) = SubAccountActor::spawn(
        Arc::clone(&rt2),
        sink2,
        wal.clone(),
        EngineConfig::default(),
        Arc::new(Mutex::new(Vec::new())),
        None,
        sd_rx,
        true,
    );

    let pair1 = TradingPair::parse("AAA-BBB").unwrap();
    let pair2_same_sa = TradingPair::parse("CCC-BBB").unwrap();
    let pair_sa2 = TradingPair::parse("DDD-BBB").unwrap();

    // Pair 1 on sa1 triggers HTTP 429 (800 ms Retry-After).
    let req1 = VerifiedPlaceOrder::new_post_only_gtc(
        &pair1,
        ExecOrderSide::Buy,
        FixedDecimal::parse("0.1").unwrap(),
        FixedDecimal::parse("10.0").unwrap(),
        "post_only",
    )
    .unwrap();
    let (ack1_tx, ack1_rx) = oneshot::channel();
    handle1
        .order_tx
        .send(OrderCommand::Place {
            pair: pair1,
            feed_label: Some("p1".into()),
            side: ExecOrderSide::Buy,
            price: FixedDecimal::parse("10.0").unwrap(),
            quantity: FixedDecimal::parse("0.1").unwrap(),
            post_only_instruction: "post_only".into(),
            reduce_only: false,
            local_order_seq: 1,
            t_book_recv_mono_us: rt1.origin.mono_us(),
            request: req1,
            ack: Some(ack1_tx),
        })
        .await
        .unwrap();
    let out1 = ack1_rx.await.unwrap();
    assert!(matches!(
        out1,
        ActorOrderOutcome::RejectedToIdle {
            http_status: Some(429),
            ..
        }
    ));
    assert!(rt1.cooldown_remaining_us(rt1.origin.mono_us()) > 0);

    // Pair 2 sharing the SAME sa1 is immediately contaminated by shared cooldown (0 HTTP POST sent).
    let req2 = VerifiedPlaceOrder::new_post_only_gtc(
        &pair2_same_sa,
        ExecOrderSide::Buy,
        FixedDecimal::parse("0.1").unwrap(),
        FixedDecimal::parse("20.0").unwrap(),
        "post_only",
    )
    .unwrap();
    let (ack2_tx, ack2_rx) = oneshot::channel();
    handle1
        .order_tx
        .send(OrderCommand::Place {
            pair: pair2_same_sa,
            feed_label: Some("p2".into()),
            side: ExecOrderSide::Buy,
            price: FixedDecimal::parse("20.0").unwrap(),
            quantity: FixedDecimal::parse("0.1").unwrap(),
            post_only_instruction: "post_only".into(),
            reduce_only: false,
            local_order_seq: 2,
            t_book_recv_mono_us: rt1.origin.mono_us(),
            request: req2,
            ack: Some(ack2_tx),
        })
        .await
        .unwrap();
    assert!(matches!(
        ack2_rx.await.unwrap(),
        ActorOrderOutcome::SkippedRateLimitedOrShutdown { .. }
    ));
    assert_eq!(count_methods(&srv1, &["POST"]).await, 1);

    // Second sub-account sa2 is completely unaffected and places its order immediately.
    assert_eq!(rt2.cooldown_remaining_us(rt2.origin.mono_us()), 0);
    assert!(!rt2.is_quote_paused_by_429());
    let req3 = VerifiedPlaceOrder::new_post_only_gtc(
        &pair_sa2,
        ExecOrderSide::Buy,
        FixedDecimal::parse("0.1").unwrap(),
        FixedDecimal::parse("30.0").unwrap(),
        "post_only",
    )
    .unwrap();
    let (ack3_tx, ack3_rx) = oneshot::channel();
    handle2
        .order_tx
        .send(OrderCommand::Place {
            pair: pair_sa2,
            feed_label: Some("p3".into()),
            side: ExecOrderSide::Buy,
            price: FixedDecimal::parse("30.0").unwrap(),
            quantity: FixedDecimal::parse("0.1").unwrap(),
            post_only_instruction: "post_only".into(),
            reduce_only: false,
            local_order_seq: 1,
            t_book_recv_mono_us: rt2.origin.mono_us(),
            request: req3,
            ack: Some(ack3_tx),
        })
        .await
        .unwrap();
    assert!(matches!(
        ack3_rx.await.unwrap(),
        ActorOrderOutcome::Accepted { .. }
    ));
    assert_eq!(count_methods(&srv2, &["POST"]).await, 1);

    drop(handle1);
    drop(handle2);
    let _ = task1.await;
    let _ = task2.await;
    let _ = wal.finish(None).await.unwrap();
    let _ = wal_h.await;
}

#[tokio::test]
async fn single_flight_balances_and_private_trades_coalesce_and_reject_stale_snapshot() {
    let tmp = TempDir::new("sf");
    let server = MockServer::start().await;
    let env = write_sub_account_env(&tmp.path, "sa1", "k-sf", 41, &server.uri());
    let (rt, _) = mk_test_runtime(&env, true, true);

    Mock::given(method("GET"))
        .and(path("/api/1.0/balances"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_delay(Duration::from_millis(80))
                .set_body_json(balances_response("AAA", "BBB")),
        )
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/trades/private/AAA-BBB"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_delay(Duration::from_millis(80))
                .set_body_json(json!({"data": [], "metadata": {"next_cursor": null}})),
        )
        .mount(&server)
        .await;

    // 3 concurrent balances() calls -> 1 in-flight + 1 coalesced rerun = 2 HTTP calls total (not 3).
    let (r1, r2, r3) = tokio::join!(
        rt.fetch_balances_single_flight(),
        rt.fetch_balances_single_flight(),
        rt.fetch_balances_single_flight(),
    );
    let completed = [&r1, &r2, &r3]
        .iter()
        .filter(|r| matches!(r, SingleFlightResult::Completed { .. }))
        .count();
    let coalesced = [&r1, &r2, &r3]
        .iter()
        .filter(|r| matches!(r, SingleFlightResult::Coalesced))
        .count();
    assert_eq!(completed, 1);
    assert_eq!(coalesced, 2);
    let bal_reqs = server
        .received_requests()
        .await
        .unwrap()
        .iter()
        .filter(|r| r.url.path() == "/api/1.0/balances")
        .count();
    assert_eq!(bal_reqs, 2);

    // Monotonic rejection of older snapshot (resp_send_mono_us <= prev).
    let latest = rt.latest_balance_snapshot().unwrap();
    assert!(
        !rt.try_accept_balance_snapshot(engine::actor::BalanceSnapshot {
            t_send_mono_us: latest.t_send_mono_us,
            t_send_epoch_ms: latest.t_send_epoch_ms,
            by_currency: latest.by_currency.clone(),
        })
    );

    // 3 concurrent private_trades() calls on same (sa, symbol) -> 2 HTTP calls total (1 + 1 rerun).
    let pair = TradingPair::parse("AAA-BBB").unwrap();
    let now_ms = current_epoch_ms();
    let (p1, p2, p3) = tokio::join!(
        rt.fetch_private_trades_single_flight(&pair, now_ms - 5_000, now_ms, 5),
        rt.fetch_private_trades_single_flight(&pair, now_ms - 5_000, now_ms, 5),
        rt.fetch_private_trades_single_flight(&pair, now_ms - 5_000, now_ms, 5),
    );
    let pt_completed = [&p1, &p2, &p3]
        .iter()
        .filter(|r| matches!(r, SingleFlightResult::Completed { .. }))
        .count();
    assert_eq!(pt_completed, 1);
    let pt_reqs = server
        .received_requests()
        .await
        .unwrap()
        .iter()
        .filter(|r| r.url.path() == "/api/1.0/trades/private/AAA-BBB")
        .count();
    assert_eq!(pt_reqs, 2);
}

struct SequenceStatusRespond {
    statuses: Arc<std::sync::Mutex<Vec<u16>>>,
    final_body: serde_json::Value,
}

impl Respond for SequenceStatusRespond {
    fn respond(&self, _req: &Request) -> ResponseTemplate {
        let mut guard = self
            .statuses
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(code) = guard.first().copied() {
            guard.remove(0);
            return ResponseTemplate::new(code).set_body_json(json!({"error": "transient"}));
        }
        ResponseTemplate::new(200).set_body_json(self.final_body.clone())
    }
}

#[tokio::test]
async fn actor_reconciles_all_non_connect_statuses_place_cancel_replace_and_truncated_pagination() {
    let tmp = TempDir::new("reconcile_actor");
    let server = MockServer::start().await;
    let env = write_sub_account_env(&tmp.path, "sa1", "k-rec", 51, &server.uri());
    let (rt, sink) = mk_test_runtime(&env, false, true);
    let out_dir = tmp.path.join("wal");
    let sid = format_session_id(current_epoch_ms(), 410, 1).unwrap();
    let (wal, _dl, wal_h) = spawn_wal_writer(WalConfig {
        out_dir,
        session_id: sid,
        max_disk_bytes: 10_000_000,
        wal_sync_mode: WalSyncMode::Flush,
        wal_sync_interval_ms: 250,
        is_replay: false,
    })
    .unwrap();
    let (_sd_tx, sd_rx) = watch::channel(None);
    let (handle, task) = SubAccountActor::spawn(
        Arc::clone(&rt),
        sink,
        wal.clone(),
        EngineConfig::default(),
        Arc::new(Mutex::new(Vec::new())),
        None,
        sd_rx,
        true,
    );

    let pair = TradingPair::parse("AAA-BBB").unwrap();
    let cfg = EngineConfig {
        max_reconcile_pages: 2,
        ..Default::default()
    };

    for status_code in [504u16, 408, 418, 423, 425, 500, 501] {
        server.reset().await;
        Mock::given(method("POST"))
            .and(path("/api/1.0/orders"))
            .respond_with(ResponseTemplate::new(status_code).set_body_string("err"))
            .mount(&server)
            .await;
        Mock::given(method("DELETE"))
            .and(path("/api/1.0/orders/v-live"))
            .respond_with(ResponseTemplate::new(status_code).set_body_string("err"))
            .mount(&server)
            .await;
        Mock::given(method("PUT"))
            .and(path("/api/1.0/orders/v-live"))
            .respond_with(ResponseTemplate::new(status_code).set_body_string("err"))
            .mount(&server)
            .await;

        // 1) Place via SubAccountActor -> AmbiguousNeedsReconcile -> AdoptNewLive.
        let place_req = VerifiedPlaceOrder::new_post_only_gtc(
            &pair,
            ExecOrderSide::Buy,
            FixedDecimal::parse("0.1").unwrap(),
            FixedDecimal::parse("100.0").unwrap(),
            "post_only",
        )
        .unwrap();
        let place_cid = place_req.client_order_id().to_string();
        let (ptx, prx) = oneshot::channel();
        handle
            .order_tx
            .send(OrderCommand::Place {
                pair: pair.clone(),
                feed_label: Some("p1".into()),
                side: ExecOrderSide::Buy,
                price: FixedDecimal::parse("100.0").unwrap(),
                quantity: FixedDecimal::parse("0.1").unwrap(),
                post_only_instruction: "post_only".into(),
                reduce_only: false,
                local_order_seq: 1,
                t_book_recv_mono_us: rt.origin.mono_us(),
                request: place_req,
                ack: Some(ptx),
            })
            .await
            .unwrap();
        assert!(matches!(
            prx.await.unwrap(),
            ActorOrderOutcome::AmbiguousNeedsReconcile { .. }
        ));

        Mock::given(method("GET"))
            .and(path("/api/1.0/orders/active"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "data": [{"venue_order_id": "v-found", "client_order_id": place_cid, "state": "active"}],
                "metadata": {"next_cursor": null}
            })))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/api/1.0/orders/historical"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "data": [],
                "metadata": {"next_cursor": null}
            })))
            .mount(&server)
            .await;

        let place_origin = AmbiguousOrigin::Place {
            v: OrderVersion {
                client_order_id: place_cid,
                venue_order_id: None,
                parent_client_order_id: None,
                local_order_seq: 1,
                side: ExecOrderSide::Buy,
                price: FixedDecimal::parse("100.0").unwrap(),
                original_qty: FixedDecimal::parse("0.1").unwrap(),
                remaining_qty: FixedDecimal::parse("0.1").unwrap(),
                filled_qty_confirmed: None,
                accounted_fills: FixedDecimal::ZERO,
                sent_mono_us: 1000,
                sent_ts_ms: current_epoch_ms(),
                t_ack_mono_us: None,
                fee_quote_reserved: FixedDecimal::ZERO,
            },
        };
        let (dec, _, trunc, _, _) = rt
            .reconcile_ambiguous_detailed(
                &pair,
                &place_origin,
                rt.origin.mono_us(),
                current_epoch_ms(),
                current_epoch_ms(),
                &cfg,
                false,
                false,
            )
            .await
            .unwrap();
        assert!(!trunc);
        assert_eq!(
            dec,
            ReconcileDecision::AdoptNewLive {
                venue_order_id: "v-found".into()
            }
        );

        // 2) Cancel via SubAccountActor -> NeedsReconciliation.
        let (ctx, crx) = oneshot::channel();
        handle
            .cancel_tx
            .send(CancelCommand {
                pair: pair.clone(),
                feed_label: Some("p1".into()),
                side: ExecOrderSide::Buy,
                venue_order_id: "v-live".into(),
                client_order_id: "cid-v-live".into(),
                local_order_seq: 2,
                t_book_recv_mono_us: rt.origin.mono_us(),
                reason: "test_cancel",
                ack: Some(ctx),
            })
            .await
            .unwrap();
        assert!(matches!(
            crx.await.unwrap(),
            ActorCancelOutcome::NeedsReconciliation { .. }
        ));

        // 3) Replace via SubAccountActor -> AmbiguousNeedsReconcile.
        let rep_req = VerifiedReplaceOrder::new_post_only_gtc(
            Some(FixedDecimal::parse("0.1").unwrap()),
            Some(FixedDecimal::parse("101.0").unwrap()),
            "post_only",
        )
        .unwrap();
        let rep_cid = rep_req.client_order_id().to_string();
        let (rtx, rrx) = oneshot::channel();
        handle
            .order_tx
            .send(OrderCommand::Replace {
                pair: pair.clone(),
                feed_label: Some("p1".into()),
                side: ExecOrderSide::Buy,
                venue_order_id: "v-live".into(),
                parent_client_order_id: "cid-v-live".into(),
                price: FixedDecimal::parse("101.0").unwrap(),
                quantity: FixedDecimal::parse("0.1").unwrap(),
                post_only_instruction: "post_only".into(),
                reduce_only: false,
                local_order_seq: 3,
                t_book_recv_mono_us: rt.origin.mono_us(),
                request: rep_req,
                ack: Some(rtx),
            })
            .await
            .unwrap();
        assert!(matches!(
            rrx.await.unwrap(),
            ActorOrderOutcome::AmbiguousNeedsReconcile { .. }
        ));

        // Reconcile Cancel & Replace against active/historical mocks showing v-live & v-rep both active -> DoubleLive.
        server.reset().await;
        Mock::given(method("GET"))
            .and(path("/api/1.0/orders/active"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "data": [
                    {"venue_order_id": "v-live", "client_order_id": "cid-v-live", "state": "active"},
                    {"venue_order_id": "v-rep", "client_order_id": rep_cid, "state": "active"}
                ],
                "metadata": {"next_cursor": null}
            })))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/api/1.0/orders/historical"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "data": [],
                "metadata": {"next_cursor": null}
            })))
            .mount(&server)
            .await;

        let cancel_origin = AmbiguousOrigin::Cancel {
            v: OrderVersion {
                client_order_id: "cid-v-live".into(),
                venue_order_id: Some("v-live".into()),
                parent_client_order_id: None,
                local_order_seq: 2,
                side: ExecOrderSide::Buy,
                price: FixedDecimal::parse("100.0").unwrap(),
                original_qty: FixedDecimal::parse("0.1").unwrap(),
                remaining_qty: FixedDecimal::parse("0.1").unwrap(),
                filled_qty_confirmed: None,
                accounted_fills: FixedDecimal::ZERO,
                sent_mono_us: 1000,
                sent_ts_ms: current_epoch_ms(),
                t_ack_mono_us: Some(1500),
                fee_quote_reserved: FixedDecimal::ZERO,
            },
        };
        let (c_dec, _, c_trunc, _, _) = rt
            .reconcile_ambiguous_detailed(
                &pair,
                &cancel_origin,
                rt.origin.mono_us(),
                current_epoch_ms(),
                current_epoch_ms(),
                &cfg,
                false,
                false,
            )
            .await
            .unwrap();
        assert!(!c_trunc);
        assert!(matches!(c_dec, ReconcileDecision::RestoreV1Live { .. }));

        let rep_origin = AmbiguousOrigin::Replace {
            v1: OrderVersion {
                client_order_id: "cid-v-live".into(),
                venue_order_id: Some("v-live".into()),
                parent_client_order_id: None,
                local_order_seq: 2,
                side: ExecOrderSide::Buy,
                price: FixedDecimal::parse("100.0").unwrap(),
                original_qty: FixedDecimal::parse("0.1").unwrap(),
                remaining_qty: FixedDecimal::parse("0.1").unwrap(),
                filled_qty_confirmed: None,
                accounted_fills: FixedDecimal::ZERO,
                sent_mono_us: 1000,
                sent_ts_ms: current_epoch_ms(),
                t_ack_mono_us: Some(1500),
                fee_quote_reserved: FixedDecimal::ZERO,
            },
            v2: Box::new(OrderVersion {
                client_order_id: rep_cid,
                venue_order_id: None,
                parent_client_order_id: Some("cid-v-live".into()),
                local_order_seq: 3,
                side: ExecOrderSide::Buy,
                price: FixedDecimal::parse("101.0").unwrap(),
                original_qty: FixedDecimal::parse("0.1").unwrap(),
                remaining_qty: FixedDecimal::parse("0.1").unwrap(),
                filled_qty_confirmed: None,
                accounted_fills: FixedDecimal::ZERO,
                sent_mono_us: 2000,
                sent_ts_ms: current_epoch_ms(),
                t_ack_mono_us: None,
                fee_quote_reserved: FixedDecimal::ZERO,
            }),
        };
        let (r_dec, _, r_trunc, _, _) = rt
            .reconcile_ambiguous_detailed(
                &pair,
                &rep_origin,
                rt.origin.mono_us(),
                current_epoch_ms(),
                current_epoch_ms(),
                &cfg,
                false,
                false,
            )
            .await
            .unwrap();
        assert!(!r_trunc);
        assert_eq!(
            r_dec,
            ReconcileDecision::DoubleLiveCancelBothAndQuarantine {
                v1_venue_order_id: "v-live".into(),
                v2_venue_order_id: "v-rep".into(),
                escalate: QuarantineReason::DoubleLiveReplace,
            }
        );
    }

    // 4) Truncated pagination (next_cursor.is_some()) must NEVER conclude "absent" / Idle.
    server.reset().await;
    let page_counter = Arc::new(AtomicU64::new(0));
    let pc = Arc::clone(&page_counter);
    Mock::given(method("GET"))
        .and(path("/api/1.0/orders/active"))
        .respond_with(move |_req: &Request| {
            let n = pc.fetch_add(1, Ordering::Relaxed);
            ResponseTemplate::new(200).set_body_json(json!({
                "data": [],
                "metadata": {"next_cursor": format!("cur-{n}")}
            }))
        })
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/orders/historical"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "data": [],
            "metadata": {"next_cursor": null}
        })))
        .mount(&server)
        .await;

    let missing_origin = AmbiguousOrigin::Place {
        v: OrderVersion {
            client_order_id: "cid-missing".into(),
            venue_order_id: None,
            parent_client_order_id: None,
            local_order_seq: 9,
            side: ExecOrderSide::Buy,
            price: FixedDecimal::parse("100.0").unwrap(),
            original_qty: FixedDecimal::parse("0.1").unwrap(),
            remaining_qty: FixedDecimal::parse("0.1").unwrap(),
            filled_qty_confirmed: None,
            accounted_fills: FixedDecimal::ZERO,
            sent_mono_us: 1000,
            sent_ts_ms: current_epoch_ms(),
            t_ack_mono_us: None,
            fee_quote_reserved: FixedDecimal::ZERO,
        },
    };
    let (t_dec, _, t_trunc, _, _) = rt
        .reconcile_ambiguous_detailed(
            &pair,
            &missing_origin,
            rt.origin.mono_us(),
            current_epoch_ms(),
            current_epoch_ms(),
            &cfg,
            false,
            false,
        )
        .await
        .unwrap();
    assert!(
        t_trunc,
        "next_cursor.is_some() past max_reconcile_pages must flag truncated"
    );
    assert_eq!(t_dec, ReconcileDecision::ContinueScanning);

    // After timeout, truncated pagination must quarantine, NEVER adopt absent/terminal.
    let (t_dec_to, _, t_trunc_to, _, _) = rt
        .reconcile_ambiguous_detailed(
            &pair,
            &missing_origin,
            0,
            current_epoch_ms(),
            current_epoch_ms(),
            &EngineConfig {
                reconcile_timeout_ms: 1,
                max_reconcile_pages: 2,
                ..cfg.clone()
            },
            false,
            false,
        )
        .await
        .unwrap();
    assert!(t_trunc_to);
    assert!(matches!(
        t_dec_to,
        ReconcileDecision::QuarantineSlotAndPair { .. }
    ));

    // 5) Eventual consistency: order() returns 404 twice then 200.
    server.reset().await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/orders/v-ev"))
        .respond_with(SequenceStatusRespond {
            statuses: Arc::new(std::sync::Mutex::new(vec![404, 404])),
            final_body: json!({"data": {"venue_order_id": "v-ev", "state": "filled", "filled_size": "0.1"}}),
        })
        .mount(&server)
        .await;
    let found = rt
        .fetch_order_with_404_retries("v-ev")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(found.venue_order_id, "v-ev");
    assert_eq!(found.filled_size, Some(FixedDecimal::parse("0.1").unwrap()));

    drop(handle);
    let _ = task.await;
    let _ = wal.finish(None).await.unwrap();
    let _ = wal_h.await;
}

#[tokio::test]
async fn private_trades_both_adapters_persist_exact_latch_scopes_and_place_404_is_pair_sticky() {
    let tmp = TempDir::new("priv_scopes");
    let pair = TradingPair::parse("AAA-BBB").unwrap();

    // 1) place_order 404 via SubAccountActor -> exact LatchScope::Pair sticky latch.
    {
        let server = MockServer::start().await;
        let env = write_sub_account_env(&tmp.path, "sa_p404", "k-p404", 60, &server.uri());
        let sa_id = load_strict_env(&env).unwrap().sub_account_id().clone();
        let out_dir = tmp.path.join("wal_p404");
        let (wal, _dl, wal_h) = spawn_wal_writer(WalConfig {
            out_dir: out_dir.clone(),
            session_id: format_session_id(current_epoch_ms(), 420, 1).unwrap(),
            max_disk_bytes: 10_000_000,
            wal_sync_mode: WalSyncMode::Flush,
            wal_sync_interval_ms: 250,
            is_replay: false,
        })
        .unwrap();
        Mock::given(method("POST"))
            .and(path("/api/1.0/orders"))
            .respond_with(ResponseTemplate::new(404).set_body_string("not found"))
            .mount(&server)
            .await;
        let (rt, sink) = mk_test_runtime(&env, true, true);
        let (_sd_tx, sd_rx) = watch::channel(None);
        let (handle, task) = SubAccountActor::spawn(
            Arc::clone(&rt),
            sink,
            wal.clone(),
            EngineConfig::default(),
            Arc::new(Mutex::new(Vec::new())),
            None,
            sd_rx,
            true,
        );
        let req = VerifiedPlaceOrder::new_post_only_gtc(
            &pair,
            ExecOrderSide::Buy,
            FixedDecimal::parse("0.1").unwrap(),
            FixedDecimal::parse("10.0").unwrap(),
            "post_only",
        )
        .unwrap();
        let (tx, rx) = oneshot::channel();
        handle
            .order_tx
            .send(OrderCommand::Place {
                pair: pair.clone(),
                feed_label: Some("p1".into()),
                side: ExecOrderSide::Buy,
                price: FixedDecimal::parse("10.0").unwrap(),
                quantity: FixedDecimal::parse("0.1").unwrap(),
                post_only_instruction: "post_only".into(),
                reduce_only: false,
                local_order_seq: 1,
                t_book_recv_mono_us: rt.origin.mono_us(),
                request: req,
                ack: Some(tx),
            })
            .await
            .unwrap();
        assert!(matches!(
            rx.await.unwrap(),
            ActorOrderOutcome::QuarantinedSticky {
                reason: QuarantineReason::PlaceOrderNotFound,
                http_status: Some(404)
            }
        ));
        drop(handle);
        let _ = task.await;
        let _ = wal.finish(None).await.unwrap();
        let _ = wal_h.await;
        let recs = read_all_exec_envelopes(&out_dir);
        let expected_pair = LatchScope::Pair {
            sub_account_id: sa_id.to_string(),
            symbol: pair.clone(),
        };
        assert!(recs.iter().any(|e| {
            e.sub_account_id.as_deref() == Some(sa_id.as_str())
                && matches!(
                    &e.record,
                    ExecutionRecord::StickyLatchSet { scope, reason, .. }
                        if scope == &expected_pair && reason == QuarantineReason::PlaceOrderNotFound.code()
                )
        }));
    }

    // 2) private_trades end-to-end via run_engine for BOTH use_raw_private = false AND true.
    for use_raw_private in [false, true] {
        for (idx, (status, body, expect_sub_account_scope, expected_reason)) in [
            (
                404u16,
                "missing",
                false,
                QuarantineReason::PrivateTradesNotFound,
            ),
            (
                400,
                "bad",
                true,
                QuarantineReason::PrivateTradesStructuralHttp,
            ),
            (
                409,
                "conflict",
                true,
                QuarantineReason::PrivateTradesStructuralHttp,
            ),
            (
                422,
                "unprocessable",
                true,
                QuarantineReason::PrivateTradesStructuralHttp,
            ),
            (
                200,
                "{not json",
                true,
                QuarantineReason::PrivateTradesSchemaError,
            ),
            (
                405,
                "method_not_allowed",
                false,
                QuarantineReason::FatalError {
                    sub_account_wide: false,
                },
            ),
            (
                410,
                "gone",
                false,
                QuarantineReason::FatalError {
                    sub_account_wide: false,
                },
            ),
            (
                302,
                "redirect",
                true,
                QuarantineReason::FatalError {
                    sub_account_wide: true,
                },
            ),
            (
                401,
                "unauth",
                true,
                QuarantineReason::FatalError {
                    sub_account_wide: true,
                },
            ),
            (
                403,
                "forbid",
                true,
                QuarantineReason::FatalError {
                    sub_account_wide: true,
                },
            ),
        ]
        .into_iter()
        .enumerate()
        {
            let server = MockServer::start().await;
            let tag = format!("pt_{use_raw_private}_{status}_{idx}");
            let env = write_sub_account_env(
                &tmp.path,
                &tag,
                &format!("key-{tag}"),
                (70 + idx as u8).wrapping_add(u8::from(use_raw_private) * 20),
                &server.uri(),
            );
            let sa_id = load_strict_env(&env).unwrap().sub_account_id().clone();
            let out_dir = tmp.path.join(format!("out_{tag}"));

            Mock::given(method("GET"))
                .and(path("/api/1.0/configuration/pairs"))
                .respond_with(
                    ResponseTemplate::new(200).set_body_json(pairs_response_for("AAA/BBB", false)),
                )
                .mount(&server)
                .await;
            Mock::given(method("GET"))
                .and(path("/api/1.0/balances"))
                .respond_with(
                    ResponseTemplate::new(200).set_body_json(balances_response("AAA", "BBB")),
                )
                .mount(&server)
                .await;
            Mock::given(method("GET"))
                .and(path("/api/1.0/orders/active"))
                .respond_with(
                    ResponseTemplate::new(200)
                        .set_body_json(json!({"data": [], "metadata": {"next_cursor": null}})),
                )
                .mount(&server)
                .await;
            Mock::given(method("GET"))
                .and(path("/api/1.0/order-book/AAA-BBB"))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                    "data": {"bids": [{"p": "100.00", "q": "1.0"}], "asks": [{"p": "100.10", "q": "1.0"}]},
                    "metadata": {"timestamp": null}
                })))
                .mount(&server)
                .await;
            Mock::given(method("GET"))
                .and(path("/api/1.0/trades/all/AAA-BBB"))
                .respond_with(
                    ResponseTemplate::new(200)
                        .set_body_json(json!({"data": [], "metadata": {"next_cursor": null}})),
                )
                .mount(&server)
                .await;
            Mock::given(method("GET"))
                .and(path("/api/1.0/trades/private/AAA-BBB"))
                .respond_with(ResponseTemplate::new(status).set_body_string(body))
                .mount(&server)
                .await;

            let cfg_path = tmp.path.join(format!("cfg_{tag}.json"));
            let cfg = EngineConfig {
                private_trades_interval_ms: 250,
                private_trades_overlap_ms: 1_000,
                min_free_mib: 256,
                ..Default::default()
            };
            fs::write(&cfg_path, serde_json::to_string(&cfg).unwrap()).unwrap();

            let CliAction::Run(args) = parse_args(argv(vec![
                "--live-micro".into(),
                "--config".into(),
                cfg_path.display().to_string(),
                "--feed".into(),
                format!("p1:AAA-BBB:{}", env.display()),
                "--out-dir".into(),
                out_dir.display().to_string(),
                "--post-only-instruction".into(),
                "post_only".into(),
                "--confirm-post-only-verified".into(),
                "--duration-secs".into(),
                "1".into(),
                "--min-free-mib".into(),
                "256".into(),
            ]))
            .unwrap() else {
                panic!("expected Run");
            };

            let summary = run_engine(
                *args,
                StartupOptions {
                    use_raw_private_trades: use_raw_private,
                    ..Default::default()
                },
                None,
            )
            .await
            .expect("run_engine must finish and persist latch");
            assert_eq!(
                summary
                    .role_counts
                    .get(&PairRoleState::Quarantined)
                    .copied(),
                Some(1),
                "expected Quarantined for use_raw={use_raw_private} status={status}"
            );
            if matches!(status, 302 | 401 | 403) {
                assert_eq!(
                    summary.fatal_feeds_count, 1,
                    "sub-account fatal {status} must trigger fatal_feeds_count=1 (use_raw={use_raw_private})"
                );
            } else {
                assert_eq!(
                    summary.fatal_feeds_count, 0,
                    "non-sub-account status {status} must NOT set fatal_triggered (use_raw={use_raw_private})"
                );
                assert_eq!(
                    summary.exit_code(),
                    0,
                    "non-sub-account status {status} must NOT abort sub-account (use_raw={use_raw_private})"
                );
            }

            let recs = read_all_exec_envelopes(&out_dir);
            let latches: Vec<(&LatchScope, &str)> = recs
                .iter()
                .filter_map(|e| match &e.record {
                    ExecutionRecord::StickyLatchSet { scope, reason, .. } => {
                        Some((scope, reason.as_str()))
                    }
                    _ => None,
                })
                .collect();
            let expected_scope = if expect_sub_account_scope {
                LatchScope::SubAccount {
                    sub_account_id: sa_id.to_string(),
                }
            } else {
                LatchScope::Pair {
                    sub_account_id: sa_id.to_string(),
                    symbol: pair.clone(),
                }
            };
            assert!(
                latches
                    .iter()
                    .any(|(sc, r)| *sc == &expected_scope && *r == expected_reason.code()),
                "use_raw={use_raw_private} status={status}: expected {expected_scope:?} / {}, got {latches:?}",
                expected_reason.code()
            );
            if !expect_sub_account_scope {
                assert!(
                    !latches
                        .iter()
                        .any(|(sc, _)| matches!(sc, LatchScope::SubAccount { .. })),
                    "status {status} must NOT escalate to SubAccount scope (use_raw={use_raw_private})"
                );
            }
        }
    }
}

#[tokio::test]
async fn run_engine_fatal_302_401_403_aborts_subaccount_and_405_410_isolates_pair_only() {
    let tmp = TempDir::new("fatal_scope");

    // 1) Sub-account-wide fatal: 302, 401, 403 -> non-zero exit + StickyLatchSet(SubAccount).
    for (idx, status) in [302u16, 401, 403].into_iter().enumerate() {
        let server = MockServer::start().await;
        let tag = format!("fatal_sa_{status}");
        let env = write_sub_account_env(
            &tmp.path,
            &tag,
            &format!("k-{tag}"),
            100 + idx as u8,
            &server.uri(),
        );
        let sa_id = load_strict_env(&env).unwrap().sub_account_id().clone();
        let out_dir = tmp.path.join(format!("out_{tag}"));

        Mock::given(method("GET"))
            .and(path("/api/1.0/configuration/pairs"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(pairs_response_for("AAA/BBB", false)),
            )
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/api/1.0/balances"))
            .respond_with(ResponseTemplate::new(200).set_body_json(balances_response("AAA", "BBB")))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/api/1.0/orders/active"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(json!({"data": [], "metadata": {"next_cursor": null}})),
            )
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/api/1.0/order-book/AAA-BBB"))
            .respond_with(ResponseTemplate::new(status).set_body_string("fatal"))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/api/1.0/trades/all/AAA-BBB"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(json!({"data": [], "metadata": {"next_cursor": null}})),
            )
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/api/1.0/trades/private/AAA-BBB"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(json!({"data": [], "metadata": {"next_cursor": null}})),
            )
            .mount(&server)
            .await;

        let cfg_path = tmp.path.join(format!("cfg_{tag}.json"));
        fs::write(
            &cfg_path,
            serde_json::to_string(&EngineConfig {
                book_interval_ms: 200,
                min_free_mib: 256,
                ..Default::default()
            })
            .unwrap(),
        )
        .unwrap();

        let CliAction::Run(args) = parse_args(argv(vec![
            "--live-micro".into(),
            "--config".into(),
            cfg_path.display().to_string(),
            "--feed".into(),
            format!("p1:AAA-BBB:{}", env.display()),
            "--out-dir".into(),
            out_dir.display().to_string(),
            "--post-only-instruction".into(),
            "post_only".into(),
            "--confirm-post-only-verified".into(),
            "--duration-secs".into(),
            "5".into(),
            "--min-free-mib".into(),
            "256".into(),
        ]))
        .unwrap() else {
            panic!("expected Run");
        };
        let summary = run_engine(*args, StartupOptions::default(), None)
            .await
            .unwrap();
        assert_eq!(summary.exit_code(), 1, "fatal {status} must exit non-zero");
        assert_eq!(summary.fatal_feeds_count, 1);
        assert_eq!(summary.shutdown_reason, EngineShutdownReason::FatalFeed);
        let recs = read_all_exec_envelopes(&out_dir);
        let expected_sa = LatchScope::SubAccount {
            sub_account_id: sa_id.to_string(),
        };
        assert!(recs.iter().any(|e| {
            e.sub_account_id.as_deref() == Some(sa_id.as_str())
                && matches!(
                    &e.record,
                    ExecutionRecord::StickyLatchSet { scope, reason, .. }
                        if scope == &expected_sa && reason == "fatal_error_sub_account_sticky"
                )
        }));
    }

    // 2) Pair-local fatal: 405, 410 on AAA-BBB while CCC-BBB shares the SAME sub-account.
    for (idx, status) in [405u16, 410].into_iter().enumerate() {
        let server = MockServer::start().await;
        let tag = format!("fatal_pair_{status}");
        let env = write_sub_account_env(
            &tmp.path,
            &tag,
            &format!("k-{tag}"),
            110 + idx as u8,
            &server.uri(),
        );
        let sa_id = load_strict_env(&env).unwrap().sub_account_id().clone();
        let out_dir = tmp.path.join(format!("out_{tag}"));
        let ccc_hits = Arc::new(AtomicU64::new(0));
        let ccc_hits_c = Arc::clone(&ccc_hits);

        Mock::given(method("GET"))
            .and(path("/api/1.0/configuration/pairs"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(pairs_response_multi(&[
                    ("AAA/BBB", "0.001", "0.01", "0.01", "0.1"),
                    ("CCC/BBB", "0.001", "0.01", "0.01", "0.1"),
                ])),
            )
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/api/1.0/balances"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(balances_response_custom(&[
                    ("AAA", "1.0"),
                    ("CCC", "1.0"),
                    ("BBB", "100.0"),
                ])),
            )
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/api/1.0/orders/active"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(json!({"data": [], "metadata": {"next_cursor": null}})),
            )
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/api/1.0/order-book/AAA-BBB"))
            .respond_with(ResponseTemplate::new(status).set_body_string("pair gone"))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/api/1.0/order-book/CCC-BBB"))
            .respond_with(move |_req: &Request| {
                ccc_hits_c.fetch_add(1, Ordering::Relaxed);
                ResponseTemplate::new(200).set_body_json(json!({
                    "data": {"bids": [{"p": "50.00", "q": "1.0"}], "asks": [{"p": "50.10", "q": "1.0"}]},
                    "metadata": {"timestamp": null}
                }))
            })
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/api/1.0/trades/all/AAA-BBB"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(json!({"data": [], "metadata": {"next_cursor": null}})),
            )
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/api/1.0/trades/all/CCC-BBB"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(json!({"data": [], "metadata": {"next_cursor": null}})),
            )
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/api/1.0/trades/private/AAA-BBB"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(json!({"data": [], "metadata": {"next_cursor": null}})),
            )
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/api/1.0/trades/private/CCC-BBB"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(json!({"data": [], "metadata": {"next_cursor": null}})),
            )
            .mount(&server)
            .await;

        let cfg_path = tmp.path.join(format!("cfg_{tag}.json"));
        fs::write(
            &cfg_path,
            serde_json::to_string(&EngineConfig {
                book_interval_ms: 200,
                min_free_mib: 256,
                ..Default::default()
            })
            .unwrap(),
        )
        .unwrap();

        let CliAction::Run(args) = parse_args(argv(vec![
            "--live-micro".into(),
            "--config".into(),
            cfg_path.display().to_string(),
            "--feed".into(),
            format!("p1:AAA-BBB:{}", env.display()),
            "--feed".into(),
            format!("p2:CCC-BBB:{}", env.display()),
            "--out-dir".into(),
            out_dir.display().to_string(),
            "--post-only-instruction".into(),
            "post_only".into(),
            "--confirm-post-only-verified".into(),
            "--duration-secs".into(),
            "1".into(),
            "--min-free-mib".into(),
            "256".into(),
        ]))
        .unwrap() else {
            panic!("expected Run");
        };
        let summary = run_engine(*args, StartupOptions::default(), None)
            .await
            .unwrap();
        assert_eq!(
            summary.exit_code(),
            0,
            "pair-local {status} must NOT abort sub-account"
        );
        assert_eq!(summary.fatal_feeds_count, 0);
        assert_eq!(
            summary
                .role_counts
                .get(&PairRoleState::Quarantined)
                .copied(),
            Some(1)
        );
        assert_eq!(
            summary.role_counts.get(&PairRoleState::SensorOnly).copied(),
            Some(1)
        );
        assert!(ccc_hits.load(Ordering::Relaxed) >= 2);

        let recs = read_all_exec_envelopes(&out_dir);
        let expected_pair = LatchScope::Pair {
            sub_account_id: sa_id.to_string(),
            symbol: TradingPair::parse("AAA-BBB").unwrap(),
        };
        assert!(recs.iter().any(|e| {
            e.sub_account_id.as_deref() == Some(sa_id.as_str())
                && matches!(
                    &e.record,
                    ExecutionRecord::StickyLatchSet { scope, reason, .. }
                        if scope == &expected_pair && reason == "fatal_error_pair_sticky"
                )
        }));
        assert!(!recs.iter().any(|e| matches!(
            &e.record,
            ExecutionRecord::StickyLatchSet {
                scope: LatchScope::SubAccount { .. },
                ..
            }
        )));
    }
}

#[tokio::test]
async fn run_engine_inventory_drift_base_polls_private_trades_around_balances() {
    let tmp = TempDir::new("drift_base");
    let server = MockServer::start().await;
    let env = write_sub_account_env(&tmp.path, "sa1", "k-drift-b", 121, &server.uri());
    let sa_id = load_strict_env(&env).unwrap().sub_account_id().clone();
    let out_dir = tmp.path.join("out");
    let bal_calls = Arc::new(AtomicU64::new(0));
    let bal_calls_c = Arc::clone(&bal_calls);
    let seq_log: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(Vec::new()));
    let seq_b = Arc::clone(&seq_log);
    let seq_p = Arc::clone(&seq_log);

    Mock::given(method("GET"))
        .and(path("/api/1.0/configuration/pairs"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(pairs_response_for("AAA/BBB", false)),
        )
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/balances"))
        .respond_with(move |_req: &Request| {
            let n = bal_calls_c.fetch_add(1, Ordering::Relaxed);
            if n >= 1 {
                seq_b.lock().unwrap().push("balances");
                // Unexpected base balance jump of +2.0 AAA (> tolerance 0.01).
                ResponseTemplate::new(200).set_body_json(balances_response_custom(&[
                    ("AAA", "3.0"),
                    ("BBB", "100.0"),
                ]))
            } else {
                ResponseTemplate::new(200).set_body_json(balances_response_custom(&[
                    ("AAA", "1.0"),
                    ("BBB", "100.0"),
                ]))
            }
        })
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/trades/private/AAA-BBB"))
        .respond_with(move |_req: &Request| {
            seq_p.lock().unwrap().push("private_trades");
            ResponseTemplate::new(200)
                .set_body_json(json!({"data": [], "metadata": {"next_cursor": null}}))
        })
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/orders/active"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"data": [], "metadata": {"next_cursor": null}})),
        )
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/order-book/AAA-BBB"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "data": {"bids": [{"p": "100.00", "q": "1.0"}], "asks": [{"p": "100.10", "q": "1.0"}]},
            "metadata": {"timestamp": null}
        })))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/trades/all/AAA-BBB"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"data": [], "metadata": {"next_cursor": null}})),
        )
        .mount(&server)
        .await;

    let cfg_path = tmp.path.join("cfg_drift_b.json");
    let cfg = EngineConfig {
        reconcile_interval_secs: 5,
        drift_grace_ms: 1_000,
        max_drift_blind_secs: 30,
        k_drift: 2,
        inv_drift_tolerance_base: FixedDecimal::parse("0.01").unwrap(),
        inv_drift_tolerance_quote: FixedDecimal::parse("1.0").unwrap(),
        private_trades_interval_ms: 2_000,
        private_trades_overlap_ms: 2_000,
        min_free_mib: 256,
        ..Default::default()
    };
    fs::write(&cfg_path, serde_json::to_string(&cfg).unwrap()).unwrap();

    let CliAction::Run(args) = parse_args(argv(vec![
        "--live-micro".into(),
        "--config".into(),
        cfg_path.display().to_string(),
        "--feed".into(),
        format!("p1:AAA-BBB:{}", env.display()),
        "--out-dir".into(),
        out_dir.display().to_string(),
        "--post-only-instruction".into(),
        "post_only".into(),
        "--confirm-post-only-verified".into(),
        "--duration-secs".into(),
        "12".into(),
        "--min-free-mib".into(),
        "256".into(),
    ]))
    .unwrap() else {
        panic!("expected Run");
    };

    let summary = run_engine(*args, StartupOptions::default(), None)
        .await
        .unwrap();
    assert_eq!(
        summary
            .role_counts
            .get(&PairRoleState::Quarantined)
            .copied(),
        Some(1)
    );

    // Confirm exact private_trades -> balances -> private_trades bracketing.
    let seq = seq_log.lock().unwrap().clone();
    let has_bracket = seq
        .windows(3)
        .any(|w| w == ["private_trades", "balances", "private_trades"]);
    assert!(
        has_bracket,
        "expected private_trades -> balances -> private_trades, got {seq:?}"
    );

    let recs = read_all_exec_envelopes(&out_dir);
    let expected_pair = LatchScope::Pair {
        sub_account_id: sa_id.to_string(),
        symbol: TradingPair::parse("AAA-BBB").unwrap(),
    };
    assert!(recs.iter().any(|e| {
        e.sub_account_id.as_deref() == Some(sa_id.as_str())
            && matches!(
                &e.record,
                ExecutionRecord::StickyLatchSet { scope, reason, .. }
                    if scope == &expected_pair && reason == QuarantineReason::InventoryDriftBase.code()
            )
    }));
}

#[tokio::test]
async fn run_engine_inventory_drift_quote_polls_private_trades_around_balances() {
    let tmp = TempDir::new("drift_quote");
    let server = MockServer::start().await;
    let env = write_sub_account_env(&tmp.path, "sa1", "k-drift-q", 122, &server.uri());
    let sa_id = load_strict_env(&env).unwrap().sub_account_id().clone();
    let out_dir = tmp.path.join("out");
    let bal_calls = Arc::new(AtomicU64::new(0));
    let bal_calls_c = Arc::clone(&bal_calls);
    let seq_log: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(Vec::new()));
    let seq_b = Arc::clone(&seq_log);
    let seq_p = Arc::clone(&seq_log);

    Mock::given(method("GET"))
        .and(path("/api/1.0/configuration/pairs"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(pairs_response_for("AAA/BBB", false)),
        )
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/balances"))
        .respond_with(move |_req: &Request| {
            let n = bal_calls_c.fetch_add(1, Ordering::Relaxed);
            if n >= 1 {
                seq_b.lock().unwrap().push("balances");
                // Unexpected quote balance jump of +50.0 BBB (> tolerance 0.5).
                ResponseTemplate::new(200).set_body_json(balances_response_custom(&[
                    ("AAA", "1.0"),
                    ("BBB", "150.0"),
                ]))
            } else {
                ResponseTemplate::new(200).set_body_json(balances_response_custom(&[
                    ("AAA", "1.0"),
                    ("BBB", "100.0"),
                ]))
            }
        })
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/trades/private/AAA-BBB"))
        .respond_with(move |_req: &Request| {
            seq_p.lock().unwrap().push("private_trades");
            ResponseTemplate::new(200)
                .set_body_json(json!({"data": [], "metadata": {"next_cursor": null}}))
        })
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/orders/active"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"data": [], "metadata": {"next_cursor": null}})),
        )
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/order-book/AAA-BBB"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "data": {"bids": [{"p": "100.00", "q": "1.0"}], "asks": [{"p": "100.10", "q": "1.0"}]},
            "metadata": {"timestamp": null}
        })))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/trades/all/AAA-BBB"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"data": [], "metadata": {"next_cursor": null}})),
        )
        .mount(&server)
        .await;

    let cfg_path = tmp.path.join("cfg_drift_q.json");
    let cfg = EngineConfig {
        reconcile_interval_secs: 5,
        drift_grace_ms: 1_000,
        max_drift_blind_secs: 30,
        k_drift: 2,
        inv_drift_tolerance_base: FixedDecimal::parse("0.01").unwrap(),
        inv_drift_tolerance_quote: FixedDecimal::parse("0.5").unwrap(),
        private_trades_interval_ms: 2_000,
        private_trades_overlap_ms: 2_000,
        min_free_mib: 256,
        ..Default::default()
    };
    fs::write(&cfg_path, serde_json::to_string(&cfg).unwrap()).unwrap();

    let CliAction::Run(args) = parse_args(argv(vec![
        "--live-micro".into(),
        "--config".into(),
        cfg_path.display().to_string(),
        "--feed".into(),
        format!("p1:AAA-BBB:{}", env.display()),
        "--out-dir".into(),
        out_dir.display().to_string(),
        "--post-only-instruction".into(),
        "post_only".into(),
        "--confirm-post-only-verified".into(),
        "--duration-secs".into(),
        "12".into(),
        "--min-free-mib".into(),
        "256".into(),
    ]))
    .unwrap() else {
        panic!("expected Run");
    };

    let summary = run_engine(*args, StartupOptions::default(), None)
        .await
        .unwrap();
    assert_eq!(
        summary
            .role_counts
            .get(&PairRoleState::Quarantined)
            .copied(),
        Some(1)
    );

    let seq = seq_log.lock().unwrap().clone();
    let has_bracket = seq
        .windows(3)
        .any(|w| w == ["private_trades", "balances", "private_trades"]);
    assert!(
        has_bracket,
        "expected private_trades -> balances -> private_trades, got {seq:?}"
    );

    let recs = read_all_exec_envelopes(&out_dir);
    let expected_sa = LatchScope::SubAccount {
        sub_account_id: sa_id.to_string(),
    };
    assert!(recs.iter().any(|e| {
        e.sub_account_id.as_deref() == Some(sa_id.as_str())
            && matches!(
                &e.record,
                ExecutionRecord::StickyLatchSet { scope, reason, .. }
                    if scope == &expected_sa && reason == QuarantineReason::InventoryDriftQuote.code()
            )
    }));
}

#[tokio::test]
async fn shield_tier2_actor_cancels_immediately_without_wal_order_intent() {
    let tmp = TempDir::new("shield_actor");
    let server = MockServer::start().await;
    let env = write_sub_account_env(&tmp.path, "sa1", "k-sh-act", 131, &server.uri());
    let (rt, sink) = mk_test_runtime(&env, false, true);
    let pair = TradingPair::parse("AAA-BBB").unwrap();
    let out_dir = tmp.path.join("wal");

    let http_events: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(Vec::new()));
    let post_seq = Arc::new(AtomicU64::new(0));
    let ev_del = Arc::clone(&http_events);
    let ev_post = Arc::clone(&http_events);
    let seq_post = Arc::clone(&post_seq);

    Mock::given(method("DELETE"))
        .and(path("/api/1.0/orders/v-sh-1"))
        .respond_with(move |_req: &Request| {
            ev_del.lock().unwrap().push("DELETE");
            ResponseTemplate::new(200)
        })
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/1.0/orders"))
        .respond_with(move |req: &Request| {
            let (cid, _, _, _) = extract_place_order_fields(req);
            let n = seq_post.fetch_add(1, Ordering::Relaxed) + 1;
            ev_post.lock().unwrap().push("POST");
            ResponseTemplate::new(200)
                .set_delay(Duration::from_millis(400))
                .set_body_json(json!({
                    "data": {
                        "venue_order_id": format!("v-slow-{n}"),
                        "client_order_id": cid,
                        "state": "active"
                    }
                }))
        })
        .mount(&server)
        .await;

    let (wal, _dl, wal_h) = spawn_wal_writer(WalConfig {
        out_dir: out_dir.clone(),
        session_id: format_session_id(current_epoch_ms(), 555, 1).unwrap(),
        max_disk_bytes: 1_000_000,
        wal_sync_mode: WalSyncMode::SyncEveryIntent,
        wal_sync_interval_ms: 250,
        is_replay: false,
    })
    .unwrap();
    let (_sd_tx, sd_rx) = watch::channel(None);
    let (handle, task) = SubAccountActor::spawn(
        rt,
        sink,
        wal.clone(),
        EngineConfig {
            wal_sync_mode: WalSyncMode::SyncEveryIntent,
            ..Default::default()
        },
        Arc::new(Mutex::new(Vec::new())),
        None,
        sd_rx,
        true,
    );

    // 1) Soumettre `place1` (lent 400 ms + fsync OrderIntent) puis `place2` en file AVANT `Cancel`.
    let req1 = VerifiedPlaceOrder::new_post_only_gtc(
        &pair,
        ExecOrderSide::Buy,
        FixedDecimal::parse("0.1").unwrap(),
        FixedDecimal::parse("100.0").unwrap(),
        "post_only",
    )
    .unwrap();
    let req2 = VerifiedPlaceOrder::new_post_only_gtc(
        &pair,
        ExecOrderSide::Buy,
        FixedDecimal::parse("0.1").unwrap(),
        FixedDecimal::parse("99.0").unwrap(),
        "post_only",
    )
    .unwrap();
    let (p1_tx, p1_rx) = oneshot::channel();
    let (p2_tx, p2_rx) = oneshot::channel();
    handle
        .order_tx
        .send(OrderCommand::Place {
            pair: pair.clone(),
            feed_label: Some("p1".into()),
            side: ExecOrderSide::Buy,
            price: FixedDecimal::parse("100.0").unwrap(),
            quantity: FixedDecimal::parse("0.1").unwrap(),
            post_only_instruction: "post_only".into(),
            reduce_only: false,
            local_order_seq: 1,
            t_book_recv_mono_us: 0,
            request: req1,
            ack: Some(p1_tx),
        })
        .await
        .unwrap();
    handle
        .order_tx
        .send(OrderCommand::Place {
            pair: pair.clone(),
            feed_label: Some("p1".into()),
            side: ExecOrderSide::Buy,
            price: FixedDecimal::parse("99.0").unwrap(),
            quantity: FixedDecimal::parse("0.1").unwrap(),
            post_only_instruction: "post_only".into(),
            reduce_only: false,
            local_order_seq: 2,
            t_book_recv_mono_us: 0,
            request: req2,
            ack: Some(p2_tx),
        })
        .await
        .unwrap();
    // Laisser `place1` entrer dans son appel HTTP/fsync tout en gardant `place2` prêt sur `order_rx`.
    tokio::time::sleep(Duration::from_millis(50)).await;

    let (ctx_tx, ctx_rx) = oneshot::channel();
    let started = Instant::now();
    handle
        .cancel_tx
        .send(CancelCommand {
            pair,
            feed_label: Some("p1".into()),
            side: ExecOrderSide::Buy,
            venue_order_id: "v-sh-1".into(),
            client_order_id: "cid-sh-1".into(),
            local_order_seq: 3,
            t_book_recv_mono_us: 0,
            reason: "shield_tier2_bid",
            ack: Some(ctx_tx),
        })
        .await
        .unwrap();

    // `biased;` doit traiter `DELETE` immédiatement après `place1`, AVANT `place2` et sans fsync `OrderIntent`.
    assert!(matches!(
        ctx_rx.await.unwrap(),
        ActorCancelOutcome::Cancelled200Ok { .. }
    ));
    let syncs_at_cancel = wal.sync_count();
    assert_eq!(
        syncs_at_cancel, 1,
        "shield_tier2 DELETE must jump ahead of queued place2 and NOT trigger its own WAL fsync"
    );
    assert!(started.elapsed() < Duration::from_secs(2));
    assert!(matches!(
        p1_rx.await.unwrap(),
        ActorOrderOutcome::Accepted { .. }
    ));
    assert!(matches!(
        p2_rx.await.unwrap(),
        ActorOrderOutcome::Accepted { .. }
    ));
    assert_eq!(
        *http_events.lock().unwrap(),
        vec!["POST", "DELETE", "POST"],
        "biased; select must dispatch DELETE before queued place2"
    );

    drop(handle);
    let _ = task.await;
    let _ = wal.finish(None).await.unwrap();
    let _ = wal_h.await;
    let recs = read_all_exec_envelopes(&out_dir);
    let intent_count = recs
        .iter()
        .filter(|e| matches!(e.record, ExecutionRecord::OrderIntent { .. }))
        .count();
    assert_eq!(
        intent_count, 2,
        "only the 2 Place commands may emit OrderIntent (zero for shield_tier2 DELETE)"
    );
}

#[tokio::test]
async fn dry_run_mode_issues_zero_mutators_and_logs_shadow_sell() {
    let tmp = TempDir::new("dry_run");
    let server = MockServer::start().await;
    let env = write_sub_account_env(&tmp.path, "sa1", "k-dry", 71, &server.uri());
    let out_dir = tmp.path.join("out");

    Mock::given(method("GET"))
        .and(path("/api/1.0/configuration/pairs"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(pairs_response_for("AAA/BBB", false)),
        )
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/balances"))
        .respond_with(ResponseTemplate::new(200).set_body_json(balances_response("AAA", "BBB")))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/orders/active"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"data": [], "metadata": {"next_cursor": null}})),
        )
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/order-book/AAA-BBB"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "data": {
                "bids": [{"p": "100.00", "q": "1.0"}],
                "asks": [{"p": "100.10", "q": "1.0"}]
            },
            "metadata": {"timestamp": current_epoch_ms()}
        })))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/trades/all/AAA-BBB"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"data": [], "metadata": {"next_cursor": null}})),
        )
        .mount(&server)
        .await;

    let cfg_path = tmp.path.join("dry_cfg.json");
    let cfg = EngineConfig {
        zero_weights_policy: engine_core::ZeroWeightsPolicy::AllowNoLead,
        max_order_notional_quote: FixedDecimal::parse("2.0").unwrap(),
        max_abs_inventory_quote: FixedDecimal::parse("10.0").unwrap(),
        max_gross_exposure_quote: FixedDecimal::parse("20.0").unwrap(),
        ..Default::default()
    };
    fs::write(&cfg_path, serde_json::to_string(&cfg).unwrap()).unwrap();

    let CliAction::Run(args) = parse_args(argv(vec![
        "--dry-run".into(),
        "--config".into(),
        cfg_path.display().to_string(),
        "--feed".into(),
        format!("p1:AAA-BBB:{}", env.display()),
        "--out-dir".into(),
        out_dir.display().to_string(),
        "--duration-secs".into(),
        "1".into(),
        "--min-free-mib".into(),
        "256".into(),
    ]))
    .unwrap() else {
        panic!("expected Run");
    };

    let summary = run_engine(*args, StartupOptions::default(), None)
        .await
        .expect("dry-run must succeed");
    assert_eq!(summary.exit_code(), 0);
    assert_eq!(count_methods(&server, &["POST", "PUT", "DELETE"]).await, 0);

    let recs = read_all_exec_envelopes(&out_dir);
    assert!(recs.iter().any(|e| matches!(
        e.record,
        ExecutionRecord::StrategyDecision {
            shadow_sell: true,
            blocked_by_zero_inventory: true,
            ..
        }
    )));
}

#[tokio::test]
async fn verified_concurrent_shutdown_scans_untracked_and_exits_nonzero_on_residual() {
    let tmp = TempDir::new("shutdown");
    let server = MockServer::start().await;
    let env = write_sub_account_env(&tmp.path, "sa1", "k-sd", 81, &server.uri());
    let (rt, sink) = mk_test_runtime(&env, false, true);
    let pair = TradingPair::parse("AAA-BBB").unwrap();
    let cfg = EngineConfig::default();

    // Case A: 2 untracked active orders discovered at final scan -> cancelled concurrently well under 10s.
    Mock::given(method("GET"))
        .and(path("/api/1.0/orders/active"))
        .respond_with(SequenceStatusRespond {
            statuses: Arc::new(std::sync::Mutex::new(vec![])),
            final_body: json!({"data": [], "metadata": {"next_cursor": null}}),
        })
        .mount(&server)
        .await;
    // Mount higher-priority conditional mocks for discovery then empty verify.
    let active_calls = Arc::new(AtomicU64::new(0));
    let active_calls_c = Arc::clone(&active_calls);
    server.reset().await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/orders/active"))
        .and(query_param("symbols", "AAA-BBB"))
        .respond_with(move |_req: &Request| {
            let n = active_calls_c.fetch_add(1, Ordering::Relaxed);
            if n == 0 {
                ResponseTemplate::new(200).set_body_json(json!({
                    "data": [
                        {"venue_order_id": "u-1", "state": "active"},
                        {"venue_order_id": "u-2", "state": "active"}
                    ],
                    "metadata": {"next_cursor": null}
                }))
            } else {
                ResponseTemplate::new(200)
                    .set_body_json(json!({"data": [], "metadata": {"next_cursor": null}}))
            }
        })
        .mount(&server)
        .await;
    Mock::given(method("DELETE"))
        .and(path("/api/1.0/orders/u-1"))
        .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_millis(250)))
        .mount(&server)
        .await;
    Mock::given(method("DELETE"))
        .and(path("/api/1.0/orders/u-2"))
        .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_millis(250)))
        .mount(&server)
        .await;

    let mut sub_accounts = std::collections::BTreeMap::new();
    sub_accounts.insert(rt.sub_account_id.clone(), Arc::clone(&rt));
    let mut sinks = std::collections::BTreeMap::new();
    sinks.insert(rt.sub_account_id.clone(), Arc::clone(&sink));
    let feeds = vec![engine::startup::StartedFeed {
        label: "p1".into(),
        symbol: pair.clone(),
        sub_account_id: Some(rt.sub_account_id.clone()),
        sensor_only: false,
        pair_rules: None,
        startup_orphans: Vec::new(),
        mono_pair_verified: true,
    }];
    let started = Instant::now();
    let (residual, fatal) = run_verified_shutdown(
        EngineShutdownReason::SignalInterrupt,
        &cfg,
        &sub_accounts,
        &sinks,
        &feeds,
        std::collections::BTreeMap::new(),
        &std::collections::BTreeMap::new(),
        true,
        false,
        false,
    )
    .await;
    assert_eq!(residual, 0);
    assert_eq!(fatal, 0);
    assert!(started.elapsed() < Duration::from_secs(10));
    assert_eq!(count_methods(&server, &["DELETE"]).await, 2);

    // Case B: residual open order remains after cancel deadline -> residual > 0 and NO cancel_all_orders() without opt-in.
    server.reset().await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/orders/active"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "data": [{"venue_order_id": "stuck-1", "state": "active"}],
            "metadata": {"next_cursor": null}
        })))
        .mount(&server)
        .await;
    Mock::given(method("DELETE"))
        .and(path("/api/1.0/orders/stuck-1"))
        .respond_with(ResponseTemplate::new(500).set_body_string("boom"))
        .mount(&server)
        .await;
    let mut short_cfg = cfg.clone();
    short_cfg.shutdown_cancel_timeout_secs = 2;
    let (residual_b, _fatal_b) = run_verified_shutdown(
        EngineShutdownReason::SignalInterrupt,
        &short_cfg,
        &sub_accounts,
        &sinks,
        &feeds,
        std::collections::BTreeMap::new(),
        &std::collections::BTreeMap::new(),
        true,
        false, // no --cancel-all-on-shutdown-fallback
        false,
    )
    .await;
    assert_eq!(residual_b, 1);
    let cancel_all_called = server
        .received_requests()
        .await
        .unwrap()
        .iter()
        .any(|r| r.method.as_str() == "DELETE" && r.url.path() == "/api/1.0/orders");
    assert!(
        !cancel_all_called,
        "cancel_all_orders must never be called without opt-in"
    );

    // Verify cancel channel priority does not wait on WAL write (unit smoke via cancel_tx).
    let (wal, _dl, wal_h) = spawn_wal_writer(WalConfig {
        out_dir: tmp.path.join("wal_sd"),
        session_id: format_session_id(current_epoch_ms(), 500, 1).unwrap(),
        max_disk_bytes: 1_000_000,
        wal_sync_mode: WalSyncMode::Flush,
        wal_sync_interval_ms: 250,
        is_replay: false,
    })
    .unwrap();
    let (_sd_tx, sd_rx) = watch::channel(None);
    let (h, t) = SubAccountActor::spawn(
        rt,
        sink,
        wal.clone(),
        cfg,
        Arc::new(Mutex::new(Vec::new())),
        None,
        sd_rx,
        true,
    );
    let (ctx_tx, ctx_rx) = oneshot::channel();
    h.cancel_tx
        .send(CancelCommand {
            pair,
            feed_label: Some("p1".into()),
            side: ExecOrderSide::Buy,
            venue_order_id: "stuck-1".into(),
            client_order_id: "cid-s".into(),
            local_order_seq: 1,
            t_book_recv_mono_us: 0,
            reason: "shield_tier2",
            ack: Some(ctx_tx),
        })
        .await
        .unwrap();
    assert!(matches!(
        ctx_rx.await.unwrap(),
        ActorCancelOutcome::NeedsReconciliation {
            http_status: Some(500),
            ..
        }
    ));
    drop(h);
    let _ = t.await;
    let _ = wal.finish(None).await;
    let _ = wal_h.await;

    // Case C: --allow-killswitch-cancel-all alone on SignalInterrupt in mono-pair -> NEVER calls cancel_all_orders().
    let (rt_c, sink_c) = mk_test_runtime(&env, false, true);
    let mut sub_c = std::collections::BTreeMap::new();
    sub_c.insert(rt_c.sub_account_id.clone(), Arc::clone(&rt_c));
    let mut sink_c_map = std::collections::BTreeMap::new();
    sink_c_map.insert(rt_c.sub_account_id.clone(), Arc::clone(&sink_c));
    let feeds_c = vec![engine::startup::StartedFeed {
        label: "p1".into(),
        symbol: TradingPair::parse("AAA-BBB").unwrap(),
        sub_account_id: Some(rt_c.sub_account_id.clone()),
        sensor_only: false,
        pair_rules: None,
        startup_orphans: Vec::new(),
        mono_pair_verified: true,
    }];
    server.reset().await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/orders/active"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "data": [{"venue_order_id": "stuck-c", "state": "active"}],
            "metadata": {"next_cursor": null}
        })))
        .mount(&server)
        .await;
    Mock::given(method("DELETE"))
        .and(path("/api/1.0/orders/stuck-c"))
        .respond_with(ResponseTemplate::new(500).set_body_string("boom"))
        .mount(&server)
        .await;
    let (res_c, _) = run_verified_shutdown(
        EngineShutdownReason::SignalInterrupt,
        &short_cfg,
        &sub_c,
        &sink_c_map,
        &feeds_c,
        std::collections::BTreeMap::new(),
        &std::collections::BTreeMap::new(),
        true,
        false, // no --cancel-all-on-shutdown-fallback
        true,  // --allow-killswitch-cancel-all alone
    )
    .await;
    assert_eq!(res_c, 1);
    assert!(
        !server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .any(|r| r.method.as_str() == "DELETE" && r.url.path() == "/api/1.0/orders"),
        "--allow-killswitch-cancel-all alone must NEVER trigger cancel_all_orders on SignalInterrupt"
    );

    // Case D: --cancel-all-on-shutdown-fallback in multi-pair (mono_pair_verified = false) -> NEVER calls cancel_all_orders().
    let (rt_d, sink_d) = mk_test_runtime(&env, false, false);
    let mut sub_d = std::collections::BTreeMap::new();
    sub_d.insert(rt_d.sub_account_id.clone(), Arc::clone(&rt_d));
    let mut sink_d_map = std::collections::BTreeMap::new();
    sink_d_map.insert(rt_d.sub_account_id.clone(), Arc::clone(&sink_d));
    let feeds_d = vec![engine::startup::StartedFeed {
        label: "p1".into(),
        symbol: TradingPair::parse("AAA-BBB").unwrap(),
        sub_account_id: Some(rt_d.sub_account_id.clone()),
        sensor_only: false,
        pair_rules: None,
        startup_orphans: Vec::new(),
        mono_pair_verified: false,
    }];
    server.reset().await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/orders/active"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "data": [{"venue_order_id": "stuck-d", "state": "active"}],
            "metadata": {"next_cursor": null}
        })))
        .mount(&server)
        .await;
    Mock::given(method("DELETE"))
        .and(path("/api/1.0/orders/stuck-d"))
        .respond_with(ResponseTemplate::new(500).set_body_string("boom"))
        .mount(&server)
        .await;
    let (res_d, _) = run_verified_shutdown(
        EngineShutdownReason::SignalInterrupt,
        &short_cfg,
        &sub_d,
        &sink_d_map,
        &feeds_d,
        std::collections::BTreeMap::new(),
        &std::collections::BTreeMap::new(),
        true,
        true, // fallback enabled, but multi-pair!
        false,
    )
    .await;
    assert_eq!(res_d, 1);
    assert!(
        !server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .any(|r| r.method.as_str() == "DELETE" && r.url.path() == "/api/1.0/orders"),
        "cancel_all_orders must NEVER be called in multi-pair"
    );

    // Case E: --cancel-all-on-shutdown-fallback in verified mono-pair -> DOES call cancel_all_orders() once.
    let cancel_all_done = Arc::new(AtomicBool::new(false));
    let cad_a = Arc::clone(&cancel_all_done);
    let cad_b = Arc::clone(&cancel_all_done);
    server.reset().await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/orders/active"))
        .respond_with(move |_req: &Request| {
            if cad_a.load(Ordering::Relaxed) {
                ResponseTemplate::new(200)
                    .set_body_json(json!({"data": [], "metadata": {"next_cursor": null}}))
            } else {
                ResponseTemplate::new(200).set_body_json(json!({
                    "data": [{"venue_order_id": "stuck-e", "state": "active"}],
                    "metadata": {"next_cursor": null}
                }))
            }
        })
        .mount(&server)
        .await;
    Mock::given(method("DELETE"))
        .and(path("/api/1.0/orders/stuck-e"))
        .respond_with(ResponseTemplate::new(500).set_body_string("boom"))
        .mount(&server)
        .await;
    Mock::given(method("DELETE"))
        .and(path("/api/1.0/orders"))
        .respond_with(move |_req: &Request| {
            cad_b.store(true, Ordering::Relaxed);
            ResponseTemplate::new(200)
        })
        .mount(&server)
        .await;
    let (res_e, _) = run_verified_shutdown(
        EngineShutdownReason::SignalInterrupt,
        &short_cfg,
        &sub_c,
        &sink_c_map,
        &feeds_c,
        std::collections::BTreeMap::new(),
        &std::collections::BTreeMap::new(),
        true,
        true, // verified mono-pair + fallback opt-in
        false,
    )
    .await;
    assert_eq!(res_e, 0);
    let ca_calls = server
        .received_requests()
        .await
        .unwrap()
        .iter()
        .filter(|r| r.method.as_str() == "DELETE" && r.url.path() == "/api/1.0/orders")
        .count();
    assert_eq!(ca_calls, 1);

    // Case F: exact consistency of EngineEnd.total_records / writer_io_error between NDJSON and stdout.
    server.reset().await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/configuration/pairs"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(pairs_response_for("AAA/BBB", false)),
        )
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/balances"))
        .respond_with(ResponseTemplate::new(200).set_body_json(balances_response("AAA", "BBB")))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/orders/active"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"data": [], "metadata": {"next_cursor": null}})),
        )
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/order-book/AAA-BBB"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "data": {"bids": [{"p": "100.00", "q": "1.0"}], "asks": [{"p": "100.10", "q": "1.0"}]},
            "metadata": {"timestamp": null}
        })))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/trades/all/AAA-BBB"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"data": [], "metadata": {"next_cursor": null}})),
        )
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/trades/private/AAA-BBB"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"data": [], "metadata": {"next_cursor": null}})),
        )
        .mount(&server)
        .await;

    let out_f = tmp.path.join("out_f");
    let CliAction::Run(args_f) = parse_args(argv(vec![
        "--live-micro".into(),
        "--feed".into(),
        format!("p1:AAA-BBB:{}", env.display()),
        "--out-dir".into(),
        out_f.display().to_string(),
        "--post-only-instruction".into(),
        "post_only".into(),
        "--confirm-post-only-verified".into(),
        "--duration-secs".into(),
        "1".into(),
        "--min-free-mib".into(),
        "256".into(),
    ]))
    .unwrap() else {
        panic!("expected Run");
    };
    let summary_f = run_engine(*args_f, StartupOptions::default(), None)
        .await
        .unwrap();
    let raw_lines = find_exec_lines(&out_f);
    let recs_f = read_all_exec_envelopes(&out_f);
    assert_eq!(raw_lines.len() as u64, summary_f.total_records);
    let (end_total, end_io_err, end_dropped) = recs_f
        .iter()
        .find_map(|e| match e.record {
            ExecutionRecord::EngineEnd {
                total_records,
                writer_io_error,
                dropped_records,
                ..
            } => Some((total_records, writer_io_error, dropped_records)),
            _ => None,
        })
        .expect("EngineEnd must be present");
    assert_eq!(end_total, summary_f.total_records);
    assert_eq!(end_io_err, summary_f.writer_io_error);
    assert_eq!(end_dropped, summary_f.dropped_records);
    let stdout_f = summary_f.format_stdout();
    assert!(
        stdout_f.contains(&format!(
            "records total={end_total} dropped={end_dropped} writer_io_error={end_io_err}"
        )),
        "stdout summary mismatch: {stdout_f}"
    );
}

#[tokio::test]
async fn run_engine_live_sell_reduce_only_dust_and_draining_to_sensor_only() {
    #[derive(Default)]
    struct SimState {
        seq: u64,
        trade_seq: u64,
        phase: u8, // 0=bootstrap quoting+buy1, 1=buy1 filled -> sell+buy2 live -> jump mid -> reduce_only, 2=sell2 filled -> dust + negative markout -> draining -> sensor_only
        buy1: Option<(String, String, String, String)>, // (vid, cid, price, qty)
        buy2: Option<(String, String, String, String)>,
        sell_red: Option<(String, String, String, String)>,
        saw_sell_live: bool,
        saw_reduce_only_buy_cancel: bool,
        orders: BTreeMap<String, (String, String, String, String, String)>, // vid -> (cid, side, price, qty, state)
        fills: Vec<Value>,
        cancelled: BTreeSet<String>,
    }

    let tmp = TempDir::new("sell_ro_dust");
    let server = MockServer::start().await;
    let env = write_sub_account_env(&tmp.path, "sa1", "k-sell-ro", 141, &server.uri());
    let out_dir = tmp.path.join("out");
    let state = Arc::new(Mutex::new(SimState::default()));
    let (sd_tx, sd_rx) = watch::channel(None);

    let st_ob = Arc::clone(&state);
    let st_tr = Arc::clone(&state);
    let st_post = Arc::clone(&state);
    let st_del = Arc::clone(&state);
    let st_act = Arc::clone(&state);
    let st_hist = Arc::clone(&state);
    let st_ord = Arc::clone(&state);
    let st_priv = Arc::clone(&state);

    Mock::given(method("GET"))
        .and(path("/api/1.0/configuration/pairs"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(pairs_response_multi(&[(
                "AAA/BBB", "0.01", "0.01", "0.05", "0.1",
            )])),
        )
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/balances"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(balances_response_custom(&[
                ("AAA", "10.0"),
                ("BBB", "1000.0"),
            ])),
        )
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/order-book/AAA-BBB"))
        .respond_with(move |_req: &Request| {
            let phase = st_ob.lock().unwrap().phase;
            let (bid, ask) = if phase == 0 {
                ("100.00", "100.10")
            } else {
                ("159.90", "160.10")
            };
            ResponseTemplate::new(200).set_body_json(json!({
                "data": {"bids": [{"p": bid, "q": "5.0"}], "asks": [{"p": ask, "q": "5.0"}]},
                "metadata": {"timestamp": null}
            }))
        })
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/trades/all/AAA-BBB"))
        .respond_with(move |_req: &Request| {
            let mut g = st_tr.lock().unwrap();
            let now = current_epoch_ms();
            let mut data = Vec::new();
            if g.phase < 2 {
                // Positive markout for Buy maker (+5 bps: trade at 100.00, mid 100.05 or 160.00).
                g.trade_seq += 1;
                let px = if g.phase == 0 { "100.00" } else { "159.90" };
                data.push(json!({
                    "tdt": now,
                    "p": px,
                    "q": "0.1",
                    "s": "sell",
                    "tid": format!("pub-pos-{}", g.trade_seq)
                }));
            } else {
                // Strongly negative markout for Sell maker (-322 bps: sold at 155.00 while mid is 160.00).
                for _ in 0..10 {
                    g.trade_seq += 1;
                    data.push(json!({
                        "tdt": now,
                        "p": "155.00",
                        "q": "0.1",
                        "s": "buy",
                        "tid": format!("pub-neg-{}", g.trade_seq)
                    }));
                }
            }
            ResponseTemplate::new(200)
                .set_body_json(json!({"data": data, "metadata": {"next_cursor": null}}))
        })
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/1.0/orders"))
        .respond_with(move |req: &Request| {
            let (cid, side, price, qty) = extract_place_order_fields(req);
            let mut g = st_post.lock().unwrap();
            g.seq += 1;
            let vid = format!("v-ro-{}", g.seq);
            g.orders.insert(
                vid.clone(),
                (
                    cid.clone(),
                    side.clone(),
                    price.clone(),
                    qty.clone(),
                    "active".into(),
                ),
            );
            let cur_seq = g.seq;
            if g.buy1.is_none() && side == "buy" {
                g.buy1 = Some((vid.clone(), cid.clone(), price.clone(), qty.clone()));
                g.fills.push(json!({
                    "tid": format!("fill-buy1-{cur_seq}"),
                    "venue_order_id": vid,
                    "client_order_id": cid,
                    "s": "buy",
                    "p": price,
                    "q": qty,
                    "tdt": current_epoch_ms(),
                    "fee_amount": "0.0",
                    "fee_currency": "BBB"
                }));
                if let Some(ent) = g.orders.get_mut(&vid) {
                    ent.4 = "filled".into();
                }
            } else if side == "sell" {
                g.saw_sell_live = true;
                if g.phase == 1 && qty == "0.06" && g.sell_red.is_none() {
                    g.sell_red = Some((vid.clone(), cid.clone(), price.clone(), qty.clone()));
                    g.fills.push(json!({
                        "tid": format!("fill-sell-red-{cur_seq}"),
                        "venue_order_id": vid,
                        "client_order_id": cid,
                        "s": "sell",
                        "p": price,
                        "q": qty,
                        "tdt": current_epoch_ms(),
                        "fee_amount": "0.0",
                        "fee_currency": "BBB"
                    }));
                    if let Some(ent) = g.orders.get_mut(&vid) {
                        ent.4 = "filled".into();
                    }
                    g.phase = 2;
                }
            } else if side == "buy" && g.phase == 0 && g.buy2.is_none() {
                g.buy2 = Some((vid.clone(), cid.clone(), price.clone(), qty.clone()));
            }
            if g.saw_sell_live && g.buy2.is_some() && g.phase == 0 {
                // Jump mid to 160.00 so inv_quote = 0.10 * 160 = 16.0 >= 0.7 * 22 = 15.4 -> reduce_only!
                g.phase = 1;
            }
            ResponseTemplate::new(200).set_body_json(json!({
                "data": {"venue_order_id": vid, "client_order_id": cid, "state": "active"}
            }))
        })
        .mount(&server)
        .await;
    Mock::given(method("DELETE"))
        .and(wiremock::matchers::path_regex(
            "^/api/1\\.0/orders/v-ro-\\d+$",
        ))
        .respond_with(move |req: &Request| {
            let vid = req.url.path().rsplit('/').next().unwrap_or("").to_string();
            let mut g = st_del.lock().unwrap();
            g.cancelled.insert(vid.clone());
            if g.buy2.as_ref().is_some_and(|(b2, _, _, _)| b2 == &vid) && g.phase >= 1 {
                g.saw_reduce_only_buy_cancel = true;
            }
            if let Some(ent) = g.orders.get_mut(&vid)
                && ent.4 != "filled"
            {
                ent.4 = "cancelled".into();
            }
            ResponseTemplate::new(200)
        })
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/orders/active"))
        .respond_with(move |_req: &Request| {
            let g = st_act.lock().unwrap();
            let data: Vec<Value> = g
                .orders
                .iter()
                .filter(|(_, (_, _, _, _, st))| st == "active")
                .map(|(vid, (cid, side, price, qty, st))| {
                    json!({
                        "venue_order_id": vid,
                        "client_order_id": cid,
                        "symbol": "AAA-BBB",
                        "side": side,
                        "price": price,
                        "quantity": qty,
                        "state": st
                    })
                })
                .collect();
            ResponseTemplate::new(200)
                .set_body_json(json!({"data": data, "metadata": {"next_cursor": null}}))
        })
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/orders/historical"))
        .respond_with(move |_req: &Request| {
            let g = st_hist.lock().unwrap();
            let data: Vec<Value> = g
                .orders
                .iter()
                .filter(|(_, (_, _, _, _, st))| st != "active")
                .map(|(vid, (cid, side, price, qty, st))| {
                    let filled = if st == "filled" { qty.as_str() } else { "0" };
                    json!({
                        "venue_order_id": vid,
                        "client_order_id": cid,
                        "symbol": "AAA-BBB",
                        "side": side,
                        "price": price,
                        "quantity": qty,
                        "filled_size": filled,
                        "state": st
                    })
                })
                .collect();
            ResponseTemplate::new(200)
                .set_body_json(json!({"data": data, "metadata": {"next_cursor": null}}))
        })
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(wiremock::matchers::path_regex(
            "^/api/1\\.0/orders/v-ro-\\d+$",
        ))
        .respond_with(move |req: &Request| {
            let vid = req.url.path().rsplit('/').next().unwrap_or("").to_string();
            let g = st_ord.lock().unwrap();
            if let Some((cid, side, price, qty, st)) = g.orders.get(&vid) {
                let filled = if st == "filled" { qty.as_str() } else { "0" };
                ResponseTemplate::new(200).set_body_json(json!({
                    "data": {
                        "venue_order_id": vid,
                        "client_order_id": cid,
                        "symbol": "AAA-BBB",
                        "side": side,
                        "price": price,
                        "quantity": qty,
                        "filled_size": filled,
                        "state": st
                    }
                }))
            } else {
                ResponseTemplate::new(404).set_body_string("missing")
            }
        })
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/trades/private/AAA-BBB"))
        .respond_with(move |req: &Request| {
            let mut start_opt: Option<u64> = None;
            let mut end_opt: Option<u64> = None;
            for (k, v) in req.url.query_pairs() {
                if k == "start_date" {
                    start_opt = v.parse::<u64>().ok();
                } else if k == "end_date" {
                    end_opt = v.parse::<u64>().ok();
                }
            }
            let fills: Vec<Value> = st_priv
                .lock()
                .unwrap()
                .fills
                .iter()
                .filter(|item| {
                    let Some(tdt) = item.get("tdt").and_then(Value::as_u64) else {
                        return true;
                    };
                    start_opt.is_none_or(|s| tdt >= s) && end_opt.is_none_or(|e| tdt <= e)
                })
                .cloned()
                .collect();
            ResponseTemplate::new(200)
                .set_body_json(json!({"data": fills, "metadata": {"next_cursor": null}}))
        })
        .mount(&server)
        .await;

    let cfg_path = tmp.path.join("cfg_sell_ro.json");
    let cfg = fast_quoting_cfg();
    fs::write(&cfg_path, serde_json::to_string(&cfg).unwrap()).unwrap();

    let CliAction::Run(args) = parse_args(argv(vec![
        "--live-micro".into(),
        "--config".into(),
        cfg_path.display().to_string(),
        "--feed".into(),
        format!("p1:AAA-BBB:{}", env.display()),
        "--out-dir".into(),
        out_dir.display().to_string(),
        "--post-only-instruction".into(),
        "post_only".into(),
        "--confirm-post-only-verified".into(),
        "--min-free-mib".into(),
        "256".into(),
    ]))
    .unwrap() else {
        panic!("expected Run");
    };

    let out_watch = out_dir.clone();
    let sd_tx_c = sd_tx.clone();
    let watcher = tokio::spawn(async move {
        let deadline = Instant::now() + Duration::from_secs(210);
        while Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(500)).await;
            let recs = try_read_exec_envelopes(&out_watch);
            let saw_draining = recs.iter().any(|e| {
                matches!(
                    &e.record,
                    ExecutionRecord::RoleAssignmentSnapshot { pairs, .. }
                        if pairs.iter().any(|p| p.state == PairRoleState::Draining)
                )
            });
            let saw_dust = recs.iter().any(|e| {
                matches!(
                    &e.record,
                    ExecutionRecord::RiskEvent {
                        kind: RiskEventKind::ResidualDust,
                        ..
                    }
                )
            });
            let ended_sensor = saw_draining
                && recs.iter().rev().find_map(|e| match &e.record {
                    ExecutionRecord::RoleAssignmentSnapshot { pairs, .. } => {
                        pairs.first().map(|p| p.state)
                    }
                    _ => None,
                }) == Some(PairRoleState::SensorOnly);
            if (saw_dust && ended_sensor)
                || recs.iter().any(|e| {
                    matches!(
                        &e.record,
                        ExecutionRecord::RoleAssignmentSnapshot { pairs, .. }
                            if pairs.iter().any(|p| p.state == PairRoleState::Quarantined)
                    )
                })
            {
                let _ = sd_tx_c.send(Some(EngineShutdownReason::CompletedDuration));
                break;
            }
        }
        let _ = sd_tx_c.send(Some(EngineShutdownReason::CompletedDuration));
    });

    let summary = run_engine(
        *args,
        StartupOptions {
            use_raw_private_trades: true,
            ..Default::default()
        },
        Some(sd_rx),
    )
    .await
    .unwrap();
    let _ = watcher.await;

    let st_final = state.lock().unwrap();
    assert!(
        st_final.saw_sell_live,
        "Sell (ask) must go live after Buy fill"
    );
    assert!(
        st_final.saw_reduce_only_buy_cancel,
        "reduce_only must cancel live Buy while keeping reducing Sell"
    );
    assert!(
        summary.residual_dust_count > 0,
        "expected residual_dust_count > 0"
    );
    let recs = read_all_exec_envelopes(&out_dir);
    let risk_details: Vec<String> = recs
        .iter()
        .filter_map(|e| match &e.record {
            ExecutionRecord::RiskEvent {
                kind,
                detail_redacted,
                ..
            } => Some(format!("{kind:?}:{detail_redacted}")),
            _ => None,
        })
        .collect();
    let role_history: Vec<Vec<(PairRoleState, Vec<String>)>> = recs
        .iter()
        .filter_map(|e| match &e.record {
            ExecutionRecord::RoleAssignmentSnapshot { pairs, .. } => Some(
                pairs
                    .iter()
                    .map(|p| (p.state, p.reason_codes.clone()))
                    .collect(),
            ),
            _ => None,
        })
        .collect();
    assert_eq!(
        summary.role_counts.get(&PairRoleState::SensorOnly).copied(),
        Some(1),
        "pair must finish Draining -> SensorOnly; role_counts={:?}; risks={risk_details:?}; roles={role_history:?}",
        summary.role_counts
    );
    assert!(recs.iter().any(|e| matches!(
        &e.record,
        ExecutionRecord::StrategyDecision {
            reduce_only: true,
            ..
        }
    )));
    assert!(recs.iter().any(|e| matches!(
        &e.record,
        ExecutionRecord::RiskEvent {
            kind: RiskEventKind::ResidualDust,
            ..
        }
    )));
    let saw_quoting = recs.iter().any(|e| {
        matches!(
            &e.record,
            ExecutionRecord::RoleAssignmentSnapshot { pairs, .. }
                if pairs.iter().any(|p| p.state == PairRoleState::Quoting)
        )
    });
    let saw_draining = recs.iter().any(|e| {
        matches!(
            &e.record,
            ExecutionRecord::RoleAssignmentSnapshot { pairs, .. }
                if pairs.iter().any(|p| p.state == PairRoleState::Draining)
        )
    });
    assert!(
        saw_quoting && saw_draining,
        "must observe Quoting -> Draining -> SensorOnly"
    );
}

#[tokio::test]
async fn run_engine_replace_mode_v2_receipt_and_double_live_cancels_both_without_sticky_latch() {
    #[derive(Default)]
    struct RepState {
        step: u8, // 0=quoting, 1=v1 live -> shift mid for v2 replace, 2=v2 live -> shift mid for ambiguous double-live v2+v3
        v1_cid: String,
        v2_cid: String,
        v3_cid: String,
        saw_v2_receipt: bool,
        saw_double_live_504: bool,
        deleted: BTreeSet<String>,
    }

    let tmp = TempDir::new("replace_dl");
    let server = MockServer::start().await;
    let env = write_sub_account_env(&tmp.path, "sa1", "k-rep-dl", 151, &server.uri());
    let out_dir = tmp.path.join("out");
    let state = Arc::new(Mutex::new(RepState::default()));
    let (sd_tx, sd_rx) = watch::channel(None);

    let st_ob = Arc::clone(&state);
    let st_post = Arc::clone(&state);
    let st_put1 = Arc::clone(&state);
    let st_put2 = Arc::clone(&state);
    let st_act = Arc::clone(&state);
    let st_del = Arc::clone(&state);
    let tr_seq = Arc::new(AtomicU64::new(0));

    Mock::given(method("GET"))
        .and(path("/api/1.0/configuration/pairs"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(pairs_response_for("AAA/BBB", false)),
        )
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/balances"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(balances_response_custom(&[
                ("AAA", "10.0"),
                ("BBB", "1000.0"),
            ])),
        )
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/order-book/AAA-BBB"))
        .respond_with(move |_req: &Request| {
            let step = st_ob.lock().unwrap().step;
            let (bid, ask) = match step {
                0 => ("100.00", "100.10"),
                1 => ("101.00", "101.10"),
                _ => ("102.00", "102.10"),
            };
            ResponseTemplate::new(200).set_body_json(json!({
                "data": {"bids": [{"p": bid, "q": "5.0"}], "asks": [{"p": ask, "q": "5.0"}]},
                "metadata": {"timestamp": null}
            }))
        })
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/trades/all/AAA-BBB"))
        .respond_with(move |_req: &Request| {
            let n = tr_seq.fetch_add(1, Ordering::Relaxed);
            ResponseTemplate::new(200).set_body_json(json!({
                "data": [{"tdt": current_epoch_ms(), "p": "100.00", "q": "0.1", "s": "sell", "tid": format!("tr-{n}")}],
                "metadata": {"next_cursor": null}
            }))
        })
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/trades/private/AAA-BBB"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"data": [], "metadata": {"next_cursor": null}})),
        )
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/1.0/orders"))
        .respond_with(move |req: &Request| {
            let (cid, _, _, _) = extract_place_order_fields(req);
            let mut g = st_post.lock().unwrap();
            if g.v1_cid.is_empty() {
                g.v1_cid = cid.clone();
                g.step = 1;
            }
            ResponseTemplate::new(200).set_body_json(json!({
                "data": {"venue_order_id": "v1", "client_order_id": cid, "state": "active"}
            }))
        })
        .mount(&server)
        .await;
    Mock::given(method("PUT"))
        .and(path("/api/1.0/orders/v1"))
        .respond_with(move |req: &Request| {
            let v: Value = serde_json::from_slice(&req.body).unwrap();
            let cid = v["client_order_id"].as_str().unwrap().to_string();
            let mut g = st_put1.lock().unwrap();
            g.v2_cid = cid.clone();
            g.saw_v2_receipt = true;
            g.step = 2;
            ResponseTemplate::new(200).set_body_json(json!({
                "data": {"venue_order_id": "v2", "client_order_id": cid, "state": "active"}
            }))
        })
        .mount(&server)
        .await;
    Mock::given(method("PUT"))
        .and(path("/api/1.0/orders/v2"))
        .respond_with(move |req: &Request| {
            let v: Value = serde_json::from_slice(&req.body).unwrap();
            let cid = v["client_order_id"].as_str().unwrap().to_string();
            let mut g = st_put2.lock().unwrap();
            g.v3_cid = cid;
            g.saw_double_live_504 = true;
            ResponseTemplate::new(504).set_body_string("timeout")
        })
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/orders/active"))
        .respond_with(move |_req: &Request| {
            let g = st_act.lock().unwrap();
            let mut data = Vec::new();
            if g.saw_double_live_504 {
                if !g.deleted.contains("v2") {
                    data.push(json!({"venue_order_id": "v2", "client_order_id": g.v2_cid, "state": "active"}));
                }
                if !g.deleted.contains("v3") {
                    data.push(json!({"venue_order_id": "v3", "client_order_id": g.v3_cid, "state": "active"}));
                }
            }
            ResponseTemplate::new(200)
                .set_body_json(json!({"data": data, "metadata": {"next_cursor": null}}))
        })
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/orders/historical"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"data": [], "metadata": {"next_cursor": null}})),
        )
        .mount(&server)
        .await;
    Mock::given(method("DELETE"))
        .and(wiremock::matchers::path_regex("^/api/1\\.0/orders/v[123]$"))
        .respond_with(move |req: &Request| {
            let vid = req.url.path().rsplit('/').next().unwrap_or("").to_string();
            st_del.lock().unwrap().deleted.insert(vid);
            ResponseTemplate::new(200)
        })
        .mount(&server)
        .await;

    let cfg_path = tmp.path.join("cfg_rep_dl.json");
    let mut cfg = fast_quoting_cfg();
    cfg.requote_mode = RequoteMode::Replace;
    fs::write(&cfg_path, serde_json::to_string(&cfg).unwrap()).unwrap();

    let CliAction::Run(args) = parse_args(argv(vec![
        "--live-micro".into(),
        "--config".into(),
        cfg_path.display().to_string(),
        "--feed".into(),
        format!("p1:AAA-BBB:{}", env.display()),
        "--out-dir".into(),
        out_dir.display().to_string(),
        "--requote-mode".into(),
        "replace".into(),
        "--post-only-instruction".into(),
        "post_only".into(),
        "--confirm-post-only-verified".into(),
        "--confirm-replace-verified".into(),
        "--min-free-mib".into(),
        "256".into(),
    ]))
    .unwrap() else {
        panic!("expected Run");
    };

    let st_watch = Arc::clone(&state);
    let sd_tx_c = sd_tx.clone();
    let watcher = tokio::spawn(async move {
        let deadline = Instant::now() + Duration::from_secs(180);
        while Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(300)).await;
            let done = {
                let g = st_watch.lock().unwrap();
                g.deleted.contains("v2") && g.deleted.contains("v3")
            };
            if done {
                tokio::time::sleep(Duration::from_millis(400)).await;
                let _ = sd_tx_c.send(Some(EngineShutdownReason::CompletedDuration));
                break;
            }
        }
        let _ = sd_tx_c.send(Some(EngineShutdownReason::CompletedDuration));
    });

    let summary = run_engine(*args, StartupOptions::default(), Some(sd_rx))
        .await
        .unwrap();
    let _ = watcher.await;

    let g = state.lock().unwrap();
    assert!(g.saw_v2_receipt, "expected PUT v1 -> v2 receipt");
    assert!(g.saw_double_live_504, "expected PUT v2 -> 504");
    assert!(g.deleted.contains("v2"), "DoubleLive must DELETE v2");
    assert!(g.deleted.contains("v3"), "DoubleLive must DELETE v3");
    assert_eq!(
        summary
            .role_counts
            .get(&PairRoleState::Quarantined)
            .copied(),
        Some(1)
    );

    let recs = read_all_exec_envelopes(&out_dir);
    assert!(
        !recs
            .iter()
            .any(|e| matches!(e.record, ExecutionRecord::StickyLatchSet { .. })),
        "DoubleLive is non-sticky: expected 0 StickyLatchSet"
    );
}

#[tokio::test]
async fn run_engine_shield_tier2_live_cancels_immediately() {
    let tmp = TempDir::new("shield_live");
    let srv_f = MockServer::start().await;
    let srv_l = MockServer::start().await;
    let env_f = write_sub_account_env(&tmp.path, "follow", "k-sh-f", 161, &srv_f.uri());
    let env_l = write_sub_account_env(&tmp.path, "lead", "k-sh-l", 162, &srv_l.uri());
    let boot_dir = tmp.path.join("boot");
    write_correlated_lead_bootstrap(&boot_dir, "CCC-BBB", "AAA-BBB");
    let out_dir = tmp.path.join("out");

    let placed = Arc::new(AtomicBool::new(false));
    let cancelled = Arc::new(AtomicBool::new(false));
    let placed_post = Arc::clone(&placed);
    let placed_lead = Arc::clone(&placed);
    let cancelled_del = Arc::clone(&cancelled);
    let tr_seq = Arc::new(AtomicU64::new(0));
    let (sd_tx, sd_rx) = watch::channel(None);

    Mock::given(method("GET"))
        .and(path("/api/1.0/configuration/pairs"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(pairs_response_for("AAA/BBB", false)),
        )
        .mount(&srv_f)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/balances"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(balances_response_custom(&[
                ("AAA", "10.0"),
                ("BBB", "1000.0"),
            ])),
        )
        .mount(&srv_f)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/orders/active"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"data": [], "metadata": {"next_cursor": null}})),
        )
        .mount(&srv_f)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/order-book/AAA-BBB"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "data": {"bids": [{"p": "100.00", "q": "5.0"}], "asks": [{"p": "100.10", "q": "5.0"}]},
            "metadata": {"timestamp": null}
        })))
        .mount(&srv_f)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/trades/all/AAA-BBB"))
        .respond_with(move |_req: &Request| {
            let n = tr_seq.fetch_add(1, Ordering::Relaxed);
            ResponseTemplate::new(200).set_body_json(json!({
                "data": [{"tdt": current_epoch_ms(), "p": "100.00", "q": "0.1", "s": "sell", "tid": format!("tr-{n}")}],
                "metadata": {"next_cursor": null}
            }))
        })
        .mount(&srv_f)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/trades/private/AAA-BBB"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"data": [], "metadata": {"next_cursor": null}})),
        )
        .mount(&srv_f)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/1.0/orders"))
        .respond_with(move |req: &Request| {
            let (cid, _, _, _) = extract_place_order_fields(req);
            placed_post.store(true, Ordering::Relaxed);
            ResponseTemplate::new(200).set_body_json(json!({
                "data": {"venue_order_id": "v-sh-live", "client_order_id": cid, "state": "active"}
            }))
        })
        .mount(&srv_f)
        .await;
    Mock::given(method("DELETE"))
        .and(path("/api/1.0/orders/v-sh-live"))
        .respond_with(move |_req: &Request| {
            cancelled_del.store(true, Ordering::Relaxed);
            ResponseTemplate::new(200)
        })
        .mount(&srv_f)
        .await;

    Mock::given(method("GET"))
        .and(path("/api/1.0/configuration/pairs"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(pairs_response_for("CCC/BBB", false)),
        )
        .mount(&srv_l)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/balances"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(balances_response_custom(&[
                ("CCC", "10.0"),
                ("BBB", "1000.0"),
            ])),
        )
        .mount(&srv_l)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/order-book/CCC-BBB"))
        .respond_with(move |_req: &Request| {
            // Sharp -200 bps drop on leader once follower Buy is live -> Palier 2 cancel_bid!
            let (bid, ask) = if placed_lead.load(Ordering::Relaxed) {
                ("98.00", "98.10")
            } else {
                ("100.00", "100.10")
            };
            ResponseTemplate::new(200).set_body_json(json!({
                "data": {"bids": [{"p": bid, "q": "5.0"}], "asks": [{"p": ask, "q": "5.0"}]},
                "metadata": {"timestamp": null}
            }))
        })
        .mount(&srv_l)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/trades/all/CCC-BBB"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"data": [], "metadata": {"next_cursor": null}})),
        )
        .mount(&srv_l)
        .await;

    let cfg_path = tmp.path.join("cfg_sh_live.json");
    let mut cfg = fast_quoting_cfg();
    cfg.zero_weights_policy = ZeroWeightsPolicy::Pause;
    cfg.signal_mode = SignalMode::DirectBps;
    cfg.s_max_bps = 100.0;
    cfg.max_alpha_shift_bps = 10.0;
    cfg.k_alpha = 1.0;
    cfg.alpha_release_bps = 1.0;
    cfg.alpha_widen_bps = 2.0;
    cfg.alpha_cancel_bps = 5.0;
    fs::write(&cfg_path, serde_json::to_string(&cfg).unwrap()).unwrap();

    let CliAction::Run(args) = parse_args(argv(vec![
        "--live-micro".into(),
        "--config".into(),
        cfg_path.display().to_string(),
        "--feed".into(),
        format!("follow:AAA-BBB:{}", env_f.display()),
        "--sensor-feed".into(),
        format!("lead:CCC-BBB:{}", env_l.display()),
        "--bootstrap-dir".into(),
        boot_dir.display().to_string(),
        "--out-dir".into(),
        out_dir.display().to_string(),
        "--post-only-instruction".into(),
        "post_only".into(),
        "--confirm-post-only-verified".into(),
        "--min-free-mib".into(),
        "256".into(),
    ]))
    .unwrap() else {
        panic!("expected Run");
    };

    let c_watch = Arc::clone(&cancelled);
    let sd_tx_c = sd_tx.clone();
    let watcher = tokio::spawn(async move {
        let deadline = Instant::now() + Duration::from_secs(180);
        while Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(250)).await;
            if c_watch.load(Ordering::Relaxed) {
                tokio::time::sleep(Duration::from_millis(300)).await;
                let _ = sd_tx_c.send(Some(EngineShutdownReason::CompletedDuration));
                break;
            }
        }
        let _ = sd_tx_c.send(Some(EngineShutdownReason::CompletedDuration));
    });

    let summary = run_engine(*args, StartupOptions::default(), Some(sd_rx))
        .await
        .unwrap();
    let _ = watcher.await;

    assert!(
        placed.load(Ordering::Relaxed),
        "follower Buy must have been placed"
    );
    assert!(
        cancelled.load(Ordering::Relaxed),
        "Palier 2 shield must have sent DELETE /api/1.0/orders/v-sh-live"
    );
    assert!(
        summary.shield_tier2_cancels >= 1,
        "expected shield_tier2_cancels >= 1, got {}",
        summary.shield_tier2_cancels
    );
    let recs = read_all_exec_envelopes(&out_dir);
    assert!(recs.iter().any(|e| matches!(
        &e.record,
        ExecutionRecord::StrategyDecision {
            bid_shield_tier: 2,
            ..
        }
    )));
}

#[tokio::test]
async fn run_engine_kill_switch_live_persists_global_sticky_latch() {
    let tmp = TempDir::new("ks_live");
    let server = MockServer::start().await;
    let env = write_sub_account_env(&tmp.path, "sa1", "k-ks-live", 171, &server.uri());
    let out_dir = tmp.path.join("out");
    let filled = Arc::new(AtomicBool::new(false));
    let fills: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let filled_ob = Arc::clone(&filled);
    let filled_post = Arc::clone(&filled);
    let fills_post = Arc::clone(&fills);
    let fills_priv = Arc::clone(&fills);
    let tr_seq = Arc::new(AtomicU64::new(0));

    Mock::given(method("GET"))
        .and(path("/api/1.0/configuration/pairs"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(pairs_response_for("AAA/BBB", false)),
        )
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/balances"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(balances_response_custom(&[
                ("AAA", "10.0"),
                ("BBB", "1000.0"),
            ])),
        )
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/orders/active"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"data": [], "metadata": {"next_cursor": null}})),
        )
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/order-book/AAA-BBB"))
        .respond_with(move |_req: &Request| {
            // Once Buy 0.1 @ 100.00 is filled, drop mid to 98.05 -> unrealized loss -0.195 <= -0.05!
            let (bid, ask) = if filled_ob.load(Ordering::Relaxed) {
                ("98.00", "98.10")
            } else {
                ("100.00", "100.10")
            };
            ResponseTemplate::new(200).set_body_json(json!({
                "data": {"bids": [{"p": bid, "q": "5.0"}], "asks": [{"p": ask, "q": "5.0"}]},
                "metadata": {"timestamp": null}
            }))
        })
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/trades/all/AAA-BBB"))
        .respond_with(move |_req: &Request| {
            let n = tr_seq.fetch_add(1, Ordering::Relaxed);
            ResponseTemplate::new(200).set_body_json(json!({
                "data": [{"tdt": current_epoch_ms(), "p": "100.00", "q": "0.1", "s": "sell", "tid": format!("tr-{n}")}],
                "metadata": {"next_cursor": null}
            }))
        })
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/1.0/orders"))
        .respond_with(move |req: &Request| {
            let (cid, side, price, qty) = extract_place_order_fields(req);
            if side == "buy" && !filled_post.swap(true, Ordering::Relaxed) {
                fills_post.lock().unwrap().push(json!({
                    "tid": "fill-ks-1",
                    "venue_order_id": "v-ks-1",
                    "client_order_id": cid,
                    "s": "buy",
                    "p": price,
                    "q": qty,
                    "tdt": current_epoch_ms(),
                    "fee_amount": "0.0",
                    "fee_currency": "BBB"
                }));
            }
            ResponseTemplate::new(200).set_body_json(json!({
                "data": {"venue_order_id": "v-ks-1", "client_order_id": cid, "state": "active"}
            }))
        })
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/trades/private/AAA-BBB"))
        .respond_with(move |_req: &Request| {
            let data = fills_priv.lock().unwrap().clone();
            ResponseTemplate::new(200)
                .set_body_json(json!({"data": data, "metadata": {"next_cursor": null}}))
        })
        .mount(&server)
        .await;
    Mock::given(method("DELETE"))
        .and(wiremock::matchers::path_regex("^/api/1\\.0/orders/"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&server)
        .await;

    let cfg_path = tmp.path.join("cfg_ks_live.json");
    let mut cfg = fast_quoting_cfg();
    cfg.max_daily_loss_quote = FixedDecimal::parse("0.05").unwrap();
    fs::write(&cfg_path, serde_json::to_string(&cfg).unwrap()).unwrap();

    let CliAction::Run(args) = parse_args(argv(vec![
        "--live-micro".into(),
        "--config".into(),
        cfg_path.display().to_string(),
        "--feed".into(),
        format!("p1:AAA-BBB:{}", env.display()),
        "--out-dir".into(),
        out_dir.display().to_string(),
        "--post-only-instruction".into(),
        "post_only".into(),
        "--confirm-post-only-verified".into(),
        "--duration-secs".into(),
        "180".into(),
        "--min-free-mib".into(),
        "256".into(),
    ]))
    .unwrap() else {
        panic!("expected Run");
    };

    let summary = run_engine(
        *args,
        StartupOptions {
            use_raw_private_trades: true,
            ..Default::default()
        },
        None,
    )
    .await
    .unwrap();
    assert!(
        summary.kill_switch_triggered,
        "KillSwitch must have triggered"
    );
    assert_eq!(summary.shutdown_reason, EngineShutdownReason::KillSwitch);
    assert_eq!(summary.exit_code(), 1);

    let recs = read_all_exec_envelopes(&out_dir);
    assert!(recs.iter().any(|e| {
        e.sub_account_id.is_none()
            && matches!(
                &e.record,
                ExecutionRecord::StickyLatchSet {
                    scope: LatchScope::GlobalKillSwitch,
                    ..
                }
            )
    }));
}

#[tokio::test]
async fn run_engine_ntp_jump_escalates_all_quoting_pairs_sticky() {
    #[derive(Default)]
    struct NtpState {
        seq: u64,
        trade_seq: u64,
        orders: BTreeMap<String, (String, String, String, String, String, String)>, // vid -> (sym, cid, side, price, qty, state)
        cancelled: BTreeSet<String>,
        saw_aaa_post: bool,
        saw_ccc_post: bool,
    }

    let tmp = TempDir::new("ntp_jump_multi");
    let server = MockServer::start().await;
    let env = write_sub_account_env(&tmp.path, "sa1", "k-ntp-multi", 171, &server.uri());
    let sa_id = load_strict_env(&env).unwrap().sub_account_id().clone();
    let out_dir = tmp.path.join("out");
    let state = Arc::new(Mutex::new(NtpState::default()));
    let clock_offset_ms = Arc::new(AtomicU64::new(0));
    let post_count = Arc::new(AtomicU64::new(0));
    let (sd_tx, sd_rx) = watch::channel(None);

    let st_tr_a = Arc::clone(&state);
    let st_tr_c = Arc::clone(&state);
    let st_post = Arc::clone(&state);
    let st_del = Arc::clone(&state);
    let st_act = Arc::clone(&state);
    let st_hist = Arc::clone(&state);
    let st_ord = Arc::clone(&state);
    let pc_post = Arc::clone(&post_count);

    Mock::given(method("GET"))
        .and(path("/api/1.0/configuration/pairs"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(pairs_response_multi(&[
                ("AAA/BBB", "0.01", "0.01", "0.05", "0.1"),
                ("CCC/BBB", "0.01", "0.01", "0.05", "0.1"),
            ])),
        )
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/balances"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(balances_response_custom(&[
                ("AAA", "10.0"),
                ("CCC", "10.0"),
                ("BBB", "1000.0"),
            ])),
        )
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/order-book/AAA-BBB"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "data": {"bids": [{"p": "100.00", "q": "5.0"}], "asks": [{"p": "100.10", "q": "5.0"}]},
            "metadata": {"timestamp": null}
        })))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/order-book/CCC-BBB"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "data": {"bids": [{"p": "100.00", "q": "5.0"}], "asks": [{"p": "100.10", "q": "5.0"}]},
            "metadata": {"timestamp": null}
        })))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/trades/all/AAA-BBB"))
        .respond_with(move |_req: &Request| {
            let mut g = st_tr_a.lock().unwrap();
            g.trade_seq += 1;
            ResponseTemplate::new(200).set_body_json(json!({
                "data": [{"tdt": current_epoch_ms(), "p": "100.00", "q": "0.1", "s": "sell", "tid": format!("ntp-a-{}", g.trade_seq)}],
                "metadata": {"next_cursor": null}
            }))
        })
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/trades/all/CCC-BBB"))
        .respond_with(move |_req: &Request| {
            let mut g = st_tr_c.lock().unwrap();
            g.trade_seq += 1;
            ResponseTemplate::new(200).set_body_json(json!({
                "data": [{"tdt": current_epoch_ms(), "p": "100.00", "q": "0.1", "s": "sell", "tid": format!("ntp-c-{}", g.trade_seq)}],
                "metadata": {"next_cursor": null}
            }))
        })
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/trades/private/AAA-BBB"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"data": [], "metadata": {"next_cursor": null}})),
        )
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/trades/private/CCC-BBB"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"data": [], "metadata": {"next_cursor": null}})),
        )
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/1.0/orders"))
        .respond_with(move |req: &Request| {
            let body: Value = serde_json::from_slice(&req.body).unwrap_or(Value::Null);
            let sym = body
                .get("symbol")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let (cid, side, price, qty) = extract_place_order_fields(req);
            pc_post.fetch_add(1, Ordering::Relaxed);
            let mut g = st_post.lock().unwrap();
            g.seq += 1;
            let vid = format!("v-ntp-{}", g.seq);
            if sym == "AAA-BBB" {
                g.saw_aaa_post = true;
            } else if sym == "CCC-BBB" {
                g.saw_ccc_post = true;
            }
            g.orders.insert(
                vid.clone(),
                (sym, cid.clone(), side, price, qty, "active".into()),
            );
            ResponseTemplate::new(200).set_body_json(json!({
                "data": {"venue_order_id": vid, "client_order_id": cid, "state": "active"}
            }))
        })
        .mount(&server)
        .await;
    Mock::given(method("DELETE"))
        .and(wiremock::matchers::path_regex(
            "^/api/1\\.0/orders/v-ntp-\\d+$",
        ))
        .respond_with(move |req: &Request| {
            let vid = req.url.path().rsplit('/').next().unwrap_or("").to_string();
            let mut g = st_del.lock().unwrap();
            g.cancelled.insert(vid.clone());
            if let Some(ent) = g.orders.get_mut(&vid) {
                ent.5 = "cancelled".into();
            }
            ResponseTemplate::new(200)
        })
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/orders/active"))
        .respond_with(move |req: &Request| {
            let sym_filter: Option<String> = req
                .url
                .query_pairs()
                .find(|(k, _)| k == "symbols")
                .map(|(_, v)| v.to_string());
            let g = st_act.lock().unwrap();
            let data: Vec<Value> = g
                .orders
                .iter()
                .filter(|(_, (sym, _, _, _, _, st))| {
                    st == "active"
                        && sym_filter
                            .as_deref()
                            .is_none_or(|f| f.contains(sym.as_str()))
                })
                .map(|(vid, (sym, cid, side, price, qty, st))| {
                    json!({
                        "venue_order_id": vid,
                        "client_order_id": cid,
                        "symbol": sym,
                        "side": side,
                        "price": price,
                        "quantity": qty,
                        "state": st
                    })
                })
                .collect();
            ResponseTemplate::new(200)
                .set_body_json(json!({"data": data, "metadata": {"next_cursor": null}}))
        })
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/orders/historical"))
        .respond_with(move |_req: &Request| {
            let g = st_hist.lock().unwrap();
            let data: Vec<Value> = g
                .orders
                .iter()
                .filter(|(_, (_, _, _, _, _, st))| st != "active")
                .map(|(vid, (sym, cid, side, price, qty, st))| {
                    json!({
                        "venue_order_id": vid,
                        "client_order_id": cid,
                        "symbol": sym,
                        "side": side,
                        "price": price,
                        "quantity": qty,
                        "filled_size": "0",
                        "state": st
                    })
                })
                .collect();
            ResponseTemplate::new(200)
                .set_body_json(json!({"data": data, "metadata": {"next_cursor": null}}))
        })
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(wiremock::matchers::path_regex(
            "^/api/1\\.0/orders/v-ntp-\\d+$",
        ))
        .respond_with(move |req: &Request| {
            let vid = req.url.path().rsplit('/').next().unwrap_or("").to_string();
            let g = st_ord.lock().unwrap();
            if let Some((sym, cid, side, price, qty, st)) = g.orders.get(&vid) {
                ResponseTemplate::new(200).set_body_json(json!({
                    "data": {
                        "venue_order_id": vid,
                        "client_order_id": cid,
                        "symbol": sym,
                        "side": side,
                        "price": price,
                        "quantity": qty,
                        "filled_size": "0",
                        "state": st
                    }
                }))
            } else {
                ResponseTemplate::new(404).set_body_string("missing")
            }
        })
        .mount(&server)
        .await;

    let cfg_path = tmp.path.join("cfg_ntp_multi.json");
    let cfg = fast_quoting_cfg();
    assert!(cfg.ntp_jump_ms <= 500);
    fs::write(&cfg_path, serde_json::to_string(&cfg).unwrap()).unwrap();

    let CliAction::Run(args) = parse_args(argv(vec![
        "--live-micro".into(),
        "--config".into(),
        cfg_path.display().to_string(),
        "--feed".into(),
        format!("p1:AAA-BBB:{}", env.display()),
        "--feed".into(),
        format!("p2:CCC-BBB:{}", env.display()),
        "--out-dir".into(),
        out_dir.display().to_string(),
        "--post-only-instruction".into(),
        "post_only".into(),
        "--confirm-post-only-verified".into(),
        "--min-free-mib".into(),
        "256".into(),
    ]))
    .unwrap() else {
        panic!("expected Run");
    };

    let offset_watch = Arc::clone(&clock_offset_ms);
    let offset_clock = Arc::clone(&clock_offset_ms);
    let st_watch = Arc::clone(&state);
    let pc_watch = Arc::clone(&post_count);
    let out_watch = out_dir.clone();
    let sa_watch = sa_id.to_string();
    let pair_a = TradingPair::parse("AAA-BBB").unwrap();
    let pair_c = TradingPair::parse("CCC-BBB").unwrap();
    let sd_tx_c = sd_tx.clone();
    let posts_after_quarantine_holder = Arc::new(AtomicU64::new(0));
    let posts_at_q_holder = Arc::new(AtomicU64::new(0));
    let p_after_w = Arc::clone(&posts_after_quarantine_holder);
    let p_at_q_w = Arc::clone(&posts_at_q_holder);

    let watcher = tokio::spawn(async move {
        let deadline = Instant::now() + Duration::from_secs(120);
        let mut injected = false;
        let expected_a = LatchScope::Pair {
            sub_account_id: sa_watch.clone(),
            symbol: pair_a.clone(),
        };
        let expected_c = LatchScope::Pair {
            sub_account_id: sa_watch,
            symbol: pair_c.clone(),
        };
        while Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(250)).await;
            if !injected {
                let both_open = {
                    let g = st_watch.lock().unwrap();
                    g.saw_aaa_post && g.saw_ccc_post
                };
                if both_open {
                    // Injecter un saut horloge > ntp_jump_ms (50 ms default).
                    offset_watch.store(5_000, Ordering::SeqCst);
                    injected = true;
                }
            } else {
                let recs = try_read_exec_envelopes(&out_watch);
                let latch_a = recs.iter().any(|e| {
                    matches!(
                        &e.record,
                        ExecutionRecord::StickyLatchSet { scope, reason, .. }
                            if scope == &expected_a && reason == QuarantineReason::NtpJump.code()
                    )
                });
                let latch_c = recs.iter().any(|e| {
                    matches!(
                        &e.record,
                        ExecutionRecord::StickyLatchSet { scope, reason, .. }
                            if scope == &expected_c && reason == QuarantineReason::NtpJump.code()
                    )
                });
                let role_snap_both_q = recs.iter().any(|e| match &e.record {
                    ExecutionRecord::RoleAssignmentSnapshot { pairs, .. } => {
                        pairs
                            .iter()
                            .any(|p| p.symbol == pair_a && p.state == PairRoleState::Quarantined)
                            && pairs.iter().any(|p| {
                                p.symbol == pair_c && p.state == PairRoleState::Quarantined
                            })
                    }
                    _ => false,
                });
                let all_cancelled = {
                    let g = st_watch.lock().unwrap();
                    !g.orders.is_empty() && g.orders.keys().all(|vid| g.cancelled.contains(vid))
                };
                if latch_a && latch_c && role_snap_both_q && all_cancelled {
                    let at_q = pc_watch.load(Ordering::Relaxed);
                    p_at_q_w.store(at_q, Ordering::Relaxed);
                    // Laisser passer >= 3 ticks `book_interval_ms = 200 ms` pour prouver le blocage total.
                    tokio::time::sleep(Duration::from_millis(700)).await;
                    let after_q = pc_watch.load(Ordering::Relaxed);
                    p_after_w.store(after_q, Ordering::Relaxed);
                    break;
                }
            }
        }
        let _ = sd_tx_c.send(Some(EngineShutdownReason::CompletedDuration));
    });

    let summary = run_engine(
        *args,
        StartupOptions {
            use_raw_private_trades: true,
            epoch_clock_ms: Some(Arc::new(move || {
                current_epoch_ms().saturating_add(offset_clock.load(Ordering::SeqCst))
            })),
        },
        Some(sd_rx),
    )
    .await
    .unwrap();
    let _ = watcher.await;

    assert_eq!(summary.exit_code(), 0);
    assert_eq!(
        summary.shutdown_reason,
        EngineShutdownReason::CompletedDuration
    );
    assert_eq!(summary.residual_open_orders_count, 0);
    assert_eq!(
        summary
            .role_counts
            .get(&PairRoleState::Quarantined)
            .copied(),
        Some(2),
        "both quoting pairs must end Quarantined after NtpJump"
    );

    let st_final = state.lock().unwrap();
    assert!(
        st_final.saw_aaa_post && st_final.saw_ccc_post,
        "both AAA-BBB and CCC-BBB must have placed live orders before NtpJump"
    );
    assert!(
        st_final
            .orders
            .keys()
            .all(|vid| st_final.cancelled.contains(vid)),
        "all open orders on both pairs must be cancelled on NtpJump"
    );
    assert_eq!(
        posts_after_quarantine_holder.load(Ordering::Relaxed),
        posts_at_q_holder.load(Ordering::Relaxed),
        "zero new POST /orders allowed after NtpJump quarantine"
    );

    let recs = read_all_exec_envelopes(&out_dir);
    for sym_s in ["AAA-BBB", "CCC-BBB"] {
        let expected_pair = LatchScope::Pair {
            sub_account_id: sa_id.to_string(),
            symbol: TradingPair::parse(sym_s).unwrap(),
        };
        assert!(recs.iter().any(|e| {
            e.sub_account_id.as_deref() == Some(sa_id.as_str())
                && matches!(
                    &e.record,
                    ExecutionRecord::StickyLatchSet { scope, reason, .. }
                        if scope == &expected_pair && reason == QuarantineReason::NtpJump.code()
                )
        }));
    }
    assert!(!recs.iter().any(|e| matches!(
        &e.record,
        ExecutionRecord::StickyLatchSet {
            scope: LatchScope::SubAccount { .. } | LatchScope::GlobalKillSwitch,
            ..
        }
    )));
    assert!(recs.iter().any(|e| matches!(
        &e.record,
        ExecutionRecord::RiskEvent {
            kind: RiskEventKind::NtpJump,
            sticky: true,
            ..
        }
    )));
}
