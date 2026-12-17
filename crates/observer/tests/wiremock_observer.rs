//! Suite d'intégration `wiremock` pour `crates/observer` sans réseau externe (`REQ-OPS-005`).

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use domain::{ObservationRecord, RecordEnvelope, SCHEMA_VERSION, ShutdownReason, TradingPair};
use ed25519_dalek::SigningKey;
use observer::cli::{FeedConfig, ObserverConfig};
use observer::writer::{current_epoch_ms, trigger_shutdown};
use observer::{PreparedFeed, run_with_clients};
use revx_client::{Client, ClientConfig};
use serde_json::{Value, json};
use tokio::sync::{Mutex, watch};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

fn temp_out_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("observer_int_{name}_{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn mock_client(server: &MockServer, seed_byte: u8) -> Client {
    let signing_key = SigningKey::from_bytes(&[seed_byte; 32]);
    let cfg = ClientConfig {
        connect_timeout: Duration::from_secs(2),
        request_timeout: Duration::from_secs(2),
        tcp_nodelay: true,
        ..Default::default()
    };
    Client::with_config(
        "test-api-key-never-logged",
        signing_key,
        &format!("{}/api/", server.uri()),
        cfg,
    )
    .unwrap()
}

fn base_config(out_dir: PathBuf, feeds: Vec<(&str, &str)>, fail_fast: bool) -> ObserverConfig {
    let feed_cfgs = feeds
        .into_iter()
        .map(|(label, sym)| FeedConfig {
            label: label.to_string(),
            symbol: TradingPair::parse(sym).unwrap(),
            env_file: PathBuf::from(format!("/nonexistent/{label}.env")),
        })
        .collect();

    ObserverConfig {
        feeds: feed_cfgs,
        out_dir,
        book_interval_ms: 80,
        trades_interval_ms: 150,
        health_interval_secs: 60,
        depth: 20,
        duration_secs: None,
        min_free_mib: 1,
        max_disk_bytes: 64 * 1024 * 1024,
        fail_fast,
    }
}

fn read_all_envelopes(session_dir: &Path) -> Vec<RecordEnvelope> {
    let mut files: Vec<PathBuf> = fs::read_dir(session_dir)
        .unwrap()
        .filter_map(|e| e.ok().map(|entry| entry.path()))
        .filter(|p| p.extension().and_then(|s| s.to_str()) == Some("ndjson"))
        .collect();
    files.sort();

    let mut out = Vec::new();
    for file in files {
        let content = fs::read_to_string(file).unwrap();
        for line in content.lines() {
            if line.trim().is_empty() {
                continue;
            }
            let env: RecordEnvelope = serde_json::from_str(line).unwrap();
            assert_eq!(env.schema_version, SCHEMA_VERSION);
            assert!(env.is_valid());
            out.push(env);
        }
    }
    out
}

fn pairs_payload(symbol_slash: &str) -> Value {
    json!({
        "data": {
            symbol_slash: {
                "base_step": "0.0001",
                "price_step": "0.01",
                "quote_step": "0.1",
                "min_order_size": "0.001",
                "min_order_size_quote": "10",
                "status": "active"
            }
        }
    })
}

struct SeqResponder {
    counter: AtomicUsize,
    responses: Vec<ResponseTemplate>,
    fallback: ResponseTemplate,
}

impl SeqResponder {
    fn new(responses: Vec<ResponseTemplate>, fallback: ResponseTemplate) -> Self {
        Self {
            counter: AtomicUsize::new(0),
            responses,
            fallback,
        }
    }
}

impl Respond for SeqResponder {
    fn respond(&self, _request: &Request) -> ResponseTemplate {
        let idx = self.counter.fetch_add(1, Ordering::SeqCst);
        self.responses
            .get(idx)
            .cloned()
            .unwrap_or_else(|| self.fallback.clone())
    }
}

#[tokio::test]
async fn pairs_startup_retries_transient_up_to_5_and_aborts_immediately_on_fatal() {
    // Part 1: 4 x 500 + 5th 200 succeeds
    let server = MockServer::start().await;
    let out = temp_out_dir("pairs_retry_ok");
    let responder = SeqResponder::new(
        vec![
            ResponseTemplate::new(500).set_body_string("err1"),
            ResponseTemplate::new(500).set_body_string("err2"),
            ResponseTemplate::new(500).set_body_string("err3"),
            ResponseTemplate::new(500).set_body_string("err4"),
            ResponseTemplate::new(200).set_body_json(pairs_payload("AAA/BBB")),
        ],
        ResponseTemplate::new(200).set_body_json(pairs_payload("AAA/BBB")),
    );
    Mock::given(method("GET"))
        .and(path("/api/1.0/configuration/pairs"))
        .respond_with(responder)
        .expect(5)
        .mount(&server)
        .await;

    Mock::given(method("GET"))
        .and(path("/api/1.0/order-book/AAA-BBB"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "data": {"bids": [{"p": "100.0", "q": "1.0"}], "asks": [{"p": "100.5", "q": "1.0"}]},
            "metadata": {"timestamp": 1700000000000u64}
        })))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/trades/all/AAA-BBB"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data": []})))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/balances"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([])))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/orders/active"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data": []})))
        .mount(&server)
        .await;

    let mut cfg = base_config(out.clone(), vec![("f1", "AAA-BBB")], true);
    // Wait enough for 200+400+800+1600 = 3s retries if needed -> set duration_secs=4
    cfg.duration_secs = Some(4);
    let (shutdown_tx, _) = watch::channel(None);
    let feeds = vec![PreparedFeed {
        label: "f1".to_string(),
        symbol: TradingPair::parse("AAA-BBB").unwrap(),
        client: mock_client(&server, 1),
    }];
    let report = run_with_clients(cfg, feeds, shutdown_tx).await.unwrap();
    assert_eq!(report.fatal_feeds_count, 0);
    assert_eq!(report.shutdown_reason, ShutdownReason::CompletedDuration);
    assert_eq!(report.error_counts.transient, 4);
    let _ = fs::remove_dir_all(&out);

    // Part 2: 401 Fatal stops immediately after 1 attempt
    let server2 = MockServer::start().await;
    let out2 = temp_out_dir("pairs_fatal");
    Mock::given(method("GET"))
        .and(path("/api/1.0/configuration/pairs"))
        .respond_with(ResponseTemplate::new(401).set_body_string("unauthorized"))
        .expect(1)
        .mount(&server2)
        .await;

    let cfg2 = base_config(out2.clone(), vec![("f1", "AAA-BBB")], true);
    let (shutdown_tx2, _) = watch::channel(None);
    let feeds2 = vec![PreparedFeed {
        label: "f1".to_string(),
        symbol: TradingPair::parse("AAA-BBB").unwrap(),
        client: mock_client(&server2, 2),
    }];
    let report2 = run_with_clients(cfg2, feeds2, shutdown_tx2).await.unwrap();
    assert_eq!(report2.fatal_feeds_count, 1);
    assert_eq!(report2.shutdown_reason, ShutdownReason::FailFastFatal);
    assert_eq!(report2.error_counts.fatal, 1);
    let _ = fs::remove_dir_all(&out2);
}

#[tokio::test]
async fn nominal_multi_feed_capture_writes_valid_ndjson_without_secret_leaks() {
    let srv_a = MockServer::start().await;
    let srv_b = MockServer::start().await;
    let out = temp_out_dir("nominal");

    Mock::given(method("GET"))
        .and(path("/api/1.0/configuration/pairs"))
        .respond_with(ResponseTemplate::new(200).set_body_json(pairs_payload("AAA/BBB")))
        .mount(&srv_a)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/order-book/AAA-BBB"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "data": {
                "bids": [{"p": "100.00", "q": "1.5", "no": "2", "pdt": 1700000000100u64}],
                "asks": [{"p": "100.10", "q": "2.0", "no": "1"}]
            },
            "metadata": {"timestamp": 1700000000105u64}
        })))
        .mount(&srv_a)
        .await;
    let trade_ts = current_epoch_ms().saturating_sub(1_000);
    Mock::given(method("GET"))
        .and(path("/api/1.0/trades/all/AAA-BBB"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "data": [{
                "tdt": trade_ts,
                "p": "100.05",
                "q": "0.25",
                "s": "buy",
                "tid": "trade-a1"
            }],
            "metadata": {"timestamp": trade_ts + 5}
        })))
        .mount(&srv_a)
        .await;
    // Balances as root Array (with secret-looking fields that must never appear in NDJSON)
    Mock::given(method("GET"))
        .and(path("/api/1.0/balances"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([
            {"currency": "SECRET_CCY_A", "available": "99999.1234", "reserved": "0", "total": "99999.1234"}
        ])))
        .mount(&srv_a)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/orders/active"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "data": [{"venue_order_id": "SECRET_OID_123"}]
        })))
        .mount(&srv_a)
        .await;

    // Feed B
    Mock::given(method("GET"))
        .and(path("/api/1.0/configuration/pairs"))
        .respond_with(ResponseTemplate::new(200).set_body_json(pairs_payload("CCC/DDD")))
        .mount(&srv_b)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/order-book/CCC-DDD"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "data": {"bids": [{"p": "50.00", "q": "4.0"}], "asks": []},
            "metadata": {"timestamp": 1700000000200u64}
        })))
        .mount(&srv_b)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/trades/all/CCC-DDD"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data": []})))
        .mount(&srv_b)
        .await;
    // Balances as {"data": [...]}
    Mock::given(method("GET"))
        .and(path("/api/1.0/balances"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "data": [
                {"currency": "SECRET_CCY_B", "available": "12345.67"},
                {"currency": "SECRET_CCY_C", "available": "50"}
            ]
        })))
        .mount(&srv_b)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/orders/active"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data": []})))
        .mount(&srv_b)
        .await;

    let mut cfg = base_config(
        out.clone(),
        vec![("fa", "AAA-BBB"), ("fb", "CCC-DDD")],
        false,
    );
    cfg.duration_secs = Some(1);
    let (shutdown_tx, _) = watch::channel(None);
    let feeds = vec![
        PreparedFeed {
            label: "fa".to_string(),
            symbol: TradingPair::parse("AAA-BBB").unwrap(),
            client: mock_client(&srv_a, 3),
        },
        PreparedFeed {
            label: "fb".to_string(),
            symbol: TradingPair::parse("CCC-DDD").unwrap(),
            client: mock_client(&srv_b, 4),
        },
    ];

    let report = run_with_clients(cfg, feeds, shutdown_tx).await.unwrap();
    assert_eq!(report.shutdown_reason, ShutdownReason::CompletedDuration);
    assert_eq!(report.fatal_feeds_count, 0);

    let envs = read_all_envelopes(&report.session_dir);
    assert_eq!(envs.len() as u64, report.total_records);
    for (i, env) in envs.iter().enumerate() {
        assert_eq!(env.seq_id, (i as u64) + 1);
    }

    assert!(matches!(
        envs.first().unwrap().record,
        ObservationRecord::SessionStart { .. }
    ));
    assert!(matches!(
        envs.last().unwrap().record,
        ObservationRecord::SessionEnd { .. }
    ));

    let rules_count = envs
        .iter()
        .filter(|e| matches!(e.record, ObservationRecord::PairRulesSnapshot { .. }))
        .count();
    let book_count = envs
        .iter()
        .filter(|e| matches!(e.record, ObservationRecord::OrderBookSample { .. }))
        .count();
    let trade_count = envs
        .iter()
        .filter(|e| matches!(e.record, ObservationRecord::TradeSample { .. }))
        .count();
    let health_probes: Vec<_> = envs
        .iter()
        .filter_map(|e| match &e.record {
            ObservationRecord::AccountHealthProbe {
                feed_label,
                balances,
                active_orders,
                ..
            } => Some((feed_label.as_str(), balances, active_orders)),
            _ => None,
        })
        .collect();

    assert_eq!(rules_count, 2);
    assert!(book_count >= 2);
    assert_eq!(trade_count, 1); // deduped across repeated polls!
    assert_eq!(health_probes.len(), 2);
    for (lbl, bal, ord) in health_probes {
        assert!(bal.ok);
        assert!(ord.ok);
        if lbl == "fa" {
            assert_eq!(bal.entries_count, Some(1));
            assert_eq!(ord.order_count, Some(1));
        } else {
            assert_eq!(bal.entries_count, Some(2));
            assert_eq!(ord.order_count, Some(0));
        }
    }

    // Verify no balance amounts, currencies, order IDs or env paths leaked anywhere on disk
    for file in fs::read_dir(&report.session_dir).unwrap() {
        let text = fs::read_to_string(file.unwrap().path()).unwrap();
        assert!(!text.contains("SECRET_CCY"));
        assert!(!text.contains("99999.1234"));
        assert!(!text.contains("SECRET_OID_123"));
        assert!(!text.contains("/nonexistent/"));
        assert!(!text.contains("test-api-key-never-logged"));
    }

    let _ = fs::remove_dir_all(&out);
}

#[tokio::test]
async fn rate_limited_429_sets_shared_cooldown_on_feed_without_blocking_other_feed() {
    let srv_a = MockServer::start().await;
    let srv_b = MockServer::start().await;
    let out = temp_out_dir("rate_limit_429");

    Mock::given(method("GET"))
        .and(path("/api/1.0/configuration/pairs"))
        .respond_with(ResponseTemplate::new(200).set_body_json(pairs_payload("AAA/BBB")))
        .mount(&srv_a)
        .await;

    // Feed A: 1st order_book returns 429 Retry-After: 600ms, then 200 OK
    let rl_times = Arc::new(std::sync::Mutex::new(Vec::<Instant>::new()));
    let rl_times_ob = Arc::clone(&rl_times);
    let tr_times_a = Arc::new(std::sync::Mutex::new(Vec::<Instant>::new()));
    let tr_times_a_resp = Arc::clone(&tr_times_a);
    let tr_times_b = Arc::new(std::sync::Mutex::new(Vec::<Instant>::new()));
    let tr_times_b_resp = Arc::clone(&tr_times_b);

    struct TrackingObResponder {
        count: AtomicUsize,
        times: Arc<std::sync::Mutex<Vec<Instant>>>,
    }
    impl Respond for TrackingObResponder {
        fn respond(&self, _req: &Request) -> ResponseTemplate {
            let idx = self.count.fetch_add(1, Ordering::SeqCst);
            if let Ok(mut guard) = self.times.lock() {
                guard.push(Instant::now());
            }
            if idx == 0 {
                ResponseTemplate::new(429)
                    .insert_header("Retry-After", "600")
                    .set_body_string("rate limited")
            } else {
                ResponseTemplate::new(200).set_body_json(json!({
                    "data": {"bids": [{"p": "10", "q": "1"}], "asks": [{"p": "11", "q": "1"}]}
                }))
            }
        }
    }

    struct TrackingTradesResponder {
        times: Arc<std::sync::Mutex<Vec<Instant>>>,
    }
    impl Respond for TrackingTradesResponder {
        fn respond(&self, _req: &Request) -> ResponseTemplate {
            if let Ok(mut guard) = self.times.lock() {
                guard.push(Instant::now());
            }
            ResponseTemplate::new(200).set_body_json(json!({"data": []}))
        }
    }

    Mock::given(method("GET"))
        .and(path("/api/1.0/order-book/AAA-BBB"))
        .respond_with(TrackingObResponder {
            count: AtomicUsize::new(0),
            times: rl_times_ob,
        })
        .mount(&srv_a)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/trades/all/AAA-BBB"))
        .respond_with(TrackingTradesResponder {
            times: tr_times_a_resp,
        })
        .mount(&srv_a)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/balances"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([])))
        .mount(&srv_a)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/orders/active"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data": []})))
        .mount(&srv_a)
        .await;

    // Feed B: always healthy
    Mock::given(method("GET"))
        .and(path("/api/1.0/configuration/pairs"))
        .respond_with(ResponseTemplate::new(200).set_body_json(pairs_payload("CCC/DDD")))
        .mount(&srv_b)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/order-book/CCC-DDD"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "data": {"bids": [{"p": "20", "q": "1"}], "asks": [{"p": "21", "q": "1"}]}
        })))
        .mount(&srv_b)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/trades/all/CCC-DDD"))
        .respond_with(TrackingTradesResponder {
            times: tr_times_b_resp,
        })
        .mount(&srv_b)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/balances"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([])))
        .mount(&srv_b)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/orders/active"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data": []})))
        .mount(&srv_b)
        .await;

    let mut cfg = base_config(
        out.clone(),
        vec![("fa", "AAA-BBB"), ("fb", "CCC-DDD")],
        false,
    );
    cfg.book_interval_ms = 50;
    cfg.trades_interval_ms = 60;
    cfg.duration_secs = Some(2);
    let (shutdown_tx, _) = watch::channel(None);
    let feeds = vec![
        PreparedFeed {
            label: "fa".to_string(),
            symbol: TradingPair::parse("AAA-BBB").unwrap(),
            client: mock_client(&srv_a, 5),
        },
        PreparedFeed {
            label: "fb".to_string(),
            symbol: TradingPair::parse("CCC-DDD").unwrap(),
            client: mock_client(&srv_b, 6),
        },
    ];

    let report = run_with_clients(cfg, feeds, shutdown_tx).await.unwrap();
    assert_eq!(report.error_counts.rate_limited, 1);
    assert!(report.skipped_ticks >= 2);

    let envs = read_all_envelopes(&report.session_dir);
    let b_books = envs
        .iter()
        .filter(|e| matches!(&e.record, ObservationRecord::OrderBookSample { feed_label, .. } if feed_label == "fb"))
        .count();
    let a_books = envs
        .iter()
        .filter(|e| matches!(&e.record, ObservationRecord::OrderBookSample { feed_label, .. } if feed_label == "fa"))
        .count();
    assert!(b_books > a_books);

    let times = rl_times.lock().unwrap();
    assert!(times.len() >= 2);
    let t_429 = times[0];
    assert!(times[1].duration_since(t_429) >= Duration::from_millis(550));

    // Shared cooldown also pauses `trades` on `fa` during the 600ms window, while `fb` trades keep polling
    let a_trades = tr_times_a.lock().unwrap();
    let b_trades = tr_times_b.lock().unwrap();
    assert!(!a_trades.is_empty());
    let window_start = t_429 + Duration::from_millis(80);
    let window_end = t_429 + Duration::from_millis(520);
    assert!(
        !a_trades
            .iter()
            .any(|&t| t >= window_start && t <= window_end),
        "feed A trades must respect shared cooldown window"
    );
    assert!(
        b_trades
            .iter()
            .filter(|&&t| t >= window_start && t <= window_end)
            .count()
            >= 3,
        "feed B trades must not be blocked by feed A cooldown"
    );
    assert!(b_trades.len() > a_trades.len());

    let _ = fs::remove_dir_all(&out);
}

#[tokio::test]
async fn ambiguous_504_applies_exponential_backoff_and_resets_on_200() {
    let server = MockServer::start().await;
    let out = temp_out_dir("backoff_504");

    Mock::given(method("GET"))
        .and(path("/api/1.0/configuration/pairs"))
        .respond_with(ResponseTemplate::new(200).set_body_json(pairs_payload("AAA/BBB")))
        .mount(&server)
        .await;

    let ob_times = Arc::new(Mutex::new(Vec::<Instant>::new()));
    struct BackoffObResponder {
        count: AtomicUsize,
        times: Arc<Mutex<Vec<Instant>>>,
    }
    impl Respond for BackoffObResponder {
        fn respond(&self, _req: &Request) -> ResponseTemplate {
            let idx = self.count.fetch_add(1, Ordering::SeqCst);
            if let Ok(mut guard) = self.times.try_lock() {
                guard.push(Instant::now());
            }
            if idx < 2 {
                ResponseTemplate::new(504).set_body_string("gateway timeout")
            } else {
                ResponseTemplate::new(200).set_body_json(json!({
                    "data": {"bids": [{"p": "10", "q": "1"}], "asks": [{"p": "11", "q": "1"}]}
                }))
            }
        }
    }

    Mock::given(method("GET"))
        .and(path("/api/1.0/order-book/AAA-BBB"))
        .respond_with(BackoffObResponder {
            count: AtomicUsize::new(0),
            times: Arc::clone(&ob_times),
        })
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/trades/all/AAA-BBB"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data": []})))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/balances"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([])))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/orders/active"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data": []})))
        .mount(&server)
        .await;

    let mut cfg = base_config(out.clone(), vec![("f1", "AAA-BBB")], false);
    cfg.book_interval_ms = 50;
    cfg.duration_secs = Some(2);
    let (shutdown_tx, _) = watch::channel(None);
    let feeds = vec![PreparedFeed {
        label: "f1".to_string(),
        symbol: TradingPair::parse("AAA-BBB").unwrap(),
        client: mock_client(&server, 7),
    }];

    let report = run_with_clients(cfg, feeds, shutdown_tx).await.unwrap();
    assert_eq!(report.error_counts.ambiguous_execution, 2);

    let times = ob_times.lock().await;
    assert!(times.len() >= 4);
    assert!(times[1].duration_since(times[0]) >= Duration::from_millis(180));
    assert!(times[2].duration_since(times[1]) >= Duration::from_millis(380));
    // After 200 OK recovery at index 2, backoff resets so index 3 happens fast (~50ms)
    assert!(times[3].duration_since(times[2]) < Duration::from_millis(250));

    let _ = fs::remove_dir_all(&out);
}

#[tokio::test]
async fn trades_pagination_caps_at_10_pages_logs_truncation_and_keeps_multiset_fills() {
    let server = MockServer::start().await;
    let out = temp_out_dir("trades_pagination");

    Mock::given(method("GET"))
        .and(path("/api/1.0/configuration/pairs"))
        .respond_with(ResponseTemplate::new(200).set_body_json(pairs_payload("AAA/BBB")))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/order-book/AAA-BBB"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "data": {"bids": [{"p": "10", "q": "1"}], "asks": [{"p": "11", "q": "1"}]}
        })))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/balances"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([])))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/orders/active"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data": []})))
        .mount(&server)
        .await;

    struct PagingTradesResponder {
        page_calls: AtomicUsize,
        base_ts: u64,
    }
    impl Respond for PagingTradesResponder {
        fn respond(&self, _req: &Request) -> ResponseTemplate {
            let p = self.page_calls.fetch_add(1, Ordering::SeqCst);
            if p == 0 {
                // Two identical anonymous trades in the same ms -> multiset preserves both
                ResponseTemplate::new(200).set_body_json(json!({
                    "data": [
                        {"tdt": self.base_ts, "p": "10.0", "q": "0.5", "s": "buy"},
                        {"tdt": self.base_ts, "p": "10.0", "q": "0.5", "s": "buy"}
                    ],
                    "metadata": {"next_cursor": format!("cur-{}", p + 1)}
                }))
            } else {
                ResponseTemplate::new(200).set_body_json(json!({
                    "data": [
                        {"tdt": self.base_ts + (p as u64), "p": "10.0", "q": "0.1", "s": "sell", "tid": format!("t-{p}")}
                    ],
                    "metadata": {"next_cursor": format!("cur-{}", p + 1)}
                }))
            }
        }
    }

    Mock::given(method("GET"))
        .and(path("/api/1.0/trades/all/AAA-BBB"))
        .respond_with(PagingTradesResponder {
            page_calls: AtomicUsize::new(0),
            base_ts: current_epoch_ms().saturating_sub(1_000),
        })
        .mount(&server)
        .await;

    let mut cfg = base_config(out.clone(), vec![("f1", "AAA-BBB")], false);
    cfg.trades_interval_ms = 2000; // 1 poll cycle during 1s duration
    cfg.duration_secs = Some(1);
    let (shutdown_tx, _) = watch::channel(None);
    let feeds = vec![PreparedFeed {
        label: "f1".to_string(),
        symbol: TradingPair::parse("AAA-BBB").unwrap(),
        client: mock_client(&server, 8),
    }];

    let report = run_with_clients(cfg, feeds, shutdown_tx).await.unwrap();
    assert_eq!(report.error_counts.pagination_truncated, 1);

    let envs = read_all_envelopes(&report.session_dir);
    let trunc_events = envs
        .iter()
        .filter(|e| matches!(&e.record, ObservationRecord::TransportErrorEvent { error_kind, .. } if error_kind == "PaginationTruncated"))
        .count();
    let trade_events = envs
        .iter()
        .filter(|e| matches!(e.record, ObservationRecord::TradeSample { .. }))
        .count();

    assert_eq!(trunc_events, 1);
    assert_eq!(trade_events, 11); // 2 simultaneous anon trades on page 1 + 9 id trades on pages 2..=10

    let _ = fs::remove_dir_all(&out);
}

#[tokio::test]
async fn fatal_policy_isolates_by_default_and_halts_immediately_with_fail_fast() {
    // Part 1: isolation without --fail-fast
    let srv_bad = MockServer::start().await;
    let srv_ok = MockServer::start().await;
    let out1 = temp_out_dir("fatal_isolation");

    for srv in [&srv_bad, &srv_ok] {
        Mock::given(method("GET"))
            .and(path("/api/1.0/configuration/pairs"))
            .respond_with(ResponseTemplate::new(200).set_body_json(pairs_payload("AAA/BBB")))
            .mount(srv)
            .await;
        Mock::given(method("GET"))
            .and(path("/api/1.0/trades/all/AAA-BBB"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data": []})))
            .mount(srv)
            .await;
        Mock::given(method("GET"))
            .and(path("/api/1.0/balances"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!([])))
            .mount(srv)
            .await;
        Mock::given(method("GET"))
            .and(path("/api/1.0/orders/active"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data": []})))
            .mount(srv)
            .await;
    }

    Mock::given(method("GET"))
        .and(path("/api/1.0/order-book/AAA-BBB"))
        .respond_with(ResponseTemplate::new(401).set_body_string("bad key"))
        .mount(&srv_bad)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/order-book/AAA-BBB"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "data": {"bids": [{"p": "10", "q": "1"}], "asks": [{"p": "11", "q": "1"}]}
        })))
        .mount(&srv_ok)
        .await;

    let mut cfg1 = base_config(
        out1.clone(),
        vec![("bad", "AAA-BBB"), ("ok", "AAA-BBB")],
        false,
    );
    cfg1.duration_secs = Some(1);
    let (shutdown_tx1, _) = watch::channel(None);
    let feeds1 = vec![
        PreparedFeed {
            label: "bad".to_string(),
            symbol: TradingPair::parse("AAA-BBB").unwrap(),
            client: mock_client(&srv_bad, 9),
        },
        PreparedFeed {
            label: "ok".to_string(),
            symbol: TradingPair::parse("AAA-BBB").unwrap(),
            client: mock_client(&srv_ok, 10),
        },
    ];
    let rep1 = run_with_clients(cfg1, feeds1, shutdown_tx1).await.unwrap();
    assert_eq!(rep1.fatal_feeds_count, 1);
    assert_eq!(rep1.shutdown_reason, ShutdownReason::CompletedDuration);
    let envs1 = read_all_envelopes(&rep1.session_dir);
    let ok_books = envs1
        .iter()
        .filter(|e| matches!(&e.record, ObservationRecord::OrderBookSample { feed_label, .. } if feed_label == "ok"))
        .count();
    assert!(ok_books >= 3);
    let _ = fs::remove_dir_all(&out1);

    // Part 2: --fail-fast halts immediately
    let out2 = temp_out_dir("fatal_fail_fast");
    let mut cfg2 = base_config(
        out2.clone(),
        vec![("bad", "AAA-BBB"), ("ok", "AAA-BBB")],
        true,
    );
    cfg2.duration_secs = Some(30);
    let (shutdown_tx2, _) = watch::channel(None);
    let feeds2 = vec![
        PreparedFeed {
            label: "bad".to_string(),
            symbol: TradingPair::parse("AAA-BBB").unwrap(),
            client: mock_client(&srv_bad, 11),
        },
        PreparedFeed {
            label: "ok".to_string(),
            symbol: TradingPair::parse("AAA-BBB").unwrap(),
            client: mock_client(&srv_ok, 12),
        },
    ];
    let t0 = Instant::now();
    let rep2 = run_with_clients(cfg2, feeds2, shutdown_tx2).await.unwrap();
    assert!(t0.elapsed() < Duration::from_secs(2));
    assert_eq!(rep2.fatal_feeds_count, 1);
    assert_eq!(rep2.shutdown_reason, ShutdownReason::FailFastFatal);
    let _ = fs::remove_dir_all(&out2);
}

#[tokio::test]
async fn signal_cancels_long_sleeps_immediately_and_disk_limit_guarantees_session_end() {
    // Part 1: cancel long sleeps via SignalInterrupt in << 5s
    let srv = MockServer::start().await;
    let out1 = temp_out_dir("signal_cancel");
    Mock::given(method("GET"))
        .and(path("/api/1.0/configuration/pairs"))
        .respond_with(ResponseTemplate::new(200).set_body_json(pairs_payload("AAA/BBB")))
        .mount(&srv)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/order-book/AAA-BBB"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "data": {"bids": [{"p": "10", "q": "1"}], "asks": [{"p": "11", "q": "1"}]}
        })))
        .mount(&srv)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/trades/all/AAA-BBB"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data": []})))
        .mount(&srv)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/balances"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([])))
        .mount(&srv)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/orders/active"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data": []})))
        .mount(&srv)
        .await;

    let mut cfg1 = base_config(out1.clone(), vec![("f1", "AAA-BBB")], false);
    cfg1.health_interval_secs = 3600;
    cfg1.trades_interval_ms = 60_000;
    cfg1.duration_secs = Some(3600);
    let (shutdown_tx1, _) = watch::channel(None);
    let tx_clone = shutdown_tx1.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(250)).await;
        trigger_shutdown(&tx_clone, ShutdownReason::SignalInterrupt);
    });

    let t0 = Instant::now();
    let rep1 = run_with_clients(
        cfg1,
        vec![PreparedFeed {
            label: "f1".to_string(),
            symbol: TradingPair::parse("AAA-BBB").unwrap(),
            client: mock_client(&srv, 13),
        }],
        shutdown_tx1,
    )
    .await
    .unwrap();
    assert!(t0.elapsed() < Duration::from_secs(2));
    assert_eq!(rep1.shutdown_reason, ShutdownReason::SignalInterrupt);
    let envs1 = read_all_envelopes(&rep1.session_dir);
    assert!(matches!(
        envs1.last().unwrap().record,
        ObservationRecord::SessionEnd {
            shutdown_reason: ShutdownReason::SignalInterrupt,
            ..
        }
    ));
    let _ = fs::remove_dir_all(&out1);

    // Part 2: max_disk_bytes triggers DiskLimitReached and still writes SessionEnd
    let out2 = temp_out_dir("disk_limit");
    let mut cfg2 = base_config(out2.clone(), vec![("f1", "AAA-BBB")], false);
    cfg2.max_disk_bytes = 1_200;
    cfg2.duration_secs = Some(30);
    let (shutdown_tx2, _) = watch::channel(None);
    let rep2 = run_with_clients(
        cfg2,
        vec![PreparedFeed {
            label: "f1".to_string(),
            symbol: TradingPair::parse("AAA-BBB").unwrap(),
            client: mock_client(&srv, 14),
        }],
        shutdown_tx2,
    )
    .await
    .unwrap();
    assert_eq!(rep2.shutdown_reason, ShutdownReason::DiskLimitReached);
    let envs2 = read_all_envelopes(&rep2.session_dir);
    assert!(matches!(
        envs2.last().unwrap().record,
        ObservationRecord::SessionEnd {
            shutdown_reason: ShutdownReason::DiskLimitReached,
            ..
        }
    ));
    let _ = fs::remove_dir_all(&out2);
}

#[tokio::test]
async fn trades_incomplete_desc_cycle_freezes_watermark_and_recovers_older_page() {
    let server = MockServer::start().await;
    let out = temp_out_dir("trades_incomplete_desc");

    Mock::given(method("GET"))
        .and(path("/api/1.0/configuration/pairs"))
        .respond_with(ResponseTemplate::new(200).set_body_json(pairs_payload("AAA/BBB")))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/order-book/AAA-BBB"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "data": {"bids": [{"p": "10", "q": "1"}], "asks": [{"p": "11", "q": "1"}]}
        })))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/balances"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([])))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/1.0/orders/active"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data": []})))
        .mount(&server)
        .await;

    let newest_ts = current_epoch_ms().saturating_sub(2_000);
    let older_ts = newest_ts.saturating_sub(10_000);
    let seen_start_dates = Arc::new(std::sync::Mutex::new(Vec::<u64>::new()));

    struct DescRetryTradesResponder {
        call_idx: AtomicUsize,
        newest_ts: u64,
        older_ts: u64,
        seen_start_dates: Arc<std::sync::Mutex<Vec<u64>>>,
    }

    impl Respond for DescRetryTradesResponder {
        fn respond(&self, req: &Request) -> ResponseTemplate {
            let idx = self.call_idx.fetch_add(1, Ordering::SeqCst);
            let mut has_cursor = false;
            for (k, v) in req.url.query_pairs() {
                if k == "start_date"
                    && let Ok(parsed) = v.parse::<u64>()
                    && let Ok(mut guard) = self.seen_start_dates.lock()
                {
                    guard.push(parsed);
                }
                if k == "cursor" && !v.is_empty() {
                    has_cursor = true;
                }
            }

            if idx == 0 {
                // Cycle 1, Page 0 (DESC newest trade) -> returns next_cursor
                ResponseTemplate::new(200).set_body_json(json!({
                    "data": [{
                        "tdt": self.newest_ts,
                        "p": "101.0",
                        "q": "0.5",
                        "s": "buy",
                        "tid": "t-new"
                    }],
                    "metadata": {"next_cursor": "page-1"}
                }))
            } else if idx == 1 {
                // Cycle 1, Page 1 -> fails with 504 AmbiguousExecution
                assert!(has_cursor);
                ResponseTemplate::new(504).set_body_string("gateway timeout")
            } else if !has_cursor {
                // Cycle 2+, Page 0 -> only return older page when start_date <= older_ts
                ResponseTemplate::new(200).set_body_json(json!({
                    "data": [{
                        "tdt": self.newest_ts,
                        "p": "101.0",
                        "q": "0.5",
                        "s": "buy",
                        "tid": "t-new"
                    }],
                    "metadata": {"next_cursor": "page-1"}
                }))
            } else {
                // Cycle 2+, Page 1 -> returns older trade
                ResponseTemplate::new(200).set_body_json(json!({
                    "data": [{
                        "tdt": self.older_ts,
                        "p": "99.5",
                        "q": "0.8",
                        "s": "sell",
                        "tid": "t-old"
                    }]
                }))
            }
        }
    }

    Mock::given(method("GET"))
        .and(path("/api/1.0/trades/all/AAA-BBB"))
        .respond_with(DescRetryTradesResponder {
            call_idx: AtomicUsize::new(0),
            newest_ts,
            older_ts,
            seen_start_dates: Arc::clone(&seen_start_dates),
        })
        .mount(&server)
        .await;

    let mut cfg = base_config(out.clone(), vec![("f1", "AAA-BBB")], false);
    cfg.trades_interval_ms = 100;
    cfg.duration_secs = Some(2);
    let (shutdown_tx, _) = watch::channel(None);
    let feeds = vec![PreparedFeed {
        label: "f1".to_string(),
        symbol: TradingPair::parse("AAA-BBB").unwrap(),
        client: mock_client(&server, 15),
    }];

    let report = run_with_clients(cfg, feeds, shutdown_tx).await.unwrap();
    assert_eq!(report.error_counts.ambiguous_execution, 1);

    // Cycle 2 start_date (index 2) must remain <= older_ts because Cycle 1 froze watermark_ms
    let start_dates = seen_start_dates.lock().unwrap();
    assert!(start_dates.len() >= 4);
    assert!(start_dates[2] <= older_ts);

    let envs = read_all_envelopes(&report.session_dir);
    let mut trade_ids: Vec<String> = envs
        .iter()
        .filter_map(|e| match &e.record {
            ObservationRecord::TradeSample { trade_id, .. } => trade_id.clone(),
            _ => None,
        })
        .collect();
    trade_ids.sort();
    assert_eq!(trade_ids, vec!["t-new".to_string(), "t-old".to_string()]);

    let _ = fs::remove_dir_all(&out);
}
