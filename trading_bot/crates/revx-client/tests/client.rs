use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::{Engine, engine::general_purpose::STANDARD};
use ed25519_dalek::{Signature, SigningKey, Verifier, pkcs8::EncodePrivateKey};
use revx_client::{
    ActiveOrdersQuery, CandleInterval, CandleQuery, Client, ClientConfig, ClientOrderId, Error,
    ErrorKind, HistoricalOrdersQuery, LimitOrder, OrderConfig, Patch, PlaceOrder, ReplaceOrder,
    Side, Size, TpslLegs, TpslOrder, TradeQuery, Trigger, sign_payload,
};
use serde_json::{Value, json};
use uuid::Uuid;
use wiremock::matchers::{body_json, header, header_exists, method, path, query_param};
use wiremock::{Mock, MockServer, ResponseTemplate};

fn test_client(server: &MockServer, signing_key: SigningKey) -> Client {
    Client::with_base_url(
        "test-api-key",
        signing_key,
        &format!("{}/api/", server.uri()),
    )
    .unwrap()
}

fn ok(body: Value) -> ResponseTemplate {
    ResponseTemplate::new(200).set_body_json(body)
}

#[tokio::test]
async fn all_endpoints_route_serialize_and_sign_correctly() {
    let server = MockServer::start().await;
    let signing_key = SigningKey::from_bytes(&[7; 32]);
    let verifying_key = signing_key.verifying_key();
    let client = test_client(&server, signing_key);

    let place_id = ClientOrderId::parse("550e8400-e29b-41d4-a716-446655440123").unwrap();
    let replace_id = ClientOrderId::parse("550e8400-e29b-41d4-a716-446655440456").unwrap();

    for (http_method, route, payload) in [
        (
            "GET",
            "/api/1.0/order-book/BTC-USD",
            json!({"data":{"asks":[{"p":"12","q":"3"}],"bids":[]},"metadata":{"timestamp":1}}),
        ),
        (
            "GET",
            "/api/1.0/candles/BTC-USD",
            json!({"data":[{"start":1,"open":"1","high":"2","low":"1","close":"2","volume":"3"}]}),
        ),
        (
            "GET",
            "/api/1.0/trades/all/BTC-USD",
            json!({"data":[{"tdt":1,"p":"12","q":"3","s":"buy"}]}),
        ),
        (
            "GET",
            "/api/1.0/trades/private/BTC-USD",
            json!({"data":[{"tdt":2,"p":"12","q":"1","s":"sell"}]}),
        ),
        ("GET", "/api/1.0/configuration/pairs", json!({"data":[]})),
        (
            "GET",
            "/api/1.0/configuration/currencies",
            json!({"data":[]}),
        ),
        ("GET", "/api/1.0/balances", json!({"data":[]})),
        ("GET", "/api/1.0/orders/active", json!({"data":[]})),
        ("GET", "/api/1.0/orders/historical", json!({"data":[]})),
        ("GET", "/api/1.0/orders/order-123", json!({"data":{}})),
        (
            "POST",
            "/api/1.0/orders",
            json!({"data":{"venue_order_id":"order-123","client_order_id":place_id.to_string(),"state":"new"}}),
        ),
        ("DELETE", "/api/1.0/orders/order-123", json!({})),
        (
            "PUT",
            "/api/1.0/orders/order-123",
            json!({"data":{"venue_order_id":"order-456","client_order_id":replace_id.to_string(),"state":"new"}}),
        ),
    ] {
        let mut mock = Mock::given(method(http_method)).and(path(route));
        if route.ends_with("order-book/BTC-USD") {
            mock = mock.and(query_param("limit", "10"));
        }
        if route.ends_with("candles/BTC-USD") {
            mock = mock.and(query_param("interval", "5"));
        }
        if route.ends_with("trades/all/BTC-USD") || route.ends_with("trades/private/BTC-USD") {
            mock = mock.and(query_param("limit", "1"));
        }
        if route.ends_with("orders/active") {
            mock = mock
                .and(query_param("symbols", "BTC-USD"))
                .and(query_param("cursor", "cursor +/value"));
        }
        if route.ends_with("orders/historical") {
            mock = mock
                .and(query_param("symbols", "BTC-USD"))
                .and(query_param("order_states", "filled"))
                .and(query_param("limit", "5"));
        }
        if http_method == "POST" {
            mock = mock
                .and(header("Content-Type", "application/json"))
                .and(body_json(json!({
                    "client_order_id": "550e8400-e29b-41d4-a716-446655440123",
                    "symbol": "BTC-USD",
                    "side": "buy",
                    "order_configuration": {
                        "limit": {"base_size": "0.001", "price": "1"}
                    }
                })));
        }
        if http_method == "PUT" {
            mock = mock
                .and(header("Content-Type", "application/json"))
                .and(body_json(json!({
                    "client_order_id": "550e8400-e29b-41d4-a716-446655440456",
                    "conditional": {"trigger_price": "2"},
                    "take_profit": null
                })));
        }

        mock.and(header_exists("X-Revx-API-Key"))
            .and(header_exists("X-Revx-Timestamp"))
            .and(header_exists("X-Revx-Signature"))
            .respond_with(ok(payload))
            .expect(1)
            .mount(&server)
            .await;
    }

    Mock::given(method("DELETE"))
        .and(path("/api/1.0/orders"))
        .respond_with(ResponseTemplate::new(204))
        .expect(1)
        .mount(&server)
        .await;

    let book = client.order_book("BTC-USD", Some(10)).await.unwrap();
    assert_eq!(book.data.asks[0].price, "12");

    let candles = client
        .candles(
            "BTC-USD",
            CandleQuery {
                interval: Some(CandleInterval::Min5),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(candles.data[0].close, "2");

    let trades = client
        .trades(
            "BTC-USD",
            TradeQuery {
                limit: Some(1),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(trades.data[0].side, Some(Side::Buy));

    let fills = client
        .private_trades(
            "BTC-USD",
            TradeQuery {
                limit: Some(1),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(fills.data[0].side, Some(Side::Sell));

    client.pairs().await.unwrap();
    client.currencies().await.unwrap();
    client.balances().await.unwrap();
    client
        .active_orders(ActiveOrdersQuery {
            symbols: Some(vec!["BTC-USD".into()]),
            cursor: Some("cursor +/value".into()),
            ..Default::default()
        })
        .await
        .unwrap();
    client
        .historical_orders(HistoricalOrdersQuery {
            symbols: Some(vec!["BTC-USD".into()]),
            order_states: Some(vec!["filled".into()]),
            limit: Some(5),
            ..Default::default()
        })
        .await
        .unwrap();
    client.order("order-123").await.unwrap();
    client
        .place_order(PlaceOrder {
            client_order_id: place_id,
            symbol: "BTC-USD".into(),
            side: Side::Buy,
            order_configuration: OrderConfig::Limit(LimitOrder {
                size: Size::base("0.001"),
                price: "1".into(),
                ..Default::default()
            }),
        })
        .await
        .unwrap();
    client.cancel_order("order-123").await.unwrap();
    client
        .replace_order(
            "order-123",
            ReplaceOrder {
                client_order_id: replace_id,
                conditional: Some(Trigger {
                    trigger_price: "2".into(),
                    limit_price: None,
                }),
                take_profit: Patch::Clear,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    client.cancel_all_orders().await.unwrap();

    for req in server.received_requests().await.unwrap() {
        let timestamp = req
            .headers
            .get("X-Revx-Timestamp")
            .unwrap()
            .to_str()
            .unwrap();
        let encoded_sig = req
            .headers
            .get("X-Revx-Signature")
            .unwrap()
            .to_str()
            .unwrap();
        let signature = Signature::from_slice(&STANDARD.decode(encoded_sig).unwrap()).unwrap();
        let body = std::str::from_utf8(&req.body).unwrap();
        let payload = sign_payload(
            timestamp,
            req.method.as_str(),
            req.url.path(),
            req.url.query().unwrap_or(""),
            body,
        );
        verifying_key
            .verify(payload.as_bytes(), &signature)
            .unwrap();
    }
}

#[tokio::test]
async fn invalid_inputs_fail_before_network_io() {
    let server = MockServer::start().await;
    let client = test_client(&server, SigningKey::from_bytes(&[9; 32]));

    assert!(ClientOrderId::parse("not-a-uuid").is_err());
    assert!(ClientOrderId::parse(&Uuid::nil().to_string()).is_err());

    let bad_key_err = Client::new("bad\nkey", SigningKey::from_bytes(&[9; 32])).unwrap_err();
    assert!(bad_key_err.is_fatal());
    assert_eq!(bad_key_err.classify(), ErrorKind::Fatal);

    // Empty, whitespace, control characters, or traversal path segments must fail before building a URL.
    for bad_id in ["", "   ", "BTC\nUSD", "BTC USD", ".", "..", "../orders"] {
        assert!(matches!(
            client.cancel_order(bad_id).await,
            Err(Error::InvalidRequest(_))
        ));
        assert!(matches!(
            client.order(bad_id).await,
            Err(Error::InvalidRequest(_))
        ));
        assert!(matches!(
            client.order_book(bad_id, None).await,
            Err(Error::InvalidRequest(_))
        ));
    }

    assert!(matches!(
        client.order_book("BTC-USD", Some(0)).await,
        Err(Error::InvalidRequest(_))
    ));
    assert!(matches!(
        client
            .trades(
                "BTC-USD",
                TradeQuery {
                    limit: Some(0),
                    ..Default::default()
                }
            )
            .await,
        Err(Error::InvalidRequest(_))
    ));
    assert!(matches!(
        client
            .active_orders(ActiveOrdersQuery {
                limit: Some(0),
                ..Default::default()
            })
            .await,
        Err(Error::InvalidRequest(_))
    ));

    assert!(matches!(
        client
            .replace_order(
                "",
                ReplaceOrder {
                    client_order_id: ClientOrderId::new(),
                    price: Some("10".into()),
                    ..Default::default()
                }
            )
            .await,
        Err(Error::InvalidRequest(_))
    ));

    // Empty no-op replacement patch must be rejected.
    assert!(matches!(
        client
            .replace_order(
                "order-1",
                ReplaceOrder {
                    client_order_id: ClientOrderId::new(),
                    ..Default::default()
                }
            )
            .await,
        Err(Error::InvalidRequest(_))
    ));

    // Whitespace-padded, negative, zero, leading/trailing dot, and NaN numeric fields must be rejected.
    for bad_price in [" 100.5 ", "-5", "0", "0.00", ".5", "5.", "NaN", "inf"] {
        let bad_order = PlaceOrder {
            client_order_id: ClientOrderId::new(),
            symbol: "BTC-USD".into(),
            side: Side::Buy,
            order_configuration: OrderConfig::Limit(LimitOrder {
                size: Size::base("0.01"),
                price: bad_price.into(),
                ..Default::default()
            }),
        };
        let err = client.place_order(bad_order).await.unwrap_err();
        assert!(
            err.is_invalid_request() && err.is_non_fatal(),
            "expected {bad_price:?} to be rejected as non-fatal InvalidRequest"
        );
        assert_eq!(err.classify(), ErrorKind::InvalidRequest);
    }

    let thirty_one_days_ms = 31 * 24 * 60 * 60 * 1000;
    assert!(matches!(
        client
            .trades(
                "BTC-USD",
                TradeQuery {
                    start_date: Some(0),
                    end_date: Some(thirty_one_days_ms),
                    ..Default::default()
                }
            )
            .await,
        Err(Error::InvalidRequest(_))
    ));
    assert!(matches!(
        client
            .trades(
                "BTC-USD",
                TradeQuery {
                    start_date: Some(2),
                    end_date: Some(1),
                    ..Default::default()
                }
            )
            .await,
        Err(Error::InvalidRequest(_))
    ));

    let blank_tpsl = PlaceOrder {
        client_order_id: ClientOrderId::new(),
        symbol: "BTC-USD".into(),
        side: Side::Sell,
        order_configuration: OrderConfig::Tpsl(TpslOrder {
            base_size: "  ".into(),
            legs: TpslLegs::TakeProfit {
                take_profit: Trigger {
                    trigger_price: "10".into(),
                    limit_price: None,
                },
            },
        }),
    };
    assert!(matches!(
        client.place_order(blank_tpsl).await,
        Err(Error::InvalidRequest(_))
    ));

    let clear_both_legs = ReplaceOrder {
        client_order_id: ClientOrderId::new(),
        take_profit: Patch::Clear,
        stop_loss: Patch::Clear,
        ..Default::default()
    };
    assert!(matches!(
        client.replace_order("order-1", clear_both_legs).await,
        Err(Error::InvalidRequest(_))
    ));

    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn tolerates_one_sided_books_string_timestamps_unknown_side_and_bad_receipts() {
    let server = MockServer::start().await;
    let client = test_client(&server, SigningKey::from_bytes(&[9; 32]));

    Mock::given(method("GET"))
        .and(path("/api/1.0/order-book/BTC-USD"))
        .respond_with(ok(json!({
            "data": {
                "bids": [{"p": "99", "q": "1.5", "pdt": "1731672000000"}]
            },
            "metadata": {"timestamp": "1731672000001"}
        })))
        .expect(1)
        .mount(&server)
        .await;

    let book = client.order_book("BTC-USD", None).await.unwrap();
    assert!(book.data.asks.is_empty());
    assert_eq!(book.data.bids[0].published_at, Some(1_731_672_000_000));
    assert_eq!(
        book.metadata.and_then(|m| m.timestamp),
        Some(1_731_672_000_001)
    );

    Mock::given(method("GET"))
        .and(path("/api/1.0/trades/all/BTC-USD"))
        .respond_with(ok(json!({
            "data": [
                {"tdt": "1", "p": "100", "q": "1", "s": "unknown"},
                {"tdt": 2, "p": "101", "q": "2", "s": "BUY"}
            ]
        })))
        .expect(1)
        .mount(&server)
        .await;

    let trades = client
        .trades("BTC-USD", TradeQuery::default())
        .await
        .unwrap();
    assert_eq!(trades.data.len(), 2);
    assert_eq!(trades.data[0].timestamp, 1);
    assert_eq!(trades.data[0].side, Some(Side::Unknown));
    assert_eq!(trades.data[1].side, Some(Side::Buy));

    Mock::given(method("POST"))
        .and(path("/api/1.0/orders"))
        .respond_with(ok(json!({
            "data": {
                "venue_order_id": "live-order-999",
                "unexpected_shape": true
            }
        })))
        .expect(1)
        .mount(&server)
        .await;

    let err = client
        .place_order(PlaceOrder {
            client_order_id: ClientOrderId::new(),
            symbol: "BTC-USD".into(),
            side: Side::Buy,
            order_configuration: OrderConfig::Limit(LimitOrder {
                size: Size::base("0.01"),
                price: "100".into(),
                ..Default::default()
            }),
        })
        .await
        .unwrap_err();

    assert!(err.is_ambiguous_execution());
    assert!(err.is_non_fatal());
    assert_eq!(err.classify(), ErrorKind::AmbiguousExecution);
    assert!(matches!(
        &err,
        Error::JsonDeserialize { body_snippet, .. } if body_snippet.contains("live-order-999")
    ));
}

#[tokio::test]
async fn maps_api_errors_redirects_and_rate_limits() {
    let server = MockServer::start().await;
    let client = test_client(&server, SigningKey::from_bytes(&[9; 32]));

    Mock::given(method("GET"))
        .and(path("/api/1.0/balances"))
        .respond_with(ResponseTemplate::new(401).set_body_json(json!({"message":"unauthorized"})))
        .expect(1)
        .mount(&server)
        .await;

    let auth_err = client.balances().await.unwrap_err();
    assert!(auth_err.is_fatal());
    assert!(!auth_err.is_non_fatal());
    assert_eq!(auth_err.classify(), ErrorKind::Fatal);
    assert!(matches!(
        auth_err,
        Error::Api { status: 401, body } if body == r#"{"message":"unauthorized"}"#
    ));

    Mock::given(method("GET"))
        .and(path("/api/1.0/configuration/pairs"))
        .respond_with(
            ResponseTemplate::new(301).insert_header("Location", "https://revx.revolut.com/api/"),
        )
        .expect(1)
        .mount(&server)
        .await;

    let redirect_err = client.pairs().await.unwrap_err();
    assert!(redirect_err.is_fatal());
    assert_eq!(redirect_err.classify(), ErrorKind::Fatal);

    Mock::given(method("GET"))
        .and(path("/api/1.0/orders/active"))
        .respond_with(
            ResponseTemplate::new(429)
                .insert_header("Retry-After", "25")
                .set_body_json(json!({"message":"rate limited"})),
        )
        .expect(1)
        .mount(&server)
        .await;

    let rl_err = client
        .active_orders(ActiveOrdersQuery::default())
        .await
        .unwrap_err();
    assert!(rl_err.is_transient());
    assert!(rl_err.is_non_fatal());
    assert_eq!(rl_err.classify(), ErrorKind::RateLimited);
    assert_eq!(rl_err.retry_after(), Some(Duration::from_millis(25)));
    assert!(matches!(
        rl_err,
        Error::RateLimited {
            retry_after_ms: Some(25),
            ref retry_after_raw,
            ..
        } if retry_after_raw.as_deref() == Some("25")
    ));

    let funds_err = Error::Api {
        status: 422,
        body: r#"{"message":"Insufficient balance for order"}"#.into(),
    };
    assert!(funds_err.is_order_rejected());
    assert!(funds_err.is_insufficient_funds());
    assert!(funds_err.is_non_fatal());
    assert_eq!(funds_err.classify(), ErrorKind::OrderRejected);

    let not_found_err = Error::Api {
        status: 404,
        body: r#"{"message":"Order not found"}"#.into(),
    };
    assert!(not_found_err.is_order_rejected());
    assert!(not_found_err.is_not_found());
    assert_eq!(not_found_err.classify(), ErrorKind::OrderRejected);

    let gateway_err = Error::Api {
        status: 504,
        body: "Gateway Timeout".into(),
    };
    assert!(gateway_err.is_transient());
    assert!(gateway_err.is_ambiguous_execution());
    assert_eq!(gateway_err.classify(), ErrorKind::AmbiguousExecution);

    // Connect timeout must classify as Transient rather than AmbiguousExecution.
    let unreachable_client = Client::with_config(
        "test-api-key",
        SigningKey::from_bytes(&[9; 32]),
        "http://127.0.0.1:1/api/",
        ClientConfig {
            connect_timeout: Duration::from_millis(25),
            request_timeout: Duration::from_millis(50),
            ..Default::default()
        },
    )
    .unwrap();
    let conn_err = unreachable_client.balances().await.unwrap_err();
    assert!(conn_err.is_transient());
    assert!(!conn_err.is_ambiguous_execution());
    assert_eq!(conn_err.classify(), ErrorKind::Transient);
}

#[test]
fn client_debug_redacts_secrets_and_clones_cleanly() {
    let client = Client::new("super-secret-api-key", SigningKey::from_bytes(&[3; 32])).unwrap();
    let cloned = client.clone();
    let debug_str = format!("{cloned:?}");
    assert!(!debug_str.contains("super-secret-api-key"));
    assert!(debug_str.contains("<redacted>"));
}

#[test]
fn patch_unchanged_refuses_direct_serialization() {
    let p: Patch<String> = Patch::Unchanged;
    assert!(serde_json::to_string(&p).is_err());
}

#[tokio::test]
async fn loads_isolated_env_files_without_mutating_process_env() {
    let server = MockServer::start().await;
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("revx_client_env_test_{nonce}"));
    std::fs::create_dir_all(&dir).unwrap();

    let key_1 = SigningKey::from_bytes(&[11; 32]);
    let key_2 = SigningKey::from_bytes(&[22; 32]);
    let pem_1 = dir.join("bot1.pem");
    let pem_2 = dir.join("bot2.pem");
    std::fs::write(&pem_1, key_1.to_pkcs8_pem(Default::default()).unwrap()).unwrap();
    std::fs::write(&pem_2, key_2.to_pkcs8_pem(Default::default()).unwrap()).unwrap();

    let env_1 = dir.join("bot1.env");
    let env_2 = dir.join("bot2.env");
    std::fs::write(
        &env_1,
        format!(
            "REVX_API_KEY=key-bot-1\nSIGNING_KEY_PATH=bot1.pem\nREVX_BASE_URL={}/api/\n",
            server.uri()
        ),
    )
    .unwrap();
    std::fs::write(
        &env_2,
        format!(
            "REVX_API_KEY=key-bot-2\nSIGNING_KEY_PATH={}\nREVX_BASE_URL={}/api/\n",
            pem_2.display(),
            server.uri()
        ),
    )
    .unwrap();

    let client_1 = Client::from_env_file(&env_1).unwrap();
    let client_2 = Client::from_env_file(&env_2).unwrap();

    assert!(std::env::var("REVX_API_KEY").is_err());

    Mock::given(method("GET"))
        .and(path("/api/1.0/balances"))
        .and(header("X-Revx-API-Key", "key-bot-1"))
        .respond_with(ok(json!({"data":[]})))
        .expect(1)
        .mount(&server)
        .await;

    Mock::given(method("GET"))
        .and(path("/api/1.0/balances"))
        .and(header("X-Revx-API-Key", "key-bot-2"))
        .respond_with(ok(json!({"data":[]})))
        .expect(1)
        .mount(&server)
        .await;

    client_1.balances().await.unwrap();
    client_2.balances().await.unwrap();

    let _ = std::fs::remove_dir_all(&dir);
}
