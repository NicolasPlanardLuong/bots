//! Sonde Gate D0b (`#[ignore]`) interrogeant `GET /1.0/trades/private/{symbol}`
//! (via `RawPrivateTradesAdapter`) ainsi que `order()` / `historical_orders()`.
//!
//! Respecte strictement `REQ-TEL-005` et `ARCHITECTURE_PHASE2.md` §7.2 :
//! - Zéro payload brut affiché.
//! - Zéro secret, chemin `.env`/`.pem` ou en-tête signé affiché.
//! - Sortie strictement limitée aux noms de champs, types JSON, devise des frais,
//!   présence du rôle `maker/taker`, polarité `Trade.side` et présence d'`order_id`/`client_order_id`.

use std::collections::BTreeMap;
use std::path::PathBuf;

use engine::env_loader::load_strict_env;
use engine::raw_private_trades::{RawPrivateTradesAdapter, json_type_name};
use engine_core::ExecOrderSide;
use revx_client::{ClientConfig, HistoricalOrdersQuery, TradeQuery};
use serde_json::Value;
use support::redact::redact_error;
use support::time::current_epoch_ms;

fn summarize_object_schema(val: &Value) -> BTreeMap<String, &'static str> {
    let mut out = BTreeMap::new();
    if let Some(obj) = val.as_object() {
        for (k, v) in obj {
            out.insert(k.clone(), json_type_name(v));
        }
    }
    out
}

#[tokio::test]
#[ignore = "requires live REVX_API_KEY and SIGNING_KEY_PATH (Gate D0b)"]
async fn live_probe_private_trades_schema_only() {
    let Some(env_file) = std::env::var_os("GATE_D0B_ENV_FILE").map(PathBuf::from) else {
        eprintln!("skip: set GATE_D0B_ENV_FILE and GATE_D0B_SYMBOL for Gate D0b live probe");
        return;
    };
    let Some(symbol) = std::env::var("GATE_D0B_SYMBOL")
        .ok()
        .filter(|s| !s.is_empty())
    else {
        eprintln!("skip: set GATE_D0B_SYMBOL for Gate D0b live probe");
        return;
    };

    let creds = match load_strict_env(&env_file) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("env_load_error={e}");
            return;
        }
    };
    let sub_account_id = creds.sub_account_id().clone();
    let cfg = ClientConfig::default();
    let client = match creds.build_revx_client(cfg) {
        Ok(c) => c,
        Err(_) => {
            eprintln!("client_build_error=fatal_redacted");
            return;
        }
    };
    let raw_adapter = match RawPrivateTradesAdapter::from_credentials(&creds, cfg) {
        Ok(a) => a,
        Err(e) => {
            eprintln!("raw_adapter_error={e}");
            return;
        }
    };

    let end_ms = current_epoch_ms();
    let start_ms = end_ms.saturating_sub(24 * 60 * 60 * 1000);
    let query = TradeQuery {
        start_date: Some(start_ms),
        end_date: Some(end_ms),
        cursor: None,
        limit: Some(10),
    };

    println!("gate_d0b_probe sub_account_id={sub_account_id}");

    match raw_adapter.fetch_private_trades(&symbol, query).await {
        Ok(resp) => {
            let mut has_order_id = false;
            let mut has_client_order_id = false;
            let mut side_buy_count = 0usize;
            let mut side_sell_count = 0usize;
            let mut side_missing_count = 0usize;
            for tr in &resp.trades {
                has_order_id |= tr.venue_order_id.is_some();
                has_client_order_id |= tr.client_order_id.is_some();
                match tr.side {
                    Some(ExecOrderSide::Buy) => {
                        side_buy_count = side_buy_count.saturating_add(1);
                    }
                    Some(ExecOrderSide::Sell) => {
                        side_sell_count = side_sell_count.saturating_add(1);
                    }
                    None => {
                        side_missing_count = side_missing_count.saturating_add(1);
                    }
                }
            }
            let roles: Vec<&str> = resp.observed_roles.iter().map(|r| r.as_str()).collect();
            let role_present_count = resp.trade_roles.iter().filter(|r| r.is_some()).count();
            println!(
                "private_trades_summary count={} has_next_cursor={} has_order_id={} has_client_order_id={} fee_currencies={:?} roles={roles:?} role_present_count={} side_buy={} side_sell={} side_missing={} field_types={:?}",
                resp.trades.len(),
                resp.next_cursor.is_some(),
                has_order_id,
                has_client_order_id,
                resp.observed_fee_currencies,
                role_present_count,
                side_buy_count,
                side_sell_count,
                side_missing_count,
                resp.observed_field_types
            );
        }
        Err(err) => {
            println!("private_trades_error={err}");
        }
    }

    match client
        .historical_orders(HistoricalOrdersQuery {
            symbols: Some(vec![symbol.clone()]),
            start_date: Some(start_ms),
            end_date: Some(end_ms),
            cursor: None,
            limit: Some(5),
            ..Default::default()
        })
        .await
    {
        Ok(resp) => {
            if let Some(first) = resp.data.as_array().and_then(|a| a.first()) {
                let schema = summarize_object_schema(first);
                let has_role = schema.contains_key("role")
                    || schema.contains_key("liquidity_role")
                    || schema.contains_key("maker");
                let has_fee_currency =
                    schema.contains_key("fee_currency") || schema.contains_key("fc");
                println!(
                    "historical_orders_schema field_count={} has_role_field={} has_fee_currency_field={} fields={schema:?}",
                    schema.len(),
                    has_role,
                    has_fee_currency
                );
                if let Some(vid) = first
                    .get("venue_order_id")
                    .or_else(|| first.get("id"))
                    .or_else(|| first.get("order_id"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    match client.order(vid).await {
                        Ok(ord) => {
                            let o_schema = summarize_object_schema(&ord.data);
                            println!(
                                "order_detail_schema field_count={} fields={o_schema:?}",
                                o_schema.len()
                            );
                        }
                        Err(err) => {
                            let red = redact_error(&err);
                            println!(
                                "order_detail_error=kind:{} status:{:?}",
                                red.kind_label, red.http_status
                            );
                        }
                    }
                }
            } else {
                println!("historical_orders_summary count=0");
            }
        }
        Err(err) => {
            let red = redact_error(&err);
            println!(
                "historical_orders_error=kind:{} status:{:?}",
                red.kind_label, red.http_status
            );
        }
    }
}
