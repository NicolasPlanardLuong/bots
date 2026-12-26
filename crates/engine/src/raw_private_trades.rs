//! Adaptateur strictement lecture seule limité au seul endpoint `GET /1.0/trades/private/{symbol}`.
//!
//! Conforme à `REQ-OPS2-004`, `REQ-ROL-004 (3)`, `REQ-EXE-006`, `REQ-TEL-005` et `ARCHITECTURE_PHASE2.md` §2.2.
//! - Zéro mutateur, zéro autre endpoint.
//! - En-têtes `X-Revx-API-Key` **ET** `X-Revx-Signature` marqués `HeaderValue::set_sensitive(true)`.
//! - Corps HTTP lu via `.bytes().await?` + `serde_json::from_slice::<serde_json::Value>(&bytes)` sans jamais le journaliser.
//! - `parse_retry_after_ms` réimplémenté localement (`client.rs:682` étant privé), repli `250 ms` sur HTTP `429`.
//! - Mapping d'erreur unifié `PrivateTradesErrorClass` couvrant `RawPrivateTradesAdapter` ET `revx_client::Error`.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use domain::FixedDecimal;
use ed25519_dalek::{Signer, SigningKey, pkcs8::DecodePrivateKey};
use engine_core::{ExecOrderSide, PrivateTradeEvent, QuarantineReason};
use reqwest::{
    StatusCode, Url,
    header::{HeaderMap, HeaderValue, RETRY_AFTER},
    redirect::Policy,
};
use revx_client::{ClientConfig, ErrorKind, TradeQuery, sign_payload};
use serde_json::Value;
use support::pairs_parser::expand_json_number_scientific;

use crate::env_loader::{SubAccountCredentials, SubAccountId, validate_and_normalize_base_url};

/// Fenêtre maximale autorisée par Revolut X sur `trades/private` (`30 jours`).
pub const MAX_PRIVATE_TRADE_RANGE_MS: u64 = 30 * 24 * 60 * 60 * 1000;

/// Repli conservateur sur HTTP `429` lorsque `Retry-After` est absent ou illisible (`REQ-RSK-008`).
pub const DEFAULT_RETRY_AFTER_MS: u64 = 250;

/// Rôle de liquidité normalisé (`maker` / `taker`) observé sur un trade privé (`REQ-TEL-005`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum TradeLiquidityRole {
    Maker,
    Taker,
}

impl TradeLiquidityRole {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Maker => "maker",
            Self::Taker => "taker",
        }
    }
}

/// Réponse décodée strictement depuis `GET /1.0/trades/private/{symbol}`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawPrivateTradesResponse {
    pub trades: Vec<PrivateTradeEvent>,
    pub next_cursor: Option<String>,
    pub metadata_timestamp: Option<u64>,
    /// Résumé structurel non-sensible : noms de champs JSON bruts -> types JSON observés
    /// (`"string" | "number" | "bool" | "null" | "array" | "object"`), zéro valeur brute.
    pub observed_field_types: BTreeMap<String, BTreeSet<String>>,
    /// Rôle normalisé (`maker` / `taker`) par trade, aligné sur `trades`.
    pub trade_roles: Vec<Option<TradeLiquidityRole>>,
    /// Ensemble distinct des rôles normalisés (`maker` / `taker`) observés dans cette réponse.
    pub observed_roles: BTreeSet<TradeLiquidityRole>,
    /// Ensemble distinct des devises de frais (`fee_currency` / `fc`) observées.
    pub observed_fee_currencies: BTreeSet<String>,
}

/// Erreur expurgée retournée par `RawPrivateTradesAdapter` (zéro corps HTTP brut, chemin ou clé).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RawPrivateTradesError {
    InvalidLocalQuery,
    RateLimited { retry_after_ms: u64 },
    Fatal { http_status: Option<u16> },
    NotFoundSymbol,
    StructuralHttpError { status: u16 },
    SchemaDecodeError,
    Transient { http_status: Option<u16> },
}

impl fmt::Display for RawPrivateTradesError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidLocalQuery => f.write_str("invalid local private_trades query"),
            Self::RateLimited { retry_after_ms } => {
                write!(
                    f,
                    "private_trades rate limited (retry_after_ms={retry_after_ms})"
                )
            }
            Self::Fatal {
                http_status: Some(status),
            } => write!(f, "private_trades fatal error (http_status={status})"),
            Self::Fatal { http_status: None } => {
                f.write_str("private_trades fatal config/auth/clock error")
            }
            Self::NotFoundSymbol => f.write_str("private_trades symbol not found (HTTP 404)"),
            Self::StructuralHttpError { status } => {
                write!(f, "private_trades structural HTTP error ({status})")
            }
            Self::SchemaDecodeError => f.write_str("private_trades JSON schema decode error"),
            Self::Transient {
                http_status: Some(status),
            } => write!(f, "private_trades transient error (http_status={status})"),
            Self::Transient { http_status: None } => {
                f.write_str("private_trades transient network error")
            }
        }
    }
}

impl std::error::Error for RawPrivateTradesError {}

/// Classification normative unifiée de `GET /1.0/trades/private/{symbol}`
/// (`ARCHITECTURE_PHASE2.md` §2.2, valable pour `Client::private_trades()` ET `RawPrivateTradesAdapter`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PrivateTradesErrorClass {
    RateLimited { retry_after_ms: u64 },
    Fatal { sub_account_wide: bool },
    NotFoundSymbol,
    StructuralHttpError { status: u16 },
    SchemaDecodeError,
    Transient,
    InvalidLocalQuery,
}

impl PrivateTradesErrorClass {
    /// Convertit une erreur de `RawPrivateTradesAdapter` vers la classification unifiée.
    #[inline]
    pub const fn from_raw_error(err: &RawPrivateTradesError) -> Self {
        match *err {
            RawPrivateTradesError::RateLimited { retry_after_ms } => {
                Self::RateLimited { retry_after_ms }
            }
            RawPrivateTradesError::Fatal {
                http_status: Some(405 | 410),
            } => Self::Fatal {
                sub_account_wide: false,
            },
            RawPrivateTradesError::Fatal { .. } => Self::Fatal {
                sub_account_wide: true,
            },
            RawPrivateTradesError::NotFoundSymbol => Self::NotFoundSymbol,
            RawPrivateTradesError::StructuralHttpError { status } => {
                Self::StructuralHttpError { status }
            }
            RawPrivateTradesError::SchemaDecodeError => Self::SchemaDecodeError,
            RawPrivateTradesError::Transient { .. } => Self::Transient,
            RawPrivateTradesError::InvalidLocalQuery => Self::InvalidLocalQuery,
        }
    }

    /// Convertit une erreur `revx_client::Error` issue de `Client::private_trades()`
    /// vers la **même** classification normative unifiée (`ARCHITECTURE_PHASE2.md` §2.2).
    pub fn from_revx_error(err: &revx_client::Error) -> Self {
        match err.classify() {
            ErrorKind::Fatal => Self::Fatal {
                sub_account_wide: crate::actor::is_shared_client_fatal(err),
            },
            ErrorKind::RateLimited => {
                let retry_after_ms = err
                    .retry_after()
                    .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
                    .unwrap_or(DEFAULT_RETRY_AFTER_MS);
                Self::RateLimited { retry_after_ms }
            }
            ErrorKind::InvalidRequest => Self::InvalidLocalQuery,
            ErrorKind::OrderRejected => match err.status_code() {
                Some(404) => Self::NotFoundSymbol,
                Some(status) => Self::StructuralHttpError { status },
                None => Self::StructuralHttpError { status: 0 },
            },
            ErrorKind::AmbiguousExecution => match err {
                revx_client::Error::JsonDeserialize { .. } => Self::SchemaDecodeError,
                // GET lecture seule : HTTP 502..=504 et erreurs reqwest post-connect sont Transient.
                revx_client::Error::Api {
                    status: 502..=504, ..
                }
                | revx_client::Error::Request(_) => Self::Transient,
                _ => Self::Transient,
            },
            ErrorKind::Transient => Self::Transient,
        }
    }

    /// Retourne la raison de quarantaine sticky immédiate correspondante, ou `None` si non-sticky/transitoire.
    #[inline]
    pub const fn immediate_quarantine_reason(self) -> Option<QuarantineReason> {
        match self {
            Self::Fatal { sub_account_wide } => {
                Some(QuarantineReason::FatalError { sub_account_wide })
            }
            Self::NotFoundSymbol => Some(QuarantineReason::PrivateTradesNotFound),
            Self::StructuralHttpError { .. } => Some(QuarantineReason::PrivateTradesStructuralHttp),
            Self::SchemaDecodeError => Some(QuarantineReason::PrivateTradesSchemaError),
            Self::RateLimited { .. } | Self::Transient | Self::InvalidLocalQuery => None,
        }
    }

    /// Indique si cette erreur arme une quarantaine immédiate *sticky* (`operator_ack_required`).
    #[inline]
    pub const fn is_sticky(self) -> bool {
        self.immediate_quarantine_reason().is_some()
    }
}

struct AdapterInner {
    sub_account_id: SubAccountId,
    api_key: HeaderValue,
    signing_key: SigningKey,
    base_url: Url,
    http: reqwest::Client,
}

/// Adaptateur asynchrone lecture seule dédié exclusivement à `GET /1.0/trades/private/{symbol}`.
#[derive(Clone)]
pub struct RawPrivateTradesAdapter(Arc<AdapterInner>);

impl fmt::Debug for RawPrivateTradesAdapter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RawPrivateTradesAdapter")
            .field("sub_account_id", &self.0.sub_account_id)
            .field("api_key", &"<redacted>")
            .field("signing_key", &"<redacted>")
            .field("base_url", &self.0.base_url.as_str())
            .finish()
    }
}

impl RawPrivateTradesAdapter {
    /// Construit l'adaptateur à partir de la source unique `SubAccountCredentials` (`REQ-OPS2-006`).
    pub fn from_credentials(
        creds: &SubAccountCredentials,
        config: ClientConfig,
    ) -> Result<Self, RawPrivateTradesError> {
        if config.connect_timeout.is_zero() || config.request_timeout.is_zero() {
            return Err(RawPrivateTradesError::Fatal { http_status: None });
        }

        let mut api_key_header = HeaderValue::from_str(creds.api_key())
            .map_err(|_| RawPrivateTradesError::Fatal { http_status: None })?;
        api_key_header.set_sensitive(true);

        let pem = std::fs::read_to_string(creds.resolved_key_path())
            .map_err(|_| RawPrivateTradesError::Fatal { http_status: None })?;
        let signing_key = SigningKey::from_pkcs8_pem(&pem)
            .map_err(|_| RawPrivateTradesError::Fatal { http_status: None })?;

        let normalized = validate_and_normalize_base_url(creds.base_url())
            .map_err(|_| RawPrivateTradesError::Fatal { http_status: None })?;
        let base_url = Url::parse(&normalized)
            .map_err(|_| RawPrivateTradesError::Fatal { http_status: None })?;

        let http = reqwest::Client::builder()
            .connect_timeout(config.connect_timeout)
            .timeout(config.request_timeout)
            .pool_idle_timeout(config.pool_idle_timeout)
            .tcp_keepalive(config.tcp_keepalive)
            .tcp_nodelay(true)
            .redirect(Policy::none())
            .build()
            .map_err(|_| RawPrivateTradesError::Fatal { http_status: None })?;

        Ok(Self(Arc::new(AdapterInner {
            sub_account_id: creds.sub_account_id().clone(),
            api_key: api_key_header,
            signing_key,
            base_url,
            http,
        })))
    }

    #[inline]
    pub fn sub_account_id(&self) -> &SubAccountId {
        &self.0.sub_account_id
    }

    /// Construit les en-têtes signés avec `set_sensitive(true)` sur `X-Revx-API-Key` ET `X-Revx-Signature`.
    fn build_signed_headers(
        &self,
        timestamp: &str,
        url: &Url,
    ) -> Result<HeaderMap, RawPrivateTradesError> {
        let payload = sign_payload(timestamp, "GET", url.path(), url.query().unwrap_or(""), "");
        let signature_b64 = STANDARD.encode(self.0.signing_key.sign(payload.as_bytes()).to_bytes());

        let mut api_key_val = self.0.api_key.clone();
        api_key_val.set_sensitive(true);
        let mut ts_val = HeaderValue::from_str(timestamp)
            .map_err(|_| RawPrivateTradesError::Fatal { http_status: None })?;
        ts_val.set_sensitive(false);
        let mut sig_val = HeaderValue::from_str(&signature_b64)
            .map_err(|_| RawPrivateTradesError::Fatal { http_status: None })?;
        sig_val.set_sensitive(true);

        let mut headers = HeaderMap::with_capacity(3);
        headers.insert("X-Revx-API-Key", api_key_val);
        headers.insert("X-Revx-Timestamp", ts_val);
        headers.insert("X-Revx-Signature", sig_val);
        Ok(headers)
    }

    /// Exécute **uniquement** `GET /1.0/trades/private/{symbol}` après validation locale stricte.
    pub async fn fetch_private_trades(
        &self,
        symbol: &str,
        query: TradeQuery,
    ) -> Result<RawPrivateTradesResponse, RawPrivateTradesError> {
        validate_symbol_segment(symbol)?;
        validate_trade_query(&query)?;

        let mut url = self.0.base_url.clone();
        url.path_segments_mut()
            .map_err(|_| RawPrivateTradesError::Fatal { http_status: None })?
            .pop_if_empty()
            .extend(["1.0", "trades", "private", symbol]);

        if query.start_date.is_some()
            || query.end_date.is_some()
            || query.cursor.is_some()
            || query.limit.is_some()
        {
            let mut pairs = url.query_pairs_mut();
            if let Some(start) = query.start_date {
                pairs.append_pair("start_date", &start.to_string());
            }
            if let Some(end) = query.end_date {
                pairs.append_pair("end_date", &end.to_string());
            }
            if let Some(ref cursor) = query.cursor {
                pairs.append_pair("cursor", cursor);
            }
            if let Some(limit) = query.limit {
                pairs.append_pair("limit", &limit.to_string());
            }
        }

        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| RawPrivateTradesError::Fatal { http_status: None })?;
        let now_ms = u64::try_from(now.as_millis())
            .map_err(|_| RawPrivateTradesError::Fatal { http_status: None })?;
        let timestamp = now_ms.to_string();

        let headers = self.build_signed_headers(&timestamp, &url)?;
        let response = self
            .0
            .http
            .get(url)
            .headers(headers)
            .send()
            .await
            .map_err(|err| {
                if err.is_builder() {
                    RawPrivateTradesError::Fatal { http_status: None }
                } else {
                    RawPrivateTradesError::Transient { http_status: None }
                }
            })?;

        let status = response.status();
        if status.is_success() {
            let bytes = response
                .bytes()
                .await
                .map_err(|_| RawPrivateTradesError::Transient { http_status: None })?;
            let value: Value = serde_json::from_slice(&bytes)
                .map_err(|_| RawPrivateTradesError::SchemaDecodeError)?;
            return decode_private_trades_value(&value);
        }

        let code = status.as_u16();
        if status == StatusCode::TOO_MANY_REQUESTS {
            let retry_after_ms = response
                .headers()
                .get(RETRY_AFTER)
                .and_then(|v| v.to_str().ok())
                .and_then(|s| parse_retry_after_ms(s, now_ms))
                .unwrap_or(DEFAULT_RETRY_AFTER_MS);
            return Err(RawPrivateTradesError::RateLimited { retry_after_ms });
        }

        match code {
            300..=399 | 401 | 403 | 405 | 410 => Err(RawPrivateTradesError::Fatal {
                http_status: Some(code),
            }),
            404 => Err(RawPrivateTradesError::NotFoundSymbol),
            400 | 409 | 422 => Err(RawPrivateTradesError::StructuralHttpError { status: code }),
            _ => Err(RawPrivateTradesError::Transient {
                http_status: Some(code),
            }),
        }
    }
}

fn validate_symbol_segment(symbol: &str) -> Result<(), RawPrivateTradesError> {
    if symbol.is_empty()
        || symbol == "."
        || symbol == ".."
        || symbol.contains(['/', '\\', '?', '#'])
        || symbol.chars().any(|c| c.is_whitespace() || c.is_control())
    {
        return Err(RawPrivateTradesError::InvalidLocalQuery);
    }
    Ok(())
}

fn validate_trade_query(query: &TradeQuery) -> Result<(), RawPrivateTradesError> {
    if query.limit == Some(0) {
        return Err(RawPrivateTradesError::InvalidLocalQuery);
    }
    if let (Some(start), Some(end)) = (query.start_date, query.end_date)
        && (end < start || end - start > MAX_PRIVATE_TRADE_RANGE_MS)
    {
        return Err(RawPrivateTradesError::InvalidLocalQuery);
    }
    Ok(())
}

fn decode_u64_value(val: &Value) -> Result<u64, RawPrivateTradesError> {
    match val {
        Value::Number(n) => n.as_u64().ok_or(RawPrivateTradesError::SchemaDecodeError),
        Value::String(s) => s
            .trim()
            .parse::<u64>()
            .map_err(|_| RawPrivateTradesError::SchemaDecodeError),
        _ => Err(RawPrivateTradesError::SchemaDecodeError),
    }
}

fn decode_decimal_value(val: &Value) -> Result<FixedDecimal, RawPrivateTradesError> {
    match val {
        Value::String(s) => {
            FixedDecimal::parse(s.trim()).map_err(|_| RawPrivateTradesError::SchemaDecodeError)
        }
        Value::Number(n) => {
            let expanded = expand_json_number_scientific(&n.to_string())
                .map_err(|_| RawPrivateTradesError::SchemaDecodeError)?;
            FixedDecimal::parse(&expanded).map_err(|_| RawPrivateTradesError::SchemaDecodeError)
        }
        _ => Err(RawPrivateTradesError::SchemaDecodeError),
    }
}

fn decode_opt_decimal(
    obj: &serde_json::Map<String, Value>,
    key: &str,
) -> Result<Option<FixedDecimal>, RawPrivateTradesError> {
    match obj.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) if s.trim().is_empty() => Ok(None),
        Some(v) => decode_decimal_value(v).map(Some),
    }
}

fn decode_opt_trimmed_string(
    obj: &serde_json::Map<String, Value>,
    key: &str,
) -> Result<Option<String>, RawPrivateTradesError> {
    match obj.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => {
            let trimmed = s.trim();
            Ok((!trimmed.is_empty()).then(|| trimmed.to_string()))
        }
        Some(_) => Err(RawPrivateTradesError::SchemaDecodeError),
    }
}

fn decode_opt_side(val: Option<&Value>) -> Result<Option<ExecOrderSide>, RawPrivateTradesError> {
    match val {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => {
            let trimmed = s.trim();
            if trimmed.eq_ignore_ascii_case("buy") {
                Ok(Some(ExecOrderSide::Buy))
            } else if trimmed.eq_ignore_ascii_case("sell") {
                Ok(Some(ExecOrderSide::Sell))
            } else {
                Ok(None)
            }
        }
        Some(_) => Err(RawPrivateTradesError::SchemaDecodeError),
    }
}

/// Retourne exclusivement le nom de type JSON (`"string" | "number" | "bool" | "null" | "array" | "object"`).
#[inline]
pub fn json_type_name(val: &Value) -> &'static str {
    match val {
        Value::Null => "null",
        Value::Bool(_) => "bool",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

fn decode_opt_role_from_value(val: &Value) -> Option<TradeLiquidityRole> {
    match val {
        Value::Bool(true) => Some(TradeLiquidityRole::Maker),
        Value::Bool(false) => Some(TradeLiquidityRole::Taker),
        Value::String(s) => {
            let trimmed = s.trim();
            if trimmed.eq_ignore_ascii_case("maker") {
                Some(TradeLiquidityRole::Maker)
            } else if trimmed.eq_ignore_ascii_case("taker") {
                Some(TradeLiquidityRole::Taker)
            } else {
                None
            }
        }
        _ => None,
    }
}

fn decode_opt_liquidity_role(obj: &serde_json::Map<String, Value>) -> Option<TradeLiquidityRole> {
    for key in ["role", "liquidity_role", "is_maker", "maker"] {
        if let Some(val) = obj.get(key)
            && let Some(role) = decode_opt_role_from_value(val)
        {
            return Some(role);
        }
    }
    None
}

fn decode_private_trades_value(
    root: &Value,
) -> Result<RawPrivateTradesResponse, RawPrivateTradesError> {
    let obj = root
        .as_object()
        .ok_or(RawPrivateTradesError::SchemaDecodeError)?;
    let data = obj
        .get("data")
        .and_then(Value::as_array)
        .ok_or(RawPrivateTradesError::SchemaDecodeError)?;

    let (next_cursor, metadata_timestamp) = match obj.get("metadata") {
        None | Some(Value::Null) => (None, None),
        Some(Value::Object(meta)) => {
            let cursor = decode_opt_trimmed_string(meta, "next_cursor")?;
            let ts = match meta.get("timestamp") {
                None | Some(Value::Null) => None,
                Some(v) => Some(decode_u64_value(v)?),
            };
            (cursor, ts)
        }
        Some(_) => return Err(RawPrivateTradesError::SchemaDecodeError),
    };

    let mut trades = Vec::with_capacity(data.len());
    let mut trade_roles = Vec::with_capacity(data.len());
    let mut observed_field_types: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    let mut observed_roles: BTreeSet<TradeLiquidityRole> = BTreeSet::new();
    let mut observed_fee_currencies: BTreeSet<String> = BTreeSet::new();

    for item in data {
        let entry = item
            .as_object()
            .ok_or(RawPrivateTradesError::SchemaDecodeError)?;
        for (k, v) in entry {
            observed_field_types
                .entry(k.clone())
                .or_default()
                .insert(json_type_name(v).to_string());
        }

        let tdt_venue_ms = entry
            .get("tdt")
            .ok_or(RawPrivateTradesError::SchemaDecodeError)
            .and_then(decode_u64_value)?;
        let price = entry
            .get("p")
            .ok_or(RawPrivateTradesError::SchemaDecodeError)
            .and_then(decode_decimal_value)?;
        let quantity = entry
            .get("q")
            .ok_or(RawPrivateTradesError::SchemaDecodeError)
            .and_then(decode_decimal_value)?;
        if price.is_zero() || quantity.is_zero() {
            return Err(RawPrivateTradesError::SchemaDecodeError);
        }

        let trade_id = decode_opt_trimmed_string(entry, "tid")?;
        let venue_order_id = decode_opt_trimmed_string(entry, "venue_order_id")?
            .or(decode_opt_trimmed_string(entry, "order_id")?);
        let client_order_id = decode_opt_trimmed_string(entry, "client_order_id")?;
        let side = decode_opt_side(entry.get("s"))?;

        let fee_amount = match decode_opt_decimal(entry, "fee_amount")? {
            Some(fee) => Some(fee),
            None => decode_opt_decimal(entry, "fee")?,
        };
        let fee_currency = decode_opt_trimmed_string(entry, "fee_currency")?
            .or(decode_opt_trimmed_string(entry, "fc")?);
        if let Some(ref ccy) = fee_currency {
            observed_fee_currencies.insert(ccy.clone());
        }
        let role = decode_opt_liquidity_role(entry);
        if let Some(r) = role {
            observed_roles.insert(r);
        }
        trade_roles.push(role);

        trades.push(PrivateTradeEvent {
            trade_id,
            venue_order_id,
            client_order_id,
            side,
            price,
            quantity,
            tdt_venue_ms,
            fee_amount,
            fee_currency,
        });
    }

    Ok(RawPrivateTradesResponse {
        trades,
        next_cursor,
        metadata_timestamp,
        observed_field_types,
        trade_roles,
        observed_roles,
        observed_fee_currencies,
    })
}

/// Réimplémentation locale de `parse_retry_after_ms` (`crates/revx-client/src/client.rs:682`) :
/// - entiers en millisecondes (ex. `"20"` -> `Some(20)`),
/// - secondes fractionnaires finies `>= 0.0` (ex. `"0.5"` -> `Some(500)`),
/// - IMF-fixdate RFC 9110 §5.6.7 (ex. `"Wed, 21 Oct 2015 07:28:00 GMT"`).
pub fn parse_retry_after_ms(header_val: &str, now_ms: u64) -> Option<u64> {
    let trimmed = header_val.trim();
    if trimmed.is_empty() {
        return None;
    }

    if let Ok(ms) = trimmed.parse::<u64>() {
        return Some(ms);
    }

    if let Ok(secs) = trimmed.parse::<f64>()
        && secs.is_finite()
        && secs >= 0.0
    {
        if secs == 0.0 {
            return Some(0);
        }
        let ms = (secs * 1000.0).ceil();
        if !ms.is_finite() {
            return Some(u64::MAX);
        }
        if ms >= u64::MAX as f64 {
            return Some(u64::MAX);
        }
        return Some(ms as u64);
    }

    if let Some(target_secs) = parse_imf_fixdate(trimmed) {
        let target_ms = target_secs.saturating_mul(1000);
        return Some(target_ms.saturating_sub(now_ms));
    }

    None
}

fn max_day_in_month(year: i64, month: u32) -> Option<u32> {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => Some(31),
        4 | 6 | 9 | 11 => Some(30),
        2 => {
            let leap =
                (year.rem_euclid(4) == 0 && year.rem_euclid(100) != 0) || year.rem_euclid(400) == 0;
            Some(if leap { 29 } else { 28 })
        }
        _ => None,
    }
}

/// Parse RFC 9110 §5.6.7 IMF-fixdate (`Sun, 06 Nov 1994 08:49:37 GMT`) en secondes Unix.
fn parse_imf_fixdate(s: &str) -> Option<u64> {
    let (_, rest) = s.split_once(", ")?;
    let mut parts = rest.split_ascii_whitespace();
    let day: u32 = parts.next()?.parse().ok()?;
    let month: u32 = match parts.next()? {
        "Jan" => 1,
        "Feb" => 2,
        "Mar" => 3,
        "Apr" => 4,
        "May" => 5,
        "Jun" => 6,
        "Jul" => 7,
        "Aug" => 8,
        "Sep" => 9,
        "Oct" => 10,
        "Nov" => 11,
        "Dec" => 12,
        _ => return None,
    };
    let year: i64 = parts.next()?.parse().ok()?;
    let time = parts.next()?;
    if parts.next()? != "GMT" || parts.next().is_some() {
        return None;
    }

    let mut t_parts = time.split(':');
    let hour: u64 = t_parts.next()?.parse().ok()?;
    let minute: u64 = t_parts.next()?.parse().ok()?;
    let second: u64 = t_parts.next()?.parse().ok()?;
    let max_day = max_day_in_month(year, month)?;
    if t_parts.next().is_some()
        || !(1..=max_day).contains(&day)
        || hour > 23
        || minute > 59
        || second > 60
        || !(1970..=9999).contains(&year)
    {
        return None;
    }

    let days = days_from_civil(year, month, day);
    if days < 0 {
        return None;
    }
    Some((days as u64) * 86_400 + hour * 3600 + minute * 60 + second)
}

fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let y = year - i64::from(month <= 2);
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = (y - era * 400) as u64;
    let m = u64::from(month);
    let d = u64::from(day);
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + (doe as i64) - 719_468
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::Duration;

    use ed25519_dalek::{Signature, Verifier, pkcs8::EncodePrivateKey};
    use revx_client::Client;
    use serde_json::json;
    use wiremock::matchers::{method, path, query_param};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use super::*;
    use crate::env_loader::load_strict_env;

    static NEXT_TMP_ID: AtomicU64 = AtomicU64::new(1);

    struct TempEnv {
        dir: PathBuf,
        env_path: PathBuf,
        sk: SigningKey,
    }

    impl TempEnv {
        fn new(base_url: &str) -> Self {
            let id = NEXT_TMP_ID.fetch_add(1, Ordering::Relaxed);
            let dir =
                std::env::temp_dir().join(format!("engine_raw_priv_{}_{}", std::process::id(), id));
            let _ = fs::remove_dir_all(&dir);
            fs::create_dir_all(&dir).unwrap();
            let sk = SigningKey::from_bytes(&[11u8; 32]);
            let pem_path = dir.join("signer.pem");
            fs::write(
                &pem_path,
                sk.to_pkcs8_pem(Default::default()).unwrap().as_bytes(),
            )
            .unwrap();
            let env_path = dir.join("test.env");
            fs::write(
                &env_path,
                format!("REVX_API_KEY=test-raw-api-key\nSIGNING_KEY_PATH=signer.pem\nREVX_BASE_URL={base_url}\n"),
            )
            .unwrap();
            Self { dir, env_path, sk }
        }
    }

    impl Drop for TempEnv {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.dir);
        }
    }

    fn test_client_config() -> ClientConfig {
        ClientConfig {
            connect_timeout: Duration::from_secs(2),
            request_timeout: Duration::from_secs(4),
            pool_idle_timeout: Duration::from_secs(10),
            tcp_keepalive: Duration::from_secs(10),
            tcp_nodelay: true,
        }
    }

    #[test]
    fn parses_retry_after_ms_formats_and_rejects_invalid() {
        assert_eq!(parse_retry_after_ms("350", 1_000), Some(350));
        assert_eq!(parse_retry_after_ms(" 20 ", 1_000), Some(20));
        assert_eq!(parse_retry_after_ms("0.5", 1_000), Some(500));
        assert_eq!(parse_retry_after_ms("0.0", 1_000), Some(0));
        assert_eq!(parse_retry_after_ms("1.001", 1_000), Some(1001));
        assert_eq!(parse_retry_after_ms("-1.5", 1_000), None);
        assert_eq!(parse_retry_after_ms("NaN", 1_000), None);
        assert_eq!(parse_retry_after_ms("inf", 1_000), None);
        assert_eq!(parse_retry_after_ms("", 1_000), None);
        assert_eq!(parse_retry_after_ms("garbage", 1_000), None);

        // 2015-10-21T07:28:00Z = 1_445_412_480 s
        let now_ms = 1_445_412_470_000;
        assert_eq!(
            parse_retry_after_ms("Wed, 21 Oct 2015 07:28:00 GMT", now_ms),
            Some(10_000)
        );
        // Past IMF-fixdate saturates to 0.
        assert_eq!(
            parse_retry_after_ms("Wed, 21 Oct 2015 07:28:00 GMT", now_ms + 20_000),
            Some(0)
        );
        // Impossible calendar date rejected.
        assert_eq!(
            parse_retry_after_ms("Tue, 31 Feb 2015 07:28:00 GMT", now_ms),
            None
        );

        // Leap and secular years.
        // 2000-02-29T00:00:00Z = 951_782_400 s (divisible by 400 -> valid leap day).
        assert_eq!(
            parse_retry_after_ms("Tue, 29 Feb 2000 00:00:00 GMT", 951_782_390_000),
            Some(10_000)
        );
        // 2024-02-29T00:00:00Z = 1_709_164_800 s (divisible by 4, not 100 -> valid leap day).
        assert_eq!(
            parse_retry_after_ms("Thu, 29 Feb 2024 00:00:00 GMT", 1_709_164_790_000),
            Some(10_000)
        );
        // 2100 is secular non-leap (divisible by 100, not 400) and 2023 is non-leap.
        assert_eq!(
            parse_retry_after_ms("Mon, 29 Feb 2100 00:00:00 GMT", now_ms),
            None
        );
        assert_eq!(
            parse_retry_after_ms("Wed, 29 Feb 2023 00:00:00 GMT", now_ms),
            None
        );

        // Overflows saturate to u64::MAX.
        assert_eq!(parse_retry_after_ms("1e308", 1_000), Some(u64::MAX));
        assert_eq!(
            parse_retry_after_ms("18446744073709551616", 1_000),
            Some(u64::MAX)
        );
        assert_eq!(
            parse_retry_after_ms("18446744073709551615", 1_000),
            Some(u64::MAX)
        );

        // Leap second (second == 60) accepted; second == 61 rejected.
        // 2016-12-31T23:59:60Z = 1_483_228_800 s.
        assert_eq!(
            parse_retry_after_ms("Sat, 31 Dec 2016 23:59:60 GMT", 1_483_228_790_000),
            Some(10_000)
        );
        assert_eq!(
            parse_retry_after_ms("Sat, 31 Dec 2016 23:59:61 GMT", 1_483_228_790_000),
            None
        );
    }

    #[test]
    fn fee_amount_falls_back_to_fee_when_null_or_blank() {
        let base_cases = [
            (
                json!({ "fee_amount": null, "fee": "0.05" }),
                Some(FixedDecimal::parse("0.05").unwrap()),
            ),
            (
                json!({ "fee_amount": "", "fee": "0.05" }),
                Some(FixedDecimal::parse("0.05").unwrap()),
            ),
            (
                json!({ "fee_amount": "   ", "fee": "0.05" }),
                Some(FixedDecimal::parse("0.05").unwrap()),
            ),
            (
                json!({ "fee_amount": "0.01", "fee": "0.05" }),
                Some(FixedDecimal::parse("0.01").unwrap()),
            ),
            (json!({ "fee_amount": null, "fee": "   " }), None),
        ];

        for (mut entry, expected_fee) in base_cases {
            let obj = entry.as_object_mut().unwrap();
            obj.insert("tdt".to_string(), json!("1500"));
            obj.insert("p".to_string(), json!("100.25"));
            obj.insert("q".to_string(), json!("0.5"));
            let root = json!({ "data": [entry] });
            let decoded = decode_private_trades_value(&root).unwrap();
            assert_eq!(decoded.trades.len(), 1);
            assert_eq!(decoded.trades[0].fee_amount, expected_fee);
        }

        // Invalid non-blank primary fee_amount must still fail closed.
        let invalid_root = json!({
            "data": [{
                "tdt": "1500",
                "p": "100.25",
                "q": "0.5",
                "fee_amount": "not_a_decimal",
                "fee": "0.05"
            }]
        });
        assert_eq!(
            decode_private_trades_value(&invalid_root).unwrap_err(),
            RawPrivateTradesError::SchemaDecodeError
        );
    }

    #[tokio::test]
    async fn signs_request_marks_both_headers_sensitive_and_trims_ids() {
        let server = MockServer::start().await;
        let temp = TempEnv::new(&format!("{}/api/", server.uri()));
        let creds = load_strict_env(&temp.env_path).unwrap();
        let adapter =
            RawPrivateTradesAdapter::from_credentials(&creds, test_client_config()).unwrap();

        // Direct sensitivity check on both auth headers.
        let test_url =
            Url::parse("https://example.invalid/api/1.0/trades/private/AAA-BBB?limit=10").unwrap();
        let signed_headers = adapter
            .build_signed_headers("1700000000000", &test_url)
            .unwrap();
        assert!(signed_headers.get("X-Revx-API-Key").unwrap().is_sensitive());
        assert!(
            signed_headers
                .get("X-Revx-Signature")
                .unwrap()
                .is_sensitive()
        );

        // Redacted Debug check.
        let dbg_out = format!("{adapter:?}");
        assert!(dbg_out.contains("<redacted>"));
        assert!(!dbg_out.contains("test-raw-api-key"));

        Mock::given(method("GET"))
            .and(path("/api/1.0/trades/private/AAA-BBB"))
            .and(query_param("start_date", "1000"))
            .and(query_param("end_date", "2000"))
            .and(query_param("limit", "10"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "data": [{
                    "tdt": "1500",
                    "p": "100.25",
                    "q": "0.5",
                    "s": "buy",
                    "tid": "   ",
                    "venue_order_id": "  ord-42  ",
                    "client_order_id": "\t",
                    "fee_amount": "0.00",
                    "fee_currency": " BBB "
                }],
                "metadata": {
                    "next_cursor": "  cur-2  ",
                    "timestamp": "1700000000123"
                }
            })))
            .mount(&server)
            .await;

        let resp = adapter
            .fetch_private_trades(
                "AAA-BBB",
                TradeQuery {
                    start_date: Some(1000),
                    end_date: Some(2000),
                    cursor: None,
                    limit: Some(10),
                },
            )
            .await
            .unwrap();

        assert_eq!(resp.trades.len(), 1);
        let t = &resp.trades[0];
        assert_eq!(t.tdt_venue_ms, 1500);
        assert_eq!(t.price, FixedDecimal::parse("100.25").unwrap());
        assert_eq!(t.quantity, FixedDecimal::parse("0.5").unwrap());
        assert_eq!(t.side, Some(ExecOrderSide::Buy));
        assert_eq!(t.trade_id, None);
        assert_eq!(t.venue_order_id.as_deref(), Some("ord-42"));
        assert_eq!(t.client_order_id, None);
        assert_eq!(t.fee_amount, Some(FixedDecimal::ZERO));
        assert_eq!(t.fee_currency.as_deref(), Some("BBB"));
        assert_eq!(resp.next_cursor.as_deref(), Some("cur-2"));
        assert_eq!(resp.metadata_timestamp, Some(1_700_000_000_123));

        // Verify Ed25519 signature received by wiremock.
        let reqs = server.received_requests().await.unwrap();
        assert_eq!(reqs.len(), 1);
        let req = &reqs[0];
        assert_eq!(
            req.headers.get("x-revx-api-key").unwrap().to_str().unwrap(),
            "test-raw-api-key"
        );
        let ts = req
            .headers
            .get("x-revx-timestamp")
            .unwrap()
            .to_str()
            .unwrap();
        let sig_b64 = req
            .headers
            .get("x-revx-signature")
            .unwrap()
            .to_str()
            .unwrap();
        let sig_bytes: [u8; 64] = STANDARD.decode(sig_b64).unwrap().try_into().unwrap();
        let sig = Signature::from_bytes(&sig_bytes);
        let expected_payload =
            sign_payload(ts, "GET", req.url.path(), req.url.query().unwrap_or(""), "");
        assert!(
            temp.sk
                .verifying_key()
                .verify(expected_payload.as_bytes(), &sig)
                .is_ok()
        );
    }

    #[tokio::test]
    async fn rejects_invalid_local_queries_before_network() {
        let server = MockServer::start().await;
        let temp = TempEnv::new(&format!("{}/api/", server.uri()));
        let creds = load_strict_env(&temp.env_path).unwrap();
        let adapter =
            RawPrivateTradesAdapter::from_credentials(&creds, test_client_config()).unwrap();

        let err1 = adapter
            .fetch_private_trades(
                "AAA-BBB",
                TradeQuery {
                    start_date: Some(5000),
                    end_date: Some(4000),
                    cursor: None,
                    limit: Some(10),
                },
            )
            .await
            .unwrap_err();
        assert_eq!(
            PrivateTradesErrorClass::from_raw_error(&err1),
            PrivateTradesErrorClass::InvalidLocalQuery
        );

        let err2 = adapter
            .fetch_private_trades(
                "AAA-BBB",
                TradeQuery {
                    start_date: Some(0),
                    end_date: Some(MAX_PRIVATE_TRADE_RANGE_MS + 1),
                    cursor: None,
                    limit: Some(10),
                },
            )
            .await
            .unwrap_err();
        assert_eq!(
            PrivateTradesErrorClass::from_raw_error(&err2),
            PrivateTradesErrorClass::InvalidLocalQuery
        );

        let err3 = adapter
            .fetch_private_trades(
                "AAA-BBB",
                TradeQuery {
                    start_date: Some(0),
                    end_date: Some(100),
                    cursor: None,
                    limit: Some(0),
                },
            )
            .await
            .unwrap_err();
        assert_eq!(
            PrivateTradesErrorClass::from_raw_error(&err3),
            PrivateTradesErrorClass::InvalidLocalQuery
        );

        let err4 = adapter
            .fetch_private_trades("AAA/BBB", TradeQuery::default())
            .await
            .unwrap_err();
        assert_eq!(
            PrivateTradesErrorClass::from_raw_error(&err4),
            PrivateTradesErrorClass::InvalidLocalQuery
        );

        assert!(server.received_requests().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn unified_error_mapping_matches_between_raw_adapter_and_revx_client() {
        let cases: Vec<(u16, Option<&str>, &str, PrivateTradesErrorClass)> = vec![
            (
                429,
                None,
                "{\"err\":\"rate\"}",
                PrivateTradesErrorClass::RateLimited {
                    retry_after_ms: 250,
                },
            ),
            (
                429,
                Some("invalid-header"),
                "{\"err\":\"rate\"}",
                PrivateTradesErrorClass::RateLimited {
                    retry_after_ms: 250,
                },
            ),
            (
                429,
                Some("750"),
                "{\"err\":\"rate\"}",
                PrivateTradesErrorClass::RateLimited {
                    retry_after_ms: 750,
                },
            ),
            (
                429,
                Some("0.5"),
                "{\"err\":\"rate\"}",
                PrivateTradesErrorClass::RateLimited {
                    retry_after_ms: 500,
                },
            ),
            (
                429,
                Some("Wed, 21 Oct 2015 07:28:00 GMT"),
                "{\"err\":\"rate\"}",
                PrivateTradesErrorClass::RateLimited { retry_after_ms: 0 },
            ),
            (
                302,
                None,
                "",
                PrivateTradesErrorClass::Fatal {
                    sub_account_wide: true,
                },
            ),
            (
                401,
                None,
                "{\"secret\":\"leak\"}",
                PrivateTradesErrorClass::Fatal {
                    sub_account_wide: true,
                },
            ),
            (
                403,
                None,
                "",
                PrivateTradesErrorClass::Fatal {
                    sub_account_wide: true,
                },
            ),
            (
                405,
                None,
                "",
                PrivateTradesErrorClass::Fatal {
                    sub_account_wide: false,
                },
            ),
            (
                410,
                None,
                "",
                PrivateTradesErrorClass::Fatal {
                    sub_account_wide: false,
                },
            ),
            (404, None, "", PrivateTradesErrorClass::NotFoundSymbol),
            (408, None, "", PrivateTradesErrorClass::Transient),
            (418, None, "", PrivateTradesErrorClass::Transient),
            (423, None, "", PrivateTradesErrorClass::Transient),
            (425, None, "", PrivateTradesErrorClass::Transient),
            (
                400,
                None,
                "",
                PrivateTradesErrorClass::StructuralHttpError { status: 400 },
            ),
            (
                409,
                None,
                "",
                PrivateTradesErrorClass::StructuralHttpError { status: 409 },
            ),
            (
                422,
                None,
                "",
                PrivateTradesErrorClass::StructuralHttpError { status: 422 },
            ),
            (
                200,
                None,
                "{not-valid-json-secret-body",
                PrivateTradesErrorClass::SchemaDecodeError,
            ),
            (500, None, "", PrivateTradesErrorClass::Transient),
            (502, None, "", PrivateTradesErrorClass::Transient),
            (503, None, "", PrivateTradesErrorClass::Transient),
            (504, None, "", PrivateTradesErrorClass::Transient),
        ];

        for (status, retry_after, body, expected) in cases {
            let server = MockServer::start().await;
            let temp = TempEnv::new(&format!("{}/api/", server.uri()));
            let creds = load_strict_env(&temp.env_path).unwrap();
            let adapter =
                RawPrivateTradesAdapter::from_credentials(&creds, test_client_config()).unwrap();
            let client: Client = creds.build_revx_client(test_client_config()).unwrap();

            let mut tpl = ResponseTemplate::new(status).set_body_string(body);
            if let Some(ra) = retry_after {
                tpl = tpl.insert_header("Retry-After", ra);
            }
            Mock::given(method("GET"))
                .and(path("/api/1.0/trades/private/AAA-BBB"))
                .respond_with(tpl)
                .mount(&server)
                .await;

            let raw_err = adapter
                .fetch_private_trades("AAA-BBB", TradeQuery::default())
                .await
                .unwrap_err();
            let raw_class = PrivateTradesErrorClass::from_raw_error(&raw_err);
            assert_eq!(raw_class, expected, "raw adapter mismatch on HTTP {status}");
            assert!(
                !raw_err.to_string().contains("secret"),
                "raw error leaked body on HTTP {status}"
            );

            let revx_err = client
                .private_trades("AAA-BBB", TradeQuery::default())
                .await
                .unwrap_err();
            let revx_class = PrivateTradesErrorClass::from_revx_error(&revx_err);
            assert_eq!(
                revx_class, expected,
                "revx client mismatch on HTTP {status}"
            );
        }

        // Future IMF-fixdate on HTTP 429: both adapter and revx_client agree closely on delay.
        let future_ms = support::time::current_epoch_ms().saturating_add(120_000);
        let (y, m, d, hh, mm, ss) = support::time::utc_components(future_ms);
        const WEEKDAYS: [&str; 7] = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];
        const MONTHS: [&str; 12] = [
            "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
        ];
        let wday = WEEKDAYS[(days_from_civil(y, m, d) + 4).rem_euclid(7) as usize];
        let mon = MONTHS[(m - 1) as usize];
        let imf_future = format!("{wday}, {d:02} {mon} {y:04} {hh:02}:{mm:02}:{ss:02} GMT");

        let server = MockServer::start().await;
        let temp = TempEnv::new(&format!("{}/api/", server.uri()));
        let creds = load_strict_env(&temp.env_path).unwrap();
        let adapter =
            RawPrivateTradesAdapter::from_credentials(&creds, test_client_config()).unwrap();
        let client: Client = creds.build_revx_client(test_client_config()).unwrap();
        Mock::given(method("GET"))
            .and(path("/api/1.0/trades/private/AAA-BBB"))
            .respond_with(
                ResponseTemplate::new(429)
                    .insert_header("Retry-After", imf_future.as_str())
                    .set_body_string("{\"err\":\"rate\"}"),
            )
            .mount(&server)
            .await;

        let raw_class = PrivateTradesErrorClass::from_raw_error(
            &adapter
                .fetch_private_trades("AAA-BBB", TradeQuery::default())
                .await
                .unwrap_err(),
        );
        let revx_class = PrivateTradesErrorClass::from_revx_error(
            &client
                .private_trades("AAA-BBB", TradeQuery::default())
                .await
                .unwrap_err(),
        );
        match (raw_class, revx_class) {
            (
                PrivateTradesErrorClass::RateLimited {
                    retry_after_ms: raw_ms,
                },
                PrivateTradesErrorClass::RateLimited {
                    retry_after_ms: revx_ms,
                },
            ) => {
                assert!(raw_ms > 0 && revx_ms > 0);
                assert!((i128::from(raw_ms) - i128::from(revx_ms)).abs() <= 5_000);
            }
            other => panic!("expected RateLimited pair for future IMF-fixdate, got {other:?}"),
        }
    }

    #[test]
    fn adapter_source_exposes_only_get_private_trades_endpoint() {
        let src = include_str!("raw_private_trades.rs");
        let prod = src.split("#[cfg(test)]").next().unwrap_or(src);
        assert!(!prod.contains(".post("));
        assert!(!prod.contains(".put("));
        assert!(!prod.contains(".delete("));
        assert!(!prod.contains(".patch("));
        assert!(!prod.contains("place_order"));
        assert!(!prod.contains("replace_order"));
        assert!(!prod.contains("cancel_order"));
        assert!(!prod.contains("cancel_all_orders"));
    }

    #[test]
    fn structural_schema_summary_captures_field_types_roles_and_fee_currencies_without_raw_values()
    {
        let root = json!({
            "data": [
                {
                    "tdt": "1500",
                    "p": "100.25",
                    "q": "0.5",
                    "s": "buy",
                    "role": "MAKER",
                    "fee_currency": " BBB ",
                    "order_id": "secret-ord-1",
                    "extra_meta": {"nested_secret": "must-not-appear"},
                    "flag": true
                },
                {
                    "tdt": 1600,
                    "p": 100.5,
                    "q": "0.25",
                    "s": "sell",
                    "maker": false,
                    "fc": "AAA",
                    "client_order_id": "secret-cid-2",
                    "extra_meta": null
                },
                {
                    "tdt": 1700,
                    "p": "100.75",
                    "q": "0.1",
                    "liquidity_role": "unexpected-raw-secret-role",
                    "fee_currency": "BBB",
                    "arr": [1, 2]
                }
            ]
        });

        let decoded = decode_private_trades_value(&root).unwrap();
        assert_eq!(decoded.trades.len(), 3);
        assert_eq!(
            decoded.trade_roles,
            vec![
                Some(TradeLiquidityRole::Maker),
                Some(TradeLiquidityRole::Taker),
                None,
            ]
        );
        assert_eq!(
            decoded.observed_roles,
            BTreeSet::from([TradeLiquidityRole::Maker, TradeLiquidityRole::Taker])
        );
        assert_eq!(
            decoded.observed_fee_currencies,
            BTreeSet::from(["AAA".to_string(), "BBB".to_string()])
        );
        assert_eq!(
            decoded.observed_field_types.get("tdt"),
            Some(&BTreeSet::from([
                "string".to_string(),
                "number".to_string()
            ]))
        );
        assert_eq!(
            decoded.observed_field_types.get("extra_meta"),
            Some(&BTreeSet::from(["object".to_string(), "null".to_string()]))
        );
        assert_eq!(
            decoded.observed_field_types.get("flag"),
            Some(&BTreeSet::from(["bool".to_string()]))
        );
        assert_eq!(
            decoded.observed_field_types.get("arr"),
            Some(&BTreeSet::from(["array".to_string()]))
        );

        let rendered_types = format!("{:?}", decoded.observed_field_types);
        let rendered_roles = format!("{:?}", decoded.observed_roles);
        assert!(!rendered_types.contains("secret-ord-1"));
        assert!(!rendered_types.contains("secret-cid-2"));
        assert!(!rendered_types.contains("must-not-appear"));
        assert!(!rendered_types.contains("unexpected-raw-secret-role"));
        assert!(!rendered_roles.contains("unexpected-raw-secret-role"));
    }
}
