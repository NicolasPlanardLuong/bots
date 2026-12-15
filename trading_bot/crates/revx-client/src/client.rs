use std::borrow::Cow;
use std::collections::HashMap;
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::{Engine, engine::general_purpose::STANDARD};
use ed25519_dalek::{Signer, SigningKey, pkcs8::DecodePrivateKey};
use reqwest::{
    Method, Response, StatusCode, Url,
    header::{HeaderValue, RETRY_AFTER},
    redirect::Policy,
};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::Value;

use crate::{
    ActiveOrdersQuery, ApiResponse, Candle, CandleQuery, Error, HistoricalOrdersQuery,
    JsonResponse, OrderBook, OrderReceipt, PlaceOrder, ReplaceOrder, Side, Trade, TradeQuery,
    validate_identifier,
};

const DEFAULT_BASE_URL: &str = "https://revx.revolut.com/api/";
const MAX_TRADE_RANGE_MS: u64 = 30 * 24 * 60 * 60 * 1000;
const MAX_BODY_SNIPPET_BYTES: usize = 512;
const MAX_ERROR_BODY_BYTES: usize = 4096;

/// Transport tuning parameters for [`Client`].
#[derive(Debug, Clone, Copy)]
pub struct ClientConfig {
    pub connect_timeout: Duration,
    pub request_timeout: Duration,
    pub pool_idle_timeout: Duration,
    pub tcp_keepalive: Duration,
    pub tcp_nodelay: bool,
}

impl Default for ClientConfig {
    fn default() -> Self {
        Self {
            connect_timeout: Duration::from_secs(3),
            request_timeout: Duration::from_secs(5),
            pool_idle_timeout: Duration::from_secs(30),
            tcp_keepalive: Duration::from_secs(15),
            tcp_nodelay: true,
        }
    }
}

/// Concatenates the exact request components signed by Revolut X's Ed25519 auth scheme.
pub fn sign_payload(timestamp: &str, method: &str, path: &str, query: &str, body: &str) -> String {
    format!(
        "{timestamp}{}{path}{query}{body}",
        method.to_ascii_uppercase()
    )
}

struct ClientInner {
    api_key: HeaderValue,
    signing_key: SigningKey,
    base_url: Url,
    http: reqwest::Client,
}

/// Cheaply cloneable async REST client for Revolut X.
#[derive(Clone)]
pub struct Client(Arc<ClientInner>);

impl fmt::Debug for Client {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Client")
            .field("api_key", &"<redacted>")
            .field("signing_key", &"<redacted>")
            .field("base_url", &self.0.base_url.as_str())
            .finish()
    }
}

impl Client {
    pub fn new(api_key: impl Into<String>, signing_key: SigningKey) -> Result<Self, Error> {
        Self::with_base_url(api_key, signing_key, DEFAULT_BASE_URL)
    }

    pub fn with_base_url(
        api_key: impl Into<String>,
        signing_key: SigningKey,
        base_url: &str,
    ) -> Result<Self, Error> {
        Self::with_config(api_key, signing_key, base_url, ClientConfig::default())
    }

    pub fn with_config(
        api_key: impl Into<String>,
        signing_key: SigningKey,
        base_url: &str,
        config: ClientConfig,
    ) -> Result<Self, Error> {
        let trimmed_key = api_key.into().trim().to_string();
        if trimmed_key.is_empty() {
            return Err(Error::InvalidApiKey("API key must not be empty".into()));
        }
        let mut api_key_header = HeaderValue::from_str(&trimmed_key).map_err(|_| {
            Error::InvalidApiKey("API key contains invalid HTTP header characters".into())
        })?;
        api_key_header.set_sensitive(true);

        if config.connect_timeout.is_zero() || config.request_timeout.is_zero() {
            return Err(Error::InvalidRequest(
                "connect_timeout and request_timeout must be non-zero".into(),
            ));
        }

        let mut url = Url::parse(base_url.trim())?;
        if !matches!(url.scheme(), "http" | "https")
            || url.query().is_some()
            || url.fragment().is_some()
            || url.cannot_be_a_base()
        {
            return Err(Error::InvalidBaseUrl);
        }
        if !url.path().ends_with('/') {
            url.set_path(&format!("{}/", url.path()));
        }

        let http = reqwest::Client::builder()
            .connect_timeout(config.connect_timeout)
            .timeout(config.request_timeout)
            .pool_idle_timeout(config.pool_idle_timeout)
            .tcp_keepalive(config.tcp_keepalive)
            .tcp_nodelay(config.tcp_nodelay)
            .redirect(Policy::none())
            .build()?;

        Ok(Self(Arc::new(ClientInner {
            api_key: api_key_header,
            signing_key,
            base_url: url,
            http,
        })))
    }

    pub fn from_pem_file(
        api_key: impl Into<String>,
        path: impl AsRef<Path>,
    ) -> Result<Self, Error> {
        Self::from_pem_file_with_base_url(api_key, path, DEFAULT_BASE_URL)
    }

    pub fn from_pem_file_with_base_url(
        api_key: impl Into<String>,
        path: impl AsRef<Path>,
        base_url: &str,
    ) -> Result<Self, Error> {
        Self::from_pem_file_with_config(api_key, path, base_url, ClientConfig::default())
    }

    pub fn from_pem_file_with_config(
        api_key: impl Into<String>,
        path: impl AsRef<Path>,
        base_url: &str,
        config: ClientConfig,
    ) -> Result<Self, Error> {
        let path = path.as_ref();
        let pem = std::fs::read_to_string(path).map_err(|source| Error::SigningKeyIo {
            path: path.to_path_buf(),
            source,
        })?;
        let signing_key = SigningKey::from_pkcs8_pem(&pem)
            .map_err(|e| Error::InvalidSigningKey(e.to_string()))?;
        Self::with_config(api_key, signing_key, base_url, config)
    }

    /// Loads `REVX_API_KEY`, `SIGNING_KEY_PATH`, and optional `REVX_BASE_URL` from `.env`
    /// in the current working directory or any ancestor directory (such as a Cargo workspace
    /// root), falling back to process environment variables, without mutating global process
    /// environment variables.
    pub fn from_env() -> Result<Self, Error> {
        Self::from_env_with_config(ClientConfig::default())
    }

    pub fn from_env_with_config(config: ClientConfig) -> Result<Self, Error> {
        match find_dotenv_in_ancestors() {
            Some(env_path) => {
                let vars = load_dotenv_map(&env_path, true)?;
                Self::from_var_map(&vars, env_path.parent(), config)
            }
            None => Self::from_var_map(&HashMap::new(), None, config),
        }
    }

    /// Loads `REVX_API_KEY`, `SIGNING_KEY_PATH`, and optional `REVX_BASE_URL` from a specific
    /// `.env` file path (e.g. `bots/btc.env` vs `bots/eth.env`) without mutating process state.
    pub fn from_env_file(path: impl AsRef<Path>) -> Result<Self, Error> {
        Self::from_env_file_with_config(path, ClientConfig::default())
    }

    pub fn from_env_file_with_config(
        path: impl AsRef<Path>,
        config: ClientConfig,
    ) -> Result<Self, Error> {
        let path = path.as_ref();
        let vars = load_dotenv_map(path, true)?;
        Self::from_var_map(&vars, path.parent(), config)
    }

    fn from_var_map(
        vars: &HashMap<String, String>,
        env_dir: Option<&Path>,
        config: ClientConfig,
    ) -> Result<Self, Error> {
        let lookup = |key: &'static str| -> Result<(String, bool), Error> {
            if let Some(val) = vars.get(key) {
                let trimmed = val.trim();
                if !trimmed.is_empty() {
                    return Ok((trimmed.to_string(), true));
                }
            }
            match std::env::var(key) {
                Ok(val) if !val.trim().is_empty() => Ok((val.trim().to_string(), false)),
                _ => Err(Error::MissingEnvVar(key)),
            }
        };

        let (api_key, _) = lookup("REVX_API_KEY")?;
        let (raw_key_path, from_env_file) = lookup("SIGNING_KEY_PATH")?;
        let base_url = lookup("REVX_BASE_URL")
            .map(|(u, _)| u)
            .unwrap_or_else(|_| DEFAULT_BASE_URL.to_string());

        let resolved_key_path =
            resolve_key_path(&raw_key_path, if from_env_file { env_dir } else { None });
        Self::from_pem_file_with_config(api_key, resolved_key_path, &base_url, config)
    }

    // -----------------------------------------------------------------------
    // Market Data & Configuration
    // -----------------------------------------------------------------------

    pub async fn order_book(
        &self,
        symbol: &str,
        limit: Option<u32>,
    ) -> Result<ApiResponse<OrderBook>, Error> {
        let symbol = validate_identifier("symbol", symbol)?;
        validate_positive_limit(limit)?;
        let query = Query::new().opt("limit", limit);
        self.get(&["1.0", "order-book", symbol], query).await
    }

    pub async fn candles(
        &self,
        symbol: &str,
        query: CandleQuery,
    ) -> Result<ApiResponse<Vec<Candle>>, Error> {
        let symbol = validate_identifier("symbol", symbol)?;
        if let (Some(since), Some(until)) = (query.since, query.until)
            && until < since
        {
            return Err(Error::InvalidRequest(
                "candle `until` timestamp must be >= `since`".into(),
            ));
        }

        let query = Query::new()
            .opt("interval", query.interval.map(|i| i as u32))
            .opt("since", query.since)
            .opt("until", query.until);
        self.get(&["1.0", "candles", symbol], query).await
    }

    pub async fn trades(
        &self,
        symbol: &str,
        query: TradeQuery,
    ) -> Result<ApiResponse<Vec<Trade>>, Error> {
        let symbol = validate_identifier("symbol", symbol)?;
        validate_positive_limit(query.limit)?;
        if let (Some(start), Some(end)) = (query.start_date, query.end_date)
            && (end < start || end - start > MAX_TRADE_RANGE_MS)
        {
            return Err(Error::InvalidRequest(
                "trade history range must be non-negative and at most 30 days".into(),
            ));
        }

        let query = Query::new()
            .opt("start_date", query.start_date)
            .opt("end_date", query.end_date)
            .opt("cursor", query.cursor)
            .opt("limit", query.limit);
        self.get(&["1.0", "trades", "all", symbol], query).await
    }

    pub async fn pairs(&self) -> Result<Value, Error> {
        self.get_raw(&["1.0", "configuration", "pairs"]).await
    }

    pub async fn currencies(&self) -> Result<Value, Error> {
        self.get_raw(&["1.0", "configuration", "currencies"]).await
    }

    // -----------------------------------------------------------------------
    // Account, Fills & Orders
    // -----------------------------------------------------------------------

    pub async fn balances(&self) -> Result<Value, Error> {
        self.get_raw(&["1.0", "balances"]).await
    }

    pub async fn private_trades(
        &self,
        symbol: &str,
        query: TradeQuery,
    ) -> Result<ApiResponse<Vec<Trade>>, Error> {
        let symbol = validate_identifier("symbol", symbol)?;
        validate_positive_limit(query.limit)?;
        if let (Some(start), Some(end)) = (query.start_date, query.end_date)
            && (end < start || end - start > MAX_TRADE_RANGE_MS)
        {
            return Err(Error::InvalidRequest(
                "trade history range must be non-negative and at most 30 days".into(),
            ));
        }

        let query = Query::new()
            .opt("start_date", query.start_date)
            .opt("end_date", query.end_date)
            .opt("cursor", query.cursor)
            .opt("limit", query.limit);
        self.get(&["1.0", "trades", "private", symbol], query).await
    }

    pub async fn active_orders(&self, query: ActiveOrdersQuery) -> Result<JsonResponse, Error> {
        if let Some(side) = query.side
            && !side.is_known()
        {
            return Err(Error::InvalidRequest(
                "active_orders side filter must be Buy or Sell".into(),
            ));
        }
        validate_positive_limit(query.limit)?;
        validate_string_list("symbols", query.symbols.as_deref())?;
        validate_string_list("order_states", query.order_states.as_deref())?;
        validate_string_list("order_types", query.order_types.as_deref())?;

        let query = Query::new()
            .csv("symbols", query.symbols.as_deref())
            .csv("order_states", query.order_states.as_deref())
            .csv("order_types", query.order_types.as_deref())
            .opt("side", query.side.map(Side::as_str))
            .opt("cursor", query.cursor)
            .opt("limit", query.limit);
        self.get(&["1.0", "orders", "active"], query).await
    }

    pub async fn historical_orders(
        &self,
        query: HistoricalOrdersQuery,
    ) -> Result<JsonResponse, Error> {
        if let Some(side) = query.side
            && !side.is_known()
        {
            return Err(Error::InvalidRequest(
                "historical_orders side filter must be Buy or Sell".into(),
            ));
        }
        validate_positive_limit(query.limit)?;
        validate_string_list("symbols", query.symbols.as_deref())?;
        validate_string_list("order_states", query.order_states.as_deref())?;
        validate_string_list("order_types", query.order_types.as_deref())?;
        if let (Some(start), Some(end)) = (query.start_date, query.end_date)
            && end < start
        {
            return Err(Error::InvalidRequest(
                "historical_orders `end_date` must be >= `start_date`".into(),
            ));
        }

        let query = Query::new()
            .csv("symbols", query.symbols.as_deref())
            .csv("order_states", query.order_states.as_deref())
            .csv("order_types", query.order_types.as_deref())
            .opt("side", query.side.map(Side::as_str))
            .opt("start_date", query.start_date)
            .opt("end_date", query.end_date)
            .opt("cursor", query.cursor)
            .opt("limit", query.limit);
        self.get(&["1.0", "orders", "historical"], query).await
    }

    pub async fn order(&self, venue_order_id: &str) -> Result<JsonResponse, Error> {
        let venue_order_id = validate_identifier("venue_order_id", venue_order_id)?;
        self.get(&["1.0", "orders", venue_order_id], Query::new())
            .await
    }

    pub async fn place_order(&self, order: PlaceOrder) -> Result<ApiResponse<OrderReceipt>, Error> {
        order.validate()?;
        self.request_json(Method::POST, &["1.0", "orders"], Query::new(), Some(&order))
            .await
    }

    pub async fn replace_order(
        &self,
        venue_order_id: &str,
        patch: ReplaceOrder,
    ) -> Result<ApiResponse<OrderReceipt>, Error> {
        let venue_order_id = validate_identifier("venue_order_id", venue_order_id)?;
        patch.validate()?;
        self.request_json(
            Method::PUT,
            &["1.0", "orders", venue_order_id],
            Query::new(),
            Some(&patch),
        )
        .await
    }

    pub async fn cancel_order(&self, venue_order_id: &str) -> Result<(), Error> {
        let venue_order_id = validate_identifier("venue_order_id", venue_order_id)?;
        self.send(
            Method::DELETE,
            &["1.0", "orders", venue_order_id],
            Query::new(),
            None,
        )
        .await?;
        Ok(())
    }

    pub async fn cancel_all_orders(&self) -> Result<(), Error> {
        self.send(Method::DELETE, &["1.0", "orders"], Query::new(), None)
            .await?;
        Ok(())
    }

    // -----------------------------------------------------------------------
    // Transport & Signing
    // -----------------------------------------------------------------------

    async fn get<T: DeserializeOwned>(
        &self,
        segments: &[&str],
        query: Query<'_>,
    ) -> Result<ApiResponse<T>, Error> {
        self.request_json(Method::GET, segments, query, None::<&()>)
            .await
    }

    async fn get_raw(&self, segments: &[&str]) -> Result<Value, Error> {
        let response = self.send(Method::GET, segments, Query::new(), None).await?;
        let bytes = response.bytes().await?;
        serde_json::from_slice(&bytes).map_err(|source| Error::JsonDeserialize {
            source,
            body_snippet: truncate_body(&bytes, MAX_BODY_SNIPPET_BYTES),
        })
    }

    async fn request_json<T: DeserializeOwned, B: Serialize>(
        &self,
        method: Method,
        segments: &[&str],
        query: Query<'_>,
        body: Option<&B>,
    ) -> Result<ApiResponse<T>, Error> {
        let json_body = body.map(serde_json::to_string).transpose()?;
        let response = self.send(method, segments, query, json_body).await?;
        let bytes = response.bytes().await?;
        serde_json::from_slice(&bytes).map_err(|source| Error::JsonDeserialize {
            source,
            body_snippet: truncate_body(&bytes, MAX_BODY_SNIPPET_BYTES),
        })
    }

    async fn send(
        &self,
        method: Method,
        segments: &[&str],
        query: Query<'_>,
        body: Option<String>,
    ) -> Result<Response, Error> {
        for segment in segments {
            validate_identifier("path_segment", segment)?;
        }

        let mut url = self.0.base_url.clone();
        url.path_segments_mut()
            .map_err(|_| Error::InvalidBaseUrl)?
            .pop_if_empty()
            .extend(segments);

        if !query.0.is_empty() {
            let mut pairs = url.query_pairs_mut();
            for (key, value) in query.0 {
                pairs.append_pair(key, &value);
            }
        }

        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| Error::Clock)?;
        let now_ms = u64::try_from(now.as_millis()).map_err(|_| Error::Clock)?;
        let timestamp = now_ms.to_string();

        let payload = sign_payload(
            &timestamp,
            method.as_str(),
            url.path(),
            url.query().unwrap_or(""),
            body.as_deref().unwrap_or(""),
        );
        let signature = STANDARD.encode(self.0.signing_key.sign(payload.as_bytes()).to_bytes());

        let mut request = self
            .0
            .http
            .request(method, url)
            .header("X-Revx-API-Key", self.0.api_key.clone())
            .header("X-Revx-Timestamp", timestamp)
            .header("X-Revx-Signature", signature);

        if let Some(body) = body {
            request = request
                .header("Content-Type", "application/json")
                .body(body);
        }

        let response = request.send().await?;
        let status = response.status();
        if status.is_success() {
            return Ok(response);
        }

        let retry_after_raw = response
            .headers()
            .get(RETRY_AFTER)
            .and_then(|v| v.to_str().ok())
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        let retry_after_ms = retry_after_raw
            .as_deref()
            .and_then(|v| parse_retry_after_ms(v, now_ms));
        let body = read_bounded_body(response, MAX_ERROR_BODY_BYTES).await;

        if status == StatusCode::TOO_MANY_REQUESTS {
            Err(Error::RateLimited {
                body,
                retry_after_ms,
                retry_after_raw,
            })
        } else {
            Err(Error::Api {
                status: status.as_u16(),
                body,
            })
        }
    }
}

fn find_dotenv_in_ancestors() -> Option<PathBuf> {
    let mut dir = std::env::current_dir().ok()?;
    loop {
        let candidate = dir.join(".env");
        if candidate.is_file() {
            return Some(candidate);
        }
        if !dir.pop() {
            return None;
        }
    }
}

fn resolve_key_path(raw: &str, env_dir: Option<&Path>) -> PathBuf {
    let expanded = if let Some(rest) = raw.strip_prefix("~/")
        && let Some(home) = std::env::var_os("HOME")
    {
        PathBuf::from(home).join(rest)
    } else {
        PathBuf::from(raw)
    };

    if expanded.is_relative()
        && let Some(dir) = env_dir
        && !dir.as_os_str().is_empty()
    {
        return dir.join(&expanded);
    }

    expanded
}

fn load_dotenv_map(path: &Path, required: bool) -> Result<HashMap<String, String>, Error> {
    let iter = match dotenvy::from_path_iter(path) {
        Ok(iter) => iter,
        Err(dotenvy::Error::Io(e)) if !required && e.kind() == std::io::ErrorKind::NotFound => {
            return Ok(HashMap::new());
        }
        Err(e) => {
            return Err(Error::EnvFile(format!("{}: {e}", path.display())));
        }
    };

    let mut map = HashMap::new();
    for item in iter {
        let (key, val) = item.map_err(|e| Error::EnvFile(format!("{}: {e}", path.display())))?;
        map.insert(key, val);
    }
    Ok(map)
}

fn validate_positive_limit(limit: Option<u32>) -> Result<(), Error> {
    if limit == Some(0) {
        return Err(Error::InvalidRequest("limit must be at least 1".into()));
    }
    Ok(())
}

fn validate_string_list(field: &'static str, values: Option<&[String]>) -> Result<(), Error> {
    if let Some(list) = values
        && list.iter().any(|item| item.trim().is_empty())
    {
        return Err(Error::InvalidRequest(format!(
            "{field} must not contain blank entries"
        )));
    }
    Ok(())
}

async fn read_bounded_body(mut response: Response, max_bytes: usize) -> String {
    let mut buf = Vec::with_capacity(max_bytes.min(1024));
    let mut truncated = false;
    let mut stream_err = false;
    loop {
        match response.chunk().await {
            Ok(Some(chunk)) => {
                let remaining = max_bytes.saturating_sub(buf.len());
                if remaining == 0 {
                    truncated = true;
                    break;
                }
                if chunk.len() > remaining {
                    buf.extend_from_slice(&chunk[..remaining]);
                    truncated = true;
                    break;
                }
                buf.extend_from_slice(&chunk);
            }
            Ok(None) => break,
            Err(_) => {
                stream_err = true;
                break;
            }
        }
    }
    let mut text = String::from_utf8_lossy(&buf).into_owned();
    if truncated {
        text.push_str("...[truncated]");
    } else if stream_err {
        text.push_str("...[stream error]");
    }
    text
}

fn truncate_body(bytes: &[u8], max_bytes: usize) -> String {
    let slice = if bytes.len() > max_bytes {
        &bytes[..max_bytes]
    } else {
        bytes
    };
    let mut text = String::from_utf8_lossy(slice).into_owned();
    if bytes.len() > max_bytes {
        text.push_str("...[truncated]");
    }
    text
}

/// Parses `Retry-After` supporting:
/// - Revolut X millisecond integers (e.g. `20` -> 20 ms, `350` -> 350 ms)
/// - Fractional seconds from proxies/CDNs (e.g. `0.5` -> 500 ms, `120.5` -> 120500 ms)
/// - RFC 9110 IMF-fixdate HTTP-dates (e.g. `Wed, 21 Oct 2015 07:28:00 GMT`)
fn parse_retry_after_ms(header_val: &str, now_ms: u64) -> Option<u64> {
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

/// Parses RFC 9110 §5.6.7 IMF-fixdate (`Sun, 06 Nov 1994 08:49:37 GMT`) to Unix seconds.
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
    if t_parts.next().is_some()
        || !(1..=31).contains(&day)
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

#[derive(Default)]
struct Query<'a>(Vec<(&'a str, Cow<'a, str>)>);

impl<'a> Query<'a> {
    fn new() -> Self {
        Self::default()
    }

    fn opt<T: ToString>(mut self, key: &'a str, value: Option<T>) -> Self {
        if let Some(value) = value {
            self.0.push((key, Cow::Owned(value.to_string())));
        }
        self
    }

    fn csv(mut self, key: &'a str, values: Option<&[String]>) -> Self {
        if let Some(values) = values.filter(|v| !v.is_empty()) {
            self.0.push((key, Cow::Owned(values.join(","))));
        }
        self
    }
}

#[cfg(test)]
mod tests {
    use super::{parse_retry_after_ms, sign_payload};

    #[test]
    fn concatenates_request_parts_without_separators() {
        assert_eq!(
            sign_payload(
                "1731672000000",
                "get",
                "/api/1.0/orders/active",
                "limit=10",
                ""
            ),
            "1731672000000GET/api/1.0/orders/activelimit=10"
        );
    }

    #[test]
    fn includes_minified_body_verbatim() {
        assert_eq!(
            sign_payload(
                "1731672000000",
                "post",
                "/api/1.0/orders",
                "",
                r#"{"client_order_id":"abc","symbol":"BTC-USD"}"#
            ),
            r#"1731672000000POST/api/1.0/orders{"client_order_id":"abc","symbol":"BTC-USD"}"#
        );
    }

    #[test]
    fn parses_retry_after_ms_fractional_seconds_and_http_dates() {
        let now_ms = 1_763_662_020_000; // 2025-11-20 18:07:00 GMT
        assert_eq!(parse_retry_after_ms("20", now_ms), Some(20));
        assert_eq!(parse_retry_after_ms("350", now_ms), Some(350));
        assert_eq!(parse_retry_after_ms("2000", now_ms), Some(2_000));
        assert_eq!(parse_retry_after_ms("0.5", now_ms), Some(500));
        assert_eq!(parse_retry_after_ms("120.5", now_ms), Some(120_500));
        assert_eq!(parse_retry_after_ms("0", now_ms), Some(0));
        assert_eq!(
            parse_retry_after_ms("Thu, 20 Nov 2025 18:07:05 GMT", now_ms),
            Some(5_000)
        );
        assert_eq!(
            parse_retry_after_ms("Wed, 21 Oct 2015 07:28:00 GMT", now_ms),
            Some(0)
        );
        assert_eq!(parse_retry_after_ms("not-a-date", now_ms), None);
    }
}
