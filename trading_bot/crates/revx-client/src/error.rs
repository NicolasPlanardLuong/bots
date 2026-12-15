use std::path::PathBuf;
use std::time::Duration;

use thiserror::Error;

/// High-level recovery classification for a trading bot event loop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorKind {
    /// Configuration, authentication, signing key, or system clock failure—halt quoting and alert.
    Fatal,
    /// Venue or proxy rate limit (HTTP 429)—warn, sleep for `retry_after()`, and continue.
    RateLimited,
    /// Transient network or server error on an idempotent call—warn, back off, and continue.
    Transient,
    /// Mid-flight failure on a mutating call where the order may have landed—warn and reconcile
    /// via `active_orders`, `historical_orders`, or `order` before retrying.
    AmbiguousExecution,
    /// Venue rejected the order or state transition (HTTP 400/404/409/422)—warn, update local
    /// order state, and continue.
    OrderRejected,
    /// Local input validation or request serialization failed before network I/O—warn, skip the
    /// tick/quote, and continue.
    InvalidRequest,
}

#[derive(Debug, Error)]
pub enum Error {
    #[error("HTTP request failed: {0}")]
    Request(#[from] reqwest::Error),

    #[error("JSON serialization failed: {0}")]
    Json(#[from] serde_json::Error),

    #[error("JSON deserialization failed: {source} (body: {body_snippet})")]
    JsonDeserialize {
        source: serde_json::Error,
        body_snippet: String,
    },

    #[error("invalid URL: {0}")]
    Url(#[from] url::ParseError),

    #[error("failed to read signing key: {0}")]
    Io(#[from] std::io::Error),

    #[error("failed to read signing key at `{}`: {source}", path.display())]
    SigningKeyIo {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },

    #[error("invalid API key: {0}")]
    InvalidApiKey(String),

    #[error("invalid Ed25519 private key: {0}")]
    InvalidSigningKey(String),

    #[error("missing environment variable {0}")]
    MissingEnvVar(&'static str),

    #[error("failed to load .env file: {0}")]
    EnvFile(String),

    #[error("invalid request: {0}")]
    InvalidRequest(String),

    #[error("API error (HTTP {status}): {body}")]
    Api { status: u16, body: String },

    #[error("rate limit exceeded: {body}")]
    RateLimited {
        body: String,
        retry_after_ms: Option<u64>,
        retry_after_raw: Option<String>,
    },

    #[error("base URL must be an absolute HTTP(S) URL without query or fragment")]
    InvalidBaseUrl,

    #[error("system clock is earlier than the Unix epoch")]
    Clock,
}

impl Error {
    /// Classifies the error into a deterministic [`ErrorKind`] for non-halting trading loops.
    pub fn classify(&self) -> ErrorKind {
        if self.is_fatal() {
            ErrorKind::Fatal
        } else if matches!(
            self,
            Self::RateLimited { .. } | Self::Api { status: 429, .. }
        ) {
            ErrorKind::RateLimited
        } else if self.is_invalid_request() {
            ErrorKind::InvalidRequest
        } else if self.is_order_rejected() {
            ErrorKind::OrderRejected
        } else if self.is_ambiguous_execution() {
            ErrorKind::AmbiguousExecution
        } else {
            ErrorKind::Transient
        }
    }

    /// Returns the HTTP status code when the error originated from an exchange response.
    pub fn status_code(&self) -> Option<u16> {
        match self {
            Self::Api { status, .. } => Some(*status),
            Self::RateLimited { .. } => Some(429),
            _ => None,
        }
    }

    /// Safe to log a warning, back off, and continue an idempotent polling loop.
    pub fn is_transient(&self) -> bool {
        match self {
            Self::RateLimited { .. } => true,
            Self::Api { status, .. } => matches!(status, 408 | 425 | 429 | 500..=599),
            Self::Request(e) => {
                !e.is_builder()
                    && (e.is_timeout()
                        || e.is_connect()
                        || e.is_request()
                        || e.is_body()
                        || e.is_decode())
            }
            _ => false,
        }
    }

    /// Venue rejected the order request due to business or book constraints
    /// (e.g., HTTP 422 insufficient funds / post-only crossing / lot step, or 404/409 already closed).
    /// Safe to log a warning, adjust state/quotes, and continue without halting.
    pub fn is_order_rejected(&self) -> bool {
        matches!(
            self,
            Self::Api {
                status: 400 | 404 | 409 | 422,
                ..
            }
        )
    }

    /// True when the venue reported HTTP 404 (e.g., order already filled, canceled, or unknown).
    pub fn is_not_found(&self) -> bool {
        matches!(self, Self::Api { status: 404, .. })
    }

    /// True when the exchange explicitly rejected an order due to insufficient available balance.
    pub fn is_insufficient_funds(&self) -> bool {
        match self {
            Self::Api {
                status: 400 | 422,
                body,
            } => {
                let lower = body.to_ascii_lowercase();
                lower.contains("not enough funds")
                    || lower.contains("not enough balance")
                    || lower.contains("insufficient funds")
                    || lower.contains("insufficient balance")
                    || lower.contains("insufficient available")
            }
            _ => false,
        }
    }

    /// Local input validation or serialization rejected the request before any network I/O occurred.
    /// Safe to log a warning, skip the bad quote/tick, and continue without halting.
    pub fn is_invalid_request(&self) -> bool {
        matches!(self, Self::InvalidRequest(_) | Self::Json(_))
    }

    /// Network, gateway, or response parsing failed mid-flight after connection establishment:
    /// on a mutating call (POST/PUT/DELETE), the order MAY have landed on the book. Do not halt
    /// and do not blindly place a duplicate—reconcile via `active_orders`, `historical_orders`,
    /// or `order` first.
    pub fn is_ambiguous_execution(&self) -> bool {
        match self {
            Self::Request(e) => {
                !e.is_builder()
                    && !e.is_connect()
                    && (e.is_timeout() || e.is_body() || e.is_decode() || e.is_request())
            }
            Self::Api {
                status: 502..=504, ..
            } => true,
            Self::JsonDeserialize { .. } => true,
            _ => false,
        }
    }

    /// Configuration, authentication, signing key, redirect, or system clock failure—quoting
    /// cannot succeed.
    pub fn is_fatal(&self) -> bool {
        match self {
            Self::Io(_)
            | Self::SigningKeyIo { .. }
            | Self::Url(_)
            | Self::InvalidApiKey(_)
            | Self::InvalidSigningKey(_)
            | Self::MissingEnvVar(_)
            | Self::EnvFile(_)
            | Self::InvalidBaseUrl
            | Self::Clock => true,
            Self::Request(e) => e.is_builder(),
            Self::Api { status, .. } => {
                matches!(status, 300..=399 | 401 | 403 | 405 | 410)
            }
            _ => false,
        }
    }

    /// Convenience inverse of [`Self::is_fatal`]: when `true`, the trading loop should
    /// log a warning (and reconcile if [`Self::is_ambiguous_execution`]) rather than halting.
    pub fn is_non_fatal(&self) -> bool {
        !self.is_fatal()
    }

    /// Suggested backoff duration when rate limited, if provided by the server or proxy.
    pub fn retry_after(&self) -> Option<Duration> {
        match self {
            Self::RateLimited {
                retry_after_ms: Some(ms),
                ..
            } => Some(Duration::from_millis(*ms)),
            _ => None,
        }
    }
}
