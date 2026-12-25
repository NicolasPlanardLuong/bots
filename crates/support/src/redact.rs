//! Classification `revx_client::Error` et rédaction stricte sans fuite de secrets ni chemins (`REQ-OBS-008`, `REQ-OBS-009`, `REQ-TEL-005`).

use revx_client::{Error, ErrorKind};

/// Résultat normalisé et expurgé d'une erreur `revx_client::Error`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RedactedError {
    pub kind: ErrorKind,
    pub kind_label: &'static str,
    pub http_status: Option<u16>,
    pub retry_after_ms: Option<u64>,
    pub message_redacted: String,
}

/// Retourne l'étiquette canonique d'un `ErrorKind` pour les événements NDJSON.
#[inline]
pub const fn error_kind_label(kind: ErrorKind) -> &'static str {
    match kind {
        ErrorKind::Fatal => "Fatal",
        ErrorKind::RateLimited => "RateLimited",
        ErrorKind::Transient => "Transient",
        ErrorKind::AmbiguousExecution => "AmbiguousExecution",
        ErrorKind::OrderRejected => "OrderRejected",
        ErrorKind::InvalidRequest => "InvalidRequest",
    }
}

/// Filtre défensif garantissant qu'aucun chemin disque, clé, en-tête ou URL n'est jamais écrit sur disque (`REQ-OBS-008`, `REQ-OBS-009`, `REQ-TEL-005`).
pub fn sanitize_redacted_message(candidate: &str) -> String {
    let lower = candidate.to_ascii_lowercase();
    let forbidden = candidate.is_empty()
        || candidate.contains(['/', '\\', ':', ' ', '\t', '\n', '\r'])
        || lower.contains(".env")
        || lower.contains(".pem")
        || lower.contains(".key")
        || lower.contains("revx_")
        || lower.contains("bearer")
        || lower.contains("http://")
        || lower.contains("https://");
    if forbidden {
        "redacted".to_string()
    } else {
        candidate.to_string()
    }
}

/// Transforme une `revx_client::Error` en représentation strictement expurgée (`REQ-OBS-009`, `REQ-TEL-005`).
/// Ne formate jamais `SigningKeyIo`, `EnvFile`, `Io`, `Request` URL/en-têtes ni `body_snippet` brut.
pub fn redact_error(err: &Error) -> RedactedError {
    let kind = err.classify();
    let kind_label = error_kind_label(kind);
    let http_status = err.status_code();
    let retry_after_ms = err
        .retry_after()
        .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX));

    let raw_label = match err {
        Error::RateLimited { .. } | Error::Api { status: 429, .. } => "rate_limited".to_string(),
        Error::Api { status, .. } => format!("http_error_{status}"),
        Error::Request(req_err) => {
            if req_err.is_builder() {
                "fatal_auth_or_config".to_string()
            } else if req_err.is_timeout() {
                "network_timeout".to_string()
            } else if req_err.is_connect() {
                "network_connect".to_string()
            } else if req_err.is_body() {
                "network_body".to_string()
            } else if req_err.is_decode() {
                "network_decode".to_string()
            } else {
                "network_request".to_string()
            }
        }
        Error::JsonDeserialize { .. } => "json_decode".to_string(),
        Error::Json(_) | Error::InvalidRequest(_) => "invalid_request".to_string(),
        Error::Io(_)
        | Error::SigningKeyIo { .. }
        | Error::Url(_)
        | Error::InvalidApiKey(_)
        | Error::InvalidSigningKey(_)
        | Error::MissingEnvVar(_)
        | Error::EnvFile(_)
        | Error::InvalidBaseUrl
        | Error::Clock => "fatal_auth_or_config".to_string(),
    };

    RedactedError {
        kind,
        kind_label,
        http_status,
        retry_after_ms,
        message_redacted: sanitize_redacted_message(&raw_label),
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::*;

    #[test]
    fn redacts_paths_keys_and_bodies_completely() {
        let env_err = Error::EnvFile("/home/secret/bots/bot1/.env: permission denied".to_string());
        let r1 = redact_error(&env_err);
        assert_eq!(r1.kind, ErrorKind::Fatal);
        assert_eq!(r1.kind_label, "Fatal");
        assert_eq!(r1.http_status, None);
        assert_eq!(r1.message_redacted, "fatal_auth_or_config");
        assert!(!r1.message_redacted.contains(".env"));
        assert!(!r1.message_redacted.contains('/'));

        let key_err = Error::SigningKeyIo {
            path: PathBuf::from("/var/secrets/ed25519.pem"),
            source: std::io::Error::new(std::io::ErrorKind::NotFound, "no such file"),
        };
        let r2 = redact_error(&key_err);
        assert_eq!(r2.kind, ErrorKind::Fatal);
        assert_eq!(r2.message_redacted, "fatal_auth_or_config");
        assert!(!r2.message_redacted.contains(".pem"));

        let rl_err = Error::RateLimited {
            body: "REVX_API_KEY leak /secret.key".to_string(),
            retry_after_ms: Some(125),
            retry_after_raw: Some("125".to_string()),
        };
        let r3 = redact_error(&rl_err);
        assert_eq!(r3.kind, ErrorKind::RateLimited);
        assert_eq!(r3.http_status, Some(429));
        assert_eq!(r3.retry_after_ms, Some(125));
        assert_eq!(r3.message_redacted, "rate_limited");

        let api_err = Error::Api {
            status: 504,
            body: "upstream /internal/path Bearer abc".to_string(),
        };
        let r4 = redact_error(&api_err);
        assert_eq!(r4.kind, ErrorKind::AmbiguousExecution);
        assert_eq!(r4.http_status, Some(504));
        assert_eq!(r4.message_redacted, "http_error_504");
    }

    #[test]
    fn sanitizer_blocks_forbidden_patterns() {
        assert_eq!(sanitize_redacted_message(""), "redacted");
        assert_eq!(sanitize_redacted_message("/path/to/.env"), "redacted");
        assert_eq!(sanitize_redacted_message("file.pem"), "redacted");
        assert_eq!(sanitize_redacted_message("key.key"), "redacted");
        assert_eq!(sanitize_redacted_message("Bearer xyz"), "redacted");
        assert_eq!(sanitize_redacted_message("REVX_API_KEY"), "redacted");
        assert_eq!(
            sanitize_redacted_message("https://example.invalid"),
            "redacted"
        );
        assert_eq!(
            sanitize_redacted_message("pagination_truncated"),
            "pagination_truncated"
        );
    }

    #[test]
    fn error_kind_label_covers_all_variants() {
        assert_eq!(error_kind_label(ErrorKind::Fatal), "Fatal");
        assert_eq!(error_kind_label(ErrorKind::RateLimited), "RateLimited");
        assert_eq!(error_kind_label(ErrorKind::Transient), "Transient");
        assert_eq!(
            error_kind_label(ErrorKind::AmbiguousExecution),
            "AmbiguousExecution"
        );
        assert_eq!(error_kind_label(ErrorKind::OrderRejected), "OrderRejected");
        assert_eq!(
            error_kind_label(ErrorKind::InvalidRequest),
            "InvalidRequest"
        );
    }
}
