//! Ré-export compatible de `support::redact` (`REQ-OBS-008`, `REQ-OBS-009`, `REQ-TEL-005`).

pub use support::redact::*;

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use revx_client::{Error, ErrorKind};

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
        assert_eq!(sanitize_redacted_message("/path/to/.env"), "redacted");
        assert_eq!(sanitize_redacted_message("file.pem"), "redacted");
        assert_eq!(sanitize_redacted_message("key.key"), "redacted");
        assert_eq!(sanitize_redacted_message("Bearer xyz"), "redacted");
        assert_eq!(sanitize_redacted_message("REVX_API_KEY"), "redacted");
        assert_eq!(
            sanitize_redacted_message("pagination_truncated"),
            "pagination_truncated"
        );
    }
}
