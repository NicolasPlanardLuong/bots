//! Chargeur `.env` strict unique & identité persistante `sub_account_id` (`sa_<32 hex>`).
//!
//! Conforme à `REQ-EXE-002`, `REQ-OPS2-006`, `REQ-TEL-005` et `ARCHITECTURE_PHASE2.md` §2.1.
//! Neutralise intégralement le repli `std::env::var` de `revx_client::Client::from_env_file_with_config`
//! (`client.rs:219-222`) et ne journalise jamais ni clé API, ni chemin `.env`/`.pem`, ni hash brut.

use std::fmt::{self, Write as _};
use std::path::{Path, PathBuf};

use engine_core::is_valid_sub_account_id;
use reqwest::header::HeaderValue;
use revx_client::{Client, ClientConfig};
use sha2::{Digest, Sha512};
use url::Url;

/// URL REST par défaut (`crates/revx-client/src/client.rs:24`), utilisée uniquement si `REVX_BASE_URL` est absent du `.env`.
pub const DEFAULT_BASE_URL: &str = "https://revx.revolut.com/api/";

/// Séparateur de domaine fixe utilisé pour dériver `sub_account_id` (avec octet nul terminal).
pub const SUB_ACCOUNT_DOMAIN_SEP: &[u8] = b"revx-trading-bot:subaccount:v1\0";

/// Identifiant persistant non-secret d'un sub-account : `"sa_"` + 32 chiffres hexadécimaux minuscules.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SubAccountId(String);

impl SubAccountId {
    /// Dérive `sa_<32 hex>` depuis les 128 bits de tête de `SHA-512(SUB_ACCOUNT_DOMAIN_SEP || api_key.trim())`.
    pub fn derive_from_api_key(api_key: &str) -> Self {
        let mut hasher = Sha512::new();
        hasher.update(SUB_ACCOUNT_DOMAIN_SEP);
        hasher.update(api_key.trim().as_bytes());
        let digest = hasher.finalize();

        let mut out = String::with_capacity(35);
        out.push_str("sa_");
        if let Some(prefix) = digest.get(..16) {
            for byte in prefix {
                let _ = write!(&mut out, "{byte:02x}");
            }
        }
        Self(out)
    }

    /// Valide et encapsule une chaîne existante au format strict `sa_<32 hex minuscules>`.
    pub fn parse(raw: &str) -> Result<Self, EnvLoadError> {
        if !is_valid_sub_account_id(raw) {
            return Err(EnvLoadError::InvalidSubAccountId);
        }
        Ok(Self(raw.to_string()))
    }

    #[inline]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    #[inline]
    pub fn into_inner(self) -> String {
        self.0
    }
}

impl fmt::Debug for SubAccountId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl fmt::Display for SubAccountId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Erreurs strictes du chargeur `.env` (messages expurgés : aucun secret, chemin ni valeur brute).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EnvLoadError {
    EnvFileReadFailed,
    MissingOrEmptyVar(&'static str),
    EmptyBaseUrl,
    InvalidBaseUrl,
    InvalidApiKey,
    InvalidSubAccountId,
}

impl fmt::Display for EnvLoadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EnvFileReadFailed => f.write_str("failed to read or parse env file"),
            Self::MissingOrEmptyVar(key) => {
                write!(f, "required env variable '{key}' is missing or empty")
            }
            Self::EmptyBaseUrl => f.write_str("REVX_BASE_URL is present in env file but empty"),
            Self::InvalidBaseUrl => f.write_str(
                "REVX_BASE_URL must be an absolute HTTP(S) URL without userinfo, query or fragment",
            ),
            Self::InvalidApiKey => f.write_str("REVX_API_KEY contains invalid HTTP header bytes"),
            Self::InvalidSubAccountId => {
                f.write_str("invalid sub_account_id format (expected sa_<32 lowercase hex>)")
            }
        }
    }
}

impl std::error::Error for EnvLoadError {}

/// Source unique d'identifiants par sub-account alimentant `Client::from_pem_file_with_config`
/// et `RawPrivateTradesAdapter` sans split-brain possible (`REQ-OPS2-006`).
pub struct SubAccountCredentials {
    api_key: String,
    resolved_key_path: PathBuf,
    base_url: String,
    sub_account_id: SubAccountId,
}

impl fmt::Debug for SubAccountCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SubAccountCredentials")
            .field("api_key", &"<redacted>")
            .field("resolved_key_path", &"<redacted>")
            .field("base_url", &self.base_url)
            .field("sub_account_id", &self.sub_account_id)
            .finish()
    }
}

impl SubAccountCredentials {
    #[inline]
    pub fn sub_account_id(&self) -> &SubAccountId {
        &self.sub_account_id
    }

    #[inline]
    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    #[inline]
    pub(crate) fn api_key(&self) -> &str {
        &self.api_key
    }

    #[inline]
    pub(crate) fn resolved_key_path(&self) -> &Path {
        &self.resolved_key_path
    }

    /// Construit un `revx_client::Client` exclusivement via `Client::from_pem_file_with_config`
    /// (zéro appel à `Client::from_env_file_with_config`).
    pub fn build_revx_client(&self, cfg: ClientConfig) -> Result<Client, revx_client::Error> {
        Client::from_pem_file_with_config(
            &self.api_key,
            &self.resolved_key_path,
            &self.base_url,
            cfg,
        )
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

pub(crate) fn validate_and_normalize_base_url(raw: &str) -> Result<String, EnvLoadError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(EnvLoadError::EmptyBaseUrl);
    }
    let mut url = Url::parse(trimmed).map_err(|_| EnvLoadError::InvalidBaseUrl)?;
    let has_raw_userinfo = trimmed
        .split_once("://")
        .and_then(|(_, rest)| rest.split(['/', '\\', '?', '#']).next())
        .is_some_and(|authority| authority.contains('@'));
    if !matches!(url.scheme(), "http" | "https")
        || url.host_str().is_none()
        || has_raw_userinfo
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || url.cannot_be_a_base()
    {
        return Err(EnvLoadError::InvalidBaseUrl);
    }
    if !url.path().ends_with('/') {
        let normalized = format!("{}/", url.path());
        url.set_path(&normalized);
    }
    Ok(url.into())
}

/// Charge strictement `REVX_API_KEY`, `SIGNING_KEY_PATH` et `REVX_BASE_URL` (optionnelle si absente)
/// exclusivement depuis `env_path` via `dotenvy::from_path_iter`.
///
/// - Zéro repli `std::env::var` sur `REVX_API_KEY`, `SIGNING_KEY_PATH` ou `REVX_BASE_URL`.
/// - Zéro `std::env::set_var` / `remove_var`.
/// - `REVX_BASE_URL=` présent mais vide est explicitement rejeté (`EnvLoadError::EmptyBaseUrl`).
/// - Expansion `~/` via `std::env::var_os("HOME")` (lecture non-secrète), puis résolution relative
///   par rapport au dossier parent de `env_path`.
pub fn load_strict_env(env_path: &Path) -> Result<SubAccountCredentials, EnvLoadError> {
    let iter = dotenvy::from_path_iter(env_path).map_err(|_| EnvLoadError::EnvFileReadFailed)?;

    let mut api_key_raw: Option<String> = None;
    let mut signing_key_path_raw: Option<String> = None;
    let mut base_url_raw: Option<String> = None;

    for item in iter {
        let (key, val) = item.map_err(|_| EnvLoadError::EnvFileReadFailed)?;
        match key.as_str() {
            "REVX_API_KEY" => api_key_raw = Some(val),
            "SIGNING_KEY_PATH" => signing_key_path_raw = Some(val),
            "REVX_BASE_URL" => base_url_raw = Some(val),
            _ => {}
        }
    }

    let api_key = api_key_raw
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .ok_or(EnvLoadError::MissingOrEmptyVar("REVX_API_KEY"))?;
    if HeaderValue::from_str(&api_key).is_err() {
        return Err(EnvLoadError::InvalidApiKey);
    }

    let raw_key_path = signing_key_path_raw
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .ok_or(EnvLoadError::MissingOrEmptyVar("SIGNING_KEY_PATH"))?;

    let base_url = match base_url_raw {
        None => DEFAULT_BASE_URL.to_string(),
        Some(raw) => validate_and_normalize_base_url(&raw)?,
    };

    let resolved_key_path = resolve_key_path(&raw_key_path, env_path.parent());
    let sub_account_id = SubAccountId::derive_from_api_key(&api_key);

    Ok(SubAccountCredentials {
        api_key,
        resolved_key_path,
        base_url,
        sub_account_id,
    })
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::sync::atomic::{AtomicU64, Ordering};

    use ed25519_dalek::{SigningKey, pkcs8::EncodePrivateKey};

    use super::*;

    static NEXT_TMP_ID: AtomicU64 = AtomicU64::new(1);

    struct TempDir {
        path: PathBuf,
    }

    impl TempDir {
        fn new(label: &str) -> Self {
            let id = NEXT_TMP_ID.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "engine_env_loader_{label}_{}_{}",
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

    fn write_test_pem(path: &Path) {
        let sk = SigningKey::from_bytes(&[9u8; 32]);
        let pem = sk.to_pkcs8_pem(Default::default()).unwrap();
        fs::write(path, pem.as_bytes()).unwrap();
    }

    #[test]
    fn loads_valid_env_derives_domain_separated_sub_account_id_and_redacts_debug() {
        let tmp = TempDir::new("valid");
        let key_path = tmp.path.join("keys").join("signer.pem");
        fs::create_dir_all(key_path.parent().unwrap()).unwrap();
        write_test_pem(&key_path);

        let env_path = tmp.path.join("sub.env");
        fs::write(
            &env_path,
            "REVX_API_KEY=  my-secret-api-key-01  \nSIGNING_KEY_PATH=keys/signer.pem\n",
        )
        .unwrap();

        let creds = load_strict_env(&env_path).unwrap();
        assert_eq!(creds.base_url(), DEFAULT_BASE_URL);
        assert_eq!(creds.resolved_key_path(), key_path);

        let sa = creds.sub_account_id().as_str();
        assert!(is_valid_sub_account_id(sa));
        assert!(sa.starts_with("sa_"));
        assert_eq!(sa.len(), 35);

        // Deterministic & trimmed-equivalent.
        let env_path_2 = tmp.path.join("sub2.env");
        fs::write(
            &env_path_2,
            "REVX_API_KEY=my-secret-api-key-01\nSIGNING_KEY_PATH=keys/signer.pem\n",
        )
        .unwrap();
        let creds_2 = load_strict_env(&env_path_2).unwrap();
        assert_eq!(creds.sub_account_id(), creds_2.sub_account_id());

        // Must differ from raw unseparated SHA-512 prefix.
        let mut raw_hasher = Sha512::new();
        raw_hasher.update(b"my-secret-api-key-01");
        let raw_digest = raw_hasher.finalize();
        let mut raw_hex = String::from("sa_");
        for b in &raw_digest[..16] {
            let _ = write!(&mut raw_hex, "{b:02x}");
        }
        assert_ne!(sa, raw_hex);

        // Debug MUST redact api_key and resolved_key_path.
        let dbg_out = format!("{creds:?}");
        assert!(dbg_out.contains("<redacted>"));
        assert!(!dbg_out.contains("my-secret-api-key-01"));
        assert!(!dbg_out.contains("signer.pem"));
        assert!(dbg_out.contains(sa));

        // Client construction goes through Client::from_pem_file_with_config cleanly.
        let client = creds.build_revx_client(ClientConfig::default());
        assert!(client.is_ok());
    }

    #[test]
    fn rejects_empty_base_url_invalid_urls_and_missing_required_vars() {
        let tmp = TempDir::new("reject");
        let env_empty_base = tmp.path.join("empty_base.env");
        fs::write(
            &env_empty_base,
            "REVX_API_KEY=abc\nSIGNING_KEY_PATH=k.pem\nREVX_BASE_URL=   \n",
        )
        .unwrap();
        assert_eq!(
            load_strict_env(&env_empty_base).unwrap_err(),
            EnvLoadError::EmptyBaseUrl
        );

        let env_missing_key = tmp.path.join("missing_key.env");
        fs::write(&env_missing_key, "SIGNING_KEY_PATH=k.pem\n").unwrap();
        assert_eq!(
            load_strict_env(&env_missing_key).unwrap_err(),
            EnvLoadError::MissingOrEmptyVar("REVX_API_KEY")
        );

        let env_missing_path = tmp.path.join("missing_path.env");
        fs::write(&env_missing_path, "REVX_API_KEY=abc\n").unwrap();
        assert_eq!(
            load_strict_env(&env_missing_path).unwrap_err(),
            EnvLoadError::MissingOrEmptyVar("SIGNING_KEY_PATH")
        );

        let env_blank_key = tmp.path.join("blank_key.env");
        fs::write(&env_blank_key, "REVX_API_KEY=  \nSIGNING_KEY_PATH=k.pem\n").unwrap();
        assert_eq!(
            load_strict_env(&env_blank_key).unwrap_err(),
            EnvLoadError::MissingOrEmptyVar("REVX_API_KEY")
        );

        for bad_url in [
            "ftp://example.invalid/api/",
            "https://example.invalid/api/?foo=bar",
            "https://example.invalid/api/#frag",
            "https://alice:s3cr3t@example.invalid/api/",
            "https://alice@example.invalid/api/",
            "https://:s3cr3t@example.invalid/api/",
            "https://:@example.invalid/api/",
            "not-a-url",
            "mailto:alice@example.invalid",
        ] {
            let env_bad = tmp.path.join("bad_url.env");
            fs::write(
                &env_bad,
                format!("REVX_API_KEY=abc\nSIGNING_KEY_PATH=k.pem\nREVX_BASE_URL={bad_url}\n"),
            )
            .unwrap();
            let err = load_strict_env(&env_bad).unwrap_err();
            assert_eq!(
                err,
                EnvLoadError::InvalidBaseUrl,
                "expected InvalidBaseUrl for {bad_url}"
            );
            assert!(!err.to_string().contains("alice"));
            assert!(!err.to_string().contains("s3cr3t"));
        }

        // Absent file fails with redacted error message (no path leaked).
        let absent = tmp.path.join("does_not_exist_secret.env");
        let err = load_strict_env(&absent).unwrap_err();
        assert_eq!(err, EnvLoadError::EnvFileReadFailed);
        assert!(!err.to_string().contains("does_not_exist_secret.env"));
    }

    #[test]
    fn normalizes_base_url_trailing_slash_and_expands_tilde_via_home() {
        let tmp = TempDir::new("normalize");
        let env_path = tmp.path.join("norm.env");
        fs::write(
            &env_path,
            "REVX_API_KEY=abc\nSIGNING_KEY_PATH=~/nested/signer.pem\nREVX_BASE_URL=http://127.0.0.1:8080/api\n",
        )
        .unwrap();

        let creds = load_strict_env(&env_path).unwrap();
        assert_eq!(creds.base_url(), "http://127.0.0.1:8080/api/");

        // Mirror client.rs:575-579 HOME expansion without mutating process env.
        if let Some(home) = std::env::var_os("HOME") {
            let expected = PathBuf::from(home).join("nested/signer.pem");
            assert_eq!(creds.resolved_key_path(), expected);
        }
    }

    #[test]
    fn never_falls_back_to_process_env_vars_in_source() {
        // Structural check verifying load_strict_env never calls std::env::var / set_var / remove_var
        // or Client::from_env_file_with_config.
        let src = include_str!("env_loader.rs");
        let prod_code: String = src
            .split("#[cfg(test)]")
            .next()
            .unwrap_or(src)
            .lines()
            .filter(|line| !line.trim_start().starts_with("//"))
            .collect::<Vec<_>>()
            .join("\n");
        assert!(!prod_code.contains("env::var("));
        assert!(!prod_code.contains("env::set_var"));
        assert!(!prod_code.contains("env::remove_var"));
        assert!(!prod_code.contains("from_env_file_with_config"));
        assert!(!prod_code.contains("from_env_file("));
        assert!(prod_code.contains("var_os(\"HOME\")"));
    }
}
