# `ARCHITECTURE_PHASE2.md` — Architecture exécutable Phase 2 : Moteur Maker-Only & Bouclier Asymétrique (`trading_bot`)

- **Statut :** Architecture exécutable Phase 2 (alignée à 100 % sur [`SPEC_PHASE2.md`](SPEC_PHASE2.md) v11 verrouillée dans `5696f01`, `58/58 REQ-*`, `30/30` invariants `§8.3`, résolution des 4 nits de contre-revue v11)
- **Date :** `2026-12-24`
- **Cible d'exécution :** `titan` (`riscv64gc` sans RVV), `rustc 1.100.1`, workspace Rust `edition = "2024"`, `resolver = "3"`, `#![forbid(unsafe_code)]`, `[lints] workspace = true`
- **Références normatives :** [`SPEC_PHASE2.md`](SPEC_PHASE2.md), [`ARCHITECTURE.md`](ARCHITECTURE.md), [`SPEC.md`](SPEC.md), [`AGENTS.md`](AGENTS.md), [`docs/revx-client.md`](docs/revx-client.md), [`docs/STATE.md`](docs/STATE.md)
- **Note de contexte (non normative) :** la calibration initiale des défauts de `SPEC_PHASE2.md` §8 s'appuie sur la session continue 24 h `20261217T215557.116Z-p46899-n1` (`4` paires d'une même devise `quote`, `1 751 972` lignes NDJSON, `0` HTTP `429`, `0` saut NTP). Aucun symbole de trading, aucune devise ni aucun rôle leader/suiveur n'est codé en dur dans les types, modules, valeurs par défaut ou règles métier.

---

## 1. DAG du workspace & manifestes exacts (`0` dépendance externe ajoutée à `Cargo.lock`)

### 1.1 Graphe acyclique cible (7 crates, zéro cycle, zéro dépendance vers le binaire `observer`)

```text
                ┌──────────────────────────────────────────┐
                │          crates/domain (0.1.0)           │
                │  default = [] (pur std, 0 dép. externe)  │
                │  + pub fn FixedDecimal::cmp_mul (U256)   │
                │  U256 reste pub(crate) ; SCHEMA_VER = 1  │
                └─────▲──────────▲──────────▲──────────▲───┘
                      │ (serde)  │ (std)    │ (serde)  │ (serde)
      ┌───────────────┴──┐   ┌───┴────────┐ │   ┌──────┴──────────────┐
      │ crates/          │   │ crates/    │ │   │ crates/engine-core  │
      │ diagnostics      │   │ support    │ │   │   (0.1.0, lib pure) │
      │ (0.1.0, bin)     │   │ (0.1.0,lib)│ │   │ stratégie/rôles/    │
      │ [Phase 1 intact] │   │ redact,    │ │   │ risque/SM/exec_rec  │
      └──────────────────┘   │ disk,      │ │   │ ZERO revx-client,   │
                             │ pairs_pars,│ │   │ ZERO tokio/réseau   │
                             │ time       │ │   └──────────▲──────────┘
                             └──▲──────▲──┘ │              │
                                │      │    │              │
                     ┌──────────┴┐     └────┼──────────────┼─────────┐
                     │ crates/   │          │              │         │
                     │ observer  │          │    ┌─────────┴──────┐  │
                     │ (0.1.0,   │          │    │ crates/engine  │  │
                     │  bin)     │          └───►│  (0.1.0, bin)  │◄─┘
                     └─────┬─────┘               │ runtime Tokio, │
                           │                     │ .env strict,   │
                           │                     │ WAL/.exec.lock,│
                           ▼                     │ OrderSink,     │
                ┌─────────────────────┐          │ RawPrivTrades  │
                │ crates/revx-client  │◄─────────┴────────────────┘
                │   (0.1.0) [GELÉ]    │  (et support -> revx-client
                └─────────────────────┘   pour Error / ErrorKind)
```

- **Acyclicité stricte :**
  - Feuilles sans dépendance interne : `domain` (`default = []`) et `revx-client` (`[GELÉ]`).
  - Niveau 1 :
    - `diagnostics` → `domain (serde)` (strictement isolée : zéro `support`, zéro `revx-client`, zéro réseau).
    - `support` → `domain` (sans `serde`), `revx-client` (types `Error`/`ErrorKind` uniquement, zéro I/O HTTP), `serde_json`.
    - `engine-core` → `domain (serde)`, `serde`, `serde_json` (**zéro `revx-client`, zéro `tokio`, zéro `reqwest`, zéro I/O réseau** ; 100 % testable de façon synchrone et déterministe en mémoire).
  - Niveau 2 :
    - `observer` → `domain (serde)`, `revx-client`, `support` (+ dépendances existantes inchangées ; ré-exporte `redact`, `disk`, `pairs_parser` pour préserver ses tests).
    - `engine` → `domain (serde)`, `revx-client`, `support`, `engine-core` (zéro dépendance vers `observer`).
- **Frontières gelées :** `crates/revx-client/` et `docs/revx-client.md` restent strictement intacts (`just check-frozen`).
- **Invariant `Cargo.lock` :** `Cargo.lock` compte `204` paquets verrouillés dans `5696f01`. L'ajout des `3` membres locaux (`support`, `engine-core`, `engine`) porte le total à `207` entrées de `Cargo.lock` avec **`0` nouvelle crate externe** et conformité intégrale à [`deny.toml`](deny.toml) (`Apache-2.0`, `BSD-3-Clause`, `CDLA-Permissive-2.0`, `ISC`, `MIT`, `Unicode-3.0`, source `crates.io-index` uniquement).

### 1.2 Évolution minimale de `crates/domain` (aucune modification de `Cargo.toml`)

- **Contrainte absolue :** `default = []` (`cargo tree -p domain --no-default-features --edges normal` = `domain v0.1.0` seul), zéro `from_f64` / `From<f64>` / `TryFrom<f64>` (`REQ-DOM-007`), `U256` maintenu `pub(crate)` (`crates/domain/src/u256.rs:9`), et les `7` variantes `ObservationRecord` + `SCHEMA_VERSION = 1` de [`crates/domain/src/record.rs`](crates/domain/src/record.rs) strictement intactes.
- **Unique ajout public dans `crates/domain/src/decimal.rs` (`REQ-RSK-010`) :** comparaison exacte produit en `U256` sans matérialiser `self * rhs` en `FixedDecimal` (évitant tout `ScaleOverflow` au-delà de l'échelle `28` et tout `checked_div` arrondissant à `0`).
  ```rust
  /// Compare exactement `self * rhs` à `target` via `U256` sans matérialiser le produit en `FixedDecimal`.
  /// Évite `ScaleOverflow` lorsque `self.scale() + rhs.scale() > MAX_DECIMAL_SCALE`.
  /// Retourne `Err(DomainError::Overflow)` si le réalignement de `target` dépasse 256 bits (repli fail-closed côté appelant).
  pub fn cmp_mul(self, rhs: Self, target: Self) -> Result<Ordering, DomainError> {
      if self.is_zero() || rhs.is_zero() {
          return Ok(Self::ZERO.cmp(&target));
      }
      if target.is_zero() {
          return Ok(Ordering::Greater);
      }
      let prod = U256::mul_u128(self.mantissa, rhs.mantissa); // ne déborde jamais (< 2^256)
      let prod_scale = u32::from(self.scale) + u32::from(rhs.scale); // 0..=56
      let target_val = U256::from_u128(target.mantissa);
      let target_scale = u32::from(target.scale); // 0..=28

      if target_scale > prod_scale {
          // Si prod > target_val, alors prod * 10^diff > target_val (diff >= 1).
          if prod > target_val {
              return Ok(Ordering::Greater);
          }
          // Ici prod <= target_val < 2^128 et diff <= 28 => prod * 10^diff < 2^222 < 2^256.
          let pow = U256::pow10(target_scale - prod_scale)?;
          let scaled_prod = prod.checked_mul_u256(pow)?;
          Ok(scaled_prod.cmp(&target_val))
      } else {
          let diff = prod_scale - target_scale; // 0..=56 (<= 77, U256::pow10 ne déborde pas)
          let pow = U256::pow10(diff)?;
          let scaled_target = target_val.checked_mul_u256(pow)?;
          Ok(prod.cmp(&scaled_target))
      }
  }
  ```
- **Usage fail-closed dans `REQ-RSK-010` :**
  - `drift_base` : `abs_drift_base.cmp_mul(mid, tol_quote).is_ok_and(Ordering::is_le)` (`Err(Overflow)` ⇒ `false`, tolérance considérée dépassée).
  - `drift_quote` : `tol_base_i.cmp_mul(mid_i, abs_drift_quote).is_ok_and(Ordering::is_ge)` (`Err(Overflow)` ⇒ `false`, terme `i` non satisfait).
- **Hébergement de `SignedDecimal` :** placé dans `crates/engine-core/src/signed_decimal.rs` (wrapper `{ magnitude: FixedDecimal, negative: bool }` avec normalisation canonique `-0 == +0`) afin de garder la modification de `crates/domain` strictement minimale et d'éviter tout impact sur Phase 1 (`observer` / `diagnostics`).

### 1.3 Extraction partagée dans `crates/support` (zéro duplication, zéro dépendance vers `observer`)

| Module `crates/support/src/` | Origine / rôle exact | Symboles publics exportés |
| :--- | :--- | :--- |
| `lib.rs` | `#![forbid(unsafe_code)]`, ré-exports | `disk`, `pairs_parser`, `redact`, `time` |
| `redact.rs` | Extrait à l'identique de [`crates/observer/src/redact.rs`](crates/observer/src/redact.rs) (`REQ-TEL-005`) | `RedactedError`, `error_kind_label`, `sanitize_redacted_message`, `redact_error` |
| `disk.rs` | Extrait à l'identique de [`crates/observer/src/disk.rs`](crates/observer/src/disk.rs) (`REQ-TEL-006`) | `DiskCheckError`, `ensure_out_dir_and_check_free_space`, `parse_df_pk_available_mib` |
| `pairs_parser.rs` | Extrait de [`crates/observer/src/pairs_parser.rs`](crates/observer/src/pairs_parser.rs) (4 layouts JSON, `Number::to_string()`, expansion scientifique bornée, `price_step_fallback`) | `PairsParseError`, `extract_venue_ts_ms`, `parse_pair_rules`, `expand_json_number_scientific` |
| `time.rs` | Helpers purs `std` extraits de [`crates/observer/src/writer.rs`](crates/observer/src/writer.rs) | `ClockOrigin`, `current_epoch_ms`, `utc_components`, `utc_hour_bucket` |

> **Migration non destructive de `observer` (Lot 4A) :** `crates/observer/src/{redact,disk,pairs_parser}.rs` deviennent de simples `pub use support::{redact, disk, pairs_parser}::*;`, et `observer/src/writer.rs` réutilise `support::time`. Les `27` tests existants d'`observer` restent passants sans modification sémantique.

### 1.4 Manifestes `Cargo.toml` exacts (versions verrouillées dans `Cargo.lock`)

1. **`crates/support/Cargo.toml`**
   ```toml
   [package]
   name = "support"
   version = "0.1.0"
   edition.workspace = true
   license = "MIT"

   [dependencies]
   domain = { path = "../domain" }
   revx-client = { path = "../revx-client" }
   serde_json = "1.0.157"

   [lints]
   workspace = true
   ```
2. **`crates/observer/Cargo.toml` (delta minimal Lot 4A)** : ajout de `support = { path = "../support" }` sous `[dependencies]` ; toutes les autres lignes restent inchangées.
3. **`crates/engine-core/Cargo.toml`** *(pur, zéro réseau, zéro `revx-client`, zéro `tokio`)*
   ```toml
   [package]
   name = "engine-core"
   version = "0.1.0"
   edition.workspace = true
   license = "MIT"

   [dependencies]
   domain = { path = "../domain", features = ["serde"] }
   serde = { version = "1.0.230", features = ["derive"] }
   serde_json = "1.0.157"

   [lints]
   workspace = true
   ```
4. **`crates/engine/Cargo.toml`** *(binaire unique multi-sub-account `--replay | --dry-run | --live-micro`)*
   ```toml
   [package]
   name = "engine"
   version = "0.1.0"
   edition.workspace = true
   license = "MIT"

   [dependencies]
   base64 = "0.23.1"
   domain = { path = "../domain", features = ["serde"] }
   dotenvy = "0.15.7"
   ed25519-dalek = { version = "3.0.0", features = ["pkcs8", "pem"] }
   engine-core = { path = "../engine-core" }
   reqwest = { version = "0.13.5", default-features = false, features = ["json", "rustls"] }
   revx-client = { path = "../revx-client" }
   serde = { version = "1.0.230", features = ["derive"] }
   serde_json = "1.0.157"
   sha2 = "0.11.3"
   support = { path = "../support" }
   tokio = { version = "1.54.2", features = ["macros", "rt-multi-thread", "sync", "time", "signal"] }
   url = "2.5.9"

   [dev-dependencies]
   wiremock = "0.6.5"

   [lints]
   workspace = true
   ```
- **Vérifications `Cargo.lock` relevées factuellement :** `tokio 1.54.2`, `serde 1.0.230`, `serde_json 1.0.157`, `reqwest 0.13.5` (`default-features = false`, `features = ["json", "rustls"]`), `base64 0.23.1` (**épinglé à `0.23.1` parmi `0.22.1` et `0.23.1` présents dans `Cargo.lock`**, aligné sur `crates/revx-client/Cargo.toml:7`), `dotenvy 0.15.7`, `ed25519-dalek 3.0.0` (`features = ["pkcs8", "pem"]`), `sha2 0.11.3` (transitif d'`ed25519-dalek 3.0.0`, dépendant uniquement de `cfg-if`, `cpufeatures`, `digest 0.11.3`), `url 2.5.9`, dev-dep `wiremock 0.6.5`.
- **Aucune crate `hex`, `clap`, `lexopt`, `chrono`, `thiserror`, `tracing` ni `tokio/fs` n'est utilisée :** encodage hexadécimal 16 octets via `write!(&mut out, "{b:02x}")`, parseur CLI manuel `std::env::args()`, verrou `.exec.lock` via `std::fs::File::try_lock()`, `ClientOrderId::new()` réexporté par `revx-client`, erreurs `Display + std::error::Error` manuelles. Au Lot 4D, exécuter `cargo tree -e features -i sha2` sur `titan` pour confirmer qu'aucune feature non verrouillée de `sha2` n'est activée.

### 1.5 Arborescence cible des nouvelles crates

```text
crates/support/src/
├── lib.rs             //! #![forbid(unsafe_code)]
├── redact.rs          //! redact_error, sanitize_redacted_message, error_kind_label
├── disk.rs            //! ensure_out_dir_and_check_free_space, parse_df_pk_available_mib
├── pairs_parser.rs    //! 4 layouts JSON pairs(), Number exact, price_step_fallback
└── time.rs            //! ClockOrigin, current_epoch_ms, utc_components, utc_hour_bucket

crates/engine-core/src/
├── lib.rs             //! #![forbid(unsafe_code)] ; exports synchrones purs
├── signed_decimal.rs  //! SignedDecimal exact sur FixedDecimal (WAP, PnL, drift)
├── config.rs          //! EngineConfig (#[serde(deny_unknown_fields)]), Mode, enums, 30/30 invariants §8.3
├── exec_record.rs     //! EXEC_SCHEMA_VERSION = 1, ExecutionRecordEnvelope, 12 variantes ExecutionRecord, LatchScope
├── ring.rs            //! FixedRing<T> préalloué sans doublement, LeadSample/MarkoutSample <= 24 B, assert budget RAM
├── clock.rs           //! Skew live (theta_h, MAD_h), uncalibrated, gardes finitude, t_venue_ms, saut NTP
├── leadlag.rs         //! Matrice W, HY décalé borné [-1,1], VR(60s), EWMA sigma_i, signal alpha_i
├── markout.rs         //! Proxy public & fills propres 1/5/15/60s, SE_block pondéré, cvar_05 / petit effectif
├── role_allocator.rs  //! RoleAllocator bi-échelle, hystérésis, sticky/non-sticky, RoleAssignmentSnapshot
├── pricing.rs         //! Pont offset_ppm: i64 (floor bid / ceil ask), quantification exacte, anti-croisement V1/V2
├── strategy.rs        //! AS/VR, demi-spread, bouclier asymétrique Palier 1/2 + bascule signe, anti-churn, post-fill
├── risk.rs            //! REQ-RSK-001..011 : WAP, exposition pire cas, reduce_only/dust, kill-switch, RTT, book, drift, réserves (a)-(d)
├── order_sm.rs        //! OrderState, slots (pair, side), PendingReplace -> Ambiguous, terminal_deadline_ms
├── reconcile.rs       //! Matrice complète REQ-EXE-005 (PendingPlace, PendingReplace 1..5, PendingCancel)
└── private_trades.rs  //! Curseurs séparés, table dédup unique (entry.ts = trade.tdt), dedup_evicted_below_ms, R1/R2, Exact, voies (i)/(ii)

crates/engine/
├── Cargo.toml
├── src/
│   ├── lib.rs               //! #![forbid(unsafe_code)] ; exports testables wiremock/replay
│   ├── main.rs              //! Orchestration modes --replay | --dry-run | --live-micro, codes sortie
│   ├── cli.rs               //! Parseur manuel std::env::args(), overrides --config, résolution stricte --ack-quarantine
│   ├── env_loader.rs        //! Chargeur .env strict unique (dotenvy::from_path_iter), sub_account_id sa_<32 hex>
│   ├── raw_private_trades.rs //! RawPrivateTradesAdapter (GET /1.0/trades/private/{symbol} seul), parse_retry_after_ms local
│   ├── sink.rs              //! Trait OrderSink (Live/DryRun/Replay) & MarketReadPort lecture seule
│   ├── wal.rs               //! .exec.lock (File::try_lock), session_id fixe, écrivain NDJSON, sync_data() découplé
│   ├── replay_scan.rs       //! Scan streaming BufReader <out_dir>/**/exec-*.ndjson, tri (session_id, filename, seq_id: u64), replay latchs
│   ├── bootstrap.rs         //! --bootstrap-dir streaming BufReader sur fenêtre arrière max(W_lead, W_markout)
│   ├── startup.rs           //! Séquence séquentielle stricte 1..7 (--live-micro), startup_orphan_policy
│   ├── actor.rs             //! SubAccountRuntime (Client cloné, cooldown 429 partagé, single-flight balances/private_trades)
│   └── runtime.rs           //! Graphe Tokio, ticker/watch, RoleAllocator hors chemin chaud, boucle décision, arrêt <= 10 s
└── tests/
    ├── wiremock_engine.rs   //! Scénarios mutateur/réconciliation/429/504/404/dry-run/Nit 4/arrêt propre
    ├── replay_determinism.rs //! Double --replay octet-déterministe + RAM budget
    └── live_probe_private_trades.rs //! #[ignore] sonde Gate D0b (noms/types champs seuls, zéro payload brut)
```

---

## 2. Frontières de sûreté, ports structurels & vérification `revx-client`

### 2.1 Chargeur `.env` strict unique & `sub_account_id` (`engine/src/env_loader.rs`, `REQ-EXE-002`, `REQ-OPS2-006`)

```rust
pub const DEFAULT_BASE_URL: &str = "https://revx.revolut.com/api/";
pub const SUB_ACCOUNT_DOMAIN_SEP: &[u8] = b"revx-trading-bot:subaccount:v1\0";

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SubAccountId(String); // invariant : "sa_" + 32 hex minuscules

pub struct SubAccountCredentials {
    api_key: String,            // Debug impl affiche "<redacted>"
    resolved_key_path: PathBuf, // Debug impl affiche "<redacted>"
    base_url: String,           // HTTP(S) absolue normalisée avec '/' final
    sub_account_id: SubAccountId,
}

pub fn load_strict_env(env_path: &Path) -> Result<SubAccountCredentials, EnvLoadError>;
```

- **Neutralisation totale de `client.rs:219-222` :** utilise `dotenvy::from_path_iter(env_path)` et **jamais** `Client::from_env_file_with_config` ni `std::env::var` sur `REVX_API_KEY`, `SIGNING_KEY_PATH` ou `REVX_BASE_URL` ni `std::env::set_var` / `remove_var`.
- **Règles de validation exactes :**
  1. `REVX_API_KEY` : présent et non vide après `.trim()`, sinon erreur fatale.
  2. `SIGNING_KEY_PATH` : présent et non vide après `.trim()`. Expansion `~/` via `std::env::var_os("HOME")` (lecture **non-secrète**, miroir de `crates/revx-client/src/client.rs:575-579`), puis résolution relative contre `env_path.parent()` (miroir de `client.rs:583-588`).
  3. `REVX_BASE_URL` : si la clé est **présente mais vide** après `.trim()` ⇒ **rejet explicite** ; si **absente** du `.env` ⇒ `DEFAULT_BASE_URL` (`client.rs:24`). Validation identique à `client.rs:114-124` (`http`/`https`, `query().is_none()`, `fragment().is_none()`, `!cannot_be_a_base()`, slash final `/`).
  4. **Dérivation `sub_account_id` :** `Sha512::new()` → `.update(SUB_ACCOUNT_DOMAIN_SEP)` → `.update(api_key.trim().as_bytes())` → `.finalize()` ; `16` premiers octets encodés en minuscules préfixés par `"sa_"` → `sa_<32 hex>` (`REQ-TEL-005`, `§8.3 (30)`). Ni `api_key` en clair ni hash brut non séparé par domaine ne sortent jamais du chargeur.
- **Source unique anti-split-brain :** le même `SubAccountCredentials` `(api_key, resolved_key_path, base_url)` alimente :
  1. `revx_client::Client::from_pem_file_with_config(&creds.api_key, &creds.resolved_key_path, &creds.base_url, client_cfg)` (`crates/revx-client/src/client.rs:158-172`) ;
  2. `RawPrivateTradesAdapter::from_credentials(&creds, client_cfg)` (ci-dessous).

### 2.2 `RawPrivateTradesAdapter` strictement lecture seule (`engine/src/raw_private_trades.rs`, `REQ-OPS2-004`)

- **Surface unique :** uniquement `GET /1.0/trades/private/{symbol}` (query `start_date`, `end_date`, `cursor`, `limit`, validation `0 <= end_date - start_date <= 2_592_000_000` et `limit >= 1`, identique à `client.rs:316-325`). Zéro mutateur, zéro autre endpoint.
- **Signature & en-têtes sensibles :** `SigningKey::from_pkcs8_pem` + `revx_client::sign_payload(&timestamp, "GET", url.path(), url.query().unwrap_or(""), "")` (`client.rs:52-57`) + `base64::engine::general_purpose::STANDARD.encode(sig.to_bytes())`. Les en-têtes `X-Revx-API-Key` **et** `X-Revx-Signature` sont tous deux construits en `HeaderValue` avec **`set_sensitive(true)`** (renforcement par rapport à `client.rs:521`).
- **Transport & lecture corps :** `reqwest::Client::builder()` configuré avec `redirect::Policy::none()`, `connect_timeout`, `timeout`, `tcp_nodelay(true)`. Corps HTTP de succès lu via **`.bytes().await?` + `serde_json::from_slice(&bytes)`** (modèle exact de `client.rs:453-457` et `client.rs:469-473`) ; le détail brut du corps n'est jamais journalisé (`REQ-TEL-005`).
- **`parse_retry_after_ms` local :** `client.rs:682` étant privé, réimplémentation locale supportant (1) entiers ms, (2) secondes fractionnaires finies `>= 0.0`, (3) IMF-fixdate RFC 9110 (`Sun, 06 Nov 1994 08:49:37 GMT`), avec **repli `250 ms`** sur `HTTP 429` absent/illisible ; alimente le même `cooldown_until_mono_us` partagé du sub-account.
- **Mapping unifié des erreurs `GET /1.0/trades/private/{symbol}` (`Client::private_trades()` ET `RawPrivateTradesAdapter`) :**

| Condition observée | `Client::private_trades()` | `RawPrivateTradesAdapter` | Classification normative unifiée (`§2`, `REQ-ROL-004`, `REQ-EXE-006`) |
| :--- | :--- | :--- | :--- |
| `HTTP 429` | `RateLimited` | `RateLimited` (`parse_retry_after_ms` local) | `cooldown_until_mono_us` partagé du sub-account ; non-sticky sauf dépassement `reconcile_timeout_ms`/`terminal_deadline_ms` |
| `HTTP 3xx / 401 / 403 / 405 / 410`, PEM/URL/config/builder/horloge | `Fatal` (`error.rs:208`) | `Fatal` | **`ErrorKind::Fatal`** (tout état) → arrêt flux + cancel best-effort + `PairRole::Quarantined` **sticky**, portée **sub-account** (`REQ-ROL-004 (6)`) |
| `HTTP 404` sur `{symbol}` | `OrderRejected` (`error.rs:135-143`, discriminé par `status_code()`) | `NotFoundSymbol` | `TransportErrorEvent` + alerte + `PairRole::Quarantined` **sticky**, portée **paire `i`** (`REQ-ROL-004 (3)`) |
| `HTTP 400 / 409 / 422` | `OrderRejected` (`error.rs:135-143`) | `StructuralHttpError` | `TransportErrorEvent` + alerte + `PairRole::Quarantined` **sticky**, portée **sub-account** (`REQ-ROL-004 (3)`) |
| `JsonDeserialize` / parsing / schéma JSON | `AmbiguousExecution` (`error.rs:188`) | `SchemaDecodeError` | `TransportErrorEvent` + alerte + `PairRole::Quarantined` **sticky**, portée **sub-account** (`REQ-ROL-004 (3)`) |
| `HTTP 502..=504` | `AmbiguousExecution` (`error.rs:186`) | `Transient` | GET lecture seule → **`Transient`** avec backoff ; **non-sticky** sauf dépassement `reconcile_timeout_ms`/`terminal_deadline_ms` (paire `i`) |
| `HTTP 408 / 425 / 500 / 501 / 505+ / 418 / 423`, réseau (`connect`/`timeout`/`body`/`request`) | `Transient` (`error.rs:102,119`) | `Transient` | Backoff lecture seule ; **non-sticky** sauf dépassement `reconcile_timeout_ms`/`terminal_deadline_ms` (paire `i` ; sub-account si `balances()` échoue) |

### 2.3 Ports structurels `OrderSink` & `MarketReadPort` (`engine/src/sink.rs`, `REQ-EXE-008`, `REQ-EXE-009`)

```rust
pub enum SinkOutcome {
    Executed(revx_client::OrderReceipt),
    Cancelled,
    NoopDryRun,
    NoopReplay,
}

/// Frontière structurelle empêchant à la compilation toute mutation HTTP en --dry-run et --replay.
pub trait OrderSink: Send + Sync + 'static {
    fn place_order(&self, req: VerifiedPlaceOrder) -> impl Future<Output = Result<SinkOutcome, SinkError>> + Send;
    fn replace_order(&self, venue_order_id: String, req: VerifiedReplaceOrder) -> impl Future<Output = Result<SinkOutcome, SinkError>> + Send;
    fn cancel_order(&self, venue_order_id: String) -> impl Future<Output = Result<SinkOutcome, SinkError>> + Send;
    fn cancel_all_orders(&self, mono_pair_verified: bool, opt_in: bool) -> impl Future<Output = Result<SinkOutcome, SinkError>> + Send;
}

pub struct LiveOrderSink { client: revx_client::Client } // instancié EXCLUSIVEMENT en Mode::LiveMicro
pub struct DryRunOrderSink;                              // 0 champ Client -> POST/PUT/DELETE impossible à la compilation
pub struct ReplayOrderSink;                              // 0 champ Client, 0 réseau
```

- **Constructeurs typés `VerifiedPlaceOrder` / `VerifiedReplaceOrder` :** garantissent (1) `OrderConfig::Limit` exclusivement (`time_in_force: Some(TimeInForce::Gtc)`, zéro `Market`/`Conditional`/`Tpsl`/`Ioc`), (2) `execution_instructions: Some(vec![cfg.post_only_instruction.clone()])` **jamais `Some(vec![])`** (corrige le piège `crates/revx-client/src/types.rs:735-738`), (3) `ClientOrderId::new()` UUID v4 neuf à chaque émission.
- **`MarketReadPort` séparé :** encapsule `Client` en privé pour les modes `--dry-run` et `--live-micro` et n'expose que `pairs()`, `order_book()`, `trades()`, `balances()`, `active_orders()`, `historical_orders()`, `order()`, `private_trades()` (+ délégation optionnelle `RawPrivateTradesAdapter`). En `--replay`, `MarketReadPort` n'est pas instancié (source streaming `BufReader` sur NDJSON Phase 1).

### 2.4 Cloisonnement numérique & pont entier `offset_ppm: i64` (`engine-core/src/pricing.rs`, `REQ-OPS2-003`, `REQ-STR-009`)

- **Domaine monétaire exact (`FixedDecimal` + `SignedDecimal` + `FixedDecimal::cmp_mul`) :** prix, tailles, soldes, inventaires, notionnels, plafonds risque, `realized_pnl_quote` (WAP conservateur : `Floor` vers la perte sur PnL réalisé, `Ceil` sur base de coût et frais), `unrealized_pnl_quote` (`Floor`), `spread_ticks`, `drift_base`, `drift_quote`.
- **Domaine statistique (`f64` confiné à `clock`, `leadlag`, `markout`, `strategy`) :** `theta_h`, `MAD_h`, `W`, `rho_HY`, `VR(60s)`, `sigma_i`, `alpha_i`, `r_bps`, `hs_bps`, `lcb`, `cvar_05`. Toute sortie `f64` est vérifiée `.is_finite()` avant usage (`!is_finite()` ⇒ annulation bilatérale + skip du cycle, ou dégradation `uncalibrated` côté horloge).
- **Pont entier `offset_ppm: i64` (`1 bps = 100 ppm`, zéro `format!` depuis `f64`) :**
  1. **Bid (conservateur vers le bas / extérieur) :** vérifier `target_bid_bps.is_finite()`, `scaled = target_bid_bps * 100.0`, `scaled.is_finite()`, `scaled.floor() > -1_000_000.0 && scaled.floor() <= i64::MAX as f64` ⇒ `offset_ppm_bid = scaled.floor() as i64`.
  2. **Ask (conservateur vers le haut / extérieur) :** vérifier `target_ask_bps.is_finite()`, `scaled = target_ask_bps * 100.0`, `scaled.is_finite()`, `scaled.ceil() > -1_000_000.0 && scaled.ceil() <= i64::MAX as f64` ⇒ `offset_ppm_ask = scaled.ceil() as i64`.
  3. **Application exacte :** `mult_u128 = u128::try_from(1_000_000i128 + i128::from(offset_ppm))` (précondition `offset_ppm > -1_000_000` ⇒ `mult_u128 > 0`, donc `target_bid > 0` et `target_ask > 0`), `mult = FixedDecimal::from_parts(mult_u128, 6)?`, puis `mid.checked_mul_rounded(mult, rules.price_step.scale(), mode)` (`Floor` pour `bid`, `Ceil` pour `ask`) suivi de `rules.quantize_price(..., mode)`.
     - *Lemme exactitude :* pour `s = price_step.scale()` et tout `x >= 0`, `step * 10^s` est un entier `m >= 1` ⇒ `floor(floor(x * 10^s) / m) = floor(x / step)` et `ceil(ceil(x * 10^s) / m) = ceil(x / step)`. Aucun débordement `ScaleOverflow` possible lorsque `mid.scale() + 6 > 28` ni perte de tick.
  4. **Bornage `post_only`, sizing & anti-croisement propre :** `bid <= best_ask - price_step` (`Floor`), `ask >= best_bid + price_step` (`Ceil`), `base_size = max_order_notional_quote.checked_div(target_price, rules.base_step.scale(), RoundingMode::Floor)?.quantize(rules.base_step, RoundingMode::Floor)?` (plafonné par `reduce_only`/`available`), `rules.validate_order_bounds(price, base_size)?`, `new_bid < new_ask`, et contre tout ordre opposé `Live`/`Pending*`/`Ambiguous`/`Quarantined` non clos (avec **`min(V1.price, V2.price)`** contre `ask` opposé et **`max(V1.price, V2.price)`** contre `bid` opposé pour tout slot `PendingReplace` ou `Ambiguous`/`Quarantined` issu d'un `PendingReplace`).

### 2.5 Vérification factuelle des citations `crates/revx-client/` (frontière gelée vérifiée)

| Citation de `SPEC_PHASE2.md` | Ligne(s) vérifiée(s) dans le dépôt | Code / signature exacte constatée | Statut |
| :--- | :--- | :--- | :--- |
| `client.rs:24` | `crates/revx-client/src/client.rs:24` | `const DEFAULT_BASE_URL: &str = "https://revx.revolut.com/api/";` | Exact |
| `client.rs:52` | `crates/revx-client/src/client.rs:52-57` | `pub fn sign_payload(timestamp: &str, method: &str, path: &str, query: &str, body: &str) -> String` | Exact |
| `client.rs:114-124` | `crates/revx-client/src/client.rs:114-124` | Validation `http`/`https`, sans `query`/`fragment`/`cannot_be_a_base`, `/` final normalisé | Exact |
| `client.rs:158-172` | `crates/revx-client/src/client.rs:158-172` | `pub fn from_pem_file_with_config(api_key: impl Into<String>, path: impl AsRef<Path>, base_url: &str, config: ClientConfig) -> Result<Self, Error>` | Exact |
| `client.rs:198-234` / `219-222` | `crates/revx-client/src/client.rs:198-234` | `from_env_file_with_config` → `from_var_map` avec repli `std::env::var(key)` aux lignes `219-222` | Exact |
| `client.rs:319-324` | `crates/revx-client/src/client.rs:319-324` | Garde `end < start \|\| end - start > MAX_TRADE_RANGE_MS` dans `private_trades` | Exact |
| `client.rs:453-457` / `469-473` | `crates/revx-client/src/client.rs:453-457`, `469-473` | `let bytes = response.bytes().await?; serde_json::from_slice(&bytes).map_err(\|source\| Error::JsonDeserialize { source, body_snippet: truncate_body(&bytes, MAX_BODY_SNIPPET_BYTES) })` | Exact |
| `client.rs:575-579` / `583-588` | `crates/revx-client/src/client.rs:575-579`, `583-588` | Expansion `~/` via `std::env::var_os("HOME")` (`576`), résolution relative via `env_dir` (`583-588`) | Exact |
| `client.rs:682` | `crates/revx-client/src/client.rs:682-712` | `fn parse_retry_after_ms(header_val: &str, now_ms: u64) -> Option<u64>` (privée) | Exact |
| `error.rs:102,119,135-143,186,188,208` | `crates/revx-client/src/error.rs` aux mêmes lignes | Fallback `Transient` (`102`), `408\|425\|429\|500..=599` (`119`), `OrderRejected` `400\|404\|409\|422` (`135-143`), `502..=504` (`186`), `JsonDeserialize` (`188`), `is_fatal` `300..=399\|401\|403\|405\|410` (`208`) | Exact |
| `types.rs:573-575` / `735-738` | `crates/revx-client/src/types.rs:573-575`, `735-738` | `OrderConfig::is_valid()` impose `!ins.is_empty()` (`574`) ; `ReplaceOrder::validate()` omet `!ins.is_empty()` (`738`) | Exact |
| Point complémentaire | `crates/revx-client/src/client.rs:106` vs `521` | `X-Revx-API-Key` appelle `set_sensitive(true)` (`106`), pas `X-Revx-Signature` (`521`) — durci dans `RawPrivateTradesAdapter` | Relevé |

---

## 3. Topologie de concurrence Tokio, WAL découplé & verrou `.exec.lock`

### 3.1 Graphe des tâches et canaux

```text
[SIGINT / SIGTERM / Duration / KillSwitch / DiskLimit / Fatal]
         │
         ▼ watch::Sender<Option<EngineShutdownReason>>
┌─────────────────────────────────────────────────────────────────────────┐
│                        Signal global d'annulation                       │
└──┬───────────────────────┬──────────────────────────┬───────────────────┘
   │                       │                          │
   ▼                       ▼ (par flux --feed /       ▼
[Ticker maître]            │  --sensor-feed)      ┌────────────────────────┐
interval(book_interval_ms) │                      │ Tâche RoleAllocator    │
MissedTickBehavior::Skip   │                      │ (hors chemin chaud)    │
   │ watch                 │                      │ cadence 300 s          │
   ▼                       ▼                      │ publie lock-free :     │
[Workers order_book &   [Arc<SubAccountRuntime>]  │ watch::Sender<         │
 trades publics]         - client: Client cloné   │   Arc<RoleAssignment   │
(indépendants par flux)  - raw_priv: Option<...>  │       Snapshot>>       │
   │ watch (BBO/Book)    - cooldown_until_mono_us └───────────┬────────────┘
   ▼                       (AtomicU64 partagé)                │ borrow()
┌─────────────────────────────────────────┐                   │
│   Boucle décision / bouclier (< 5 ms)   │◄──────────────────┘
│   - alpha_i, AS/VR, Palier 1/2          │
│   - Risk / FixedDecimal / SignedDecimal │
│   - emit OrderIntent (POST/PUT)         │
│   - emit Cancel immédiat (DELETE)       │
└──┬───────────────────┬──────────────────┘
   │ cancel_tx (prio)  │ order_tx (mpsc)          data_tx (try_send, cap=4096)
   │ (biased; select!) │ (POST/PUT)               [StrategyDecision seul]
   ▼                   ▼                                     │
┌──────────────────────────────────────────┐                 ▼
│   Acteur par sub_account_id              │      ┌──────────────────────────┐
│   - balances() STRICT single-flight      │      │ Tâche Écrivain NDJSON    │
│     (1 en vol + coalescing 1 relance)    │      │ - ctrl_rx fiable (128)   │
│   - private_trades() STRICT single-flight│      │ - data_rx borné (4096)   │
│     PAR PAIRE (1 en vol + 1 relance)     ├─────►│ - exec-YYYYMMDD-HH.ndjson│
│   - DELETE exempté de blocage WAL        │ctrl  │ - flush() + oneshot      │
│   - POST/PUT : OrderIntent flush+oneshot │      │ - rotation horaire UTC   │
│     AVANT capture t_http_send_mono_us    │      │ - StickyLatch* :         │
└──────────────────────────────────────────┘      │   flush() + sync_data()  │
                                                  └────────────┬─────────────┘
                                                               │ try_clone() fd
                                                               ▼
                                                  ┌──────────────────────────┐
                                                  │ Thread / spawn_blocking  │
                                                  │ dédié sync_data()        │
                                                  │ (250 ms periodic_fsync,  │
                                                  │  découplé de oneshot)    │
                                                  └──────────────────────────┘
```

- **Isolation par `sub_account_id` (`REQ-RSK-008`, `REQ-RSK-011`, `REQ-EXE-011`) :** chaque `SubAccountRuntime` détient le `Client` cloné (keep-alive HTTP partagé) et `cooldown_until_mono_us: AtomicU64`. Sur `HTTP 429` (y compris via `RawPrivateTradesAdapter`), `fetch_max(now_mono_us + wait_us, Ordering::Relaxed)` suspend l'ensemble des tâches du sub-account sans impacter les autres sub-accounts. Si `>= max_429_per_window` (`5`) en `rate_limit_window_secs` (`30 s`), suspension préventive des nouvelles quotes (`cancel` autorisé dès expiration du `Retry-After`).
- **Single-flight `balances()` (`REQ-RSK-011`) :** un état atomique/mutex local `{ in_flight: bool, pending_rerun: bool }` garantit au plus `1` appel `balances()` en vol par `sub_account_id`. Tout déclenchement concurrent positionne `pending_rerun = true` (coalescé en une unique relance dès le retour). Toute réponse vérifiant `last_accepted_t_balance_send_mono_us == Some(prev) && resp_send_mono_us <= prev` est rejetée.
- **Single-flight `private_trades()` (`REQ-EXE-006`) :** même mécanique par paire `(sub_account_id, symbol)` (`1` poll en vol, coalescing `1` relance). Permet à `REQ-RSK-010` d'enchaîner un poll propre avant ET après `balances()`.
- **`RoleAllocator` hors chemin chaud (`REQ-ROL-009`, `REQ-OPS2-002`) :** s'exécute dans sa propre tâche à `role_eval_interval_secs` (`300 s`), alimentée par des échantillons scalaires copiés sans bloquer la boucle décision ; publie `Arc<RoleAssignmentSnapshot>` immuable (`version: u64` monotone `>= 1`) lu sans verrou par `watch::Receiver::borrow()`.

### 3.2 Pipeline WAL exact & découplage `sync_data()` (`engine/src/wal.rs`, `REQ-EXE-002`, `REQ-TEL-003`, `REQ-OPS2-002`)

| Catégorie d'événement / action | Canal & stratégie | Opération disque avant poursuite | Impact SLA `p99 < 5 ms` |
| :--- | :--- | :--- | :--- |
| `OrderIntent` avant `POST` (`place_order`) / `PUT` (`replace_order`) | `ctrl_tx` (fiable, cap `128`) + `oneshot` | `write_all` + `flush()` (page cache OS) puis réponse `oneshot` **avant** `t_http_send_mono_us` (en `flush` / `periodic_fsync`) ; en `sync_every_intent`, `sync_data()` avant `oneshot` | Inclus dans `p99 < 5 ms` pour `{flush, periodic_fsync}` (`sync_every_intent` exclu par `REQ-OPS2-002`) |
| `DELETE` bouclier Palier 2 / kill-switch / arrêt | `cancel_tx` (`biased;`) **exempté WAL** | Aucune attente disque ; `DELETE` émis immédiatement, télémétrie envoyée sans bloquer l'annulation | `< 5 ms` garanti hors RTT réseau |
| `StickyLatchSet` / `StickyLatchCleared` | `ctrl_tx` (fiable) + `oneshot` | **`flush()` + `sync_data()` immédiat** (via `spawn_blocking` sur fd cloné) avant retour | Hors chemin chaud (événements rares de faute / étape 7 démarrage) |
| `EngineStart`, `RoleAssignmentSnapshot`, `OrderLifecycleEvent`, `OwnFillEvent`, `OwnMarkoutEvent`, `RiskEvent` (état/quarantaine/etc.), `ReconciliationEvent`, `EngineEnd` | `ctrl_tx` (fiable, `.send().await`, jamais droppés) | Bufferisé + `flush()` toutes les `<= 1000 ms` ou `<= 64` lignes + rotation/arrêt | Hors chemin critique `DELETE` |
| `StrategyDecision` haute fréquence | `data_tx` (borné, cap `4096`, `.try_send()`) | Si plein : `dropped_records.fetch_add(1)` sans jamais bloquer | Zéro backpressure sur la boucle |

- **Thread dédié `periodic_fsync` (`wal_sync_interval_ms = 250 ms`) :** à l'ouverture (et à chaque rotation horaire UTC `exec-YYYYMMDD-HH.ndjson`), l'écrivain appelle `file.try_clone()?` et remet le fd cloné au worker `spawn_blocking` (ou `std::thread::spawn`) de synchronisation. La boucle principale du writer qui traite `flush() + oneshot` n'appelle jamais `sync_data()` en mode `periodic_fsync`. Sur rotation horaire, l'ancien fd reçoit une dernière passe `sync_data()` avant fermeture pendant que le nouveau fd est actif.
- **Garantie de durabilité `periodic_fsync` :** survie immédiate à tout crash processus (les `OrderIntent` `flush()`és sont dans le page cache noyau) ; sur coupure électrique brute, fenêtre résiduelle `<= wal_sync_interval_ms` (`250 ms`) couverte au redémarrage par `startup_orphan_policy` (`REQ-EXE-007`).

### 3.3 Contrainte opérationnelle `<out_dir>/.exec.lock` (stockage local NVMe `titan`, jamais NFS)

- Mécanisme : `std::fs::OpenOptions::new().create(true).read(true).write(true).open(out_dir.join(".exec.lock"))` suivi de **`file.try_lock()`** (`rustc >= 1.89`, vérifié `1.100.1` sur `titan`, `0` `unsafe`).
- **Maintien du descripteur :** le `File` verrouillé reste vivant dans la structure `ExecLockGuard` jusqu'à la fermeture complète de l'écrivain après `EngineEnd`. **Ne jamais supprimer (`.unlink`) `.exec.lock`** pendant ou après l'exécution (évite la course AB-BA où deux processus verrouillent deux inodes distincts du même nom).
- **Obligation opérationnelle stricte :** en `--live-micro` (et recommandé en `--dry-run`), **`<out_dir>` (ex. `/srv/titan/data/revx-exec`) DOIT résider sur le stockage local NVMe de `titan` — jamais sur un montage NFS** (en particulier, jamais via `/home/nicolas/titan-repos/trading_bot/...` depuis `nicolas-ubuntu`), car : (1) la sémantique d'exclusion mutuelle `flock(2)` / `try_lock()` n'est pas fiable de façon homogène à travers les caches clients/serveur NFSv4, et (2) `flush()`/`sync_data()` ainsi que le SLA `p99 < 5 ms` exigent un disque local sans latence réseau NFS. Tout échec `try_lock()` (conflit ou erreur I/O) termine immédiatement en code non nul à l'étape 1.

### 3.4 Arrêt propre vérifié (`REQ-EXE-010`)

À réception de `SIGINT`, `SIGTERM`, expiration `--duration-secs`, `KillSwitch`, `DiskLimitReached` ou `Fatal` : (a) blocage immédiat de tout `POST`/`PUT` ; (b) `cancel_order` **concurrents** (`JoinSet` borné par sub-account) sur tous les ordres suivis avec retries respectant `Retry-After` dans `shutdown_cancel_timeout_secs` (`10 s` > `client_request_timeout_ms = 4 s`) ; (c) scan `active_orders` final + `cancel_order(id)` concurrents sur tout ordre découvert (y compris non suivi) + revérification (`cancel_all_orders()` **exclusivement** si `--cancel-all-on-shutdown-fallback` ET sub-account mono-paire vérifié, drapeau distinct de `--allow-killswitch-cancel-all`) ; (d) fermeture `data_tx`, envoi `EngineEnd` fiable + `flush()` + `sync_data()` final, libération du `ExecLockGuard`. Sortie non nulle si `fatal_feeds_count > 0 || writer_io_error || kill_switch_triggered || residual_open_orders_count > 0`.

---

## 4. Structures mémoire, persistance `exec_schema_version = 1` & machines à états

### 4.1 Layout mémoire exact & preuve `<= 320 MiB` (`REQ-OPS2-001`, `§8.3 (28)`)

```rust
#[repr(C)]
#[derive(Debug, Clone, Copy)]
pub struct LeadSample {          // align = 8, size_of::<LeadSample>() == 24 B
    pub t_mono_us: u64,          // 8 B [0..8]   horloge monotone locale de réception
    pub mid: f64,                // 8 B [8..16]  mid statistique validé > 0 et fini
    pub spread_bps_f32: f32,     // 4 B [16..20] spread courant en bps (compact)
    pub flags: u8,               // 1 B [20..21] bits: VALID, STALE, NTP_JUMP_BEFORE, HAS_VENUE_TS, VENUE_FROZEN
    pub _pad: [u8; 3],           // 3 B [21..24]
}

#[repr(C)]
#[derive(Debug, Clone, Copy)]
pub struct MarkoutSample {       // align = 8, size_of::<MarkoutSample>() == 24 B
    pub t_epoch_ms: u64,         // 8 B [0..8]   block_id = t_epoch_ms / 10_000 (blocs fixes 10 s)
    pub markout_bps: f64,        // 8 B [8..16]  markout maturé à tau_role_s
    pub notional_quote_f32: f32, // 4 B [16..20] taille en devise quote
    pub flags: u8,               // 1 B [20..21] bits: OWN_FILL, CALIBRATED, HAS_MARKOUT, EXCLUDED_STALE, EXCLUDED_NTP
    pub _pad: [u8; 3],           // 3 B [21..24]
}

const _: () = assert!(std::mem::size_of::<LeadSample>() <= 24);
const _: () = assert!(std::mem::size_of::<MarkoutSample>() <= 24);
```

- **Ring buffer fixe sans doublement dynamique (`FixedRing<T>`) :** allocation unique `vec_with_capacity` convertie en `Box<[T]>` de longueur exacte `capacity` (`head: usize`, `len: usize`), zéro `push`/`reserve`/`Vec::resize` post-démarrage, accès exclusivement via `.get()`/`.get_mut()` (zéro `slice[i]`). Les caches dédup `private_trades` et `trades` publics sont préalloués avec `with_capacity(max_entries)` afin d'éliminer tout doublement de table en pointe de flux.
- **Vérification arithmétique exacte (défauts `§8.1`, `§8.3 (28)`) :**

| Poste mémoire | Formule exacte | Octets | MiB |
| :--- | :--- | ---: | ---: |
| `W_lead` par paire (`108_001` éch., 2 bornes fermées `21_600 s / 0,2 s + 1`) | `108_001 × 24` | `2_592_024 B` | `2,47 MiB` |
| `W_markout` par paire (`200_000` éch.) | `200_000 × 24` | `4_800_000 B` | `4,58 MiB` |
| Dédup privé + public par paire (`50_000 + 50_000`) | `100_000 × 128` | `12_800_000 B` | `12,21 MiB` |
| **Sous-total par paire** | | **`20_192_024 B`** | **`19,26 MiB`** |
| **Total `max_pairs = 16`** | `16 × 20_192_024` | **`323_072_384 B`** | **`308,11 MiB`** |
| **Plafond budget `§8.3 (28)` / RSS `titan`** | `320 MiB` / `512 MiB` | `335_544_320 B` / `536_870_912 B` | marge **`203,89 MiB`** (`>= 192 MiB`) |

- La file temporaire `pending_markout` (`<= 60 s` d'attente de maturation pour `OwnMarkoutEvent` `1/5/15/60 s` et proxy) et les structures d'état d'ordres (bornées par `2 × max_pairs = 32` slots) consomment `< 2 MiB`, absorbés dans la marge de `203,89 MiB`.

### 4.2 Enveloppe `ExecutionRecordEnvelope` (`exec_schema_version = 1`, `REQ-TEL-001`, `REQ-TEL-002`)

```rust
pub const EXEC_SCHEMA_VERSION: u16 = 1; // distinct de domain::SCHEMA_VERSION (1)

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ExecutionRecordEnvelope {
    pub exec_schema_version: u16,       // doit valoir 1
    pub session_id: String,             // largeur fixe 38 chars : YYYYMMDDTHHMMSS.mmmZ-p{pid:010}-n{nonce:04}
    pub seq_id: u64,                    // >= 1, strictement croissant par session
    pub mono_us: u64,
    pub epoch_ms: u64,
    pub sub_account_id: Option<String>, // Some("sa_<32 hex>") pour tout événement scopé sub-account/paire ; None réservé aux globaux (cf. §5 Nit 1)
    pub feed_label: Option<String>,     // purement informatif, JAMAIS clé d'indexation
    pub record: ExecutionRecord,        // #[serde(tag = "record_type", rename_all = "snake_case")]
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "scope_kind", rename_all = "snake_case")]
pub enum LatchScope {
    Pair { sub_account_id: String, symbol: TradingPair },
    SubAccount { sub_account_id: String },
    GlobalKillSwitch,
}
```

- **12 variantes taggées `ExecutionRecord` :** `EngineStart`, `RoleAssignmentSnapshot`, `StrategyDecision`, `OrderIntent`, `OrderLifecycleEvent`, `OwnFillEvent`, `OwnMarkoutEvent`, `RiskEvent`, `ReconciliationEvent`, `StickyLatchSet { scope: LatchScope, reason: String, ts_ms: u64 }`, `StickyLatchCleared { scope: LatchScope, ack_flag: String, ts_ms: u64 }`, `EngineEnd`. Zéro `NaN`/`Inf` sérialisé ; `#[serde(deny_unknown_fields)]` activé pour la relecture stricte.
- **Tri de relecture déterministe (`engine/src/replay_scan.rs`) :** scan récursif en streaming `BufReader` de `<out_dir>/**/exec-*.ndjson`, tri sur **`(session_id: &str, exec_filename: &str, seq_id: u64)`** avec comparaison **numérique `u64`** sur `seq_id`. Tout fichier existant tronqué/corrompu, JSON invalide, `exec_schema_version != 1`, `seq_id == 0` / non croissant dans un fichier, ou `StickyLatch*` malformé provoque un **refus fail-closed immédiat** (code non nul, zéro ordre émis).
- **Indexation exclusive par `sub_account_id` :** `local_order_seq: u64` (`max + 1`) et tous les latchs `Pair` / `SubAccount` sont indexés par `sub_account_id` (et `symbol` pour `Pair`). Renommer un `--feed <LABEL>` ne contourne jamais un latch persisté ni ne réinitialise `local_order_seq`. `nonce` est formaté sur `4` chiffres (`0001..=9999`, erreur explicite au-delà).

### 4.3 Séquence de démarrage séquentielle `1..7` en `--live-micro` (`engine/src/startup.rs`, `REQ-EXE-002`, `REQ-EXE-007`)

| Étape | Action exécutée | Échec / condition bloquante (fail-closed) | Écriture disque |
| :---: | :--- | :--- | :--- |
| **1** | Acquisition non bloquante `<out_dir>/.exec.lock` (`std::fs::File::try_lock()`) | Conflit / erreur I/O → sortie non-zéro immédiate (zéro relecture, zéro réseau) | Création `.exec.lock` seul |
| **2** | Validation `--config` + CLI + `30/30` invariants `§8.3`, chargement `.env`/PEM strict (`REQ-OPS2-006`), dérivation `sub_account_id`, résolution univoque `--ack-quarantine` (cf. §5 Nit 2) | Invariant violé, `.env` invalide, `REVX_BASE_URL=` vide, sélecteur `--ack-quarantine` inconnu/ambigu/désaligné → sortie non-zéro (zéro réseau) | Aucune |
| **3** | Relecture streaming `<out_dir>/**/exec-*.ndjson` triée `(session_id, exec_filename, seq_id: u64)` → reconstruction `local_order_seq` & latchs sticky actifs | Fichier corrompu/tronqué, JSON invalide, `exec_schema_version != 1`, `StickyLatch*` malformé → sortie non-zéro (zéro réseau) | Aucune |
| **4** | Contrôle `GlobalKillSwitch` reconstruit | Actif sans `--ack-kill-switch` → journalisation + sortie non-zéro immédiate (**zéro appel exchange**, **zéro `StickyLatchCleared`**) | Aucune (hors log stderr expurgé) |
| **5** | Contrôles structurels exchange lecture seule (`pairs()` / `price_step_fallback` vs `--confirm-price-step-verified` / `price_step_override`, `balances()` / auth, `active_orders()` paginé) | `Fatal`/auth/config, `price_step_fallback` non vérifié, devise `quote` incohérente → sortie non-zéro (**zéro `StickyLatchCleared`**) | Aucune |
| **6** | Application `startup_orphan_policy` (`quarantine` défaut vs `cancel`) | Mode `quarantine` : paire avec orphelin → `OrderState::Quarantined` + `PairRole::Quarantined` **sticky**, **zéro `DELETE`**, **pas de `StickyLatchCleared`** (même avec `--ack-quarantine`). Mode `cancel` : `cancel_order` + preuve absence avant étape 7 | `StickyLatchSet` (`flush()` + `sync_data()`) si orphelin non déjà latché |
| **7** | Levée définitive des latchs acquittés et éligibles (après succès complet `1..6`) | Un ack paire ne lève jamais un latch `SubAccount` ; une paire restée sticky à l'étape 6 n'est pas levée ; `GlobalKillSwitch` levé uniquement si `--ack-kill-switch` | **`StickyLatchCleared` (`flush()` + `sync_data()` immédiat)** puis démarrage `SensorOnly` (non acquittées restent `Quarantined` sticky) |

### 4.4 Machine à états `PairRole` & 7 déclencheurs canoniques (`REQ-ROL-004`, `REQ-ROL-008`)

```text
  [Démarrage] ──(aucun latch sticky)──► SensorOnly ──(K_enter + lcb + cvar + lead + !veto + Active)──► Quoting
       │                                  ▲     │                                                        │  │
       └──(latch sticky Pair/SubAccount)  │     │ (déclencheur 1..7)              (K_exit / véto)        │  │ (décl. 1..7)
                                  │       │     ▼                              ┌─────────────────────────┘  ▼
                                  └───────┼─► PairRole::Quarantined ◄──────────┼────────────────────── Draining
                    (non-sticky: auto     │   [operator_ack_required |= new]   │ (max_drain / Fatal)  (0 ouvert &
                     a+b+c ; sticky:      │                                    └──────────────────┐    plat/Dust)
                     --ack + étapes 1..7) └───────────────────────────────────────────────────────┴──► SensorOnly
```

- **Transitions légales uniques :** `SensorOnly -> Quoting` (jamais pour `--sensor-feed`, épinglé à vie en `SensorOnly`), `SensorOnly -> Quarantined`, `Quoting -> Draining`, `Quoting -> Quarantined`, `Draining -> SensorOnly`, `Draining -> Quarantined`, `Quarantined -> SensorOnly` (jamais directement `Quarantined -> Quoting`, jamais `Quoting -> SensorOnly`).
- **Latch monotone sticky :** `operator_ack_required |= new_reason.is_sticky()`. Une faute *non-sticky* ultérieure ne peut jamais désarmer un latch *sticky* existant.
- **Précédence `reduce_only` (`REQ-ROL-003`, `REQ-STR-001`) :** en `Draining` ou `Quoting && reduce_only == true`, le désengagement passif prime sur `Pause` (côté réduisant `|inv|` maintenu/élargi de `stale_leader_widen_bps`, côté augmentant annulé).

| # | Déclencheur canonique (`REQ-ROL-004`) | Portée | Sticky (`operator_ack_required`) | Politique `DELETE` | Persistance & voie de sortie |
| :---: | :--- | :--- | :---: | :--- | :--- |
| `(1)` | `OrderState::Quarantined` (`Ambiguous -> Quarantined`, `PendingReplace (2)` `C_new` terminal avec `V1` `Live`, `Terminal -> Quarantined` à `terminal_deadline_ms` ou `uncalibrated`/`eff_overlap_ms` bloqué) | Paire `i` (slot unique) | Non-sticky *(sauf `404 place_order` → sticky `(3)`)* | Côté opposé actif seul (slot fautif traité par son cycle) | Runtime auto `(a)+(b)+(c)` |
| `(2)` | Double-live `(1)` de `REQ-EXE-005` (`V1` et `V2` actifs simultanément) | Paire `i` (slot unique) | Non-sticky | `cancel_order(V1)` + `cancel_order(V2)` + côté opposé | Runtime auto `(a)+(b)+(c)` |
| `(3)` | `HTTP 404` sur `place_order` / `HTTP 404` sur `private_trades {symbol}` | Paire `i` | **Sticky** | Deux côtés actifs | `StickyLatchSet` (`sync_data`) ; `--ack-quarantine` étapes `1..7` |
| `(3b)` | `HTTP 400/409/422` ou `JsonDeserialize`/parsing/schéma sur `private_trades` | **Sub-account** | **Sticky** | Deux côtés actifs (toutes paires) | `StickyLatchSet(SubAccount)` (`sync_data`) ; `FEED_LABEL:ALL`/`ALL` |
| `(3c)` | `HTTP 502..=504` (GET lecture seule), transitoires/timeout/`429` persistants `> reconcile_timeout_ms` (ou `terminal_deadline_ms`) | Paire `i` (sub-account si `balances()`) | Non-sticky | Deux côtés actifs | Runtime auto `(a)+(b)+(c)` |
| `(4)` | Anomalies `REQ-EXE-006` (`side None/Unknown`, incohérence clé primaire, `PaginationTruncated` non résolu, saturation dédup sans éviction légale, trou `> 30 j`, violation `dedup_evicted_below_ms`) | Paire `i` | Non-sticky | Deux côtés actifs | Runtime auto `(a)+(b)+(c)` |
| `(5)` | Orphelins au démarrage `startup_orphan_policy = quarantine` (`REQ-EXE-007`) | Paire `i` | **Sticky** | **Zéro `DELETE` automatique** | `StickyLatchSet(Pair)` (`sync_data`) ; `--ack-quarantine` + absence orphelin étapes `1..7` |
| `(6)` | `ErrorKind::Fatal` (tout état : `HTTP 3xx/401/403/405/410`, PEM/URL/config/builder/horloge) ; ou dépassement `max_drain_duration_secs` en `Draining` | Sub-account si `Client` partagé (`3xx/401/403`/PEM/URL/horloge), sinon paire `i` ; `max_drain` = paire `i` | `Fatal` : **Sticky** ; `max_drain` : non-sticky | Deux côtés actifs (best-effort) | `Fatal` : `StickyLatchSet` (`sync_data`) + `--ack-quarantine` étapes `1..7` |
| `(7)` | Risque : `KillSwitch` (`GlobalKillSwitch`), `NtpJump`, `consecutive_rejects >= max_consecutive_rejects`, `InventoryDrift` (`K_drift`) | `KillSwitch` = global ; `drift_quote` = sub-account ; `drift_base`/rejets = paire `i` ; `NtpJump` = paires affectées | `KillSwitch`/`NtpJump`/`InventoryDrift` : **Sticky** ; rejets : non-sticky | Deux côtés actifs (`cancel_all_orders()` seul sur `KillSwitch` si mono-paire + `--allow-killswitch-cancel-all`) | `StickyLatchSet` (`sync_data`) ; `--ack-kill-switch` / `--ack-quarantine` étapes `1..7` |

### 4.5 Machine à états `OrderState` (`engine-core/src/order_sm.rs`, `reconcile.rs`, `REQ-EXE-001`, `REQ-EXE-005`)

```text
  Idle ──(place intent+WAL)──► PendingPlace ──(receipt validé)──► Live ──(cancel)──► PendingCancel
   ▲                           │  │  │  │                          │  ▲                │    │    │
   │  (429/Invalid/is_connect/ │  │  │  └─(404)─► Quarantined      │  │(non-404/retry) │    │    │
   │   400/422 sans V1)        │  │  │            (+PairRole::Q!)  │  └────────────────┘    │    │
   ├───────────────────────────┘  │  └─(ambig/409/T non-conn)──►   │                        │    │
   │                              └─(Terminal)─┐   Ambiguous ◄─────┼───(ambig/409/404)──────┘    │
   │                                           │  (origin: Place | │                             │
   │                                           │   Cancel |        ├─(replace)─► PendingReplace  │
   │                                           ▼   Replace{v1,v2}) │              │   (scans en  │
   └─(voie (i) ou (ii) confirmée)───────── Terminal ◄──────────────┴─(réconc.)────┘    Ambiguous)
                                               │                                    │
                       (terminal_deadline_ms)  ▼                                    ▼
                                    OrderState::Quarantined ◄────(double-live / timeout / unresolv.)
                                    [sortie slot = cond. (a) seule ; escalade PairRole::Quarantined!]
```

- **Points durs de la matrice `REQ-EXE-005` :**
  - Toute erreur `Transient` **non-`is_connect()`** sur mutateur (`408/425/418/423/500/501/505+`), `AmbiguousExecution`, `JsonDeserialize`, `409`, `404` (cancel/replace) ou timeout verrouille `OrderState::Ambiguous { origin, started_mono_us, intent_ts_ms, order_sent_ts_ms }` (zéro retry aveugle ; scans paginés `active_orders` + `historical_orders`, `start_date = min(order_sent_ts_ms, intent_ts_ms).saturating_sub(reconcile_margin_ms)` pour `Cancel`/`Replace`, `end_date = max(start_date, now_epoch_ms)`, `limit = 100`, `max_reconcile_pages` — **interdiction de conclure « absent » si `next_cursor.is_some()`**).
  - **`PendingReplace` → `OrderState::Ambiguous` :** aucune boucle de scans ne reste en `PendingReplace`. L'adoption de `V2` passe par `Ambiguous -> Live` en initialisant `V2.t_ack_mono_us = t_reconcile_mono_us` (`REQ-RSK-011 (c)`). Dans la ligne `(1)`, le gel des deux côtés durant le sync `V1` est borné par `reconcile_timeout_ms` tant que `V1` est `Ambiguous`, puis dès confirmation `Terminal` de `V1`, par **`terminal_deadline_ms` compté depuis `V1.closed_mono_us`** (les annulations protectrices de `V2` ne sont jamais différées).
  - **Double-quantum de réserve (`REQ-RSK-002`, `REQ-RSK-011`) :** tout slot `PendingReplace`, `Ambiguous(Replace)` ou `Quarantined(Replace)` non clos compte `V1.remaining + V2.remaining` (et `V1.price` + `V2.price` dans `price_i`, `min`/`max` dans la garde anti-croisement) selon `t_ack_mono_us >= t_balance_send_mono_us` / `absent`.
  - **`terminal_deadline_ms` :** `max(post_terminal_grace_ms.saturating_add(2 * private_trades_interval_ms).saturating_add(2 * client_request_timeout_ms), reconcile_timeout_ms)` (`15_000 ms` aux défauts `> 14_000 ms > 10_000 ms`), compté depuis `closed_mono_us` (entrée en `Terminal`). Tout dépassement (poll multi-pages lent `40_000 ms`, `429`, `uncalibrated`, `eff_overlap_ms` bloqué, `accounted_fills != filled_size` persistant) transitionne **`Terminal -> OrderState::Quarantined`** (+ escalade `PairRole::Quarantined`), éliminant tout live-lock `REQ-RSK-010`.
  - **Homonymie levée :** `OrderState::Quarantined -> Idle | Live | Terminal` exige la condition `(a)` seule de `REQ-ROL-008` ; `PairRole::Quarantined -> SensorOnly` reste soumise à `(a)+(b)+(c)` (non-sticky) ou `--ack-quarantine` étapes `1..7` (sticky).

### 4.6 Algorithme exact `private_trades` (`engine-core/src/private_trades.rs`, `REQ-EXE-006`)

1. **État par paire :**
   - `watermark_calibrated_ms: Option<u64>` (`Some(t_venue_ms(t_baseline_ms))` si démarrage calibré ; `None` si démarrage `uncalibrated` ; **conservé non-`None`** lors de `calibrated -> uncalibrated`).
   - `watermark_uncalibrated_ms: Option<u64>` (`Some(t_uncalibrated_start_local_ms)` à toute entrée en `uncalibrated` ; `None` en `calibrated`).
   - `t_uncalibrated_start_local_ms: Option<u64>`, `prev_theta_h_ms: Option<i128>`, `last_clock_reanchor_mono_us: Option<u64>`.
   - **Table dédup unique par paire** (partagée `calibrated`/`uncalibrated`, capacité `private_trades_dedup_max_entries`, ensemble `(ts, tid)` si `tid.is_some()` sinon multiset `(ts, p, q, side)`) avec clé temporelle **`entry.ts = trade.tdt` strictement** (jamais `t_recv_local_ms`) et plancher monotone **`dedup_evicted_below_ms: Option<u64>`** (initialisé à `None`).
2. **Conversion `t_venue_ms` & gardes de finitude :**
   - Avant tout `ceil(...) as u64` ou `round() as i128`, vérifier : `theta_h.is_finite() && theta_h.round().is_finite() && mad_h_ms.is_finite() && mad_h_ms >= 0.0 && (2.0 * mad_h_ms).is_finite() && rtt_p95_ms.is_finite() && rtt_p95_ms >= 0.0` (cf. §5 Nit 3 ; sinon dégradation immédiate en `uncalibrated` fail-closed ; si `rtt_p95_ms` invalide déjà en `uncalibrated`, `eps_clock_ms = max(50, client_request_timeout_ms)`).
   - `theta_h_i128 = theta_h.round() as i128` ; `t_venue_ms(t_local_ms) = i128::from(t_local_ms).saturating_sub(theta_h_i128).clamp(0, i128::from(u64::MAX)) as u64`.
   - `eps_clock_ms = max(50, ceil(2 * mad_h_ms))` en `calibrated` (`max(50, ceil(rtt_p95_ms))` en `uncalibrated`) ; `eff_overlap_ms = max(private_trades_overlap_ms, eps_clock_ms)`.
   - Les ordres stockent `sent_ts_ms` / `closed_ts_ms` en epoch local ms ; `sent_venue_ms = t_venue_ms(sent_ts_ms)` et `closed_venue_ms = t_venue_ms(closed_ts_ms)` sont recalculés dynamiquement sous le `theta_h_ms` courant.
3. **Ré-ancrages `R1` et `R2` (enregistrent `last_clock_reanchor_mono_us = Some(now_mono_us)`) :**
   - **`R1` (`uncalibrated -> calibrated`) :** `new_wm_cal = min(prev_cal_si_present, t_venue_ms(t_uncal_start), t_venue_ms(t_transition))`, `new_start_date = new_wm_cal.saturating_sub(min(eff_overlap_ms, dedup_overlap_ms))`, RAZ `t_uncal_start`/`wm_uncal = None`, `prev_theta_h_ms = Some(theta_h_i128)`. Escalade fail-closed (`PairRole::Quarantined` + `OrderState::Quarantined`) si `t_venue_ms(t_transition).saturating_sub(new_wm_cal) > 2_592_000_000`, `max(new_start_date, t_venue_ms(t_transition)) - new_start_date > 2_592_000_000`, ou `dedup_evicted_below_ms.is_some_and(|f| new_start_date < f)`.
   - **`R2` (`theta_h_ms > prev_theta_h_ms` en `calibrated`) :** `delta = (theta_h_ms.saturating_sub(prev_theta_h_ms)).clamp(0, u64::MAX as i128) as u64`, `new_wm_cal = min(old_wm_cal.saturating_sub(delta), t_venue_ms(now_local_ms))` (**zéro double soustraction de `delta`**), `new_start_date = new_wm_cal.saturating_sub(min(eff_overlap_ms, dedup_overlap_ms))`, `prev_theta_h_ms = Some(theta_h_i128)`. Escalade fail-closed si trou `> 2_592_000_000` ou `dedup_evicted_below_ms.is_some_and(|f| new_start_date < f)`.
4. **Pré-émission & exécution du poll single-flight :**
   - `calibrated` : `start_date = wm_cal.saturating_sub(min(eff_overlap_ms, dedup_overlap_ms))`, `end_date = max(start_date, t_venue_ms(t_poll_send_local_ms))`.
   - `uncalibrated` : `start_date = wm_uncal.saturating_sub(private_trades_overlap_ms)`, `end_date = max(start_date, t_poll_send_local_ms)`.
   - **Précondition bloquante avant TOUT poll (`calibrated` ET `uncalibrated`) :** si `dedup_evicted_below_ms.is_some_and(|f| start_date < f)` ⇒ escalade immédiate `PairRole::Quarantined` (+ `OrderState::Quarantined` sur slots ouverts/`Terminal`) **sans émettre le poll**.
   - **Garde `30 j` :** si `end_date - start_date > 2_592_000_000` ⇒ escalade immédiate sans émettre le poll.
   - **À réception :** si `last_clock_reanchor_mono_us.is_some_and(|r| t_poll_send_mono_us <= r)` ou si `clock_alignment` a changé depuis `t_poll_send_mono_us`, ignorer intégralement la réponse (tout en conservant `429`, `Fatal`, `404 {symbol}`, `400/409/422` et erreurs parsing/schéma JSON).
5. **Éviction dédup & avancement watermark :**
   - `cutoff_ms` = `wm_cal.saturating_sub(dedup_overlap_ms)` en `calibrated` ; en `uncalibrated`, `wm_uncal.saturating_sub(dedup_overlap_ms)` si `wm_cal.is_none()`, sinon `min(wm_uncal.saturating_sub(dedup_overlap_ms), wm_cal.saturating_sub(dedup_overlap_ms))`.
   - Évincer uniquement `entry.ts < cutoff_ms` (**jamais** `>= wm_cal.saturating_sub(dedup_overlap_ms)` tant que `wm_cal.is_some()`, même en `uncalibrated`).
   - Mettre à jour `dedup_evicted_below_ms = Some(old.unwrap_or(0).max(cutoff_ms))` **uniquement si `evicted_count > 0`**.
   - Saturation `len >= private_trades_dedup_max_entries` sans entrée `< cutoff_ms` évinçable ⇒ escalade `PairRole::Quarantined` (+ `OrderState::Quarantined`).
   - Poll sain non tronqué non ignoré : en `calibrated`, `wm_cal = Some(wm_cal.max(end_date))` (plafonné à `end_date`, jamais au-delà ; anomalie expurgée si `max_trade_tdt > end_date`) ; en `uncalibrated`, `wm_uncal = Some(end_date)`. Poll tronqué / erreur ⇒ watermark figé.
6. **Attribution `Exact` & clôture `Terminal -> Idle` :**
   - Clé primaire `order_id`/`client_order_id` si confirmée au Gate D0b (incohérence côté/prix ⇒ `OrderState::Quarantined` + `PairRole::Quarantined`). Sinon unicité `(side, price compatible, ts_venue in [sent_venue_ms.saturating_sub(eps_clock_ms), closed_venue_ms + post_terminal_grace_ms], qty <= remaining_qty)` (+ désambiguïsation delta `filled_size` via `order()`/`historical_orders()`).
   - **Voie `(i)` :** état terminal autoritatif (`order()`/`historical_orders()`) avec `filled_size` numérique confirmé (`== 0` ou `== accounted_fills(V1)`) → clôture immédiate `Terminal -> Idle`.
   - **Voie `(ii)` :** **uniquement** si `clock_alignment == "calibrated"`, `eff_overlap_ms <= dedup_overlap_ms && eff_overlap_ms <= 2_592_000_000`, poll `calibrated` réussi/non tronqué/non ignoré avec `t_poll_send_mono_us >= closed_mono_us + post_terminal_grace_ms * 1000`, `last_clock_reanchor_mono_us.is_none_or(|r| t_poll_send_mono_us > r)`, `t_poll_send_local_ms >= closed_ts_ms + post_terminal_grace_ms`, couverture continue sans trou de `[sent_venue_ms.saturating_sub(eps_clock_ms), closed_venue_ms + post_terminal_grace_ms]` (dont `[closed_venue_ms, closed_venue_ms + post_terminal_grace_ms]`), `end_date > closed_venue_ms + post_terminal_grace_ms` et `wm_cal > closed_venue_ms + post_terminal_grace_ms` (hypothèse `venue_indexing_lag_ms + max_skew_err_ms <= eff_overlap_ms` vérifiée au Gate D0b). Interdite en `uncalibrated`.

---

## 5. Résolution explicite des 4 nits de la contre-revue v11

### Nit 1 — Règle `sub_account_id: Option<String>` (`REQ-TEL-001`)

`sub_account_id: None` est **strictement réservé aux événements globaux d'instance** (ou au mode `--replay` sans sub-account), **y compris en Gate D1 mono-sub-account** (aucune omission tolérée sur les événements scopés sub-account/paire, garantissant la continuité exacte de schéma entre D1 et D2).

| Variante `ExecutionRecord` | `sub_account_id` en `--live-micro` / `--dry-run` (D1 mono **et** D2 multi) | `sub_account_id` en `--replay` |
| :--- | :--- | :--- |
| `EngineStart`, `EngineEnd` | **`None`** (événement global d'instance) | `None` |
| `StickyLatchSet` / `StickyLatchCleared` avec `LatchScope::GlobalKillSwitch` | **`None`** (global `<out_dir>`) | *(jamais émis)* |
| `StickyLatchSet` / `StickyLatchCleared` avec `LatchScope::SubAccount` ou `Pair` | **`Some("sa_<32 hex>")`** | *(jamais émis)* |
| `RoleAssignmentSnapshot` | `None` (snapshot global multi-paires portant `sub_account_id` par entrée de `pairs[]`) | `None` |
| `StrategyDecision`, `OrderIntent`, `OrderLifecycleEvent`, `OwnFillEvent`, `OwnMarkoutEvent`, `ReconciliationEvent` | **`Some("sa_<32 hex>")`** obligatoire | `None` (si capture Phase 1 sans identité sub-account) |
| `RiskEvent` | `None` **ssi** `KillSwitch` global ; **`Some("sa_<32 hex>")`** pour tout autre `RiskEvent` | `None` |

### Nit 2 — Rejet fail-closed de `--ack-quarantine <FEED_LABEL>:<SYMBOL>` (`REQ-EXE-002`, `§8.2`)

Résolution exécutée à l'étape 2 du démarrage (`engine/src/cli.rs`), **avant** toute relecture de latch ou appel exchange :

| Forme du drapeau `--ack-quarantine` | Résolution exacte | Refus fail-closed (sortie non-zéro immédiate) |
| :--- | :--- | :--- |
| `<SYMBOL>` | Parse `TradingPair::parse`. Cherche les flux quotables `--feed` configurés portant ce symbole. | Symbole invalide, **0** flux trouvé, ou **`>= 2`** sub-accounts distincts portant ce symbole (ambiguïté). Ne lève jamais `SubAccount` ni `GlobalKillSwitch`. |
| `<FEED_LABEL>:<SYMBOL>` | Parse `TradingPair::parse`. Cherche le flux `--feed` de label exact `<FEED_LABEL>` et vérifie **`feed.symbol == symbol`** sur son `sub_account_id`. | `<FEED_LABEL>` inconnu (ou `--sensor-feed`), symbole invalide, **ou `<FEED_LABEL>` configuré pour un autre symbole** (zéro repli sur un autre feed portant `<SYMBOL>`). Ne lève jamais `SubAccount`. |
| `<FEED_LABEL>:ALL` | Cherche le flux `--feed` de label exact `<FEED_LABEL>`. Lève les latchs `Pair` et `SubAccount` du `sub_account_id` associé. | `<FEED_LABEL>` inconnu (ou `--sensor-feed`). Ne lève jamais `GlobalKillSwitch`. |
| `ALL` | Lève les latchs `Pair` et `SubAccount` de tous les sub-accounts `--feed` chargés par cette invocation. | Ne lève jamais `GlobalKillSwitch` (exige `--ack-kill-switch`). |

- **Tests unitaires obligatoires (`engine/src/cli.rs`) :** rejet `<LABEL_A>:<SYMBOL_OF_B>`, rejet `<UNKNOWN_LABEL>:<SYMBOL>`, rejet `<SYMBOL>` ambigu multi-sub-account, rejet `<SENSOR_LABEL>:<SYMBOL>`, et vérification qu'un ack `Pair` ne lève pas un latch `SubAccount`.

### Nit 3 — Note `theta_h.is_finite()` et comportement fail-closed sous skew positif fort avant `R1` (`REQ-EXE-006`)

- En arithmétique IEEE-754 `f64`, tout `theta_h` vérifiant `theta_h.is_finite()` produit mécaniquement `theta_h.round().is_finite() == true`. La vraie garde supplémentaire à coder explicitement dans `engine-core/src/clock.rs` protège contre :
  1. le débordement de `2.0 * mad_h_ms` vers `+inf` (quand `mad_h_ms > f64::MAX / 2.0`), et
  2. la saturation du cast `theta_h.round() as i128` (quand `|theta_h| >= 2^127`, borne sûre `theta_h.round().abs() <= i64::MAX as f64`).
  Si l'une de ces gardes échoue (ou `mad_h_ms < 0.0`, `rtt_p95_ms < 0.0`, non-finitude), bascule immédiate en `clock_alignment = "uncalibrated"` (et repli `eps_clock_ms = max(50, client_request_timeout_ms)` si `rtt_p95_ms` est invalide).
- **Comportement sous skew positif fort avant `R1` :** si `theta_h_ms` est fortement positif (horloge locale très en avance sur l'horloge venue), `i128::from(t_local_ms).saturating_sub(theta_h_i128).clamp(0, i128::from(u64::MAX)) as u64` comprime `t_venue_ms` de manière sûre vers `0` (zéro panique, zéro wrap-around). À la transition `R1` (`uncalibrated -> calibrated`), `new_wm_cal = min(prev_cal, t_venue_ms(t_uncal_start), t_venue_ms(t_transition))` capte la chute ; dès que l'écart excède `2_592_000_000 ms` (`30 j`) ou que `new_start_date < dedup_evicted_below_ms`, le moteur escalade immédiatement en `PairRole::Quarantined` + `OrderState::Quarantined` (fail-closed) sans émettre de poll ni rouvrir la voie `(ii)`. La sensibilité d'oscillation `±1 ms` autour de `.5` sur `theta_h.round()` reste également sûre (re-ancrage `R2` + invalidation `last_clock_reanchor_mono_us`), sa *liveness* étant mesurée au Gate B.

### Nit 4 — Test d'intégration `wiremock` dédié : `--ack-kill-switch` + `startup_orphan_policy = quarantine` avec orphelin actif

- **Nom cible (`engine/tests/wiremock_engine.rs`) :** `ack_kill_switch_clears_global_latch_but_keeps_orphan_pair_quarantined_without_delete`.
- **Préconditions synthétiques :**
  - Répertoire temporaire `<tmp_out>` contenant un fichier `exec-*.ndjson` valide (`exec_schema_version = 1`) armant `StickyLatchSet { scope: GlobalKillSwitch }`.
  - Deux paires quotables `P1` et `P2` (deux sub-accounts distincts mockés par `wiremock`, symboles neutres `AAA-BBB` et `CCC-DDD`, `price_step` fourni sans fallback, `--confirm-post-only-verified`).
  - `active_orders()` retourne **`1` ordre orphelin actif** pour `P1` et **`0` ordre** pour `P2`.
- **Invocation :** `--live-micro --ack-kill-switch --startup-orphan-policy quarantine` (sans `--ack-quarantine`).
- **Assertions obligatoires :**
  1. Étapes `1..6` franchies sans arrêt prématuré ; **strictement `0` requête `DELETE`** et **`0` requête `POST`/`PUT`** reçues par `wiremock`.
  2. Le nouvel `exec-*.ndjson` contient `StickyLatchSet { scope: Pair { sub_account_id: sa_1, symbol: P1 } }` **persisté et durablement écrit** (`sync_data()`), **sans** `StickyLatchCleared` pour `P1`.
  3. À l'étape `7`, le nouvel `exec-*.ndjson` contient `StickyLatchCleared { scope: GlobalKillSwitch, ack_flag: "--ack-kill-switch" }` (`sub_account_id: None`, Nit 1).
  4. `P1` démarre en `PairRole::Quarantined` **sticky** (`operator_ack_required == true`) et n'émet aucune cotation ; `P2` démarre normalement en `SensorOnly`.
  5. Un second redémarrage sans `--ack-kill-switch` ni `--ack-quarantine` ne bloque plus à l'étape `4`, mais maintient `P1` en `PairRole::Quarantined` sticky (étape `3`).

---

## 6. Matrices de traçabilité exhaustives (`58/58 REQ-*` & `30/30` invariants `§8.3`)

### 6.1 Traçabilité complète des `58/58` exigences `SPEC_PHASE2.md`

| ID | Section | Crate / module / symbole propriétaire | Vérification prévue |
| :--- | :--- | :--- | :--- |
| `REQ-ROL-001` | §1.5, §4.4 | `engine-core/src/leadlag.rs` (`WeightMatrix`, `w_{j->i} in [0,1]`, `sum <= 1`) | Unit |
| `REQ-ROL-002` | §1.5 | `engine-core/src/leadlag.rs` (`compute_raw_lead_scores`, `eff_grid_ms`, `out_of_unit_bounds`) | Unit, Replay |
| `REQ-ROL-003` | §1.5, §4.4 | `engine-core/src/leadlag.rs`, `role_allocator.rs` (`ewma_update`, `w_zero_eps`, `weights_stale`, `has_active_lead`, `Pause` + précédence `reduce_only`) | Unit |
| `REQ-ROL-004` | §4.4 | `engine-core/src/role_allocator.rs` (`PairRole`, 7 déclencheurs `(1)..(7)`, `operator_ack_required \|=`, `--sensor-feed` épinglé) | Unit |
| `REQ-ROL-005` | §1.5, §4.6 | `engine-core/src/markout.rs`, `clock.rs` (`SE_block` pondéré, `cvar_05`, `(theta_h, MAD_h)`, `uncalibrated`) | Unit, Replay |
| `REQ-ROL-006` | §4.4 | `engine-core/src/role_allocator.rs` (`evaluate_transition`, `K_enter`, `K_exit`, véto propre, `post_veto_cooldown_secs`) | Unit |
| `REQ-ROL-007` | §1.5 | `engine-core/src/markout.rs`, `role_allocator.rs` (`OwnFills` prioritaire, borne `min(mean, worst)` si `N < min_cvar_samples`) | Unit |
| `REQ-ROL-008` | §4.4 | `engine-core/src/role_allocator.rs`, `engine/src/startup.rs` (auto non-sticky `(a)+(b)+(c)` vs sticky `--ack` `1..7`, évacuation non-dust) | Unit, Wiremock |
| `REQ-ROL-009` | §3.1, §4.2 | `engine-core/src/exec_record.rs`, `engine/src/runtime.rs` (`Arc<RoleAssignmentSnapshot>`, `version >= 1`, `watch`) | Unit, Replay |
| `REQ-ROL-010` | §1.5 | `engine/src/bootstrap.rs` (`--bootstrap-dir` streaming `BufReader` fenêtre arrière `max(W_lead, W_markout)`) | Unit, Replay |
| `REQ-STR-001` | §1.5, §4.4 | `engine-core/src/strategy.rs` (`compute_composite_alpha`, `leader_stale_weight_cap`, `Widen`/`CancelBoth`/`Pause` + `reduce_only`) | Unit |
| `REQ-STR-002` | §1.5, §2.4 | `engine-core/src/strategy.rs` (`DirectBps`/`VolScaledZScore`, `min_sigma_obs`, cancel bilatéral si `NaN`/`Inf`) | Unit |
| `REQ-STR-003` | §1.5 | `engine-core/src/strategy.rs`, `engine/src/startup.rs` (`min_spread_ticks`, `spread_floor_bps`, `price_step_override`, `--confirm-price-step-verified`) | Unit |
| `REQ-STR-004` | §1.5 | `engine-core/src/strategy.rs` (`apply_continuous_half_spread_floor` `target_bid_bps`/`target_ask_bps`) | Unit |
| `REQ-STR-005` | §1.5 | `engine-core/src/strategy.rs`, `leadlag.rs` (`sigma_ewma_1s`, `gamma_inv`, `q_norm`, `VR(60s)`, `tau_eff_s`, `age_inv_s`) | Unit |
| `REQ-STR-006` | §1.5 | `engine-core/src/strategy.rs` (`compute_adaptive_half_spread`) | Unit |
| `REQ-STR-007` | §1.5 | `engine-core/src/strategy.rs` (`ShieldState` Palier 1 asymétrique + hystérésis indépendante par côté) | Unit, Replay |
| `REQ-STR-008` | §1.5, §3.2 | `engine-core/src/strategy.rs`, `engine/src/actor.rs` (Palier 2 `DELETE` exempté WAL + bascule de signe pendant cooldown) | Unit, Wiremock, Replay |
| `REQ-STR-009` | §2.4 | `engine-core/src/pricing.rs` (`offset_ppm: i64` floor/ceil, `checked_mul_rounded`, `quantize_price`, sizing, anti-croisement `min/max(V1,V2)`) | Unit |
| `REQ-STR-010` | §1.5 | `engine-core/src/strategy.rs` (`anti_churn_filter`, contournement obligatoire sur mouvements défensifs) | Unit |
| `REQ-STR-011` | §1.5 | `engine-core/src/strategy.rs` (`post_fill_feedback`, `local_jump_bps` `1s OU 5s`, deux côtés si signes opposés, décroissance linéaire) | Unit |
| `REQ-RSK-001` | §1.2, §2.4 | `engine-core/src/signed_decimal.rs`, `risk.rs` (`SignedDecimal`, WAP `Floor`/`Ceil`, `realized`/`unrealized_pnl_quote`) | Unit |
| `REQ-RSK-002` | §4.5 | `engine-core/src/risk.rs` (`check_exposure_caps`, `resting_buy/sell`, double-quantum `V1+V2`, no-short `baseline_base`, exemption `reduce_only`, `shadow_sell`) | Unit |
| `REQ-RSK-003` | §4.4 | `engine-core/src/risk.rs` (`reduce_only_mode`, `classify_dust_below_min_order`, `RiskEvent(ResidualDust)`) | Unit |
| `REQ-RSK-004` | §4.3, §4.4 | `engine-core/src/risk.rs`, `engine/src/wal.rs`, `startup.rs` (`GlobalKillSwitch`, `StickyLatchSet`/`Cleared`, `--ack-kill-switch`, opt-in `--allow-killswitch-cancel-all`) | Unit, Wiremock |
| `REQ-RSK-005` | §1.5, §3.1 | `engine-core/src/risk.rs`, `engine/src/actor.rs` (`RttBreaker`, `rtt_spike_ms`, `p95`, `client_connect/request_timeout_ms`) | Unit, Wiremock |
| `REQ-RSK-006` | §1.5 | `engine-core/src/risk.rs` (`validate_order_book`, `max(bids)`/`min(asks)`, `max_book_age_ms`, `K_book_ok`) | Unit |
| `REQ-RSK-007` | §1.5, §4.4 | `engine-core/src/clock.rs`, `risk.rs` (`detect_ntp_jump`, `ErrorKind::Fatal` horloge → sticky `PairRole::Quarantined`) | Unit |
| `REQ-RSK-008` | §2.2, §3.1 | `engine/src/actor.rs` (`cooldown_until_mono_us: AtomicU64`, `max_429_per_window`) | Wiremock |
| `REQ-RSK-009` | §2.2, §4.5 | `engine-core/src/reconcile.rs`, `risk.rs` (`400/422` `is_insufficient_funds()` avant `consecutive_rejects++`, `404` sticky sur `place_order`, `409`, RAZ sur receipt validé) | Wiremock |
| `REQ-RSK-010` | §1.2, §4.5 | `crates/domain/src/decimal.rs` (`cmp_mul`), `engine-core/src/risk.rs` (`drift_base`/`drift_quote` scindés, `max_drift_blind_secs`, `K_drift`, espacement `drift_grace_ms`) | Unit, Wiremock |
| `REQ-RSK-011` | §3.1, §4.5 | `engine/src/actor.rs`, `engine-core/src/risk.rs` (`balances()` single-flight, rejet monotone, `local_reservations (a)-(d)`, `fee_quote`/`fee_base`) | Unit, Wiremock |
| `REQ-EXE-001` | §4.5, §4.6 | `engine-core/src/order_sm.rs` (`OrderState`, voies `(i)`/`(ii)`, `terminal_deadline_ms`, `OrderState::Quarantined` vs `PairRole::Quarantined`) | Unit |
| `REQ-EXE-002` | §2.1, §3.2, §3.3, §4.3 | `engine/src/env_loader.rs`, `wal.rs`, `replay_scan.rs`, `startup.rs` (`sa_<32 hex>`, `.exec.lock`, étapes `1..7`, `flush+oneshot`, `sync_data()` découplé) | Unit, Wiremock |
| `REQ-EXE-003` | §2.3 | `engine/src/sink.rs`, `startup.rs` (`LimitOrder` + `TimeInForce::Gtc` + `execution_instructions`, `--confirm-post-only-verified` permanent) | Unit, Wiremock |
| `REQ-EXE-004` | §2.3, §2.5 | `engine/src/sink.rs`, `cli.rs` (`CancelThenPlace` défaut, `--confirm-replace-verified`, interdiction `Some(vec![])` vs `types.rs:735-738`) | Unit, Wiremock |
| `REQ-EXE-005` | §4.5 | `engine-core/src/reconcile.rs` (`Transient` non-`is_connect()` ambigu, scans paginés, matrice `PendingPlace`/`PendingReplace (1..5)`/`PendingCancel`) | Wiremock |
| `REQ-EXE-006` | §2.2, §3.1, §4.6 | `engine-core/src/private_trades.rs`, `engine/src/actor.rs` (single-flight, curseurs séparés, `dedup_evicted_below_ms`, `R1`/`R2`, `Exact`, voies `(i)`/`(ii)`) | Unit, Wiremock |
| `REQ-EXE-007` | §4.3, §5 | `engine/src/startup.rs` (`startup_orphan_policy = quarantine \| cancel`, zéro `DELETE` + zéro `StickyLatchCleared` en `quarantine`, test Nit 4) | Wiremock |
| `REQ-EXE-008` | §2.3 | `engine/src/sink.rs` (`DryRunOrderSink` sans `Client`, `shadow_sell`) | Unit, Wiremock, Gate B |
| `REQ-EXE-009` | §2.3 | `engine/src/sink.rs`, `runtime.rs` (`ReplayOrderSink` offline causal) | Replay, Gate A |
| `REQ-EXE-010` | §3.4 | `engine/src/runtime.rs`, `actor.rs` (`cancel_order` concurrents `<= 10 s`, scan final, `--cancel-all-on-shutdown-fallback` distinct, codes sortie) | Wiremock |
| `REQ-EXE-011` | §3.1, §4.4 | `engine/src/actor.rs`, `runtime.rs` (isolation canaux, `ErrorKind::Fatal` tout état → sticky `PairRole::Quarantined` sub-account/paire) | Wiremock |
| `REQ-TEL-001` | §4.2, §5 | `engine-core/src/exec_record.rs`, `engine/src/wal.rs`, `replay_scan.rs` (`exec_schema_version = 1`, `session_id` 38 chars, `.exec.lock`, tri `u64`, Nit 1) | Unit |
| `REQ-TEL-002` | §4.2 | `engine-core/src/exec_record.rs` (12 variantes `ExecutionRecord`, `LatchScope`, zéro `NaN`/`Inf`) | Unit |
| `REQ-TEL-003` | §3.2 | `engine/src/wal.rs` (`ctrl_tx` fiable vs `data_tx` `4096` pour `StrategyDecision`, `sync_data` immédiat `StickyLatch*`) | Unit, Wiremock |
| `REQ-TEL-004` | §1.5, §4.1 | `engine-core/src/markout.rs` (`OwnMarkoutEvent` `1/5/15/60 s`, `calibrated \| uncalibrated`, taux d'exclusion) | Unit |
| `REQ-TEL-005` | §1.3, §2.1, §2.2 | `crates/support/src/redact.rs`, `engine/src/env_loader.rs`, `raw_private_trades.rs` (seul `sa_<32 hex>` autorisé, zéro secret/corps brut) | Unit, Wiremock |
| `REQ-TEL-006` | §1.3, §3.2 | `crates/support/src/disk.rs`, `engine/src/wal.rs` (`df -Pk` pré-démarrage, `DiskLimitReached` + arrêt vérifié) | Unit |
| `REQ-TEL-007` | §3.4, §4.2 | `engine/src/runtime.rs` (`EngineEnd` + résumé `stdout` complet) | Unit, Wiremock |
| `REQ-OPS2-001` | §4.1 | `engine-core/src/ring.rs` (`size_of <= 24`, `FixedRing`, budget `323_072_384 B <= 320 MiB`, invariant `(20)`) | Unit, Gate A/B |
| `REQ-OPS2-002` | §3.2 | `engine/src/wal.rs`, `actor.rs` (`t_http_send_mono_us`, `sync_data` thread découplé, `p99 < 5 ms` `{flush, periodic_fsync}`) | Gate B |
| `REQ-OPS2-003` | §2.4 | `engine-core/src/pricing.rs`, `signed_decimal.rs` (zéro float monétaire, `offset_ppm: i64` hors `domain`) | Revue, Unit |
| `REQ-OPS2-004` | §1.4, §2.2 | `crates/engine/Cargo.toml`, `raw_private_trades.rs` (versions verrouillées, `base64 = "0.23.1"`, `sha2 = "0.11.3"`, `File::try_lock()`) | `just ci`, `just security` |
| `REQ-OPS2-005` | §1.5, §4.2 | `engine/src/bootstrap.rs`, `runtime.rs` (déterminisme replay/bootstrap hors horodatages muraux) | Replay |
| `REQ-OPS2-006` | §2.1, §2.2 | `engine/src/env_loader.rs`, `actor.rs` (`Error::classify()`, chargeur `.env` strict unique, `from_pem_file_with_config`, zéro `std::env::set_var`) | Wiremock, `just check-secrets` |
| `REQ-OPS2-007` | §7 | `justfile` (`just ci && just check-frozen && just security` sur `titan`, zéro `cargo` local `x86_64`) | CI |
| `REQ-OPS2-008` | §7 | Protocole opératoire Gates `A -> B -> C -> D0a -> D0b -> D1 -> D2` | Opérationnel |

### 6.2 Traçabilité complète des `30/30` invariants `§8.3` (`engine-core/src/config.rs::validate_config_invariants`)

Chaque invariant est vérifié **avant toute I/O réseau** (étape 2) et retourne `Err(ConfigError::InvariantViolation { id, detail })` couvert par un test unitaire dédié (cas passant limite + cas rejeté hors borne) dans `engine-core/src/config.rs`:

| # | Invariant `§8.3` | Garde / assertion exacte | Test unitaire |
| :---: | :--- | :--- | :--- |
| `(1)` | `cvar_exit_floor_bps <= cvar_floor_bps` | `validate_pair_bounds` + `.is_finite()` | `inv_01_cvar_floor_order` |
| `(2)` | `theta_exit_bps < theta_enter_bps` | `theta_exit_bps < theta_enter_bps` (strict) | `inv_02_theta_hysteresis` |
| `(3)` | `N_own_veto_min <= N_own_min` | Comparaison `usize` | `inv_03_own_veto_le_own_min` |
| `(4)` | `min_own_markout_samples >= N_own_min` | Comparaison `usize` | `inv_04_own_samples_ge_own_min` |
| `(5)` | `min_markout_samples >= min_markout_blocks` | Comparaison `usize` | `inv_05_markout_samples_ge_blocks` |
| `(6)` | `min_own_markout_samples >= min_own_markout_blocks` | Comparaison `usize` | `inv_06_own_samples_ge_blocks` |
| `(7)` | `min_cvar_samples >= 21` | Borne `[21, 500]` (`ceil(0.05*N) >= 2`) | `inv_07_min_cvar_samples_ge_21` |
| `(8)` | `half_spread_min_bps <= half_spread_base_bps <= half_spread_max_bps` | Chaîne ordonnée finie | `inv_08_half_spread_order` |
| `(9)` | `spread_floor_bps <= 2 * half_spread_min_bps` | Vérif `f64` fini | `inv_09_spread_floor_le_2_hs_min` |
| `(10)` | `T_inv_base_s <= tau_eff_max_s` | Comparaison `u64`/`f64` | `inv_10_t_inv_base_le_tau_eff_max` |
| `(11)` | `alpha_release_bps < alpha_widen_bps < alpha_cancel_bps` | Chaîne stricte finie | `inv_11_alpha_thresholds_order` |
| `(12)` | `shield_widen_base_bps <= max_shield_widen_bps` | Comparaison finie | `inv_12_shield_widen_base_le_max` |
| `(13)` | `sigma_floor_bps <= sigma_max_bps` | Comparaison finie (`> 0`) | `inv_13_sigma_bounds_order` |
| `(14)` | `max_order_notional_quote <= q_soft_limit_ratio * max_abs_inventory_quote` | Exact via `FixedDecimal` (ou ratio exact `ppm`) | `inv_14_notional_le_soft_limit` |
| `(15)` | `max_order_notional_quote <= max_abs_inventory_quote <= max_gross_exposure_quote` | Chaîne `FixedDecimal` | `inv_15_exposure_caps_order` |
| `(16)` | `rtt_recover_ms < rtt_window_p95_ms < rtt_spike_ms` | Chaîne stricte `u64` | `inv_16_rtt_thresholds_order` |
| `(17)` | `max_book_age_ms > book_interval_ms` | Comparaison stricte `u64` | `inv_17_book_age_gt_interval` |
| `(18)` | `min_lead_obs * max(book_interval_ms, lead_grid_ms) <= W_lead * 1000` | `checked_mul` en `u128` | `inv_18_min_lead_obs_fits_w_lead` |
| `(19)` | `min_lead_obs <= max_lead_samples_per_pair` | Comparaison `usize` | `inv_19_min_lead_obs_le_ring` |
| `(20)` | `W_lead * 1000 + book_interval_ms <= max_lead_samples_per_pair * book_interval_ms` | `checked_mul`/`checked_add` en `u128` | `inv_20_w_lead_closed_bounds_fit_ring` |
| `(21)` | `private_trades_interval_ms <= private_trades_overlap_ms` | Comparaison `u64` | `inv_21_priv_interval_le_overlap` |
| `(22)` | `dedup_overlap_ms >= private_trades_overlap_ms` | Borne statique `u64` (+ blocage runtime `eff_overlap_ms` & `dedup_evicted_below_ms`) | `inv_22_dedup_overlap_ge_priv` |
| `(23)` | `K_drift >= 2` | Comparaison `u32` (`[2, 20]`) | `inv_23_k_drift_ge_2` |
| `(24)` | `max_drift_blind_secs >= reconcile_interval_secs` | Comparaison `u64` | `inv_24_drift_blind_ge_reconcile` |
| `(25)` | `(K_drift - 1) * drift_grace_ms < max_drift_blind_secs * 1000` | `checked_mul` en `u128` | `inv_25_k_drift_spacing_lt_blind` |
| `(26)` | `client_connect_timeout_ms <= client_request_timeout_ms < shutdown_cancel_timeout_secs * 1000` | Chaîne `u64` | `inv_26_client_shutdown_timeouts` |
| `(27)` | `client_request_timeout_ms < reconcile_timeout_ms` | Comparaison stricte `u64` (+ `terminal_deadline_ms` dérivé) | `inv_27_req_timeout_lt_reconcile` |
| `(28)` | `max_pairs * ((max_lead + max_markout) * 24 + (priv_dedup + pub_dedup) * 128) <= 335_544_320` | `checked_mul`/`checked_add` en `u128` (`320 MiB`) | `inv_28_ram_budget_le_320_mib` |
| `(29)` | Devise `quote` identique sur tous les `--feed` quotables | Vérif `pair.quote()` égal (`--sensor-feed` exclu) | `inv_29_homogeneous_quote_currency` |
| `(30)` | Unicité `(sub_account_id, symbol)` et `(sub_account_id, base)` sur `--feed` quotables | `HashSet` après dérivation `sa_<32 hex>` (étape 2) | `inv_30_unique_subaccount_symbol_and_base` |

---

## 7. Plan d'implémentation Phase 3 (`Lot 4A..4F`) & protocole Gates `A -> D2`

### 7.1 Découpage en lots atomiques (compilables et validables sur `titan`)

Chaque lot se termine par `just ci && just check-frozen && just security` à `0` sur `titan` (zéro `cargo`/`rustc` local `x86_64`).

| Lot | Périmètre exact | Tests exigés pour clôture du lot |
| :--- | :--- | :--- |
| **`Lot 4A`** | `crates/domain` (`FixedDecimal::cmp_mul` seul, `U256` `pub(crate)`) + `crates/support` (`redact`, `disk`, `pairs_parser`, `time`) + refactorisation mince `crates/observer` (ré-exports compatibles) | `cargo test -p domain --no-default-features` (`0` dép. ext.), `cargo test -p domain --all-features`, cas limites `cmp_mul` (`scale` `28+28=56`, overflow `U256`, zéros), tests `support`, zéro régression des `27` tests `observer` |
| **`Lot 4B`** | `crates/engine-core` partie 1 : `signed_decimal.rs`, `config.rs` (`#[serde(deny_unknown_fields)]` + `30/30` invariants), `exec_record.rs` (`exec_schema_version = 1`, `12` variantes, `LatchScope`), `ring.rs` (`FixedRing<T>`, `LeadSample`/`MarkoutSample`) | `30/30` tests unitaires d'invariants `§8.3` (passants + rejets), `assert!(size_of <= 24)`, calcul budget `323_072_384 B`, round-trip JSON des `12` variantes `ExecutionRecord`, zéro `NaN`/`Inf`, arithmétique `SignedDecimal` (`-0 == +0`) |
| **`Lot 4C`** | `crates/engine-core` partie 2 : `clock.rs`, `leadlag.rs`, `markout.rs`, `role_allocator.rs`, `pricing.rs`, `strategy.rs`, `risk.rs`, `order_sm.rs`, `reconcile.rs`, `private_trades.rs` | Tests unitaires purs : `theta_h` / Nit 3 (skew positif fort, `2*mad_h_ms` infini, `uncalibrated`), `W_lead`/`w_zero_eps`/`Pause` + `reduce_only`, `SE_block` pondéré & petit effectif `cvar_05`, `offset_ppm` floor/ceil exact, Palier 1/2 + bascule de signe, anti-churn défensif, `post_fill`/`local_jump` signes opposés, `WAP`/`drift_base`/`drift_quote` (`cmp_mul` fail-closed), `local_reservations (a)-(d)`, matrice `REQ-EXE-005` (`PendingReplace 1..5`), `private_trades` (`cutoff_ms`, `evicted_count > 0`, précondition `start_date < f` en `calibrated` et `uncalibrated`, `R1`/`R2`, voies `(i)`/`(ii)`, `terminal_deadline_ms`) |
| **`Lot 4D`** | `crates/engine` partie 1 : `env_loader.rs`, `raw_private_trades.rs`, `sink.rs`, `wal.rs`, `replay_scan.rs`, `bootstrap.rs`, `cli.rs` | `cargo tree -e features -i sha2`, chargeur `.env` strict (`REVX_BASE_URL=` vide rejeté, zéro repli `std::env::var`, `HOME` `~/`), `sub_account_id` `sa_<32 hex>` domaine séparé, `parse_retry_after_ms` local, `set_sensitive(true)` API key & signature, `ReplaceOrder` jamais `Some(vec![])`, `File::try_lock()` conflit `.exec.lock`, `session_id` 38 chars & tri numérique `seq_id: u64`, rejet tronqué/corrompu, Nit 1 (`sub_account_id`), Nit 2 (`--ack-quarantine <LABEL>:<SYMBOL>`), `sync_data()` découplé (`periodic_fsync`) + immédiat sur `StickyLatch*` |
| **`Lot 4E`** | `crates/engine` partie 2 : `actor.rs`, `startup.rs`, `runtime.rs`, `main.rs`, `tests/wiremock_engine.rs`, `tests/replay_determinism.rs`, `tests/live_probe_private_trades.rs` (`#[ignore]`) | `wiremock` : étapes `1..7`, **`GlobalKillSwitch` bloqué à l'étape 4**, **test dédié Nit 4** (`--ack-kill-switch` + `startup_orphan_policy = quarantine` avec orphelin actif), `429` cooldown partagé, single-flight `balances()`/`private_trades()`, `504`/`408`/`418`/`500` réconciliés, `404` sticky `place_order`/`private_trades`, `400/409/422` & JSON invalide sticky sub-account, `Fatal` (`3xx/401/403`) sticky, `DryRunOrderSink` `0` mutateur, arrêt concurrent `<= 10 s` + scan final, double `--replay` identique |
| **`Lot 4F`** | Qualification offline/shadow Gates `A -> B -> C` sur `titan` (`cargo build --release -p engine`) | Gate A (`--replay` 24 h, déterminisme, RSS `< 512 MiB`, zéro fill/PnL simulé) ; Gate B (`--dry-run` 2–6 h, `0` mutateur, SLA `p99 < 5 ms`, `shadow_sell`, RSS `< 512 MiB`, *liveness* `R2` `±1 ms`) ; Gate C (capture multi-jours `48–72 h` walk-forward) |

### 7.2 Protocole opératoire Gates `D0a -> D0b -> D1 -> D2` (`titan` NVMe local uniquement)

- **Prérequis système (obligatoires avant tout `--live-micro`) :**
  1. `<out_dir>` placé sur NVMe local `titan` (ex. `/srv/titan/data/revx-exec`), **jamais** sur un montage NFS.
  2. Unité `systemd` (si utilisée en Gate D1/D2) déclarant impérativement **`Restart=no`** afin qu'aucune boucle de redémarrage ne masque un latch *sticky* actif.
  3. Secrets/clés externes exclusivement dans `../local_bots/` passés via `--feed <LABEL>:<SYMBOL>:<ENV_FILE>` (jamais lus/journalisés).
- **Checklist `D0a` (smoke live passif, `1` ordre profond `5–10 %` hors BBO, `~min_notional`) :**
  - [ ] Inspection expurgée de `order(v1_venue_order_id)` / `active_orders` / `historical_orders` / `balances` confirmant l'égalité exacte de l'écho `execution_instructions` avec `cfg.post_only_instruction` sur `POST` (`place_order`, suffisant pour `CancelThenPlace`).
  - [ ] Vérification séparée de `PUT replace_order` via `order(v2_venue_order_id)` (requis **uniquement** pour `requote_mode = Replace`) et sort de `V1` sur `422`.
  - [ ] Vérification `price_step` réel vs `price_step_fallback` (`price_step_override` ou `--confirm-price-step-verified`).
  - [ ] `cancel_order` vérifié absent via `active_orders`.
- **Checklist `D0b` (uniquement après `D0a` `POST` validé) :**
  - [ ] Sonde croisante plafonnée à `min_order_size_quote` prouvant le rejet anti-croisement `post_only` (coût taker pire cas `<= min_order_size_quote * 0.0009`).
  - [ ] Exécution du test sonde `#[ignore]` `live_probe_private_trades` (`GET /1.0/trades/private/{symbol}` + `order()`/`historical_orders()`, sortie strictement limitée aux noms de champs, types JSON, devise frais, rôle `maker/taker`, polarité `Trade.side`, présence `order_id`/`client_order_id`, zéro payload brut).
  - [ ] Résolution runtime frais/rôle : `order()`/`historical_orders()` prioritaire, sinon `RawPrivateTradesAdapter` ; **frais non nul ou en devise `base` sans source parsable ⇒ `NO-GO` Gate D1**.
  - [ ] Validation empirique de `venue_indexing_lag_ms + max_skew_err_ms <= eff_overlap_ms`.
- **Checklist `D1` (`--live-micro` mono-paire quotée / `1` sub-account + flux `--sensor-feed` `SensorOnly`) :**
  - [ ] `--confirm-post-only-verified` (permanent), `--confirm-price-step-verified` (si `price_step_fallback == true` sans override), `--out-dir /srv/titan/data/revx-exec`, `--startup-orphan-policy quarantine`.
  - [ ] `min_lot_notional <= max_order_notional_quote` dans `[0.2, 1.0]`, `max_abs_inventory_quote <= 5.0`, `max_daily_loss_quote <= 0.50` (en devise `quote` homogène).
  - [ ] Vérification Nit 1 dans `exec-*.ndjson` : `sub_account_id: Some("sa_<32 hex>")` sur tous les événements scopés sub-account/paire, `None` uniquement sur les globaux.
  - [ ] `0` fill taker, `0` ordre résiduel, `0` écart de réconciliation, markout propre `1/5/15/60 s` et frais vérifiés.
- **Checklist `D2` (`--live-micro` multi-paires, `1` paire/sub-account recommandé) :**
  - [ ] Uniquement après validation écrite de `D1` ; montée en charge progressive par paire ; `cancel_all_orders()` interdit en multi-paires par sub-account (`--allow-killswitch-cancel-all` et `--cancel-all-on-shutdown-fallback` réservés aux sub-accounts mono-paire vérifiés).

```bash
# Exemple d'invocation Gate D1 sur titan (NVMe local, placeholders neutres, Restart=no côté systemd)
/srv/titan/cargo-shared/target/release/engine \
  --live-micro \
  --config /srv/titan/config/engine-d1.json \
  --feed <FEED_LABEL>:<SYMBOL>:<ENV_FILE> \
  --sensor-feed <SENSOR_LABEL>:<LEADER_SYMBOL>:<SENSOR_ENV_FILE> \
  --out-dir /srv/titan/data/revx-exec \
  --startup-orphan-policy quarantine \
  --wal-sync-mode periodic_fsync \
  --wal-sync-interval-ms 250 \
  --post-only-instruction <VERIFIED_POST_ONLY_LITERAL> \
  --confirm-post-only-verified
```
