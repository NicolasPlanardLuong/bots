# `ARCHITECTURE.md` — Plan d'implémentation exécutable Phase 3 (`trading_bot`)

- **Statut :** Architecture exécutable Phase 3 (alignée à 100 % sur [`SPEC.md`](SPEC.md), 45/45 `REQ-*`)
- **Date :** `2026-12-17`
- **Cible d'exécution :** `titan` (`riscv64gc` sans RVV), workspace Rust `edition = "2024"`, `resolver = "3"`, `unsafe_code = "forbid"`
- **Références normatives :** [`SPEC.md`](SPEC.md), [`AGENTS.md`](AGENTS.md), [`docs/revx-client.md`](docs/revx-client.md), [`docs/STATE.md`](docs/STATE.md)

---

## 1. DAG du workspace & politique de dépendances

### 1.1 Graphe acyclique des 4 crates (`REQ-OPS-001`, `REQ-OPS-002`)

```text
                  ┌──────────────────────────────────────┐
                  │         crates/domain (0.1.0)        │
                  │  default = [] (pur std, 0 dép. ext.) │
                  │  feature serde = ["dep:serde"]       │
                  └─────────▲──────────────────▲─────────┘
                            │ (serde)          │ (serde)
              ┌─────────────┴────┐        ┌────┴─────────────────┐
              │ crates/observer  │        │  crates/diagnostics  │
              │    (0.1.0, bin)  │        │     (0.1.0, bin)     │
              └─────────┬────────┘        └──────────────────────┘
                        │                    (serde, serde_json ;
                        ▼                     zéro réseau/revx-client)
              ┌──────────────────┐
              │ crates/revx-     │
              │ client (0.1.0)   │
              │     [GELÉ]       │
              └──────────────────┘
```

- **Acyclicité stricte :** `domain` et `revx-client` sont des feuilles sans dépendance interne ; `observer` dépend de `domain` (feature `serde`) et `revx-client` ; `diagnostics` dépend uniquement de `domain` (feature `serde`). Aucune dépendance croisée entre `observer` et `diagnostics`, ni de `diagnostics` vers `revx-client`.
- **Frontières gelées :** `crates/revx-client/` et `docs/revx-client.md` restent strictement intacts (`just check-frozen`).

### 1.2 Manifestes exacts, features et preuve `Cargo.lock`

Le manifeste racine [`Cargo.toml`](Cargo.toml) conserve `resolver = "3"`, `members = ["crates/*"]`, `[workspace.package] edition = "2024"` et `[workspace.lints.rust] unsafe_code = "forbid"`. Chaque nouvelle crate déclare `[lints] workspace = true` et place `#![forbid(unsafe_code)]` en tête de son fichier racine (`lib.rs` / `main.rs`).

1. **`crates/domain/Cargo.toml`** (`REQ-DOM-001`, `REQ-DOM-013`, `REQ-OPS-001`) :
   ```toml
   [package]
   name = "domain"
   version = "0.1.0"
   edition.workspace = true

   [features]
   default = []
   serde = ["dep:serde"]

   [dependencies]
   serde = { version = "1", features = ["derive"], optional = true }

   [dev-dependencies]
   serde_json = "1"

   [lints]
   workspace = true
   ```
   - `cargo tree -p domain --no-default-features -e normal` contient **0 dépendance externe** (prouvé par compilation et exécution de `cargo test -p domain --no-default-features`).
   - `serde` (`1.0.230`, incluant `serde_derive` `1.0.230`) et `serde_json` (`1.0.157`, utilisé uniquement dans les tests `#[cfg(feature = "serde")]` via `--all-features`) sont déjà verrouillés dans `Cargo.lock`.

2. **`crates/observer/Cargo.toml`** (`REQ-OBS-001..012`, `REQ-OPS-001`, `REQ-OPS-005`) :
   ```toml
   [package]
   name = "observer"
   version = "0.1.0"
   edition.workspace = true

   [dependencies]
   domain = { path = "../domain", features = ["serde"] }
   revx-client = { path = "../revx-client" }
   serde = { version = "1", features = ["derive"] }
   serde_json = "1"
   tokio = { version = "1", features = ["macros", "rt-multi-thread", "sync", "time", "signal"] }

   [dev-dependencies]
   wiremock = "0.6"

   [lints]
   workspace = true
   ```
   - `tokio` (`1.54.2`), `serde` (`1.0.230`), `serde_json` (`1.0.157`) et `wiremock` (`0.6.5`) sont déjà verrouillés dans `Cargo.lock`.
   - Le parseur CLI utilise `std::env::args()` (zéro `clap`/`lexopt`), et le contrôle disque utilise `df -Pk` en pur `std` (zéro crate système/disque).

3. **`crates/diagnostics/Cargo.toml`** (`REQ-DIA-001`, `REQ-OPS-001`) :
   ```toml
   [package]
   name = "diagnostics"
   version = "0.1.0"
   edition.workspace = true

   [dependencies]
   domain = { path = "../domain", features = ["serde"] }
   serde = { version = "1", features = ["derive"] }
   serde_json = "1"

   [lints]
   workspace = true
   ```
   - Zéro dépendance réseau, zéro `tokio`, zéro `revx-client` ; parseur CLI manuel `std::env::args()` et PRNG interne `SplitMix64`.

4. **Impact exact sur `Cargo.lock` & conformité `deny.toml` :**
   - `Cargo.lock` contient actuellement `199` paquets verrouillés.
   - Sur `tokio = "1.54.2"` avec cible Linux Unix (`titan`), l'ajout de la seule feature `signal` (en plus de `macros`, `rt-multi-thread`, `sync`, `time` déjà présents) ajoute **une unique nouvelle crate transitive** : `signal-hook-registry` (licence `Apache-2.0 OR MIT`, conforme aux licences autorisées de [`deny.toml`](deny.toml), source `crates.io-index` uniquement).
   - **`.gitignore` (Lot 3A) :** ajout explicite de `/data/` en Phase 3 afin d'exclure hors-Git l'arborescence de captures `data/revx-observe/` (`REQ-OBS-001`, `SPEC.md` §1.1).

---

## 2. Architecture interne de `crates/domain`

### 2.1 Arborescence des modules et responsabilités

```text
crates/domain/src/
├── lib.rs       //! #![forbid(unsafe_code)] ; ré-exportations publiques & SCHEMA_VERSION (REQ-DOM-001, REQ-DOM-011)
├── error.rs     //! DomainError typé pour parsing, arithmétique, paires et règles (REQ-DOM-003..010)
├── u256.rs      //! Arithmétique entière 256 bits pur std sans unsafe pour calculs intermédiaires exacts (REQ-DOM-005, REQ-DOM-006)
├── decimal.rs   //! FixedDecimal (mantissa u128, scale u8 <= 28), normalisation canonique, RoundingMode (REQ-DOM-002..007)
├── pair.rs      //! TradingPair normalisant "BASE-QUOTE" / "BASE/QUOTE" (REQ-DOM-008)
├── rules.rs     //! PairRules, PairStatus, quantize_* et validate_order_bounds (REQ-DOM-009, REQ-DOM-010)
└── record.rs    //! Contrat NDJSON schema_version=1 : RecordEnvelope et ObservationRecord (REQ-DOM-011..013)
```

### 2.2 Signatures Rust exactes des types publics (`REQ-DOM-001..013`)

#### `error.rs` (`REQ-DOM-003`, `REQ-DOM-005`, `REQ-DOM-006`, `REQ-DOM-008`, `REQ-DOM-010`)
```rust
//! Erreurs typées de validation et d'arithmétique exacte du domaine (`REQ-DOM-*`).

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DomainError {
    EmptyDecimal,
    InvalidDecimalFormat,
    ZeroNotAllowed,
    ScaleOverflow,
    Overflow,
    Underflow,
    DivisionByZero,
    InvalidTradingPair,
    InvalidPairRules(&'static str),
    InactivePair,
    UnalignedPrice,
    UnalignedSize,
    BelowMinOrderSize,
    BelowMinNotional,
}
impl std::fmt::Display for DomainError { /* ... */ }
impl std::error::Error for DomainError {}
```

#### `decimal.rs` (`REQ-DOM-002`..`REQ-DOM-007`)
```rust
//! Représentation décimale exacte `FixedDecimal` et modes d'arrondi (`REQ-DOM-002..007`).

pub const MAX_DECIMAL_SCALE: u8 = 28;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RoundingMode {
    Floor,
    Ceil,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct FixedDecimal {
    mantissa: u128,
    scale: u8, // invariant structurel : scale <= 28 et normalisation canonique immédiate
}

impl FixedDecimal {
    pub const ZERO: Self = Self { mantissa: 0, scale: 0 };

    pub fn from_parts(mantissa: u128, scale: u8) -> Result<Self, DomainError>;
    pub fn parse(s: &str) -> Result<Self, DomainError>;          // REQ-DOM-003 (strict, sans .trim())
    pub fn parse_positive(s: &str) -> Result<Self, DomainError>; // REQ-DOM-003 (> 0)
    pub const fn mantissa(&self) -> u128;
    pub const fn scale(&self) -> u8;
    pub const fn is_zero(&self) -> bool;
    pub fn to_canonical_string(&self) -> String;                 // REQ-DOM-004
    pub fn to_f64_approx(&self) -> f64;                          // REQ-DOM-007 (sens unique uniquement)

    pub fn checked_add(self, rhs: Self) -> Result<Self, DomainError>;                      // REQ-DOM-005
    pub fn checked_sub(self, rhs: Self) -> Result<Self, DomainError>;                      // REQ-DOM-005
    pub fn checked_mul(self, rhs: Self) -> Result<Self, DomainError>;                      // REQ-DOM-005
    pub fn checked_mul_rounded(self, rhs: Self, scale_out: u8, mode: RoundingMode) -> Result<Self, DomainError>;
    pub fn checked_div(self, rhs: Self, scale_out: u8, mode: RoundingMode) -> Result<Self, DomainError>;
    pub fn quantize(self, step: Self, mode: RoundingMode) -> Result<Self, DomainError>;    // REQ-DOM-006
}
// + impl fmt::Display (délègue à to_canonical_string)
// + #[cfg(feature = "serde")] impl Serialize, Deserialize (via chaîne canonique & parse strict)
// Interdiction absolue : aucun from_f64 / From<f64> / TryFrom<f64> (REQ-DOM-007).
```
- **Invariants de parsing (`REQ-DOM-003`, `HYP-11`) :** rejet immédiat si `s.is_empty()`, si présence d'espaces/caractères de contrôle, si `s.starts_with('.')` ou `s.ends_with('.')`, si tout octet n'est pas dans `b'0'..=b'9' | b'.'`, si plus d'un `'.'`, ou si le nombre de chiffres après `'.'` dépasse `28`. Accumulation vérifiée `mantissa = mantissa.checked_mul(10)?.checked_add(digit)?`. Normalisation immédiate : tant que `scale > 0 && mantissa % 10 == 0`, diviser `mantissa` par `10` et décrémenter `scale` (si `mantissa == 0`, `scale = 0`).

#### `pair.rs` (`REQ-DOM-008`)
```rust
//! Identifiant canonique de paire `TradingPair` ("BASE-QUOTE" / "BASE/QUOTE", `REQ-DOM-008`).

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TradingPair {
    base: String,  // ASCII majuscule alphanumérique non vide
    quote: String, // ASCII majuscule alphanumérique non vide
}

impl TradingPair {
    pub fn parse(s: &str) -> Result<Self, DomainError>;
    pub fn base(&self) -> &str;
    pub fn quote(&self) -> &str;
    pub fn as_hyphenated(&self) -> String; // "BASE-QUOTE" attendu par revx_client::Client
    pub fn as_slash(&self) -> String;      // "BASE/QUOTE"
}
// + Display -> as_hyphenated(), #[cfg(feature = "serde")] Serialize/Deserialize via as_hyphenated / parse
```

#### `rules.rs` (`REQ-DOM-009`, `REQ-DOM-010`)
```rust
//! Règles d'instrument `PairRules` et opérateurs de quantification d'ordre (`REQ-DOM-009..010`).

#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum PairStatus {
    Active,
    Inactive,
    Unknown(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct PairRules {
    pub pair: TradingPair,
    pub base_step: FixedDecimal,
    pub price_step: FixedDecimal,
    pub quote_step: FixedDecimal,
    pub min_order_size: FixedDecimal,
    pub min_order_size_quote: FixedDecimal,
    pub price_step_fallback: bool,
    pub status: PairStatus,
}

impl PairRules {
    pub fn new(/* ... */) -> Result<Self, DomainError>; // vérifie base_step, price_step, quote_step > 0
    pub fn quantize_price(&self, price: FixedDecimal, mode: RoundingMode) -> Result<FixedDecimal, DomainError>;
    pub fn quantize_base_size(&self, size: FixedDecimal, mode: RoundingMode) -> Result<FixedDecimal, DomainError>;
    pub fn quantize_quote_size(&self, size: FixedDecimal, mode: RoundingMode) -> Result<FixedDecimal, DomainError>;
    pub fn validate_order_bounds(&self, price: FixedDecimal, base_size: FixedDecimal) -> Result<(), DomainError>;
}
```
- **`validate_order_bounds` (`REQ-DOM-010`) :** vérifie dans l'ordre : `status == PairStatus::Active` (`InactivePair`), alignement exact `price % price_step == 0` via `U256` (`UnalignedPrice`), alignement exact `base_size % base_step == 0` (`UnalignedSize`), `base_size >= min_order_size` (`BelowMinOrderSize`), et notionnel `price * base_size >= min_order_size_quote` comparé sans débordement intermédiaire via `U256` (`BelowMinNotional`).

#### `record.rs` (`REQ-DOM-011`, `REQ-DOM-012`, `REQ-DOM-013`)
```rust
//! Contrat NDJSON versionné (`schema_version: 1`) entre `observer` et `diagnostics` (`REQ-DOM-011..013`).

pub const SCHEMA_VERSION: u16 = 1;

/// Alias documentaire correspondant au champ `record` de `RecordEnvelope`.
pub type RecordPayload = ObservationRecord;

#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct RecordEnvelope {
    pub schema_version: u16, // doit valoir SCHEMA_VERSION (1)
    pub session_id: String,  // non vide
    pub seq_id: u64,         // strictement croissant à partir de 1
    pub mono_us: u64,
    pub epoch_ms: u64,
    pub record: ObservationRecord,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(tag = "record_type", rename_all = "snake_case"))]
pub enum ObservationRecord {
    SessionStart {
        started_epoch_ms: u64,
        book_interval_ms: u64,
        trades_interval_ms: u64,
        health_interval_secs: u64,
        depth: u32,
        duration_secs: Option<u64>,
        fail_fast: bool,
        max_disk_bytes: u64,
        min_free_mib: u64,
        feeds: Vec<FeedMetadata>,
    },
    PairRulesSnapshot {
        feed_label: String,
        symbol: TradingPair,
        venue_ts_ms: Option<u64>,
        rules: PairRules,
        raw_payload_json: String,
    },
    AccountHealthProbe {
        feed_label: String,
        t_send_mono_us: u64,
        t_recv_mono_us: u64,
        t_send_epoch_ms: u64,
        t_recv_epoch_ms: u64,
        balances: HealthBalancesResult,
        active_orders: HealthOrdersResult,
    },
    OrderBookSample {
        feed_label: String,
        symbol: TradingPair,
        tick_seq_id: u64,
        t_tick_mono_us: u64,
        t_send_mono_us: u64,
        t_recv_mono_us: u64,
        t_send_epoch_ms: u64,
        t_recv_epoch_ms: u64,
        venue_ts_ms: Option<u64>,
        depth_limit: u32,
        bids: Vec<BookLevelRecord>,
        asks: Vec<BookLevelRecord>,
    },
    TradeSample {
        feed_label: String,
        symbol: TradingPair,
        t_send_mono_us: u64,
        t_recv_mono_us: u64,
        t_send_epoch_ms: u64,
        t_recv_epoch_ms: u64,
        venue_ts_ms: Option<u64>,
        timestamp: u64,
        trade_id: Option<String>,
        price: String,
        quantity: String,
        side: Option<TradeSide>,
        published_at: Option<u64>,
    },
    TransportErrorEvent {
        feed_label: String,
        symbol: Option<TradingPair>,
        endpoint: String,
        t_send_mono_us: u64,
        t_err_mono_us: u64,
        t_err_epoch_ms: u64,
        rtt_us: u64,
        error_kind: String,
        http_status: Option<u16>,
        retry_after_ms: Option<u64>,
        message_redacted: String,
    },
    SessionEnd {
        ended_epoch_ms: u64,
        shutdown_reason: ShutdownReason,
        total_records: u64,
        dropped_records: u64,
        fatal_feeds_count: u32,
        skipped_ticks: u64,
        error_counts: ErrorCountSummary,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct FeedMetadata { pub label: String, pub symbol: TradingPair }

#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct HealthBalancesResult {
    pub ok: bool,
    pub rtt_us: u64,
    pub entries_count: Option<u64>,
    pub error_kind: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct HealthOrdersResult {
    pub ok: bool,
    pub rtt_us: u64,
    pub order_count: Option<u64>,
    pub error_kind: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct BookLevelRecord {
    pub price: String,
    pub quantity: String,
    pub order_count: Option<String>,
    pub published_at: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(rename_all = "lowercase"))]
pub enum TradeSide { Buy, Sell, Unknown }

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(rename_all = "snake_case"))]
pub enum ShutdownReason {
    CompletedDuration,
    SignalInterrupt,
    AllFeedsFatal,
    FailFastFatal,
    DiskLimitReached,
    WriterIoError,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ErrorCountSummary {
    pub fatal: u64,
    pub rate_limited: u64,
    pub transient: u64,
    pub ambiguous_execution: u64,
    pub order_rejected: u64,
    pub invalid_request: u64,
    pub pagination_truncated: u64,
}
```

### 2.3 Algorithme exact de `U256` pur `std` (`crates/domain/src/u256.rs`)

- **Représentation :** `pub(crate) struct U256([u64; 4]);` en little-endian (`limbs[0]` = poids faible, `limbs[3]` = poids fort), zéro `unsafe`, zéro allocation.
- **Primaires exactes :**
  1. `from_u128(v: u128) -> Self`: `[v as u64, (v >> 64) as u64, 0, 0]`.
  2. `to_u128(self) -> Option<u128>`: retourne `Some(((self.0[1] as u128) << 64) | (self.0[0] as u128))` ssi `self.0[2] == 0 && self.0[3] == 0`, sinon `None` (`DomainError::Overflow`).
  3. `mul_u128(a: u128, b: u128) -> Self`: décomposition en 2×2 mots `u64` (`a = a_lo + 2^64 a_hi`, `b = b_lo + 2^64 b_hi`), 4 multiplications `u128` avec propagation exacte de retenue dans `[u64; 4]` (ne déborde jamais car $(2^{128}-1)^2 < 2^{256}$).
  4. `checked_mul_u128_u256(a: U256, b: u128) -> Result<Self, DomainError>`: produit exact `4 × 2` mots `u64`, retournant `Err(DomainError::Overflow)` si un mot de poids $\ge 256$ est non nul.
  5. `div_rem_u256(num: U256, den: U256) -> Result<(U256, U256), DomainError>`: si `den.is_zero()` -> `Err(DivisionByZero)`. Division longue binaire sur 256 itérations (`i = (0..256).rev()`): décalage gauche d'un bit de `rem` avec injection du bit `i` de `num`, puis si `rem >= den`, `rem -= den` et écriture du bit `i` dans `quot`. Complexité bornée constante ($O(256)$ opérations élémentaires), sans aucun raccourci risqué ni division flottante.
  6. `div_rem_u64(self, d: u64) -> (Self, u64)`: division rapide limb-par-limb (de `limbs[3]` à `limbs[0]`) pour `d = 10`.
- **Réduction par 10, arrondi & détection `ScaleOverflow`/`Overflow` :**
  - `normalize_u256(mut val: U256, mut scale: u16) -> Result<FixedDecimal, DomainError>`:
    1. Si `val.is_zero()`, retourner `Ok(FixedDecimal::ZERO)`.
    2. Tant que `scale > 0`: calculer `(q, rem) = val.div_rem_u64(10)`; si `rem == 0`, `val = q; scale -= 1;` sinon `break`.
    3. Si `scale > 28` -> `Err(DomainError::ScaleOverflow)`.
    4. `let mantissa = val.to_u128().ok_or(DomainError::Overflow)?;`
    5. Retourner `Ok(FixedDecimal { mantissa, scale: scale as u8 })`.
  - **`checked_mul` :** `prod = U256::mul_u128(lhs.mantissa, rhs.mantissa)`, `scale = lhs.scale as u16 + rhs.scale as u16`, appel direct à `normalize_u256(prod, scale)` (prouvant que la réduction des zéros traînants s'effectue avant le test `scale <= 28` et `mantissa <= u128::MAX`).
  - **`checked_mul_rounded(rhs, scale_out, mode)` :** vérifie `scale_out <= 28` (`ScaleOverflow`), calcule `prod = mul_u128`, `raw_scale = lhs.scale + rhs.scale`. Si `raw_scale <= scale_out`, multiplie `prod` par $10^{\text{scale\_out} - \text{raw\_scale}}$ via `checked_mul_u128_u256`; si `raw_scale > scale_out`, divise `prod` par $10^{\text{raw\_scale} - \text{scale\_out}}$ ($\le 10^{56} < 2^{187} < 2^{256}$) via `div_rem_u256` et ajoute `1` si `mode == RoundingMode::Ceil && !rem.is_zero()`, puis appelle `normalize_u256(..., scale_out as u16)`.
  - **`checked_div(rhs, scale_out, mode)` :** rejette `rhs.is_zero()` (`DivisionByZero`) et `scale_out > 28` (`ScaleOverflow`). Calcule `shift = (scale_out as i32) + (rhs.scale as i32) - (lhs.scale as i32)` ($\in [-28, +56]$):
    - si `shift < 0` : `den = U256::mul_u128(rhs.mantissa, 10u128.pow((-shift) as u32))` ($\le 2^{222} < 2^{256}$), `(q, r) = div_rem_u256(from_u128(lhs.mantissa), den)`, arrondi `Ceil` si `!r.is_zero()`, puis `normalize_u256(q, scale_out as u16)`;
    - si `shift >= 0` : décomposition par blocs décimaux sûrs pour éviter tout faux débordement de `lhs.mantissa * 10^56`: `(q0, r0) = div_rem_u256(from_u128(lhs.mantissa), from_u128(rhs.mantissa))`, multiplication vérifiée de `q0` par $10^{\text{shift}}$, puis au plus 2 passes de reste ($k_1 = \min(\text{shift}, 38)$ et $k_2 = \text{shift} - k_1 \le 18$, car $r_i \cdot 10^{38} < 2^{128} \cdot 2^{127} = 2^{255} < 2^{256}$ garanti sans débordement `U256`), arrondi `Ceil` si reste final non nul, et `normalize_u256(..., scale_out as u16)`.
  - **`quantize(step, mode)` :** aligne `lhs` et `step` à `common_scale = lhs.scale.max(step.scale)` ($\le 28$, produits $\le 2^{222} < 2^{256}$), calcule `(q, r) = div_rem_u256(a, b)`, incrémente `q` si `Ceil && !r.is_zero()`, recalcule `aligned = checked_mul_u256(q, b)?`, puis `normalize_u256(aligned, common_scale as u16)`.

---

## 3. Architecture interne de `crates/observer`

### 3.1 Arborescence des modules

```text
crates/observer/
├── Cargo.toml
├── src/
│   ├── lib.rs           //! #![forbid(unsafe_code)] ; modules internes exposés aux tests d'intégration
│   ├── main.rs          //! Point d'entrée Tokio, orchestration démarrage/arrêt <= 5s, code de sortie (REQ-OBS-002..012)
│   ├── cli.rs           //! Parseur manuel std::env::args() et validation pré-réseau (REQ-OBS-001, REQ-OBS-002)
│   ├── pairs_parser.rs  //! Extraction tolérante des 4 layouts JSON de pairs() sans f64 (REQ-DOM-009, REQ-OBS-005)
│   ├── disk.rs          //! Garde disque std::fs::create_dir_all + df -Pk (REQ-OBS-011)
│   ├── feed.rs          //! FeedRuntime (Client + cooldown_until_mono_us) & boucles order_book/trades/health (REQ-OBS-003..009)
│   ├── trades_dedup.rs  //! Déduplication bornée (60s / 100k entrées) ensemble + multiset sans trade_id (REQ-OBS-007)
│   ├── writer.rs        //! Écrivain NDJSON unique, canaux ctrl/data, rotation horaire UTC, flush & --max-disk-bytes (REQ-OBS-010, REQ-OBS-011)
│   └── redact.rs        //! Mapping revx_client::Error -> ErrorKind & message_redacted sans fuite de secrets (REQ-OBS-008, REQ-OBS-009)
└── tests/
    └── wiremock_observer.rs //! Suite d'intégration wiremock (REQ-OPS-005)
```

### 3.2 Diagramme de concurrence Tokio & topologie des tâches et canaux

```text
[SIGINT / SIGTERM / Duration / Fatal / DiskLimit]
        │
        ▼ (watch::Sender<Option<ShutdownReason>>)
┌──────────────────────────────────────────────────────────────────────┐
│                   Signal global d'annulation                         │
└──┬───────────────────────┬──────────────────────────┬────────────────┘
   │                       │                          │
   ▼                       ▼ (par --feed i = 1..N)    ▼
[Ticker maître]       ┌────────────────────────────────┐   ┌───────────────────────────┐
interval(--book-      │ Arc<FeedRuntime>               │   │ Tâche Writer unique       │
  interval-ms)        │  - client: revx_client::Client │   │  - ctrl_rx (mpsc::channel │
SkippedTicks          │  - cooldown_until_mono_us:     │   │    fiable, cap=64)        │
   │                  │      AtomicU64                 │   │  - data_rx (mpsc::channel │
   ▼ watch::Sender    │  - fatal: AtomicBool           │   │    borné, cap=4096)       │
(tick_seq_id,         └──┬────────────┬────────────┬───┘   │  - seq_id: 1..            │
 t_tick_mono_us)         │            │            │       │  - rotation YYYYMMDD-HH   │
   ├──────────────► [order_book]  [trades]     [health]    │  - flush <=1000ms / <=64  │
   │ (non bloquant,   worker       worker       worker     │  - suivi --max-disk-bytes │
   │  skipped_ticks)     │            │            │       └─────────────▲─────────────┘
   │                     └────────────┴─────┬──────┘                     │
   │                            try_send()  │                            │
   └────────────────────────────────────────┴────────────────────────────┘
                 (si plein : shared.dropped_records.fetch_add(1))
```

1. **Ticker maître & `watch` (`REQ-OBS-006`) :** une tâche unique cadencée par `tokio::time::interval` (`MissedTickBehavior::Skip`) incrémente `tick_seq_id` (`1..`) et publie `(tick_seq_id, t_tick_mono_us)` via `tokio::sync::watch`. Chaque worker `order_book` compare le nouveau `tick_seq_id` au dernier traité (`last_seq`); si `tick_seq_id > last_seq + 1` (parce que le worker était en requête lente, cooldown `429` ou backoff), il ajoute `(tick_seq_id - last_seq - 1)` à son compteur atomique `skipped_ticks`. Aucun worker lent ne bloque jamais le ticker ni les autres flux.
2. **Isolation par `--feed` (`REQ-OBS-003`, `REQ-OBS-009`) :**
   - Chaque `--feed <LABEL>:<SYMBOL>:<ENV_FILE>` instancie son propre `revx_client::Client` via `Client::from_env_file_with_config(&env_file, ClientConfig { connect_timeout: 3s, request_timeout: 5s, tcp_nodelay: true, .. })`. Aucun appel `std::env::set_var`/`remove_var` n'existe.
   - `Arc<FeedRuntime>` partage le `Client` cloné (préservant le pool HTTP keep-alive du sub-account) et `cooldown_until_mono_us: AtomicU64` entre ses 3 tâches indépendantes (`order_book`, `trades`, `health`).
   - Sur `ErrorKind::RateLimited` (HTTP `429`), toute tâche du flux met à jour `cooldown_until_mono_us.fetch_max(now_mono_us + wait_us, Ordering::Relaxed)` avec `wait = err.retry_after().unwrap_or(250 ms)`. Avant chaque requête réseau, les 3 tâches vérifient `cooldown_until_mono_us` et dorment jusqu'à expiration via `select_cancellable_sleep(...)`.
   - Sur `ErrorKind::Transient` ou `ErrorKind::AmbiguousExecution` (appels `GET` idempotents), la tâche applique un backoff exponentiel avec jitter déterministe/léger (`200 ms * 2^attempt`, plafonné à `10_000 ms`, remis à `0` dès le premier succès sur le flux).
   - Sur `ErrorKind::Fatal`, la tâche marque `feed.fatal.store(true)` et interrompt les 3 tâches du flux ; si `--fail-fast` est actif, déclenchement immédiat de `ShutdownReason::FailFastFatal`, sinon déclenchement de `ShutdownReason::AllFeedsFatal` uniquement lorsque `fatal_feeds_count == total_feeds`.
   - **Garantie lecture seule (`REQ-OBS-004`) :** seuls `pairs()`, `order_book()`, `trades()`, `balances()` et `active_orders()` sont appelés dans tout `crates/observer`.
3. **Écrivain NDJSON unique & double canal (`REQ-OBS-010`, `REQ-OBS-011`) :**
   - **Canal fiable (`ctrl_tx`, capacité `64`, `.send().await`) :** réservé aux enregistrements critiques `SessionStart`, `PairRulesSnapshot` et `SessionEnd` (jamais droppés).
   - **Canal borné (`data_tx`, capacité `4096`, `.try_send()`) :** réservé aux `OrderBookSample`, `TradeSample`, `AccountHealthProbe` et `TransportErrorEvent`. En cas de saturation, l'émetteur incrémente `shared.dropped_records: AtomicU64` et poursuit sans bloquer.
   - **Rotation & durabilité :** l'écrivain assigne `seq_id` (`1..`), calcule le seau horaire UTC (`YYYYMMDD-HH.ndjson`) à partir de `epoch_ms` (`<out_dir>/<session_id>/YYYYMMDD-HH.ndjson`), flushe et ferme le fichier précédent avant d'ouvrir le nouveau lors du changement d'heure, flushe au plus toutes les `1000 ms` ou `64` lignes, et compte `bytes_written`. Dès que `bytes_written >= max_disk_bytes` (`12 GiB` par défaut), il notifie `ShutdownReason::DiskLimitReached`.
4. **Annulation immédiate & vidange `<= 5 s` (`REQ-OBS-012`) :** tous les `tokio::time::sleep` (ticks, cooldown `429`, backoff, trades, health) sont encapsulés dans un `tokio::select!` écoutant le `watch::Receiver` d'arrêt global. Dès déclenchement, plus aucune requête réseau n'est émise ; `main.rs` attend les tâches en vol sous `tokio::time::timeout(Duration::from_secs(5), ...)`, ferme `data_tx`, envoie `SessionEnd` sur `ctrl_tx.send().await`, attend la vidange finale de `writer.rs` et quitte avec un code non nul si `fatal_feeds_count > 0 || shutdown_reason == WriterIoError`.

### 3.3 Contrats de `pairs_parser.rs`, `disk.rs`, `trades_dedup.rs` et `redact.rs`

- **`pairs_parser.rs` (`REQ-DOM-009`, `REQ-OBS-005`) :**
  - Supporte les **4 layouts JSON** de `GET /1.0/configuration/pairs`: (1) objet racine indexé par `"BASE/QUOTE"` ou `"BASE-QUOTE"`, (2) objet sous `"data"` indexé par `"BASE/QUOTE"` ou `"BASE-QUOTE"`, (3) tableau racine d'objets cherché sur champ `symbol`/`pair`/`name` égal à `"BASE/QUOTE"` ou `"BASE-QUOTE"`, (4) tableau sous `"data"` cherché sur champ symbole.
  - Convertit chaque champ décimal depuis `Value::String(s)` directement ou `Value::Number(n)` via `n.to_string()` (jamais `as_f64()`), puis valide avec `FixedDecimal::parse` / `FixedDecimal::parse_positive`.
  - Résout `price_step` depuis `price_step` ou `tick_size`, sinon se replie explicitement sur `quote_step` en positionnant `price_step_fallback = true`. Valide `base_step > 0`, `price_step > 0`, `quote_step > 0`.
  - En phase d'initialisation (`REQ-OBS-005`), jusqu'à `5` tentatives sur `Transient` (`200, 400, 800, 1600, 3200 ms`) ou `RateLimited` (`retry_after().unwrap_or(250 ms)`), arrêt immédiat sur `Fatal`.
- **`disk.rs` (`REQ-OBS-011`) :**
  - Exécute `std::fs::create_dir_all(&out_dir)` puis `std::process::Command::new("df").args(["-Pk"]).arg(&out_dir)`.
  - Analyse la dernière ligne non vide de `stdout`, extrait la 4e colonne séparée par espaces (`Available` en blocs de 1024 octets), convertit en MiB (`avail_kib / 1024`) et refuse le démarrage si `< min_free_mib` (`2048` si `duration_secs >= 3600` ou `None`, sinon `256`) ou si `df` échoue / est illisible.
- **`trades_dedup.rs` (`REQ-OBS-007`) :**
  - Avant chaque appel `client.trades(symbol.as_hyphenated(), query)`, borne la requête : `start_date = watermark_ms.saturating_sub(5_000)` (initialisée à `session_start_epoch_ms.saturating_sub(60_000)`), `end_date = now_epoch_ms.max(start_date)`, et si `end_date - start_date > 2_592_000_000` alors `start_date = end_date - 2_592_000_000`. Pagination par `next_cursor` avec `limit = Some(100)` plafonnée à `MAX_TRADE_PAGES_PER_CYCLE = 10` (si `next_cursor.is_some()` au plafond : émission `TransportErrorEvent` avec `error_kind = "PaginationTruncated"` et incrément dans `ErrorCountSummary`).
  - `watermark_ms` progresse de façon monotone au maximum de `trade.timestamp` vu sur le cycle complet.
  - Cache borné à la fois à **`60_000 ms`** derrière `watermark_ms` et **`100_000` entrées** par flux (éviction FIFO via `VecDeque`) :
    - Si `trade.trade_id == Some(id)` : ensemble par `(timestamp, id)`.
    - Si `trade.trade_id == None` : compteur multiset par `(timestamp, price, quantity, side)` préservant les fills simultanés identiques (sur un cycle de poll, si le cache connaît multiplicité $k$ et que le cycle observe $m$ occurrences, les $\min(m, k)$ premières sont filtrées et les $\max(0, m - k)$ excédentaires sont émises et portent la multiplicité mémorisée à $\max(k, m)$).
- **`redact.rs` (`REQ-OBS-008`, `REQ-OBS-009`) :**
  - Transforme toute `revx_client::Error` en `(ErrorKind, Option<u16>, Option<u64>, message_redacted)` sans jamais formater `SigningKeyIo`, `EnvFile`, `Io`, `Request` URL/en-têtes ni `body_snippet` brut.
  - `message_redacted` ne contient qu'une étiquette normalisée (`"fatal_auth_or_config"`, `"rate_limited"`, `"http_error_<code>"`, `"network_timeout"`, `"network_connect"`, `"json_decode"`, `"invalid_request"`, `"pagination_truncated"`) et un filtre défensif rejette/remplace toute chaîne contenant `.env`, `.pem`, `.key`, `/`, `\`, `REVX_` ou `Bearer`.
  - `AccountHealthProbe` (`REQ-OBS-008`) accepte sur `client.balances()` aussi bien `Value::Array` que `{"data": [...]}` pour extraire uniquement `entries_count`, et `active_orders` uniquement `order_count` — jamais de soldes, devises ou `venue_order_id`.

---

## 4. Architecture interne de `crates/diagnostics`

### 4.1 Arborescence des modules

```text
crates/diagnostics/
├── Cargo.toml
├── src/
│   ├── lib.rs            //! #![forbid(unsafe_code)] ; ré-exportations internes pour tests synthétiques
│   ├── main.rs           //! Pipeline déterministe : ingest -> volets 1..8 -> report.md + report.json (REQ-DIA-001..012)
│   ├── cli.rs            //! Parseur manuel std::env::args() (--session-dir, --out-md, --out-json, --seed, --leader-symbol)
│   ├── ingest.rs         //! Streaming BufReader NDJSON, contrôle seq_id/troncature, sauts NTP, projection scalaire (REQ-DIA-002)
│   ├── clock.rs          //! Skew horaire θ_h / MAD_h, dérive, fraîcheur venue_ts_ms & changement BBO (REQ-DIA-004)
│   ├── stats.rs          //! Quantiles R-7, PRNG SplitMix64, Volet 1 RTT/Wi-Fi/429/erreurs (REQ-DIA-003, REQ-DIA-011)
│   ├── microstructure.rs //! Volets 3, 4, 5, 7 : gardes, spread, profondeur, VR(tau), trades/ACF, OBI_L (REQ-DIA-005..007, 009)
│   ├── markout.rs        //! Volet 6 : alignement pré-trade strict / uncalibrated, M_i(tau), bootstrap 10s (REQ-DIA-008)
│   ├── leadlag.rs        //! Volet 8 : corrélations croisées Δ, Hayashi-Yoshida décalé O(N_A+N_B), réaction post-leader (REQ-DIA-010)
│   └── report.rs         //! Sérialisation déterministe (BTreeMap/Vec triés, zéro NaN/Inf) Markdown + JSON (REQ-DIA-011, REQ-DIA-012)
└── tests/
    └── synthetic_diagnostics.rs //! Jeux synthétiques déterministes (REQ-OPS-004)
```

### 4.2 Streaming `BufReader` (`ingest.rs`) & budget RAM explicite `< 512 MiB` (`REQ-DIA-002`)

1. **Streaming ligne par ligne (`ingest.rs`) :**
   - Liste et trie lexicographiquement tous les fichiers `YYYYMMDD-HH.ndjson` dans `--session-dir` (`REQ-DIA-002`).
   - Lit chaque fichier via `std::io::BufReader::new(file).read_line(&mut line_buf)` en réutilisant un unique buffer `String` (`line_buf.clear()` à chaque itération) : zéro `String` retenu par snapshot en mémoire.
   - Valide `schema_version == 1` et la monotonicité stricte `seq_id > last_seq_id`.
   - Si la dernière ligne d'un fichier est tronquée ou échoue au parsing JSON (ex. arrêt brutal antérieur), incrémente `truncated_lines_count` et poursuit sans paniquer.
   - Détecte les sauts NTP par flux via `offset_ms = t_recv_epoch_ms as i128 - (t_recv_mono_us / 1000) as i128`: si `|offset_ms - prev_offset_ms| > 50`, incrémente `ntp_jumps_count`, positionne `FLAG_NTP_JUMP_BEFORE` et mémorise la plage monotone `[prev_t_recv_mono_us, t_recv_mono_us]` dans `ntp_jump_intervals: Vec<(u64, u64)>` afin d'exclure tout intervalle epoch $[t_i, t_i + \tau]$ traversant un saut NTP.
2. **Représentation scalaire compacte & calcul explicite du budget RAM (session 24 h = $1\,728\,000 \approx 1{,}73\text{ M}$ `OrderBookSample`) :**
   - `OrderBookSample` (jusqu'à 20 niveaux bid + 20 niveaux ask avec `String`) est immédiatement projeté dans `CompactBookRow` (stocké par flux dans `Vec<CompactBookRow>`, aucun tableau de niveaux ni `String`) :
     - `t_tick_mono_us: u64` (`8 B`)
     - `t_recv_mono_us: u64` (`8 B`)
     - `t_send_epoch_ms: u64` (`8 B`)
     - `t_recv_epoch_ms: u64` (`8 B`)
     - `venue_ts_ms: u64` (`8 B` — sentinelle `u64::MAX` si `None`)
     - `best_bid: f64` (`8 B`)
     - `best_ask: f64` (`8 B`)
     - `depth_bid_eur: [f32; 4]` (`16 B` — profondeurs cumulées EUR aux niveaux `1, 3, 5, 10`)
     - `depth_ask_eur: [f32; 4]` (`16 B` — profondeurs cumulées EUR aux niveaux `1, 3, 5, 10`)
     - `obi_1: f32` (`4 B`), `obi_5: f32` (`4 B`)
     - `order_count_bid_1: f32` (`4 B`, `f32::NAN` interne si absent — jamais émis dans les rapports), `order_count_ask_1: f32` (`4 B`)
     - `rtt_us: u32` (`4 B` — saturé à `u32::MAX`)
     - `flags: u8` (`1 B` — bits `VALID`, `CROSSED_OR_LOCKED`, `ZERO_PRICE`, `ONE_SIDED_OR_EMPTY`, `ZERO_VOLUME`, `HAS_VENUE_TS`, `NTP_JUMP_BEFORE`) + `3 B` alignement
     - **Taille exacte :** `size_of::<CompactBookRow>() = 56 + 48 + 4 + 4 = 112 octets`.
   - `TradeSample` est projeté en `CompactTradeRow`: `timestamp: u64` (`8 B`), `price: f64` (`8 B`), `quantity: f64` (`8 B`), `side_code: u8` (`1 B`) + `7 B` alignement = **`32 octets`**.
   - **Accumulateurs streaming `REQ-DIA-003` :**
     - `rtt_us`, gigue inter-ticks (`|Δt_tick_mono_us - book_interval_ms * 1000|`) et latence de déclenchement (`t_send_mono_us - t_tick_mono_us`) stockés par flux en `Vec<u32>` (`4 B` par échantillon).
     - Pics simultanés par `tick_seq_id` / fenêtre `<= 250 ms` (`max(2 * p95, 250 ms)`) : comme le seuil est toujours $\ge 250\text{ ms}$, seuls les événements avec `rtt_us > 250_000` peuvent être candidats ; un vecteur `SpikeCandidate` (`tick_seq_id: u64`, `t_send_mono_us: u64`, `rtt_us: u32`, `feed_idx: u8`, `24 octets`) ne collecte que ces dépassements (`< 1 MiB` nominal, `39.6 MiB` si 100 % des requêtes dépassaient `250 ms`).

| Poste mémoire (session 24 h, 4 flux) | Calcul exact | Empreinte nominale | Pire cas slack `Vec` (×2) |
| :--- | :--- | ---: | ---: |
| `CompactBookRow` ($1{,}728{,}000$ lignes) | $1\,728\,000 \times 112\text{ B}$ | `184,6 MiB` | `224,0 MiB` (`4 × 2^19`) |
| `CompactTradeRow` (hyp. haute $864\,000$ trades, 10/s) | $864\,000 \times 32\text{ B}$ | `26,4 MiB` | `32,0 MiB` |
| Accumulateurs streaming `REQ-DIA-003` (`rtt_us` déjà dans `CompactBookRow` + gigue + latence décl.) | $2 \times 1\,728\,000 \times 4\text{ B} + \text{spikes}$ | `13,8 MiB` | `53,4 MiB` (si 100 % spikes) |
| Buffers de travail (tri R-7 réutilisé, grilles `200ms`/`1s`, bootstrap) | `432k × 8 B × 2` | `6,6 MiB` | `10,0 MiB` |
| **Total pic RAM estimé** | | **`231,4 MiB`** | **`319,4 MiB` (`< 512 MiB`)** |

La marge sous le plafond de **`512 MiB`** dépasse `190 MiB` même sous doublement d'allocation `Vec` et scénario pathologique de pics.

### 4.3 Paramétrage CLI sans symbole hardcodé (`REQ-DIA-001`, `REQ-DIA-010`)

- Arguments acceptés par `cli.rs` via `std::env::args()` :
  - `--session-dir <PATH>` (obligatoire),
  - `--out-md <PATH>` (défaut `<session-dir>/report.md`),
  - `--out-json <PATH>` (défaut `<session-dir>/report.json`),
  - `--seed <U64>` (défaut `0x5EED_C0DE_2026_1217`),
  - `--leader-symbol <SYMBOL>` (optionnel, validé par `TradingPair::parse`, défaut = premier symbole déclaré dans `SessionStart.feeds` ; **zéro `"BTC-EUR"` codé en dur dans le code source Rust**).

### 4.4 Conception algorithmique des 8 volets (`REQ-DIA-003..012`)

1. **Règle transversale (`REQ-DIA-011`) :** tous les quantiles et coupures de déciles utilisent l'interpolation linéaire **Hyndman–Fan Type 7 (R-7)** : sur un vecteur trié $x_0 \le \dots \le x_{n-1}$, $h = p(n - 1)$, $k = \lfloor h \rfloor$, $f = h - k$, $Q_7(p) = x_k + f(x_{\min(k+1, n-1)} - x_k)$. Aucune métrique `previous-tick` n'utilise d'observation future $t' > t_{\text{cible}}$, et tout taux d'exclusion (`stale`, `crossed_or_locked`, `zero_price`, `zero_volume`, `ntp_jump`) est tracé sans jamais produire `NaN` ou `Inf` dans `report.rs`.
2. **Volet 1 (`stats.rs`, `REQ-DIA-003`) :** RTT par `(feed, endpoint)` (`p50, p90, p95, p99, p99.9, max`), `skipped_ticks`, `dropped_records`, gigue inter-ticks et latence de déclenchement, pics corrélés `>= 3` flux (`max(2 * p95, 250 ms)`) sur même `tick_seq_id` ou fenêtre `<= 250 ms`, décompte des `TransportErrorEvent` et `AccountHealthProbe`, et co-occurrence `429` entre flux distincts (`<= 1000 ms`) + distribution `retry_after_ms`.
3. **Volet 2 (`clock.rs`, `REQ-DIA-004`) :** pour chaque `venue_ts_ms: Some(v)`, $\text{skew}_k = \frac{t_{\text{send,epoch,ms}} + t_{\text{recv,epoch,ms}}}{2} - v_k$ ; quantiles R-7 (`min, p50, p95, p99, max`), $\text{MAD} = \operatorname{median}(|\text{skew}_k - \operatorname{median}(\text{skew})|)$, calibration horaire $\hat{\theta}_h$ et $\text{MAD}_h$ par tranche horaire UTC (`epoch_ms / 3_600_000`), dérive temporelle (régression OLS sur $(\text{heures}, \hat{\theta}_h)$ en ms/h), sauts NTP (`> 50 ms`), part d'échantillons `OrderBookSample` consécutifs à `venue_ts_ms` identique (détection horloge figée si `frozen_rate >= 0.95` ou `venue_ts_ms` majoritairement absent), et taux de changement réel du BBO (`best_bid`/`best_ask` prix ou quantité modifiés par seconde et par échantillon).
4. **Volet 3 (`microstructure.rs`, `REQ-DIA-005`) :** comptage et exclusion des carnets invalides (`crossed_or_locked`: `best_bid >= best_ask`, `zero_price`: `<= 0`, `one_sided`/`empty`: `bids` ou `asks` vide, et `zero_volume`: $\sum q = 0$ pour l'OBI) ; résumé `PairRules` ; quantiles R-7 du spread en ticks exacts (`(best_ask - best_bid) / price_step`) et en bps (global + 24 tranches horaires UTC `00..23`) ; profondeurs EUR `p10/p50/p90` aux niveaux `1, 3, 5, 10` ; `order_count` moyen au BBO lorsque renseigné.
5. **Volet 4 (`microstructure.rs`, `REQ-DIA-006`) :** grille synchrone sur axe monotone `t_tick_mono_us` de pas $\tau_0 = 1\text{s}$ (*previous-tick* borné par $\Delta_{\text{stale}} = 5000\text{ ms}$). Pour chaque instant de grille $t$, vérification sur **support commun** (aucun trou interne $> 5000\text{ ms}$ dans $[t, t+\tau]$ pour $\tau \in \{1, 5, 15, 60, 300\}\text{s}$), calcul des rendements **chevauchants** $r_\tau(t) = \ln(m_{t+\tau}/m_t)$ en bps, sauts `> 10 bps` et `> 25 bps`, et $\text{VR}(\tau) = \frac{\text{Var}(r_\tau)}{(\tau/\tau_0)\cdot \text{Var}(r_{\tau_0})}$ (`None` si `n < 2` ou $\text{Var}(r_{\tau_0}) == 0$).
6. **Volet 5 (`microstructure.rs`, `REQ-DIA-007`) :** intensité trades/min (globale & par heure UTC), médiane & `p95` EUR, part `side == None | Unknown`, $\text{ACF}(k)$ du signe $s_i \in \{+1, -1\}$ aux lags $k \in \{1, 2, 5, 10\}$ (`None` si `n < 2`, effectif de paires `< 2` ou variance nulle).
7. **Volet 6 (`markout.rs`, `REQ-DIA-008`) :**
   - **Garde pré-trade stricte :** si `venue_ts_ms` présent et non figé, alignement horaire via $\hat{\theta}_h$ et double condition excluant toute fuite du futur : $(t_{\text{recv}}^{\text{epoch}} - \hat{\theta}_h) < t_i - \max(50\text{ ms}, 2 \cdot \text{MAD}_h)$ **et** `venue_ts_ms < t_i`. Sinon, mode explicite `clock_alignment = "uncalibrated"` avec garde $t_{\text{recv}}^{\text{epoch}} < t_i - \max(50\text{ ms}, \text{rtt}_{p95})$ et avertissement explicite.
   - **Post-trade causal :** recherche binaire (`partition_point`) *previous-tick* $\le t_i + \tau$ bornée par $\Delta_{\text{stale}} = 5000\text{ ms}$, excluant tout intervalle $[t_i, t_i + \tau]$ recouvrant un saut NTP. Calcul $\widehat{\mathcal{M}}_i(\tau) = (-s_i) \cdot \frac{m_{t_i+\tau} - p_i}{p_i} \times 10^4\text{ bps}$ pour $\tau \in \{1, 5, 15, 60, 300\}\text{s}$.
   - **Bootstrap par blocs temporels fixes `10 s` :** regroupement des trades par seau `block_id = t_i / 10_000`. Si `n_blocks >= 10` dans la strate, $B = 1000$ tirages avec remise sur les blocs via `SplitMix64` (graine `--seed`), IC percentile `95%` `[q_0.025, q_0.975]` par quantiles R-7 (`ci = None` si `n_blocks < 10`). Stratification complète par taille EUR (`small < 100`, `medium [100, 1000)`, `large >= 1000`), spread pré-trade (`1 tick` vs `> 1 tick`) et déciles OBI pré-trade $D_1..D_{10}$.
8. **Volet 7 (`microstructure.rs`, `REQ-DIA-009`) :** $\text{OBI}_L(t) \in [-1, +1]$ ($L \in \{1, 5\}$, carnets valides et non `zero_volume`), calcul des 9 coupures R-7 `cuts = [q10..q90]`, affectation déterministe des ex-æquo au plus petit décile (`bin = cuts.iter().position(|&c| val <= c).unwrap_or(9)`), et $\mathbb{E}[\Delta m(\tau) \mid \text{OBI}_L \in D_q]$ pour $\tau \in \{1, 5, 15, 60\}\text{s}$ sur grille causale *previous-tick* bornée par $\Delta_{\text{stale}} = 5000\text{ ms}$ (`count = 0, mean = None` pour tout décile vide).
9. **Volet 8 (`leadlag.rs`, `REQ-DIA-010`) :**
   - **Corrélations croisées décalées $\rho_{A,B}(\Delta)$ :** sur grille synchrone `t_tick_mono_us` de pas $\Delta t_{\text{grid}} = \text{book\_interval\_ms}$ issu de `SessionStart` (*previous-tick*, bornée par $\Delta_{\text{stale}}$), pour $\Delta \in \{-5, -2, -1, -0.5, -0.2, 0, +0.2, +0.5, +1, +2, +5\}\text{s}$ (omis/`None` si non multiple de $\Delta t_{\text{grid}}$, `n < 2` ou variance nulle), garantissant $\Delta > 0 \iff A \text{ mène } B$.
   - **Hayashi-Yoshida décalé en $O(N_A + N_B)$ par deux pointeurs :** construction préalable par paire d'intervalles valides $(s_{i-1}, s_i]$ en `t_recv_mono_us` de durée $\le \Delta_{\text{stale}} = 5000\text{ ms}$ entre carnets valides consécutifs, avec rendement $\Delta X_i = \ln(m_{s_i}/m_{s_{i-1}})$. Pour chaque lag $\delta$ (en microsecondes), comme les intervalles de $A$ et de $B$ sont strictement triés et disjoints, deux pointeurs `(i, j)` balayent le recouvrement $(s_{i-1}, s_i] \cap (t_{j-1} - \delta, t_j - \delta] \neq \emptyset$ en temps linéaire $O(N_A + N_B)$ (`j` avance tant que `t_j - delta <= s_{i-1}`, puis scan local tant que `t_{j'-1} - delta < s_i`). Rapporté en valeur brute finie (`None` si dénominateur nul ou `< 2` intervalles valides) avec drapeau `out_of_unit_bounds: bool` si $|\hat{\rho}_{A,B}^{\text{HY}}(\delta)| > 1.0$.
   - **Réaction post-leader signée (`--leader-symbol`) :** déclencheurs sur rendement passé causal $r_{1\text{s}}^{\text{passé}}(\text{leader}, t_0) = \ln(m(t_0)/m(t_0 - 1\text{s}))$ avec $|r| > 5\text{ bps}$ (et $> 10\text{ bps}$) et dé-clustering `>= 1s` (`t_0 - last_trigger >= 1_000_000 us`), mesure de $R_B(t_0, \tau) = \text{sign}(r_{1\text{s}}^{\text{passé}}) \cdot \ln(m_B(t_0 + \tau)/m_B(t_0)) \times 10^4\text{ bps}$ pour $\tau \in \{0.2, 0.5, 1, 2, 5\}\text{s}$, moyenne, médiane et `p75` comparées au demi-spread de $B$, `0 bps` et `9 bps`.
10. **Déterminisme octet pour octet (`report.rs`, `REQ-DIA-012`) :** utilisation exclusive de `BTreeMap` / vecteurs triés, formatage flottant canonique fini (zéro `NaN`/`Inf`), graine `SplitMix64` déterministe et absence d'horodatage de génération non contenu dans la session.

---

## 5. Stratégie de tests & plan de livraison incrémental (Phase 3)

La Phase 3 est découpée en **3 lots atomiques et compilables** validés chacun sur `titan` par `just ci`, `just security` et `just check-frozen` (`REQ-OPS-006`) :

### Lot 3A — `crates/domain` + `.gitignore` (`/data/`)
- **Livrables :** `.gitignore` (`/data/`), `crates/domain/Cargo.toml`, `crates/domain/src/{lib,error,u256,decimal,pair,rules,record}.rs`.
- **Tests unitaires & sérialisation (`REQ-OPS-003`) :**
  - `cargo test -p domain --no-default-features` :
    - Parsing strict `FixedDecimal::parse` et `parse_positive` (rejet `""`, `" 1"`, `"1 "`, `".5"`, `"5."`, `"-1"`, `"+1"`, `"1e-5"`, `"1E5"`, `> 28` décimales, overflow `u128`, `"0"` sur `parse_positive`).
    - Normalisation canonique (`"1.5000" == "1.5"`, `"5.00" == "5"`, `"0.000" == "0"`) et `Display` / `to_canonical_string` (`REQ-DOM-004`).
    - Arithmétique `U256` sans débordement intermédiaire : `checked_add`, `checked_sub` (y compris `Underflow`), `checked_mul` (grands produits `u128 * u128`, réduction de zéros traînants avant test `scale <= 28`, rejet `ScaleOverflow` et `Overflow`), `checked_mul_rounded` et `checked_div` (`Floor`/`Ceil`, `DivisionByZero`, `ScaleOverflow`).
    - `quantize` (`Floor`/`Ceil`) avec échelles différentes et retour canoniquement normalisé.
    - `TradingPair::parse` (`"BTC-EUR"`, `"BTC/EUR"`, rejet minuscules/espaces/multi-séparateurs).
    - `PairRules`: rejet `step == 0`, distinction `price_step` vs `quote_step`, `price_step_fallback`, `quantize_price` / `quantize_base_size` / `quantize_quote_size`, `validate_order_bounds` (`InactivePair`, `UnalignedPrice`, `UnalignedSize`, `BelowMinOrderSize`, `BelowMinNotional`, cas limites `U256`).
  - `cargo test -p domain --all-features` : round-trip `serde_json` de `RecordEnvelope` (`schema_version: 1`) et des 7 variantes `ObservationRecord` (`REQ-DOM-013`).

### Lot 3B — `crates/observer` + mocks `wiremock`
- **Livrables :** `crates/observer/Cargo.toml`, `crates/observer/src/{lib,main,cli,pairs_parser,disk,feed,trades_dedup,writer,redact}.rs`, `crates/observer/tests/wiremock_observer.rs`.
- **Tests unitaires & intégration `wiremock` (`REQ-OPS-005`) :**
  - Validation CLI (`cli.rs`) et refus pré-réseau (labels dupliqués, `--feed` manquant, `depth == 0`, `.env` absent), absence de secrets dans `redact.rs`.
  - `pairs_parser.rs` : 4 layouts JSON (`root object`, `data object`, `root array`, `data array`), conversion exacte de `serde_json::Number` sans perte `f64`, repli tracé `price_step_fallback = true`.
  - Reprises `pairs()` au démarrage via `wiremock` (`5` tentatives sur `500`/`429`, échec immédiat sur `401` `Fatal`).
  - Isolation multi-flux via `watch`: un mock `wiremock` bloquant / `429` sur le flux A incrémente `skipped_ticks` sur A et active le cooldown partagé entre `order_book`, `trades` et `health` de A, sans ralentir le flux B.
  - Backoff exponentiel `200 ms .. 10_000 ms` sur HTTP `504` (`AmbiguousExecution`) remis à zéro au premier `200 OK`.
  - Pagination `trades()` (`start_date = watermark_ms.saturating_sub(5000)`, `end_date >= start_date`, fenêtre `<= 30j`, `limit = Some(100)`, `MAX_TRADE_PAGES_PER_CYCLE = 10` avec `TransportErrorEvent` `"PaginationTruncated"`) + `trades_dedup` (ensemble avec `trade_id`, multiset sans `trade_id`, éviction `60s` et `100k`).
  - Sonde scindée `AccountHealthProbe` (`balances` `Array` et `{"data": [...]}` + `active_orders`) sans fuite de montants ni chemins.
  - Politique `Fatal` (`--fail-fast` vs isolation, code de sortie non nul), annulation immédiate des `sleep` (`<= 5 s`, `SessionEnd` garanti via canal fiable) et garde disque `--max-disk-bytes` (`ShutdownReason::DiskLimitReached`) + `disk::parse_df_pk`.

### Lot 3C — `crates/diagnostics` + jeux synthétiques déterministes
- **Livrables :** `crates/diagnostics/Cargo.toml`, `crates/diagnostics/src/{lib,main,cli,ingest,clock,stats,microstructure,markout,leadlag,report}.rs`, `crates/diagnostics/tests/synthetic_diagnostics.rs`.
- **Tests unitaires & synthétiques (`REQ-OPS-004`) :**
  - Lecteur streaming `BufReader` sur session multi-fichiers avec dernière ligne tronquée et contrôle `seq_id` (`REQ-DIA-002`).
  - Détection des sauts NTP (`> 50 ms`) et exclusion des intervalles epoch traversant un saut.
  - Gardes `crossed_or_locked`, `zero_price`, `one_sided`, `zero_volume` et vérification zéro `NaN`/`Inf` dans JSON/Markdown.
  - Quantiles R-7 exacts, calibration $\hat{\theta}_h$ / $\text{MAD}_h$, détection horloge venue figée, garde pré-trade stricte et repli `clock_alignment = "uncalibrated"`.
  - `VR(tau)` chevauchant sur support commun (y compris cas limites `n < 2` / variance nulle -> `None`).
  - Markout $\widehat{\mathcal{M}}_i(\tau)$, strates taille/spread/OBI et bootstrap par blocs fixes `10 s` avec `SplitMix64` (seuil `n_blocks >= 10`).
  - `OBI_L` déciles avec ex-æquo déterministes (`count = 0, mean = None` si bin vide).
  - Corrélations croisées $\Delta$ et Hayashi-Yoshida décalé $\delta$ (signal synthétique décalé connu retrouvant le signe du leader, plus cas `out_of_unit_bounds` si $|\hat{\rho}^{\text{HY}}| > 1.0$).
  - Réaction post-leader signée (`--leader-symbol`) dé-clusterisée `>= 1 s` sur rendement passé causal, et vérification du déterminisme octet pour octet sur deux exécutions identiques (`REQ-DIA-012`).

---

## 6. Matrice de traçabilité 100 % (`SPEC.md` → `ARCHITECTURE.md` → Module → Vérification)

| Exigence `SPEC.md` | Section `ARCHITECTURE.md` | Module(s) propriétaire(s) | Vérification prévue |
| :--- | :--- | :--- | :--- |
| `REQ-DOM-001` | §1.2, §2.1, §2.2 | `crates/domain/Cargo.toml`, `domain/src/lib.rs` | `cargo test -p domain --no-default-features`, `just clippy` |
| `REQ-DOM-002` | §2.2 | `domain/src/decimal.rs` | Tests normalisation & `Eq`/`Hash` (`1.5000 == 1.5`) |
| `REQ-DOM-003` | §2.2 | `domain/src/decimal.rs`, `error.rs` | Tests rejets stricts `parse` / `parse_positive` |
| `REQ-DOM-004` | §2.2 | `domain/src/decimal.rs` | Tests `Display` / `to_canonical_string` |
| `REQ-DOM-005` | §2.2, §2.3 | `domain/src/decimal.rs`, `u256.rs` | Tests `U256` (`mul`, `mul_rounded`, `div`, `ScaleOverflow`) |
| `REQ-DOM-006` | §2.2, §2.3 | `domain/src/decimal.rs`, `u256.rs` | Tests `quantize` (`Floor`/`Ceil`) & échelle canonique |
| `REQ-DOM-007` | §2.2 | `domain/src/decimal.rs` | Revue API : seul `to_f64_approx`, aucun `from_f64` |
| `REQ-DOM-008` | §2.2 | `domain/src/pair.rs` | Tests `TradingPair::parse`, `as_hyphenated`, `as_slash` |
| `REQ-DOM-009` | §2.2, §3.3 | `domain/src/rules.rs`, `observer/src/pairs_parser.rs` | Tests 4 layouts JSON, `Number` textuel, `price_step_fallback` |
| `REQ-DOM-010` | §2.2 | `domain/src/rules.rs`, `error.rs` | Tests `quantize_*` & `validate_order_bounds` |
| `REQ-DOM-011` | §2.2 | `domain/src/record.rs`, `lib.rs` | Tests `SCHEMA_VERSION == 1` & validation enveloppe |
| `REQ-DOM-012` | §2.2 | `domain/src/record.rs` | Tests 7 variantes `ObservationRecord` & sous-types |
| `REQ-DOM-013` | §1.2, §2.2 | `domain/src/record.rs`, `decimal.rs` | `cargo test -p domain --all-features` round-trip NDJSON |
| `REQ-OBS-001` | §1.2, §3.1, §3.2 | `observer/src/cli.rs` | Tests CLI `std::env::args()` & valeurs par défaut |
| `REQ-OBS-002` | §3.2 | `observer/src/cli.rs`, `main.rs` | Tests rejet labels dupliqués, symboles/intervalles/env invalides |
| `REQ-OBS-003` | §3.2 | `observer/src/feed.rs`, `main.rs` | Tests isolation `Client::from_env_file_with_config` |
| `REQ-OBS-004` | §3.2 | `observer/src/feed.rs` | Audit statique : zéro `place_order`/`replace`/`cancel` |
| `REQ-OBS-005` | §3.2, §3.3 | `observer/src/main.rs`, `pairs_parser.rs` | Test `wiremock` 5 reprises `pairs()` & arrêt sur `Fatal` |
| `REQ-OBS-006` | §3.2 | `observer/src/main.rs`, `feed.rs` | Test `wiremock` `watch` non bloquant & `skipped_ticks` |
| `REQ-OBS-007` | §3.2, §3.3 | `observer/src/feed.rs`, `trades_dedup.rs` | Tests pagination `MAX_TRADE_PAGES=10`, troncature, dédup/multiset |
| `REQ-OBS-008` | §3.2, §3.3 | `observer/src/feed.rs`, `redact.rs` | Tests `AccountHealthProbe` scindé (`Array`/`data`) sans fuite |
| `REQ-OBS-009` | §3.2, §3.3 | `observer/src/feed.rs`, `redact.rs` | Tests `wiremock` `429` cooldown partagé, `504` backoff, `Fatal` |
| `REQ-OBS-010` | §3.2 | `observer/src/writer.rs` | Tests canaux `ctrl`/`data`, `dropped_records`, rotation horaire |
| `REQ-OBS-011` | §3.2, §3.3 | `observer/src/disk.rs`, `writer.rs` | Tests parsing `df -Pk`, flush `1000ms`/`64` & `--max-disk-bytes` |
| `REQ-OBS-012` | §3.2 | `observer/src/main.rs`, `feed.rs` | Test arrêt propre `<= 5s`, `SessionEnd` & code sortie non nul |
| `REQ-DIA-001` | §1.2, §4.1, §4.3 | `diagnostics/Cargo.toml`, `cli.rs` | Vérification zéro réseau & tests CLI (`--seed`, `--leader-symbol`) |
| `REQ-DIA-002` | §4.2 | `diagnostics/src/ingest.rs` | Calcul RAM `< 512 MiB` + test streaming tronqué & saut NTP |
| `REQ-DIA-003` | §4.2, §4.4 | `diagnostics/src/stats.rs` | Tests synthétiques RTT R-7, gigue, pics `>= 3` flux, `429` |
| `REQ-DIA-004` | §4.4 | `diagnostics/src/clock.rs` | Tests synthétiques $\hat{\theta}_h$, `MAD`, horloge figée, taux BBO |
| `REQ-DIA-005` | §4.4 | `diagnostics/src/microstructure.rs` | Tests gardes carnet invalide, zéro `NaN`, spread ticks/bps, EUR |
| `REQ-DIA-006` | §4.4 | `diagnostics/src/microstructure.rs` | Tests `VR(tau)` chevauchant support commun & `n < 2` -> `None` |
| `REQ-DIA-007` | §4.4 | `diagnostics/src/microstructure.rs` | Tests intensité trades, médiane/`p95` EUR, `ACF(1,2,5,10)` |
| `REQ-DIA-008` | §4.4 | `diagnostics/src/markout.rs`, `stats.rs` | Tests pré-trade strict / `uncalibrated`, bootstrap `10s` `SplitMix64` |
| `REQ-DIA-009` | §4.4 | `diagnostics/src/microstructure.rs` | Tests `OBI_L`, déciles R-7 avec ex-æquo & bin vide (`None`) |
| `REQ-DIA-010` | §4.4 | `diagnostics/src/leadlag.rs` | Tests $\rho_{A,B}(\Delta)$, HY décalé (`out_of_unit_bounds`), post-leader |
| `REQ-DIA-011` | §4.4 | `diagnostics/src/{stats,markout,leadlag,report}.rs` | Audit causalité *previous-tick*, R-7, traçage exclusions, zéro `NaN` |
| `REQ-DIA-012` | §4.4 | `diagnostics/src/report.rs`, `main.rs` | Test double exécution identique octet pour octet (MD + JSON) |
| `REQ-OPS-001` | §1.1, §1.2 | Workspace `Cargo.toml`, `Cargo.lock`, `deny.toml` | `just security`, `cargo tree -p domain --no-default-features` |
| `REQ-OPS-002` | §1.2 | Toutes crates Phase 3 | `just fmt`, `just clippy` (`-D warnings`), audit anti-panic/float |
| `REQ-OPS-003` | §5 (Lot 3A) | `crates/domain/tests/` | `cargo test -p domain --no-default-features` & `--all-features` |
| `REQ-OPS-004` | §5 (Lot 3C) | `crates/diagnostics/tests/` | `cargo test -p diagnostics` sur jeux synthétiques déterministes |
| `REQ-OPS-005` | §5 (Lot 3B) | `crates/observer/tests/` | `cargo test -p observer` (`wiremock` sans réseau live) |
| `REQ-OPS-006` | §5 (Lots 3A..3C) | `justfile` | `just ci && just check-frozen && just security` sur `titan` |
| `REQ-OPS-007` | §7 | Protocole opératoire `titan` | Run 1 calibrage 5 min puis Run 2 capture 24 h |
| `REQ-OPS-008` | §1..§7 | [`SPEC.md`](SPEC.md) -> `ARCHITECTURE.md` | Matrice 45/45 `REQ-*` et arbitrages `HYP-01..11` traçables |

---

## 7. Protocole de calibrage 5 min & capture 24 h sur `titan` (`REQ-OPS-007`)

*(Les chemins vers `../local_bots/` restent strictement paramétrés en ligne de commande sur `titan` ; les fichiers `.env` et clés `.pem` ne sont jamais lus ni inspectés par l'agent.)*

1. **Build release sur `titan` (après validation complète du Lot 3C) :**
   ```bash
   ssh titan 'source ~/.cargo/env && cd /srv/titan/repos/trading_bot && \
     CARGO_TARGET_DIR=/srv/titan/cargo-shared/target cargo build --release -p observer -p diagnostics'
   ```
2. **Run 1 — Calibrage 5 min (`--duration-secs 300 --fail-fast`) :**
   ```bash
   /srv/titan/cargo-shared/target/release/observer \
     --feed bot1:BTC-EUR:../local_bots/bot1/.env \
     --feed bot2:ETH-EUR:../local_bots/bot2/.env \
     --feed bot3:SOL-EUR:../local_bots/bot3/.env \
     --feed bot4:XRP-EUR:../local_bots/bot4/.env \
     --out-dir data/revx-observe \
     --book-interval-ms 200 \
     --trades-interval-ms 1000 \
     --health-interval-secs 60 \
     --depth 20 \
     --duration-secs 300 \
     --fail-fast
   ```
   Puis exécution immédiate de `diagnostics` sur le répertoire `<SESSION_ID>` créé :
   ```bash
   /srv/titan/cargo-shared/target/release/diagnostics \
     --session-dir data/revx-observe/<SESSION_ID> \
     --leader-symbol BTC-EUR
   ```
3. **Checklist des 3 points empiriques à inspecter après les 5 min de calibrage (`REQ-OPS-007`, `HYP-01..06`) :**
   - [ ] **Point 1 — Absence de `429` en cascade à `--book-interval-ms 200` :** vérifier dans `report.md`/`report.json` (Volet 1) que les `TransportErrorEvent` `RateLimited` et co-occurrences `<= 1000 ms` sont nuls ou isolés sans dégrader `skipped_ticks` (sinon ajuster `--book-interval-ms` à `250` ou `500` pour le Run 2).
   - [ ] **Point 2 — Tri et pagination de `trades()` :** vérifier l'absence de troncature `"PaginationTruncated"`, le bon avancement monotone de `watermark_ms` et la cohérence du taux de déduplication (Volet 5).
   - [ ] **Point 3 — Schéma `pairs()`, fraîcheur BBO & volume disque :** inspecter `PairRulesSnapshot.raw_payload_json` (noms exacts des champs et `price_step_fallback`), vérifier le nombre de niveaux retournés à `--depth 20`, le taux de changement BBO (Volet 2) et le débit disque horaire projeté sur 24 h (`<< 12 GiB`).
4. **Run 2 — Capture empirique continue 24 h (`--duration-secs 86400`, sans `--fail-fast`) :**
   ```bash
   /srv/titan/cargo-shared/target/release/observer \
     --feed bot1:BTC-EUR:../local_bots/bot1/.env \
     --feed bot2:ETH-EUR:../local_bots/bot2/.env \
     --feed bot3:SOL-EUR:../local_bots/bot3/.env \
     --feed bot4:XRP-EUR:../local_bots/bot4/.env \
     --out-dir data/revx-observe \
     --book-interval-ms 200 \
     --trades-interval-ms 1000 \
     --health-interval-secs 60 \
     --depth 20 \
     --duration-secs 86400
   ```
   Suivi de la génération des rapports complets :
   ```bash
   /srv/titan/cargo-shared/target/release/diagnostics \
     --session-dir data/revx-observe/<SESSION_24H_ID> \
     --leader-symbol BTC-EUR
   ```
