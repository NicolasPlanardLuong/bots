# `trading_bot` — Project State Snapshot

- **Repository:** `/home/nicolas/titan-repos/trading_bot` (NFSv4.2 -> `/srv/titan/repos/trading_bot` on `titan`, `riscv64gc` sans RVV)
- **HEAD:** `bd8680f` (`feat(domain,support,observer): add cmp_mul and extract shared support crate (Lot 4A)`)
- **Git state:** Lot 4B implémenté et validé sur `titan` (non committé : `crates/engine-core/`, `Cargo.lock`, `docs/STATE.md`)
- **Snapshot date:** `2026-12-25`

## 1. Topology
```text
.
├── .agents/agents/executor/agent.md   [ACTIF]
├── AGENTS.md                          [ACTIF]
├── ARCHITECTURE.md                    [ACTIF — Plan Phase 3 (7 sections, 45/45 REQ-*, RAM < 512 MiB)]
├── ARCHITECTURE_PHASE2.md             [ACTIF — Architecture exécutable Phase 2 (7 sections, 58/58 REQ-*, 30/30 invariants §8.3, 4 nits v11 résolus, Lots 4A..4F)]
├── SPEC.md                            [ACTIF — Phase 1 verrouillée APPROVE (205 lignes, 45 REQ-*)]
├── SPEC_PHASE2.md                     [VERROUILLÉE v11 — commit 5696f01 (58 REQ-*, 30 invariants §8.3, non modifiée depuis)]
├── Cargo.toml / Cargo.lock            [ACTIF]
├── deny.toml / justfile               [ACTIF]
├── .env.example / .gitignore          [ACTIF — inclut /data/]
├── crates/
│   ├── domain/                        [ACTIF — Lot 3A + 4A] (Cargo.toml, src/{lib,error,u256,decimal,pair,rules,record}.rs)
│   ├── engine-core/                   [ACTIF — Lot 4B] (Cargo.toml, src/{lib,signed_decimal,config,exec_record,ring}.rs)
│   ├── diagnostics/                   [ACTIF — Lot 3C] (Cargo.toml, src/{lib,main,cli,ingest,clock,stats,microstructure,markout,leadlag,report}.rs, tests/synthetic_diagnostics.rs)
│   ├── observer/                      [ACTIF — Lot 3B + 4A] (Cargo.toml, src/{lib,main,cli,pairs_parser,disk,feed,trades_dedup,writer,redact}.rs, tests/wiremock_observer.rs)
│   ├── support/                       [ACTIF — Lot 4A] (Cargo.toml, src/{lib,redact,disk,pairs_parser,time}.rs)
│   └── revx-client/                   [GELÉ] (Cargo.toml, src/{client,error,lib,types}.rs, tests/{client,live}.rs)
└── docs/
    ├── revx-client.md                 [GELÉ] (349 lignes)
    └── STATE.md                       [ACTIF]
```
- **External vault (out of Git, never read/listed):** `../local_bots/` (per-subaccount `.env` & Ed25519 keys).

## 2. Tooling & Manifests
- **`Cargo.toml`:** `[workspace]` with `resolver = "3"`, `members = ["crates/*"]`, `edition = "2024"`, `[workspace.lints.rust] unsafe_code = "forbid"`.
- **`Cargo.lock`:** 206 locked packages (205 `bd8680f` + `engine-core v0.1.0` seul ; 0 crate externe ajoutée).
- **`deny.toml`:** v2 advisories & licenses (`Apache-2.0`, `BSD-3-Clause`, `CDLA-Permissive-2.0`, `ISC`, `MIT`, `Unicode-3.0`), `[[licenses.clarify]]` on `revx-client` (`MIT`, `license-files = []`), bans (`multiple-versions = "allow"`, `wildcards = "allow"`), sources (`crates.io-index` only; `unknown-registry = "deny"`, `unknown-git = "deny"`).
- **`justfile` recipes (routed to `titan` with shared `CARGO_TARGET_DIR` & `sccache`):**

| Recipe | Action |
| :--- | :--- |
| `default` | `just --list` |
| `fmt` / `fmt-fix` | `cargo fmt --all [-- --check]` |
| `check` | `cargo check --workspace --all-targets` |
| `clippy` | `cargo clippy --workspace --all-targets -- -D warnings` |
| `test` | `cargo nextest run --workspace` (excludes `#[ignore]` live tests) |
| `deny` / `audit` | `cargo deny check` / `cargo audit` |
| `check-frozen` | `git diff --exit-code -- crates/revx-client docs/revx-client.md` |
| `check-secrets` | `git ls-files` check for `.env*`, `*.pem`, `*.key` (excluding `.env.example`) |
| `ci` / `security` | `check-secrets fmt clippy test` / `deny audit` |

## 3. Crates & Modules
- `crates/domain` (`domain = "0.1.0"`, `edition = "2024"`, `license = "MIT"`, `default = []`, optionnel `serde = ["dep:serde"]`): primitives exactes `U256` pur `std` (`pub(crate)`), `FixedDecimal` (`scale <= 28`, normalisation canonique, `cmp_mul` exact en `U256` sans `ScaleOverflow` avec `Err(Overflow)` fail-closed), `TradingPair`, `PairRules` (`quantize_*`, `validate_order_bounds`), et contrat NDJSON `RecordEnvelope` / `ObservationRecord` (`SCHEMA_VERSION = 1`, 7 variantes).
- `crates/support` (`support = "0.1.0"`, `edition = "2024"`, `license = "MIT"`): bibliothèque feuille transverse (`redact`, `disk`, `pairs_parser`, `time`) dépendant uniquement de `domain` (défaut), `revx-client` (types d'erreur) et `serde_json = "1.0.157"` (zéro dépendance vers `observer`, zéro indexation `slice[..]`).
- `crates/engine-core` (`engine-core = "0.1.0"`, `edition = "2024"`, `license = "MIT"`, `[Lot 4B]`): bibliothèque pure synchrone sans `revx-client`/`tokio`/`reqwest`/`support` (`domain[serde]`, `serde = "1.0.230"`, `serde_json = "1.0.157"`) : `SignedDecimal` (`-0 == +0`, `FloorNegInf`/`CeilPosInf`), `EngineConfig` (`#[serde(deny_unknown_fields, default)]`, `30/30` invariants `§8.3`, `terminal_deadline_ms = 15_000`, `ram_budget_bytes = 323_072_384`), `ExecutionRecordEnvelope` (`exec_schema_version = 1`, `session_id` 38 chars, `sa_<32 hex>`, Nit 1, 12 variantes, `LatchScope`, `reject_counts_by_status: BTreeMap<String, u64>` validé HTTP `100..=599`, zéro `NaN`/`Inf`), `FixedRing<T>` (`Box<[T]>` fixe, `LeadSample`/`MarkoutSample == 24 B`).
- `crates/revx-client` (`revx-client = "0.1.0"`, `edition = "2024"`, `[GELÉ]`): Revolut X REST client (`src/{lib,client,error,types}.rs`), mock/unit tests (`tests/client.rs`), and `#[ignore]` live tests (`tests/live.rs`).
- `docs/revx-client.md` (`[GELÉ]`): Authoritative Revolut X REST API contract, error classification, `ClientOrderId` / `replace_order` / HTTP `429` invariants.
- `crates/observer` (`observer = "0.1.0"`, `edition = "2024"`, `license = "MIT"`): collecteur multi-flux lecture seule isolé par sub-account (`--feed`, `watch` non bloquant, `cooldown_until_mono_us` partagé par flux, déduplication `trades` ensemble/multiset `60s`/`100k`, écrivain NDJSON unique rotation horaire UTC & garde disque `df -Pk` / `--max-disk-bytes`) ; ré-exporte `support::{redact,disk,pairs_parser}` et réutilise `support::time` dans `writer.rs`.
- `crates/diagnostics` (`diagnostics = "0.1.0"`, `edition = "2024"`, `license = "MIT"`): analyseur streaming offline `BufReader` sur sessions NDJSON (`CompactBookRow <= 112 B`, `CompactTradeRow <= 32 B`, zéro réseau/`revx-client`), parseur CLI manuel `--leader-symbol` / `--seed`, 8 volets quantitatifs (transport/Wi-Fi/429, calibration horaire $\hat{\theta}_h$ / `uncalibrated`, gardes & structure carnet, dynamique mid & `VR(tau)`, trades/ACF, markout pré-trade strict & bootstrap `10 s` `SplitMix64`, `OBI_L`, *lead-lag* synchrone / Hayashi-Yoshida $O(N_A+N_B)$ / réaction post-leader), sorties déterministes Markdown + JSON.

## 4. Active Decisions
- **Single-bot multi-subaccount:** One bot binary under `crates/`, instantiated per subaccount via `--env-file` / `Client::from_env_file`; credentials remain external in `../local_bots/`.
- **Strict remote execution:** Zero local `cargo`/`rustc`/`target/` on `x86_64`; 100% delegated to `titan` via `just`.
- **Single agent workflow:** `.agents/agents/executor/agent.md` (`executor`) handles both bounded implementation and read-only audit/review with mandatory 6-section reporting and `docs/STATE.md` sync.
- **Frozen venue client:** `crates/revx-client/` and `docs/revx-client.md` stay untouched (`git diff` empty).

## 5. Last Validation
- **2026-12-17 (prior reorganization session):** `just ci` and `just security` passed on `titan` after workspace reorganization (not re-run since; no Rust source, `Cargo.*`, or `justfile` files changed).
- **2026-12-17 (Phase 1 SPEC consolidée) :** `SPEC.md` committé dans `a004ade` (`205` lignes, `45` `REQ-*` uniques, `0` doublon).
- **2026-12-17 (`ARCHITECTURE.md`) :** Plan d'implémentation Phase 3 rédigé (`7` sections, couverture `45/45` `REQ-*`, budget RAM `diagnostics` `< 320 MiB` pire cas vs plafond `512 MiB`, découpage en lots `3A`/`3B`/`3C`).
- **2026-12-17 (Lot 3A `crates/domain` sur `titan`) :** `just ci` (`24` tests workspace passés : `14` `domain` + `10` `revx-client`, `2` `#[ignore]` live skippés), `just security` (`cargo deny check` + `cargo audit` sur `200` paquets, `exit 0`), `just check-frozen` (`exit 0`), `cargo tree -p domain --no-default-features --edges normal` (`domain v0.1.0` seul), `domain --no-default-features` (`14/14` passés), et `domain --all-features` (`15/15` passés dont round-trip JSON des 7 variantes NDJSON).

- **2026-12-17 (Lot 3B `crates/observer` sur `titan` — après résolution Phase 4) :** `just fmt-fix`, `just ci` (`52` tests workspace passés : `15` `domain` + `27` `observer` [`19` unitaires + `8` intégration `wiremock`] + `10` `revx-client`, `2` `#[ignore]` live skippés), `just security` (`cargo deny check` + `cargo audit` sur `203` paquets, `exit 0`), `just check-frozen` (`exit 0`).
- **2026-12-17 (Lot 3C `crates/diagnostics` sur `titan` — après résolution Phase 4 `B1`/`I1`/`I2`/`N1..N4`) :** `just fmt-fix`, `just ci` (`64` tests workspace passés : `12` `diagnostics` [`8` unitaires + `4` intégration synthétiques] + `15` `domain` + `27` `observer` + `10` `revx-client`, `2` `#[ignore]` live skippés), `just security` (`cargo deny check` + `cargo audit` sur `204` paquets, `exit 0`), `just check-frozen` (`exit 0`).
- **2026-12-17..18 (Capture empirique 24 h `data/revx-observe/20261217T215557.116Z-p46899-n1`, hors-Git) :** `1 751 972` lignes valides, `0` erreur d'intégrité, `0` HTTP `429`, `0` saut NTP ; rapports `report-24h.{md,json}` et `report-24h-eth-leader.{md,json}` générés.
- **2026-12-24 (`SPEC_PHASE2.md`, brouillon Phase 2 v2 -> ... -> v9 -> v10 -> v11) :** v9 (`REQUEST_CHANGES: 1 Blocking / 4 Important / 6 Nits` -> v10). **v10 a reçu `REQUEST_CHANGES: 0 Blocking / 4 Important / 5 Nits` en contre-revue ; v11 clôture intégralement :** (`IMP-V10-1` + `NIT-V10-4`) précondition `dedup_evicted_below_ms.is_some_and(|f| start_date < f)` étendue avant **tout** poll `private_trades` (`calibrated` **et** `uncalibrated`, escalade fail-closed sans poll), clé `entry.ts = trade.tdt` strictement (jamais `t_recv_local_ms`), formule explicite `cutoff_ms` `uncalibrated` (`wm_uncal - dedup_overlap_ms` si `wm_cal.is_none()`, sinon `min(wm_uncal - dedup_overlap_ms, wm_cal - dedup_overlap_ms)`), mise à jour `dedup_evicted_below_ms` **uniquement si `evicted_count > 0`** ; (`IMP-V10-2`) `sub_account_id = sa_<32 hex>` (128 bits de tête `SHA-512("revx-trading-bot:subaccount:v1\0" || REVX_API_KEY.trim())` via `sha2 = "0.11.3"` déjà verrouillé en transitif d'`ed25519-dalek = "3.0.0"` dans `Cargo.lock`, 0 dépendance ajoutée), `REQ-TEL-005` & `§8.3 (30)` alignés (seul `sub_account_id` autorisé, jamais `REVX_API_KEY`/hash brut/PEM), `ExecutionRecordEnvelope` enrichi (`sub_account_id: Option<String>`, `feed_label: Option<String>` informatif), portées `Pair { sub_account_id, symbol }` / `SubAccount { sub_account_id }` / `GlobalKillSwitch`, indexation `local_order_seq` et latchs exclusivement par `sub_account_id` (renommage `--feed` neutre), CLI `--ack-quarantine <SYMBOL|FEED_LABEL:SYMBOL|FEED_LABEL:ALL|ALL>` (ambiguïté multi-sub-account refusée fail-closed) ; (`IMP-V10-3` + `NIT-V10-1`) ordre séquentiel strict au démarrage `--live-micro` en 7 étapes (`.exec.lock` -> config/env/`sub_account_id` -> relecture `exec-*.ndjson` -> rejet `GlobalKillSwitch` -> checks exchange lecture seule -> `startup_orphan_policy` -> `StickyLatchCleared` uniquement après succès complet 1..6), `flush()` + `sync_data()` immédiat pour chaque `StickyLatchSet`/`StickyLatchCleared` (hors chemin chaud), contradiction `REQ-ROL-008` levée (reprise runtime auto `(a)+(b)+(c)` réservée aux quarantaines non-sticky ; sticky = redémarrage contrôlé `--ack-quarantine` étapes 1..7 vers `SensorOnly`) ; (`IMP-V10-4`) `session_id` fixe `YYYYMMDDTHHMMSS.mmmZ-p{pid:010}-n{nonce:04}`, tri `(session_id, exec_filename, seq_id: u64)` numérique, verrou exclusif non bloquant `<out_dir>/.exec.lock` via `std::fs::File::try_lock()` (`rustc 1.100.1` vérifié sur `titan`, 0 `unsafe`) ; (`NIT-V10-2`) `HTTP 3xx` ajouté aux causes `ErrorKind::Fatal` sub-account (`REQ-ROL-004 (6)`, `REQ-EXE-006`, `REQ-EXE-011`) ; (`NIT-V10-3`) note oscillation `±1 ms` `theta_h_ms`, `t_venue_ms` en `i128::from(t_local_ms).saturating_sub(theta_h_i128).clamp(0, i128::from(u64::MAX)) as u64` avec garde `theta_h.round().is_finite()`, citation `client.rs:469-473` ajoutée ; (`NIT-V10-5`) champ JSON `exec_schema_version = 1` explicité et timer `terminal_deadline_ms` sur gel `V1` compté depuis `V1.closed_mono_us` (après `reconcile_timeout_ms` en `Ambiguous`). `58` `REQ-*` uniques, **`30` invariants `§8.3` numérotés `(1)..(30)`**, budget RAM **`323_072_384 B` (`308,11 MiB <= 320 MiB`)**, aucune modification Rust/`Cargo.*`.

- **2026-12-24 (`ARCHITECTURE_PHASE2.md`, post-commit `5696f01`) :** Architecture exécutable Phase 2 rédigée en 7 sections sur le modèle d'`ARCHITECTURE.md` (zéro modification `crates/`, `Cargo.*`, `deny.toml`, `justfile`, `SPEC*.md`, `ARCHITECTURE.md`, `docs/revx-client.md`) : DAG acyclique 7 crates (`domain` +`FixedDecimal::cmp_mul` seul avec `U256` `pub(crate)`, feuille partagée `support` `{redact,disk,pairs_parser,time}`, `engine-core` pur sans `revx-client`/`tokio`, binaire `engine`, `0` dép. externe ajoutée à `Cargo.lock` : `204 -> 207` avec `3` membres locaux), chargeur `.env` strict + `sa_<32 hex>` + `RawPrivateTradesAdapter` (`set_sensitive(true)` API key & signature, `parse_retry_after_ms` local), ports `OrderSink`/`MarketReadPort`, topologie Tokio/WAL découplé (`sync_data()` sur fd cloné) + `.exec.lock` (NVMe local `titan`, jamais NFS), layout mémoire (`LeadSample`/`MarkoutSample` `24 B`, `323_072_384 B = 308,11 MiB <= 320 MiB`), `exec_schema_version = 1`, étapes `1..7`, machines `PairRole`/`OrderState`, algo `private_trades`, **4 nits de contre-revue v11 résolus**, traçabilité mécanique **`58/58 REQ-*`** et **`30/30` invariants `§8.3`**, plan `Lot 4A..4F` & checklist Gates `D0a/D0b/D1/D2` (`Restart=no` systemd). Citations `revx-client` vérifiées exactement (`client.rs:24,52-57,106,114-124,158-172,198-234,319-324,453-457,469-473,521,575-579,583-588,682-712`, `error.rs:102,119,135-143,186,188,208`, `types.rs:573-575,735-738`).
- **2026-12-25 (Lot 4A sur `titan`) :** `domain::FixedDecimal::cmp_mul` (`U256` exact sans `ScaleOverflow`, `Err(DomainError::Overflow)` fail-closed, `U256` `pub(crate)`), création `crates/support` (`{redact,disk,pairs_parser,time}`, zéro `slice[..]`, `license = "MIT"`), refactorisation mince `crates/observer` (ré-exports `redact`/`disk`/`pairs_parser` + `writer` via `support::time`). Validations `exit 0` : `just fmt-fix`, `just ci` (`78` tests passés, `2` `#[ignore]` live skippés : `18` `domain` + `11` `support` + `27` `observer` [`19` unit + `8` `wiremock`] + `12` `diagnostics` + `10` `revx-client`), `just security` (`cargo deny check` + `cargo audit` sur `205` paquets), `just check-frozen`, `cargo test -p domain --no-default-features` (`17/17`), `cargo test -p domain --all-features` (`18/18`), `cargo tree -p domain --no-default-features --edges normal` (`domain v0.1.0` seul), `git diff Cargo.lock` (`support v0.1.0` + arête `observer -> support` uniquement, `0` crate externe ajoutée).
- **2026-12-25 (Lot 4B sur `titan`) :** création `crates/engine-core` (`Cargo.toml`, `src/{lib,signed_decimal,config,exec_record,ring}.rs`). Validations `exit 0` : `just fmt-fix`, `just ci` (`124` tests passés, `2` `#[ignore]` live skippés : `46` `engine-core` [dont `inv_01..inv_30`] + `18` `domain` + `11` `support` + `27` `observer` + `12` `diagnostics` + `10` `revx-client`), `just check-frozen`, `just security` (`cargo deny check` + `cargo audit` sur `206` paquets), `cargo nextest run -p engine-core` (`46/46`), `cargo tree -p engine-core --edges normal` (`domain[serde]`, `serde`, `serde_json` seuls), `git diff Cargo.lock` (`engine-core v0.1.0` seul, `0` crate externe ajoutée).

## 6. Tasks & Next Step
- **Current:** Phase 1 committée (`62643a8`), `SPEC_PHASE2.md` v11 verrouillée (`5696f01`), `ARCHITECTURE_PHASE2.md` (`b6bf168`), `Lot 4A` committé (`bd8680f`), **`Lot 4B` implémenté et validé sur `titan` (non committé)**.
- **Next step:** Commit atomique `Lot 4B`, puis démarrage de **`Lot 4C`** (`crates/engine-core` partie 2 : `clock.rs`, `leadlag.rs`, `markout.rs`, `role_allocator.rs`, `pricing.rs`, `strategy.rs`, `risk.rs`, `order_sm.rs`, `reconcile.rs`, `private_trades.rs`).
