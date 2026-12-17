# `trading_bot` — Project State Snapshot

- **Repository:** `/home/nicolas/titan-repos/trading_bot` (NFSv4.2 -> `/srv/titan/repos/trading_bot` on `titan`, `riscv64gc` sans RVV)
- **HEAD:** `5061795` (`feat(observer): implement isolated multi-feed read-only NDJSON collector`)
- **Git state:** Uncommitted working tree (Lot 3C : `Cargo.lock`, `crates/diagnostics/`, `docs/STATE.md`)
- **Snapshot date:** `2026-12-17`

## 1. Topology
```text
.
├── .agents/agents/executor/agent.md   [ACTIF]
├── AGENTS.md                          [ACTIF]
├── ARCHITECTURE.md                    [ACTIF — Plan Phase 3 (7 sections, 45/45 REQ-*, RAM < 512 MiB)]
├── SPEC.md                            [ACTIF — Phase 1 verrouillée APPROVE (205 lignes, 45 REQ-*)]
├── Cargo.toml / Cargo.lock            [ACTIF]
├── deny.toml / justfile               [ACTIF]
├── .env.example / .gitignore          [ACTIF — inclut /data/]
├── crates/
│   ├── domain/                        [ACTIF — Lot 3A] (Cargo.toml, src/{lib,error,u256,decimal,pair,rules,record}.rs)
│   ├── diagnostics/                   [ACTIF — Lot 3C] (Cargo.toml, src/{lib,main,cli,ingest,clock,stats,microstructure,markout,leadlag,report}.rs, tests/synthetic_diagnostics.rs)
│   ├── observer/                      [ACTIF — Lot 3B] (Cargo.toml, src/{lib,main,cli,pairs_parser,disk,feed,trades_dedup,writer,redact}.rs, tests/wiremock_observer.rs)
│   └── revx-client/                   [GELÉ] (Cargo.toml, src/{client,error,lib,types}.rs, tests/{client,live}.rs)
└── docs/
    ├── revx-client.md                 [GELÉ] (349 lignes)
    └── STATE.md                       [ACTIF]
```
- **External vault (out of Git, never read/listed):** `../local_bots/` (per-subaccount `.env` & Ed25519 keys).

## 2. Tooling & Manifests
- **`Cargo.toml`:** `[workspace]` with `resolver = "3"`, `members = ["crates/*"]`, `edition = "2024"`, `[workspace.lints.rust] unsafe_code = "forbid"`.
- **`Cargo.lock`:** 204 locked packages (203 Lot 3B + `diagnostics v0.1.0` seul ; 0 crate externe ajoutée).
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
- `crates/domain` (`domain = "0.1.0"`, `edition = "2024"`, `license = "MIT"`, `default = []`, optionnel `serde = ["dep:serde"]`): primitives exactes `U256` pur `std`, `FixedDecimal` (`scale <= 28`, normalisation canonique), `TradingPair`, `PairRules` (`quantize_*`, `validate_order_bounds`), et contrat NDJSON `RecordEnvelope` / `ObservationRecord` (`SCHEMA_VERSION = 1`, 7 variantes).
- `crates/revx-client` (`revx-client = "0.1.0"`, `edition = "2024"`, `[GELÉ]`): Revolut X REST client (`src/{lib,client,error,types}.rs`), mock/unit tests (`tests/client.rs`), and `#[ignore]` live tests (`tests/live.rs`).
- `docs/revx-client.md` (`[GELÉ]`): Authoritative Revolut X REST API contract, error classification, `ClientOrderId` / `replace_order` / HTTP `429` invariants.
- `crates/observer` (`observer = "0.1.0"`, `edition = "2024"`, `license = "MIT"`): collecteur multi-flux lecture seule isolé par sub-account (`--feed`, `watch` non bloquant, `cooldown_until_mono_us` partagé par flux, déduplication `trades` ensemble/multiset `60s`/`100k`, écrivain NDJSON unique rotation horaire UTC & garde disque `df -Pk` / `--max-disk-bytes`).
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

## 6. Tasks & Next Step
- **Current:** Lot 3C (`crates/diagnostics`) corrigé (`B1` tables d'indices `u32` sans clonage `CompactBookRow`, `I1` non-double-comptage `balances`/`active_orders`, `I2` couverture E2E/VR/pics corrélés, `N1..N4` finitude structurelle & hygiène) et validé sur `titan` ; prêt pour contre-vérification Phase 4.
- **Next step:** Contre-vérification adversariale Phase 4 du Lot 3C (`crates/diagnostics`), puis commit atomique du Lot 3C avant calibrage 5 min (`Run 1`) sur `titan`.
