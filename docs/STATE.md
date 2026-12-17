# `trading_bot` — Project State Snapshot

- **Repository:** `/home/nicolas/titan-repos/trading_bot` (NFSv4.2 -> `/srv/titan/repos/trading_bot` on `titan`, `riscv64gc` sans RVV)
- **HEAD:** `a004ade` (`docs(spec): finalize Phase 1 foundations and metrology spec`)
- **Git state:** Uncommitted working tree (`ARCHITECTURE.md` created + `docs/STATE.md` sync)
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
├── .env.example / .gitignore          [ACTIF]
├── crates/revx-client/                [GELÉ] (Cargo.toml, src/{client,error,lib,types}.rs, tests/{client,live}.rs)
└── docs/
    ├── revx-client.md                 [GELÉ] (349 lignes)
    └── STATE.md                       [ACTIF]
```
- **External vault (out of Git, never read/listed):** `../local_bots/` (per-subaccount `.env` & Ed25519 keys).

## 2. Tooling & Manifests
- **`Cargo.toml`:** `[workspace]` with `resolver = "3"`, `members = ["crates/*"]`, `edition = "2024"`, `[workspace.lints.rust] unsafe_code = "forbid"`.
- **`Cargo.lock`:** 199 locked packages (`[[package]]`).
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
- `crates/revx-client` (`revx-client = "0.1.0"`, `edition = "2024"`, `[GELÉ]`): Revolut X REST client (`src/{lib,client,error,types}.rs`), mock/unit tests (`tests/client.rs`), and `#[ignore]` live tests (`tests/live.rs`).
- `docs/revx-client.md` (`[GELÉ]`): Authoritative Revolut X REST API contract, error classification, `ClientOrderId` / `replace_order` / HTTP `429` invariants.
- No bot crate implemented yet (scheduled for Phase 1+).

## 4. Active Decisions
- **Single-bot multi-subaccount:** One bot binary under `crates/`, instantiated per subaccount via `--env-file` / `Client::from_env_file`; credentials remain external in `../local_bots/`.
- **Strict remote execution:** Zero local `cargo`/`rustc`/`target/` on `x86_64`; 100% delegated to `titan` via `just`.
- **Single agent workflow:** `.agents/agents/executor/agent.md` (`executor`) handles both bounded implementation and read-only audit/review with mandatory 6-section reporting and `docs/STATE.md` sync.
- **Frozen venue client:** `crates/revx-client/` and `docs/revx-client.md` stay untouched (`git diff` empty).

## 5. Last Validation
- **2026-12-17 (prior reorganization session):** `just ci` and `just security` passed on `titan` after workspace reorganization (not re-run since; no Rust source, `Cargo.*`, or `justfile` files changed).
- **2026-12-17 (Phase 1 SPEC consolidée) :** `SPEC.md` committé dans `a004ade` (`205` lignes, `45` `REQ-*` uniques, `0` doublon).
- **2026-12-17 (`ARCHITECTURE.md`) :** Plan d'implémentation Phase 3 rédigé (`7` sections, couverture `45/45` `REQ-*`, budget RAM `diagnostics` `< 320 MiB` pire cas vs plafond `512 MiB`, découpage en lots `3A`/`3B`/`3C`) ; `just check-frozen` et `just check-secrets` validés (`exit 0`).

## 6. Tasks & Next Step
- **Current:** `ARCHITECTURE.md` rédigé et aligné 100 % sur `SPEC.md` (`45/45` `REQ-*`), prêt pour validation / démarrage Phase 3.
- **Next step:** Implémentation incrémentale Phase 3 — **Lot 3A** (`crates/domain` + `/data/` dans `.gitignore`) suivi de `just ci`, `just security`, `just check-frozen` et `cargo test -p domain --no-default-features` sur `titan`.
