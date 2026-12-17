# `trading_bot` — Project State Snapshot

- **Repository:** `/home/nicolas/titan-repos/trading_bot` (NFSv4.2 -> `/srv/titan/repos/trading_bot` on `titan`, `riscv64gc` sans RVV)
- **HEAD:** `0138a16` (`feat(revx-client): import frozen Revolut X client, guide, and dataset manifest`)
- **Git state:** Uncommitted working tree (`SPEC.md` révisé + `docs/STATE.md` sync; prior workspace reorganization/governance changes)
- **Snapshot date:** `2026-12-17`

## 1. Topology
```text
.
├── .agents/agents/executor/agent.md   [ACTIF]
├── AGENTS.md                          [ACTIF]
├── SPEC.md                            [ACTIF — Phase 1 consolidée (205 lignes, 45 REQ-*, 7 constats Phase 2 résolus)]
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
- **2026-12-17 (Phase 1 SPEC consolidée après contre-audit Phase 2) :** `SPEC.md` mis à jour (`205` lignes, `45` `REQ-*` uniques, `0` doublon) résolvant les `7` constats (`tokio/signal` -> `signal-hook-registry`, tests `pairs()` JSON côté `observer`, garde disque `df -Pk`, formules causales/signe/borne `REQ-DIA-010`, projection scalaire `< 512 MiB`, garde `end_date >= start_date`, cas limites `checked_mul`/`n < 2`) ; `just check-frozen` et `just check-secrets` passés (`exit 0`).

## 6. Tasks & Next Step
- **Current:** `SPEC.md` (Phase 1 — Fondations & Métrologie empirique : `crates/domain`, `crates/observer`, `crates/diagnostics`) consolidé après contre-audit Phase 2, prêt pour validation finale `APPROVE`.
- **Next step:** Validation finale `APPROVE` de `SPEC.md`, puis rédaction d'`ARCHITECTURE.md` avant toute implémentation Rust Phase 3.
