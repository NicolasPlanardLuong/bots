# `bots` — Agent Engineering Contract

## 1. Topology & Frozen Boundaries
- `trading_bot/` — Cargo workspace (`edition = "2024"`, `resolver = "3"`):
  - `SPEC.md` — Normative `REQ-*` requirements specification (source of truth).
  - `ARCHITECTURE.md` — Dual Sans-I/O module DAG & 100% `REQ-*` traceability matrix.
  - `crates/revx-mm-bot/` — Pair-agnostic Revolut X passive market-making bot (`std`-first Dual Sans-I/O).
  - `crates/revx-client/` & `docs/revx-client.md` — **FROZEN READ-ONLY** (`git diff` MUST remain empty).
  - `market_data/MANIFEST.json` — Tracked `market_data_v1` SHA-256 dataset index (`*.jsonl` gitignored on disk).
  - `.env.example` — Credential & pair variable schema (`REVX_API_KEY`, `SIGNING_KEY_PATH`, `TARGET_BASE_CURRENCY`, `TARGET_FIAT_CURRENCY`).

## 2. Execution & Compilation (`titan` Only)
- **Edit locally** in `/home/nicolas/titan-repos/bots` (NFSv4 mount `/srv/titan/repos/bots` on `titan`).
- **Never run `cargo` locally** (local host is `x86_64`; never generate local `target/`).
- **Run all Cargo checks/tests/builds via SSH on `titan`** (`riscv64gc`, 8 cores, **no RVV**):
  ```bash
  ssh titan 'source ~/.cargo/env && cd /srv/titan/repos/bots/trading_bot && CARGO_TARGET_DIR=/srv/titan/cargo-shared/target cargo check --workspace --all-targets'
  ssh titan 'source ~/.cargo/env && cd /srv/titan/repos/bots/trading_bot && CARGO_TARGET_DIR=/srv/titan/cargo-shared/target cargo test --workspace'
  ssh titan 'source ~/.cargo/env && cd /srv/titan/repos/bots/trading_bot && CARGO_TARGET_DIR=/srv/titan/cargo-shared/target cargo clippy --workspace --all-targets -- -D warnings'
  ```

## 3. Security & Secret Firewall
- **Never read, print, grep, log, or stage** any `.env`, `*.pem`, `*.key`, or files inside `/bot*/`.
- Verify `git status --short` before every commit to guarantee zero credential or key leakage.

## 4. Non-Negotiable Architecture & Code Invariants
1. **Dual Sans-I/O Purity Firewall:** `src/config.rs`, `src/domain/`, `src/core/`, and `src/reconciler/` MUST depend solely on `std` value types — zero `std::fs`, `std::env`, `std::net`, `SystemTime`, `Instant`, `tokio`, or `revx_client` (even in comments). All I/O lives in `src/main.rs`, `src/sim/`, and `src/live/`.
2. **100% Pair-Agnostic Source:** Zero hardcoded currency codes (`BTC`, `EUR`, `BTC-EUR`, etc.) in `crates/revx-mm-bot/src/`. Active pair (`TradingPair`) resolves strictly from `TARGET_BASE_CURRENCY` + `TARGET_FIAT_CURRENCY` (process env > `.env`), and tick/lot/minimum rules come from `PairRules`.
3. **Zero-Float Money:** `f64` is restricted to continuous analytical coordinates ($\ln$, $\exp$, EMA $M_t$, deadband $\delta_t$, raw log-grid price). All prices, base quantities, quote budgets, step quantizations, `CEIL`/`FLOOR` settlements, and wire strings MUST execute in checked `FixedDecimal` (`u128`, `scale <= 28`).
4. **Zero Panics & Anti-Bloat:** `#![forbid(unsafe_code)]` / zero `unsafe`. No `unwrap()`, `expect()`, `panic!()`, or `dbg!()` in non-test code (`todo!("Phase N: REQ-...")` permitted strictly on unimplemented V-Cycle phase stubs). Do not add crates when pure `std` suffices; zero runtime overrides for locked strategy constants (`REQ-CFG-006`).
5. **100% `REQ-*` Traceability:** Every requirement ID in `SPEC.md` MUST appear in `ARCHITECTURE.md` and in the owning Rust module's `//!` header.

## 5. Mandatory Pre-Commit Verification Gates (`trading_bot/`)
1. Frozen boundary intact:
   `git diff --exit-code -- crates/revx-client docs/revx-client.md`
2. Zero hardcoded currencies in `revx-mm-bot/src/`:
   `! grep -rniE "\b(btc|eur)\b|btc-eur|btc_eur|PriceEur|BaseBtc|QuoteEur" crates/revx-mm-bot/src/`
3. Sans-I/O firewall intact:
   `! grep -rnE "std::fs|std::env|revx_client|tokio|std::net|SystemTime|Instant" crates/revx-mm-bot/src/config.rs crates/revx-mm-bot/src/domain crates/revx-mm-bot/src/core crates/revx-mm-bot/src/reconciler`
4. 100% `REQ-*` coverage (`SPEC.md` vs `ARCHITECTURE.md`):
   `test -z "$(comm -23 <(grep -oE 'REQ-[A-Z]+-[0-9]+' SPEC.md | sort -u) <(grep -oE 'REQ-[A-Z]+-[0-9]+' ARCHITECTURE.md | sort -u))"`
5. Clean `riscv64gc` compilation on `titan` (`CARGO_TARGET_DIR=/srv/titan/cargo-shared/target`).
