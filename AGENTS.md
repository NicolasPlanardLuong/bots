# `trading_bot` — Agent Engineering Contract

## 1. Topology & Frozen Boundaries
- Workspace root: `Cargo.toml` (`resolver = "3"`, `edition = "2024"`, `unsafe_code = "forbid"`).
- **Frozen read-only:** `crates/revx-client/` and `docs/revx-client.md` (`git diff` MUST remain empty).
- **Living snapshot:** `docs/STATE.md`; **single agent:** `.agents/agents/executor/agent.md`.
- **Single-bot multi-subaccount architecture:** Bot crates live under `crates/` as a single binary instantiable per subaccount via `--env-file` / `Client::from_env_file` (see `.env.example`), with external credentials in `../local_bots/`.

## 2. Remote Execution (`just` Only)
- Edit locally in `/home/nicolas/titan-repos/trading_bot` (NFSv4.2 mount `/srv/titan/repos/trading_bot` on `titan`, `riscv64gc` without RVV).
- **Never** run `cargo` or `rustc` locally on `x86_64`, and never create a local `target/` directory.
- Run all Rust/workspace checks exclusively via `just <recipe>` (see `justfile`).

## 3. Secret Firewall
- **Never** read, list, grep, print, log, or stage `../local_bots/`, `.env` (except `.env.example`), `*.pem`, or `*.key`.
- Never mutate process-wide environment variables (`std::env::set_var`) in bots or async tests; load per-subaccount credentials via `Client::from_env_file`.

## 4. Non-Negotiable Rust & Revolut X Invariants
All code under `crates/` MUST follow [`docs/revx-client.md`](docs/revx-client.md):
1. **Zero `unsafe`:** `#![forbid(unsafe_code)]` workspace-wide.
2. **Zero-float money:** Never use `f64`/`f32` for money, prices, sizes, or step rounding; use checked `u128` fixed-point arithmetic or `rust_decimal` with strict decimal string formatting.
3. **Zero panics in production:** No `.unwrap()`, `.expect()`, `panic!()`, `dbg!()`, or unchecked indexing (`slice[i]`) outside tests.
4. **Venue & error discipline:** Dispatch every `revx_client::Error` via `err.classify()`:
   - Reconcile by `ClientOrderId` on `AmbiguousExecution` (never blindly retry mutating calls).
   - Update tracked `venue_order_id` immediately from `replace_order` receipts and mint a fresh UUID v4 `ClientOrderId` per order/replacement.
   - Honor `Retry-After` (`err.retry_after()`) on HTTP `429` (`RateLimited`).

## 5. Doc Sync & Git Protocol
- Update `docs/STATE.md` at the end of every task that modifies the repository.
- Pre-commit gates: `just ci`, `just check-frozen`, and `just security`.
- Stage explicitly (`git add <paths>`); never use `git add -A` or `git add .`.
- Use Conventional Commits; never run `git commit` or `git push` without explicit instruction.
