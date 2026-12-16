# Revolut X Pair-Agnostic Market-Making Bot — V2 Dual Sans-I/O Architecture (`v2-reboot`)

**Document Status:** V-Cycle Phase 2 System & Interface Architecture  
**Governing Specification:** `SPEC.md` (`REQ-CFG-*`, `REQ-VEN-*`, `REQ-STR-*`, `REQ-SIM-*`, `REQ-EXEC-*`, `REQ-EVAL-*`)  
**Target Host:** `titan` (`riscv64gc`, 8 cores, no RVV, shared Cargo target `/srv/titan/cargo-shared/target`)  
**Frozen Boundary:** `crates/revx-client/` and `docs/revx-client.md` (read-only, zero diff)  

---

## 1. Dual Sans-I/O Architectural Philosophy

`revx-mm-bot` v2 enforces a **100% pair-agnostic dual Sans-I/O architecture** that separates pure deterministic state transitions from all network sockets, async executors, filesystem operations, process environment lookups, and OS wall-clock reads:

1. **Sans-I/O Core #1 — Strategy & Virtual Grid State Machine (`src/core/`):**
   Consumes validated market facts (`BookTick`, `ConfirmedFill`s, `BalanceSnapshot`, `ActiveSlotMask`) parameterized by runtime `PairRules` and emits a fixed-capacity passive target book (`DesiredBook`). It has zero knowledge of specific currency tickers, REST transport, order IDs, HTTP status codes, rate limits, or venue indexing lag.
2. **Sans-I/O Core #2 — Venue Protocol & Shadow Order Reconciler (`src/reconciler/`):**
   Consumes logical timestamps (`TsMs`), `DesiredBook`, and pure `VenueEvent`s (`PlaceAccepted`, `ReplaceAccepted`, `ReplaceRejected422`, `OrderNotFound404`, `RateLimited429`, `AmbiguousMutation`, `FatalError`), maintains the local `ShadowBook` (`ShadowOrderState`) and per-family `9 req/s` `FamilyPacer`, and emits pure `VenueCommand`s.
3. **Thin I/O Shells (`src/main.rs`, `src/sim/`, and `src/live/`):**
   - `src/main.rs` reads CLI arguments, process environment variables (`TARGET_BASE_CURRENCY`, `TARGET_FIAT_CURRENCY`), and optional `.env` file contents, delegating pure `.env` parsing and `TradingPair` validation to `src/config.rs` (`REQ-CFG-005..006`).
   - `src/sim/` drives `StrategyEngine` (`src/core/engine.rs`) synchronously over `market_data_v1` JSONL files (verifying `symbol == pair.symbol_dash()`) under `StrictCross` fill rules (`REQ-SIM-001..003`, `REQ-EVAL-001..003`).
   - `src/live/` drives the **exact same** `StrategyEngine` (`REQ-SIM-001`) paired with `OrderReconciler` (`src/reconciler/`) over the `VenuePort` trait implemented by `RevxVenueAdapter` around `revx_client::Client` (`REQ-VEN-001..007`, `REQ-EXEC-001..005`).

---

## 2. Layering, Module Topology & Strict Dependency DAG

### 2.1 Directed Acyclic Dependency Graph

```mermaid
flowchart TD
    subgraph ImperativeShells["Layer 2: Thin I/O & Replay Drivers"]
        MAIN["src/main.rs"]
        SIM["src/sim/{mod,reader,exchange,metrics}.rs"]
        LIVE["src/live/{mod,adapter,runner}.rs"]
        REVX["crates/revx-client (frozen)"]
    end

    subgraph SansIO["Layer 1: Dual Pure Sans-I/O State Machines (std only)"]
        CORE["src/core/{mod,deadband,anchor,startup,grid,engine}.rs"]
        RECON["src/reconciler/{mod,shadow,diff,pacing}.rs"]
    end

    subgraph Foundation["Layer 0: Pure Domain Invariants & Pair-Agnostic Config (std only)"]
        CFG["src/config.rs"]
        DOM["src/domain/{mod,money,types}.rs"]
    end

    MAIN --> CFG
    MAIN --> SIM
    MAIN --> LIVE
    SIM --> CORE
    SIM --> CFG
    SIM --> DOM
    LIVE --> CORE
    LIVE --> RECON
    LIVE --> CFG
    LIVE --> DOM
    LIVE --> REVX
    CORE --> CFG
    CORE --> DOM
    RECON --> CFG
    RECON --> DOM
    CFG --> DOM
```

### 2.2 Import Firewall & Purity Matrix

| Module Layer | Allowed Internal Imports | Allowed External Crates | Forbidden Symbols / Capabilities |
| :--- | :--- | :--- | :--- |
| `src/domain/` | None (DAG root) | `std` only | Zero `revx_client`, `tokio`, `std::net`, `std::fs`, `std::env`, `Instant`, `SystemTime`, `async`, hardcoded currencies |
| `src/config.rs` | `crate::domain` | `std` only | Zero `std::fs`, `std::env`, `revx_client`, `tokio`, `std::net`, `Instant`, `SystemTime`, runtime strategy overrides (`REQ-CFG-006`) |
| `src/core/` | `crate::domain`, `crate::config` | `std` only | Zero `reconciler`, `sim`, `live`, `revx_client`, `tokio`, `std::net`, `std::fs`, `std::env`, `Instant`, `SystemTime` |
| `src/reconciler/` | `crate::domain`, `crate::config` | `std` only | Zero `core`, `sim`, `live`, `revx_client`, `tokio`, `std::net`, `std::fs`, `std::env`, `Instant`, `SystemTime` |
| `src/sim/` | `crate::domain`, `crate::config`, `crate::core` | `std` only | Zero `live`, `reconciler`, `revx_client`, `tokio`, `std::net`, hardcoded currencies |
| `src/live/` | `crate::domain`, `crate::config`, `crate::core`, `crate::reconciler` | `std`, `revx_client` | Zero mutation of strategy parameters, hardcoded currencies, or bypass of `OrderReconciler` / `FamilyPacer` |

---

## 3. Compile-Time Invariant Types

All core invariants from `SPEC.md` §1.2 are encoded into private-field Rust types so illegal states are unrepresentable at compile time or rejected at type construction boundaries:

| Type / Trait | Module Path | Encoded Compile-Time / Constructor Invariant | Governing `REQ-*` |
| :--- | :--- | :--- | :--- |
| `TradingPair` | `domain::money` | Validated `{ base, quote }`: uppercase ASCII alphanumeric `2..=16` chars, `base != quote`; exposes `symbol_dash()` (`"{BASE}-{QUOTE}"`) and `symbol_slash()` (`"{BASE}/{QUOTE}"`). | `REQ-CFG-005`, `REQ-VEN-001`, `REQ-VEN-002` |
| `FixedDecimal` | `domain::money` | Exact `u128` mantissa + base-10 `u32` scale (`<= 28`); strict decimal formatting without scientific notation, whitespace, or leading/trailing `'.'`. | `REQ-VEN-003` |
| `Price` | `domain::money` | Private `FixedDecimal`; strictly positive (`> 0`) quote price per `1` base unit snapped to `PairRules.price_step`. Cannot mix with `BaseQty` or `QuoteAmount`. | `REQ-VEN-002`, `REQ-VEN-003` |
| `BaseQty` | `domain::money` | Private `FixedDecimal`; non-negative base asset quantity quantized via `RoundMode::Down` to `PairRules.base_step`. | `REQ-VEN-002`, `REQ-STR-008` |
| `QuoteAmount` | `domain::money` | Private `FixedDecimal`; non-negative quote notional/balance supporting `CEIL` buy debit, `FLOOR` sell credit, and `quote_settle_step`-floored buy budget alignment. | `REQ-CFG-005`, `REQ-VEN-004` |
| `PairRules` | `domain::money` | Validated via `PairRules::try_new(pair, price_step, quote_settle_step, base_step, min_base_size, min_quote_size)` requiring every step and minimum `> 0`. | `REQ-CFG-005`, `REQ-VEN-002`, `REQ-VEN-004` |
| `BalanceSnapshot` | `domain::money` | Strategy-visible `{ free_quote, reserved_quote, free_base, reserved_base }` balances with checked `total_quote()` and `total_base()`. | `REQ-STR-008`, `REQ-SIM-003`, `REQ-EVAL-003` |
| `TsMs` | `domain::types` | Private `u64` millisecond timestamp value passed explicitly into Sans-I/O state machines (eliminates wall-clock calls). | `REQ-STR-001`, `REQ-EXEC-002`, `REQ-EXEC-004` |
| `BarSide` | `domain::types` | Two-variant enum `{ Buy, Sell }` (`flip()`); excludes `revx_client::Side::Unknown` from internal domain state. | `REQ-VEN-001`, `REQ-STR-004`, `REQ-STR-009` |
| `BarNum` | `domain::types` | Private `u16` validated strictly in `1..=200`. | `REQ-CFG-002`, `REQ-STR-004` |
| `SlotIdx` | `domain::types` | Private `u8` validated strictly in `0..200`; computes exact slot log-offset $u_k = (k - 99.5)\Delta$. | `REQ-CFG-002`, `REQ-STR-004` |
| `GridSlot` | `domain::types` | Persistent per-node tuple `{ side: BarSide, bar_num: BarNum, pending_rearm: bool, last_fill_price: Option<Price> }`. | `REQ-STR-004`, `REQ-STR-009` |
| `GridSlots` | `core::grid` | Private `[GridSlot; 200]` array whose constructor verifies an exact bijection of `BarNum` onto `1..=200` ($\sum n_k = 20\,100$) and whose mutators permute only within-bijection. | `REQ-CFG-002`, `REQ-STR-004`, `REQ-STR-009` |
| `QuoteIntent` | `domain::types` | Passive order specification `{ slot: SlotIdx, bar_num: BarNum, side: BarSide, price: Price, base_size: BaseQty }`. | `REQ-VEN-001`, `REQ-STR-008` |
| `DesiredBook` | `domain::types` | Fixed-size arrays `{ buys: [Option<QuoteIntent>; 2], sells: [Option<QuoteIntent>; 2] }` (zero heap `Vec`, impossible to emit `> 2` orders/side). | `REQ-CFG-001`, `REQ-STR-008` |
| `ShadowOrderState` | `reconciler::shadow` | Explicit lifecycle enum (`Idle`, `PendingVisibility`, `RestingActive`, `Canceling`, `CancelingForRepost`, `PendingReconcile`). | `REQ-VEN-007`, `REQ-EXEC-003..005` |
| `VenueCommand` | `domain::types` | Pure outbound command union (`PlaceLimit`, `ReplaceLimit`, `CancelOrder`, `CancelAllOrders`, `QueryOrder`, `QueryActiveOrders`, `QueryHistoricalOrders`, `QueryBalances`). | `REQ-VEN-001`, `REQ-EXEC-001..005` |
| `VenueEvent` | `domain::types` | Pure inbound venue outcome union translating HTTP receipts, `404`s, `422`s, `429`s, `502..=504` ambiguous mutations, and fatal errors into deterministic inputs. | `REQ-VEN-006..007`, `REQ-EXEC-001..005` |
| `EngineError` | `core::engine` | Typed strategy/math error enum (zero panicking `.unwrap()` / `.expect()`). | `REQ-STR-001..010` |
| `ConfigError` | `config` | Startup configuration/dotenv/CLI validation error (`MissingEnvVar`, `InvalidTradingPair`, `MalformedDotEnv`, `UnsupportedTuningOverride`, etc.). | `REQ-CFG-001..006` |
| `VenuePort` | `live::adapter` | Port trait abstracting async Revolut X venue I/O (`load_pair_rules`, `poll_book_tick`, `execute_command`) behind pure `domain` types for deterministic fault-injection testing. | `REQ-VEN-001..007`, `REQ-EXEC-001..005` |

---

## 4. Canonical Data Flows

### 4.1 Flow (a): Environment Pair Resolution & Cold/Warm Startup Optimization (`REQ-CFG-005`, `REQ-STR-002..007`, `REQ-VEN-002`, `REQ-VEN-005`)

1. **Runtime Pair Resolution (`src/main.rs` -> `src/config.rs`):**
   - `src/main.rs` reads `TARGET_BASE_CURRENCY` and `TARGET_FIAT_CURRENCY` from process environment variables and reads `.env` file contents if present, passing pure string slices to `config::resolve_trading_pair(...)` (`REQ-CFG-005`).
   - `config::parse_dotenv(...)` rejects malformed `.env` lines (`ConfigError::MalformedDotEnv { line }`), enforces process-env priority over `.env` fallback (`ConfigError::MissingEnvVar`), and constructs a validated `TradingPair` (`ConfigError::InvalidTradingPair`).
2. **Preflight (Live) or Dataset Init (Sim):**
   - **Live (`live::runner::LiveRunner`):** Calls `VenuePort::load_pair_rules(&pair)` (`GET /1.0/configuration/pairs`, matching `pair.symbol_slash()` or `pair.symbol_dash()`) to validate `status == "active"` and construct `PairRules::try_new(...)` (`REQ-VEN-002`), fetches account active orders (`QueryActiveOrders`) to verify open orders `< MAX_TOTAL_ACTIVE_ORDERS = 296` (`REQ-VEN-005`), and queries initial `BalanceSnapshot` (`QueryBalances`).
   - **Sim (`sim::run_simulation`):** Receives `SimRunConfig` containing `TradingPair` and `PairRules`, and verifies `MANIFEST.json` + JSONL symbols match `pair.symbol_dash()` (`SimError::SymbolMismatch` on mismatch) (`REQ-SIM-002`).
   - **Warm vs. Cold Anchor Seed:** If an optional warmup EMA seed $M_0 > 0$ is provided (`EmaAnchor::new(Some(m0))`), $M_0$ starts warm; otherwise on the first valid `BookTick` ($0 < B_0 < A_0$), $M_0$ defaults to $P_0 = (B_0 + A_0)/2$ (`REQ-STR-003`) while `DeadbandWindow` bootstraps $\delta_0 = \ln(A_0 / B_0)$ (`REQ-STR-002`).
3. **Inventory- & EMA-Aware Grid Initialization (`core::startup::StartupOptimizer`):**
   - Computes initial quote equity $c_0 = Q_0^{\text{quote}} + Q_0^{\text{base}} \cdot P_0$ and clamped integer Sell weight target $S_{\text{sell}}^* = \operatorname{round}((Q_0^{\text{base}} \cdot P_0 / c_0) \cdot 20\,100) \in \{0..=20\,100\}$ (`REQ-STR-005`).
   - Sweeps all 201 splits $K_{\text{sell}} \in \{0..=200\}$ ($K_{\text{buy}} = 200 - K_{\text{sell}}$), setting $\text{shift}_0(K_{\text{sell}}) = \ln(P_0 / M_0) + (K_{\text{sell}} - 100)\Delta$ and exact integer canonical distance ranks $r_k \in \{1..=200\}$ sorted by `(|2*k + 1 - 2*K_buy|, k)` (`REQ-STR-005`).
   - Solves the exact $L_2$-optimal permutation `{n_k}` of `1..=200` via binary search over integer Lagrange multiplier $m \in [-200, +200]$ on $q_k(m) = r_k + m \cdot \mathbf{1}_{k \in \text{Sell}}$ with deterministic adjacent `(Sell, Buy)` tie swaps (`REQ-STR-006`).
   - Selects $K_{\text{sell}}^*$ lexicographically minimizing $|S_{\text{sell}} - S_{\text{sell}}^*|$, then $J(K_{\text{sell}}) = \frac{1}{N}\sum ((n_k - r_k)/N)^2 + 0.20 \cdot |\text{shift}_0(K_{\text{sell}})| / W$, producing a validated `GridSlots` bijection with `pending_rearm = false` (`REQ-STR-007`).

### 4.2 Flow (b): Hot-Path Tick Evaluation & Skipped-Order Grid Shift (`REQ-STR-001..004`, `REQ-STR-008`, `REQ-STR-010`, `REQ-VEN-004`)

```mermaid
sequenceDiagram
    participant Driver as Sim / Live Runner
    participant Engine as StrategyEngine (core/engine.rs)
    participant Ind as DeadbandWindow + EmaAnchor
    participant Grid as GridSlots (core/grid.rs)

    Driver->>Engine: step(TickStepInput { raw_ts, raw_bid, raw_ask, confirmed_fills, active_mask, balances })
    Engine->>Engine: 1. Validate 0 < B_t < A_t (REQ-STR-001; skip if degenerate)
    Engine->>Ind: 2. Update 60s deadband delta_t & frozen/decaying 24h EMA M_t (REQ-STR-002, REQ-STR-003)
    Engine->>Grid: 3. Flip filled slots, latch pending_rearm=true, re-sort Buy/Sell pools (REQ-STR-009)
    Engine->>Grid: 4. compute_skip_shift excluding active_mask (+/- 1 bp, non-contiguous guard) (REQ-STR-010)
    Engine->>Grid: 5. Clear pending_rearm where ln clearance >= 0.5*delta_t AND BBO passive (REQ-STR-009)
    Engine->>Grid: 6. select_desired_book: s_n sizing, quote_settle_step buy align, top-2/side (REQ-STR-008, REQ-VEN-004)
    Engine-->>Driver: TickStepOutput { desired_book: DesiredBook([Option<QuoteIntent>; 2] x 2), ... }
```

- **Degenerate / Non-Monotonic Protection (`REQ-STR-001`):** Missing sides, non-positive prices, or $A_t \le B_t$ short-circuit at Step 1 returning `tick_accepted = false` with zero mutations. Timestamps with $\Delta t_{\text{ms}} \le 0$ freeze $\alpha = 0$ and leave `DeadbandWindow` untouched.
- **Skipped-Order Shift (`REQ-STR-010`):** Slots flagged in `active_mask` (`ShadowOrderState::is_occupying_slot()` in live; resting virtual orders in sim) or having `pending_rearm == true` are excluded. Grid raw prices include the dynamic half-deadband spacing $g_t = \max(0.0, \frac{1}{2}\delta_t - \frac{1}{2}\Delta)$ (`Buy`: $u_k - g_t$; `Sell`: $u_k + g_t$). Non-active, non-rearming `Sell` bars with $p_k^{\text{raw}} < B_t$ shift $\text{shift}_t \mathrel{+}= \Delta$; non-active, non-rearming `Buy` bars with $p_k^{\text{raw}} > A_t$ shift $\text{shift}_t \mathrel{-}= \Delta$, guarded against live-lag non-contiguity conflicts and capped at `MAX_SKIP_SHIFT_STEPS_PER_TICK = 10_000`.
- **Capital-Safe Top-2 Emission (`REQ-STR-008`, `REQ-VEN-004`):** Candidate passive bars (`!pending_rearm`, `Buy` snapped `Down` to `pair_rules.price_step` $< A_t$, `Sell` snapped `Up` to `pair_rules.price_step` $> B_t$) are ordered nearest-to-$P_t$ first. Buy budgets $b_n = \min(s_n, Q_{\text{rem}}^{\text{quote}})$ (with $s_n = \max(\text{pair\_rules.min\_quote\_size}, n \cdot c_t / 20\,100)$) are floored to `pair_rules.quote_settle_step` ($b_n^{\text{settle}}$) before flooring base size to `pair_rules.base_step`, with `+1 base_step` eligibility lift if `base_step` truncation on $s_n \ge \text{min\_quote\_size}$ caused $p \cdot q < \text{min\_quote\_size}$ and available balance covers it, guaranteeing zero overdraft (`free_quote >= 0`). Any bar failing `pair_rules.min_base_size` or `pair_rules.min_quote_size` is skipped with zero redistribution.

### 4.3 Flow (c): Fill Flip & Within-Side Monotonic Pool Reorder (`REQ-STR-009`, `REQ-VEN-004`)

1. **Settlement:** Confirmed full fills debit $\operatorname{CEIL}_{\Delta_q}(p \cdot q)$ quote balance (on `Buy`) or credit $\operatorname{FLOOR}_{\Delta_q}(p \cdot q)$ quote balance (on `Sell`) at `0%` maker fee (`REQ-VEN-004`, $\Delta_q = \text{pair\_rules.quote\_settle\_step}$).
2. **In-Place Flip, `last_fill_price` & Hysteresis Latch:** For each filled `SlotIdx(k)`, `GridSlots` flips `slots[k].side` (`Buy <-> Sell`) on the same node $k$, stores `last_fill_price = Some(fill.price)`, and sets `slots[k].pending_rearm = true`, moving `slots[k].bar_num` from the filled side's pool to the opposite side's pool.
3. **Within-Side Pool Re-Sort:** When $\ge 1$ fill occurs on tick $t$, `GridSlots::apply_fills_and_reorder` collects all `BarNum`s currently on `Buy` slots, sorts them ascending, and assigns them to `Buy` slots ordered ascending by `(|\ln(p_k^{\text{raw}} / P_t)|, k)`; it repeats the identical procedure independently for `Sell` slots. Thus the global `{1..=200}` bijection ($\sum n_k = 20\,100$) and exact post-flip `Buy` and `Sell` pool sums are conserved while restoring monotonic bar size increasing away from mid $P_t$.
4. **Hysteresis Rearm Clearing:** On subsequent ticks (Step 5), `pending_rearm` clears to `false` only once $P_t$ retreats by at least $\frac{1}{2}\delta_t$ in log-space onto the passive side ($p_k^{\text{raw}} \le P_t e^{-\frac{1}{2}\delta_t}$ and $p_k^{\text{snap}} < A_t$ and $p_k^{\text{snap}} < p_{\text{last}}$ for `Buy`; $p_k^{\text{raw}} \ge P_t e^{+\frac{1}{2}\delta_t}$ and $p_k^{\text{snap}} > B_t$ and $p_k^{\text{snap}} > p_{\text{last}}$ for `Sell`).

### 4.4 Flow (d): Non-Blocking Live Reconciliation (`REQ-VEN-001`, `REQ-VEN-005..007`, `REQ-EXEC-001..005`)

1. **Diff Ordering (`reconciler::diff::compute_reconcile_diff`):**
   - **Keep & Anti-Churn `PUT`:** `PendingVisibility` on same side, or `RestingActive` matching desired `side`, `price`, and $|\Delta q| / q_{\text{old}} < 1\%$ emits `0` commands.
   - **Cancel First & Periodic Orphan Purge:** Undesired active slots transition to `Canceling` and emit `VenueCommand::CancelOrder` first to release reserved funds and keep active orders `<= 2`/side (`<= 4` total, `< 296` account). Periodic `5 s` `QueryActiveOrders` scans cancel any untracked active order on `pair.symbol_dash()`.
   - **Replace (`PUT`) & New-ID Remap (`REQ-VEN-007`, `REQ-EXEC-001`, `REQ-EXEC-003`):** Desired `RestingActive` slot with `filled_base == 0` and changed `price` or $\ge 1\%$ size change emits `VenueCommand::ReplaceLimit` with a fresh UUID v4 `ClientCid`. On `VenueEvent::ReplaceAccepted`, `ShadowBook` overwrites `venue_order_id` with `new_venue_order_id`, updates `client_order_id`, and enters `PendingVisibility { mutated_at: now }`.
   - **Place (`POST`) & Side-Serialized Quota:** Desired `Idle` slot (when per-side non-`Idle` count `< 2`, no `CancelingForRepost` active on that side, total tracked non-idle `< 4`, and account active `< 296`) emits `VenueCommand::PlaceLimit` with a fresh UUID v4 `ClientCid`, translated by `RevxVenueAdapter` into `PlaceOrder` on `pair.symbol_dash()` with `OrderConfig::Limit`, `TimeInForce::Gtc`, and `execution_instructions: Some(vec!["POST_ONLY".into()])` (`REQ-VEN-001`).
2. **`HTTP 422` Partial-Fill / Cross Fallback (`REQ-VEN-007`, `REQ-EXEC-003`):**
   - If `PUT /1.0/orders/{id}` returns `HTTP 422` (`VenueEvent::ReplaceRejected422`), `OrderReconciler` transitions the slot to `ShadowOrderState::CancelingForRepost`, queues `VenueCommand::CancelOrder` + `QueryOrder` / `QueryBalances` to reconcile any partial or full fill delta without blocking, and re-evaluates `DesiredBook` on the next tick.
3. **`HTTP 429` Per-Family Pacing & Backoff (`REQ-VEN-006`, `REQ-EXEC-002`):**
   - `FamilyPacer` enforces `9 req/s` (`112 ms` minimum interval) independently across `MarketData`, `OrdersRead`, `OrdersMutate`, and `AccountRead`. On `VenueEvent::RateLimited429 { family, retry_after_ms, at }`, `FamilyPacer` advances `next_allowed_at[family] = at + retry_after_ms.unwrap_or(250)` (milliseconds) without sleeping on the event loop.
4. **`600 ms` Post-Mutation Visibility Grace (`REQ-VEN-007`, `REQ-EXEC-004`):**
   - While `now.signed_delta_ms(mutated_at) < 600`, `ShadowBook` retains newly placed or `PUT`-replaced orders in `ShadowOrderState::PendingVisibility`; a transient `VenueEvent::OrderNotFound404` or omission from `ActiveOrdersReport` within this `600 ms` window is ignored rather than treated as closed.
5. **`AmbiguousExecution` & `Fatal` Kill-Switch (`REQ-EXEC-005`):**
   - `HTTP 502..=504`, mid-flight timeouts, and response decode failures emit `VenueEvent::AmbiguousMutation`, latching the slot into `ShadowOrderState::PendingReconcile` until `QueryActiveOrders` + `QueryHistoricalOrders` resolve whether `client_order_id` landed.
   - `ErrorKind::Fatal` (`HTTP 3xx`, `401`, `403`, `405`, `410`, bad key/clock) emits `VenueEvent::FatalError`, halting new quotes immediately and triggering `VenueCommand::CancelAllOrders`.

### 4.5 Flow (e): Offline `StrictCross` Replay vs. 50/50 Static Benchmark (`REQ-SIM-001..003`, `REQ-EVAL-001..003`)

1. **Manifest, Symbol Match & Raw Decimal Ingestion (`sim::reader`):** Validates `market_data/MANIFEST.json` (`schema == "market_data_v1"`, per-file SHA-256, `tick_count`, and `symbol == pair.symbol_dash()`), streaming ordered ticks from the indexed `.jsonl` files, rejecting mismatched symbols with `SimError::SymbolMismatch`, and parsing raw JSON number lexemes (`best_bid`, `best_ask`) directly into `Price` without binary `f64` round-trip drift (`REQ-SIM-002`).
2. **Next-Tick `StrictCross` Matching (`sim::exchange::SimExchange`):** Resting orders placed/updated at tick $t - 1$ match at tick $t$ **iff** $A_t < p_{\text{buy}}$ (for `Buy`) or $B_t > p_{\text{sell}}$ (for `Sell`) in price-priority order at maker price $p_{\text{order}}$, settling `CEIL` (`pair_rules.quote_settle_step`) on buys and `FLOOR` (`pair_rules.quote_settle_step`) on sells (`REQ-SIM-003`, `REQ-EVAL-001`, `REQ-VEN-004`).
3. **Unified `StrategyEngine` Call (`REQ-SIM-001`):** Feeds `ConfirmedFill`s, virtual `BalanceSnapshot`, and `SimExchange::active_slot_mask()` into `StrategyEngine::step(...)`, then applies the returned `DesiredBook` back to `SimExchange` for tick $t + 1$.
4. **50/50 Benchmark & Invariant Audit (`sim::metrics`):** Tracks $V_t^{\text{strat}} = Q_t^{\text{quote}} + Q_t^{\text{base}} \cdot P_t$ against $V_t^{\text{bench}} = \frac{1}{2}c_0 + \frac{c_0}{2P_0}P_t$ (`REQ-EVAL-002`), computing excess return $R_{\text{excess}}$ and relative max drawdown ($\Delta\text{MDD}$, $\text{MDD}_{\text{ratio}}$) while asserting bijection conservation (`sum == 20_100`), `<= 2` orders/side, non-negative `free_quote`/`free_base` balances, and `POST_ONLY` BBO bounds on 100% of ticks (`REQ-EVAL-003`).

---

## 5. Bidirectional `REQ-*` Traceability Matrix (All 34 Requirements)

| `REQ-*` ID | Owning Rust Module Path(s) | Public Struct / Enum / Trait / Fn Symbols | Planned Phase 3–4 Test Module(s) |
| :--- | :--- | :--- | :--- |
| `REQ-CFG-001` | `src/config.rs`, `src/domain/types.rs` | `ACTIVE_ORDERS_PER_SIDE`, `MAX_STRATEGY_ACTIVE_ORDERS`, `DesiredBook` | `core::grid::tests` (P3), `sim::metrics::tests` (P3) |
| `REQ-CFG-002` | `src/config.rs`, `src/domain/types.rs`, `src/core/grid.rs` | `NB_BARS`, `GRID_STEP_LN`, `GRID_HALF_RANGE_LN`, `TRIANGULAR_DENOM`, `BarNum`, `SlotIdx`, `GridSlots` | `domain::types::tests` (P3), `core::grid::tests` (P3) |
| `REQ-CFG-003` | `src/config.rs`, `src/core/anchor.rs` | `EMA_HORIZON_SECS`, `EmaAnchor` | `core::anchor::tests` (P3) |
| `REQ-CFG-004` | `src/config.rs`, `src/core/deadband.rs` | `DEADBAND_WINDOW_SECS`, `DEADBAND_WINDOW_MS`, `DeadbandWindow` | `core::deadband::tests` (P3) |
| `REQ-CFG-005` | `src/config.rs`, `src/domain/money.rs`, `src/main.rs`, `src/core/grid.rs` | `TradingPair`, `ENV_TARGET_BASE_CURRENCY`, `ENV_TARGET_FIAT_CURRENCY`, `parse_dotenv`, `resolve_trading_pair`, `PairRules::try_new` | `config::tests` (P3), `domain::money::tests` (P3), `core::grid::tests` (P3) |
| `REQ-CFG-006` | `src/config.rs`, `src/main.rs` | `ConfigError`, `RunMode`, `SimRunConfig`, `LiveRunConfig`, `parse_cli_args` | `config::tests` (P3), `titan` workspace build gate (P2–P4) |
| `REQ-VEN-001` | `src/config.rs`, `src/domain/money.rs`, `src/domain/types.rs`, `src/live/adapter.rs` | `POST_ONLY_INSTRUCTION`, `TradingPair::symbol_dash`, `VenueCommand::PlaceLimit`, `RevxVenueAdapter` | `live::adapter::tests` (`wiremock`, P4) |
| `REQ-VEN-002` | `src/domain/money.rs`, `src/live/adapter.rs` | `TradingPair::symbol_slash`, `Price`, `BaseQty`, `QuoteAmount`, `PairRules::try_new`, `VenuePort::load_pair_rules` | `domain::money::tests` (P3), `live::adapter::tests` (P4) |
| `REQ-VEN-003` | `src/domain/money.rs` | `FixedDecimal`, `RoundMode`, `MoneyError`, `Price::format_wire`, `BaseQty::format_wire` | `domain::money::tests` (unit + property, P3) |
| `REQ-VEN-004` | `src/domain/money.rs`, `src/core/grid.rs`, `src/sim/exchange.rs` | `QuoteAmount::settle_buy_ceil`, `QuoteAmount::settle_sell_floor`, `QuoteAmount::align_buy_base_down` | `domain::money::tests` (P3), `sim::exchange::tests` (P3) |
| `REQ-VEN-005` | `src/config.rs`, `src/reconciler/shadow.rs`, `src/reconciler/diff.rs` | `VENUE_HARD_OPEN_ORDER_CAP`, `MAX_TOTAL_ACTIVE_ORDERS`, `ShadowBook`, `compute_reconcile_diff` | `reconciler::diff::tests` (P4), `live::runner::tests` (P4) |
| `REQ-VEN-006` | `src/config.rs`, `src/domain/types.rs`, `src/reconciler/pacing.rs` | `CLIENT_PACING_RPS`, `CLIENT_MIN_INTERVAL_MS`, `EndpointFamily`, `FamilyPacer` | `reconciler::pacing::tests` (P4), `live::adapter::tests` (P4) |
| `REQ-VEN-007` | `src/domain/types.rs`, `src/reconciler/shadow.rs`, `src/live/adapter.rs` | `VenueEvent::ReplaceAccepted`, `VenueEvent::ReplaceRejected422`, `VenueEvent::OrderNotFound404`, `ShadowOrderState` | `reconciler::shadow::tests` (P4), `live::adapter::tests` (P4) |
| `REQ-STR-001` | `src/domain/types.rs`, `src/core/deadband.rs`, `src/core/anchor.rs`, `src/core/engine.rs` | `BookTick::try_new`, `TsMs`, `StrategyEngine::step` | `domain::types::tests` (P3), `core::engine::tests` (P3) |
| `REQ-STR-002` | `src/core/deadband.rs` | `DeadbandWindow`, `DeadbandWindow::observe`, `DeadbandWindow::current` | `core::deadband::tests` (unit + property, P3) |
| `REQ-STR-003` | `src/core/anchor.rs` | `EmaAnchor`, `EmaAnchor::new`, `EmaAnchor::update` | `core::anchor::tests` (unit + property, P3) |
| `REQ-STR-004` | `src/domain/types.rs`, `src/core/grid.rs` | `BarSide`, `BarNum`, `SlotIdx`, `SlotIdx::log_offset_ln`, `GridSlot`, `GridSlots` | `core::grid::tests` (bijection property, P3) |
| `REQ-STR-005` | `src/core/startup.rs` | `StartupInputs`, `StartupOptimizer::canonical_distance_ranks`, `StartupOptimizer::shift_for_split` | `core::startup::tests` (extreme $f_{\text{base}}$ + ranks, P3) |
| `REQ-STR-006` | `src/core/startup.rs` | `StartupOptimizer::solve_l2_permutation`, `StartupOptimizer::feasible_sell_sum_bounds` | `core::startup::tests` ($L_2$ optimality property, P3) |
| `REQ-STR-007` | `src/config.rs`, `src/core/startup.rs` | `STARTUP_SHIFT_PENALTY_WEIGHT`, `StartupPlan`, `StartupOptimizer::optimize` | `core::startup::tests` (50/50 centering + EMA pull, P3) |
| `REQ-STR-008` | `src/core/grid.rs`, `src/domain/types.rs` | `select_desired_book`, `QuoteIntent`, `DesiredBook` | `core::grid::tests` (capital-safety + zero-redist, P3) |
| `REQ-STR-009` | `src/core/grid.rs`, `src/domain/types.rs` | `ConfirmedFill`, `GridSlots::apply_fills_and_reorder`, `GridSlots::update_rearm_gates` | `core::grid::tests` (pool sum conservation + rearm, P3) |
| `REQ-STR-010` | `src/config.rs`, `src/core/grid.rs`, `src/domain/types.rs` | `MAX_SKIP_SHIFT_STEPS_PER_TICK`, `ActiveSlotMask`, `SkipShiftOutcome`, `compute_skip_shift` | `core::grid::tests` (non-oscillation + lag guard, P3) |
| `REQ-SIM-001` | `src/core/engine.rs`, `src/sim/mod.rs`, `src/live/runner.rs` | `StrategyEngine`, `TickStepInput`, `TickStepOutput`, `run_simulation`, `LiveRunner` | `core::engine::tests` (P3), `sim::tests` (P3), `live::runner::tests` (P4) |
| `REQ-SIM-002` | `src/sim/mod.rs`, `src/sim/reader.rs` | `SimError::SymbolMismatch`, `DatasetManifest`, `ManifestFileEntry`, `RawJsonlTick`, `ManifestReader` | `sim::reader::tests` (SHA-256 + symbol match + raw lexeme decimal, P3) |
| `REQ-SIM-003` | `src/sim/exchange.rs`, `src/sim/mod.rs` | `SimExchange`, `SimError`, `run_simulation` | `sim::exchange::tests` (`x86_64` vs `riscv64` determinism, P3) |
| `REQ-EXEC-001` | `src/reconciler/diff.rs`, `src/reconciler/mod.rs`, `src/domain/types.rs` | `CidSource`, `ClientCid`, `DiffPlan`, `compute_reconcile_diff`, `OrderReconciler` | `reconciler::diff::tests` (P4), `live::runner::tests` (P4) |
| `REQ-EXEC-002` | `src/reconciler/pacing.rs`, `src/config.rs` | `DEFAULT_RETRY_AFTER_MS`, `FamilyPacer`, `FamilyPacer::record_rate_limited` | `reconciler::pacing::tests` (P4), `live::adapter::tests` (P4) |
| `REQ-EXEC-003` | `src/reconciler/shadow.rs`, `src/reconciler/mod.rs` | `ShadowOrderState::CancelingForRepost`, `ShadowBook::apply_event`, `OrderReconciler::on_venue_event` | `reconciler::shadow::tests` (P4), `live::adapter::tests` (P4) |
| `REQ-EXEC-004` | `src/config.rs`, `src/reconciler/shadow.rs` | `VISIBILITY_GRACE_MS`, `ShadowOrderState::PendingVisibility`, `ShadowBook::is_within_visibility_grace` | `reconciler::shadow::tests` (`404` `<600ms` vs `>=600ms`, P4) |
| `REQ-EXEC-005` | `src/reconciler/shadow.rs`, `src/reconciler/mod.rs`, `src/live/runner.rs` | `ShadowOrderState::PendingReconcile`, `OrderReconciler::fatal_halt_reason`, `LiveRunner::shutdown_kill_switch` | `reconciler::shadow::tests` (P4), `live::runner::tests` (P4) |
| `REQ-EVAL-001` | `src/sim/exchange.rs` | `RestingSimOrder`, `SimExchange::step_strict_cross`, `SimExchange::apply_desired_book` | `sim::exchange::tests` (touch vs strict cross, P3) |
| `REQ-EVAL-002` | `src/sim/metrics.rs` | `BenchmarkTracker`, `BenchmarkTracker::observe_mid` | `sim::metrics::tests` (50/50 static curve, P3) |
| `REQ-EVAL-003` | `src/sim/metrics.rs` | `InvariantAuditSummary`, `EvaluationReport`, `MetricsCollector` | `sim::metrics::tests` + full `market_data/` replay gate (P3) |

---

## 6. Frozen-Crate & Dependency Notes

1. **Zero External Dependencies Added in Phase 2–3 (`Cargo.toml` Frozen):**
   - `.env` parsing in `src/config.rs` is 100% pure `std` (zero external `dotenv` crate), while `src/main.rs` performs the thin filesystem/process-env reads so `src/config.rs` preserves pure Sans-I/O determinism.
   - `VenuePort` uses native Rust 2024 `std::future::Future`, `ClientCid` uses a pure-`std` 16-byte UUID v4 representation bridged to `revx_client::ClientOrderId` inside `live/adapter.rs`, and `sim/reader.rs` targets pure-`std` FIPS 180-4 SHA-256 and raw decimal token parsing.
2. **Phase 4 (`live/`) Prerequisite:**
   Implementing `RevxVenueAdapter` JSON body extraction on `revx_client::Client::{pairs, currencies, balances, active_orders, historical_orders, order}` and driving `LiveRunner` on an async timer loop + `wiremock` tests in Phase 4 will promote existing `Cargo.lock` crates (`serde_json`, `tokio`, and dev-dependency `wiremock`) into `crates/revx-mm-bot/Cargo.toml`.
