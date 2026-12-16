# Revolut X Pair-Agnostic Market-Making Bot — V2.1 Dual Sans-I/O Architecture (`v2-reboot`)

**Document Status:** V-Cycle Phase 2 System & Interface Architecture (**v2.1**, aligned with `SPEC.md` v2.1)  
**Governing Specification:** `SPEC.md` (`REQ-CFG-*`, `REQ-VEN-*`, `REQ-STR-*`, `REQ-SIM-*`, `REQ-EXEC-*`, `REQ-EVAL-*`)  
**Target Host:** `titan` (`riscv64gc`, 8 cores, no RVV, shared Cargo target `/srv/titan/cargo-shared/target`)  
**Frozen Boundary:** `crates/revx-client/` and `docs/revx-client.md` (read-only, zero diff)  
**Audit Baseline:** [`docs/audits/AUDIT_ANOMALIES_V2.md`](docs/audits/AUDIT_ANOMALIES_V2.md) (`AUD-001`..`AUD-014`)

---

## 1. Dual Sans-I/O Architectural Philosophy

`revx-mm-bot` v2 enforces a **100% pair-agnostic dual Sans-I/O architecture** that separates pure deterministic state transitions from all network sockets, async executors, filesystem operations, process environment lookups, and OS wall-clock reads:

1. **Sans-I/O Core #1 — Strategy & Virtual Grid State Machine (`src/core/`):**
   Consumes validated market facts (`BookTick`, `ConfirmedFill`s, `BalanceSnapshot`, `ActiveSlotMask`) parameterized by runtime `PairRules` and emits a fixed-capacity passive target book (`DesiredBook`). It has zero knowledge of specific currency tickers, REST transport, order IDs, HTTP status codes, rate limits, or venue indexing lag.
2. **Sans-I/O Core #2 — Venue Protocol & Shadow Order Reconciler (`src/reconciler/`):**
   Consumes logical timestamps (`TsMs`), `DesiredBook`, and pure `VenueEvent`s (`PlaceAccepted`, `ReplaceAccepted`, `ReplaceRejected422`, `OrderNotFound404`, `RateLimited429`, `AmbiguousMutation`, `FatalError`), maintains the local `ShadowBook` (`ShadowOrderState`) and per-family `9 req/s` `FamilyPacer`, and emits pure `VenueCommand`s.
3. **Thin I/O Shells (`src/main.rs`, `src/sim/`, and `src/live/`):**
   - `src/main.rs` reads CLI arguments, process environment variables (`TARGET_BASE_CURRENCY`, `TARGET_FIAT_CURRENCY`), and optional `.env` file contents, delegating pure `.env` parsing and `TradingPair` validation to `src/config.rs` (`REQ-CFG-005..006`).
   - `src/sim/` drives `StrategyEngine` (`src/core/engine.rs`) synchronously over `market_data_v1` JSONL files (verifying `symbol == pair.symbol_dash()`) under baseline `StrictCross` fill rules, AND supports a **realistic reconciler-in-the-loop** replay mode wiring `StrategyEngine` through `OrderReconciler` (`src/reconciler/`) over a simulated asynchronous venue harness (`REQ-SIM-001..003`, `REQ-EVAL-001..003`).
   - `src/live/` drives the **exact same** `StrategyEngine` (`REQ-SIM-001`) paired with `OrderReconciler` (`src/reconciler/`) over the `VenuePort` trait implemented by `RevxVenueAdapter` around `revx_client::Client`, enforcing post-`await` `TsMs` sampling and exact Layer 2 epoch balance accounting (`REQ-VEN-001..007`, `REQ-EXEC-001..005`).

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
    SIM --> RECON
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
| `src/sim/` | `crate::domain`, `crate::config`, `crate::core`, `crate::reconciler` | `std` only | Zero `live`, `revx_client`, `tokio`, `std::net`, `SystemTime`, `Instant`, hardcoded currencies |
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
| `ShadowOrderState` | `reconciler::shadow` | Explicit lifecycle enum (`Idle`, `PendingVisibility`, `RestingActive`, `Canceling`, `CancelingForRepost`, `PendingReconcile`) with `1_500 ms` / `2_000 ms` post-`await` graces, `404` cancel fill-verify, and `429`/`Transient` recovery. | `REQ-VEN-007`, `REQ-EXEC-001..005` |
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
    Engine->>Grid: 3. Flip filled slots, record last_fill_price, latch pending_rearm=true (REQ-STR-009)
    Engine->>Grid: 4. compute_skip_shift (150bps stall escape) then re-sort pools & sync bar weights (REQ-STR-010, REQ-STR-008)
    Engine->>Grid: 5. Clear pending_rearm: 0.5*delta_t AND BBO passive AND 150bps-bounded last_fill_price (REQ-STR-009)
    Engine->>Grid: 6. select_desired_book: Delta_eff, skew_t, ordinal non-contig bounds, 1.05 floor, top-2 (REQ-STR-004, REQ-STR-008, REQ-VEN-004)
    Engine-->>Driver: TickStepOutput { desired_book: DesiredBook([Option<QuoteIntent>; 2] x 2), ... }
```

- **Degenerate / Non-Monotonic Protection (`REQ-STR-001`):** Missing sides, non-positive prices, or $A_t \le B_t$ short-circuit at Step 1 returning `tick_accepted = false` with zero mutations. Timestamps with $\Delta t_{\text{ms}} \le 0$ freeze $\alpha = 0$ and leave `DeadbandWindow` untouched. Re-evaluating pending fills without a fresh book tick MUST NOT push stale `last_book_tick` spreads into `DeadbandWindow` (`AUD-011`).
- **Adaptive Grid Step, Continuous Skew & Non-Contiguous Resilience (`REQ-STR-004`, `AUD-008`, `AUD-010`):** Effective log-step is $\Delta_{\text{eff}}(t) = \max(\Delta, 0.25 \cdot \delta_t)$ (`[HYPOTHESE]`) and effective center applies continuous bounded inventory skew $M_t^{\text{eff}} = M_t \exp(\text{shift}_t - 0.0040(f_{\text{base}}(t) - 0.5))$ (`±20 bps` max `[HYPOTHESE]`). When contiguous (`all Buy k < all Sell k`), raw prices use $u_k^{\text{eff}}(t) \mp g_t$ with $g_t = \max(0.0, \frac{1}{2}\delta_t - \frac{1}{2}\Delta_{\text{eff}}(t))$. Whenever $\exists\, k_b > k_s$, per-side ordinal ranks strictly bound `Buy` below $\min(B_t, P_t e^{-\frac{1}{2}\delta_t})$ and `Sell` above $\max(A_t, P_t e^{+\frac{1}{2}\delta_t})$, prohibiting inside-spread placement and self-crossing.
- **Deadlock-Free Skipped-Order Shift (`REQ-STR-010`, `AUD-001`):** Slots flagged in `active_mask` (`ShadowOrderState::is_occupying_slot()` in live; resting virtual orders in sim) are excluded. `pending_rearm` slots are excluded EXCEPT when a side has non-empty allocatable inventory ($\ge$ minimum valid order notional) and zero non-rearming slots (or lags `> 150 bps` behind mid `MAX_REARM_STALL_BPS` `[HYPOTHESE]`): in that regime, skip-shift unlocks to track $P_t$ within `150 bps`, bounded by `MAX_SKIP_SHIFT_STEPS_PER_TICK = 10_000`.
- **Capital-Safe Top-2 Emission & Periodic Weight Sync (`REQ-STR-008`, `REQ-VEN-004`, `AUD-009`):** Candidate passive bars (`!pending_rearm`, `Buy` snapped `Down` to `pair_rules.price_step` $< A_t$, `Sell` snapped `Up` to `pair_rules.price_step` $> B_t$) are ordered nearest-to-$P_t$ first. Target bar notional uses the head safety floor $s_n = \max(\operatorname{ceil\_step}_{\Delta_q}(1.05 \cdot \text{min\_quote\_size}), \lfloor n \cdot c_t / 20\,100 \rfloor)$ `[HYPOTHESE]` before `quote_settle_step` and `base_step` alignment (`+1 base_step` eligibility lift preserved). `StrategyEngine` periodically reconciles `bar_num` weights against actual inventory fraction $f_{\text{base}}(t)$ onto `{1..=200}` without disturbing active orders.

### 4.3 Flow (c): Fill Flip, Post-Shift Pool Reorder & Bounded Rearm (`REQ-STR-009`, `REQ-VEN-004`)

1. **Settlement:** Confirmed full fills debit $\operatorname{CEIL}_{\Delta_q}(p \cdot q)$ quote balance (on `Buy`) or credit $\operatorname{FLOOR}_{\Delta_q}(p \cdot q)$ quote balance (on `Sell`) at `0%` maker fee (`REQ-VEN-004`, $\Delta_q = \text{pair\_rules.quote\_settle\_step}$).
2. **In-Place Flip, `last_fill_price` & Hysteresis Latch:** For each filled `SlotIdx(k)`, `GridSlots` flips `slots[k].side` (`Buy <-> Sell`) on the same node $k$, stores `last_fill_price = Some(fill.price)`, and sets `slots[k].pending_rearm = true`, moving `slots[k].bar_num` from the filled side's pool to the opposite side's pool.
3. **Post-Shift Within-Side Pool Re-Sort (`AUD-013`):** After Step 4 (`compute_skip_shift`), when $\ge 1$ fill occurred on tick $t$ (using post-shift $M_t^{\text{eff}}$), `GridSlots::apply_fills_and_reorder` collects all `BarNum`s currently on `Buy` slots, sorts them ascending, and assigns them to `Buy` slots ordered ascending by `(|\ln(p_k^{\text{raw}} / P_t)|, k)`; it repeats the identical procedure independently for `Sell` slots. Thus the global `{1..=200}` bijection ($\sum n_k = 20\,100$) and exact post-flip `Buy` and `Sell` pool sums are conserved while restoring monotonic bar size increasing away from mid $P_t$.
4. **Bounded Hysteresis Rearm Clearing (`AUD-001`):** On subsequent ticks (Step 5), `pending_rearm` clears to `false` only once $P_t$ satisfies half-deadband log clearance ($p_k^{\text{raw}} \le P_t e^{-\frac{1}{2}\delta_t}$ for `Buy`, $\ge P_t e^{+\frac{1}{2}\delta_t}$ for `Sell`), `POST_ONLY` BBO clearance ($p_k^{\text{snap}} < A_t$ / $> B_t$), AND `last_fill_price` clearance ($p_k^{\text{snap}} < p_{\text{last}}$ / $> p_{\text{last}}$) — **unless** overridden by the `MAX_REARM_STALL_BPS = 150.0` `[HYPOTHESE]` deadlock guard when a non-empty inventory side would otherwise stall `> 150 bps` behind mid.

### 4.4 Flow (d): Non-Blocking Live Reconciliation & Layer 2 Balance Accounting (`REQ-VEN-001`, `REQ-VEN-005..007`, `REQ-EXEC-001..005`)

#### `ShadowOrderState` v2.1 Lifecycle Transitions

```mermaid
stateDiagram-v2
    [*] --> Idle
    Idle --> PendingVisibility: PlaceAccepted [mutated_at = now_post_await]
    Idle --> PendingReconcile: AmbiguousMutation / Transient(408,500) [reconcile_since = now_post_await]
    Idle --> Idle: RateLimited429 on PlaceLimit [FamilyPacer backoff]
    PendingVisibility --> RestingActive: ActiveOrdersReport / OrderFound(vid|cid)
    PendingVisibility --> PendingReconcile: 404 / Absent & elapsed >= 1500ms [reconcile_since = now_post_await]
    RestingActive --> PendingVisibility: ReplaceAccepted(new_vid) [dwell >= 2000ms & diff >= 2 ticks & 1bp]
    RestingActive --> CancelingForRepost: ReplaceRejected422
    RestingActive --> Canceling: Desired quote removed / out of top-2
    RestingActive --> PendingReconcile: ReplaceLimit Ambiguous/Transient
    RestingActive --> RestingActive: ReplaceLimit RateLimited429
    Canceling --> Idle: CancelAccepted(from_404=false) [HTTP 200]
    CancelingForRepost --> Idle: CancelAccepted(from_404=false) [HTTP 200]
    Canceling --> PendingReconcile: CancelAccepted(from_404=true) -> QueryOrder + QueryBalances
    CancelingForRepost --> PendingReconcile: CancelAccepted(from_404=true) -> QueryOrder + QueryBalances
    Canceling --> RestingActive: CancelOrder 429/Transient [re-arm cancel retry]
    CancelingForRepost --> CancelingForRepost: CancelOrder 429/Transient [re-arm cancel retry]
    PendingReconcile --> RestingActive: Identity match (vid|cid) active
    PendingReconcile --> Idle: Closed/filled verified OR absent >= 2000ms post-await
```

1. **Diff Ordering, Price Hysteresis & Dwell (`reconciler::diff::compute_reconcile_diff`, `AUD-004`):**
   - **Keep, Dwell & Anti-Churn `PUT`:** `PendingVisibility` on same side emits `0` commands. `RestingActive` matching desired `side` and `filled_base == 0` emits `0` commands unless either (a) resting price risks crossing the BBO ($p_{\text{order}} \ge A_t$ Buy, $\le B_t$ Sell), OR (b) `now_post_await - mutated_at >= MIN_QUOTE_DWELL_MS` (`2_000 ms` `[HYPOTHESE]`) **AND** either $|\Delta q|/q_{\text{old}} \ge 1\%$ or price changed by **both** $\ge 2$ `price_step` ticks (`MIN_REPLACE_PRICE_DIFF_TICKS`) **AND** $\ge 1.0\text{ bps}$ (`MIN_REPLACE_PRICE_DIFF_BPS` `[HYPOTHESE]`).
   - **Cancel First & Periodic Orphan Purge:** Undesired active slots transition to `Canceling` and emit `VenueCommand::CancelOrder` first. Periodic `5 s` `QueryActiveOrders` scans cancel untracked active orders on `pair.symbol_dash()` outside the `1_500 ms` visibility grace of recently mutated orders.
   - **Replace (`PUT`) & New-ID Remap (`REQ-VEN-007`, `REQ-EXEC-001`, `REQ-EXEC-003`):** Eligible `RestingActive` slot emits `VenueCommand::ReplaceLimit` with a fresh UUID v4 `ClientCid`; on `ReplaceAccepted`, `ShadowBook` overwrites `venue_order_id`, `client_order_id`, and `mutated_at = now_post_await`, entering `PendingVisibility`.
   - **Place (`POST`) & Side-Serialized Quota:** Desired `Idle` slot (`< 2` non-`Idle`/side, zero `CancelingForRepost` on that side, `< 4` tracked non-idle, `< 296` account active) emits `VenueCommand::PlaceLimit` with fresh UUID v4 `ClientCid` (`OrderConfig::Limit`, `TimeInForce::Gtc`, `POST_ONLY`, `pair.symbol_dash()`).
2. **`HTTP 422` Fallback & Mandatory `HTTP 404` Cancel Fill-Verification (`AUD-002`, `REQ-EXEC-003`):**
   - `HTTP 422` on `PUT` (`ReplaceRejected422`) transitions the slot to `CancelingForRepost` and schedules `CancelOrder`.
   - Any `CancelAccepted` originating from `HTTP 404` on `DELETE` (for **both** `Canceling` AND `CancelingForRepost`) transitions through `PendingReconcile` and emits mandatory `QueryOrder(venue_order_id)` + `QueryBalances` before returning to `Idle`, ensuring fills racing ahead of `DELETE 404` are emitted as `ConfirmedFill` (`AUD-002`).
3. **Strict Identity Match in `OrderFound` (`AUD-003`):**
   - `ShadowBook` handles `VenueEvent::OrderFound` strictly by matching `(snapshot.venue_order_id == tracked_vid) || (snapshot.client_order_id == tracked_cid)` on the slot's current `ShadowOrderState`, NEVER overwriting a reused slot via `(*slot)` index alone.
4. **Decoupled Per-Family Pacing & `OrdersMutate` `429`/`Transient` Recovery (`AUD-005`, `AUD-011`, `AUD-012`, `REQ-EXEC-002`):**
   - `FamilyPacer` enforces `9 req/s` (`112 ms` min spacing) independently across `MarketData`, `OrdersRead`, `OrdersMutate`, and `AccountRead`, with strictly decoupled retry-backoff counters.
   - On `RateLimited429` or `Transient` (`HTTP 408`, `500`) for `OrdersMutate`: `CancelOrder` reverts/re-arms retry (never deadlocking `Canceling` / `CancelingForRepost`), `PlaceLimit` `429` resets immediately to `Idle`, `PlaceLimit` `Transient` enters `PendingReconcile(cid)` (never `Idle`), and `ReplaceLimit` returns to `RestingActive` (`429`) or `PendingReconcile(cid)` (`Transient`). `shutdown_kill_switch` fallback `CancelOrder` calls are paced at `>= 112 ms`.
5. **Post-`await` Grace Windows & `Fatal` Kill-Switch (`AUD-007`, `AUD-011`, `REQ-EXEC-004..005`):**
   - All `VenueEvent` timestamps `now_post_await` are sampled **after** each HTTP `await` resolves (`PendingVisibility` grace = `VISIBILITY_GRACE_MS = 1_500 ms`; `PendingReconcile` grace = `PENDING_RECONCILE_GRACE_MS = 2_000 ms` measured from `PendingReconcile` entry `[HYPOTHESE]`).
   - `ErrorKind::Fatal` halts new quotes immediately and triggers `CancelAllOrders` + paced fallback.
6. **Exact Layer 2 Allocatable Balance Accounting (`src/live/runner.rs`, `AUD-006`):**
   - `LiveRunner` tracks an authoritative epoch-indexed `BalanceSnapshot` (`epoch_free_quote`, `epoch_reserved_quote`, `epoch_free_base`, `epoch_reserved_base` refreshed on `QueryBalances`) plus exact Layer 2 shadow deltas committed since that epoch (`local_reserved_delta` from accepted `POST`/`PUT` and confirmed `DELETE 200` releases, plus `CEIL`/`FLOOR` `settle_local_fill` adjustments).
   - `strategy_allocatable_balances()` computes `free + bot_reserved` strictly from reconciled epoch consistency: `bot_res` is NEVER blindly added on top of `latest_balances.free_*` when `latest_balances.reserved_* == 0` (eliminating double-counting), and confirmed `CancelAccepted` (`200`) / verified closures release the exact order reserve back into allocatable `free_*` immediately without waiting for the next `QueryBalances` poll. Partial fills and `404` cancel verifications force an authoritative `QueryBalances` epoch re-anchor.

### 4.5 Flow (e): Offline Dual-Mode Replay (`StrictCross` & Reconciler-in-the-Loop) vs. 50/50 Benchmark (`REQ-SIM-001..003`, `REQ-EVAL-001..003`)

1. **Manifest, Symbol Match & Raw Decimal Ingestion (`sim::reader`):** Validates `market_data/MANIFEST.json` (`schema == "market_data_v1"`, per-file SHA-256, `tick_count`, and `symbol == pair.symbol_dash()`), streaming ordered ticks from the indexed `.jsonl` files, rejecting mismatched symbols with `SimError::SymbolMismatch`, and parsing raw JSON number lexemes (`best_bid`, `best_ask`) directly into `Price` without binary `f64` round-trip drift (`REQ-SIM-002`).
2. **Mode 1 — Baseline Next-Tick `StrictCross` (`sim::exchange::SimExchange`):** Resting orders placed/updated at tick $t - 1$ match at tick $t$ **iff** $A_t < p_{\text{buy}}$ (for `Buy`) or $B_t > p_{\text{sell}}$ (for `Sell`) in price-priority order at maker price $p_{\text{order}}$, settling `CEIL` (`pair_rules.quote_settle_step`) on buys and `FLOOR` (`pair_rules.quote_settle_step`) on sells (`REQ-SIM-003`, `REQ-EVAL-001`, `REQ-VEN-004`).
3. **Mode 2 — Realistic Reconciler-in-the-Loop (`src/sim/` + `src/reconciler/`):** Wires `StrategyEngine` through the exact `OrderReconciler` (`compute_reconcile_diff`, `ShadowBook`, `FamilyPacer`) against a deterministic simulated asynchronous venue (`SimVenueHarness`) modeling configurable REST indexing visibility lag (`200..1_500 ms`), `PUT` new-ID remapping, partial fills (`HTTP 422` -> `CancelingForRepost`), `HTTP 404` cancel-vs-fill races, `HTTP 429`/`5xx` mutation faults, and periodic `5 s` `QueryActiveOrders` orphan scans — closing the `src/reconciler/` simulation blind spot (`AUD-002`..`AUD-007`).
4. **Unified `StrategyEngine` Call & 50/50 Benchmark Audit (`sim::metrics`):** Both modes feed `ConfirmedFill`s, `BalanceSnapshot`, and active slot masks into `StrategyEngine::step(...)`, tracking $V_t^{\text{strat}} = Q_t^{\text{quote}} + Q_t^{\text{base}} \cdot P_t$ against $V_t^{\text{bench}} = \frac{1}{2}c_0 + \frac{c_0}{2P_0}P_t$ (`REQ-EVAL-002`), computing $R_{\text{excess}}$ and ($\Delta\text{MDD}$, $\text{MDD}_{\text{ratio}}$) while asserting bijection conservation (`sum == 20_100`), `<= 2` orders/side, non-negative `free_quote`/`free_base`, and `POST_ONLY` BBO bounds on 100% of ticks (`REQ-EVAL-003`).

---

## 5. Bidirectional `REQ-*` Traceability Matrix (All 34 Requirements)

| `REQ-*` ID | Owning Rust Module Path(s) | Public Struct / Enum / Trait / Fn Symbols | Planned Phase 3–4 Test Module(s) |
| :--- | :--- | :--- | :--- |
| `REQ-CFG-001` | `src/config.rs`, `src/domain/types.rs` | `ACTIVE_ORDERS_PER_SIDE`, `MAX_STRATEGY_ACTIVE_ORDERS`, `DesiredBook` | `core::grid::tests` (P3), `sim::metrics::tests` (P3) |
| `REQ-CFG-002` | `src/config.rs`, `src/domain/types.rs`, `src/core/grid.rs` | `NB_BARS`, `GRID_STEP_LN`, `ADAPTIVE_GRID_SPREAD_ALPHA`, `GRID_HALF_RANGE_LN`, `TRIANGULAR_DENOM`, `BarNum`, `SlotIdx`, `GridSlots` | `domain::types::tests` (P3), `core::grid::tests` (P3) |
| `REQ-CFG-003` | `src/config.rs`, `src/core/anchor.rs` | `EMA_HORIZON_SECS`, `EmaAnchor` | `core::anchor::tests` (P3) |
| `REQ-CFG-004` | `src/config.rs`, `src/core/deadband.rs` | `DEADBAND_WINDOW_SECS`, `DEADBAND_WINDOW_MS`, `DeadbandWindow` | `core::deadband::tests` (P3) |
| `REQ-CFG-005` | `src/config.rs`, `src/domain/money.rs`, `src/main.rs`, `src/core/grid.rs` | `TradingPair`, `HEAD_MIN_NOTIONAL_SAFETY_MULT`, `ENV_TARGET_BASE_CURRENCY`, `ENV_TARGET_FIAT_CURRENCY`, `parse_dotenv`, `resolve_trading_pair`, `PairRules::try_new` | `config::tests` (P3), `domain::money::tests` (P3), `core::grid::tests` (P3) |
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
| `REQ-STR-004` | `src/domain/types.rs`, `src/core/grid.rs`, `src/config.rs` | `BarSide`, `BarNum`, `SlotIdx`, `SlotIdx::log_offset_ln`, `INVENTORY_SKEW_KAPPA`, `GridSlot`, `GridSlots` | `core::grid::tests` (bijection + non-contiguous property, P3) |
| `REQ-STR-005` | `src/core/startup.rs` | `StartupInputs`, `StartupOptimizer::canonical_distance_ranks`, `StartupOptimizer::shift_for_split` | `core::startup::tests` (extreme $f_{\text{base}}$ + ranks, P3) |
| `REQ-STR-006` | `src/core/startup.rs` | `StartupOptimizer::solve_l2_permutation`, `StartupOptimizer::feasible_sell_sum_bounds` | `core::startup::tests` ($L_2$ optimality property, P3) |
| `REQ-STR-007` | `src/config.rs`, `src/core/startup.rs` | `STARTUP_SHIFT_PENALTY_WEIGHT`, `StartupPlan`, `StartupOptimizer::optimize` | `core::startup::tests` (50/50 centering + EMA pull, P3) |
| `REQ-STR-008` | `src/core/grid.rs`, `src/domain/types.rs` | `select_desired_book`, `QuoteIntent`, `DesiredBook`, periodic inventory-fraction sync | `core::grid::tests` (capital-safety + zero-redist + weight sync, P3) |
| `REQ-STR-009` | `src/core/grid.rs`, `src/domain/types.rs`, `src/config.rs` | `ConfirmedFill`, `MAX_REARM_STALL_BPS`, `GridSlots::apply_fills_and_reorder`, `GridSlots::update_rearm_gates` | `core::grid::tests` (pool sum conservation + bounded rearm, P3) |
| `REQ-STR-010` | `src/config.rs`, `src/core/grid.rs`, `src/domain/types.rs` | `MAX_SKIP_SHIFT_STEPS_PER_TICK`, `MAX_REARM_STALL_BPS`, `ActiveSlotMask`, `SkipShiftOutcome`, `compute_skip_shift` | `core::grid::tests` (non-oscillation + deadlock-escape + lag guard, P3) |
| `REQ-SIM-001` | `src/core/engine.rs`, `src/sim/mod.rs`, `src/live/runner.rs` | `StrategyEngine`, `TickStepInput`, `TickStepOutput`, `run_simulation`, `SimVenueHarness`, `LiveRunner` | `core::engine::tests` (P3), `sim::tests` (P3), `live::runner::tests` (P4) |
| `REQ-SIM-002` | `src/sim/mod.rs`, `src/sim/reader.rs` | `SimError::SymbolMismatch`, `DatasetManifest`, `ManifestFileEntry`, `RawJsonlTick`, `ManifestReader` | `sim::reader::tests` (SHA-256 + symbol match + raw lexeme decimal, P3) |
| `REQ-SIM-003` | `src/sim/exchange.rs`, `src/sim/mod.rs` | `SimExchange`, `SimError`, `run_simulation` | `sim::exchange::tests` (`x86_64` vs `riscv64` determinism, P3) |
| `REQ-EXEC-001` | `src/reconciler/diff.rs`, `src/reconciler/shadow.rs`, `src/reconciler/mod.rs`, `src/config.rs`, `src/domain/types.rs` | `MIN_REPLACE_PRICE_DIFF_TICKS`, `MIN_REPLACE_PRICE_DIFF_BPS`, `MIN_QUOTE_DWELL_MS`, `CidSource`, `ClientCid`, `DiffPlan`, `compute_reconcile_diff`, `OrderReconciler` | `reconciler::diff::tests` (P4), `reconciler::shadow::tests` (`404` + `OrderFound` ID match, P4) |
| `REQ-EXEC-002` | `src/reconciler/pacing.rs`, `src/reconciler/shadow.rs`, `src/config.rs` | `DEFAULT_RETRY_AFTER_MS`, `FamilyPacer`, `FamilyPacer::record_rate_limited`, `OrdersMutate` `429`/`Transient` recovery | `reconciler::pacing::tests` (P4), `live::adapter::tests` (P4) |
| `REQ-EXEC-003` | `src/reconciler/shadow.rs`, `src/reconciler/mod.rs` | `ShadowOrderState::CancelingForRepost`, `ShadowBook::apply_event`, `OrderReconciler::on_venue_event` | `reconciler::shadow::tests` (P4), `live::adapter::tests` (P4) |
| `REQ-EXEC-004` | `src/config.rs`, `src/reconciler/shadow.rs`, `src/live/runner.rs` | `VISIBILITY_GRACE_MS`, `PENDING_RECONCILE_GRACE_MS`, `ShadowOrderState::PendingVisibility`, `ShadowBook::is_within_visibility_grace` | `reconciler::shadow::tests` (`404` `<1500ms` vs `>=1500ms`, `2000ms` reconcile, P4) |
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
