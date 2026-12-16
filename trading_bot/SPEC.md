# Revolut X Pair-Agnostic Market-Making Bot — V2.1 Formal Specification (`v2-reboot`)

**Document Status:** V-Cycle Phase 1–2 Pair-Agnostic Requirements Specification (**v2.1**, supersedes v2.0)  
**Repository / Branch:** `trading_bot` / `v2-reboot`  
**Target Host Architecture:** `titan` (`riscv64gc`, 8 cores, no RVV, shared Cargo target `/srv/titan/cargo-shared/target`)  
**Frozen Dependencies:** `crates/revx-client/` (read-only), `docs/revx-client.md` (read-only), `market_data/MANIFEST.json` (`market_data_v1`)  
**Audit Baseline:** [`docs/audits/AUDIT_ANOMALIES_V2.md`](docs/audits/AUDIT_ANOMALIES_V2.md) (`AUD-001`..`AUD-014`)

---

## 1. Architectural Scope & System Invariants

### 1.1 System Purpose
`revx-mm-bot` v2 is a deterministic, pure-Rust (`std`) passive market-making system for any configured **Revolut X `{BASE}-{QUOTE}`** spot order book (`0%` maker fee, `POST_ONLY` Good-Til-Canceled limit orders), with the active `TradingPair` resolved at startup from `TARGET_BASE_CURRENCY` and `TARGET_FIAT_CURRENCY` (process environment variables with fallback to `.env`). It maintains a 200-bar symmetric log-space virtual grid anchored to a deadband-frozen 24-hour continuous-time exponential moving average (EMA) $M_t$, sized via triangular bar weights `1..=200` ($T_{200} = 20\,100$), initialized by an inventory- and EMA-aware $L_2$ rearrangement optimizer, and projected onto the live venue book using **at most 2 active orders per side (`<= 4` total)**.

### 1.2 Global System Invariants

1. **Preservation Invariant:** `crates/revx-client/` and `docs/revx-client.md` are frozen and read-only. No strategy or execution module may require modifications to `revx-client`.
2. **Pure-`std`, Pair-Agnostic & Anti-Bloat Invariant:** The strategy core, grid state machine, `.env` parser, and startup optimizer depend exclusively on Rust `std` and exact fixed-point decimal primitives (`u128`). Zero hardcoded currency tickers exist in `crates/revx-mm-bot/src/`; zero machine-learning subsystems, zero statistical-learning crates, zero legacy v1 parameters, and zero speculative tuning knobs exist anywhere in the design. Every constant, guard, and module traces to an explicit `REQ-*` identifier in this specification.
3. **Zero-Float Money Invariant:** Floating-point (`f64`) is permitted strictly for continuous-time analytical coordinates ($\ln$, $\exp$, EMA anchor $M_t$, log-spread deadband $\delta_t$, raw log-grid price $p_k^{\text{raw}}$). All venue prices (`Price`), base quantities (`BaseQty`), quote notionals/balances (`QuoteAmount`), step quantizations, and wire serializations MUST execute in checked `FixedDecimal` (`u128` mantissa + base-10 `u32` scale).
4. **Permutation & Conservation Invariant:** Across startup initialization, every fill reorder, and every skipped-order grid shift:
   - The multiset of slot bar numbers $\{n_k : k \in \{0, \dots, 199\}\}$ is an exact bijection onto $\{1, 2, \dots, 200\}$ with total sum:
     $$\sum_{k=0}^{199} n_k = T_{200} = \frac{200 \times 201}{2} = 20\,100.$$
   - Post-fill per-side pool reordering permutes `bar_num` values strictly within the `Buy` pool and strictly within the `Sell` pool, preserving exact side sums $\sum_{k \in \text{Buy}} n_k$ and $\sum_{k \in \text{Sell}} n_k$.
5. **Contiguity-Resilience & Termination Invariant:** On any valid uncrossed book ($0 < B_t < A_t$), `Buy` and `Sell` slots remain strictly separated across the BBO: when contiguous (`all Buy k < all Sell k`), standard log offsets preserve separation; whenever fill/lag dynamics create a non-contiguous ordering ($\exists\, k_b > k_s$), per-side ordinal rank bounds enforce `Buy` strictly below $\min(B_t, P_t e^{-\frac{1}{2}\delta_t})$ and `Sell` strictly above $\max(A_t, P_t e^{+\frac{1}{2}\delta_t})$, prohibiting inside-spread placement or self-crossing (`AUD-008`). Skipped-order shift loops terminate in finite steps (`MAX_SKIP_SHIFT_STEPS_PER_TICK`), cannot oscillate across ticks, and include a bounded deadlock-breaker (`<= 150 bps` `[HYPOTHESE]`) so a non-empty inventory side can never stall indefinitely (`AUD-001`).
6. **Capital-Safety Invariant:** For every emitted `Buy` order at quantized price $p_{\text{buy}}$ and base size $q_{\text{buy}}$ under `pair_rules: PairRules` (with quote settlement increment $\Delta_{\text{settle}} = \text{pair\_rules.quote\_settle\_step}$), the Revolut X settled quote cost $\operatorname{CEIL}_{\Delta_{\text{settle}}}(p_{\text{buy}} \cdot q_{\text{buy}})$ never exceeds either the bar's target quote notional $s_n$ (floored at $\operatorname{ceil\_step}_{\Delta_{\text{settle}}}(1.05 \cdot \text{min\_quote\_size})$ `[HYPOTHESE]`) or the remaining available quote balance $Q_{\text{rem}}^{\text{quote}}$. Active orders never exceed `2` per side (`<= 4` total $\ll 296$).

---

## 2. Crate & Dual Sans-I/O Module Topology (`crates/revx-mm-bot`)

Every module in Phases 2–4 maps strictly to locked requirements:

| Module Path | Responsibility | Allowed Dependencies |
| :--- | :--- | :--- |
| `src/domain/{mod,money,types}.rs` | `TradingPair`, `FixedDecimal` (`u128`), `RoundMode::{Down, Up}`, `Price`, `BaseQty`, `QuoteAmount`, `PairRules::try_new`, `BalanceSnapshot`, `CEIL`/`FLOOR` quote settlement, downward buy alignment, and grid/venue value types (`REQ-CFG-001..002`, `REQ-CFG-005`, `REQ-VEN-001..004`, `REQ-VEN-006..007`, `REQ-STR-001`, `REQ-STR-004`, `REQ-STR-008..010`, `REQ-EXEC-001`). | `std` |
| `src/config.rs` | Compile-time locked v2.1 strategy/venue constants (`REQ-CFG-*`, `REQ-VEN-005..007`, `REQ-EXEC-001`, `REQ-EXEC-004`), pure-`std` `.env` parser (`parse_dotenv`), `TradingPair` env/dotenv resolution (`resolve_trading_pair`), and CLI config (`SimRunConfig`, `LiveRunConfig`) (`REQ-CFG-001..006`). | `std`, `crate::domain` |
| `src/core/{mod,deadband,anchor,startup,grid,engine}.rs` | Pure Sans-I/O strategy state machine: tick validation, 60s `VecDeque` log-spread deadband $\delta_t$, deadband-frozen 24h EMA $M_t$, $L_2$ Lagrangian startup optimizer, `GridSlots` bijection, spread-adaptive $\Delta_{\text{eff}}(t)$, continuous inventory $\text{skew}_t$, non-contiguity ordinal pricing, `1.05` head floor, fill re-sort + periodic inventory reconciliation, and deadlock-free skipped-order shift (`REQ-STR-001..010`, `REQ-SIM-001`). | `std`, `crate::domain`, `crate::config` |
| `src/reconciler/{mod,shadow,diff,pacing}.rs` | Pure Sans-I/O live venue protocol state machine: `ShadowBook`, `ShadowOrderState`, `compute_reconcile_diff` (`PUT` price hysteresis + dwell), `FamilyPacer`, `PUT` ID remapping, `422` cancel-fallback, `404` `CancelAccepted` fill-verify, strict `OrderFound` ID match, `429`/`Transient` `OrdersMutate` recovery, `1_500 ms` visibility grace, and `2_000 ms` `PendingReconcile` grace (`REQ-VEN-005..007`, `REQ-EXEC-001..005`). | `std`, `crate::domain`, `crate::config` |
| `src/sim/{mod,reader,exchange,metrics}.rs` | Offline `market_data_v1` `MANIFEST.json` + JSONL verifier (including `pair.symbol_dash()` match), `StrictCross` virtual exchange plus realistic reconciler-in-the-loop replay mode, and 50/50 static buy-and-hold benchmark evaluator (`REQ-SIM-001..003`, `REQ-EVAL-001..003`). | `std`, `crate::domain`, `crate::config`, `crate::core`, `crate::reconciler` |
| `src/live/{mod,adapter,runner}.rs` | Async Revolut X `VenuePort`, `RevxVenueAdapter`, and non-blocking `LiveRunner` with post-`await` timestamping and exact Layer 2 allocatable balance accounting driving shared `StrategyEngine` + `OrderReconciler` (`REQ-VEN-001..007`, `REQ-SIM-001`, `REQ-EXEC-001..005`). | `std`, `revx_client`, `crate::domain`, `crate::config`, `crate::core`, `crate::reconciler` |
| `src/main.rs` | Thin process entrypoint reading CLI args, `TARGET_BASE_CURRENCY` / `TARGET_FIAT_CURRENCY` from process env with `.env` file fallback, and dispatching `Sim` or `Live` (`REQ-CFG-005..006`). | `std`, `revx_mm_bot` |

---

## 3. Domain 1: Locked Strategy Parameters & Pair Resolution (`REQ-CFG-*`)

All strategy geometry, horizon, hysteresis, and venue-pacing parameters are compile-time constants (`v2.1`). Only the active trading pair (`TARGET_BASE_CURRENCY`, `TARGET_FIAT_CURRENCY`), credentials, and I/O paths are resolved at runtime.

| Constant Name | Exact Value (v2.1) | Units / Type | Governing Requirement |
| :--- | :--- | :--- | :--- |
| `ACTIVE_ORDERS_PER_SIDE` | `2` | `usize` | `REQ-CFG-001` |
| `MAX_STRATEGY_ACTIVE_ORDERS` | `4` | `usize` (`2 * 2`) | `REQ-CFG-001` |
| `NB_BARS` ($N$) | `200` | `usize` | `REQ-CFG-002` |
| `GRID_STEP_LN` ($\Delta$) | `1e-4` (`0.0001`) | `f64` (`1 bp = 0.01%` base floor) | `REQ-CFG-002` |
| `ADAPTIVE_GRID_SPREAD_ALPHA` ($\alpha$) | `0.25` `[HYPOTHESE]` | `f64` ($\Delta_{\text{eff}}(t) = \max(\Delta, \alpha \delta_t)$) | `REQ-CFG-002`, `REQ-STR-004` |
| `GRID_HALF_RANGE_LN` ($W$) | `1e-2` (`0.01`) | `f64` (`100 bp = 1.00%` baseline) | `REQ-CFG-002` |
| `TRIANGULAR_DENOM` ($T_{200}$) | `20_100` | `u128` ($\sum_{n=1}^{200} n$) | `REQ-CFG-002` |
| `EMA_HORIZON_SECS` ($\tau_{\text{ema}}$) | `86_400` | `u64` (`24 hours`) | `REQ-CFG-003` |
| `DEADBAND_WINDOW_SECS` ($W_\delta$) | `60` (`60_000 ms`) | `u64` (`60 seconds`) | `REQ-CFG-004` |
| `STARTUP_SHIFT_PENALTY_WEIGHT` | `0.20` | `f64` | `REQ-STR-007` |
| `INVENTORY_SKEW_KAPPA` ($\kappa$) | `0.0040` `[HYPOTHESE]` | `f64` (`±20 bps` max skew at $f_{\text{base}} \in \{0, 1\}$) | `REQ-STR-004`, `REQ-STR-008` |
| `HEAD_MIN_NOTIONAL_SAFETY_MULT` | `1.05` `[HYPOTHESE]` | `f64` (`s_n` safety floor multiplier) | `REQ-CFG-005`, `REQ-STR-008` |
| `MAX_REARM_STALL_BPS` | `150.0` (`0.0150` ln) `[HYPOTHESE]` | `f64` (deadlock override bound) | `REQ-STR-009`, `REQ-STR-010` |
| `MAX_SKIP_SHIFT_STEPS_PER_TICK` | `10_000` | `usize` | `REQ-STR-010` |
| `VENUE_HARD_OPEN_ORDER_CAP` | `300` | `usize` | `REQ-VEN-005` |
| `MAX_TOTAL_ACTIVE_ORDERS` | `296` | `usize` | `REQ-VEN-005` |
| `CLIENT_PACING_RPS` | `9` | `u64` | `REQ-VEN-006` |
| `CLIENT_MIN_INTERVAL_MS` | `112` | `u64` | `REQ-VEN-006` |
| `DEFAULT_RETRY_AFTER_MS` | `250` | `u64` | `REQ-VEN-006`, `REQ-EXEC-002` |
| `MIN_REPLACE_PRICE_DIFF_TICKS` | `2` `[HYPOTHESE]` | `u64` (`price_step` ticks) | `REQ-EXEC-001` |
| `MIN_REPLACE_PRICE_DIFF_BPS` | `1.0` `[HYPOTHESE]` | `f64` (`bps`, $10^{-4}$ relative) | `REQ-EXEC-001` |
| `MIN_QUOTE_DWELL_MS` | `2_000` `[HYPOTHESE]` | `u64` (`ms` since placement/replace) | `REQ-EXEC-001` |
| `VISIBILITY_GRACE_MS` | `1_500` `[HYPOTHESE]` | `u64` (`ms` post-`await` receipt) | `REQ-VEN-007`, `REQ-EXEC-004` |
| `PENDING_RECONCILE_GRACE_MS` | `2_000` `[HYPOTHESE]` | `u64` (`ms` post-`await` entry) | `REQ-EXEC-004`, `REQ-EXEC-005` |

### 3.1 Evolution History of Locked Constants (`v2.0` -> `v2.1`)

To preserve full requirement traceability (`REQ-*`) while addressing the anomalies identified in [`AUDIT_ANOMALIES_V2.md`](docs/audits/AUDIT_ANOMALIES_V2.md), all constant evolutions and additions between `v2.0` and `v2.1` are recorded below:

| Constant / Rule | `v2.0` Value | `v2.1` Value | Audit Ref. | Rationale |
| :--- | :---: | :---: | :--- | :--- |
| `ADAPTIVE_GRID_SPREAD_ALPHA` | *(none; fixed $\Delta = 10^{-4}$)* | `0.25` `[HYPOTHESE]` | `AUD-010` | Scales effective grid step $\Delta_{\text{eff}}(t) = \max(\Delta, \alpha \delta_t)$ (e.g. `~1.9 bps` for a `7.5 bps` spread) to avoid compressing bars inside spread noise. |
| `INVENTORY_SKEW_KAPPA` | *(none; $0$)* | `0.0040` `[HYPOTHESE]` | `AUD-010` | Applies continuous bounded skew $-\kappa(f_{\text{base}}(t) - 0.5)$ (`±20 bps` max) to $M_t^{\text{eff}}$ to brake one-sided accumulation in trends. |
| `HEAD_MIN_NOTIONAL_SAFETY_MULT` | `1.00` (`min_quote_size`) | `1.05` (`ceil_step`) `[HYPOTHESE]` | `AUD-009` | Shields head bars (`BarNum(1)`) against `quote_settle_step` / `base_step` truncation below `min_quote_size` near the natural capital boundary. |
| `MAX_REARM_STALL_BPS` | *(unbounded lock)* | `150.0` `[HYPOTHESE]` | `AUD-001` | Bounds `pending_rearm` / `last_fill_price` skip-shift suppression so a non-empty side never stalls `> 150 bps` behind mid. |
| `MIN_REPLACE_PRICE_DIFF_TICKS` | `0` (`> 0` tick triggered `PUT`) | `2` `[HYPOTHESE]` | `AUD-004` | Conjoined with `MIN_REPLACE_PRICE_DIFF_BPS`, suppresses 1-tick deadband-noise `PUT` churn. |
| `MIN_REPLACE_PRICE_DIFF_BPS` | `0.0` | `1.0` `[HYPOTHESE]` | `AUD-004` | Minimum relative price shift required alongside `>= 2` ticks before replacing a resting quote. |
| `MIN_QUOTE_DWELL_MS` | `0` | `2_000` `[HYPOTHESE]` | `AUD-004` | Enforces `2 000 ms` minimum resting dwell before non-urgent `PUT` (bypassed only on BBO cross risk or top-2 exit). |
| `VISIBILITY_GRACE_MS` | `600` | `1_500` `[HYPOTHESE]` | `AUD-007`, `AUD-011` | Matches realistic Revolut X REST indexing latency, measured strictly on post-`await` timestamps. |
| `PENDING_RECONCILE_GRACE_MS` | *(shared `600` from `mutated_at`)* | `2_000` `[HYPOTHESE]` | `AUD-007`, `AUD-011` | Dedicated grace measured from `PendingReconcile` entry on post-`await` timestamps, preventing premature `Idle` resets and orphan cascades. |

### `REQ-CFG-001` — Active Orders Per Side Cap
The strategy MUST maintain a hard maximum of `ACTIVE_ORDERS_PER_SIDE = 2` live passive orders on the `Buy` side and `2` live passive orders on the `Sell` side (`<= 4` total active orders across the strategy at all times, strictly below `MAX_TOTAL_ACTIVE_ORDERS = 296`).

### `REQ-CFG-002` — Grid Cardinality, Geometry & Triangular Weighting
The virtual grid MUST consist of exactly `NB_BARS = 200` slots indexed $k \in \{0, 1, \dots, 199\}$ with baseline log-price step floor $\Delta = 10^{-4}$ (`1 bp = 0.01%`), startup baseline half-range $W = \frac{N}{2}\Delta = 100\Delta = 10^{-2}$ (`100 bp = 1%`), spread-adaptive effective runtime step $\Delta_{\text{eff}}(t) = \max(\Delta,\; \alpha \cdot \delta_t)$ with `ADAPTIVE_GRID_SPREAD_ALPHA` ($\alpha = 0.25$ `[HYPOTHESE]`), unique integer bar numbers $n_k \in \{1, \dots, 200\}$, and exact triangular weight denominator:
$$T_{200} = \sum_{n=1}^{200} n = \frac{200 \times 201}{2} = 20\,100.$$

### `REQ-CFG-003` — Continuous-Time 24h EMA Horizon
The anchor price $M_t$ MUST use a locked exponential decay time constant of `EMA_HORIZON_SECS = 86_400` seconds (`86_400_000 ms`, 24 hours).

### `REQ-CFG-004` — 60-Second Deadband Sliding Window
The dynamic spread deadband $\delta_t$ MUST be computed over a locked trailing time window of `DEADBAND_WINDOW_SECS = 60` seconds (`DEADBAND_WINDOW_MS = 60_000` ms).

### `REQ-CFG-005` — Environment Pair Resolution (`TradingPair`) & Venue Minimum Quote Regime
1. **Runtime Pair Resolution:** The active spot instrument `TradingPair { base, quote }` MUST be resolved from `TARGET_BASE_CURRENCY` (`base`) and `TARGET_FIAT_CURRENCY` (`quote`), giving strict priority to process environment variables and falling back to a pure-`std` `.env` parser (`src/config.rs`) invoked on `.env` text read by `src/main.rs`:
   - Any non-empty, non-comment (not starting with `#` after leading whitespace) `.env` line lacking `'='` (or having an empty key before `'='`) MUST fail deterministically with `Err(ConfigError::MalformedDotEnv { line })` (1-based line number).
   - If either `TARGET_BASE_CURRENCY` or `TARGET_FIAT_CURRENCY` is absent from both process environment and `.env`, startup MUST fail with `Err(ConfigError::MissingEnvVar(...))`.
   - Both `base` and `quote` MUST be non-empty uppercase ASCII alphanumeric strings (`'A'..='Z' | '0'..='9'`) of length `2..=16` with `base != quote`; any violation MUST fail with `Err(ConfigError::InvalidTradingPair(...))`.
   - `TradingPair` MUST expose `symbol_dash()` returning `"{BASE}-{QUOTE}"` (canonical Revolut X order/book wire symbol) and `symbol_slash()` returning `"{BASE}/{QUOTE}"` (alternate `client.pairs()` metadata key).
2. **Venue Minimum Quote Floor & Natural Capital Regime:** The minimum per-order quote target floor is governed dynamically by `pair_rules.min_quote_size` (`> 0`), lifted in v2.1 by `HEAD_MIN_NOTIONAL_SAFETY_MULT = 1.05` (`ceil_step(1.05 * pair_rules.min_quote_size)` `[HYPOTHESE]`, `AUD-009`) so head bars survive `quote_settle_step` and `base_step` quantization cleanly. Under the natural operating capital regime $c_t > 20\,100 \cdot \operatorname{ceil\_step}(1.05 \cdot \text{pair\_rules.min\_quote\_size})$, the smallest bar weight ($n = 1$) exceeds the safety floor naturally without clamping.

### `REQ-CFG-006` — Zero-Bloat & Pure-`std` Strategy Constraint
The codebase and runtime configuration MUST contain zero hardcoded currency symbols in `crates/revx-mm-bot/src/`; zero external `.env` crates in `revx-mm-bot`; zero statistical/machine-learning crates, models, feature pipelines, or parameters; zero archived v1 parameters; and zero runtime tuning overrides for locked strategy constants. All crates MUST compile cleanly for `riscv64gc-unknown-linux-gnu` without vector-extension (`RVV`) assumptions.

---

## 4. Domain 2: Revolut X Pair-Agnostic Venue Contract (`REQ-VEN-*`)

### `REQ-VEN-001` — Pair-Agnostic Maker Execution Contract
All live orders MUST target `pair.symbol_dash()` (`"{BASE}-{QUOTE}"`) as passive maker limit orders (`0%` maker fee) constructed with:
- `symbol`: `pair.symbol_dash()`,
- `side`: `revx_client::Side::Buy` or `revx_client::Side::Sell` (never `Side::Unknown`),
- `size`: `revx_client::Size::BaseSize(base_size_str)`,
- `time_in_force`: `Some(revx_client::TimeInForce::Gtc)` (serializing to `"gtc"`),
- `execution_instructions`: `Some(vec!["POST_ONLY".to_string()])`.

### `REQ-VEN-002` — Generic Instrument Precision & Minimum Order Rules (`PairRules`)
Venue precision and minimum sizing rules for `pair: TradingPair` are encapsulated in `PairRules`:
- `pair`: `TradingPair` (`{BASE}-{QUOTE}`),
- `price_step`: `Price` (`> 0`, quote tick size),
- `quote_settle_step`: `QuoteAmount` (`> 0`, quote currency settlement precision),
- `base_step`: `BaseQty` (`> 0`, base asset lot increment),
- `min_base_size`: `BaseQty` (`> 0`, venue minimum base order quantity),
- `min_quote_size`: `QuoteAmount` (`> 0`, venue minimum quote order notional).

`PairRules::try_new(pair, price_step, quote_settle_step, base_step, min_base_size, min_quote_size)` MUST reject any zero/non-positive step or minimum with `Err(MoneyError::InvalidPairRules(...))`. On live startup, the runner MUST query `client.pairs()` (matching both `pair.symbol_slash()` and `pair.symbol_dash()` across top-level or `"data"`-nested objects per `docs/revx-client.md` §3 & §5.3) and `client.currencies()` if needed for quote settlement scale, verify `status == "active"`, and construct validated `PairRules`, aborting startup (`Fatal`) if the configured pair is missing, `status != "active"`, or any step/minimum metadata is `<= 0` or unparseable.

### `REQ-VEN-003` — Exact `FixedDecimal` (`u128`) Formatting & Wire Validation
All prices (`Price`), base quantities (`BaseQty`), and quote amounts (`QuoteAmount`) MUST be represented via checked `u128` fixed-point decimal arithmetic (`FixedDecimal { mantissa: u128, scale: u32 }`, `scale <= 28`) and serialized to canonical decimal strings that satisfy `revx_client` local validation (`is_valid_positive_decimal`):
1. Strictly positive (`mantissa > 0`),
2. ASCII digits with at most one internal decimal point `'.'` (no leading `".5"`, no trailing `"5."`, no leading/trailing whitespace, no `"+"`/`"-"` signs, and no scientific notation such as `"1e-8"` — must format as `"0.00000001"`),
3. Trailing fractional zeros stripped after the decimal point (or omitted together with `'.'` when integer-valued).

### `REQ-VEN-004` — Asymmetric Settlement Rounding (`CEIL` Buy / `FLOOR` Sell) & Buy Alignment
Let $\Delta_q = \text{pair\_rules.quote\_settle\_step} > 0$ and $\Delta_b = \text{pair\_rules.base\_step} > 0$. Revolut X settles fills in the quote currency at resolution $\Delta_q$ asymmetrically:
- **Buy fill settlement (`CEIL`):** Executing base quantity $q$ at price $p$ debits quote balance:
  $$Q_{\text{debit}}(p, q) = \operatorname{CEIL}_{\Delta_q}(p \cdot q) = \left\lceil \frac{p \cdot q}{\Delta_q} \right\rceil \cdot \Delta_q.$$
- **Sell fill settlement (`FLOOR`):** Executing base quantity $q$ at price $p$ credits quote balance:
  $$Q_{\text{credit}}(p, q) = \operatorname{FLOOR}_{\Delta_q}(p \cdot q) = \left\lfloor \frac{p \cdot q}{\Delta_q} \right\rfloor \cdot \Delta_q.$$
- **Mandatory Downward Buy Quote-Step Alignment:** To guarantee $Q_{\text{debit}}(p_{\text{buy}}, q_{\text{buy}})$ NEVER exceeds the bar's allocated quote budget $b_n = \min(s_n, Q_{\text{rem}}^{\text{quote}})$ and to eliminate `CEIL` rounding drag, the buy sizing pipeline MUST first floor $b_n$ down to an exact multiple of $\Delta_q = \text{pair\_rules.quote\_settle\_step}$:
  $$b_n^{\text{settle}} = \left\lfloor \frac{b_n}{\Delta_q} \right\rfloor \cdot \Delta_q,$$
  and then floor base size down to $\Delta_b = \text{pair\_rules.base\_step}$:
  $$q_{\text{buy}} = \left\lfloor \frac{b_n^{\text{settle}}}{p_{\text{buy}} \cdot \Delta_b} \right\rfloor \cdot \Delta_b.$$
  Because $p_{\text{buy}} \cdot q_{\text{buy}} \le b_n^{\text{settle}}$ and $b_n^{\text{settle}} \in \Delta_q \mathbb{Z}_{\ge 0}$, it holds identically for all prices $p_{\text{buy}} > 0$ that:
  $$\operatorname{CEIL}_{\Delta_q}(p_{\text{buy}} \cdot q_{\text{buy}}) \le b_n^{\text{settle}} \le \min(s_n, Q_{\text{rem}}^{\text{quote}}).$$

### `REQ-VEN-005` — Open-Order Account Cap
Revolut X enforces a hard limit of `VENUE_HARD_OPEN_ORDER_CAP = 300` open orders per account (`MAX_TOTAL_ACTIVE_ORDERS = 296` account-wide safety guard). The live runner MUST verify account active orders at startup and refuse new `POST /1.0/orders` placements whenever total tracked active + pending-reconciliation orders reach `296` (or `4` for this strategy).

### `REQ-VEN-006` — Endpoint Family Rate Limits & Millisecond `Retry-After`
Revolut X enforces `~10 req/s` per REST endpoint family. Client requests MUST be paced at `<= CLIENT_PACING_RPS = 9 req/s` per family (`>= CLIENT_MIN_INTERVAL_MS = 112 ms` minimum inter-request spacing) and MUST honor `HTTP 429` (`ErrorKind::RateLimited`) backoff durations via `err.retry_after().unwrap_or(Duration::from_millis(DEFAULT_RETRY_AFTER_MS))` (`250 ms`), where Revolut X `Retry-After` integer headers denote **milliseconds**.

### `REQ-VEN-007` — `PUT` Order Replace Semantics, Partial-Fill `422` & Visibility Lag
Live venue state tracking MUST account for three Revolut X order-lifecycle behaviors:
1. **New `venue_order_id` on `PUT`:** `client.replace_order(old_id, patch)` (`PUT /1.0/orders/{id}`) mints and returns a **new** `OrderReceipt.venue_order_id` and requires a fresh UUID v4 `ClientOrderId`.
2. **Partial-Fill `HTTP 422` on `PUT`:** Revolut X rejects `PUT /1.0/orders/{id}` with `HTTP 422` (`ErrorKind::OrderRejected`) if the resting order has been partially filled (or if the replacement crosses the book).
3. **Post-Placement Indexing Lag (`VISIBILITY_GRACE_MS = 1_500 ms` `[HYPOTHESE]`):** `GET /1.0/orders/{id}` and `GET /1.0/orders/active` can transiently omit or return `HTTP 404` for a newly placed or replaced `venue_order_id` for up to `~1_500 ms` after receipt acceptance (updated from `600 ms` in v2.0, measured strictly on post-`await` timestamps).

---

## 5. Domain 3: Strategy Mathematics & Virtual Grid State Machine (`REQ-STR-*`)

### `REQ-STR-001` — Book Tick Validation & Degenerate/Non-Monotonic Guards
Let each incoming top-of-book event be $(t_{\text{ms}}, B_t, A_t)$ where $t_{\text{ms}} \in \mathbb{Z}_{\ge 0}$ is the Unix timestamp in milliseconds, $B_t$ is best bid, and $A_t$ is best ask:
1. **Degenerate Book Guard:** If either side of the book is empty, non-finite, non-positive ($B_t \le 0$ or $A_t \le 0$), or crossed/locked ($A_t \le B_t$), the strategy MUST skip the tick deterministically, retaining prior state $(M_{t-1}, \delta_{t-1}, \text{shift}_{t-1}, \text{slots}_{t-1})$ and emitting zero order mutations.
2. **Mid & Log-Spread:** For a valid tick ($0 < B_t < A_t$):
   $$P_t = \frac{B_t + A_t}{2}, \qquad \ell_t = \ln\left(\frac{A_t}{B_t}\right) > 0.$$
3. **Non-Monotonic Timestamp Guard:** Maintain $t_{\text{max}}$ as the maximum valid timestamp processed so far. Let $\Delta t_{\text{ms}} = t_{\text{ms}} - t_{\text{max}}$. If $\Delta t_{\text{ms}} \le 0$:
   - Set $\alpha = 0$ for the 24h EMA ($M_t = M_{t-1}$),
   - Do NOT evict entries from or push into the 60s deadband `VecDeque` ($\delta_t = \delta_{t-1}$),
   - Leave $t_{\text{max}}$ unchanged.

### `REQ-STR-002` — 60-Second Sliding-Window Log-Spread Deadband ($\delta_t$)
Maintain an $O(1)$ amortized ring queue `window: VecDeque<(TsMs, f64)>` storing `(ts_ms, ln_spread)` of valid monotonic ticks together with a running sum (recomputed or Kahan-compensated on eviction to prevent floating-point drift):
1. **Bootstrap on First Valid Tick ($t_0$):** Push $(t_0, \ell_0)$ into the empty queue, set $t_{\text{max}} = t_0$, and initialize:
   $$\delta_0 = \ell_0 = \ln\left(\frac{A_0}{B_0}\right) > 0.$$
2. **Monotonic Update ($\Delta t_{\text{ms}} > 0$):**
   - Advance $t_{\text{max}} \leftarrow t_{\text{ms}}$.
   - Pop all front entries $(\tau_{\text{ms}}, \ell_\tau)$ where $\tau_{\text{ms}} + 60\,000 \le t_{\text{ms}}$ (so remaining entries satisfy $\tau_{\text{ms}} \in (t_{\text{ms}} - 60\,000,\; t_{\text{ms}}]$).
   - Push $(t_{\text{ms}}, \ell_t)$ to the back of `window` (guaranteeing `window.len() >= 1` even after multi-minute or multi-hour data gaps).
   - Compute exact arithmetic mean over the active window:
     $$\delta_t = \frac{1}{|\mathcal{W}_t|} \sum_{(\tau, \ell_\tau) \in \mathcal{W}_t} \ell_\tau, \qquad \mathcal{W}_t = \{\tau : t_{\text{ms}} - 60\,000 < \tau \le t_{\text{ms}}\}.$$
   - To eliminate long-running summation drift over millions of ticks, compute the running sum via compensated summation (or recompute directly when $|\mathcal{W}_t|$ transitions to `1` after a gap $> 60\text{ s}$ and periodically every `4_096` pops).

### `REQ-STR-003` — Deadband-Frozen 24h Continuous-Time EMA Anchor ($M_t$)
1. **Initialization ($t_0$):** If an external warmup seed $M_0 > 0$ is supplied (e.g., from historical candles/ticks prior to $t_0$), use $M_0$; otherwise initialize $M_0 = P_0$.
2. **Update on Valid Tick ($t > t_0$):** Given $\Delta t = \max(0,\; t_{\text{ms}} - t_{\text{prev,max}}) / 1000.0$ seconds and current deadband $\delta_t$:
   - **Freeze Condition:** If $\Delta t \le 0$ OR
     $$\left|\ln\left(\frac{P_t}{M_{t-1}}\right)\right| \le \frac{1}{2}\delta_t,$$
     then $\alpha = 0$ and the anchor is frozen:
     $$M_t = M_{t-1}.$$
   - **Active Decay Condition:** Otherwise ($|\ln(P_t / M_{t-1})| > \frac{1}{2}\delta_t$ and $\Delta t > 0$):
     $$\alpha(\Delta t) = 1 - \exp\left(-\frac{\Delta t}{86\,400}\right), \qquad M_t = M_{t-1} + \alpha(\Delta t)\cdot\left(P_t - M_{t-1}\right).$$

### `REQ-STR-004` — Symmetric 200-Bar Adaptive Log-Space Grid, Inventory Skew & Non-Contiguous Resilience
The grid comprises `N = 200` slots $k \in \{0, 1, \dots, 199\}$:
1. **Adaptive Spread-Scaled Grid Step & Slot Log-Offset (`AUD-010`):**
   Define the effective runtime log-step:
   $$\Delta_{\text{eff}}(t) = \max\left(\Delta,\; \alpha \cdot \delta_t\right), \qquad \Delta = 10^{-4}, \quad \alpha = 0.25\;\text{\texttt{[HYPOTHESE]}}$$
   (e.g., `~1.9 bps` when the 60s deadband spread is `7.5 bps`), preventing grid compression inside spread noise while preserving $\Delta = 10^{-4}$ whenever $\delta_t \le 4\text{ bps}$. Slot log-offsets relative to grid center are:
   $$u_k^{\text{eff}}(t) = (k - 99.5)\Delta_{\text{eff}}(t), \qquad \text{(with startup baseline } u_k = (k - 99.5)\Delta \in [-0.00995, +0.00995]\text{)}.$$
2. **Continuous Bounded Inventory Skew & Effective Grid Center (`AUD-010`):**
   Let $f_{\text{base}}(t) = (Q_t^{\text{base}} \cdot P_t) / c_t \in [0, 1]$ be the instantaneous mark-to-mid base inventory fraction (for $c_t > 0$). Define the continuous bounded inventory skew:
   $$\text{skew}_t = -\kappa \cdot \left(f_{\text{base}}(t) - 0.5\right), \qquad \kappa = 0.0040\;\text{\texttt{[HYPOTHESE]}}$$
   (`±20 bps` maximum at extremes $f_{\text{base}} \in \{0, 1\}$, `0` at `50/50`), applied directly to the effective grid center:
   $$M_t^{\text{eff}} = M_t \cdot \exp\left(\text{shift}_t + \text{skew}_t\right),$$
   where $\text{shift}_t \in \mathbb{R}$ is the cumulative grid log-shift (unbounded), braking one-sided inventory accumulation during sustained trends.
3. **Raw Bar Price — Contiguous & Non-Contiguous-Resilient Positioning (`AUD-008`):**
   Define the dynamic half-deadband gap $g_t = \max\left(0.0,\; \frac{1}{2}\delta_t - \frac{1}{2}\Delta_{\text{eff}}(t)\right)$:
   - **Contiguous Regime ($\forall\, k_b \in \text{Buy},\; k_s \in \text{Sell} : k_b < k_s$):**
     $$p_k^{\text{raw}}(t) = \begin{cases} M_t^{\text{eff}} \cdot \exp\left(u_k^{\text{eff}}(t) - g_t\right) & \text{if } \text{slots}[k].\text{side} = \text{Buy}, \\ M_t^{\text{eff}} \cdot \exp\left(u_k^{\text{eff}}(t) + g_t\right) & \text{if } \text{slots}[k].\text{side} = \text{Sell}, \end{cases}$$
     guaranteeing raw `Buy`/`Sell` separation $\ge \Delta_{\text{eff}}(t) + 2g_t = \max(\Delta_{\text{eff}}(t), \delta_t)$.
   - **Non-Contiguous Regime ($\exists\, k_b \in \text{Buy},\; k_s \in \text{Sell} : k_b > k_s$):**
     Assign each slot a 0-based **per-side ordinal rank** moving outward from mid: $r^{\text{buy}}(k) \in \{0, \dots, K_{\text{buy}}-1\}$ ordered by $k$ descending (`Buy` closest to mid has $r^{\text{buy}} = 0$), and $r^{\text{sell}}(k) \in \{0, \dots, K_{\text{sell}}-1\}$ ordered by $k$ ascending (`Sell` closest to mid has $r^{\text{sell}} = 0$). Anchor raw target prices strictly outside the spread and half-deadband envelope:
     $$p_k^{\text{raw,buy}}(t) = \min\left(M_t^{\text{eff}} \exp\left(u_k^{\text{eff}}(t) - g_t\right),\; \min\left(B_t,\; P_t e^{-\frac{1}{2}\delta_t}\right) \cdot \exp\left(-\left(r^{\text{buy}}(k) + \frac{1}{2}\right)\Delta_{\text{eff}}(t)\right)\right) < \min\left(B_t,\; P_t e^{-\frac{1}{2}\delta_t}\right),$$
     $$p_k^{\text{raw,sell}}(t) = \max\left(M_t^{\text{eff}} \exp\left(u_k^{\text{eff}}(t) + g_t\right),\; \max\left(A_t,\; P_t e^{+\frac{1}{2}\delta_t}\right) \cdot \exp\left(+\left(r^{\text{sell}}(k) + \frac{1}{2}\right)\Delta_{\text{eff}}(t)\right)\right) > \max\left(A_t,\; P_t e^{+\frac{1}{2}\delta_t}\right).$$
     This strictly forbids placing any passive order inside the spread $[B_t, A_t]$ or self-crossing `Buy` above `Sell` regardless of slot-index intercalation.
4. **Persistent Slot State:** Each slot $k \in \{0, \dots, 199\}$ holds:
   ```rust
   pub enum BarSide { Buy, Sell }

   pub struct GridSlot {
       pub side: BarSide,
       pub bar_num: BarNum,              // validated in 1..=200
       pub pending_rearm: bool,
       pub last_fill_price: Option<Price>,
   }
   ```
   Across all ticks and transitions, $\{ \text{slots}[k].\text{bar\_num} : k \in 0..200 \}$ MUST be a bijection of $\{1, \dots, 200\}$.

### `REQ-STR-005` — Startup Optimizer: Split Sweep & Exact Canonical Distance Ranks
Given initial valid mid $P_0 > 0$, initial EMA anchor $M_0 > 0$, initial quote cash $Q_0^{\text{quote}} \ge 0$ (`quote_0: QuoteAmount`), and initial base inventory $Q_0^{\text{base}} \ge 0$ (`base_0: BaseQty`) with positive total mark-to-mid quote equity $c_0 = Q_0^{\text{quote}} + Q_0^{\text{base}} \cdot P_0 > 0$:
1. **Target Sell Bar-Number Sum:** Let $f_{\text{base}} = (Q_0^{\text{base}} \cdot P_0) / c_0 \in [0, 1]$. Compute:
   $$S_{\text{sell}}^* = \operatorname{clamp}\left(\left\lfloor f_{\text{base}} \cdot 20\,100 + 0.5 \right\rfloor,\; 0,\; 20\,100\right) \in \{0, 1, \dots, 20\,100\}.$$
2. **Candidate Split Geometry:** Evaluate all 201 candidate splits $K_{\text{sell}} \in \{0, 1, \dots, 200\}$, with $K_{\text{buy}} = 200 - K_{\text{sell}}$:
   - Slots $k \in \{0, \dots, K_{\text{buy}} - 1\}$ have `side = BarSide::Buy`,
   - Slots $k \in \{K_{\text{buy}}, \dots, 199\}$ have `side = BarSide::Sell`,
   - Initial grid shift:
     $$\text{shift}_0(K_{\text{sell}}) = \ln\left(\frac{P_0}{M_0}\right) + (K_{\text{sell}} - 100)\Delta.$$
   Under this shift, $\ln p_k^{\text{raw}} = \ln P_0 + (k - K_{\text{buy}} + 0.5)\Delta$, so all `Buy` slots ($k < K_{\text{buy}}$) sit strictly below $P_0$ ($\le P_0 e^{-0.5\Delta}$) and all `Sell` slots ($k \ge K_{\text{buy}}$) sit strictly above $P_0$ ($\ge P_0 e^{+0.5\Delta}$), including extreme splits $K_{\text{sell}} = 0$ ($f_{\text{base}} = 0.0$) and $K_{\text{sell}} = 200$ ($f_{\text{base}} = 1.0$).
3. **Exact Integer Canonical Distance Ranks ($r_k$):**
   Observe that $|u_k + \ln(M_0^{\text{eff}} / P_0)| = \frac{1}{2}|2k + 1 - 2K_{\text{buy}}|\Delta$. Define the exact integer distance key:
   $$d_k^{\text{int}}(K_{\text{sell}}) = \left|2k + 1 - 2K_{\text{buy}}\right| \in \{1, 3, 5, \dots, 399\}.$$
   Sort slot indices $\{0, \dots, 199\}$ ascending by `(d_k_int, k)` and assign 1-based canonical ranks $r_k \in \{1, \dots, 200\}$ in that sorted order (zero floating-point tie ambiguity across platforms).

### `REQ-STR-006` — Startup Optimizer: Exact Lagrangian Rearrangement $L_2$ Solver
For each candidate $K_{\text{sell}} \in \{0, \dots, 200\}$, compute the feasible Sell-sum interval:
$$S_{\min}(K_{\text{sell}}) = \frac{K_{\text{sell}}(K_{\text{sell}} + 1)}{2}, \qquad S_{\max}(K_{\text{sell}}) = \frac{K_{\text{sell}}(401 - K_{\text{sell}})}{2},$$
and clamped target $S_{\text{target}} = \operatorname{clamp}(S_{\text{sell}}^*,\; S_{\min}(K_{\text{sell}}),\; S_{\max}(K_{\text{sell}}))$:
1. **Boundary Cases ($S_{\text{target}} = S_{\min}$ or $S_{\max}$):**
   - If $S_{\text{target}} = S_{\min}(K_{\text{sell}})$ (includes $K_{\text{sell}} = 0$ and $K_{\text{sell}} = 200$): assign `{1..=K_sell}` to `Sell` slots in ascending order of $r_k$, and `{K_sell+1..=200}` to `Buy` slots in ascending order of $r_k$.
   - If $S_{\text{target}} = S_{\max}(K_{\text{sell}})$: assign `{201-K_sell..=200}` to `Sell` slots in ascending order of $r_k$, and `{1..=200-K_sell}` to `Buy` slots in ascending order of $r_k$.
2. **Interior Exact $L_2$-Optimal Permutation ($S_{\min} < S_{\text{target}} < S_{\max}$):**
   Minimize $\sum_{k=0}^{199} (n_k - r_k)^2$ over all bijections $n: \{0..199\} \to \{1..=200\}$ subject to $\sum_{k \in \text{Sell}} n_k = S_{\text{target}}$ via the Lagrangian score $q_k(\lambda) = r_k + \lambda \cdot \mathbf{1}_{k \in \text{Sell}}$:
   - Because $r_k \in \{1..=200\}$ is a bijection, ties in $q_k(\lambda)$ occur exclusively at integer values $\lambda = m \in \{-200, \dots, +200\}$, where each tie group consists of at most one `Buy` slot $b$ and one `Sell` slot $s$ satisfying $r_b = r_s + m$.
   - For integer $m \in [-200, +200]$, let $S^-(m)$ be the Sell bar-number sum obtained by sorting slots ascending by `(2 * q_k(m) - 1_{k in Sell})` (`Sell` placed before tied `Buy`), and let $S^+(m) = S^-(m) + \tau(m)$ where $\tau(m) = |\{(b, s) \in \text{Buy} \times \text{Sell} : r_b = r_s + m\}|$ (`Buy` placed before tied `Sell`).
   - Since $S^-(m)$ is monotonically non-decreasing in $m$ with $S^-(m+1) = S^+(m)$, $S^-(-200) = S_{\min}$, and $S^+(+200) = S_{\max}$, binary search over integer $m \in [-200, +200]$ locates an integer $m^*$ satisfying:
     $$S^-(m^*) \le S_{\text{target}} \le S^+(m^*).$$
   - Order slots by $q_k(m^*)$ ascending; among the $\tau(m^*)$ tied `(Sell, Buy)` adjacent pairs at $m^*$ ordered ascending by $r_s$, place `Buy` before `Sell` for the first $\delta = S_{\text{target}} - S^-(m^*)$ tied pairs and `Sell` before `Buy` for the remaining $\tau(m^*) - \delta$ tied pairs. Assign $n_k = 1, \dots, 200$ along the resulting total order.
   - This yields a globally $L_2$-optimal bijection achieving $\sum_{k \in \text{Sell}} n_k = S_{\text{target}}$ exactly in $O(N \log N)$ integer operations with zero panics.

### `REQ-STR-007` — Startup Optimizer: Lexicographic Split Selection Objective
Across all $K_{\text{sell}} \in \{0, 1, \dots, 200\}$ (note that $\bigcup_{K=0}^{200} [S_{\min}(K), S_{\max}(K)] = \{0, \dots, 20\,100\}$, so exact zero inventory error $|S_{\text{sell}} - S_{\text{sell}}^*| = 0$ is always attainable), select $K_{\text{sell}}^*$ lexicographically minimizing:
1. **Primary Criterion:** Inventory sum error $\left|\sum_{k \in \text{Sell}} n_k - S_{\text{sell}}^*\right|$ (exact `u32` integer comparison),
2. **Secondary Criterion:** Composite rank-distortion and EMA-shift cost:
   $$J(K_{\text{sell}}) = \frac{1}{N}\sum_{k=0}^{N-1} \left(\frac{n_k - r_k}{N}\right)^2 + 0.20 \cdot \frac{\left|\text{shift}_0(K_{\text{sell}})\right|}{W}, \qquad N = 200, \quad W = 0.01,$$
3. **Deterministic Tie-Break:** Smallest $|K_{\text{sell}} - 100|$, then smallest $K_{\text{sell}}$.

All 200 initialized slots start with `pending_rearm = false` and $\text{shift}_0 = \text{shift}_0(K_{\text{sell}}^*)$. When $M_0 = P_0$ and $f_{\text{base}} = 0.5$ ($S_{\text{sell}}^* = 10\,050$), $K_{\text{sell}}^* = 100$ and $\text{shift}_0 = 0$ uniquely minimize $J$ ($J(100) = 1.25 \times 10^{-5} \ll J(99) = J(101) > 2 \times 10^{-3}$).

### `REQ-STR-008` — Triangular Bar Sizing, Safety Floor, Quote-Step Alignment & Top-2 Selection
At tick $t$ with valid BBO $(B_t, A_t)$, mid $P_t = (B_t + A_t)/2$, total strategy quote cash $Q_t^{\text{quote}}$, total strategy base inventory $Q_t^{\text{base}}$, total mark-to-mid quote equity $c_t = Q_t^{\text{quote}} + Q_t^{\text{base}} \cdot P_t$, and active `pair_rules: PairRules` ($\Delta_p = \text{pair\_rules.price\_step}$, $\Delta_q = \text{pair\_rules.quote\_settle\_step}$, $\Delta_b = \text{pair\_rules.base\_step}$, $q_{\min} = \text{pair\_rules.min\_base\_size}$, $s_{\min} = \text{pair\_rules.min\_quote\_size}$):
1. **Target Quote Notional with Head Safety Floor (`AUD-009`):** For a slot with bar number $n \in \{1, \dots, 200\}$:
   $$s_n = \max\left(\operatorname{ceil\_step}_{\Delta_q}\left(1.05 \cdot \text{pair\_rules.min\_quote\_size}\right),\; \left\lfloor \frac{n \cdot c_t}{20\,100} \right\rfloor\right)\;\text{\texttt{[HYPOTHESE]}},$$
   computed in exact `FixedDecimal` arithmetic (flooring $n \cdot c_t / 20\,100$ at high internal scale $\ge 8$ decimals and rounding $1.05 \cdot \text{min\_quote\_size}$ upward to an exact multiple of $\Delta_q = \text{pair\_rules.quote\_settle\_step}$). This prevents `BarNum(1)` head orders near the natural capital boundary from dropping below `min_quote_size` after `quote_settle_step` and `base_step` quantization.
2. **Periodic `bar_num` Weight Reconciliation with Real Inventory (`AUD-009`):** Because asymmetric settlement rounding (`CEIL`/`FLOOR`), head-floor clamping, and canceled partial fills cause the virtual Sell bar-number fraction $\frac{1}{20\,100}\sum_{k \in \text{Sell}} n_k$ to drift over time from the true mark-to-mid inventory fraction $f_{\text{base}}(t) = (Q_t^{\text{base}} \cdot P_t) / c_t$, the strategy MUST periodically reconcile `bar_num` assignments against $f_{\text{base}}(t)$ (at a fixed tick cadence or following reconciled balance/partial-fill synchronization, when inactive slots can be permuted without disturbing active orders) by re-solving the $L_2$-optimal permutation onto `{1..=200}` matching $S_{\text{sell}}^* = \operatorname{round}(f_{\text{base}}(t) \cdot 20\,100)$ while preserving the global bijection $\sum n_k = 20\,100$.
3. **Passive Price Snapping & `POST_ONLY` BBO Filter:**
   - **Buy Slot ($k$):** Quantize $p_k^{\text{raw}}$ via `RoundMode::Down` to $\Delta_p = \text{pair\_rules.price\_step}$ ($p_k^{\text{snap}} = \lfloor p_k^{\text{raw}} / \Delta_p \rfloor \cdot \Delta_p$). Slot $k$ passes the price gate iff `!slot.pending_rearm` and $0 < p_k^{\text{snap}} < A_t$.
   - **Sell Slot ($k$):** Quantize $p_k^{\text{raw}}$ via `RoundMode::Up` to $\Delta_p = \text{pair\_rules.price\_step}$ ($p_k^{\text{snap}} = \lceil p_k^{\text{raw}} / \Delta_p \rceil \cdot \Delta_p$). Slot $k$ passes the price gate iff `!slot.pending_rearm` and $p_k^{\text{snap}} > B_t$.
4. **Nearest-First Candidate Ordering & Capital-Safe Base Sizing:**
   - Order price-eligible `Buy` slots by distance $|\ln(p_k^{\text{raw}} / P_t)|$ ascending (nearest to mid $P_t$ first; tie-break by $k$ descending for passive `Buy`). Track remaining allocatable quote balance $Q_{\text{rem}}^{\text{quote}}$ (initialized to total unencumbered strategy quote cash: `free_quote + reserved_quote` of bot buy orders):
     - Let $b_n^{\text{settle}} = \lfloor \min(s_n, Q_{\text{rem}}^{\text{quote}}) / \Delta_q \rfloor \cdot \Delta_q$.
     - Compute $q_{\text{buy}} = \lfloor b_n^{\text{settle}} / (p_k^{\text{snap}} \cdot \Delta_b) \rfloor \cdot \Delta_b$ (`RoundMode::Down` to `pair_rules.base_step`).
     - **`BarNum(1)` Eligibility Lift:** If $p_k^{\text{snap}} \cdot q_{\text{buy}} < \text{pair\_rules.min\_quote\_size}$ due solely to `base_step` truncation and $s_n \ge \text{pair\_rules.min\_quote\_size}$, lift $q_{\text{buy}} \leftarrow q_{\text{buy}} + \Delta_b$ whenever $p_k^{\text{snap}} \cdot q_{\text{buy}} \ge \text{pair\_rules.min\_quote\_size}$ and $\operatorname{CEIL}_{\Delta_q}(p_k^{\text{snap}} \cdot q_{\text{buy}}) \le \min(Q_{\text{rem}}^{\text{quote}},\; s_n + \Delta_q)$.
     - Verify venue minimums: $q_{\text{buy}} \ge \text{pair\_rules.min\_base\_size}$ AND $p_k^{\text{snap}} \cdot q_{\text{buy}} \ge \text{pair\_rules.min\_quote\_size}$.
     - If satisfied, emit desired quote `(k, Buy, p_k_snap, q_buy)`, deduct $\operatorname{CEIL}_{\Delta_q}(p_k^{\text{snap}} \cdot q_{\text{buy}}) \le Q_{\text{rem}}^{\text{quote}}$ from $Q_{\text{rem}}^{\text{quote}}$, and stop once `2` Buy quotes are emitted. If NOT satisfied, mark slot $k$ **ineligible** for tick $t$ with **zero redistribution** of its weight.
   - Order price-eligible `Sell` slots by distance $|\ln(p_k^{\text{raw}} / P_t)|$ ascending (nearest to mid $P_t$ first; tie-break by $k$ ascending for passive `Sell`). Track remaining allocatable base balance $Q_{\text{rem}}^{\text{base}}$ (initialized to `free_base + reserved_base` of bot sell orders):
     - Compute raw target base $q_{\text{raw}} = \lfloor s_n / (p_k^{\text{snap}} \cdot \Delta_b) \rfloor \cdot \Delta_b$ (`RoundMode::Down` to `pair_rules.base_step`) and cap to available inventory $q_{\text{sell}} = \min(q_{\text{raw}},\; \lfloor Q_{\text{rem}}^{\text{base}} / \Delta_b \rfloor \cdot \Delta_b)$. If $p_k^{\text{snap}} \cdot q_{\text{sell}} < \text{pair\_rules.min\_quote\_size}$ and $s_n \ge \text{pair\_rules.min\_quote\_size}$ and $q_{\text{sell}} + \Delta_b \le \lfloor Q_{\text{rem}}^{\text{base}} / \Delta_b \rfloor \cdot \Delta_b$, lift $q_{\text{sell}} \leftarrow q_{\text{sell}} + \Delta_b$.
     - Verify venue minimums: $q_{\text{sell}} \ge \text{pair\_rules.min\_base\_size}$ AND $p_k^{\text{snap}} \cdot q_{\text{sell}} \ge \text{pair\_rules.min\_quote\_size}$.
     - If satisfied, emit desired quote `(k, Sell, p_k_snap, q_sell)`, deduct $q_{\text{sell}}$ from $Q_{\text{rem}}^{\text{base}}$, and stop once `2` Sell quotes are emitted. If NOT satisfied, mark slot $k$ **ineligible** for tick $t$ with **zero redistribution**.
   - If `0` bars are eligible on a side, emit `0` desired orders on that side.

### `REQ-STR-009` — Fill Handling, Passive Hysteresis Rearm & Per-Side Pool Reordering
1. **Same-Node Side Flip, `last_fill_price` & Hysteresis Latch:** When an active order on slot $k$ fills completely at price $p_{\text{fill}}$:
   - Flip `slots[k].side` in-place (`BarSide::Buy -> BarSide::Sell` or `BarSide::Sell -> BarSide::Buy`),
   - Record `slots[k].last_fill_price = Some(p_fill)`,
   - Set `slots[k].pending_rearm = true`.
2. **`pending_rearm` Clearing Condition & Bounded Stall Escape (`AUD-001`):** On subsequent valid ticks (evaluated after anchor update and skipped-order grid shift), a slot $k$ with `pending_rearm == true` clears `pending_rearm = false` **if and only if** the two passive safety conditions hold AND non-losing fill clearance holds (or is overridden by the stall-escape bound):
   - **Half-Deadband Log Clearance on Passive Side:**
     - If `slots[k].side == BarSide::Buy`: $\ln(P_t / p_k^{\text{raw}}) \ge \frac{1}{2}\delta_t$ (equivalently $p_k^{\text{raw}} \le P_t \cdot e^{-\frac{1}{2}\delta_t}$),
     - If `slots[k].side == BarSide::Sell`: $\ln(p_k^{\text{raw}} / P_t) \ge \frac{1}{2}\delta_t$ (equivalently $p_k^{\text{raw}} \ge P_t \cdot e^{+\frac{1}{2}\delta_t}$),
   - **`POST_ONLY` Snapped BBO Clearance:**
     - If `slots[k].side == BarSide::Buy`: $0 < p_k^{\text{snap}} < A_t$,
     - If `slots[k].side == BarSide::Sell`: $p_k^{\text{snap}} > B_t$,
   - **Bounded Non-Losing Fill Clearance (`MAX_REARM_STALL_BPS = 150.0` `[HYPOTHESE]`):**
     - Normally (`within 150 bps` of mid): if `slots[k].side == BarSide::Buy` and `last_fill_price == Some(p_last)`, require $p_k^{\text{snap}} < p_{\text{last}}$; if `slots[k].side == BarSide::Sell` and `last_fill_price == Some(p_last)`, require $p_k^{\text{snap}} > p_{\text{last}}$.
     - **Deadlock Override (`AUD-001`):** If the slot's side holds non-empty allocatable inventory (`free_base` or `free_quote` yielding $\ge$ minimum valid order notional at mid) and either has zero non-`pending_rearm` slots or its nearest valid quote lags `> MAX_REARM_STALL_BPS = 150 bps` ($|\ln(p / P_t)| > 0.0150$ `[HYPOTHESE]`) behind mid $P_t$ (including $|\ln(P_t / p_{\text{last}})| > 0.0150$), the `last_fill_price` constraint yields so the slot clears `pending_rearm` once half-deadband and `POST_ONLY` BBO clearances are satisfied.
3. **Per-Side Monotonic Bar-Number Reordering (`AUD-013`):**
   Immediately after processing all full fills and skipped-order shifts on tick $t$ (when $\ge 1$ fill occurred, using post-shift $M_t^{\text{eff}}$; and on periodic `bar_num` vs $f_{\text{base}}(t)$ reconciliation per `REQ-STR-008` §2):
   - Collect all `bar_num` values currently in `{ k : slots[k].side == BarSide::Buy }`, sort the numbers ascending, sort the `Buy` slot indices ascending by `(|\ln(p_k^{\text{raw}} / P_t)|, k)`, and assign the sorted `Buy` bar numbers to the sorted `Buy` slots.
   - Collect all `bar_num` values currently in `{ k : slots[k].side == BarSide::Sell }`, sort the numbers ascending, sort the `Sell` slot indices ascending by `(|\ln(p_k^{\text{raw}} / P_t)|, k)`, and assign the sorted `Sell` bar numbers to the sorted `Sell` slots.
   - **Conservation Guarantee:** Because `Buy` numbers are only permuted among `Buy` slots and `Sell` numbers are only permuted among `Sell` slots (after the filled slot's side flip moved its filled `bar_num` to the opposite side), `{bar_num}` remains an exact bijection of `{1..=200}`, exact post-flip `Buy` and `Sell` sums are preserved, and bar weights remain monotonically increasing with distance from mid $P_t$.

### `REQ-STR-010` — Deadlock-Free Skipped-Order Grid Shift & Termination Guard
On each valid tick $t$, **after** updating $(M_t, \delta_t)$ and processing fills on active slots, and **before** re-sorting pools (when fills occurred), evaluating `pending_rearm` clearing, and emitting desired quotes:
1. **Active Exclusion & Bounded `pending_rearm` Shift Unlock (`AUD-001`):** Let $\mathcal{A}_t \subseteq \{0, \dots, 199\}$ denote the set of slots currently holding an active or pending-reconciliation order on the venue (`|\mathcal{A}_t| <= 4`). Active slots $k \in \mathcal{A}_t$ are always excluded from skip detection. Slots with `slots[k].pending_rearm == true` are excluded **except** when a side has non-empty allocatable inventory (`free_base` or `free_quote` $\ge$ minimum valid order notional) and either zero non-rearming slots on that side or its nearest quote lags `> MAX_REARM_STALL_BPS = 150 bps` (`0.0150` ln `[HYPOTHESE]`) behind mid $P_t$: in that stall regime, `pending_rearm` MUST NOT suppress `compute_skip_shift`, guaranteeing that no non-empty inventory side can ever remain blocked `> 150 bps` behind mid.
2. **Upward Skip Shift (`+1 bp`):** While there exists any skip-eligible non-active `Sell` slot ($k \notin \mathcal{A}_t$, `slots[k].side == BarSide::Sell`, and not suppressed by `pending_rearm` per §1) with raw price $p_k^{\text{raw}}(t) < B_t$:
   $$\text{shift}_t \leftarrow \text{shift}_t + \Delta \quad (+10^{-4}).$$
3. **Downward Skip Shift (`-1 bp`):** While there exists any skip-eligible non-active `Buy` slot ($k \notin \mathcal{A}_t$, `slots[k].side == BarSide::Buy`, and not suppressed by `pending_rearm` per §1) with raw price $p_k^{\text{raw}}(t) > A_t$:
   $$\text{shift}_t \leftarrow \text{shift}_t - \Delta \quad (-10^{-4}).$$
4. **Unbounded Total Shift, Non-Contiguity Resilience & Non-Oscillation Proof (`AUD-008`):**
   - Total $\text{shift}_t$ is unbounded so the grid tracks arbitrarily large regime trends without stalling.
   - **Contiguous Grid Non-Oscillation:** When all non-active `Buy` slots have indices strictly below all non-active `Sell` slots ($k_{\text{buy},\max} \le k_{\text{sell},\min} - 1$), $p_{k_{\text{buy},\max}}^{\text{raw}} \le p_{k_{\text{sell},\min}}^{\text{raw}} \cdot e^{-\Delta_{\text{eff}}}$. Any upward `+1 bp` step fires only while $p_{k_{\text{sell},\min}}^{\text{raw}} < B_t$, so after adding $+\Delta$, the new highest `Buy` raw price satisfies $p_{k_{\text{buy},\max}}^{\text{raw,new}} < B_t < A_t$, which cannot trigger the downward `-1 bp` loop regardless of how tight $A_t - B_t > 0$ is. Symmetrically, downward steps cannot trigger upward steps.
   - **Non-Contiguous Lag Resilience (`AUD-008`):** When $\exists\, k_b > k_s$, raw quote prices use per-side ordinal rank bounds (`REQ-STR-004` §3), preventing `Buy` slots from crossing above $B_t$ or `Sell` slots from crossing below $A_t$. Skip-shift evaluates the underlying un-clamped boundary slots against $[B_t, A_t]$ with a single-direction conflict guard (never reversing within the same tick) and hard cap `MAX_SKIP_SHIFT_STEPS_PER_TICK = 10_000` ($\pm 100\%$ single-tick move) to guarantee finite worst-case loop termination without panicking.

### 5.1 Deterministic Per-Tick Execution Pipeline
Both offline simulation and live execution MUST execute the core state transition on tick $t$ in this exact sequence:
1. Validate `(ts_ms, best_bid, best_ask)` (`REQ-STR-001`); abort tick as no-op if degenerate.
2. Update 60s sliding-window deadband $\delta_t$ (`REQ-STR-002`) and deadband-frozen 24h EMA $M_t$ (`REQ-STR-003`).
3. Apply confirmed full fills on active slots: settle quote/base balances (`REQ-VEN-004`), flip slot side + record `last_fill_price` + set `pending_rearm = true` (`REQ-STR-009`).
4. Run skipped-order grid shift on skip-eligible slots with the `150 bps` deadlock-breaker (`REQ-STR-010`), then re-sort `Buy`/`Sell` bar-number pools when $\ge 1$ fill occurred (and perform periodic inventory-fraction reconciliation per `REQ-STR-008` §2 & `REQ-STR-009` §3).
5. Clear `pending_rearm` on slots satisfying ALL THREE gates (`REQ-STR-009` §2): half-deadband log clearance, `POST_ONLY` BBO clearance, AND `last_fill_price` non-losing clearance (unless overridden by the `150 bps` stall guard `AUD-001`).
6. Compute desired passive quotes (`<= 2` Buy, `<= 2` Sell) with adaptive $\Delta_{\text{eff}}(t)$, continuous $\text{skew}_t$, non-contiguity ordinal bounds, `1.05` head floor, and capital-safe downward sizing (`REQ-STR-004`, `REQ-STR-008`).

---

## 6. Domain 4: Unified Core & Non-Blocking Live Reconciliation (`REQ-SIM-*`, `REQ-EXEC-*`)

### 6.1 Unified Simulation / Live Boundary (`REQ-SIM-*`)

#### `REQ-SIM-001` — Single Shared Pure Strategy Core & Realistic Reconciler Replay Mode
The offline replay simulator (`src/sim/`) and the live execution engine (`src/live/`) MUST instantiate and call the **exact same** `StrategyEngine` struct/methods in `src/core/engine.rs`. No duplicate pricing, EMA, deadband, optimizer, fill-reordering, or skip-shift code paths are permitted outside `src/domain/`, `src/core/`, and `src/config.rs`. In addition to the baseline synchronous `StrictCross` mode, `src/sim/` MUST support a realistic **reconciler-in-the-loop** replay mode driving `StrategyEngine` through the exact `OrderReconciler` (`src/reconciler/`) over a simulated asynchronous venue harness (indexing visibility lag, partial fills / `HTTP 422`, `HTTP 404` cancel races, and `HTTP 429` / `5xx` faults).

#### `REQ-SIM-002` — `market_data_v1` JSONL Ingestion, Symbol Validation & Raw Decimal Lexeme Parsing
The offline replay loader (`src/sim/reader.rs`) MUST receive `SimRunConfig` carrying `pair: TradingPair` and `rules: PairRules`, read `market_data/MANIFEST.json` (`schema == "market_data_v1"`), verify per-file SHA-256 checksums, `tick_count` metadata, and `entry.symbol == pair.symbol_dash()` across the ordered daily `.jsonl` files, and parse each JSONL record (`ts_ms`, `symbol`, `best_bid`, `best_ask`). Any manifest entry or JSONL record whose `symbol != pair.symbol_dash()` MUST fail deterministically with `Err(SimError::SymbolMismatch { expected, actual })`. Because `best_bid` and `best_ask` in `market_data_v1` are encoded as JSON numeric literals, the loader MUST parse their raw decimal token lexemes directly into `Price` quantized to `pair_rules.price_step` rather than converting via binary `f64` formatting.

#### `REQ-SIM-003` — Deterministic Virtual Accounting & Cross-Architecture Reproducibility
The simulator MUST track virtual `QuoteAmount` (`free_quote` + `reserved_quote`) and `BaseQty` (`free_base` + `reserved_base`) in `FixedDecimal` (`u128`), apply `CEIL` (`pair_rules.quote_settle_step`) on simulated buy fills and `FLOOR` (`pair_rules.quote_settle_step`) on simulated sell fills with `0%` maker fee, and produce bit-identical fill logs and terminal metrics across repeated runs on `x86_64` and `riscv64`.

### 6.2 Non-Blocking Live Venue Reconciliation (`REQ-EXEC-*`)

```mermaid
stateDiagram-v2
    [*] --> IdleSlot
    IdleSlot --> PendingVisibility: POST place_order -> Ok(receipt)
    IdleSlot --> PendingReconcile: POST -> AmbiguousExecution / Transient(408/500)
    PendingVisibility --> RestingActive: Seen active OR >=1500ms post-await confirmed
    PendingVisibility --> PendingReconcile: Absent / 404 after >=1500ms grace
    RestingActive --> PendingVisibility: PUT replace_order -> Ok(new_receipt_id) [dwell>=2000ms & hysteresis]
    RestingActive --> CancelingForRepost: PUT -> HTTP 422 (partial fill / cross)
    RestingActive --> Canceling: Desired quote removed / out of top-2
    RestingActive --> PendingReconcile: PUT/DELETE -> AmbiguousExecution / Transient
    CancelingForRepost --> PendingReconcile: DELETE HTTP 404 -> QueryOrder + QueryBalances
    Canceling --> PendingReconcile: DELETE HTTP 404 -> QueryOrder + QueryBalances
    CancelingForRepost --> IdleSlot: DELETE 200 confirmed closed (or 429/Transient retry exhausted/reverted)
    Canceling --> IdleSlot: DELETE 200 confirmed closed (or 429/Transient retry exhausted/reverted)
    PendingReconcile --> RestingActive: Identity match (vid|cid) active
    PendingReconcile --> IdleSlot: Filled/canceled verified OR absent after 2000ms post-await grace
```

#### `REQ-EXEC-001` — Non-Blocking Order Diff, `PUT` Hysteresis & Dwell, `404` Fill Verification, Strict Identity Matching & Orphan Purge
On each live tick, `OrderReconciler` (`src/reconciler/`) diffs the core's desired passive quotes (`<= 2` Buy, `<= 2` Sell) against locally tracked venue orders without blocking the market-data / state-machine loop:
1. **Idempotent Keep, Price Hysteresis & Minimum Dwell (`AUD-004`):** If a desired slot $k$ already has a `PendingVisibility` order on the same `side`, emit zero REST calls. For a `RestingActive` order on the same `side` with zero detected partial fill (`filled_base == 0`), emit zero REST calls unless either:
   - **(Urgent BBO Cross Guard):** the resting price risks crossing the current BBO ($p_{\text{order}} \ge A_t$ for `Buy`, or $p_{\text{order}} \le B_t$ for `Sell`), OR
   - **(Dwell + Hysteresis Satisfied):** elapsed post-`await` dwell time satisfies `now - placed_or_mutated_at >= MIN_QUOTE_DWELL_MS` (`2_000 ms` `[HYPOTHESE]`) **AND** either relative size change $|\Delta q| / q_{\text{old}} \ge 1\%$ (`0.01`) **OR** price difference satisfies **both** $|p_{\text{new}} - p_{\text{old}}| \ge \text{MIN\_REPLACE\_PRICE\_DIFF\_TICKS} \cdot \Delta_p$ (`2` ticks `[HYPOTHESE]`) **AND** $|p_{\text{new}} - p_{\text{old}}| / p_{\text{old}} \ge \text{MIN\_REPLACE\_PRICE\_DIFF\_BPS} \cdot 10^{-4}$ (`1.0 bps` `[HYPOTHESE]`).
2. **Cancel Stale, Mandatory `HTTP 404` Cancel Verification & Periodic Orphan Purge (`AUD-002`, `AUD-003`):**
   - First schedule `cancel_order(venue_order_id)` (`DELETE /1.0/orders/{id}`) for any tracked active order whose slot $k$ is no longer in the desired top-2 set for its side (freeing reserved balance and open-order budget before new placements).
   - **Mandatory `404` Cancel Verification (`AUD-002`):** Whenever `DELETE /1.0/orders/{id}` returns `HTTP 404` (converted to `CancelAccepted { from_404: true }` or equivalent flag) on **either** `Canceling` **or** `CancelingForRepost`, `OrderReconciler` MUST NOT silently clear the slot to `Idle`. It MUST emit `QueryOrder(venue_order_id)` + `QueryBalances` (transitioning to `PendingReconcile` / awaiting verification) so any fill that raced ahead of the `DELETE` is captured as a `ConfirmedFill` (if full) or reflected in updated balances before the slot returns to `Idle`.
   - **Strict Identity Matching in `OrderFound` (`AUD-003`):** `ShadowBook` processing `VenueEvent::OrderFound` MUST match the target slot exclusively by exact identity `(snapshot.venue_order_id == tracked_vid) || (snapshot.client_order_id == tracked_cid)`. It MUST NEVER resolve or overwrite a slot by slot index `(*slot)` alone when the slot holds a different `venue_order_id` or `client_order_id`.
   - **Periodic Orphan Purge:** During periodic `QueryActiveOrders` (`5 s`), any active order on `pair.symbol_dash()` whose `venue_order_id` and `client_order_id` are untracked in `ShadowBook` (and outside the `VISIBILITY_GRACE_MS = 1_500 ms` window of any recently mutated order) is scheduled for `CancelOrder`.
3. **In-Place Replace (`PUT`):** When §1 triggers a non-stale replacement on `RestingActive` (`filled_base == 0`), issue `replace_order(venue_order_id, ReplaceOrder { client_order_id: ClientOrderId::new(), size: Some(Size::BaseSize(q)), price: Some(p), ..Default::default() })`.
4. **New Placement (`POST`) & Side-Serialized Quota:** `ShadowOrderState::is_occupying_slot()` returns `true` for `PendingVisibility`, `RestingActive`, `Canceling`, `CancelingForRepost`, and `PendingReconcile`; all non-`Idle` states count toward both the `2` orders/side cap and `MAX_STRATEGY_ACTIVE_ORDERS = 4`. No `PlaceLimit` is emitted on a side while any `CancelingForRepost` on that side has not confirmed closure. Only `Idle` desired slots (with account active orders `< MAX_TOTAL_ACTIVE_ORDERS = 296`) issue `place_order` on `pair.symbol_dash()` (`REQ-VEN-001`) with a fresh `ClientOrderId::new()`. Never reuse a `ClientOrderId` across any two `POST` or `PUT` calls.

#### `REQ-EXEC-002` — Per-Endpoint-Family `9 req/s` Pacer, `HTTP 429`/`Transient` Mutation Recovery & Decoupled Backoffs
Partition REST calls into endpoint families (`MarketData`, `OrdersRead`, `OrdersMutate`, `AccountRead`). Maintain per-family logical monotonic timestamps `next_allowed_at` and strictly decoupled per-family retry backoff counters (`AUD-011`):
1. Normal calls enforce `9 req/s` (`112 ms` minimum spacing) per family; if a family's pacer slot is not yet ready, defer pending order mutations to the next tick while continuing book ingestion. Emergency `shutdown_kill_switch` fallback `CancelOrder` loops MUST also honor `CLIENT_MIN_INTERVAL_MS = 112 ms` pacing (`AUD-012`).
2. On `ErrorKind::RateLimited` (`HTTP 429`), advance `next_allowed_at[family] = now_post_await + retry_after_ms.unwrap_or(250)` without sleeping on the core event-loop thread.
3. **Deterministic `OrdersMutate` Recovery on `429` / `Transient` (`AUD-005`, `AUD-012`):** `ShadowBook` MUST NEVER silently ignore `RateLimited429` or `Transient` (`HTTP 408`, `500`, `505+`) outcomes for `OrdersMutate`:
   - **`CancelOrder` (`Canceling` / `CancelingForRepost`) on `429` / `Transient`:** MUST NOT leave the slot deadlocked; revert to a retryable cancel state (or restore `RestingActive` / re-queue `CancelOrder` once `FamilyPacer` backoff expires).
   - **`PlaceLimit` on `429`:** Order was rejected before execution; immediately return the slot to `Idle` after updating `FamilyPacer`.
   - **`PlaceLimit` on `Transient` (`408`/`500`):** Execution on the matching engine is uncertain; transition to `PendingReconcile(client_order_id)` (NEVER `PlaceRejected` -> `Idle`) to avoid duplicate live orders (`AUD-012`).
   - **`ReplaceLimit` on `429` / `Transient`:** Return to `RestingActive` on `429`, or `PendingReconcile(client_order_id)` on `Transient` (`408`/`500`).
4. **Decoupled Backoffs (`AUD-011`):** An `OrdersMutate` `429`/`Transient` MUST NOT increment `MarketData` or `OrdersRead` retry backoff, and an `OrdersMutate` success MUST NOT reset `OrdersRead` / `MarketData` retry backoff.

#### `REQ-EXEC-003` — `PUT` New-ID Tracking & Non-Blocking `HTTP 422` Cancel-and-Reevaluate
1. When `replace_order` returns `Ok(receipt)`, the reconciler MUST atomically overwrite the slot's tracked `venue_order_id` with `receipt.data.venue_order_id`, overwrite `client_order_id` with the replacement `ClientCid`, and reset `mutated_at = now_post_await`.
2. When `replace_order` returns `HTTP 422` (`ErrorKind::OrderRejected`, triggered by partial fills or `POST_ONLY` book movement), the reconciler MUST NOT retry `PUT` or block: it transitions the order to `CancelingForRepost`, schedules `cancel_order(old_venue_order_id)`, reconciles any partial or full fill quantity via `order(old_venue_order_id)` / `balances`, updates the grid state machine only on confirmed fills, and re-evaluates desired quotes on the subsequent tick.

#### `REQ-EXEC-004` — Realistic Post-`await` Visibility & Reconcile Grace Windows
All `TsMs` timestamps stamped onto `VenueEvent`s MUST be sampled from the clock **strictly post-`await`** (after the async REST response completes, never from a pre-tick snapshot) (`AUD-011`). Furthermore, re-evaluating pending fills without a fresh book tick MUST NOT push stale `last_book_tick` spreads into `DeadbandWindow` (`AUD-011`).
1. **Post-Mutation Visibility Grace (`VISIBILITY_GRACE_MS = 1_500 ms` `[HYPOTHESE]`):** Maintain `mutated_at: TsMs` on every order placed via `POST` or replaced via `PUT`. Within `1_500 ms` of `mutated_at`, an `HTTP 404` (`err.is_not_found()`) from `GET /1.0/orders/{venue_order_id}` or temporary absence of `venue_order_id` from `GET /1.0/orders/active` MUST NOT be treated as a cancel or fill; the order remains in `PendingVisibility` until observed in `active_orders`/`order` or `now_post_await - mutated_at >= 1_500 ms`.
2. **Post-Entry Reconcile Grace (`PENDING_RECONCILE_GRACE_MS = 2_000 ms` `[HYPOTHESE]`):** Upon transitioning into `PendingReconcile` (`AUD-007`), set `reconcile_since = now_post_await` (do NOT reuse an earlier `mutated_at`). Absence from both `active_orders` and `historical_orders` MUST NOT clear the slot to `Idle` until `now_post_await - reconcile_since >= 2_000 ms`.

#### `REQ-EXEC-005` — `AmbiguousExecution` Deduplication & `Fatal` Kill-Switch
1. **Ambiguous Mutation Recovery:** Whenever `place_order`, `replace_order`, or `cancel_order` returns an error with `err.is_ambiguous_execution() == true` (`HTTP 502..=504`, mid-flight timeout, or `Error::JsonDeserialize`), or `place_order`/`replace_order` returns `ErrorKind::Transient` (`HTTP 408`, `500`), the slot MUST enter `PendingReconcile(client_order_id)` with `reconcile_since = now_post_await` and MUST NOT issue any duplicate `POST` or `PUT` until `active_orders` and `historical_orders` have been queried by `client_order_id` (respecting `PENDING_RECONCILE_GRACE_MS = 2_000 ms` `[HYPOTHESE]`) to determine whether the mutation landed.
2. **Fatal Shutdown:** Whenever any `revx_client` call returns `err.classify() == ErrorKind::Fatal` (`HTTP 3xx`, `401`, `403`, `405`, `410`, invalid signing key, or clock error), the runner MUST immediately cease new placements/replacements, execute best-effort `client.cancel_all_orders()` (with `112 ms`-paced per-order fallback), log a structured critical alert, and exit cleanly with a non-zero exit code.

---

## 7. Domain 5: Evaluation & Acceptance Benchmark (`REQ-EVAL-*`)

### `REQ-EVAL-001` — Strict BBO Cross-Through Fill Model (`StrictCross`)
Offline historical replay on `market_data/` MUST evaluate resting passive orders under strict top-of-book cross-through (`StrictCross`) with zero queue-position optimism:
1. **Next-Tick Activation:** Any order newly placed or price/size-replaced during tick $t$ becomes eligible to match starting at tick $t + 1$ (zero same-tick lookahead).
2. **Strict Inequality Fill Trigger:**
   - A resting `Buy` order at limit price $p_{\text{order}}$ fills completely on tick $t$ **if and only if**:
     $$A_t < p_{\text{order}}.$$
   - A resting `Sell` order at limit price $p_{\text{order}}$ fills completely on tick $t$ **if and only if**:
     $$B_t > p_{\text{order}}.$$
   - Touch events ($A_t = p_{\text{order}}$ for `Buy` or $B_t = p_{\text{order}}$ for `Sell`) MUST NOT fill.
3. **Maker Fill Pricing:** Every triggered `StrictCross` fill executes at the resting maker order's own quantized limit price $p_{\text{order}}$ (`0%` fee, settled via `REQ-VEN-004` against `pair_rules.quote_settle_step`). When both resting orders on the same side are crossed simultaneously on a jump tick, process them in price priority order (`Buy` highest $p_{\text{order}}$ first; `Sell` lowest $p_{\text{order}}$ first).

### `REQ-EVAL-002` — Fee-Free 50/50 Static Buy-and-Hold Benchmark
Over any contiguous replay window $[t_0, t_{\text{end}}]$ with initial valid mid $P_0 = (B_0 + A_0)/2$ and initial strategy quote equity $c_0 = Q_0^{\text{quote}} + Q_0^{\text{base}} \cdot P_0 > 0$ (default canonical benchmark starting allocation: 50/50 inventory $Q_0^{\text{quote}} = 0.5 c_0$, $Q_0^{\text{base}} = 0.5 c_0 / P_0$ in the natural capital regime $c_0 > 20\,100 \cdot \text{pair\_rules.min\_quote\_size}$, plus asymmetric startup stress tests at $f_{\text{base}} \in \{0.0, 0.25, 0.75, 1.0\}$), the benchmark holds static fee-free balances:
$$Q_{\text{bench}}^{\text{quote}} = \frac{1}{2}c_0, \qquad Q_{\text{bench}}^{\text{base}} = \frac{c_0}{2 P_0},$$
with instantaneous mark-to-mid quote equity at every valid tick $t \in [t_0, t_{\text{end}}]$:
$$V_t^{\text{bench}} = Q_{\text{bench}}^{\text{quote}} + Q_{\text{bench}}^{\text{base}} \cdot P_t = c_0 \cdot \left(\frac{1}{2} + \frac{P_t}{2 P_0}\right).$$

### `REQ-EVAL-003` — Primary Acceptance Metrics & Invariant Audit Report
Let strategy mark-to-mid quote equity at every valid tick $t$ be $V_t^{\text{strat}} = Q_{t,\text{total}}^{\text{quote}} + Q_{t,\text{total}}^{\text{base}} \cdot P_t$ (with $V_{t_0}^{\text{strat}} = c_0$):
1. **Primary Metric 1 — Excess Return ($R_{\text{excess}}$):**
   $$R_{\text{strat}} = \frac{V_{t_{\text{end}}}^{\text{strat}} - c_0}{c_0}, \qquad R_{\text{bench}} = \frac{V_{t_{\text{end}}}^{\text{bench}} - c_0}{c_0}, \qquad R_{\text{excess}} = R_{\text{strat}} - R_{\text{bench}}.$$
2. **Primary Metric 2 — Relative Maximum Drawdown ($\Delta\text{MDD}$ & $\text{MDD}_{\text{ratio}}$):**
   For $X \in \{\text{strat}, \text{bench}\}$, define running peak $H_t^X = \max_{t_0 \le \tau \le t} V_\tau^X$ and maximum fractional drawdown:
   $$\text{MDD}_X = \max_{t_0 \le t \le t_{\text{end}}} \left(\frac{H_t^X - V_t^X}{H_t^X}\right) \in [0, 1].$$
   Report absolute values $(\text{MDD}_{\text{strat}}, \text{MDD}_{\text{bench}})$, relative difference $\Delta\text{MDD} = \text{MDD}_{\text{strat}} - \text{MDD}_{\text{bench}}$, and ratio $\text{MDD}_{\text{ratio}} = \text{MDD}_{\text{strat}} / \max(\text{MDD}_{\text{bench}}, 10^{-12})$.
3. **Mandatory Replay Invariant Assertions:** Every replay run MUST assert across 100% of processed ticks that:
   - `{bar_num}` is an exact permutation of `1..=200` summing to `20_100`,
   - Active orders per side never exceed `2` (`<= 4` total),
   - `free_quote >= 0` and `free_base >= 0` (zero overdrafts under `CEIL` buy / `FLOOR` sell `pair_rules.quote_settle_step` settlement),
   - Every resting `Buy` price at placement satisfies $p_{\text{buy}} < A_t$ and every resting `Sell` price satisfies $p_{\text{sell}} > B_t$.

---

## 8. Failure Mode & Edge-Case Handling Matrix

| Failure / Edge Condition | Detection Trigger | Mandatory Deterministic System Action | Governing `REQ-*` |
| :--- | :--- | :--- | :--- |
| Missing `TARGET_BASE_CURRENCY` or `TARGET_FIAT_CURRENCY` | Absent from both process env and `.env` file | Reject configuration deterministically with `Err(ConfigError::MissingEnvVar(...))`. | `REQ-CFG-005` |
| Invalid currency code or identical pair currencies | Empty, non-ASCII-uppercase-alphanumeric, length outside `2..=16`, or `base == quote` | Reject configuration deterministically with `Err(ConfigError::InvalidTradingPair(...))`. | `REQ-CFG-005` |
| Malformed `.env` line | Non-empty, non-`#`-comment line missing `'='` (or empty key) | Reject configuration deterministically with `Err(ConfigError::MalformedDotEnv { line })`. | `REQ-CFG-005` |
| Non-positive `PairRules` or inactive/missing live pair | Any step or minimum `<= 0`, or pair missing / `status != "active"` in `client.pairs()` | Reject via `Err(MoneyError::InvalidPairRules(...))` / `LiveAdapterError::InvalidPairMetadata` (`Fatal` startup abort). | `REQ-VEN-002` |
| Replay dataset symbol mismatch | `MANIFEST.json` entry or JSONL `symbol != pair.symbol_dash()` | Abort replay deterministically with `Err(SimError::SymbolMismatch { expected, actual })`. | `REQ-SIM-002` |
| Degenerate or one-sided book tick | `bids.is_empty()`, `asks.is_empty()`, $B_t \le 0$, $A_t \le B_t$, or `!is_finite()` | Skip tick as pure no-op; retain $(M_{t-1}, \delta_{t-1}, \text{shift}_{t-1})$; emit zero order mutations. | `REQ-STR-001` |
| Non-monotonic or duplicate timestamp | $\Delta t_{\text{ms}} = t_{\text{ms}} - t_{\text{max}} \le 0$ | Force $\alpha = 0$ ($M_t = M_{t-1}$); do not push/evict 60s deadband queue ($\delta_t = \delta_{t-1}$). | `REQ-STR-001`, `REQ-STR-002` |
| First tick / $>60\text{ s}$ data gap on deadband | Empty `VecDeque` at $t_0$ or all prior entries evicted ($\tau \le t - 60\text{ s}$) | Evict expired entries before pushing $(t, \ln(A_t/B_t))$, guaranteeing $\ge 1$ entry ($\delta_t = \ln(A_t/B_t)$) and zero division-by-zero. | `REQ-STR-002` |
| Extreme startup inventory ($f_{\text{base}} = 0.0$ or $1.0$) | $Q_0^{\text{base}} = 0$ ($S_{\text{sell}}^* = 0$) or $Q_0^{\text{quote}} = 0$ ($S_{\text{sell}}^* = 20\,100$) | Select $K_{\text{sell}} = 0$ or $K_{\text{sell}} = 200$ cleanly via boundary branch (`REQ-STR-006`) with canonical distance ranks `1..=200` and zero panics. | `REQ-STR-005`, `REQ-STR-006` |
| Sub-natural equity ($c_t \le 20\,100 \cdot s_{\min}$) or depleted side balance | $n \cdot c_t / 20\,100 < \operatorname{ceil\_step}(1.05 \cdot \text{min\_quote\_size})$ or remaining free quote/base insufficient | Clamp target $s_n$ floor to $\operatorname{ceil\_step}_{\Delta_q}(1.05 \cdot \text{pair\_rules.min\_quote\_size})$ `[HYPOTHESE]`; cap buy settle-budget / sell base to remaining free balance; if resulting order violates `min_quote_size` or `min_base_size`, mark bar ineligible with zero redistribution. | `REQ-CFG-005`, `REQ-VEN-004`, `REQ-STR-008` |
| Non-contiguous grid or `pending_rearm` side stall | $\exists\, k_b > k_s$ OR non-empty side stalled $> 150\text{ bps}$ behind mid $P_t$ | Apply per-side ordinal bounds strictly outside $[B_t, A_t]$ and $\frac{1}{2}\delta_t$ (`AUD-008`); override `pending_rearm` skip suppression / `last_fill_price` beyond `150 bps` (`AUD-001`). | `REQ-STR-004`, `REQ-STR-009`, `REQ-STR-010` |
| `PUT` replace rejected (`HTTP 422`) | Partial fill on resting order or `POST_ONLY` cross (`ErrorKind::OrderRejected`) | Non-blocking fallback: issue `DELETE /1.0/orders/{id}`, reconcile executed fill delta (including `404` `QueryOrder` + `QueryBalances`), and re-evaluate desired quotes on next tick without stalling loop. | `REQ-VEN-007`, `REQ-EXEC-003` |
| `DELETE` returns `HTTP 404` on `Canceling` / `CancelingForRepost` | Order already filled/closed before cancel arrived | Emit mandatory `QueryOrder(venue_order_id)` + `QueryBalances` before freeing slot to `Idle`; capture full/partial fills (`AUD-002`). | `REQ-EXEC-001`, `REQ-EXEC-003` |
| Stale `OrderFound` snapshot on reused slot | `OrderFound` IDs do not match `slots[k]` tracked `vid`/`cid` | Match strictly by `(venue_order_id \| client_order_id)`; ignore stale index-only matches without clobbering active slot (`AUD-003`). | `REQ-EXEC-001`, `REQ-EXEC-005` |
| Venue rate limit (`HTTP 429`) or `Transient` (`408`/`500`) on `OrdersMutate` | `RateLimited` or `Transient` during `POST`/`PUT`/`DELETE` | Advance per-family `next_allowed_at` on post-`await` clock; retry `CancelOrder`, return `POST` `429` to `Idle`, move uncertain `POST`/`PUT` `Transient` to `PendingReconcile` (`AUD-005`, `AUD-012`). | `REQ-VEN-006`, `REQ-EXEC-002`, `REQ-EXEC-005` |
| `GET /orders/{id}` `404` post-placement | `err.is_not_found()` within `1_500 ms` (post-`await`) of `POST` or `PUT` receipt | Retain order in `PendingVisibility` grace state until `1_500 ms` elapses before transitioning to `PendingReconcile` (`2_000 ms` grace) (`AUD-007`, `AUD-011`). | `REQ-VEN-007`, `REQ-EXEC-004` |
| Mid-flight timeout / `502..=504` on mutation | `err.is_ambiguous_execution() == true` | Transition slot to `PendingReconcile(client_order_id)` with `reconcile_since = now_post_await`; query `active_orders` + `historical_orders` by `client_order_id` (`2_000 ms` grace) before any retry. | `REQ-EXEC-005` |
| Auth / clock / key failure (`401`/`403`/`3xx`) | `err.classify() == ErrorKind::Fatal` | Halt quoting immediately, invoke best-effort `cancel_all_orders()` (with `112 ms`-paced fallback), emit critical log, and terminate process non-zero. | `REQ-EXEC-005` |

---

## 9. Domain 6: Traceability Matrix & V-Cycle Verification Map

Every requirement in `SPEC.md` maps to concrete Dual Sans-I/O modules, verification methods (`unit`, `property`, `replay`, `integration`), and V-Cycle milestones:
- **Phase 2:** Pair-agnostic Dual Sans-I/O architecture & compile-checked type skeleton (`src/domain/`, `src/config.rs`, `src/core/`, `src/reconciler/`, `src/sim/`, `src/live/`, `src/main.rs`).
- **Phase 3:** Pure-`std` math/grid implementation, offline `StrictCross` replay simulator, and 50/50 benchmark evaluation on `titan`.
- **Phase 4:** Non-blocking live Revolut X execution runner & `wiremock` fault-injection suite.

| Requirement ID | Summary | Module Ownership | Verification Method | V-Cycle Milestone |
| :--- | :--- | :--- | :--- | :--- |
| `REQ-CFG-001` | `ACTIVE_ORDERS_PER_SIDE = 2` (`<= 4` total) | `src/config.rs`, `src/domain/types.rs` | `unit`, `property`, `replay` | Phase 2–3 |
| `REQ-CFG-002` | `NB_BARS = 200`, $W = 1\%$, $\Delta = 10^{-4}$, $\alpha = 0.25$ ($\Delta_{\text{eff}}$), $T_{200} = 20\,100$ | `src/config.rs`, `src/domain/types.rs`, `src/core/grid.rs` | `unit`, `property` | Phase 2–3 |
| `REQ-CFG-003` | `EMA_HORIZON_SECS = 86_400` (24h EMA) | `src/config.rs`, `src/core/anchor.rs` | `unit` | Phase 2–3 |
| `REQ-CFG-004` | `DEADBAND_WINDOW_SECS = 60` (60s log-spread mean) | `src/config.rs`, `src/core/deadband.rs` | `unit`, `property` | Phase 2–3 |
| `REQ-CFG-005` | `TradingPair` env/`.env` resolution & `1.05 * min_quote_size` safety floor | `src/config.rs`, `src/domain/money.rs`, `src/main.rs` | `unit`, `property` | Phase 2–3 |
| `REQ-CFG-006` | Zero-bloat, pair-agnostic pure-`std` core, `riscv64gc` compliance | `src/config.rs`, `src/main.rs` | `unit`, `integration` | Phase 2–4 |
| `REQ-VEN-001` | `pair.symbol_dash()` `0%` maker `POST_ONLY` `Gtc` limit order format | `src/domain/types.rs`, `src/live/adapter.rs` | `unit`, `integration` | Phase 2 & Phase 4 |
| `REQ-VEN-002` | `PairRules::try_new` (`> 0` steps/mins) & live `client.pairs()` active check | `src/domain/money.rs`, `src/live/adapter.rs` | `unit`, `integration` | Phase 2–4 |
| `REQ-VEN-003` | Exact `FixedDecimal` (`u128`) formatting (`Price`, `BaseQty`, `QuoteAmount`) | `src/domain/money.rs` | `unit`, `property` | Phase 2–3 |
| `REQ-VEN-004` | Buy `CEIL` / Sell `FLOOR` `quote_settle_step` settlement & buy downward alignment | `src/domain/money.rs`, `src/core/grid.rs`, `src/sim/exchange.rs` | `unit`, `property`, `replay` | Phase 3 |
| `REQ-VEN-005` | Account 300 open-order cap (`MAX_TOTAL_ACTIVE_ORDERS = 296`) | `src/config.rs`, `src/reconciler/{shadow,diff}.rs` | `unit`, `integration` | Phase 4 |
| `REQ-VEN-006` | `~10 req/s` venue limit, `9 req/s` pacer, ms `Retry-After` | `src/config.rs`, `src/reconciler/pacing.rs` | `unit`, `integration` | Phase 4 |
| `REQ-VEN-007` | `PUT` new `venue_order_id`, `422` partial-fill reject, `1_500 ms` lag | `src/domain/types.rs`, `src/reconciler/shadow.rs`, `src/live/adapter.rs` | `integration` | Phase 4 |
| `REQ-STR-001` | Book tick validation & degenerate / $\Delta t \le 0$ guards | `src/domain/types.rs`, `src/core/{deadband,anchor,engine}.rs` | `unit`, `property` | Phase 3 |
| `REQ-STR-002` | 60s `VecDeque` log-spread deadband $\delta_t$ & $\delta_0$ bootstrap | `src/core/deadband.rs` | `unit`, `property` | Phase 3 |
| `REQ-STR-003` | Deadband-frozen 24h continuous-time EMA $M_t$ | `src/core/anchor.rs` | `unit`, `property` | Phase 3 |
| `REQ-STR-004` | Adaptive 200-slot log-grid, $\kappa$ inventory skew, non-contiguous ordinal bounds, bijection | `src/domain/types.rs`, `src/core/grid.rs` | `unit`, `property`, `replay` | Phase 2–3 |
| `REQ-STR-005` | Startup split sweep $K_{\text{sell}} \in \{0..=200\}$ & integer distance ranks | `src/core/startup.rs` | `unit`, `property` | Phase 3 |
| `REQ-STR-006` | Exact Lagrangian Rearrangement-Inequality $L_2$ permutation solver | `src/core/startup.rs` | `unit`, `property` | Phase 3 |
| `REQ-STR-007` | Lexicographic startup split selection (`0.20` shift weight) | `src/config.rs`, `src/core/startup.rs` | `unit`, `property` | Phase 3 |
| `REQ-STR-008` | Triangular sizing, `1.05` floor, periodic weight sync, top-2 selection | `src/core/grid.rs`, `src/domain/types.rs` | `unit`, `property`, `replay` | Phase 3 |
| `REQ-STR-009` | Same-slot fill flip, $\frac{1}{2}\delta_t$ + BBO + `150 bps`-bounded `last_fill_price` rearm, pool re-sort | `src/core/grid.rs`, `src/domain/types.rs` | `unit`, `property`, `replay` | Phase 3 |
| `REQ-STR-010` | Deadlock-free skipped-order grid shift ($\pm 1\text{ bp}$, `150 bps` escape, non-contiguous guard) | `src/config.rs`, `src/core/grid.rs`, `src/domain/types.rs` | `unit`, `property`, `replay` | Phase 3 |
| `REQ-SIM-001` | Shared pure `StrategyEngine` + realistic reconciler-in-the-loop sim mode | `src/core/engine.rs`, `src/sim/mod.rs`, `src/live/runner.rs` | `unit`, `integration` | Phase 3–4 |
| `REQ-SIM-002` | `market_data_v1` `MANIFEST.json` SHA-256, `SymbolMismatch` & raw decimal loader | `src/sim/{mod,reader}.rs` | `unit`, `replay` | Phase 3 |
| `REQ-SIM-003` | Deterministic `FixedDecimal` virtual ledger (`x86_64` & `riscv64`) | `src/sim/{mod,exchange}.rs` | `unit`, `replay` | Phase 3 |
| `REQ-EXEC-001` | Non-blocking diff (`PUT` ticks/bps hysteresis + `2_000 ms` dwell), `404` cancel verify, strict `OrderFound` ID match | `src/reconciler/{mod,diff,shadow}.rs`, `src/domain/types.rs` | `unit`, `integration` | Phase 4 |
| `REQ-EXEC-002` | Per-family `9 req/s` pacer, decoupled backoffs, `OrdersMutate` `429`/`Transient` recovery | `src/reconciler/{pacing,shadow}.rs`, `src/config.rs` | `unit`, `integration` | Phase 4 |
| `REQ-EXEC-003` | `PUT` ID swap & non-blocking `HTTP 422` `DELETE` (`404` fill verify) + re-evaluate | `src/reconciler/{mod,shadow}.rs` | `integration` | Phase 4 |
| `REQ-EXEC-004` | Post-`await` `1_500 ms` `PendingVisibility` & `2_000 ms` `PendingReconcile` grace windows | `src/config.rs`, `src/reconciler/shadow.rs`, `src/live/runner.rs` | `unit`, `integration` | Phase 4 |
| `REQ-EXEC-005` | `AmbiguousExecution` / `Transient` `ClientCid` lookup & paced `Fatal` kill-switch | `src/reconciler/{mod,shadow}.rs`, `src/live/runner.rs` | `integration` | Phase 4 |
| `REQ-EVAL-001` | `StrictCross` BBO fill rule ($A_t < p_{\text{buy}}$, $B_t > p_{\text{sell}}$) | `src/sim/exchange.rs` | `unit`, `replay` | Phase 3 |
| `REQ-EVAL-002` | Fee-free 50/50 static buy-and-hold benchmark | `src/sim/metrics.rs` | `unit`, `replay` | Phase 3 |
| `REQ-EVAL-003` | Excess return, relative max drawdown & 100%-tick invariant audit | `src/sim/metrics.rs` | `replay` | Phase 3 |

---

## 10. Frozen-Interface Alignment Notes

1. **Untyped `execution_instructions` & `PlaceOrder::limit` Helper in `crates/revx-client`:**
   `revx_client::PlaceOrder::limit(...)` initializes `time_in_force: None` and `execution_instructions: None`. `src/live/adapter.rs` constructs `OrderConfig::Limit(LimitOrder { size, price, time_in_force: Some(TimeInForce::Gtc), execution_instructions: Some(vec!["POST_ONLY".to_string()]) })` explicitly on `pair.symbol_dash()` (`REQ-VEN-001`).
2. **Coarse `HTTP 422` Classification in `revx_client::Error`:**
   `revx_client::Error::classify()` classifies `HTTP 400 | 404 | 409 | 422` as `ErrorKind::OrderRejected`. Phase 4 (`REQ-EXEC-003`) handles all `HTTP 422` rejections on `replace_order` uniformly via non-blocking `cancel_order` + fill reconciliation + next-tick re-evaluation without altering `revx-client`.
3. **Non-Blocking Pacing vs Reference `sleep` Examples in `docs/revx-client.md`:**
   Phase 4 obeys all eight Golden Rules in `docs/revx-client.md` §1 while replacing inline sleeps with logical per-family `TsMs` deadlines (`REQ-EXEC-002`) and non-blocking post-`await` `1_500 ms` `PendingVisibility` / `2_000 ms` `PendingReconcile` windows (`REQ-EXEC-004`).
4. **JSON Numeric Tokens, Multi-Hour Gaps & Symbol Verification in `market_data_v1`:**
   Phase 3 (`REQ-SIM-002`) verifies `symbol == pair.symbol_dash()` (`SimError::SymbolMismatch` on mismatch), parses raw JSON numeric tokens directly into `Price` without `f64` round-tripping, and evicts expired 60s `VecDeque` samples before pushing the current tick (`REQ-STR-002`).
