//! Non-blocking live orchestration shell driving `StrategyEngine` + `OrderReconciler` over `VenuePort`.
//!
//! Traceability:
//! - `REQ-SIM-001`: Invokes the exact shared `StrategyEngine` from `crate::core::engine`.
//! - `REQ-VEN-005..007`, `REQ-EXEC-001..005`: Startup open-order preflight (`< 296`), `9 req/s` paced
//!   command execution, `422` cancel-fallback, `429` per-family backoff, `600 ms` visibility grace,
//!   `AmbiguousExecution` deduplication, and `Fatal` `cancel_all_orders()` kill-switch.

use std::fmt;

use revx_client::ClientOrderId;

use crate::config::LiveRunConfig;
use crate::core::{EngineError, StrategyEngine};
use crate::domain::{BalanceSnapshot, ClientCid, TsMs};
use crate::live::adapter::{LiveAdapterError, VenuePort};
use crate::reconciler::{CidSource, OrderReconciler};

/// Production UUID v4 `ClientCid` generator backed by `revx_client::ClientOrderId::new()` (`REQ-EXEC-001`).
#[derive(Debug, Default, Clone, Copy)]
pub struct RandomV4CidSource;

impl CidSource for RandomV4CidSource {
    fn next_cid(&mut self) -> ClientCid {
        let uuid = ClientOrderId::new().0;
        ClientCid::stamp_random_v4(*uuid.as_bytes())
    }
}

/// Terminal errors surfaced when `LiveRunner` halts (`REQ-VEN-002`, `REQ-VEN-005`, `REQ-EXEC-005`).
#[derive(Debug)]
pub enum LiveRunError {
    /// Startup pair or client configuration failure (`REQ-VEN-002`).
    Adapter(LiveAdapterError),
    /// Strategy engine invariant or seed validation error (`REQ-SIM-001`).
    Engine(EngineError),
    /// Account active orders at startup already meet or exceed `MAX_TOTAL_ACTIVE_ORDERS = 296` (`REQ-VEN-005`).
    AccountOrderCapExceeded(usize),
    /// Fatal exchange/auth/clock failure triggered emergency `cancel_all_orders()` kill-switch (`REQ-EXEC-005`).
    FatalHalt(String),
}

impl fmt::Display for LiveRunError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Adapter(e) => write!(f, "live venue adapter error: {e}"),
            Self::Engine(e) => write!(f, "live strategy engine error: {e}"),
            Self::AccountOrderCapExceeded(n) => {
                write!(
                    f,
                    "account open orders ({n}) >= MAX_TOTAL_ACTIVE_ORDERS (296)"
                )
            }
            Self::FatalHalt(reason) => write!(f, "fatal venue error triggered halt: {reason}"),
        }
    }
}

impl std::error::Error for LiveRunError {}

impl From<LiveAdapterError> for LiveRunError {
    fn from(value: LiveAdapterError) -> Self {
        Self::Adapter(value)
    }
}

impl From<EngineError> for LiveRunError {
    fn from(value: EngineError) -> Self {
        Self::Engine(value)
    }
}

/// Imperative I/O driver coupling pure `StrategyEngine` and pure `OrderReconciler` to `P: VenuePort`
/// (`REQ-SIM-001`, `REQ-EXEC-001..005`).
pub struct LiveRunner<P: VenuePort, C: CidSource = RandomV4CidSource> {
    config: LiveRunConfig,
    port: P,
    cid_source: C,
    engine: Option<StrategyEngine>,
    reconciler: OrderReconciler,
    latest_balances: BalanceSnapshot,
}

impl<P: VenuePort, C: CidSource> LiveRunner<P, C> {
    /// Constructs a `LiveRunner` prior to `startup_preflight` (`REQ-SIM-001`, `REQ-EXEC-001..005`).
    pub fn new(config: LiveRunConfig, port: P, cid_source: C) -> Self {
        Self {
            config,
            port,
            cid_source,
            engine: None,
            reconciler: OrderReconciler::new(),
            latest_balances: BalanceSnapshot::default(),
        }
    }

    /// Validates `config.pair` `PairRules`, verifies account open orders `< 296`, loads initial balances,
    /// and initializes `StrategyEngine` (`REQ-VEN-002`, `REQ-VEN-005`, `REQ-SIM-001`).
    pub async fn startup_preflight(&mut self, now: TsMs) -> Result<(), LiveRunError> {
        let _ = (
            &self.config,
            &mut self.port,
            &mut self.engine,
            &mut self.reconciler,
            &mut self.latest_balances,
            now,
        );
        todo!("Phase 4: REQ-VEN-002, REQ-VEN-005, REQ-SIM-001")
    }

    /// Executes one non-blocking market-data + strategy + reconciliation cycle at timestamp `now`
    /// (`REQ-SIM-001`, `REQ-EXEC-001..005`).
    pub async fn tick_once(&mut self, now: TsMs) -> Result<(), LiveRunError> {
        let _ = (
            &mut self.port,
            &mut self.cid_source,
            &mut self.engine,
            &mut self.reconciler,
            now,
        );
        todo!("Phase 4: REQ-SIM-001, REQ-EXEC-001..005")
    }

    /// Issues best-effort `CancelAllOrders` emergency cleanup on fatal halt or operator shutdown (`REQ-EXEC-005`).
    pub async fn shutdown_kill_switch(&mut self, now: TsMs) {
        let _ = (&mut self.port, now);
        todo!("Phase 4: REQ-EXEC-005")
    }

    /// Read-only view of the runtime config.
    pub const fn config(&self) -> &LiveRunConfig {
        &self.config
    }

    /// Read-only view of the `OrderReconciler`.
    pub const fn reconciler(&self) -> &OrderReconciler {
        &self.reconciler
    }

    /// Read-only view of the `StrategyEngine`, once initialized by `startup_preflight`.
    pub const fn engine(&self) -> Option<&StrategyEngine> {
        self.engine.as_ref()
    }
}
