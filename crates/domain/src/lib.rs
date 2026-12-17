#![forbid(unsafe_code)]

//! Primitives exactes du domaine, règles d'instrument et contrat NDJSON (`REQ-DOM-001`, `REQ-DOM-011`).

pub mod decimal;
pub mod error;
pub mod pair;
pub mod record;
pub mod rules;
mod u256;

pub use decimal::{FixedDecimal, MAX_DECIMAL_SCALE, RoundingMode};
pub use error::DomainError;
pub use pair::TradingPair;
pub use record::{
    BookLevelRecord, ErrorCountSummary, FeedMetadata, HealthBalancesResult, HealthOrdersResult,
    ObservationRecord, RecordEnvelope, RecordPayload, SCHEMA_VERSION, ShutdownReason, TradeSide,
};
pub use rules::{PairRules, PairStatus};
