//! An order manager that keeps orders and position correct when the network and
//! the venue misbehave.
//!
//! One Tokio task (see [`Engine::start`]) owns all order state. Callers talk to it through
//! [`EngineHandle`]; the venue is reached through an
//! [`ExchangeGateway`](execution_gateway::ExchangeGateway). Every state change
//! is committed to a [`Journal`] before it takes effect.

mod actor;
mod book;
mod clock;
mod config;
mod handle;
mod ids;
mod journal;
mod order;
mod position;
mod risk;
mod sqlite;
mod state;

pub use clock::Clock;
pub use config::{ConfigError, EngineConfig, RiskLimits, SymbolLimits};
pub use handle::{
    CommandError, Engine, EngineError, EngineHandle, EngineUpdate, RecoveryReport, RunningEngine,
    Snapshot, StartError, SubmitError,
};
pub use ids::IdGenerator;
pub use journal::{Anomaly, Journal, JournalError, JournalState, JournalTx};
pub use order::{InvalidRequestId, Order, OrderRequest, RequestId};
pub use position::{Overflow, Position};
pub use risk::RiskRejection;
pub use sqlite::SqliteJournal;
pub use state::{ALLOWED_TRANSITIONS, OrderStatus, Trigger, next_status};
