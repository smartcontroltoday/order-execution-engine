use std::future::Future;

use chrono::{DateTime, Utc};
use execution_gateway::Fill;
use thiserror::Error;

use crate::order::Order;

/// The journal could not be read or written.
#[derive(Debug, Error)]
pub enum JournalError {
    /// Another process uses the journal. Two engines on one journal could
    /// place the same order twice.
    #[error("the journal is in use by another process")]
    Locked,
    /// The content contradicts itself or cannot be decoded.
    #[error("the journal is corrupt: {0}")]
    Corrupt(String),
    /// The database failed.
    #[error("journal storage failed: {0}")]
    Storage(#[source] Box<dyn std::error::Error + Send + Sync>),
}

/// A venue message that breaks the contract and was therefore not booked.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Anomaly {
    /// What is wrong.
    pub description: String,
    /// The offending fill, if it was one.
    pub fill: Option<Fill>,
}

/// One atomic step of the engine. Everything in it becomes durable together or not at all.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JournalTx {
    /// Time of the step.
    pub at: DateTime<Utc>,
    /// Orders that did not exist before. Fails if an id was ever used.
    pub created: Vec<Order>,
    /// New versions of existing orders.
    pub updated: Vec<Order>,
    /// A new fill. Fails if `(symbol, trade_id)` exists.
    pub fill: Option<Fill>,
    /// A quarantined venue message.
    pub anomaly: Option<Anomaly>,
    /// `Some(Some(reason))` trips the kill switch, `Some(None)` resets it.
    pub kill_switch: Option<Option<String>>,
}

impl JournalTx {
    pub(crate) fn new(at: DateTime<Utc>) -> Self {
        Self {
            at,
            created: Vec::new(),
            updated: Vec::new(),
            fill: None,
            anomaly: None,
            kill_switch: None,
        }
    }

    pub(crate) fn update(at: DateTime<Utc>, order: Order) -> Self {
        Self { updated: vec![order], ..Self::new(at) }
    }
}

/// Everything needed to rebuild the engine's memory.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct JournalState {
    /// All orders; `filled` is zero here and recomputed from `fills`.
    pub orders: Vec<Order>,
    /// All fills in booking order.
    pub fills: Vec<Fill>,
    /// The reason, if the kill switch is on.
    pub kill_switch: Option<String>,
}

/// Durable storage of the engine. The engine awaits every commit before it acts on it.
pub trait Journal: Send + 'static {
    /// Reads the complete state at startup.
    fn load(&mut self) -> impl Future<Output = Result<JournalState, JournalError>> + Send;

    /// Makes one step durable, atomically.
    fn commit(&mut self, tx: &JournalTx) -> impl Future<Output = Result<(), JournalError>> + Send;
}
