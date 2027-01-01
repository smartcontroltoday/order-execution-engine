use chrono::{DateTime, Utc};
use execution_gateway::{
    ClientOrderId, NewOrder, OrderKind, Side, Symbol, TimeInForce, VenueOrderId,
};
use rust_decimal::Decimal;
use thiserror::Error;

use crate::state::OrderStatus;

/// A request id is empty or too long.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("a request id must have 1 to 128 bytes, got {0}")]
pub struct InvalidRequestId(usize);

/// The caller's idempotency key: submitting the same id twice creates one order,
/// also across a restart.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RequestId(String);

impl RequestId {
    /// Validates and wraps the value.
    ///
    /// # Errors
    /// If the value is empty or longer than 128 bytes.
    pub fn new(value: impl Into<String>) -> Result<Self, InvalidRequestId> {
        let value = value.into();
        if (1..=128).contains(&value.len()) {
            Ok(Self(value))
        } else {
            Err(InvalidRequestId(value.len()))
        }
    }

    /// The wrapped value.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for RequestId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// What the caller wants to trade.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrderRequest {
    /// Idempotency key.
    pub request_id: RequestId,
    /// Instrument.
    pub symbol: Symbol,
    /// Direction.
    pub side: Side,
    /// Market or limit.
    pub kind: OrderKind,
    /// Positive quantity.
    pub quantity: Decimal,
    /// How long the order stays live.
    pub time_in_force: TimeInForce,
}

/// One attempt to execute an [`OrderRequest`] at the venue.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Order {
    /// Unique id of this attempt.
    pub client_order_id: ClientOrderId,
    /// The request this attempt belongs to.
    pub request: OrderRequest,
    /// 0 for the first attempt; a resend after proof of non-execution counts up.
    pub attempt: u32,
    /// Current state.
    pub status: OrderStatus,
    /// Sum of the booked fills.
    pub filled: Decimal,
    /// Cumulative quantity the venue claims; larger than `filled` while fills are missing.
    pub venue_filled: Decimal,
    /// The venue's id, once known.
    pub venue_order_id: Option<VenueOrderId>,
    /// Whether the venue ever confirmed that it has this order.
    pub acknowledged: bool,
    /// The caller (or the kill switch) wants this order canceled.
    pub cancel_requested: bool,
    /// Set while the engine cannot find out the truth and has escalated.
    pub halted: Option<String>,
    /// Why the order ended, if known.
    pub reason: Option<String>,
    /// When the attempt was created (local clock).
    pub created_at: DateTime<Utc>,
    /// The venue must refuse the order after this instant (venue clock).
    pub accept_before: DateTime<Utc>,
}

impl Order {
    /// Quantity that can still execute, as far as the engine can exclude it.
    #[must_use]
    pub fn open_quantity(&self) -> Decimal {
        if self.status.is_terminal() {
            // Fills the venue has reported but that are not booked yet.
            (self.venue_filled - self.filled).max(Decimal::ZERO)
        } else {
            self.request.quantity - self.filled
        }
    }

    /// Whether every fill the venue claims has been booked.
    #[must_use]
    pub fn is_settled(&self) -> bool {
        self.filled >= self.venue_filled
    }

    /// Final state and nothing left to fetch.
    #[must_use]
    pub fn is_done(&self) -> bool {
        self.status.is_terminal() && self.is_settled()
    }

    pub(crate) fn to_new_order(&self) -> NewOrder {
        NewOrder {
            client_order_id: self.client_order_id.clone(),
            symbol: self.request.symbol.clone(),
            side: self.request.side,
            kind: self.request.kind,
            quantity: self.request.quantity,
            time_in_force: self.request.time_in_force,
            accept_before: self.accept_before,
        }
    }
}
