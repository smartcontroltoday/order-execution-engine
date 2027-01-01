#![doc = include_str!("../README.md")]

mod error;
mod event;
mod types;

use std::future::Future;

use chrono::{DateTime, Utc};

pub use error::{CancelError, PlaceError, QueryError, SubscribeError};
pub use event::{EventStream, GatewayEvent, event_channel};
pub use types::{
    ClientOrderId, Fill, InvalidId, NewOrder, OrderKind, OrderReport, QueryOutcome, Side, Symbol,
    TimeInForce, TradeId, VenueOrderId, VenueOrderStatus,
};

/// A connection to one trading venue.
///
/// Read the checklist in the crate documentation before implementing this: the
/// error variants carry the information that prevents duplicate orders.
///
/// The methods return `impl Future + Send`; implementations can simply write
/// `async fn`.
pub trait ExchangeGateway: Send + Sync + 'static {
    /// Sends the order **at most once** and waits for the venue's answer.
    fn place(
        &self,
        order: NewOrder,
    ) -> impl Future<Output = Result<OrderReport, PlaceError>> + Send;

    /// Requests cancellation. `Ok` carries the state after the request: terminal if
    /// the venue cancels synchronously, still live if the cancel is only queued.
    fn cancel(
        &self,
        client_order_id: &ClientOrderId,
    ) -> impl Future<Output = Result<OrderReport, CancelError>> + Send;

    /// Asks for the current state of one order.
    fn query(
        &self,
        client_order_id: &ClientOrderId,
    ) -> impl Future<Output = Result<QueryOutcome, QueryError>> + Send;

    /// All orders of the account that are live at the venue, including foreign ones.
    fn open_orders(&self) -> impl Future<Output = Result<Vec<OrderReport>, QueryError>> + Send;

    /// All fills of the account with venue time `>= since`, complete or an error.
    fn trades_since(
        &self,
        since: DateTime<Utc>,
    ) -> impl Future<Output = Result<Vec<Fill>, QueryError>> + Send;

    /// Opens the event stream. Returns once the subscription is live.
    fn subscribe(&self) -> impl Future<Output = Result<EventStream, SubscribeError>> + Send;
}
