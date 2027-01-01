//! Invariants. Everything is compared with the simulator's own books.

use std::collections::{BTreeMap, BTreeSet};

use execution_gateway::{Fill, Symbol, TradeId, VenueOrderStatus};
use order_engine::{Order, OrderStatus, Snapshot};
use rust_decimal::Decimal;
use thiserror::Error;
use venue_simulator::SimVenue;

/// A broken invariant.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("{0}")]
pub struct Violation(pub String);

macro_rules! ensure {
    ($condition:expr, $($message:tt)+) => {
        if !$condition {
            return Err(Violation(format!($($message)+)));
        }
    };
}

fn unique(fills: &[Fill]) -> BTreeMap<(Symbol, TradeId), Fill> {
    fills.iter().map(|f| ((f.symbol.clone(), f.trade_id.clone()), f.clone())).collect()
}

/// Invariants that must hold at any moment, also in the middle of an outage.
///
/// # Errors
/// The first broken invariant.
pub fn verify_snapshot(snapshot: &Snapshot, venue: &SimVenue) -> Result<(), Violation> {
    ensure!(snapshot.kill_switch.is_none(), "false alarm: {:?}", snapshot.kill_switch);
    let fills = unique(&snapshot.fills);
    ensure!(fills.len() == snapshot.fills.len(), "a trade id was booked twice");

    let truth = unique(&venue.fills());
    for (key, fill) in &fills {
        ensure!(truth.get(key) == Some(fill), "booked fill {key:?} does not exist at the venue");
    }
    for order in &snapshot.orders {
        let id = &order.client_order_id;
        let sum: Decimal =
            fills.values().filter(|f| f.client_order_id == *id).map(|f| f.quantity).sum();
        ensure!(order.filled == sum, "order {id}: filled {} but fills sum to {sum}", order.filled);
        ensure!(sum <= order.request.quantity, "order {id} is overfilled: {sum}");
    }
    let mut sums: BTreeMap<Symbol, Decimal> = BTreeMap::new();
    for fill in fills.values() {
        *sums.entry(fill.symbol.clone()).or_default() += fill.side.signed(fill.quantity);
    }
    for (symbol, sum) in &sums {
        let position = snapshot.positions.get(symbol).map_or(Decimal::ZERO, |p| p.quantity());
        ensure!(position == *sum, "position {symbol} is {position}, unique fills sum to {sum}");
    }
    verify_requests(&snapshot.orders, venue)
}

/// No request may be executed twice, no id may be sent twice.
fn verify_requests(orders: &[Order], venue: &SimVenue) -> Result<(), Violation> {
    let received = venue.received_ids();
    let distinct: BTreeSet<_> = received.iter().collect();
    ensure!(distinct.len() == received.len(), "a client order id was sent twice");

    let accepted = venue.accepted_orders();
    let mut per_request: BTreeMap<&str, usize> = BTreeMap::new();
    for order in &accepted {
        let id = &order.request.client_order_id;
        // An order that is not (yet) in this snapshot cannot be attributed.
        if let Some(own) = orders.iter().find(|o| o.client_order_id == *id) {
            *per_request.entry(own.request.request_id.as_str()).or_default() += 1;
        }
    }
    for (request, count) in per_request {
        ensure!(count <= 1, "request {request} has {count} orders at the venue");
    }
    Ok(())
}

/// Complete agreement with the venue once all orders are final and the network has recovered.
///
/// # Errors
/// The first difference.
pub fn verify_final(orders: &[Order], fills: &[Fill], venue: &SimVenue) -> Result<(), Violation> {
    verify_requests(orders, venue)?;
    let (booked, truth) = (unique(fills), unique(&venue.fills()));
    ensure!(booked.len() == fills.len(), "a trade id was booked twice");
    for key in truth.keys() {
        ensure!(booked.contains_key(key), "fill {key:?} was lost");
    }
    ensure!(booked == truth, "booked fills differ from the venue's fills");

    for accepted in venue.accepted_orders() {
        let id = &accepted.request.client_order_id;
        ensure!(
            orders.iter().any(|o| o.client_order_id == *id),
            "the venue has order {id}, the journal does not"
        );
    }
    for order in orders {
        let id = &order.client_order_id;
        ensure!(order.is_done(), "order {id} is still {}", order.status);
        ensure!(order.halted.is_none(), "order {id} is still halted");
        let expected = match venue.order(id).map(|o| (o.status, o.filled)) {
            None => (OrderStatus::Rejected, Decimal::ZERO),
            Some((VenueOrderStatus::Filled, filled)) => (OrderStatus::Filled, filled),
            Some((VenueOrderStatus::Canceled, filled)) => (OrderStatus::Canceled, filled),
            Some((VenueOrderStatus::Expired, filled)) => (OrderStatus::Expired, filled),
            Some((status, _)) => {
                return Err(Violation(format!("order {id} is {status:?} at the venue")));
            }
        };
        ensure!(
            (order.status, order.filled) == expected,
            "order {id} is {} with {} filled, the venue says {expected:?}",
            order.status,
            order.filled
        );
    }
    Ok(())
}
