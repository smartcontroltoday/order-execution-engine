//! The engine's memory: a pure data structure without I/O.

use std::collections::BTreeMap;

use chrono::{DateTime, NaiveDate, Utc};
use execution_gateway::{ClientOrderId, Fill, Side, Symbol, TradeId};
use rust_decimal::Decimal;

use crate::{
    journal::{JournalError, JournalState},
    order::{Order, RequestId},
    position::{Overflow, Position},
    state::{OrderStatus, Progress},
};

/// What to do with an incoming fill.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum FillCheck {
    /// Valid and not seen before.
    New,
    /// Already booked, identical content.
    Duplicate,
    /// Belongs to an order that is not in the journal.
    Foreign,
    /// Breaks an invariant; must not be booked.
    Invalid(String),
}

#[derive(Debug, Default)]
pub(crate) struct Book {
    orders: BTreeMap<ClientOrderId, Order>,
    latest_attempt: BTreeMap<RequestId, ClientOrderId>,
    fills: Vec<Fill>,
    fill_index: BTreeMap<(Symbol, TradeId), usize>,
    positions: BTreeMap<Symbol, Position>,
    daily_pnl: BTreeMap<NaiveDate, Decimal>,
    settlement_asset: String,
}

pub(crate) fn progress(filled: Decimal, quantity: Decimal) -> Progress {
    if filled.is_zero() {
        Progress::None
    } else if filled < quantity {
        Progress::Partial
    } else {
        Progress::Complete
    }
}

impl Book {
    pub fn new(settlement_asset: &str) -> Self {
        Self { settlement_asset: settlement_asset.to_owned(), ..Self::default() }
    }

    /// Rebuilds the memory by replaying the fills, checking every invariant on the way.
    pub fn restore(settlement_asset: &str, state: JournalState) -> Result<Self, JournalError> {
        let mut book = Self::new(settlement_asset);
        for order in state.orders {
            book.put_order(order);
        }
        for fill in state.fills {
            match book.check_fill(&fill) {
                FillCheck::New => {}
                problem => {
                    let id = &fill.trade_id;
                    return Err(JournalError::Corrupt(format!("fill {id}: {problem:?}")));
                }
            }
            if let Some(order) = book.orders.get_mut(&fill.client_order_id) {
                order.filled += fill.quantity;
            }
            book.book_fill(fill).map_err(|e| JournalError::Corrupt(e.to_string()))?;
        }
        for order in book.orders.values() {
            let complete = order.filled == order.request.quantity;
            if complete != (order.status == OrderStatus::Filled) {
                return Err(JournalError::Corrupt(format!(
                    "order {} is {} with {} of {} filled",
                    order.client_order_id, order.status, order.filled, order.request.quantity
                )));
            }
        }
        Ok(book)
    }

    pub fn order(&self, id: &ClientOrderId) -> Option<&Order> {
        self.orders.get(id)
    }

    pub fn orders(&self) -> impl Iterator<Item = &Order> {
        self.orders.values()
    }

    /// The most recent attempt for a request.
    pub fn latest(&self, request: &RequestId) -> Option<&Order> {
        self.latest_attempt.get(request).and_then(|id| self.orders.get(id))
    }

    pub fn fills(&self) -> &[Fill] {
        &self.fills
    }

    pub fn positions(&self) -> &BTreeMap<Symbol, Position> {
        &self.positions
    }

    pub fn position(&self, symbol: &Symbol) -> Decimal {
        self.positions.get(symbol).map_or(Decimal::ZERO, Position::quantity)
    }

    /// Realised PnL of a UTC day, net of fees in the settlement asset.
    pub fn daily_pnl(&self, day: NaiveDate) -> Decimal {
        self.daily_pnl.get(&day).copied().unwrap_or_default()
    }

    /// Inserts an order or replaces its previous version.
    pub fn put_order(&mut self, order: Order) {
        let id = order.client_order_id.clone();
        let is_latest = self
            .latest(&order.request.request_id)
            .is_none_or(|known| known.attempt <= order.attempt);
        if is_latest {
            self.latest_attempt.insert(order.request.request_id.clone(), id.clone());
        }
        self.orders.insert(id, order);
    }

    /// Checks a fill against everything that is already booked.
    pub fn check_fill(&self, fill: &Fill) -> FillCheck {
        let Some(order) = self.orders.get(&fill.client_order_id) else {
            return FillCheck::Foreign;
        };
        let key = (fill.symbol.clone(), fill.trade_id.clone());
        if let Some(known) = self.fill_index.get(&key).and_then(|i| self.fills.get(*i)) {
            return if known == fill {
                FillCheck::Duplicate
            } else {
                FillCheck::Invalid("the trade id was already used with different content".into())
            };
        }
        if fill.symbol != order.request.symbol || fill.side != order.request.side {
            return FillCheck::Invalid("symbol or side differs from the order".into());
        }
        if fill.quantity <= Decimal::ZERO || fill.price <= Decimal::ZERO {
            return FillCheck::Invalid("quantity and price must be positive".into());
        }
        match order.filled.checked_add(fill.quantity) {
            Some(total) if total <= order.request.quantity => {}
            _ => {
                return FillCheck::Invalid(format!(
                    "{} more would exceed the order quantity ({} of {} filled)",
                    fill.quantity, order.filled, order.request.quantity
                ));
            }
        }
        let mut position = self.positions.get(&fill.symbol).cloned().unwrap_or_default();
        match position.apply(fill) {
            Ok(_) => FillCheck::New,
            Err(overflow) => FillCheck::Invalid(overflow.to_string()),
        }
    }

    /// Books a fill that passed [`check_fill`](Self::check_fill) into position and PnL.
    pub fn book_fill(&mut self, fill: Fill) -> Result<(), Overflow> {
        let mut net = self.positions.entry(fill.symbol.clone()).or_default().apply(&fill)?;
        if fill.commission_asset == self.settlement_asset {
            net = net.checked_sub(fill.commission).ok_or(Overflow)?;
        }
        let day = self.daily_pnl.entry(fill.at.date_naive()).or_default();
        *day = day.checked_add(net).ok_or(Overflow)?;
        self.fill_index.insert((fill.symbol.clone(), fill.trade_id.clone()), self.fills.len());
        self.fills.push(fill);
        Ok(())
    }

    /// Open quantity on one side, assuming that every order fills completely.
    pub fn open_quantity(
        &self,
        symbol: &Symbol,
        side: Side,
        except: Option<&ClientOrderId>,
    ) -> Decimal {
        self.orders
            .values()
            .filter(|o| o.request.symbol == *symbol && o.request.side == side)
            .filter(|o| Some(&o.client_order_id) != except)
            .map(Order::open_quantity)
            .sum()
    }

    /// Orders that can still change.
    pub fn undone(&self) -> impl Iterator<Item = &Order> {
        self.orders.values().filter(|o| !o.is_done())
    }

    /// Creation time of the oldest order that can still have fills the engine has not
    /// seen. Older trades are complete: terminal reports carry the final quantity.
    pub fn oldest_undone(&self) -> Option<DateTime<Utc>> {
        self.undone().map(|o| o.created_at).min()
    }
}
