//! Pre-trade checks. Pure: all inputs are arguments.

use std::collections::BTreeMap;

use chrono::{DateTime, TimeDelta, Utc};
use execution_gateway::{ClientOrderId, OrderKind, Side, Symbol};
use rust_decimal::Decimal;
use thiserror::Error;

use crate::{
    book::Book,
    config::{RiskLimits, SymbolLimits},
    order::OrderRequest,
};

/// Why an order was refused before it was sent.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum RiskRejection {
    /// The kill switch is on.
    #[error("the kill switch is on: {0}")]
    KillSwitch(String),
    /// No limits are configured for the instrument.
    #[error("no limits configured for {0}")]
    UnknownSymbol(Symbol),
    /// Quantity or price is zero or negative.
    #[error("quantity and price must be positive")]
    NotPositive,
    /// The order is larger than allowed.
    #[error("order quantity {quantity} exceeds {limit}")]
    OrderQuantity {
        /// Requested.
        quantity: Decimal,
        /// Allowed.
        limit: Decimal,
    },
    /// The position could become larger than allowed.
    #[error("the position could reach {worst_case}, limit {limit}")]
    Position {
        /// Absolute position if all open orders on this side filled.
        worst_case: Decimal,
        /// Allowed.
        limit: Decimal,
    },
    /// The order is worth more than allowed.
    #[error("order notional {notional} exceeds {limit}")]
    Notional {
        /// Requested.
        notional: Decimal,
        /// Allowed.
        limit: Decimal,
    },
    /// There is no recent reference price to check against.
    #[error("no recent reference price for {0}")]
    NoReferencePrice(Symbol),
    /// The limit price is too far from the reference price.
    #[error("price {price} is outside {low} to {high}")]
    PriceCollar {
        /// Requested.
        price: Decimal,
        /// Lowest allowed.
        low: Decimal,
        /// Highest allowed.
        high: Decimal,
    },
    /// Too many open orders.
    #[error("{open} orders are open, limit {limit}")]
    OpenOrders {
        /// Currently open.
        open: usize,
        /// Allowed.
        limit: usize,
    },
    /// Today's realised loss reached the limit; only orders that reduce the position are allowed.
    #[error("daily loss limit reached: realised {realized} today, limit {limit}")]
    DailyLoss {
        /// Realised PnL of the current UTC day.
        realized: Decimal,
        /// Allowed loss.
        limit: Decimal,
    },
    /// An amount does not fit into a decimal.
    #[error("amount too large to compute")]
    Overflow,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ReferencePrice {
    pub price: Decimal,
    pub at: DateTime<Utc>,
}

pub(crate) struct RiskCheck<'a> {
    pub limits: &'a RiskLimits,
    pub book: &'a Book,
    pub references: &'a BTreeMap<Symbol, ReferencePrice>,
    pub kill_switch: Option<&'a str>,
    pub now: DateTime<Utc>,
    /// The attempt that the new order replaces; it no longer counts.
    pub replaces: Option<&'a ClientOrderId>,
}

impl RiskCheck<'_> {
    pub fn check(&self, request: &OrderRequest) -> Result<(), RiskRejection> {
        if let Some(reason) = self.kill_switch {
            return Err(RiskRejection::KillSwitch(reason.to_owned()));
        }
        let limits = self
            .limits
            .symbols
            .get(&request.symbol)
            .ok_or_else(|| RiskRejection::UnknownSymbol(request.symbol.clone()))?;
        let price_ok = match request.kind {
            OrderKind::Market => true,
            OrderKind::Limit { price } => price > Decimal::ZERO,
        };
        if request.quantity <= Decimal::ZERO || !price_ok {
            return Err(RiskRejection::NotPositive);
        }
        if request.quantity > limits.max_order_quantity {
            return Err(RiskRejection::OrderQuantity {
                quantity: request.quantity,
                limit: limits.max_order_quantity,
            });
        }
        self.check_price(request, limits)?;
        self.check_open_orders()?;
        self.check_position(request, limits)
    }

    fn check_price(
        &self,
        request: &OrderRequest,
        limits: &SymbolLimits,
    ) -> Result<(), RiskRejection> {
        let max_age = TimeDelta::from_std(self.limits.reference_max_age).unwrap_or_default();
        let reference = self
            .references
            .get(&request.symbol)
            .filter(|r| self.now.signed_duration_since(r.at) <= max_age)
            .ok_or_else(|| RiskRejection::NoReferencePrice(request.symbol.clone()))?;
        let distance =
            reference.price.checked_mul(limits.price_collar).ok_or(RiskRejection::Overflow)?;
        let high = reference.price.checked_add(distance).ok_or(RiskRejection::Overflow)?;
        let low = reference.price - distance;
        let price = match request.kind {
            // Worst price that is still considered normal.
            OrderKind::Market => high,
            OrderKind::Limit { price } if price < low || price > high => {
                return Err(RiskRejection::PriceCollar { price, low, high });
            }
            OrderKind::Limit { price } => price,
        };
        let notional = request.quantity.checked_mul(price).ok_or(RiskRejection::Overflow)?;
        if notional > limits.max_order_notional {
            return Err(RiskRejection::Notional { notional, limit: limits.max_order_notional });
        }
        Ok(())
    }

    fn check_open_orders(&self) -> Result<(), RiskRejection> {
        let open = self.book.undone().filter(|o| Some(&o.client_order_id) != self.replaces).count();
        if open >= self.limits.max_open_orders {
            return Err(RiskRejection::OpenOrders { open, limit: self.limits.max_open_orders });
        }
        Ok(())
    }

    fn check_position(
        &self,
        request: &OrderRequest,
        limits: &SymbolLimits,
    ) -> Result<(), RiskRejection> {
        let position = self.book.position(&request.symbol);
        let same_side = self
            .book
            .open_quantity(&request.symbol, request.side, self.replaces)
            .checked_add(request.quantity)
            .ok_or(RiskRejection::Overflow)?;
        let worst_case =
            position.checked_add(request.side.signed(same_side)).ok_or(RiskRejection::Overflow)?;
        // The position after a fill in the direction of this order; the opposite side
        // is checked by the orders on that side.
        let in_direction = match request.side {
            Side::Buy => worst_case,
            Side::Sell => -worst_case,
        };
        if in_direction > limits.max_position {
            return Err(RiskRejection::Position {
                worst_case: in_direction,
                limit: limits.max_position,
            });
        }
        let reduces = in_direction <= Decimal::ZERO;
        let realized = self.book.daily_pnl(self.now.date_naive());
        if !reduces && realized <= -self.limits.daily_loss_limit {
            return Err(RiskRejection::DailyLoss { realized, limit: self.limits.daily_loss_limit });
        }
        Ok(())
    }
}
