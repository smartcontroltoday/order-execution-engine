use std::collections::BTreeMap;

use execution_gateway::{Fill, Side};
use rust_decimal::Decimal;
use thiserror::Error;

/// An amount does not fit into a decimal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[error("decimal overflow in position accounting")]
pub struct Overflow;

/// Position in one instrument, average cost method.
///
/// The cost of the open quantity is kept as an amount instead of an average price. Closing the
/// position releases exactly what is left, so rounding cannot accumulate:
/// when the position is flat, realised PnL equals the cash flow.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Position {
    quantity: Decimal,
    open_cost: Decimal,
    realized_pnl: Decimal,
    commissions: BTreeMap<String, Decimal>,
}

impl Position {
    /// Signed quantity; negative for a short position.
    #[must_use]
    pub fn quantity(&self) -> Decimal {
        self.quantity
    }

    /// Average entry price, or `None` when flat.
    #[must_use]
    pub fn average_price(&self) -> Option<Decimal> {
        self.open_cost.checked_div(self.quantity)
    }

    /// Realised profit before commissions, in the quote asset.
    #[must_use]
    pub fn realized_pnl(&self) -> Decimal {
        self.realized_pnl
    }

    /// Commissions paid, by asset. They are not converted.
    #[must_use]
    pub fn commissions(&self) -> &BTreeMap<String, Decimal> {
        &self.commissions
    }

    /// Books a fill and returns the profit it realised.
    pub(crate) fn apply(&mut self, fill: &Fill) -> Result<Decimal, Overflow> {
        let mut next = self.clone();
        let realized = next.trade(fill.side, fill.quantity, fill.price).ok_or(Overflow)?;
        if !fill.commission.is_zero() {
            let total = next.commissions.entry(fill.commission_asset.clone()).or_default();
            *total = total.checked_add(fill.commission).ok_or(Overflow)?;
        }
        *self = next;
        Ok(realized)
    }

    fn trade(&mut self, side: Side, quantity: Decimal, price: Decimal) -> Option<Decimal> {
        let change = side.signed(quantity);
        let opposite = !self.quantity.is_zero()
            && self.quantity.is_sign_negative() != change.is_sign_negative();
        let closing = if opposite { quantity.min(self.quantity.abs()) } else { Decimal::ZERO };
        let mut realized = Decimal::ZERO;
        if closing > Decimal::ZERO {
            let released = if closing == self.quantity.abs() {
                self.open_cost
            } else {
                self.open_cost.checked_mul(closing)?.checked_div(self.quantity.abs())?
            };
            let closed = if self.quantity.is_sign_negative() { -closing } else { closing };
            realized = closed.checked_mul(price)?.checked_sub(released)?;
            self.quantity = self.quantity.checked_sub(closed)?;
            self.open_cost = self.open_cost.checked_sub(released)?;
            self.realized_pnl = self.realized_pnl.checked_add(realized)?;
        }
        let opening = side.signed(quantity.checked_sub(closing)?);
        self.quantity = self.quantity.checked_add(opening)?;
        self.open_cost = self.open_cost.checked_add(opening.checked_mul(price)?)?;
        Some(realized)
    }
}

#[cfg(test)]
mod tests {
    use chrono::DateTime;
    use execution_gateway::{ClientOrderId, Symbol, TradeId};
    use proptest::prelude::*;

    use super::*;

    fn fill(side: Side, quantity: Decimal, price: Decimal) -> Fill {
        Fill {
            trade_id: TradeId::new("t").unwrap(),
            client_order_id: ClientOrderId::new("o").unwrap(),
            symbol: Symbol::new("X").unwrap(),
            side,
            quantity,
            price,
            commission: Decimal::new(1, 2),
            commission_asset: "USD".into(),
            at: DateTime::UNIX_EPOCH,
        }
    }

    fn dec(value: i64) -> Decimal {
        Decimal::from(value)
    }

    #[test]
    fn averages_reduces_and_flips() {
        let mut p = Position::default();
        assert_eq!(p.apply(&fill(Side::Buy, dec(1), dec(100))), Ok(dec(0)));
        assert_eq!(p.apply(&fill(Side::Buy, dec(3), dec(120))), Ok(dec(0)));
        assert_eq!(p.average_price(), Some(dec(115)));
        assert_eq!(p.apply(&fill(Side::Sell, dec(2), dec(125))), Ok(dec(20)));
        assert_eq!((p.quantity(), p.average_price()), (dec(2), Some(dec(115))));
        // Sell 5: closes 2 at -5 each and opens a short of 3 at 110.
        assert_eq!(p.apply(&fill(Side::Sell, dec(5), dec(110))), Ok(dec(-10)));
        assert_eq!((p.quantity(), p.average_price()), (dec(-3), Some(dec(110))));
        assert_eq!(p.apply(&fill(Side::Buy, dec(3), dec(100))), Ok(dec(30)));
        assert_eq!((p.quantity(), p.average_price()), (dec(0), None));
        assert_eq!(p.realized_pnl(), dec(40));
        assert_eq!(p.commissions()["USD"], Decimal::new(5, 2));
    }

    #[test]
    fn overflow_is_an_error_and_changes_nothing() {
        let mut p = Position::default();
        p.apply(&fill(Side::Buy, dec(1), dec(100))).unwrap();
        let before = p.clone();
        assert_eq!(p.apply(&fill(Side::Buy, Decimal::MAX, dec(2))), Err(Overflow));
        assert_eq!(p, before);
    }

    proptest! {
        #[test]
        fn quantity_is_the_signed_sum_and_flat_pnl_is_the_cash_flow(
            trades in prop::collection::vec((any::<bool>(), 1i64..100_000, 1i64..10_000_000), 1..40)
        ) {
            let mut p = Position::default();
            let (mut sum, mut cash) = (Decimal::ZERO, Decimal::ZERO);
            for (buy, quantity, price) in trades {
                let side = if buy { Side::Buy } else { Side::Sell };
                let (quantity, price) = (Decimal::new(quantity, 3), Decimal::new(price, 2));
                p.apply(&fill(side, quantity, price)).unwrap();
                sum += side.signed(quantity);
                cash -= side.signed(quantity) * price;
                prop_assert_eq!(p.quantity(), sum);
            }
            if !sum.is_zero() {
                let side = if sum.is_sign_negative() { Side::Buy } else { Side::Sell };
                p.apply(&fill(side, sum.abs(), Decimal::ONE_HUNDRED)).unwrap();
                cash += sum * Decimal::ONE_HUNDRED;
            }
            prop_assert_eq!(p.quantity(), Decimal::ZERO);
            // Partial closes round in the 28th digit; the total stays exact to 10^-15.
            prop_assert_eq!(p.realized_pnl().round_dp(15), cash.round_dp(15));
        }
    }
}
