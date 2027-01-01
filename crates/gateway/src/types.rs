use std::fmt;

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use thiserror::Error;

/// A string is not usable as an identifier.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("invalid {kind} {value:?}: {rule}")]
pub struct InvalidId {
    /// Which identifier type rejected the value.
    pub kind: &'static str,
    /// The rejected value.
    pub value: String,
    /// The rule that was violated.
    pub rule: &'static str,
}

macro_rules! string_id {
    ($(#[$doc:meta])* $name:ident, $rule:expr, $valid:expr) => {
        $(#[$doc])*
        #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
        #[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
        #[cfg_attr(feature = "serde", serde(try_from = "String", into = "String"))]
        pub struct $name(String);

        impl $name {
            /// Validates and wraps the value.
            ///
            /// # Errors
            /// Returns [`InvalidId`] if the value breaks the rule in the type documentation.
            pub fn new(value: impl Into<String>) -> Result<Self, InvalidId> {
                let value = value.into();
                let valid: fn(&str) -> bool = $valid;
                if valid(&value) {
                    Ok(Self(value))
                } else {
                    Err(InvalidId { kind: stringify!($name), value, rule: $rule })
                }
            }

            /// The wrapped value.
            #[must_use]
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }

        impl TryFrom<String> for $name {
            type Error = InvalidId;
            fn try_from(value: String) -> Result<Self, InvalidId> {
                Self::new(value)
            }
        }

        impl From<$name> for String {
            fn from(value: $name) -> String {
                value.0
            }
        }
    };
}

fn not_blank(value: &str) -> bool {
    !value.trim().is_empty()
}

string_id!(
    /// The id its creator chose for an order: 1 to 64 visible ASCII characters. The rule is wide
    /// because `open_orders` also returns orders of other programs. The engine's own ids
    /// use only `A-Z a-z 0-9 -` and at most 36 characters, which common venues accept.
    ClientOrderId,
    "must be 1 to 64 visible ASCII characters",
    |v| (1..=64).contains(&v.len()) && v.bytes().all(|b| b.is_ascii_graphic())
);
string_id!(
    /// The id the venue gave to an order. Not blank.
    VenueOrderId,
    "must not be blank",
    not_blank
);
string_id!(
    /// The id the venue gave to an execution, unique within a symbol. Not blank.
    TradeId,
    "must not be blank",
    not_blank
);
string_id!(
    /// The venue's name of an instrument, for example `BTCUSDT`. Not blank.
    Symbol,
    "must not be blank",
    not_blank
);

/// Direction of an order or fill.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(rename_all = "lowercase"))]
pub enum Side {
    /// Increases the position.
    Buy,
    /// Decreases the position.
    Sell,
}

impl Side {
    /// Turns an unsigned quantity into a position change.
    #[must_use]
    pub fn signed(self, quantity: Decimal) -> Decimal {
        match self {
            Side::Buy => quantity,
            Side::Sell => -quantity,
        }
    }
}

impl fmt::Display for Side {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Side::Buy => "buy",
            Side::Sell => "sell",
        })
    }
}

/// Order type with the fields it needs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum OrderKind {
    /// Execute at the best available price.
    Market,
    /// Execute at `price` or better.
    Limit {
        /// The limit.
        price: Decimal,
    },
}

/// How long an order stays live. Ignored for market orders.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum TimeInForce {
    /// Good till canceled.
    Gtc,
    /// Immediate or cancel: the unfilled part expires at once.
    Ioc,
    /// Fill or kill: everything at once or nothing.
    Fok,
}

/// Everything a gateway needs to place an order.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct NewOrder {
    /// Never used before and never used again.
    pub client_order_id: ClientOrderId,
    /// Instrument.
    pub symbol: Symbol,
    /// Direction.
    pub side: Side,
    /// Market or limit.
    pub kind: OrderKind,
    /// Positive quantity in base units.
    pub quantity: Decimal,
    /// How long the order stays live.
    pub time_in_force: TimeInForce,
    /// The venue must refuse the order if it arrives after this instant (venue
    /// clock). This is what later makes a "not found" answer conclusive.
    pub accept_before: DateTime<Utc>,
}

/// Order state as the venue reports it. A pending cancel is still `New` or `PartiallyFilled`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum VenueOrderStatus {
    /// Live, nothing filled.
    New,
    /// Live, partly filled.
    PartiallyFilled,
    /// Completely filled. Final.
    Filled,
    /// Canceled, possibly after partial fills. Final.
    Canceled,
    /// Refused. Final.
    Rejected,
    /// Ended by the venue, for example an IOC remainder. Final.
    Expired,
}

impl VenueOrderStatus {
    /// Whether the order can still execute.
    #[must_use]
    pub fn is_live(self) -> bool {
        matches!(self, Self::New | Self::PartiallyFilled)
    }
}

/// A snapshot of one order at the venue.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct OrderReport {
    /// The engine's id. For orders placed by someone else, whatever the venue reports.
    pub client_order_id: ClientOrderId,
    /// The venue's id.
    pub venue_order_id: VenueOrderId,
    /// Instrument.
    pub symbol: Symbol,
    /// State at `at`.
    pub status: VenueOrderStatus,
    /// Cumulative filled quantity; final if the status is final.
    pub filled_quantity: Decimal,
    /// Venue time of the snapshot.
    pub at: DateTime<Utc>,
    /// Extra text from the venue, for example a reject reason.
    pub reason: Option<String>,
}

/// One execution.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Fill {
    /// Unique within `symbol`.
    pub trade_id: TradeId,
    /// The order that executed.
    pub client_order_id: ClientOrderId,
    /// Instrument.
    pub symbol: Symbol,
    /// Direction.
    pub side: Side,
    /// Positive executed quantity.
    pub quantity: Decimal,
    /// Execution price.
    pub price: Decimal,
    /// Fee charged; negative for a rebate.
    pub commission: Decimal,
    /// Asset of the fee.
    pub commission_asset: String,
    /// Venue time of the execution.
    pub at: DateTime<Utc>,
}

/// Answer to an order query.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum QueryOutcome {
    /// The venue knows the order.
    Found(OrderReport),
    /// The venue has no record of the order.
    NotFound {
        /// Every order accepted up to this venue time would have been visible in this
        /// answer. `None` if the venue gives no such guarantee.
        complete_up_to: Option<DateTime<Utc>>,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn client_order_id_must_be_short_visible_ascii() {
        assert!(ClientOrderId::new("oe-1_A").is_ok());
        assert!(ClientOrderId::new("web:a/b.c").is_ok());
        assert!(ClientOrderId::new("a".repeat(64)).is_ok());
        assert!(ClientOrderId::new("a".repeat(65)).is_err());
        assert!(ClientOrderId::new("").is_err());
        assert!(ClientOrderId::new("a b").is_err());
        assert!(ClientOrderId::new("\u{434}").is_err());
    }

    #[test]
    fn side_gives_the_sign_of_the_position_change() {
        assert_eq!(Side::Buy.signed(Decimal::TWO), Decimal::TWO);
        assert_eq!(Side::Sell.signed(Decimal::TWO), -Decimal::TWO);
    }

    #[cfg(feature = "serde")]
    #[test]
    fn serde_validates_ids_and_writes_decimals_as_strings() {
        assert!(serde_json::from_str::<ClientOrderId>("\"a b\"").is_err());
        let kind = OrderKind::Limit { price: Decimal::new(1005, 1) };
        let json = serde_json::to_string(&kind).unwrap();
        assert_eq!(json, r#"{"Limit":{"price":"100.5"}}"#);
        assert_eq!(serde_json::from_str::<OrderKind>(&json).unwrap(), kind);
    }
}
