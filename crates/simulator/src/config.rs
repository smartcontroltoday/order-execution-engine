use std::{ops::RangeInclusive, time::Duration};

use chrono::{DateTime, TimeDelta, Utc};
use rust_decimal::Decimal;

/// Probabilities are in percent; delays in milliseconds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Faults {
    /// One-way network delay.
    pub delay_ms: RangeInclusive<u64>,
    /// Requests that fail before anything is sent.
    pub not_sent: u32,
    /// Requests that never reach the venue.
    pub drop_request: u32,
    /// Requests that arrive several seconds late, after the caller has given up.
    pub late_request: u32,
    /// Answers that never come back although the venue has processed the request.
    pub drop_response: u32,
    /// Orders that the venue refuses.
    pub reject: u32,
    /// Events delivered twice.
    pub duplicate_event: u32,
    /// Events that are lost without notice.
    pub drop_event: u32,
    /// Events that are held back so that later ones overtake them.
    pub reorder_event: u32,
    /// Chance per event that the stream breaks.
    pub disconnect: u32,
    /// Length of an outage.
    pub outage_ms: RangeInclusive<u64>,
    /// Chance that a status query is answered by a replica that is behind.
    pub stale_query: u32,
    /// How far such a replica is behind.
    pub stale_ms: u64,
}

impl Faults {
    /// A perfect network with a small constant delay.
    #[must_use]
    pub fn none() -> Self {
        Self {
            delay_ms: 5..=5,
            not_sent: 0,
            drop_request: 0,
            late_request: 0,
            drop_response: 0,
            reject: 0,
            duplicate_event: 0,
            drop_event: 0,
            reorder_event: 0,
            disconnect: 0,
            outage_ms: 0..=0,
            stale_query: 0,
            stale_ms: 0,
        }
    }
}

/// How accepted orders execute.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Execution {
    /// Limit orders rest until [`SimVenue::fill`](crate::SimVenue::fill) is called.
    /// Market orders fill at once.
    Manual,
    /// A random number of partial fills at random times; some orders stay open.
    Random {
        /// Time between fills.
        interval_ms: RangeInclusive<u64>,
        /// Chance in percent that the order is filled completely.
        complete: u32,
    },
}

/// Settings of a simulated venue.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SimConfig {
    /// Source of all randomness.
    pub seed: u64,
    /// Network behaviour.
    pub faults: Faults,
    /// Matching behaviour.
    pub execution: Execution,
    /// Price of market orders.
    pub market_price: Decimal,
    /// Venue time at creation; afterwards it follows Tokio's clock.
    pub start: DateTime<Utc>,
}

/// Overrides what happens to the next place request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NextPlace {
    /// Fails locally.
    NotSent,
    /// Lost on the way to the venue.
    DropRequest,
    /// Arrives late.
    Delay(Duration),
    /// Processed, but the answer is lost.
    DropResponse,
    /// Refused with this reason.
    Reject(String),
}

/// Overrides what happens to the next cancel request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NextCancel {
    /// Fails locally.
    NotSent,
    /// Lost on the way to the venue.
    DropRequest,
    /// Processed, but the answer is lost.
    DropResponse,
    /// Arrives late.
    Delay(Duration),
}

pub(crate) fn millis(ms: u64) -> TimeDelta {
    i64::try_from(ms).ok().and_then(TimeDelta::try_milliseconds).unwrap_or(TimeDelta::MAX)
}
