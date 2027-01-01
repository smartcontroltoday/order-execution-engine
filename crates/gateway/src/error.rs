use thiserror::Error;

/// Why [`place`](crate::ExchangeGateway::place) did not return a report.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum PlaceError {
    /// The venue processed the request and refused it. It will never execute.
    #[error("rejected by the venue: {reason}")]
    Rejected {
        /// The venue's error code and message.
        reason: String,
    },
    /// Nothing was transmitted. The venue cannot know about this order.
    #[error("not sent: {reason}")]
    NotSent {
        /// What stopped the request locally.
        reason: String,
    },
    /// The request may or may not have reached the venue and may or may not execute.
    #[error("outcome unknown: {reason}")]
    OutcomeUnknown {
        /// What went wrong, for example a timeout.
        reason: String,
    },
}

/// Why [`cancel`](crate::ExchangeGateway::cancel) did not return a report.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum CancelError {
    /// The venue refused the cancel, for example because the order is already
    /// filled or not known. This says nothing certain about the order itself: query it.
    #[error("cancel rejected by the venue: {reason}")]
    Rejected {
        /// The venue's error code and message.
        reason: String,
    },
    /// Nothing was transmitted; the order is unaffected.
    #[error("cancel not sent: {reason}")]
    NotSent {
        /// What stopped the request locally.
        reason: String,
    },
    /// The cancel may or may not take effect.
    #[error("cancel outcome unknown: {reason}")]
    OutcomeUnknown {
        /// What went wrong, for example a timeout.
        reason: String,
    },
}

/// Why a read-only request failed. Reads are always safe to repeat.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum QueryError {
    /// Temporary: network trouble, timeout, rate limit, venue maintenance.
    #[error("venue unavailable: {reason}")]
    Unavailable {
        /// What went wrong.
        reason: String,
    },
    /// Repeating will not help, for example a revoked API key.
    #[error("query refused: {reason}")]
    Refused {
        /// The venue's error code and message.
        reason: String,
    },
}

/// The event stream could not be opened.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[error("subscription failed: {reason}")]
pub struct SubscribeError {
    /// What went wrong.
    pub reason: String,
}
