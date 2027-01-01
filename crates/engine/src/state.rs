//! The order state machine as a pure function.

use std::fmt;

/// State of an order as the engine knows it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum OrderStatus {
    /// Written to the journal; the venue has not answered yet.
    PendingNew,
    /// Live at the venue, nothing filled.
    New,
    /// Live at the venue, partly filled.
    PartiallyFilled,
    /// A cancel was requested; the order can still fill.
    PendingCancel,
    /// Completely filled: the booked fills add up to the order quantity.
    Filled,
    /// Canceled, possibly after partial fills.
    Canceled,
    /// Refused by the venue, or proven to have never been accepted.
    Rejected,
    /// Ended by the venue, for example the rest of an IOC order.
    Expired,
    /// A request timed out. The order may be live, filled or nonexistent.
    Unknown,
}

impl OrderStatus {
    /// Every state, in declaration order.
    pub const ALL: [Self; 9] = [
        Self::PendingNew,
        Self::New,
        Self::PartiallyFilled,
        Self::PendingCancel,
        Self::Filled,
        Self::Canceled,
        Self::Rejected,
        Self::Expired,
        Self::Unknown,
    ];

    /// Whether the order can no longer execute.
    #[must_use]
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Filled | Self::Canceled | Self::Rejected | Self::Expired)
    }

    /// Stable name, used in the journal.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::PendingNew => "PendingNew",
            Self::New => "New",
            Self::PartiallyFilled => "PartiallyFilled",
            Self::PendingCancel => "PendingCancel",
            Self::Filled => "Filled",
            Self::Canceled => "Canceled",
            Self::Rejected => "Rejected",
            Self::Expired => "Expired",
            Self::Unknown => "Unknown",
        }
    }

    pub(crate) fn parse(text: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|s| s.as_str() == text)
    }
}

impl fmt::Display for OrderStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.pad(self.as_str())
    }
}

/// What happened to an order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Trigger {
    /// A new, unique fill was booked.
    Fill,
    /// The venue reports the order as live, or as filled while fills are still missing.
    ReportedLive,
    /// The venue reports it as canceled.
    ReportedCanceled,
    /// The venue reports it as expired.
    ReportedExpired,
    /// The venue reports it as rejected.
    ReportedRejected,
    /// The place request was refused, never sent, or proven never accepted.
    NotAccepted,
    /// The outcome of the place request is not known (timeout, or a restart).
    PlaceOutcomeUnknown,
    /// A cancel request is about to be sent.
    CancelSent,
    /// The cancel did not take effect: the venue still has the order live.
    CancelIneffective,
    /// The outcome of the cancel request is not known.
    CancelOutcomeUnknown,
    /// The venue has no record of an order it had confirmed before.
    LostByVenue,
    /// The venue has a live order that it had refused before.
    Revived,
}

impl Trigger {
    /// Every trigger, in declaration order.
    pub const ALL: [Self; 12] = [
        Self::Fill,
        Self::ReportedLive,
        Self::ReportedCanceled,
        Self::ReportedExpired,
        Self::ReportedRejected,
        Self::NotAccepted,
        Self::PlaceOutcomeUnknown,
        Self::CancelSent,
        Self::CancelIneffective,
        Self::CancelOutcomeUnknown,
        Self::LostByVenue,
        Self::Revived,
    ];
}

/// Filled share of an order, after the trigger was applied.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Progress {
    /// No fill booked.
    None,
    /// Some fills booked.
    Partial,
    /// Booked fills equal the order quantity.
    Complete,
}

/// The state after a trigger. Triggers that do not apply (late, duplicated or
/// reordered messages) leave the state unchanged, so a final state is never
/// reopened by an old message.
#[must_use]
pub fn next_status(from: OrderStatus, trigger: Trigger, progress: Progress) -> OrderStatus {
    use OrderStatus as S;
    use Trigger as T;

    if progress == Progress::Complete {
        return S::Filled;
    }
    let live = if progress == Progress::None { S::New } else { S::PartiallyFilled };
    match (trigger, from) {
        // Fills are facts and count in every state. A canceled order that receives a late
        // partial fill stays canceled.
        (T::Fill, S::PendingCancel | S::Canceled | S::Expired) => from,
        (T::Fill, _) => S::PartiallyFilled,

        (T::ReportedLive, S::PendingNew | S::New | S::PartiallyFilled | S::Unknown) => live,
        (T::ReportedCanceled, _) if !from.is_terminal() => S::Canceled,
        (T::ReportedExpired, _) if !from.is_terminal() => S::Expired,
        (T::ReportedRejected, _) if !from.is_terminal() => {
            // An order that traded or was live long enough to be canceled was accepted,
            // so a later "rejected" can only mean that the rest was ended.
            if progress == Progress::None && from != S::PendingCancel {
                S::Rejected
            } else {
                S::Canceled
            }
        }
        (T::NotAccepted, S::PendingNew | S::Unknown) => S::Rejected,
        (T::PlaceOutcomeUnknown, S::PendingNew) => S::Unknown,

        (T::CancelSent, S::New | S::PartiallyFilled) => S::PendingCancel,
        (T::CancelIneffective, S::PendingCancel) => live,
        (T::CancelOutcomeUnknown, S::PendingCancel) => S::Unknown,

        (T::LostByVenue, S::New | S::PartiallyFilled | S::PendingCancel) => S::Unknown,
        (T::Revived, S::Rejected) => live,
        _ => from,
    }
}

/// Every allowed change of state with its cause. `ARCHITECTURE.md` contains the same table, and
/// tests check that the document, this table and [`next_status`] agree.
pub const ALLOWED_TRANSITIONS: &[(OrderStatus, OrderStatus, &str)] = {
    use OrderStatus as S;
    &[
        (S::PendingNew, S::New, "venue confirms the order"),
        (S::PendingNew, S::PartiallyFilled, "fill or confirmation after a partial fill"),
        (S::PendingNew, S::Filled, "fills complete the order before the acknowledgement"),
        (S::PendingNew, S::Canceled, "venue reports a cancel"),
        (S::PendingNew, S::Rejected, "venue refuses, or the request was never sent"),
        (S::PendingNew, S::Expired, "IOC/FOK remainder or venue expiry"),
        (S::PendingNew, S::Unknown, "timeout, or restart before the answer was recorded"),
        (S::New, S::PartiallyFilled, "fill"),
        (S::New, S::PendingCancel, "cancel is about to be sent"),
        (S::New, S::Filled, "fill completes the order"),
        (S::New, S::Canceled, "venue reports a cancel"),
        (S::New, S::Rejected, "venue refuses after a first acknowledgement"),
        (S::New, S::Expired, "venue expiry"),
        (S::New, S::Unknown, "venue no longer knows a confirmed order"),
        (S::PartiallyFilled, S::PendingCancel, "cancel is about to be sent"),
        (S::PartiallyFilled, S::Filled, "fill completes the order"),
        (S::PartiallyFilled, S::Canceled, "venue reports a cancel"),
        (S::PartiallyFilled, S::Expired, "IOC remainder or venue expiry"),
        (S::PartiallyFilled, S::Unknown, "venue no longer knows a confirmed order"),
        (S::PendingCancel, S::New, "cancel had no effect, nothing filled"),
        (S::PendingCancel, S::PartiallyFilled, "cancel had no effect, partly filled"),
        (S::PendingCancel, S::Filled, "fill wins the race against the cancel"),
        (S::PendingCancel, S::Canceled, "venue confirms the cancel"),
        (S::PendingCancel, S::Expired, "venue expiry"),
        (S::PendingCancel, S::Unknown, "cancel timed out, or venue lost the order"),
        (S::Canceled, S::Filled, "late fill completes the order"),
        (S::Expired, S::Filled, "late fill completes the order"),
        (S::Unknown, S::New, "query finds the order live"),
        (S::Unknown, S::PartiallyFilled, "fill, or query finds it partly filled"),
        (S::Unknown, S::Filled, "fills complete the order"),
        (S::Unknown, S::Canceled, "query finds it canceled"),
        (S::Unknown, S::Rejected, "refused, or proven never accepted"),
        (S::Unknown, S::Expired, "query finds it expired"),
        (S::Rejected, S::New, "venue contradicts itself; kill switch trips"),
        (S::Rejected, S::PartiallyFilled, "venue contradicts itself; kill switch trips"),
        (S::Rejected, S::Filled, "venue contradicts itself; kill switch trips"),
    ]
};

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    /// Every state change the function can produce for reachable inputs.
    fn reachable() -> BTreeSet<(OrderStatus, OrderStatus)> {
        let mut found = BTreeSet::new();
        for from in OrderStatus::ALL {
            for trigger in Trigger::ALL {
                for progress in [Progress::None, Progress::Partial, Progress::Complete] {
                    let consistent = match from {
                        // Filled means complete, and nothing else is complete before the fill.
                        OrderStatus::Filled => progress == Progress::Complete,
                        _ if progress == Progress::Complete => trigger == Trigger::Fill,
                        OrderStatus::New => progress == Progress::None || trigger == Trigger::Fill,
                        OrderStatus::PartiallyFilled => progress == Progress::Partial,
                        _ => true,
                    };
                    if consistent && !(trigger == Trigger::Fill && progress == Progress::None) {
                        let to = next_status(from, trigger, progress);
                        if to != from {
                            found.insert((from, to));
                        }
                    }
                }
            }
        }
        found
    }

    #[test]
    fn table_matches_the_function_exactly() {
        let table: BTreeSet<_> = ALLOWED_TRANSITIONS.iter().map(|(a, b, _)| (*a, *b)).collect();
        assert_eq!(table.len(), ALLOWED_TRANSITIONS.len(), "duplicate row");
        assert_eq!(reachable(), table);
    }

    #[test]
    fn architecture_document_contains_the_table() {
        let doc = include_str!("../../../ARCHITECTURE.md");
        let rows: Vec<&str> = doc
            .lines()
            .skip_while(|l| *l != "<!-- transitions -->")
            .skip(3)
            .take_while(|l| l.starts_with('|'))
            .collect();
        let expected: Vec<String> = ALLOWED_TRANSITIONS
            .iter()
            .map(|(from, to, why)| format!("| {from} | {to} | {why} |"))
            .collect();
        assert_eq!(rows, expected);
    }

    #[test]
    fn final_states_are_only_left_by_fills_or_a_contradiction() {
        for from in OrderStatus::ALL.into_iter().filter(|s| s.is_terminal()) {
            for trigger in Trigger::ALL {
                if !matches!(trigger, Trigger::Fill | Trigger::Revived) {
                    let progress = if from == OrderStatus::Filled {
                        Progress::Complete
                    } else {
                        Progress::Partial
                    };
                    assert_eq!(next_status(from, trigger, progress), from, "{from} {trigger:?}");
                }
            }
        }
    }

    #[test]
    fn names_round_trip() {
        for status in OrderStatus::ALL {
            assert_eq!(OrderStatus::parse(status.as_str()), Some(status));
        }
        assert_eq!(OrderStatus::parse("nonsense"), None);
    }
}
