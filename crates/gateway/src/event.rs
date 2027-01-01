use chrono::{DateTime, Utc};
use tokio::sync::mpsc;

use crate::{Fill, OrderReport};

/// One message of the venue's event stream.
///
/// The engine tolerates delayed, duplicated and reordered `Order` and `Fill`
/// events. Lost events must be announced with one of the other variants.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum GatewayEvent {
    /// The state of an order changed.
    Order(OrderReport),
    /// An execution took place.
    Fill(Fill),
    /// The stream is down. Events from now until `Reconnected` are lost.
    Disconnected {
        /// When the loss was noticed.
        at: DateTime<Utc>,
        /// What went wrong.
        reason: String,
    },
    /// The stream is live again. The engine must assume a gap and reconcile.
    Reconnected {
        /// When the new subscription became live.
        at: DateTime<Utc>,
    },
    /// The stream stayed up but messages are missing. The engine must reconcile.
    GapDetected {
        /// When the gap was noticed.
        at: DateTime<Utc>,
        /// How it was noticed, for example a sequence number jump.
        reason: String,
    },
}

/// The receiving end of an event subscription.
#[derive(Debug)]
pub struct EventStream {
    receiver: mpsc::Receiver<GatewayEvent>,
}

impl EventStream {
    /// The next event, or `None` when the gateway ended the subscription.
    /// Cancel safe.
    pub async fn recv(&mut self) -> Option<GatewayEvent> {
        self.receiver.recv().await
    }
}

/// Creates a bounded event stream; the gateway keeps the sender.
///
/// # Panics
/// Panics if `capacity` is zero.
#[must_use]
pub fn event_channel(capacity: usize) -> (mpsc::Sender<GatewayEvent>, EventStream) {
    let (sender, receiver) = mpsc::channel(capacity);
    (sender, EventStream { receiver })
}
