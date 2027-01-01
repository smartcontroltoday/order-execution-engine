//! A simulated venue for testing order engines.
//!
//! [`SimVenue`] is the venue and, at the same time, an
//! [`ExchangeGateway`](execution_gateway::ExchangeGateway) whose network misbehaves as configured in
//! [`Faults`]. All randomness comes from one seed. With Tokio's paused clock and a
//! single-threaded runtime a run is completely reproducible.
//!
//! [`remote`] serves the same venue over TCP, so that it can outlive an engine process that is
//! killed.

mod config;
mod gateway;
pub mod remote;
mod venue;

pub use config::{Execution, Faults, NextCancel, NextPlace, SimConfig};
pub use venue::{SimError, SimVenue, VenueOrder};
