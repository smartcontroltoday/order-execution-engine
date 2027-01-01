//! Runs the engine against the simulated venue, breaks things on purpose and checks the result.

mod case;
mod journals;
mod script;
mod setup;
mod verify;

pub use case::{Case, CaseFailure, CaseReport, run_case, run_case_with};
pub use journals::{BlockingJournal, CrashPoint, CrashingJournal, When};
pub use script::{fast_config, run_script};
pub use setup::{
    limit, market, paused_runtime, quiet_venue, reference_prices, risk_limits, start_time, symbol,
    test_config,
};
pub use verify::{Violation, verify_final, verify_snapshot};

/// An error of the test setup itself, not of the engine.
pub type SetupError = Box<dyn std::error::Error + Send + Sync>;
