use chrono::{DateTime, TimeDelta, Utc};
use tokio::time::Instant;

/// Source of UTC time.
#[derive(Debug, Clone, Copy)]
pub enum Clock {
    /// The operating system's clock.
    System,
    /// A clock driven by Tokio's timer, so that tests with paused time are deterministic.
    Virtual {
        /// UTC time at `origin`.
        base: DateTime<Utc>,
        /// The Tokio instant that corresponds to `base`.
        origin: Instant,
    },
}

impl Clock {
    /// Current UTC time.
    #[must_use]
    pub fn now(&self) -> DateTime<Utc> {
        match self {
            Clock::System => Utc::now(),
            Clock::Virtual { base, origin } => {
                let elapsed = Instant::now().saturating_duration_since(*origin);
                TimeDelta::from_std(elapsed)
                    .ok()
                    .and_then(|delta| base.checked_add_signed(delta))
                    .unwrap_or(DateTime::<Utc>::MAX_UTC)
            }
        }
    }
}
