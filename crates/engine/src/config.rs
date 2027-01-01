use std::{collections::BTreeMap, time::Duration};

use execution_gateway::Symbol;
use rust_decimal::Decimal;
use thiserror::Error;

/// A configuration value is not usable.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("invalid configuration: {0}")]
pub struct ConfigError(pub String);

/// Limits for one instrument. All are inclusive.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SymbolLimits {
    /// Largest quantity of one order.
    pub max_order_quantity: Decimal,
    /// Largest absolute position, counting every open order as if it filled completely.
    pub max_position: Decimal,
    /// Largest quantity times price of one order.
    pub max_order_notional: Decimal,
    /// Largest distance of a limit price from the reference price, as a fraction (0.05 = 5 %).
    pub price_collar: Decimal,
}

/// Pre-trade limits. An instrument without an entry in `symbols` cannot be traded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RiskLimits {
    /// Limits by instrument.
    pub symbols: BTreeMap<Symbol, SymbolLimits>,
    /// Largest number of orders that are not final, over all instruments.
    pub max_open_orders: usize,
    /// Realised loss (as a positive amount) within one UTC day that trips the kill switch.
    pub daily_loss_limit: Decimal,
    /// The quote currency. Fees in this asset count towards the daily loss.
    pub settlement_asset: String,
    /// A reference price older than this is not used.
    pub reference_max_age: Duration,
}

/// Engine behaviour. [`EngineConfig::new`] gives sensible defaults.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EngineConfig {
    /// Pre-trade limits.
    pub risk: RiskLimits,
    /// Capacity of the command channel.
    pub command_capacity: usize,
    /// Capacity of the broadcast channel for [`EngineUpdate`](crate::EngineUpdate)s.
    pub update_capacity: usize,
    /// After this time without an answer a request counts as "outcome unknown".
    pub request_timeout: Duration,
    /// How long the venue may accept an order after it was created.
    pub accept_window: Duration,
    /// How many times an intent may be sent again after proof that the previous
    /// attempt cannot execute.
    pub max_resends: u32,
    /// No resend if the request is older than this; the price is probably stale.
    pub resend_max_age: Duration,
    /// First delay between status queries; doubles up to `retry_max`.
    pub retry_base: Duration,
    /// Longest delay between status queries.
    pub retry_max: Duration,
    /// Status queries without a usable answer before an order is halted.
    pub max_resolve_attempts: u32,
    /// Cancel requests per user request before giving up.
    pub max_cancel_attempts: u32,
    /// Period of the safety reconciliation that finds silently lost events.
    pub reconcile_interval: Duration,
    /// Largest expected difference between the local and the venue clock.
    pub clock_skew_allowance: Duration,
    /// [`Engine::start`](crate::Engine::start) fails if recovery takes longer.
    pub recovery_timeout: Duration,
}

impl EngineConfig {
    /// Defaults with the given limits.
    #[must_use]
    pub fn new(risk: RiskLimits) -> Self {
        Self {
            risk,
            command_capacity: 64,
            update_capacity: 1024,
            request_timeout: Duration::from_secs(2),
            accept_window: Duration::from_secs(5),
            max_resends: 1,
            resend_max_age: Duration::from_secs(15),
            retry_base: Duration::from_millis(200),
            retry_max: Duration::from_secs(5),
            max_resolve_attempts: 8,
            max_cancel_attempts: 5,
            reconcile_interval: Duration::from_secs(30),
            clock_skew_allowance: Duration::from_secs(5),
            recovery_timeout: Duration::from_secs(120),
        }
    }

    pub(crate) fn validate(&self) -> Result<(), ConfigError> {
        const DAY: Duration = Duration::from_secs(24 * 60 * 60);
        let durations = [
            ("request_timeout", self.request_timeout),
            ("accept_window", self.accept_window),
            ("retry_base", self.retry_base),
            ("retry_max", self.retry_max),
            ("reconcile_interval", self.reconcile_interval),
            ("recovery_timeout", self.recovery_timeout),
            ("reference_max_age", self.risk.reference_max_age),
        ];
        for (name, value) in durations {
            if value.is_zero() || value > DAY {
                return Err(ConfigError(format!("{name} must be between 0 and 24 hours")));
            }
        }
        if self.clock_skew_allowance > DAY || self.resend_max_age > DAY {
            return Err(ConfigError("time allowances must not exceed 24 hours".into()));
        }
        if self.command_capacity == 0 || self.update_capacity == 0 {
            return Err(ConfigError("channel capacities must be positive".into()));
        }
        if self.max_resolve_attempts == 0 || self.max_cancel_attempts == 0 {
            return Err(ConfigError("attempt limits must be positive".into()));
        }
        if self.risk.daily_loss_limit <= Decimal::ZERO {
            return Err(ConfigError("daily_loss_limit must be positive".into()));
        }
        for (symbol, limits) in &self.risk.symbols {
            let all = [
                limits.max_order_quantity,
                limits.max_position,
                limits.max_order_notional,
                limits.price_collar,
            ];
            if all.iter().any(|v| *v <= Decimal::ZERO) {
                return Err(ConfigError(format!("limits of {symbol} must be positive")));
            }
        }
        Ok(())
    }
}
