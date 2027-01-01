//! Configuration shared by the tests, the crash child and the demo.

use std::{collections::BTreeMap, time::Duration};

use chrono::{DateTime, TimeZone, Utc};
use execution_gateway::{OrderKind, Side, Symbol, TimeInForce};
use order_engine::{
    CommandError, EngineConfig, EngineHandle, OrderRequest, RequestId, RiskLimits, SymbolLimits,
};
use rust_decimal::Decimal;
use tokio::runtime::{Builder, Runtime};
use venue_simulator::{Execution, Faults, SimConfig, SimVenue};

use crate::SetupError;

const SYMBOLS: [&str; 2] = ["BTCUSDT", "ETHUSDT"];

/// Name of a test instrument; the number wraps around.
///
/// # Errors
/// Never for the built-in names.
pub fn symbol(index: usize) -> Result<Symbol, SetupError> {
    Ok(Symbol::new(SYMBOLS[index % SYMBOLS.len()])?)
}

/// Start of simulated time.
#[must_use]
pub fn start_time() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 1, 5, 12, 0, 0).single().unwrap_or_default()
}

/// Single-threaded runtime with a paused clock: reproducible, and waiting costs no time.
///
/// # Errors
/// If the operating system refuses the resources.
pub fn paused_runtime() -> std::io::Result<Runtime> {
    Builder::new_current_thread().enable_all().start_paused(true).build()
}

/// Limits that the scripted orders respect. The reference price is 100.
///
/// # Errors
/// Never for the built-in names.
pub fn risk_limits() -> Result<RiskLimits, SetupError> {
    let limits = SymbolLimits {
        max_order_quantity: Decimal::from(10),
        max_position: Decimal::from(50),
        max_order_notional: Decimal::from(2_000),
        price_collar: Decimal::new(5, 2),
    };
    let symbols = (0..SYMBOLS.len())
        .map(|i| Ok((symbol(i)?, limits.clone())))
        .collect::<Result<BTreeMap<_, _>, SetupError>>()?;
    Ok(RiskLimits {
        symbols,
        max_open_orders: 20,
        daily_loss_limit: Decimal::from(1_000_000),
        settlement_asset: "USDT".into(),
        reference_max_age: Duration::from_secs(3_600),
    })
}

/// Engine defaults with [`risk_limits`].
///
/// # Errors
/// Never for the built-in names.
pub fn test_config() -> Result<EngineConfig, SetupError> {
    Ok(EngineConfig::new(risk_limits()?))
}

/// Tells the engine that every instrument trades at 100.
///
/// # Errors
/// If the engine has stopped.
pub async fn reference_prices(engine: &EngineHandle) -> Result<(), CommandError> {
    for name in SYMBOLS {
        let symbol = Symbol::new(name).map_err(|_| CommandError::UnknownOrder)?;
        engine.set_reference_price(symbol, Decimal::ONE_HUNDRED).await?;
    }
    Ok(())
}

/// A venue on a perfect network that fills limit orders only on command.
#[must_use]
pub fn quiet_venue(seed: u64) -> SimVenue {
    SimVenue::new(SimConfig {
        seed,
        faults: Faults::none(),
        execution: Execution::Manual,
        market_price: Decimal::ONE_HUNDRED,
        start: start_time(),
    })
}

/// A good-till-canceled limit order in the first instrument.
///
/// # Errors
/// If the request id is invalid.
pub fn limit(
    request_id: &str,
    side: Side,
    quantity: Decimal,
    price: Decimal,
) -> Result<OrderRequest, SetupError> {
    Ok(OrderRequest {
        request_id: RequestId::new(request_id)?,
        symbol: symbol(0)?,
        side,
        kind: OrderKind::Limit { price },
        quantity,
        time_in_force: TimeInForce::Gtc,
    })
}

/// A market order in the first instrument.
///
/// # Errors
/// If the request id is invalid.
pub fn market(request_id: &str, side: Side, quantity: Decimal) -> Result<OrderRequest, SetupError> {
    let price = Decimal::ONE_HUNDRED;
    Ok(OrderRequest { kind: OrderKind::Market, ..limit(request_id, side, quantity, price)? })
}

/// The fixed workload of the crash tests: what a strategy would submit again after a restart.
/// The last order is meant to be canceled.
///
/// # Errors
/// Never for the built-in values.
pub fn script() -> Result<Vec<OrderRequest>, SetupError> {
    let price = Decimal::ONE_HUNDRED;
    Ok(vec![
        limit("buy-1", Side::Buy, Decimal::from(4), price)?,
        limit("sell-1", Side::Sell, Decimal::from(3), price)?,
        market("market-1", Side::Buy, Decimal::from(2))?,
        limit("cancel-me", Side::Buy, Decimal::from(5), Decimal::from(99))?,
    ])
}
