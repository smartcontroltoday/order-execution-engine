//! The fixed workload of the crash tests.

use std::time::Duration;

use execution_gateway::{ExchangeGateway, Side};
use order_engine::{
    Clock, Engine, EngineConfig, IdGenerator, Journal, OrderRequest, StartError, SubmitError,
};
use rust_decimal::Decimal;
use tokio::time::sleep;

use crate::{
    SetupError,
    setup::{limit, market, reference_prices, test_config},
};

/// Engine settings with short delays, for tests that run in real time.
///
/// # Errors
/// Never for the built-in values.
pub fn fast_config() -> Result<EngineConfig, SetupError> {
    Ok(EngineConfig {
        request_timeout: Duration::from_millis(250),
        accept_window: Duration::from_millis(600),
        retry_base: Duration::from_millis(20),
        retry_max: Duration::from_millis(200),
        max_resolve_attempts: 50,
        reconcile_interval: Duration::from_millis(500),
        recovery_timeout: Duration::from_secs(20),
        ..test_config()?
    })
}

/// What a strategy wants to trade, and would submit again after a restart.
fn requests() -> Result<Vec<OrderRequest>, SetupError> {
    let price = Decimal::ONE_HUNDRED;
    Ok(vec![
        limit("buy-1", Side::Buy, Decimal::from(4), price)?,
        limit("sell-1", Side::Sell, Decimal::from(3), price)?,
        market("market-1", Side::Buy, Decimal::from(2))?,
        limit("cancel-me", Side::Buy, Decimal::from(5), Decimal::from(99))?,
    ])
}

/// One life of a trading process: recover, submit the script (again), cancel the last order,
/// wait until everything is final.
///
/// # Errors
/// If the engine fails or the orders do not become final within a minute.
pub async fn run_script<G: ExchangeGateway, J: Journal>(
    config: EngineConfig,
    gateway: G,
    journal: J,
    clock: Clock,
    ids: IdGenerator,
) -> Result<(), SetupError> {
    let engine = Engine::start(config, gateway, journal, clock, ids).await.map_err(|e| {
        let text = match &e {
            StartError::Engine(inner) => format!("engine failed: {inner}"),
            other => other.to_string(),
        };
        SetupError::from(text)
    })?;
    let handle = &engine.handle;
    reference_prices(handle).await?;
    let mut last = None;
    for request in requests()? {
        let id = loop {
            match handle.submit(request.clone()).await {
                Ok(id) => break id,
                Err(SubmitError::NotReady) => sleep(Duration::from_millis(20)).await,
                Err(e) => return Err(e.into()),
            }
        };
        last = Some(id);
    }
    sleep(Duration::from_millis(30)).await;
    if let Some(id) = last {
        // "Already final" is fine: the order may have been filled or canceled before.
        let _ = handle.cancel(&id).await;
    }
    for _ in 0..3_000 {
        let snapshot = handle.snapshot().await?;
        if snapshot.orders.iter().all(|o| o.is_done()) {
            engine.shutdown().await?;
            return Ok(());
        }
        sleep(Duration::from_millis(20)).await;
    }
    Err("the orders did not become final".into())
}
