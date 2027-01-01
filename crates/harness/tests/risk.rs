//! Every pre-trade limit, through the public interface.
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use std::time::Duration;

use common::{World, btc, dec, wait_ms};
use execution_gateway::{OrderKind, Side, Symbol};
use fault_harness::{limit, market, test_config};
use order_engine::{CommandError, OrderRequest, OrderStatus, RiskRejection, SubmitError};
use rust_decimal::Decimal;

async fn refusal(w: &World, request: OrderRequest) -> RiskRejection {
    match w.engine().submit(request).await {
        Err(SubmitError::Risk(rejection)) => rejection,
        other => panic!("expected a risk rejection, got {other:?}"),
    }
}

fn buy(name: &str, quantity: &str, price: &str) -> OrderRequest {
    limit(name, Side::Buy, dec(quantity), dec(price)).unwrap()
}

#[tokio::test(start_paused = true)]
async fn limits_are_inclusive() {
    let w = World::new().await;
    assert!(w.engine().submit(buy("a", "10", "105")).await.is_ok());
    assert!(w.engine().submit(buy("b", "10", "95")).await.is_ok());
}

#[tokio::test(start_paused = true)]
async fn single_order_limits() {
    let mut config = test_config().unwrap();
    config.risk.symbols.get_mut(&btc()).unwrap().max_order_notional = dec("500");
    let w = World::with_config(config).await;
    use RiskRejection as R;
    assert!(matches!(refusal(&w, buy("a", "10.0001", "1")).await, R::OrderQuantity { .. }));
    assert!(matches!(refusal(&w, buy("a", "5.0001", "100")).await, R::Notional { .. }));
    assert!(matches!(refusal(&w, buy("a", "1", "105.01")).await, R::PriceCollar { .. }));
    assert!(matches!(refusal(&w, buy("a", "1", "94.99")).await, R::PriceCollar { .. }));
    assert_eq!(refusal(&w, buy("a", "0", "100")).await, R::NotPositive);
    assert_eq!(refusal(&w, buy("a", "1", "-1")).await, R::NotPositive);
    // Market orders are valued at the upper end of the collar: 4.8 x 105 = 504.
    let order = market("a", Side::Buy, dec("4.8")).unwrap();
    assert!(matches!(refusal(&w, order).await, R::Notional { .. }));
    let other = Symbol::new("DOGEUSDT").unwrap();
    let request = OrderRequest { symbol: other.clone(), ..buy("a", "1", "100") };
    assert_eq!(refusal(&w, request).await, R::UnknownSymbol(other));
    // A refused request leaves no trace and can be submitted again.
    assert!(w.engine().snapshot().await.unwrap().orders.is_empty());
    assert!(w.engine().submit(buy("a", "1", "100")).await.is_ok());
}

#[tokio::test(start_paused = true)]
async fn the_reference_price_must_be_recent() {
    let w = World::new().await;
    wait_ms(3_601_000).await;
    assert_eq!(refusal(&w, buy("a", "1", "100")).await, RiskRejection::NoReferencePrice(btc()));
    w.engine().set_reference_price(btc(), dec("200")).await.unwrap();
    assert!(matches!(refusal(&w, buy("a", "1", "100")).await, RiskRejection::PriceCollar { .. }));
    assert_eq!(
        w.engine().set_reference_price(btc(), Decimal::ZERO).await,
        Err(CommandError::InvalidPrice)
    );
}

#[tokio::test(start_paused = true)]
async fn the_position_limit_counts_open_orders() {
    let w = World::new().await;
    for n in 0..5 {
        w.submit(&format!("b{n}"), Side::Buy, "10").await;
    }
    assert_eq!(
        refusal(&w, buy("more", "0.1", "100")).await,
        RiskRejection::Position { worst_case: dec("50.1"), limit: dec("50") }
    );
    // The other side has its own worst case and is still free.
    w.submit("s", Side::Sell, "10").await;
    w.engine().cancel_all().await.unwrap();
    wait_ms(1_000).await;
    assert!(w.engine().submit(buy("again", "10", "100")).await.is_ok());
}

#[tokio::test(start_paused = true)]
async fn the_number_of_open_orders_is_limited() {
    let mut config = test_config().unwrap();
    config.risk.max_open_orders = 2;
    let w = World::with_config(config).await;
    let first = w.live("a", Side::Buy, "1").await;
    w.submit("b", Side::Buy, "1").await;
    assert_eq!(
        refusal(&w, buy("c", "1", "100")).await,
        RiskRejection::OpenOrders { open: 2, limit: 2 }
    );
    w.fill(&first, "1");
    wait_ms(50).await;
    assert!(w.engine().submit(buy("c", "1", "100")).await.is_ok());
}

#[tokio::test(start_paused = true)]
async fn the_daily_loss_limit_trips_the_kill_switch() {
    let mut config = test_config().unwrap();
    config.risk.daily_loss_limit = dec("20");
    let w = World::with_config(config).await;
    let long = w.live("a", Side::Buy, "10").await;
    w.fill(&long, "10"); // Fee 1.
    let resting = w.live("rest", Side::Buy, "1").await;
    let exit = w.live("b", Side::Sell, "5").await;
    // Loses 5 x 4 = 20 plus fees.
    w.venue.fill(&exit, dec("5"), dec("96")).unwrap();
    wait_ms(1_000).await;
    assert!(w.kill_switch().await.unwrap().contains("daily loss"));
    assert_eq!(w.status(&resting).await, OrderStatus::Canceled);

    // After a manual reset only orders that reduce the position are allowed that day.
    w.engine().reset_kill_switch().await.unwrap();
    assert!(matches!(refusal(&w, buy("c", "1", "100")).await, RiskRejection::DailyLoss { .. }));
    let flip = limit("d", Side::Sell, dec("5.1"), dec("100")).unwrap();
    assert!(matches!(refusal(&w, flip).await, RiskRejection::DailyLoss { .. }));
    let reduce = limit("e", Side::Sell, dec("5"), dec("100")).unwrap();
    let id = w.engine().submit(reduce).await.unwrap();
    w.engine().cancel(&id).await.unwrap();

    tokio::time::sleep(Duration::from_secs(12 * 3_600)).await;
    w.engine().set_reference_price(btc(), dec("100")).await.unwrap();
    assert!(w.engine().submit(buy("f", "1", "100")).await.is_ok());
}

#[tokio::test(start_paused = true)]
async fn market_orders_need_a_reference_price() {
    let w = World::new().await;
    wait_ms(3_601_000).await;
    let order = market("m", Side::Buy, dec("1")).unwrap();
    assert_eq!(order.kind, OrderKind::Market);
    assert_eq!(refusal(&w, order).await, RiskRejection::NoReferencePrice(btc()));
}
