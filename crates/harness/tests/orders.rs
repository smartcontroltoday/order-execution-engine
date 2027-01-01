//! Life of an order on a network that misbehaves in one chosen way.
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use std::{sync::Arc, time::Duration};

use chrono::{DateTime, Utc};
use common::{World, btc, dec, fake_fill, wait_ms};
use execution_gateway::{
    CancelError, ClientOrderId, EventStream, ExchangeGateway, Fill, GatewayEvent, NewOrder,
    OrderReport, PlaceError, QueryError, QueryOutcome, Side, SubscribeError,
};
use fault_harness::{limit, market};
use order_engine::{CommandError, EngineUpdate, OrderStatus, RiskRejection, SubmitError};
use rust_decimal::Decimal;
use venue_simulator::{NextCancel, NextPlace, SimVenue};

#[tokio::test(start_paused = true)]
async fn fills_update_order_position_and_pnl() {
    let w = World::new().await;
    let buy = w.live("a", Side::Buy, "4").await;
    w.fill(&buy, "1");
    wait_ms(50).await;
    assert_eq!(w.status(&buy).await, OrderStatus::PartiallyFilled);
    w.fill(&buy, "3");
    let sell = w.submit("b", Side::Sell, "2").await;
    wait_ms(50).await;
    assert_eq!(w.status(&buy).await, OrderStatus::Filled);
    w.venue.fill(&sell, dec("2"), dec("103")).unwrap();
    wait_ms(50).await;

    let snapshot = w.engine().snapshot().await.unwrap();
    let position = &snapshot.positions[&btc()];
    assert_eq!(position.quantity(), dec("2"));
    assert_eq!(position.average_price(), Some(dec("100")));
    assert_eq!(position.realized_pnl(), dec("6"));
    // 0.1 % of 400 and of 206.
    assert_eq!(position.commissions()["USDT"], dec("0.606"));
    assert_eq!(snapshot.daily_pnl, dec("5.394"));
}

#[tokio::test(start_paused = true)]
async fn a_duplicated_fill_counts_once() {
    let w = World::new().await;
    let id = w.live("a", Side::Buy, "4").await;
    let fill = w.fill(&id, "1");
    w.venue.inject(GatewayEvent::Fill(fill.clone())).await;
    w.venue.inject(GatewayEvent::Fill(fill)).await;
    wait_ms(50).await;
    assert_eq!(w.order(&id).await.filled, dec("1"));
    assert_eq!(w.position().await, dec("1"));
    assert_eq!(w.kill_switch().await, None);
}

#[tokio::test(start_paused = true)]
async fn a_fill_may_overtake_the_acknowledgement() {
    let w = World::new().await;
    w.venue.script_place(NextPlace::DropResponse);
    let id = w.submit("a", Side::Buy, "4").await;
    wait_ms(6).await; // The venue has the order, the engine has heard nothing.
    w.venue.inject(GatewayEvent::Fill(w.venue.fill(&id, dec("4"), dec("100")).unwrap())).await;
    wait_ms(1).await;
    assert_eq!(w.status(&id).await, OrderStatus::Filled);
    wait_ms(10_000).await; // The timeout of the place request must not reopen it.
    assert_eq!(w.status(&id).await, OrderStatus::Filled);
    assert_eq!(w.venue.received_ids().len(), 1);
}

// ---------------------------------------------------------------- cancel

#[tokio::test(start_paused = true)]
async fn a_fill_before_the_cancel_acknowledgement_is_not_lost() {
    let w = World::new().await;
    let id = w.live("a", Side::Buy, "4").await;
    w.venue.script_cancel(NextCancel::Delay(Duration::from_millis(500)));
    w.engine().cancel(&id).await.unwrap();
    assert_eq!(w.status(&id).await, OrderStatus::PendingCancel);
    w.fill(&id, "1.5");
    wait_ms(100).await;
    let order = w.order(&id).await;
    assert_eq!((order.status, order.filled), (OrderStatus::PendingCancel, dec("1.5")));
    wait_ms(1_000).await;
    let order = w.order(&id).await;
    assert_eq!((order.status, order.filled), (OrderStatus::Canceled, dec("1.5")));
    assert_eq!(w.position().await, dec("1.5"));
}

#[tokio::test(start_paused = true)]
async fn a_fill_event_after_the_cancel_acknowledgement_is_not_lost() {
    let w = World::new().await;
    let id = w.live("a", Side::Buy, "4").await;
    // The fill happens first, but its event comes after the acknowledgement.
    w.venue.mute_events(true);
    let fill = w.fill(&id, "1.5");
    w.engine().cancel(&id).await.unwrap();
    wait_ms(11).await;
    assert_eq!(w.status(&id).await, OrderStatus::Canceled);
    w.venue.inject(GatewayEvent::Fill(fill)).await;
    wait_ms(1).await;
    let order = w.order(&id).await;
    assert_eq!((order.status, order.filled), (OrderStatus::Canceled, dec("1.5")));
    assert_eq!(w.position().await, dec("1.5"));
}

#[tokio::test(start_paused = true)]
async fn a_cancel_acknowledgement_reveals_a_lost_fill() {
    let w = World::new().await;
    let id = w.live("a", Side::Buy, "4").await;
    w.venue.mute_events(true);
    w.fill(&id, "1.5");
    w.engine().cancel(&id).await.unwrap();
    wait_ms(100).await; // The cumulative quantity in the answer makes the engine fetch trades.
    assert_eq!(w.order(&id).await.filled, dec("1.5"));
    assert_eq!(w.position().await, dec("1.5"));
}

#[tokio::test(start_paused = true)]
async fn a_complete_fill_wins_against_the_cancel() {
    let w = World::new().await;
    let id = w.live("a", Side::Buy, "4").await;
    w.venue.script_cancel(NextCancel::Delay(Duration::from_millis(500)));
    w.engine().cancel(&id).await.unwrap();
    w.fill(&id, "4");
    wait_ms(1_000).await;
    assert_eq!(w.status(&id).await, OrderStatus::Filled);
    assert_eq!(w.engine().cancel(&id).await, Err(CommandError::AlreadyFinal(OrderStatus::Filled)));
}

#[tokio::test(start_paused = true)]
async fn a_cancel_before_the_acknowledgement_waits_for_it() {
    let w = World::new().await;
    let id = w.submit("a", Side::Buy, "4").await;
    w.engine().cancel(&id).await.unwrap();
    assert_eq!(w.status(&id).await, OrderStatus::PendingNew);
    wait_ms(100).await;
    assert_eq!(w.status(&id).await, OrderStatus::Canceled);
}

#[tokio::test(start_paused = true)]
async fn a_cancel_with_a_lost_answer_is_looked_up() {
    let w = World::new().await;
    let id = w.live("a", Side::Buy, "4").await;
    w.venue.mute_events(true);
    w.venue.script_cancel(NextCancel::DropResponse);
    w.engine().cancel(&id).await.unwrap();
    wait_ms(3_000).await;
    assert_eq!(w.status(&id).await, OrderStatus::Canceled);
}

#[tokio::test(start_paused = true)]
async fn a_lost_cancel_is_repeated() {
    for lost in [NextCancel::DropRequest, NextCancel::NotSent] {
        let w = World::new().await;
        let id = w.live("a", Side::Buy, "4").await;
        w.venue.script_cancel(lost);
        w.engine().cancel(&id).await.unwrap();
        wait_ms(5_000).await;
        assert_eq!(w.status(&id).await, OrderStatus::Canceled, "{lost:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_cancel_that_never_works_is_reported() {
    let w = World::new().await;
    let id = w.live("a", Side::Buy, "4").await;
    for _ in 0..w.config.max_cancel_attempts {
        w.venue.script_cancel(NextCancel::DropRequest);
    }
    let mut updates = w.engine().updates();
    w.engine().cancel(&id).await.unwrap();
    wait_ms(60_000).await;
    let mut failed = false;
    while let Ok(update) = updates.try_recv() {
        failed |= update == EngineUpdate::CancelFailed(id.clone());
    }
    assert!(failed);
    assert_eq!(w.status(&id).await, OrderStatus::New);
}

// ---------------------------------------------------------------- timeouts of the place request

#[tokio::test(start_paused = true)]
async fn an_accepted_order_with_a_lost_answer_is_found_and_not_resent() {
    let w = World::new().await;
    w.venue.mute_events(true);
    w.venue.script_place(NextPlace::DropResponse);
    let id = w.submit("a", Side::Buy, "4").await;
    let mut updates = w.engine().updates();
    wait_ms(30_000).await;
    let Ok(EngineUpdate::Order(first)) = updates.try_recv() else { panic!("no update") };
    assert_eq!(first.status, OrderStatus::Unknown);
    assert_eq!(w.status(&id).await, OrderStatus::New);
    assert_eq!(w.venue.received_ids(), [id]);
}

#[tokio::test(start_paused = true)]
async fn a_late_order_is_found_and_not_resent() {
    let w = World::new().await;
    w.venue.mute_events(true);
    // The engine gives up after 2 s; the venue accepts orders for 5 s.
    w.venue.script_place(NextPlace::Delay(Duration::from_millis(4_500)));
    let id = w.submit("a", Side::Buy, "4").await;
    wait_ms(4_000).await;
    assert_eq!(w.status(&id).await, OrderStatus::Unknown);
    wait_ms(30_000).await;
    assert_eq!(w.status(&id).await, OrderStatus::New);
    assert_eq!(w.venue.received_ids(), [id]);
}

#[tokio::test(start_paused = true)]
async fn a_lost_order_is_resent_with_a_new_id_only_after_proof() {
    let w = World::new().await;
    w.venue.script_place(NextPlace::DropRequest);
    let first = w.submit("a", Side::Buy, "4").await;
    wait_ms(4_990).await;
    let orders = w.engine().snapshot().await.unwrap().orders;
    assert_eq!(orders.len(), 1, "resent while the first attempt could still arrive");
    assert_eq!(orders[0].status, OrderStatus::Unknown);

    wait_ms(5_000).await;
    let orders = w.engine().snapshot().await.unwrap().orders;
    assert_eq!(orders.len(), 2);
    assert_eq!(w.status(&first).await, OrderStatus::Rejected);
    let second = orders.iter().find(|o| o.client_order_id != first).unwrap();
    assert_eq!((second.attempt, second.status), (1, OrderStatus::New));
    assert_eq!(second.request, orders.iter().find(|o| o.attempt == 0).unwrap().request);
    assert_eq!(w.venue.received_ids(), std::slice::from_ref(&second.client_order_id));

    // Canceling through the old id reaches the current attempt.
    w.engine().cancel(&first).await.unwrap();
    wait_ms(50).await;
    assert_eq!(w.status(&second.client_order_id).await, OrderStatus::Canceled);
}

#[tokio::test(start_paused = true)]
async fn resends_are_limited() {
    let w = World::new().await;
    w.venue.script_place(NextPlace::NotSent);
    w.venue.script_place(NextPlace::NotSent);
    w.submit("a", Side::Buy, "4").await;
    wait_ms(30_000).await;
    let orders = w.engine().snapshot().await.unwrap().orders;
    assert_eq!(orders.len(), 2);
    assert!(orders.iter().all(|o| o.status == OrderStatus::Rejected));
    assert!(w.venue.received_ids().is_empty());
}

#[tokio::test(start_paused = true)]
async fn an_unwanted_order_is_not_resent() {
    let w = World::new().await;
    w.venue.script_place(NextPlace::DropRequest);
    let id = w.submit("a", Side::Buy, "4").await;
    w.engine().cancel(&id).await.unwrap();
    wait_ms(30_000).await;
    assert_eq!(w.engine().snapshot().await.unwrap().orders.len(), 1);
    assert_eq!(w.status(&id).await, OrderStatus::Rejected);
}

#[tokio::test(start_paused = true)]
async fn a_refused_order_is_closed_and_not_resent() {
    let w = World::new().await;
    w.venue.script_place(NextPlace::Reject("insufficient balance".into()));
    let id = w.submit("a", Side::Buy, "4").await;
    wait_ms(30_000).await;
    let order = w.order(&id).await;
    assert_eq!(order.status, OrderStatus::Rejected);
    assert_eq!(order.reason.as_deref(), Some("insufficient balance"));
    assert_eq!(w.engine().snapshot().await.unwrap().orders.len(), 1);
}

/// A venue that cannot prove that an unknown order will never execute.
struct NoProof(Arc<SimVenue>);

impl ExchangeGateway for NoProof {
    async fn place(&self, order: NewOrder) -> Result<OrderReport, PlaceError> {
        self.0.place(order).await
    }
    async fn cancel(&self, id: &ClientOrderId) -> Result<OrderReport, CancelError> {
        self.0.cancel(id).await
    }
    async fn query(&self, id: &ClientOrderId) -> Result<QueryOutcome, QueryError> {
        Ok(match self.0.query(id).await? {
            QueryOutcome::NotFound { .. } => QueryOutcome::NotFound { complete_up_to: None },
            found => found,
        })
    }
    async fn open_orders(&self) -> Result<Vec<OrderReport>, QueryError> {
        self.0.open_orders().await
    }
    async fn trades_since(&self, since: DateTime<Utc>) -> Result<Vec<Fill>, QueryError> {
        self.0.trades_since(since).await
    }
    async fn subscribe(&self) -> Result<EventStream, SubscribeError> {
        self.0.subscribe().await
    }
}

#[tokio::test(start_paused = true)]
async fn without_proof_the_order_is_halted_and_never_resent() {
    let mut w = World::new().await;
    let gateway = NoProof(Arc::new(w.venue.clone()));
    w.start_with(gateway).await.unwrap();
    w.venue.script_place(NextPlace::DropRequest);
    let id = w.submit("a", Side::Buy, "10").await;
    wait_ms(600_000).await;
    let snapshot = w.engine().snapshot().await.unwrap();
    assert_eq!(snapshot.orders.len(), 1);
    assert_eq!(snapshot.orders[0].status, OrderStatus::Unknown);
    assert!(snapshot.orders[0].halted.is_some());

    // Its quantity still counts: 10 unknown + 4 x 10 reach the limit of 50.
    for n in 0..4 {
        w.submit(&format!("b{n}"), Side::Buy, "10").await;
    }
    let more = limit("c", Side::Buy, dec("1"), dec("100")).unwrap();
    assert!(matches!(
        w.engine().submit(more).await,
        Err(SubmitError::Risk(RiskRejection::Position { .. }))
    ));

    // Evidence from the venue releases it.
    w.venue.inject(GatewayEvent::Fill(fake_fill(&id, "x1", Side::Buy, "10"))).await;
    wait_ms(1).await;
    let order = w.order(&id).await;
    assert_eq!((order.status, order.halted), (OrderStatus::Filled, None));
}

// ---------------------------------------------------------------- event stream

#[tokio::test(start_paused = true)]
async fn an_outage_blocks_new_orders_and_is_reconciled() {
    let w = World::new().await;
    let id = w.live("a", Side::Buy, "4").await;
    w.venue.disconnect().await;
    w.fill(&id, "3");
    wait_ms(100).await;
    assert_eq!(w.order(&id).await.filled, Decimal::ZERO);
    let request = limit("b", Side::Buy, dec("1"), dec("100")).unwrap();
    assert_eq!(w.engine().submit(request.clone()).await, Err(SubmitError::NotReady));

    w.venue.reconnect().await;
    wait_ms(100).await;
    assert_eq!(w.order(&id).await.filled, dec("3"));
    assert!(w.engine().submit(request).await.is_ok());
}

#[tokio::test(start_paused = true)]
async fn an_announced_gap_is_reconciled() {
    let w = World::new().await;
    let id = w.live("a", Side::Buy, "4").await;
    w.venue.mute_events(true);
    w.fill(&id, "3");
    let gap = GatewayEvent::GapDetected { at: w.venue.now(), reason: "sequence jump".into() };
    w.venue.inject(gap).await;
    wait_ms(100).await;
    assert_eq!(w.order(&id).await.filled, dec("3"));
}

#[tokio::test(start_paused = true)]
async fn silently_lost_events_are_found_by_the_periodic_check() {
    let w = World::new().await;
    let id = w.live("a", Side::Buy, "4").await;
    w.venue.mute_events(true);
    w.fill(&id, "4");
    wait_ms(1_000).await;
    assert_eq!(w.status(&id).await, OrderStatus::New);
    wait_ms(31_000).await;
    assert_eq!(w.status(&id).await, OrderStatus::Filled);
    assert_eq!(w.position().await, dec("4"));
}

#[tokio::test(start_paused = true)]
async fn an_ended_stream_is_opened_again() {
    let w = World::new().await;
    let id = w.live("a", Side::Buy, "4").await;
    w.venue.end_stream();
    w.fill(&id, "1");
    wait_ms(1_000).await;
    assert_eq!(w.order(&id).await.filled, dec("1"));
    w.fill(&id, "1");
    wait_ms(50).await;
    assert_eq!(w.order(&id).await.filled, dec("2"));
}

// ---------------------------------------------------------------- contradictions

#[tokio::test(start_paused = true)]
async fn impossible_fills_are_quarantined_and_stop_trading() {
    let cases = [
        ("1", Side::Buy, "2", "different content"), // Trade 1 was a fill of 1.
        ("x", Side::Buy, "3.5", "exceed the order quantity"),
        ("x", Side::Sell, "1", "side differs"),
        ("x", Side::Buy, "0", "must be positive"),
    ];
    for (trade, side, quantity, expected) in cases {
        let mut w = World::new().await;
        let id = w.live("a", Side::Buy, "4").await;
        w.fill(&id, "1");
        wait_ms(50).await;
        let bad = fake_fill(&id, trade, side, quantity);
        w.venue.inject(GatewayEvent::Fill(bad.clone())).await;
        w.venue.inject(GatewayEvent::Fill(bad)).await;
        wait_ms(100).await;
        assert_eq!(w.position().await, dec("1"), "{expected}");
        let reason = w.kill_switch().await.unwrap();
        assert!(reason.contains(expected), "{reason}");
        // The kill switch cancels what is open.
        assert_eq!(w.status(&id).await, OrderStatus::Canceled);
        w.crash().await;
        assert_eq!(w.journal().anomalies().unwrap().len(), 1);
    }
}

#[tokio::test(start_paused = true)]
async fn a_fill_of_a_rejected_order_is_booked_and_stops_trading() {
    let w = World::new().await;
    w.venue.script_place(NextPlace::Reject("no".into()));
    let id = w.submit("a", Side::Buy, "4").await;
    wait_ms(50).await;
    w.venue.inject(GatewayEvent::Fill(fake_fill(&id, "x", Side::Buy, "1"))).await;
    wait_ms(1).await;
    assert_eq!(w.position().await, dec("1"));
    assert!(w.kill_switch().await.unwrap().contains("rejected order"));
}

#[tokio::test(start_paused = true)]
async fn orders_of_other_programs_are_ignored() {
    let w = World::new().await;
    let foreign = ClientOrderId::new("web:manual.1").unwrap();
    w.venue.inject(GatewayEvent::Fill(fake_fill(&foreign, "x", Side::Buy, "1"))).await;
    wait_ms(50).await;
    assert_eq!(w.position().await, Decimal::ZERO);
    assert_eq!(w.kill_switch().await, None);
}

// ---------------------------------------------------------------- market orders

#[tokio::test(start_paused = true)]
async fn a_market_order_fills_at_once() {
    let w = World::new().await;
    let id = w.engine().submit(market("m", Side::Sell, dec("2")).unwrap()).await.unwrap();
    wait_ms(50).await;
    assert_eq!(w.status(&id).await, OrderStatus::Filled);
    assert_eq!(w.position().await, dec("-2"));
}
