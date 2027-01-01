//! What survives a crash and what the engine does before it accepts commands again.
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use common::{World, dec, wait_ms};
use execution_gateway::Side;
use fault_harness::limit;
use order_engine::{OrderStatus, RiskRejection, StartError, SubmitError};
use venue_simulator::{Faults, NextPlace};

#[tokio::test(start_paused = true)]
async fn fills_during_the_downtime_are_booked_before_commands_are_possible() {
    let mut w = World::new().await;
    let partly = w.live("a", Side::Buy, "4").await;
    let full = w.live("b", Side::Buy, "2").await;
    let canceled = w.live("c", Side::Buy, "1").await;
    w.engine().cancel(&canceled).await.unwrap();
    w.crash().await;
    w.fill(&partly, "1");
    w.fill(&full, "2");
    wait_ms(60_000).await;
    w.start().await.unwrap();

    // No waiting here: the state must be right as soon as `start` returns.
    assert_eq!(w.position().await, dec("3"));
    assert_eq!(w.status(&partly).await, OrderStatus::PartiallyFilled);
    assert_eq!(w.status(&full).await, OrderStatus::Filled);
    assert_eq!(w.recovery.recovered_fills, 2);
    assert_eq!(w.recovery.reconciled.len(), 3);
    wait_ms(1_000).await;
    assert_eq!(w.status(&canceled).await, OrderStatus::Canceled);
}

#[tokio::test(start_paused = true)]
async fn the_same_request_gives_the_same_order_after_a_restart() {
    let mut w = World::new().await;
    let id = w.live("a", Side::Buy, "4").await;
    assert_eq!(w.submit("a", Side::Buy, "4").await, id);
    w.start().await.unwrap();
    assert_eq!(w.submit("a", Side::Buy, "4").await, id);
    let different = limit("a", Side::Buy, dec("5"), dec("100")).unwrap();
    assert_eq!(w.engine().submit(different).await, Err(SubmitError::RequestIdConflict));
    assert_eq!(w.venue.received_ids().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn an_order_that_was_never_sent_is_closed_and_not_resent() {
    let mut w = World::new().await;
    w.venue.script_place(NextPlace::DropRequest);
    let id = w.submit("a", Side::Buy, "4").await;
    w.start().await.unwrap();
    assert_eq!(w.status(&id).await, OrderStatus::Rejected);
    assert_eq!(
        w.recovery.reconciled,
        [(id.clone(), OrderStatus::PendingNew, OrderStatus::Rejected)]
    );
    assert_eq!(w.engine().snapshot().await.unwrap().orders.len(), 1);
    assert!(w.venue.received_ids().is_empty());
}

#[tokio::test(start_paused = true)]
async fn the_engine_does_not_start_without_the_venue() {
    let mut w = World::new().await;
    w.live("a", Side::Buy, "4").await;
    w.venue.set_faults(Faults { drop_request: 100, ..Faults::none() });
    assert!(matches!(w.start().await, Err(StartError::RecoveryTimeout { last_error: Some(_) })));
}

#[tokio::test(start_paused = true)]
async fn the_kill_switch_cancels_everything_and_survives_a_restart() {
    let mut w = World::new().await;
    let a = w.live("a", Side::Buy, "4").await;
    let b = w.submit("b", Side::Sell, "1").await; // Not acknowledged yet.
    w.engine().trip_kill_switch("operator").await.unwrap();
    wait_ms(1_000).await;
    assert_eq!(w.status(&a).await, OrderStatus::Canceled);
    assert_eq!(w.status(&b).await, OrderStatus::Canceled);

    w.start().await.unwrap();
    let request = limit("c", Side::Buy, dec("1"), dec("100")).unwrap();
    assert_eq!(
        w.engine().submit(request.clone()).await,
        Err(SubmitError::Risk(RiskRejection::KillSwitch("operator".into())))
    );
    w.engine().reset_kill_switch().await.unwrap();
    assert!(w.engine().submit(request).await.is_ok());
    w.start().await.unwrap();
    assert_eq!(w.kill_switch().await, None);
}

#[tokio::test(start_paused = true)]
async fn a_lost_journal_is_noticed() {
    let mut w = World::new().await;
    w.live("a", Side::Buy, "4").await;
    w.crash().await;
    w.delete_journal();
    w.start().await.unwrap();
    assert!(w.kill_switch().await.unwrap().contains("missing in the journal"));
}
