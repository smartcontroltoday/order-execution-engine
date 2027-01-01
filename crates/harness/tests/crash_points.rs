//! The engine dies before and after every single journal write, and again during its
//! recovery. Each combination runs the same script against the same venue.
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use std::{path::Path, sync::Arc};

use common::wait_ms;
use execution_gateway::ExchangeGateway;
use fault_harness::{
    BlockingJournal, CrashPoint, CrashingJournal, When, paused_runtime, run_script, start_time,
    test_config, verify_final,
};
use order_engine::{Clock, IdGenerator, Journal, OrderStatus};
use tokio::{sync::Notify, time::Instant};
use venue_simulator::{Execution, Faults, NextPlace, SimConfig, SimVenue};

const WHEN: [When; 2] = [When::Before, When::After];

fn venue() -> SimVenue {
    let venue = SimVenue::new(SimConfig {
        seed: 7,
        faults: Faults::none(),
        execution: Execution::Random { interval_ms: 10..=200, complete: 100 },
        market_price: rust_decimal::Decimal::ONE_HUNDRED,
        start: start_time(),
    });
    // The first answer is lost and the second request does not arrive, so that the writes
    // for `Unknown`, for the status query and for the resend are crash points as well.
    venue.script_place(NextPlace::DropResponse);
    venue.script_place(NextPlace::DropRequest);
    venue
}

/// Runs one engine life. Returns whether it crashed at the given point.
async fn live(
    venue: &SimVenue,
    path: &Path,
    clock: Clock,
    life: u64,
    point: Option<CrashPoint>,
) -> bool {
    let crashed = Arc::new(Notify::new());
    let signal = crashed.clone();
    let inner = BlockingJournal::open(path).unwrap();
    let journal = CrashingJournal::new(inner, point, move || signal.notify_one());
    let ids = IdGenerator::with_nonce("t", life).unwrap();
    // The engine lives in its own task set; dropping this set is the crash.
    let mut process = tokio::task::JoinSet::new();
    let gateway = venue.clone();
    process.spawn(async move {
        run_script(test_config().unwrap(), gateway, journal, clock, ids).await.unwrap();
    });
    tokio::select! {
        () = crashed.notified() => {}
        result = process.join_next() => {
            result.unwrap().unwrap();
            return false;
        }
    }
    process.shutdown().await;
    wait_ms(1).await; // Lets the runtime drop the engine task, which releases the journal.
    true
}

/// What the world looked like at the moment of a crash.
#[derive(Default)]
struct Windows {
    /// Id persisted, request never sent.
    persisted_not_sent: usize,
    /// Venue has the order, journal does not know.
    sent_not_recorded: usize,
}

fn sweep(second: Option<CrashPoint>, windows: &mut Windows) -> u64 {
    for step in 0.. {
        for when in WHEN {
            let reached = paused_runtime().unwrap().block_on(async {
                let directory = tempfile::tempdir().unwrap();
                let path = directory.path().join("journal.db");
                let venue = venue();
                let clock = Clock::Virtual { base: start_time(), origin: Instant::now() };
                let point = CrashPoint { step, when };
                if !live(&venue, &path, clock, 1, Some(point)).await {
                    return false;
                }
                let state = BlockingJournal::open(&path).unwrap().load().await.unwrap();
                for order in state.orders.iter().filter(|o| o.status == OrderStatus::PendingNew) {
                    if venue.order(&order.client_order_id).is_some() {
                        windows.sent_not_recorded += 1;
                    } else {
                        windows.persisted_not_sent += 1;
                    }
                }
                wait_ms(300).await;
                if second.is_some() {
                    live(&venue, &path, clock, 2, second).await;
                }
                assert!(!live(&venue, &path, clock, 3, None).await);

                let state = BlockingJournal::open(&path).unwrap().load().await.unwrap();
                let orders = with_filled(state.orders, &state.fills);
                verify_final(&orders, &state.fills, &venue)
                    .unwrap_or_else(|e| panic!("crash at {point:?}, then {second:?}: {e}"));
                assert!(venue.open_orders().await.unwrap().is_empty());
                true
            });
            if !reached {
                return step;
            }
        }
    }
    unreachable!()
}

/// The journal stores fills, not their sum.
fn with_filled(
    mut orders: Vec<order_engine::Order>,
    fills: &[execution_gateway::Fill],
) -> Vec<order_engine::Order> {
    for order in &mut orders {
        let own = fills.iter().filter(|f| f.client_order_id == order.client_order_id);
        order.filled = own.map(|f| f.quantity).sum();
    }
    orders
}

#[test]
fn a_crash_at_every_journal_step_creates_no_duplicate_order() {
    let mut windows = Windows::default();
    let steps = sweep(None, &mut windows);
    println!("{steps} journal writes, {} crashes", steps * 2);
    assert!(steps >= 15, "the script became too short: {steps} writes");
    assert!(windows.persisted_not_sent > 0, "never crashed between persisting and sending");
    assert!(windows.sent_not_recorded > 0, "never crashed between sending and recording");
}

#[test]
fn a_second_crash_during_recovery_is_harmless() {
    for step in 0..6 {
        for when in WHEN {
            sweep(Some(CrashPoint { step, when }), &mut Windows::default());
        }
    }
}
