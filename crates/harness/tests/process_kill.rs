//! A real process is killed with SIGKILL at every journal write. The venue lives in the test
//! process and survives. Uses real time, a real file with disk syncs and TCP.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::{
    net::SocketAddr,
    path::Path,
    process::Stdio,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use chrono::Utc;
use fault_harness::{BlockingJournal, verify_final};
use order_engine::{Journal, Order, OrderStatus};
use rust_decimal::Decimal;
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    net::TcpListener,
    process::{Child, Command},
    time::{sleep, timeout},
};
use venue_simulator::{Execution, Faults, NextPlace, SimConfig, SimVenue, remote};

async fn venue() -> (SimVenue, SocketAddr) {
    let venue = SimVenue::new(SimConfig {
        seed: 11,
        faults: Faults::none(),
        execution: Execution::Random { interval_ms: 5..=60, complete: 100 },
        market_price: Decimal::ONE_HUNDRED,
        start: Utc::now(),
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(remote::serve(venue.clone(), listener));
    (venue, address)
}

fn spawn(journal: &Path, address: SocketAddr, point: &[String]) -> Child {
    Command::new(env!("CARGO_BIN_EXE_crash_child"))
        .arg(journal)
        .arg(address.to_string())
        .args(point)
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap()
}

/// Waits for the child's verdict. At a crash point, kills it.
async fn finish_or_kill(mut child: Child) -> bool {
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let line = timeout(Duration::from_secs(60), lines.next_line()).await.unwrap().unwrap();
    match line.as_deref() {
        Some("CRASHPOINT") => {
            kill(child).await;
            true
        }
        Some("DONE") => {
            assert!(child.wait().await.unwrap().success());
            false
        }
        other => panic!("unexpected output of the child: {other:?}"),
    }
}

/// SIGKILL: no destructor, no flush, no shutdown hook.
async fn kill(mut child: Child) {
    child.kill().await.unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        assert_eq!(child.wait().await.unwrap().signal(), Some(9));
    }
}

async fn journal_state(path: &Path) -> (Vec<Order>, Vec<execution_gateway::Fill>) {
    let state = BlockingJournal::open(path).unwrap().load().await.unwrap();
    let mut orders = state.orders;
    for order in &mut orders {
        let own = state.fills.iter().filter(|f| f.client_order_id == order.client_order_id);
        order.filled = own.map(|f| f.quantity).sum();
    }
    (orders, state.fills)
}

/// Kills the process at one point and lets a second one finish. Returns whether the point exists.
async fn kill_at(when: &str, step: usize) -> bool {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("journal.db");
    let (venue, address) = venue().await;
    venue.script_place(NextPlace::DropResponse);
    let point = [when.to_owned(), step.to_string()];
    if !finish_or_kill(spawn(&path, address, &point)).await {
        return false;
    }
    assert!(!finish_or_kill(spawn(&path, address, &[])).await);
    let (orders, fills) = journal_state(&path).await;
    verify_final(&orders, &fills, &venue)
        .unwrap_or_else(|e| panic!("SIGKILL {when} journal write {step}: {e}"));
    true
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sigkill_at_every_journal_step_creates_no_duplicate_order() {
    // Steps are taken from a counter by a few workers until one runs past the end.
    let next = Arc::new(AtomicUsize::new(0));
    let killed = Arc::new(AtomicUsize::new(0));
    let mut workers = tokio::task::JoinSet::new();
    for _ in 0..4 {
        let (next, killed) = (next.clone(), killed.clone());
        workers.spawn(async move {
            loop {
                let step = next.fetch_add(1, Ordering::SeqCst);
                let before = kill_at("before", step).await;
                let after = kill_at("after", step).await;
                killed.fetch_add(usize::from(before) + usize::from(after), Ordering::SeqCst);
                if !before && !after {
                    return;
                }
            }
        });
    }
    while let Some(result) = workers.join_next().await {
        result.unwrap();
    }
    let killed = killed.load(Ordering::SeqCst);
    println!("killed {killed} processes");
    assert!(killed >= 30, "only {killed} crash points were reached");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sigkill_while_the_request_is_in_flight_creates_no_duplicate_order() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("journal.db");
    let (venue, address) = venue().await;
    venue.script_place(NextPlace::DropResponse);
    let child = spawn(&path, address, &[]);
    while venue.accepted_orders().is_empty() {
        sleep(Duration::from_millis(1)).await;
    }
    kill(child).await;

    let (orders, _) = journal_state(&path).await;
    let first = venue.accepted_orders()[0].request.client_order_id.clone();
    let known = orders.iter().find(|o| o.client_order_id == first);
    assert!(known.is_some(), "the id was sent before it was persisted");
    println!("state in the journal: {}", known.map_or(OrderStatus::Unknown, |o| o.status));

    assert!(!finish_or_kill(spawn(&path, address, &[])).await);
    let (orders, fills) = journal_state(&path).await;
    verify_final(&orders, &fills, &venue).unwrap();
}
