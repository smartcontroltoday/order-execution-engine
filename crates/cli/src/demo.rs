//! A narrated tour on simulated time. The output is the same on every run.

use std::{path::Path, time::Duration};

use execution_gateway::{ClientOrderId, Side};
use fault_harness::{
    BlockingJournal, SetupError, limit, paused_runtime, quiet_venue, reference_prices, start_time,
    symbol, test_config,
};
use order_engine::{Clock, Engine, EngineUpdate, IdGenerator, OrderStatus, RunningEngine};
use rust_decimal::Decimal;
use tokio::{
    sync::broadcast::error::RecvError,
    time::{Instant, sleep},
};
use venue_simulator::{NextCancel, NextPlace, SimVenue};

pub fn run() -> Result<(), SetupError> {
    let directory = tempfile::tempdir()?;
    paused_runtime()?.block_on(tour(&directory.path().join("journal.db")))
}

fn title(text: &str) {
    println!("\n== {text}");
}

async fn wait(ms: u64) {
    sleep(Duration::from_millis(ms)).await;
}

fn describe(update: EngineUpdate) -> Option<String> {
    Some(match update {
        EngineUpdate::Order(o) => {
            let wanted = o.cancel_requested && matches!(o.status, OrderStatus::New);
            let note = if wanted { Some("cancel requested".to_owned()) } else { o.reason };
            let reason = note.map(|r| format!("  ({r})")).unwrap_or_default();
            let (status, quantity) = (o.status, o.request.quantity);
            format!("{}  {status:<15} filled {}/{quantity}{reason}", o.client_order_id, o.filled)
        }
        EngineUpdate::Fill(f) => {
            format!("{}  fill: {} {} @ {}", f.client_order_id, f.side, f.quantity, f.price)
        }
        EngineUpdate::KillSwitch(Some(reason)) => format!("kill switch ON: {reason}"),
        EngineUpdate::KillSwitch(None) => "kill switch off".to_owned(),
        EngineUpdate::Anomaly(text) => format!("anomaly: {text}"),
        EngineUpdate::CancelFailed(id) => format!("{id}  cancel failed"),
        EngineUpdate::Ready(_) => return None,
    })
}

async fn start(
    venue: &SimVenue,
    path: &Path,
    clock: Clock,
    life: u64,
) -> Result<RunningEngine, SetupError> {
    let journal = BlockingJournal::open(path)?;
    let ids = IdGenerator::with_nonce("demo", life)?;
    let engine = Engine::start(test_config()?, venue.clone(), journal, clock, ids).await?;
    reference_prices(&engine.handle).await?;
    let mut updates = engine.handle.updates();
    tokio::spawn(async move {
        loop {
            match updates.recv().await {
                Ok(update) => {
                    if let Some(text) = describe(update) {
                        println!("  {}  {text}", clock.now().format("%H:%M:%S%.3f"));
                    }
                }
                Err(RecvError::Lagged(n)) => println!("  ({n} updates skipped)"),
                Err(RecvError::Closed) => return,
            }
        }
    });
    Ok(engine)
}

async fn submit(
    engine: &RunningEngine,
    name: &str,
    side: Side,
    quantity: i64,
) -> Result<ClientOrderId, SetupError> {
    let request = limit(name, side, Decimal::from(quantity), Decimal::ONE_HUNDRED)?;
    Ok(engine.handle.submit(request).await?)
}

async fn tour(path: &Path) -> Result<(), SetupError> {
    let venue = quiet_venue(1);
    let clock = Clock::Virtual { base: start_time(), origin: Instant::now() };
    let price = Decimal::ONE_HUNDRED;
    println!("Simulated venue, simulated time. No real orders.");

    let engine = start(&venue, path, clock, 1).await?;

    title("The venue accepts an order, but its answer is lost: query, do not resend");
    venue.mute_events(true);
    venue.script_place(NextPlace::DropResponse);
    let a = submit(&engine, "a", Side::Buy, 4).await?;
    wait(6_000).await;
    venue.mute_events(false);

    title("A partial fill arrives while the cancel request is on its way");
    venue.script_cancel(NextCancel::Delay(Duration::from_millis(300)));
    engine.handle.cancel(&a).await?;
    wait(100).await;
    venue.fill(&a, Decimal::from(1), price)?;
    wait(1_000).await;

    title("An order is lost on the way: resend with a new id, only once the old one has expired");
    venue.script_place(NextPlace::DropRequest);
    submit(&engine, "b", Side::Buy, 3).await?;
    wait(8_000).await;

    title("The process dies with an order in flight; it fills while nobody is watching");
    venue.script_place(NextPlace::DropResponse);
    let c = submit(&engine, "c", Side::Buy, 2).await?;
    wait(6).await;
    engine.abort().await;
    println!("  {}  -- engine killed --", clock.now().format("%H:%M:%S%.3f"));
    venue.fill(&c, Decimal::from(2), price)?;
    wait(60_000).await;
    let engine = start(&venue, path, clock, 2).await?;
    println!("  {}  -- engine restarted --", clock.now().format("%H:%M:%S%.3f"));
    for (id, before, now) in &engine.recovery.reconciled {
        println!("  {id}  journal said {before}, venue says {now}");
    }
    let again = submit(&engine, "c", Side::Buy, 2).await?;
    println!("  submitting request \"c\" again returns the same order: {}", again == c);

    title("Risk checks refuse an order, the kill switch cancels the rest");
    let fat_finger = limit("d", Side::Buy, Decimal::from(1), Decimal::from(150))?;
    match engine.handle.submit(fat_finger).await {
        Ok(id) => return Err(format!("{id} should have been refused").into()),
        Err(refusal) => println!("  refused: {refusal}"),
    }
    engine.handle.trip_kill_switch("operator").await?;
    wait(1_000).await;

    title("Result");
    let snapshot = engine.handle.snapshot().await?;
    let btc = symbol(0)?;
    let position = snapshot.positions.get(&btc).map_or(Decimal::ZERO, |p| p.quantity());
    println!("  position in the engine {position}, at the venue {}", venue.position(&btc));
    println!(
        "  place requests that reached the venue: {}, orders in the journal: {}",
        venue.received_ids().len(),
        snapshot.orders.len()
    );
    engine.shutdown().await?;

    title("200 random cases with network faults and crashes");
    Ok(())
}
