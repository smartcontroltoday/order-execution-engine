//! One random run: a sequence of actions, network faults and crashes, all derived from a seed.

use std::{
    collections::BTreeSet,
    fmt,
    panic::{AssertUnwindSafe, catch_unwind},
    path::Path,
    sync::Arc,
    time::Duration,
};

use execution_gateway::{ClientOrderId, ExchangeGateway, OrderKind, Side, TimeInForce};
use order_engine::{
    Clock, Engine, EngineConfig, IdGenerator, OrderRequest, RequestId, RunningEngine, Snapshot,
    StartError, SubmitError,
};
use rand::{RngExt, SeedableRng};
use rand_chacha::ChaCha8Rng;
use rust_decimal::Decimal;
use thiserror::Error;
use tokio::{
    sync::Notify,
    time::{Instant, sleep},
};
use venue_simulator::{Execution, Faults, SimConfig, SimVenue};

use crate::{
    SetupError,
    journals::{BlockingJournal, CrashPoint, CrashingJournal, When},
    setup::{paused_runtime, reference_prices, start_time, symbol, test_config},
    verify::{Violation, verify_final, verify_snapshot},
};

/// Identifies a run completely. The same case always gives the same result.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Case {
    /// Source of everything random: actions, fault rates, network, crashes.
    pub seed: u64,
    /// Number of random actions. A shorter run is a prefix of a longer one.
    pub actions: u32,
}

/// What happened in a successful run.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CaseReport {
    /// Orders in the journal.
    pub orders: usize,
    /// Fills booked.
    pub fills: usize,
    /// Orders that were `Unknown` at least once.
    pub unknown: usize,
    /// Resends after proof that the first attempt cannot execute.
    pub resends: usize,
    /// Engine crashes.
    pub crashes: usize,
    /// Every observed engine state in order, to compare two runs.
    pub trace: Vec<String>,
}

/// A run that broke an invariant. The text contains the command that repeats it.
#[derive(Debug, Error)]
pub struct CaseFailure {
    /// The run.
    pub case: Case,
    /// What went wrong.
    #[source]
    pub cause: SetupError,
}

impl fmt::Display for CaseFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Case { seed, actions } = self.case;
        write!(
            f,
            "{}\n  seed {seed}, {actions} actions\n  reproduce: cargo run -p order-engine-cli -- \
             replay --seed {seed} --actions {actions}",
            self.cause
        )
    }
}

/// Runs a case against the simulated venue.
///
/// # Errors
/// If an invariant is broken.
pub fn run_case(case: Case) -> Result<CaseReport, Box<CaseFailure>> {
    run_case_with(case, |venue| venue)
}

/// Like [`run_case`], with a wrapper around the gateway. Used to prove that the harness
/// notices a gateway that breaks the contract.
///
/// # Errors
/// If an invariant is broken.
pub fn run_case_with<G: ExchangeGateway>(
    case: Case,
    wrap: impl Fn(SimVenue) -> G,
) -> Result<CaseReport, Box<CaseFailure>> {
    let run = || -> Result<CaseReport, SetupError> {
        let directory = tempfile::tempdir()?;
        let runtime = paused_runtime()?;
        runtime.block_on(Run::execute(case, &directory.path().join("journal.db"), wrap))
    };
    // A panic is a finding as well and needs the seed just like any other.
    let result = catch_unwind(AssertUnwindSafe(run)).unwrap_or_else(|panic| {
        let text = panic
            .downcast_ref::<String>()
            .cloned()
            .or_else(|| panic.downcast_ref::<&str>().map(ToString::to_string))
            .unwrap_or_default();
        Err(format!("panic: {text}").into())
    });
    result.map_err(|cause| Box::new(CaseFailure { case, cause }))
}

struct Run<'a, W> {
    rng: ChaCha8Rng,
    venue: SimVenue,
    wrap: W,
    path: &'a Path,
    config: EngineConfig,
    clock: Clock,
    seed: u64,
    incarnation: u64,
    engine: Option<RunningEngine>,
    crashed: Arc<Notify>,
    ids: Vec<ClientOrderId>,
    requests: u32,
    report: CaseReport,
}

fn random_faults(rng: &mut ChaCha8Rng) -> Faults {
    // Each fault is absent in half of the cases, so that single faults are tested, too.
    let mut rate =
        |max: u32| if rng.random_range(0..2) == 0 { 0 } else { rng.random_range(1..=max) };
    Faults {
        not_sent: rate(20),
        drop_request: rate(30),
        late_request: rate(20),
        drop_response: rate(30),
        reject: rate(10),
        duplicate_event: rate(40),
        drop_event: rate(30),
        reorder_event: rate(50),
        disconnect: rate(8),
        stale_query: rate(40),
        stale_ms: 1_500,
        delay_ms: 1..=rng.random_range(5..=400),
        outage_ms: 100..=rng.random_range(200..=5_000),
    }
}

impl<'a, W> Run<'a, W> {
    async fn execute<G>(case: Case, path: &'a Path, wrap: W) -> Result<CaseReport, SetupError>
    where
        G: ExchangeGateway,
        W: Fn(SimVenue) -> G,
    {
        let mut rng = ChaCha8Rng::seed_from_u64(case.seed);
        let faults = random_faults(&mut rng);
        let venue = SimVenue::new(SimConfig {
            seed: rng.random(),
            faults,
            execution: Execution::Random { interval_ms: 0..=3_000, complete: 70 },
            market_price: Decimal::ONE_HUNDRED,
            start: start_time(),
        });
        let mut run = Run {
            rng,
            venue,
            wrap,
            path,
            config: test_config()?,
            clock: Clock::Virtual { base: start_time(), origin: Instant::now() },
            seed: case.seed,
            incarnation: 0,
            engine: None,
            crashed: Arc::new(Notify::new()),
            ids: Vec::new(),
            requests: 0,
            report: CaseReport::default(),
        };
        run.start(None).await?;
        for _ in 0..case.actions {
            run.action().await?;
            run.check().await?;
        }
        run.finish().await
    }

    /// Starts an engine on the journal; repeats if the venue is unreachable or the
    /// engine crashes again during recovery.
    async fn start<G>(&mut self, mut crash_at: Option<CrashPoint>) -> Result<(), SetupError>
    where
        G: ExchangeGateway,
        W: Fn(SimVenue) -> G,
    {
        for _ in 0..50 {
            self.incarnation += 1;
            let crashed = self.crashed.clone();
            let journal = CrashingJournal::new(
                BlockingJournal::open(self.path)?,
                crash_at.take(),
                move || {
                    crashed.notify_one();
                },
            );
            let nonce = self.seed.rotate_left(17) ^ self.incarnation;
            let ids = IdGenerator::with_nonce("t", nonce)?;
            let gateway = (self.wrap)(self.venue.clone());
            let started = tokio::select! {
                biased;
                () = self.crashed.notified() => {
                    self.report.crashes += 1;
                    continue;
                }
                started = Engine::start(self.config.clone(), gateway, journal, self.clock, ids) =>
                    started,
            };
            match started {
                Ok(engine) => {
                    reference_prices(&engine.handle).await.ok();
                    self.engine = Some(engine);
                    return Ok(());
                }
                Err(StartError::RecoveryTimeout { .. }) => {}
                Err(e) => return Err(e.into()),
            }
        }
        Err("the engine did not start in 50 attempts".into())
    }

    async fn crash<G>(&mut self) -> Result<(), SetupError>
    where
        G: ExchangeGateway,
        W: Fn(SimVenue) -> G,
    {
        if let Some(engine) = self.engine.take() {
            engine.abort().await;
        }
        self.report.crashes += 1;
        sleep(Duration::from_millis(self.rng.random_range(0..4_000))).await;
        // Sometimes the next engine dies as well, possibly during its recovery.
        let again = self.rng.random_range(0..3) == 0;
        let point = again.then(|| self.crash_point());
        self.start(point).await
    }

    fn crash_point(&mut self) -> CrashPoint {
        let when = if self.rng.random_range(0..2) == 0 { When::Before } else { When::After };
        CrashPoint { step: self.rng.random_range(0..12), when }
    }

    /// Runs a command. If the engine dies meanwhile, restarts it and returns `None`.
    async fn command<G, T, E>(
        &mut self,
        command: impl AsyncFn(&order_engine::EngineHandle) -> Result<T, E>,
    ) -> Result<Option<Result<T, E>>, SetupError>
    where
        G: ExchangeGateway,
        W: Fn(SimVenue) -> G,
    {
        let handle = self.engine.as_ref().ok_or("no engine")?.handle.clone();
        let crashed = self.crashed.clone();
        let result = tokio::select! {
            biased;
            () = crashed.notified() => None,
            result = command(&handle) => Some(result),
        };
        if result.is_none() {
            self.crash().await?;
        }
        Ok(result)
    }

    async fn action<G>(&mut self) -> Result<(), SetupError>
    where
        G: ExchangeGateway,
        W: Fn(SimVenue) -> G,
    {
        match self.rng.random_range(0..100) {
            0..50 => self.submit().await?,
            50..70 => self.cancel_one().await?,
            70..74 => {
                self.command(async |engine| engine.cancel_all().await).await?;
            }
            74..80 => self.crash().await?,
            80..83 => self.venue.disconnect().await,
            83..86 => self.venue.reconnect().await,
            _ => {}
        }
        let wait = Duration::from_millis(self.rng.random_range(0..1_500));
        let crashed = self.crashed.clone();
        let died = tokio::select! {
            biased;
            () = crashed.notified() => true,
            () = sleep(wait) => false,
        };
        if died {
            self.crash().await?;
        }
        Ok(())
    }

    fn random_request(&mut self) -> Result<OrderRequest, SetupError> {
        self.requests += 1;
        let rng = &mut self.rng;
        let offset = Decimal::new(rng.random_range(-300..=300), 2);
        let market = rng.random_range(0..5) == 0;
        Ok(OrderRequest {
            request_id: RequestId::new(format!("request-{}", self.requests))?,
            symbol: symbol(rng.random_range(0..2))?,
            side: if rng.random_range(0..2) == 0 { Side::Buy } else { Side::Sell },
            kind: if market {
                OrderKind::Market
            } else {
                OrderKind::Limit { price: Decimal::ONE_HUNDRED + offset }
            },
            quantity: Decimal::new(rng.random_range(1..=100_000), 4),
            time_in_force: match rng.random_range(0..6) {
                0 => TimeInForce::Ioc,
                1 => TimeInForce::Fok,
                _ => TimeInForce::Gtc,
            },
        })
    }

    async fn submit<G>(&mut self) -> Result<(), SetupError>
    where
        G: ExchangeGateway,
        W: Fn(SimVenue) -> G,
    {
        let request = self.random_request()?;
        // A caller whose engine dies during the call does not know whether the order was
        // recorded, so it submits the same request again.
        for _ in 0..50 {
            let outcome = self.command(async |engine| engine.submit(request.clone()).await).await?;
            match outcome {
                Some(Ok(id)) => {
                    self.ids.push(id);
                    return Ok(());
                }
                Some(Err(SubmitError::NotReady | SubmitError::Risk(_))) => return Ok(()),
                Some(Err(e)) => return Err(e.into()),
                None => {}
            }
        }
        Err("submit did not finish in 50 attempts".into())
    }

    async fn cancel_one<G>(&mut self) -> Result<(), SetupError>
    where
        G: ExchangeGateway,
        W: Fn(SimVenue) -> G,
    {
        if !self.ids.is_empty() {
            let id = self.ids[self.rng.random_range(0..self.ids.len())].clone();
            // "Already final" is a normal answer.
            self.command(async |engine| engine.cancel(&id).await).await?;
        }
        Ok(())
    }

    async fn snapshot<G>(&mut self) -> Result<Snapshot, SetupError>
    where
        G: ExchangeGateway,
        W: Fn(SimVenue) -> G,
    {
        for _ in 0..50 {
            if let Some(snapshot) = self.command(async |engine| engine.snapshot().await).await? {
                return match snapshot {
                    Ok(snapshot) => Ok(snapshot),
                    Err(_) => {
                        let engine = self.engine.take().ok_or("no engine")?;
                        Err(format!("the engine stopped: {:?}", engine.wait().await).into())
                    }
                };
            }
        }
        Err("no snapshot in 50 attempts".into())
    }

    async fn check<G>(&mut self) -> Result<Snapshot, SetupError>
    where
        G: ExchangeGateway,
        W: Fn(SimVenue) -> G,
    {
        let snapshot = self.snapshot().await?;
        let time = self.clock.now().format("%H:%M:%S%.3f");
        for order in &snapshot.orders {
            self.report.trace.push(format!(
                "{time} {} {} {}/{}",
                order.client_order_id, order.status, order.filled, order.request.quantity
            ));
        }
        verify_snapshot(&snapshot, &self.venue)?;
        Ok(snapshot)
    }

    /// Repairs the network, closes everything and compares with the venue.
    async fn finish<G>(mut self) -> Result<CaseReport, SetupError>
    where
        G: ExchangeGateway,
        W: Fn(SimVenue) -> G,
    {
        self.venue.set_faults(Faults::none());
        self.venue.reconnect().await;
        let mut snapshot = self.check().await?;
        for _ in 0..60 {
            self.command(async |engine| engine.cancel_all().await).await?;
            sleep(Duration::from_secs(5)).await;
            snapshot = self.check().await?;
            if snapshot.ready && snapshot.orders.iter().all(|o| o.is_done()) {
                break;
            }
        }
        verify_final(&snapshot.orders, &snapshot.fills, &self.venue)?;

        if let Some(engine) = self.engine.take() {
            engine.shutdown().await?;
        }
        let mut journal = BlockingJournal::open(self.path)?;
        let anomalies = journal.anomalies()?;
        if !anomalies.is_empty() {
            return Err(Violation(format!("unexpected anomalies: {anomalies:?}")).into());
        }
        self.report.orders = snapshot.orders.len();
        self.report.fills = snapshot.fills.len();
        self.report.resends = snapshot.orders.iter().filter(|o| o.attempt > 0).count();
        let once_unknown: BTreeSet<_> = journal
            .audit_log()?
            .into_iter()
            .filter(|(_, _, event)| event.starts_with("Unknown"))
            .filter_map(|(_, id, _)| id)
            .collect();
        self.report.unknown = once_unknown.len();
        Ok(self.report)
    }
}
