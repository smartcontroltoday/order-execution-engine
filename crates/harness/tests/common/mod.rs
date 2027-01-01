//! A venue, an engine and a journal that survives engine restarts.
#![allow(clippy::unwrap_used, clippy::expect_used)]
#![allow(dead_code)] // Each test binary uses a different part.

use std::time::Duration;

use execution_gateway::{ClientOrderId, ExchangeGateway, Fill, Side, Symbol, TradeId};
use fault_harness::{
    BlockingJournal, limit, quiet_venue, reference_prices, start_time, symbol, test_config,
};
use order_engine::{
    Clock, Engine, EngineConfig, EngineHandle, IdGenerator, Order, OrderStatus, RecoveryReport,
    RunningEngine, StartError,
};
use rust_decimal::Decimal;
use tempfile::TempDir;
use tokio::time::{Instant, sleep};
use venue_simulator::SimVenue;

pub struct World {
    pub venue: SimVenue,
    pub config: EngineConfig,
    pub clock: Clock,
    pub recovery: RecoveryReport,
    directory: TempDir,
    engine: Option<RunningEngine>,
    incarnation: u64,
}

pub fn dec(text: &str) -> Decimal {
    text.parse().unwrap()
}

pub fn btc() -> Symbol {
    symbol(0).unwrap()
}

pub async fn wait_ms(ms: u64) {
    sleep(Duration::from_millis(ms)).await;
}

impl World {
    pub async fn new() -> Self {
        Self::with_config(test_config().unwrap()).await
    }

    pub async fn with_config(config: EngineConfig) -> Self {
        let venue = quiet_venue(1);
        let mut world = Self {
            venue,
            config,
            clock: Clock::Virtual { base: start_time(), origin: Instant::now() },
            recovery: RecoveryReport::default(),
            directory: tempfile::tempdir().unwrap(),
            engine: None,
            incarnation: 0,
        };
        world.start().await.unwrap();
        world
    }

    pub async fn start(&mut self) -> Result<(), StartError> {
        let venue = self.venue.clone();
        self.start_with(venue).await
    }

    pub async fn start_with<G: ExchangeGateway>(&mut self, gateway: G) -> Result<(), StartError> {
        self.crash().await;
        self.incarnation += 1;
        let ids = IdGenerator::with_nonce("t", self.incarnation).unwrap();
        let journal = self.journal();
        let engine = Engine::start(self.config.clone(), gateway, journal, self.clock, ids).await?;
        reference_prices(&engine.handle).await.unwrap();
        self.recovery = engine.recovery.clone();
        self.engine = Some(engine);
        Ok(())
    }

    /// Kills the engine without any cleanup.
    pub async fn crash(&mut self) {
        if let Some(engine) = self.engine.take() {
            engine.abort().await;
        }
    }

    pub fn delete_journal(&mut self) {
        self.directory = tempfile::tempdir().unwrap();
    }

    /// Only while no engine runs.
    pub fn journal(&self) -> BlockingJournal {
        BlockingJournal::open(&self.directory.path().join("journal.db")).unwrap()
    }

    pub fn engine(&self) -> &EngineHandle {
        &self.engine.as_ref().unwrap().handle
    }

    pub async fn submit(&self, request: &str, side: Side, quantity: &str) -> ClientOrderId {
        let request = limit(request, side, dec(quantity), dec("100")).unwrap();
        self.engine().submit(request).await.unwrap()
    }

    /// Submits and waits for the acknowledgement.
    pub async fn live(&self, request: &str, side: Side, quantity: &str) -> ClientOrderId {
        let id = self.submit(request, side, quantity).await;
        wait_ms(50).await;
        assert_eq!(self.status(&id).await, OrderStatus::New);
        id
    }

    pub async fn order(&self, id: &ClientOrderId) -> Order {
        self.engine().order(id).await.unwrap()
    }

    pub async fn status(&self, id: &ClientOrderId) -> OrderStatus {
        self.order(id).await.status
    }

    pub async fn position(&self) -> Decimal {
        let snapshot = self.engine().snapshot().await.unwrap();
        snapshot.positions.get(&btc()).map_or(Decimal::ZERO, |p| p.quantity())
    }

    pub async fn kill_switch(&self) -> Option<String> {
        self.engine().snapshot().await.unwrap().kill_switch
    }

    pub fn fill(&self, id: &ClientOrderId, quantity: &str) -> Fill {
        self.venue.fill(id, dec(quantity), dec("100")).unwrap()
    }
}

/// A fill that the venue never recorded.
pub fn fake_fill(id: &ClientOrderId, trade: &str, side: Side, quantity: &str) -> Fill {
    Fill {
        trade_id: TradeId::new(trade).unwrap(),
        client_order_id: id.clone(),
        symbol: btc(),
        side,
        quantity: dec(quantity),
        price: dec("100"),
        commission: Decimal::ZERO,
        commission_asset: "USDT".into(),
        at: start_time(),
    }
}
