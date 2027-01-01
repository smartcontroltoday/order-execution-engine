use std::{
    collections::{BTreeMap, VecDeque},
    fmt,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use chrono::{DateTime, TimeDelta, Utc};
use execution_gateway::{
    ClientOrderId, EventStream, Fill, GatewayEvent, NewOrder, OrderKind, OrderReport, QueryOutcome,
    Side, Symbol, TimeInForce, TradeId, VenueOrderId, VenueOrderStatus, event_channel,
};
use rand::{Rng, RngExt, SeedableRng};
use rand_chacha::ChaCha8Rng;
use rust_decimal::Decimal;
use tokio::{
    sync::mpsc,
    time::{Instant, sleep},
};

use crate::config::{Execution, Faults, NextCancel, NextPlace, SimConfig, millis};

const EVENT_CAPACITY: usize = 256;

/// A test asked the simulator for something impossible.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SimError(pub String);

impl fmt::Display for SimError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for SimError {}

/// An order as the venue sees it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VenueOrder {
    /// What was requested.
    pub request: NewOrder,
    /// The venue's id.
    pub venue_order_id: VenueOrderId,
    /// Current state.
    pub status: VenueOrderStatus,
    /// Cumulative filled quantity.
    pub filled: Decimal,
    /// When the venue accepted it.
    pub accepted_at: DateTime<Utc>,
}

#[derive(Debug)]
pub(crate) struct State {
    pub rng: ChaCha8Rng,
    pub faults: Faults,
    execution: Execution,
    market_price: Decimal,
    orders: BTreeMap<ClientOrderId, VenueOrder>,
    acceptance_order: Vec<ClientOrderId>,
    /// Ids of all place requests that arrived, accepted or not.
    received: Vec<ClientOrderId>,
    fills: Vec<Fill>,
    /// Bumped on every disconnect; events of an older connection are lost.
    connection: u64,
    connected: bool,
    subscriber: Option<mpsc::Sender<GatewayEvent>>,
    muted: bool,
    pub next_place: VecDeque<NextPlace>,
    pub next_cancel: VecDeque<NextCancel>,
}

/// The venue. Clones share the same state.
#[derive(Debug, Clone)]
pub struct SimVenue {
    state: Arc<Mutex<State>>,
    start: DateTime<Utc>,
    origin: Instant,
}

pub(crate) fn chance(rng: &mut impl Rng, percent: u32) -> bool {
    percent > 0 && rng.random_range(0..100) < percent
}

pub(crate) fn delay(rng: &mut impl Rng, range: &std::ops::RangeInclusive<u64>) -> Duration {
    Duration::from_millis(rng.random_range(range.clone()))
}

impl SimVenue {
    /// Creates an empty venue. Must be called inside a Tokio runtime.
    #[must_use]
    pub fn new(config: SimConfig) -> Self {
        let state = State {
            rng: ChaCha8Rng::seed_from_u64(config.seed),
            faults: config.faults,
            execution: config.execution,
            market_price: config.market_price,
            orders: BTreeMap::new(),
            acceptance_order: Vec::new(),
            received: Vec::new(),
            fills: Vec::new(),
            connection: 0,
            connected: true,
            subscriber: None,
            muted: false,
            next_place: VecDeque::new(),
            next_cancel: VecDeque::new(),
        };
        Self { state: Arc::new(Mutex::new(state)), start: config.start, origin: Instant::now() }
    }

    pub(crate) fn lock(&self) -> MutexGuard<'_, State> {
        // No code panics while holding the lock in a half-updated state.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Venue time.
    #[must_use]
    pub fn now(&self) -> DateTime<Utc> {
        self.start + TimeDelta::from_std(self.origin.elapsed()).unwrap_or(TimeDelta::zero())
    }

    // ------------------------------------------------------------ the truth, for assertions

    /// Every order the venue ever accepted, in order of acceptance.
    #[must_use]
    pub fn accepted_orders(&self) -> Vec<VenueOrder> {
        let state = self.lock();
        state.acceptance_order.iter().filter_map(|id| state.orders.get(id).cloned()).collect()
    }

    /// The client order id of every place request that arrived, accepted or not.
    #[must_use]
    pub fn received_ids(&self) -> Vec<ClientOrderId> {
        self.lock().received.clone()
    }

    /// One accepted order.
    #[must_use]
    pub fn order(&self, id: &ClientOrderId) -> Option<VenueOrder> {
        self.lock().orders.get(id).cloned()
    }

    /// Every execution, in order.
    #[must_use]
    pub fn fills(&self) -> Vec<Fill> {
        self.lock().fills.clone()
    }

    /// Signed sum of all executions in an instrument.
    #[must_use]
    pub fn position(&self, symbol: &Symbol) -> Decimal {
        let state = self.lock();
        state.fills.iter().filter(|f| f.symbol == *symbol).map(|f| f.side.signed(f.quantity)).sum()
    }

    // ------------------------------------------------------------ control, for tests

    /// Replaces the network behaviour from now on.
    pub fn set_faults(&self, faults: Faults) {
        self.lock().faults = faults;
    }

    /// Decides the fate of the next place request that is not decided yet.
    pub fn script_place(&self, next: NextPlace) {
        self.lock().next_place.push_back(next);
    }

    /// Decides the fate of the next cancel request that is not decided yet.
    pub fn script_cancel(&self, next: NextCancel) {
        self.lock().next_cancel.push_back(next);
    }

    /// While muted, events are lost without notice.
    pub fn mute_events(&self, muted: bool) {
        self.lock().muted = muted;
    }

    /// Delivers an event to the subscriber at once, whatever it says.
    pub async fn inject(&self, event: GatewayEvent) {
        let subscriber = self.lock().subscriber.clone();
        if let Some(subscriber) = subscriber {
            // Fails only if the engine is gone.
            let _ = subscriber.send(event).await;
        }
    }

    /// Breaks the event stream until [`reconnect`](Self::reconnect).
    pub async fn disconnect(&self) {
        let subscriber = {
            let mut state = self.lock();
            if !state.connected {
                return;
            }
            state.connected = false;
            state.connection += 1;
            state.subscriber.clone()
        };
        if let Some(subscriber) = subscriber {
            let event = GatewayEvent::Disconnected { at: self.now(), reason: "simulated".into() };
            let _ = subscriber.send(event).await;
        }
    }

    /// Restores the event stream. Events of the outage are lost.
    pub async fn reconnect(&self) {
        let subscriber = {
            let mut state = self.lock();
            if state.connected {
                return;
            }
            state.connected = true;
            state.subscriber.clone()
        };
        if let Some(subscriber) = subscriber {
            let _ = subscriber.send(GatewayEvent::Reconnected { at: self.now() }).await;
        }
    }

    /// Ends the event stream, as if the gateway had given up.
    pub fn end_stream(&self) {
        self.lock().subscriber = None;
    }

    /// Executes part of a live order.
    ///
    /// # Errors
    /// If the order is not live or has less quantity left.
    pub fn fill(
        &self,
        id: &ClientOrderId,
        quantity: Decimal,
        price: Decimal,
    ) -> Result<Fill, SimError> {
        let at = self.now();
        let (fill, report) = {
            let mut state = self.lock();
            let trade_id = TradeId::new((state.fills.len() + 1).to_string())
                .map_err(|e| SimError(e.to_string()))?;
            let order =
                state.orders.get_mut(id).ok_or_else(|| SimError(format!("no order {id}")))?;
            let left = order.request.quantity - order.filled;
            if !order.status.is_live() || quantity <= Decimal::ZERO || quantity > left {
                return Err(SimError(format!("cannot fill {quantity} of {order:?}")));
            }
            order.filled += quantity;
            order.status = if order.filled == order.request.quantity {
                VenueOrderStatus::Filled
            } else {
                VenueOrderStatus::PartiallyFilled
            };
            let fill = Fill {
                trade_id,
                client_order_id: id.clone(),
                symbol: order.request.symbol.clone(),
                side: order.request.side,
                quantity,
                price,
                // 0.1 % in the quote currency.
                commission: (quantity * price * Decimal::new(1, 3)).normalize(),
                commission_asset: "USDT".into(),
                at,
            };
            let report = order.report(at, None);
            state.fills.push(fill.clone());
            (fill, report)
        };
        self.emit(GatewayEvent::Fill(fill.clone()));
        self.emit(GatewayEvent::Order(report));
        Ok(fill)
    }

    // ------------------------------------------------------------ request processing

    /// Handles a place request at the moment it arrives. `Err` is a definite refusal.
    pub(crate) fn process_place(
        &self,
        order: NewOrder,
        reject: Option<String>,
    ) -> Result<OrderReport, String> {
        let at = self.now();
        let id = order.client_order_id.clone();
        let (report, execution) = {
            let mut state = self.lock();
            state.received.push(id.clone());
            if at > order.accept_before {
                return Err("request arrived after its validity window".into());
            }
            if let Some(reason) = reject {
                return Err(reason);
            }
            // Some venues accept the id of a filled order again, so refusing it here could hide
            // an engine bug. Tests therefore also check `received_ids` for repetitions.
            if let Some(known) = state.orders.get(&id) {
                return Err(format!("duplicate client order id, order is {:?}", known.status));
            }
            let venue_order_id = VenueOrderId::new(format!("V{}", state.orders.len() + 1))
                .map_err(|e| e.to_string())?;
            let accepted = VenueOrder {
                request: order.clone(),
                venue_order_id,
                status: VenueOrderStatus::New,
                filled: Decimal::ZERO,
                accepted_at: at,
            };
            let report = accepted.report(at, None);
            state.orders.insert(id.clone(), accepted);
            state.acceptance_order.push(id);
            (report, state.plan_execution(&order))
        };
        self.emit(GatewayEvent::Order(report.clone()));
        self.execute(order, execution);
        Ok(report)
    }

    fn execute(&self, order: NewOrder, steps: Vec<(Duration, Decimal, Decimal)>) {
        let venue = self.clone();
        let id = order.client_order_id.clone();
        // Market and IOC/FOK orders never rest.
        let immediate = order.kind == OrderKind::Market || order.time_in_force != TimeInForce::Gtc;
        tokio::spawn(async move {
            for (wait, quantity, price) in steps {
                sleep(wait).await;
                if venue.fill(&id, quantity, price).is_err() {
                    return; // Canceled meanwhile.
                }
            }
            if immediate {
                let _ = venue.finish(&id, VenueOrderStatus::Expired, "remainder expired");
            }
        });
    }

    /// Ends a live order.
    pub(crate) fn finish(
        &self,
        id: &ClientOrderId,
        status: VenueOrderStatus,
        reason: &str,
    ) -> Result<OrderReport, String> {
        let at = self.now();
        let report = {
            let mut state = self.lock();
            let order = state.orders.get_mut(id).ok_or("unknown order")?;
            if !order.status.is_live() {
                return Err(format!("order is already {:?}", order.status));
            }
            order.status = status;
            order.report(at, Some(reason.to_owned()))
        };
        self.emit(GatewayEvent::Order(report.clone()));
        Ok(report)
    }

    pub(crate) fn process_query(&self, id: &ClientOrderId) -> QueryOutcome {
        let now = self.now();
        let mut state = self.lock();
        let stale = state.faults.stale_query;
        let lag = if chance(&mut state.rng, stale) {
            millis(state.faults.stale_ms)
        } else {
            TimeDelta::zero()
        };
        let seen = now - lag;
        match state.orders.get(id) {
            Some(order) if order.accepted_at <= seen => {
                QueryOutcome::Found(order.report(now, None))
            }
            _ => QueryOutcome::NotFound { complete_up_to: Some(seen) },
        }
    }

    pub(crate) fn process_open_orders(&self) -> Vec<OrderReport> {
        let now = self.now();
        let state = self.lock();
        state.orders.values().filter(|o| o.status.is_live()).map(|o| o.report(now, None)).collect()
    }

    pub(crate) fn process_trades_since(&self, since: DateTime<Utc>) -> Vec<Fill> {
        self.lock().fills.iter().filter(|f| f.at >= since).cloned().collect()
    }

    // ------------------------------------------------------------ event stream

    /// Opens a new stream, which replaces the previous one.
    pub(crate) fn open_stream(&self) -> EventStream {
        let (sender, stream) = event_channel(EVENT_CAPACITY);
        let mut state = self.lock();
        state.connection += 1;
        state.connected = true;
        state.subscriber = Some(sender);
        stream
    }

    /// Sends an event through the unreliable network.
    fn emit(&self, event: GatewayEvent) {
        let (deliveries, connection, outage) = {
            let mut state = self.lock();
            if !state.connected || state.muted || state.subscriber.is_none() {
                return;
            }
            let faults = state.faults.clone();
            let rng = &mut state.rng;
            let copies = if chance(rng, faults.drop_event) {
                0
            } else if chance(rng, faults.duplicate_event) {
                2
            } else {
                1
            };
            let deliveries: Vec<Duration> = (0..copies)
                .map(|_| {
                    let mut wait = delay(rng, &faults.delay_ms);
                    if chance(rng, faults.reorder_event) {
                        wait += delay(rng, &(0..=2_000));
                    }
                    wait
                })
                .collect();
            let outage = chance(rng, faults.disconnect).then(|| delay(rng, &faults.outage_ms));
            (deliveries, state.connection, outage)
        };
        for wait in deliveries {
            let (venue, event) = (self.clone(), event.clone());
            tokio::spawn(async move {
                sleep(wait).await;
                let subscriber = {
                    let state = venue.lock();
                    let alive = state.connected && state.connection == connection;
                    state.subscriber.clone().filter(|_| alive)
                };
                if let Some(subscriber) = subscriber {
                    let _ = subscriber.send(event).await;
                }
            });
        }
        if let Some(outage) = outage {
            let venue = self.clone();
            tokio::spawn(async move {
                venue.disconnect().await;
                sleep(outage).await;
                venue.reconnect().await;
            });
        }
    }
}

impl VenueOrder {
    fn report(&self, at: DateTime<Utc>, reason: Option<String>) -> OrderReport {
        OrderReport {
            client_order_id: self.request.client_order_id.clone(),
            venue_order_id: self.venue_order_id.clone(),
            symbol: self.request.symbol.clone(),
            status: self.status,
            filled_quantity: self.filled,
            at,
            reason,
        }
    }
}

impl State {
    /// Waiting times, quantities and prices of the fills of a new order.
    fn plan_execution(&mut self, order: &NewOrder) -> Vec<(Duration, Decimal, Decimal)> {
        let price = match order.kind {
            OrderKind::Market => self.market_price,
            OrderKind::Limit { price } => price,
        };
        let (interval, complete) = match &self.execution {
            Execution::Manual if order.kind == OrderKind::Market => {
                return vec![(Duration::ZERO, order.quantity, price)];
            }
            Execution::Manual => return Vec::new(),
            Execution::Random { interval_ms, complete } => (interval_ms.clone(), *complete),
        };
        if order.time_in_force == TimeInForce::Fok {
            let filled = chance(&mut self.rng, complete);
            return if filled { vec![(Duration::ZERO, order.quantity, price)] } else { Vec::new() };
        }
        // Split into up to four equal parts; the last one takes the rounding rest.
        let parts = self.rng.random_range(1..=4u32);
        let part = (order.quantity / Decimal::from(parts)).round_dp(4);
        let mut quantities = vec![part; parts as usize - 1];
        quantities.push(order.quantity - part * Decimal::from(parts - 1));
        if !chance(&mut self.rng, complete) {
            let keep = self.rng.random_range(0..quantities.len());
            quantities.truncate(keep);
        }
        quantities.retain(|q| *q > Decimal::ZERO);
        quantities
            .into_iter()
            .map(|quantity| {
                // Up to 0.05 % better than the limit.
                let improvement = price * Decimal::new(self.rng.random_range(0..=5), 4);
                let price = match order.side {
                    Side::Buy => price - improvement,
                    Side::Sell => price + improvement,
                };
                (delay(&mut self.rng, &interval), quantity, price.normalize())
            })
            .collect()
    }
}
