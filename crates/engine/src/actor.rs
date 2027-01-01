//! The single task that owns all order state.
//!
//! Pattern of every change: copy the order, compute the new version, commit it to the journal,
//! then update the memory, and only then act on the outside world.

use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    time::Duration,
};

use chrono::{TimeDelta, Utc};
use execution_gateway::{
    CancelError, ClientOrderId, EventStream, ExchangeGateway, Fill, GatewayEvent, OrderReport,
    PlaceError, QueryError, QueryOutcome, SubscribeError, Symbol, VenueOrderStatus,
};
use rust_decimal::Decimal;
use tokio::{
    sync::{broadcast, mpsc, oneshot},
    task::JoinSet,
    time::{Instant, sleep, timeout, timeout_at},
};
use tracing::{debug, error, info, warn};

use crate::{
    book::{Book, FillCheck, progress},
    clock::Clock,
    config::EngineConfig,
    handle::{
        CommandError, EngineError, EngineUpdate, RecoveryReport, Snapshot, StartError, SubmitError,
    },
    ids::IdGenerator,
    journal::{Anomaly, Journal, JournalTx},
    order::{Order, OrderRequest},
    risk::{ReferencePrice, RiskCheck, RiskRejection},
    state::{OrderStatus, Trigger, next_status},
};

type Reply<T> = oneshot::Sender<T>;

#[derive(Debug)]
pub(crate) enum Command {
    Submit(OrderRequest, Reply<Result<ClientOrderId, SubmitError>>),
    Cancel(ClientOrderId, Reply<Result<(), CommandError>>),
    CancelAll(Reply<()>),
    KillSwitch(Option<String>, Reply<()>),
    ReferencePrice(Symbol, Decimal, Reply<()>),
    Order(ClientOrderId, Reply<Result<Order, CommandError>>),
    Snapshot(Reply<Snapshot>),
    Shutdown,
}

/// Result of work that ran outside the engine task.
enum Completion {
    Placed(ClientOrderId, Result<OrderReport, PlaceError>),
    Canceled(ClientOrderId, Result<OrderReport, CancelError>),
    RetryCancel(ClientOrderId),
    Resolved {
        id: ClientOrderId,
        query: Result<QueryOutcome, QueryError>,
        trades: Result<Vec<Fill>, QueryError>,
    },
    Reconciled(Result<(Vec<OrderReport>, Vec<Fill>), QueryError>),
    ReconcileDue,
    Subscribed(Result<EventStream, SubscribeError>),
}

enum Input {
    Command(Option<Command>),
    Completion(Completion),
    Event(Option<GatewayEvent>),
}

#[derive(PartialEq, Eq)]
enum Flow {
    Continue,
    Stop,
}

/// Where a report came from.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Source {
    /// The event stream or a request's own answer; may be older than what we know.
    Message,
    /// A status query made on purpose; reflects the venue's state now.
    Query,
}

#[derive(Default)]
struct Reconciliation {
    running: bool,
    again: bool,
    failures: u32,
}

pub(crate) struct Actor<G, J> {
    config: EngineConfig,
    gateway: std::sync::Arc<G>,
    journal: J,
    clock: Clock,
    ids: IdGenerator,
    commands: mpsc::Receiver<Command>,
    updates: broadcast::Sender<EngineUpdate>,

    book: Book,
    kill_switch: Option<String>,
    references: BTreeMap<Symbol, ReferencePrice>,

    tasks: JoinSet<Completion>,
    events: Option<EventStream>,
    /// The event stream is up.
    connected: bool,
    /// A reconciliation has finished since the last possible gap.
    synced: bool,
    /// Commands are not served yet and nothing may be resent.
    recovering: bool,
    subscribe_failures: u32,
    reconciliation: Reconciliation,
    placing: BTreeSet<ClientOrderId>,
    canceling: BTreeSet<ClientOrderId>,
    cancel_attempts: BTreeMap<ClientOrderId, u32>,
    /// Orders being queried, with the number of attempts so far.
    resolving: BTreeMap<ClientOrderId, u32>,

    quarantined: BTreeSet<(Symbol, String)>,
    foreign: BTreeSet<ClientOrderId>,
    last_error: Option<QueryError>,
}

fn delta(duration: Duration) -> TimeDelta {
    TimeDelta::from_std(duration).unwrap_or(TimeDelta::zero())
}

async fn limited<T>(
    limit: Duration,
    request: impl Future<Output = Result<T, QueryError>>,
) -> Result<T, QueryError> {
    timeout(limit, request)
        .await
        .unwrap_or_else(|_| Err(QueryError::Unavailable { reason: "engine timeout".into() }))
}

async fn next_event(events: &mut Option<EventStream>) -> Option<GatewayEvent> {
    match events {
        Some(stream) => stream.recv().await,
        None => std::future::pending().await,
    }
}

impl<G: ExchangeGateway, J: Journal> Actor<G, J> {
    // ---------------------------------------------------------------- lifecycle

    pub async fn restore(
        config: EngineConfig,
        gateway: G,
        mut journal: J,
        clock: Clock,
        ids: IdGenerator,
        commands: mpsc::Receiver<Command>,
        updates: broadcast::Sender<EngineUpdate>,
    ) -> Result<Self, EngineError> {
        let state = journal.load().await?;
        let kill_switch = state.kill_switch.clone();
        let book = Book::restore(&config.risk.settlement_asset, state)?;
        Ok(Self {
            config,
            gateway: std::sync::Arc::new(gateway),
            journal,
            clock,
            ids,
            commands,
            updates,
            book,
            kill_switch,
            references: BTreeMap::new(),
            tasks: JoinSet::new(),
            events: None,
            connected: false,
            synced: false,
            recovering: true,
            subscribe_failures: 0,
            reconciliation: Reconciliation::default(),
            placing: BTreeSet::new(),
            canceling: BTreeSet::new(),
            cancel_attempts: BTreeMap::new(),
            resolving: BTreeMap::new(),
            quarantined: BTreeSet::new(),
            foreign: BTreeSet::new(),
            last_error: None,
        })
    }

    /// Brings the journal and the venue into agreement. No command is served meanwhile.
    pub async fn recover(&mut self) -> Result<RecoveryReport, StartError> {
        let before: Vec<_> =
            self.book.undone().map(|o| (o.client_order_id.clone(), o.status)).collect();
        let fills_before = self.book.fills().len();

        // The previous process may have died before or after sending these.
        let interrupted: Vec<Order> = self
            .book
            .orders()
            .filter(|o| o.status == OrderStatus::PendingNew)
            .map(|o| {
                let mut order = o.clone();
                advance(&mut order, Trigger::PlaceOutcomeUnknown);
                order
            })
            .collect();
        if !interrupted.is_empty() {
            let tx = JournalTx { updated: interrupted, ..JournalTx::new(self.clock.now()) };
            self.commit(tx).await?;
        }

        self.subscribe(Duration::ZERO);
        let deadline = Instant::now() + self.config.recovery_timeout;
        while !(self.synced && self.resolving.is_empty()) {
            match timeout_at(deadline, self.turn(false)).await {
                Ok(result) => {
                    result?;
                }
                Err(_) => {
                    return Err(StartError::RecoveryTimeout { last_error: self.last_error.take() });
                }
            }
        }
        self.recovering = false;
        self.check_daily_loss().await?;
        let interval = self.config.reconcile_interval;
        self.after(interval, Completion::ReconcileDue);

        let reconciled = before
            .into_iter()
            .filter_map(|(id, old)| self.book.order(&id).map(|o| (id.clone(), old, o.status)))
            .collect();
        Ok(RecoveryReport {
            reconciled,
            recovered_fills: self.book.fills().len() - fills_before,
            foreign_open_orders: self.foreign.iter().cloned().collect(),
        })
    }

    pub async fn run(mut self) -> Result<(), EngineError> {
        loop {
            match self.turn(true).await {
                Ok(Flow::Continue) => {}
                Ok(Flow::Stop) => return Ok(()),
                Err(reason) => {
                    error!(%reason, "engine stopped");
                    return Err(reason);
                }
            }
        }
    }

    /// Waits for one input and handles it completely.
    async fn turn(&mut self, accept_commands: bool) -> Result<Flow, EngineError> {
        // Biased: a fixed order keeps test runs reproducible, and the kill switch goes first.
        // Callers wait for an answer to each command, which bounds the load from that side.
        let input = tokio::select! {
            biased;
            command = self.commands.recv(), if accept_commands => Input::Command(command),
            Some(done) = self.tasks.join_next() => match done {
                Ok(completion) => Input::Completion(completion),
                Err(e) => return Err(EngineError::GatewayTask(e.to_string())),
            },
            event = next_event(&mut self.events) => Input::Event(event),
        };
        match input {
            Input::Command(None | Some(Command::Shutdown)) => return Ok(Flow::Stop),
            Input::Command(Some(command)) => self.on_command(command).await?,
            Input::Completion(completion) => self.on_completion(completion).await?,
            Input::Event(event) => self.on_event(event).await?,
        }
        Ok(Flow::Continue)
    }

    /// Makes a step durable, then visible. The only place that changes `book`.
    async fn commit(&mut self, tx: JournalTx) -> Result<(), EngineError> {
        self.journal.commit(&tx).await?;
        if let Some(fill) = tx.fill {
            self.book.book_fill(fill.clone())?;
            self.publish(EngineUpdate::Fill(fill));
        }
        for order in tx.updated.into_iter().chain(tx.created) {
            debug!(id = %order.client_order_id, status = %order.status, filled = %order.filled,
                "order");
            self.book.put_order(order.clone());
            self.publish(EngineUpdate::Order(order));
        }
        if let Some(anomaly) = tx.anomaly {
            error!(what = anomaly.description, "venue message quarantined");
            self.publish(EngineUpdate::Anomaly(anomaly.description));
        }
        if let Some(state) = tx.kill_switch {
            warn!(?state, "kill switch");
            self.kill_switch.clone_from(&state);
            self.publish(EngineUpdate::KillSwitch(state));
        }
        Ok(())
    }

    async fn commit_if_changed(&mut self, order: Order) -> Result<(), EngineError> {
        if self.book.order(&order.client_order_id) == Some(&order) {
            return Ok(());
        }
        self.commit(JournalTx::update(self.clock.now(), order)).await
    }

    fn publish(&self, update: EngineUpdate) {
        // Fails only if nobody listens.
        let _ = self.updates.send(update);
    }

    fn after(&mut self, wait: Duration, completion: Completion) {
        self.tasks.spawn(async move {
            sleep(wait).await;
            completion
        });
    }

    fn backoff(&self, failures: u32) -> Duration {
        self.config
            .retry_base
            .saturating_mul(2u32.saturating_pow(failures))
            .min(self.config.retry_max)
    }

    // ---------------------------------------------------------------- commands

    async fn on_command(&mut self, command: Command) -> Result<(), EngineError> {
        // A failed reply means that the caller stopped waiting, which is its right.
        match command {
            Command::Submit(request, reply) => {
                let answer = self.submit(request).await?;
                let _ = reply.send(answer);
            }
            Command::Cancel(id, reply) => {
                let answer = self.cancel(&id).await?;
                let _ = reply.send(answer);
            }
            Command::CancelAll(reply) => {
                self.cancel_everything(None).await?;
                let _ = reply.send(());
            }
            Command::KillSwitch(Some(reason), reply) => {
                self.trip_kill_switch(reason).await?;
                let _ = reply.send(());
            }
            Command::KillSwitch(None, reply) => {
                if self.kill_switch.is_some() {
                    let mut tx = JournalTx::new(self.clock.now());
                    tx.kill_switch = Some(None);
                    self.commit(tx).await?;
                }
                let _ = reply.send(());
            }
            Command::ReferencePrice(symbol, price, reply) => {
                let at = self.clock.now();
                self.references.insert(symbol, ReferencePrice { price, at });
                let _ = reply.send(());
            }
            Command::Order(id, reply) => {
                let order = self.book.order(&id).cloned().ok_or(CommandError::UnknownOrder);
                let _ = reply.send(order);
            }
            Command::Snapshot(reply) => {
                let _ = reply.send(self.snapshot());
            }
            Command::Shutdown => {}
        }
        Ok(())
    }

    fn snapshot(&self) -> Snapshot {
        Snapshot {
            orders: self.book.orders().cloned().collect(),
            fills: self.book.fills().to_vec(),
            positions: self.book.positions().clone(),
            daily_pnl: self.book.daily_pnl(self.clock.now().date_naive()),
            kill_switch: self.kill_switch.clone(),
            ready: self.ready(),
        }
    }

    fn ready(&self) -> bool {
        self.connected && self.synced
    }

    fn check_risk(
        &self,
        request: &OrderRequest,
        replaces: Option<&ClientOrderId>,
    ) -> Result<(), RiskRejection> {
        RiskCheck {
            limits: &self.config.risk,
            book: &self.book,
            references: &self.references,
            kill_switch: self.kill_switch.as_deref(),
            now: self.clock.now(),
            replaces,
        }
        .check(request)
    }

    async fn submit(
        &mut self,
        request: OrderRequest,
    ) -> Result<Result<ClientOrderId, SubmitError>, EngineError> {
        if let Some(existing) = self.book.latest(&request.request_id) {
            return Ok(if existing.request == request {
                Ok(existing.client_order_id.clone())
            } else {
                Err(SubmitError::RequestIdConflict)
            });
        }
        if !self.ready() {
            return Ok(Err(SubmitError::NotReady));
        }
        if let Err(rejection) = self.check_risk(&request, None) {
            info!(%rejection, request = %request.request_id, "order refused");
            return Ok(Err(rejection.into()));
        }
        let order = self.new_attempt(request, 0)?;
        let id = order.client_order_id.clone();
        self.commit(JournalTx { created: vec![order.clone()], ..JournalTx::new(order.created_at) })
            .await?;
        self.send_place(&order);
        Ok(Ok(id))
    }

    fn new_attempt(&mut self, request: OrderRequest, attempt: u32) -> Result<Order, EngineError> {
        let now = self.clock.now();
        Ok(Order {
            client_order_id: self.ids.next_id()?,
            request,
            attempt,
            status: OrderStatus::PendingNew,
            filled: Decimal::ZERO,
            venue_filled: Decimal::ZERO,
            venue_order_id: None,
            acknowledged: false,
            cancel_requested: false,
            halted: None,
            reason: None,
            created_at: now,
            accept_before: now + delta(self.config.accept_window),
        })
    }

    /// Must only be called with an order that was committed as `PendingNew` just before.
    fn send_place(&mut self, order: &Order) {
        let id = order.client_order_id.clone();
        self.placing.insert(id.clone());
        let gateway = self.gateway.clone();
        let request = order.to_new_order();
        let limit = self.config.request_timeout;
        self.tasks.spawn(async move {
            let result = timeout(limit, gateway.place(request)).await.unwrap_or_else(|_| {
                Err(PlaceError::OutcomeUnknown { reason: "engine timeout".into() })
            });
            Completion::Placed(id, result)
        });
    }

    async fn cancel(
        &mut self,
        id: &ClientOrderId,
    ) -> Result<Result<(), CommandError>, EngineError> {
        let current =
            self.book.order(id).and_then(|o| self.book.latest(&o.request.request_id)).cloned();
        let Some(mut order) = current else {
            return Ok(Err(CommandError::UnknownOrder));
        };
        if order.status.is_terminal() {
            return Ok(Err(CommandError::AlreadyFinal(order.status)));
        }
        let id = order.client_order_id.clone();
        self.cancel_attempts.remove(&id);
        order.cancel_requested = true;
        self.commit_if_changed(order).await?;
        self.drive_cancel(&id).await?;
        Ok(Ok(()))
    }

    /// Wishes to cancel everything, optionally tripping the kill switch in the same step.
    async fn cancel_everything(&mut self, kill: Option<String>) -> Result<(), EngineError> {
        let live: Vec<Order> =
            self.book.orders().filter(|o| !o.status.is_terminal()).cloned().collect();
        let mut tx = JournalTx::new(self.clock.now());
        tx.kill_switch = kill.map(Some);
        for order in live.iter().filter(|o| !o.cancel_requested) {
            tx.updated.push(Order { cancel_requested: true, ..order.clone() });
        }
        if tx.kill_switch.is_some() || !tx.updated.is_empty() {
            self.commit(tx).await?;
        }
        for order in live {
            self.cancel_attempts.remove(&order.client_order_id);
            self.drive_cancel(&order.client_order_id).await?;
        }
        Ok(())
    }

    async fn trip_kill_switch(&mut self, reason: String) -> Result<(), EngineError> {
        if self.kill_switch.is_some() {
            return Ok(());
        }
        // `drive_cancel` never trips the kill switch, so this recursion is finite; the box
        // only gives the future a known size.
        Box::pin(self.cancel_everything(Some(reason))).await
    }

    /// Sends a cancel if one is wanted and the order is known to be live.
    async fn drive_cancel(&mut self, id: &ClientOrderId) -> Result<(), EngineError> {
        let Some(mut order) = self.book.order(id).cloned() else { return Ok(()) };
        let live = matches!(order.status, OrderStatus::New | OrderStatus::PartiallyFilled);
        let already_filled = order.venue_filled >= order.request.quantity;
        if !order.cancel_requested || !live || already_filled || self.canceling.contains(id) {
            return Ok(());
        }
        let attempts = self.cancel_attempts.entry(id.clone()).or_default();
        if *attempts >= self.config.max_cancel_attempts {
            warn!(%id, "cancel has no effect, giving up");
            order.cancel_requested = false;
            self.commit_if_changed(order).await?;
            self.publish(EngineUpdate::CancelFailed(id.clone()));
            return Ok(());
        }
        *attempts += 1;
        advance(&mut order, Trigger::CancelSent);
        self.commit_if_changed(order).await?;

        self.canceling.insert(id.clone());
        let (gateway, id) = (self.gateway.clone(), id.clone());
        let limit = self.config.request_timeout;
        self.tasks.spawn(async move {
            let result = timeout(limit, gateway.cancel(&id)).await.unwrap_or_else(|_| {
                Err(CancelError::OutcomeUnknown { reason: "engine timeout".into() })
            });
            Completion::Canceled(id, result)
        });
        Ok(())
    }

    // ---------------------------------------------------------------- venue messages

    async fn on_event(&mut self, event: Option<GatewayEvent>) -> Result<(), EngineError> {
        match event {
            Some(GatewayEvent::Order(report)) => self.apply_report(report, Source::Message).await?,
            Some(GatewayEvent::Fill(fill)) => self.apply_fill(fill).await?,
            Some(GatewayEvent::Disconnected { reason, .. }) => {
                warn!(reason, "event stream lost");
                self.set_link(false);
            }
            Some(GatewayEvent::Reconnected { .. }) => {
                info!("event stream is back");
                self.set_link(true);
                self.reconcile();
            }
            Some(GatewayEvent::GapDetected { reason, .. }) => {
                warn!(reason, "gap in the event stream");
                self.set_link(self.connected);
                self.reconcile();
            }
            None => {
                warn!("the gateway ended the event stream");
                self.events = None;
                self.set_link(false);
                self.subscribe(self.backoff(self.subscribe_failures));
            }
        }
        Ok(())
    }

    /// Updates the link state after something that may have lost events.
    fn set_link(&mut self, connected: bool) {
        let was_ready = self.ready();
        self.connected = connected;
        self.synced = false;
        if was_ready {
            self.publish(EngineUpdate::Ready(false));
        }
    }

    async fn on_completion(&mut self, completion: Completion) -> Result<(), EngineError> {
        match completion {
            Completion::Placed(id, result) => self.on_placed(id, result).await,
            Completion::Canceled(id, result) => self.on_canceled(id, result).await,
            Completion::RetryCancel(id) => self.drive_cancel(&id).await,
            Completion::Resolved { id, query, trades } => self.on_resolved(id, query, trades).await,
            Completion::Reconciled(result) => self.on_reconciled(result).await,
            Completion::ReconcileDue => {
                if self.kill_switch.is_some() {
                    // Keep trying to get flat of open orders, also after `CancelFailed`.
                    self.cancel_everything(None).await?;
                }
                if !self.synced || self.book.undone().next().is_some() {
                    self.reconcile();
                }
                self.after(self.config.reconcile_interval, Completion::ReconcileDue);
                Ok(())
            }
            Completion::Subscribed(Ok(stream)) => {
                self.events = Some(stream);
                self.subscribe_failures = 0;
                self.set_link(true);
                self.reconcile();
                Ok(())
            }
            Completion::Subscribed(Err(reason)) => {
                warn!(%reason, "cannot subscribe");
                self.last_error = Some(QueryError::Unavailable { reason: reason.to_string() });
                self.subscribe(self.backoff(self.subscribe_failures));
                self.subscribe_failures = self.subscribe_failures.saturating_add(1);
                Ok(())
            }
        }
    }

    async fn on_placed(
        &mut self,
        id: ClientOrderId,
        result: Result<OrderReport, PlaceError>,
    ) -> Result<(), EngineError> {
        self.placing.remove(&id);
        match result {
            Ok(report) if report.client_order_id == id => {
                self.apply_report(report, Source::Message).await?;
            }
            Ok(report) => {
                let what = format!("answer to {id} is about {}", report.client_order_id);
                self.quarantine(what, None).await?;
                self.place_outcome_unknown(&id, "answer about another order").await?;
            }
            Err(PlaceError::Rejected { reason }) => {
                let Some(mut order) = self.book.order(&id).cloned() else { return Ok(()) };
                if order.status == OrderStatus::PendingNew {
                    advance(&mut order, Trigger::NotAccepted);
                    order.reason = Some(reason);
                    self.commit_if_changed(order).await?;
                } else {
                    // The stream already showed something else. Ask.
                    self.resolve(&id);
                }
            }
            Err(PlaceError::NotSent { reason }) => {
                if self.book.order(&id).is_some_and(|o| o.status == OrderStatus::PendingNew) {
                    self.close_not_accepted(&id, format!("not sent: {reason}")).await?;
                } else {
                    self.resolve(&id);
                }
            }
            Err(PlaceError::OutcomeUnknown { reason }) => {
                self.place_outcome_unknown(&id, &reason).await?;
            }
        }
        Ok(())
    }

    async fn place_outcome_unknown(
        &mut self,
        id: &ClientOrderId,
        reason: &str,
    ) -> Result<(), EngineError> {
        let Some(mut order) = self.book.order(id).cloned() else { return Ok(()) };
        if order.status == OrderStatus::PendingNew {
            warn!(%id, reason, "outcome of the order is unknown, asking the venue");
            advance(&mut order, Trigger::PlaceOutcomeUnknown);
            self.commit_if_changed(order).await?;
            self.resolve(id);
        }
        Ok(())
    }

    async fn on_canceled(
        &mut self,
        id: ClientOrderId,
        result: Result<OrderReport, CancelError>,
    ) -> Result<(), EngineError> {
        self.canceling.remove(&id);
        match result {
            Ok(report) if report.client_order_id == id => {
                self.apply_report(report, Source::Message).await?;
                if self.needs_resolution(&id) {
                    self.resolve(&id);
                }
            }
            // Refused: probably already final. Or an answer about something else.
            Ok(_) | Err(CancelError::Rejected { .. }) => self.resolve(&id),
            Err(CancelError::NotSent { reason }) => {
                warn!(%id, reason, "cancel was not sent");
                self.change(&id, Trigger::CancelIneffective).await?;
                let failures = self.cancel_attempts.get(&id).copied().unwrap_or(0);
                self.after(self.backoff(failures), Completion::RetryCancel(id));
            }
            Err(CancelError::OutcomeUnknown { reason }) => {
                warn!(%id, reason, "outcome of the cancel is unknown, asking the venue");
                self.change(&id, Trigger::CancelOutcomeUnknown).await?;
                self.resolve(&id);
            }
        }
        Ok(())
    }

    async fn change(&mut self, id: &ClientOrderId, trigger: Trigger) -> Result<(), EngineError> {
        let Some(mut order) = self.book.order(id).cloned() else { return Ok(()) };
        advance(&mut order, trigger);
        self.commit_if_changed(order).await
    }

    /// Books a fill exactly once, whatever state the order is in.
    async fn apply_fill(&mut self, fill: Fill) -> Result<(), EngineError> {
        match self.book.check_fill(&fill) {
            FillCheck::New => {}
            FillCheck::Duplicate => return Ok(()),
            FillCheck::Foreign => {
                let id = fill.client_order_id.clone();
                return self.foreign_order(id, Some(fill)).await;
            }
            FillCheck::Invalid(why) => {
                let what = format!("fill {} of {}: {why}", fill.trade_id, fill.client_order_id);
                return self.quarantine(what, Some(fill)).await;
            }
        }
        let id = fill.client_order_id.clone();
        let Some(mut order) = self.book.order(&id).cloned() else { return Ok(()) };
        let was_rejected = order.status == OrderStatus::Rejected;
        order.filled += fill.quantity;
        order.venue_filled = order.venue_filled.max(order.filled);
        order.acknowledged = true;
        advance(&mut order, Trigger::Fill);
        release(&mut order);
        let mut tx = JournalTx::update(self.clock.now(), order);
        tx.fill = Some(fill);
        self.commit(tx).await?;

        if was_rejected {
            self.trip_kill_switch(format!("rejected order {id} was filled")).await?;
        }
        self.check_daily_loss().await?;
        self.drive_cancel(&id).await
    }

    async fn check_daily_loss(&mut self) -> Result<(), EngineError> {
        let realized = self.book.daily_pnl(self.clock.now().date_naive());
        let limit = self.config.risk.daily_loss_limit;
        if realized <= -limit {
            self.trip_kill_switch(format!("daily loss {realized} reached the limit {limit}"))
                .await?;
        }
        Ok(())
    }

    async fn apply_report(
        &mut self,
        report: OrderReport,
        source: Source,
    ) -> Result<(), EngineError> {
        let id = report.client_order_id.clone();
        let Some(mut order) = self.book.order(&id).cloned() else {
            return self.foreign_order(id, None).await;
        };
        if report.symbol != order.request.symbol
            || report.filled_quantity > order.request.quantity
            || report.filled_quantity < Decimal::ZERO
        {
            return self
                .quarantine(format!("report does not fit order {id}: {report:?}"), None)
                .await;
        }

        // An order that was refused, or proven never accepted, must not come to life.
        let revived = order.status == OrderStatus::Rejected
            && !order.acknowledged
            && report.status != VenueOrderStatus::Rejected;

        order.acknowledged = true;
        order.venue_order_id = Some(report.venue_order_id);
        order.venue_filled = order.venue_filled.max(report.filled_quantity);
        if revived {
            advance(&mut order, Trigger::Revived);
        }
        let trigger = match report.status {
            VenueOrderStatus::New | VenueOrderStatus::PartiallyFilled
                if source == Source::Query && !self.canceling.contains(&id) =>
            {
                advance(&mut order, Trigger::CancelIneffective);
                Trigger::ReportedLive
            }
            // `Filled` is entered through fills only, so that the books always add up.
            VenueOrderStatus::New
            | VenueOrderStatus::PartiallyFilled
            | VenueOrderStatus::Filled => Trigger::ReportedLive,
            VenueOrderStatus::Canceled => Trigger::ReportedCanceled,
            VenueOrderStatus::Expired => Trigger::ReportedExpired,
            VenueOrderStatus::Rejected => Trigger::ReportedRejected,
        };
        let before = order.status;
        advance(&mut order, trigger);
        if order.status != before && report.reason.is_some() {
            order.reason = report.reason;
        }
        release(&mut order);
        let settled = order.is_settled();
        self.commit_if_changed(order).await?;

        if revived {
            self.trip_kill_switch(format!("rejected order {id} is known to the venue")).await?;
        }
        if !settled {
            self.resolve(&id);
        }
        self.drive_cancel(&id).await
    }

    /// Something about an order that is not in the journal.
    async fn foreign_order(
        &mut self,
        id: ClientOrderId,
        fill: Option<Fill>,
    ) -> Result<(), EngineError> {
        if self.ids.is_own(&id) {
            // Our prefix: the journal was lost or replaced by an old copy.
            return self.quarantine(format!("order {id} is missing in the journal"), fill).await;
        }
        if self.foreign.insert(id.clone()) {
            warn!(%id, "ignoring an order that this engine did not place");
        }
        Ok(())
    }

    /// Records a message that breaks the contract and stops trading.
    async fn quarantine(
        &mut self,
        description: String,
        fill: Option<Fill>,
    ) -> Result<(), EngineError> {
        let key = match &fill {
            Some(fill) => (fill.symbol.clone(), fill.trade_id.to_string()),
            None => match Symbol::new("-") {
                Ok(symbol) => (symbol, description.clone()),
                Err(e) => return Err(e.into()),
            },
        };
        // The same message comes back with every reconciliation; one record is enough.
        if self.quarantined.insert(key) {
            let mut tx = JournalTx::new(self.clock.now());
            tx.anomaly = Some(Anomaly { description: description.clone(), fill });
            self.commit(tx).await?;
        }
        self.trip_kill_switch(description).await
    }

    // ---------------------------------------------------------------- finding out the truth

    /// Whether the engine has to ask the venue about this order.
    fn needs_resolution(&self, id: &ClientOrderId) -> bool {
        self.book.order(id).is_some_and(|o| {
            o.status == OrderStatus::Unknown
                || !o.is_settled()
                || (o.status == OrderStatus::PendingCancel && !self.canceling.contains(id))
        })
    }

    /// Starts to query an order, unless that is already going on.
    fn resolve(&mut self, id: &ClientOrderId) {
        if !self.resolving.contains_key(id) {
            self.resolving.insert(id.clone(), 0);
            self.ask(id.clone(), Duration::ZERO);
        }
    }

    fn ask(&mut self, id: ClientOrderId, wait: Duration) {
        let since = self.book.order(&id).map_or_else(Utc::now, |o| o.created_at)
            - delta(self.config.clock_skew_allowance);
        let gateway = self.gateway.clone();
        let limit = self.config.request_timeout;
        self.tasks.spawn(async move {
            sleep(wait).await;
            // Status first: the trades are then at least as recent as the status.
            let query = limited(limit, gateway.query(&id)).await;
            let trades = limited(limit, gateway.trades_since(since)).await;
            Completion::Resolved { id, query, trades }
        });
    }

    async fn on_resolved(
        &mut self,
        id: ClientOrderId,
        query: Result<QueryOutcome, QueryError>,
        trades: Result<Vec<Fill>, QueryError>,
    ) -> Result<(), EngineError> {
        let trades_known = match trades {
            Ok(fills) => {
                for fill in fills {
                    self.apply_fill(fill).await?;
                }
                true
            }
            Err(e) => {
                self.last_error = Some(e);
                false
            }
        };
        let attempt = self.resolving.get(&id).copied().unwrap_or(0);
        let mut wait = self.backoff(attempt);
        let mut answered = false;
        match query {
            Ok(QueryOutcome::Found(report)) if report.client_order_id == id => {
                self.apply_report(report, Source::Query).await?;
                answered = true;
            }
            Ok(QueryOutcome::Found(report)) => {
                let what = format!("query for {id} returned {}", report.client_order_id);
                self.quarantine(what, None).await?;
            }
            Ok(QueryOutcome::NotFound { complete_up_to }) => {
                let Some(order) = self.book.order(&id).cloned() else { return Ok(()) };
                let conclusive = complete_up_to.is_some_and(|t| t > order.accept_before);
                if order.status.is_terminal() {
                    answered = true;
                } else if conclusive && trades_known {
                    if order.acknowledged {
                        // Confirmed once and now gone. Never resend; a human must look.
                        self.change(&id, Trigger::LostByVenue).await?;
                    } else if order.status == OrderStatus::Unknown {
                        self.close_not_accepted(&id, "the venue never accepted it".into()).await?;
                        answered = true;
                    }
                } else if let Some(seen) = complete_up_to {
                    // The request may still arrive. Ask again once it no longer can.
                    let rest = (order.accept_before - seen).to_std().unwrap_or(Duration::ZERO);
                    wait = wait.max(rest + Duration::from_millis(1));
                }
            }
            Err(e) => self.last_error = Some(e),
        }

        let open = self.book.order(&id).is_some_and(|o| !o.status.is_terminal());
        let needed = self.needs_resolution(&id);
        if !needed && (answered || !open) {
            self.resolving.remove(&id);
        } else if attempt + 1 < self.config.max_resolve_attempts {
            self.resolving.insert(id.clone(), attempt + 1);
            self.ask(id, wait);
        } else {
            self.resolving.remove(&id);
            if needed {
                self.halt(&id).await?;
            }
        }
        Ok(())
    }

    /// Escalates: no automatic action on this order until the venue gives an answer.
    /// The periodic reconciliation keeps asking; its quantity still counts in the risk checks.
    async fn halt(&mut self, id: &ClientOrderId) -> Result<(), EngineError> {
        let Some(mut order) = self.book.order(id).cloned() else { return Ok(()) };
        if order.halted.is_none() {
            let why = match (&self.last_error, order.status) {
                (_, OrderStatus::PendingCancel) => "the cancel is not confirmed".to_owned(),
                (Some(e), _) => format!("no conclusive answer from the venue ({e})"),
                (None, _) => "no conclusive answer from the venue".to_owned(),
            };
            error!(%id, why, "order halted, manual check needed");
            order.halted = Some(why);
            self.commit_if_changed(order).await?;
        }
        Ok(())
    }

    /// Closes an order that provably cannot execute and, if the policy allows it, creates the
    /// next attempt with a new id in the same journal step.
    async fn close_not_accepted(
        &mut self,
        id: &ClientOrderId,
        reason: String,
    ) -> Result<(), EngineError> {
        let Some(mut order) = self.book.order(id).cloned() else { return Ok(()) };
        let was_halted = order.halted.take().is_some();
        advance(&mut order, Trigger::NotAccepted);
        order.reason = Some(reason);

        let first_created = self
            .book
            .orders()
            .filter(|o| o.request.request_id == order.request.request_id)
            .map(|o| o.created_at)
            .min()
            .unwrap_or(order.created_at);
        let fresh = self.clock.now() - first_created <= delta(self.config.resend_max_age);
        let resend = order.attempt < self.config.max_resends
            && fresh
            && self.ready()
            && !self.recovering
            && !order.cancel_requested
            && !was_halted
            && self.check_risk(&order.request, Some(id)).is_ok();

        let next = if resend {
            Some(self.new_attempt(order.request.clone(), order.attempt + 1)?)
        } else {
            None
        };
        let mut tx = JournalTx::update(self.clock.now(), order);
        tx.created.extend(next.clone());
        self.commit(tx).await?;
        if let Some(next) = next {
            info!(old = %id, new = %next.client_order_id, "resending with a new id");
            self.send_place(&next);
        }
        Ok(())
    }

    // ---------------------------------------------------------------- reconciliation

    fn subscribe(&mut self, wait: Duration) {
        let gateway = self.gateway.clone();
        let limit = self.config.request_timeout;
        self.tasks.spawn(async move {
            sleep(wait).await;
            Completion::Subscribed(
                timeout(limit, gateway.subscribe())
                    .await
                    .unwrap_or_else(|_| Err(SubscribeError { reason: "engine timeout".into() })),
            )
        });
    }

    /// Compares all open orders and recent trades with the venue.
    fn reconcile(&mut self) {
        if self.reconciliation.running {
            // The running one may have started before the gap.
            self.reconciliation.again = true;
        } else {
            self.start_reconciliation(Duration::ZERO);
        }
    }

    fn start_reconciliation(&mut self, wait: Duration) {
        self.reconciliation.running = true;
        self.reconciliation.again = false;
        let since = self.book.oldest_undone().unwrap_or_else(|| self.clock.now())
            - delta(self.config.clock_skew_allowance);
        let gateway = self.gateway.clone();
        let limit = self.config.request_timeout;
        self.tasks.spawn(async move {
            sleep(wait).await;
            let result = async {
                let orders = limited(limit, gateway.open_orders()).await?;
                let trades = limited(limit, gateway.trades_since(since)).await?;
                Ok((orders, trades))
            };
            Completion::Reconciled(result.await)
        });
    }

    async fn on_reconciled(
        &mut self,
        result: Result<(Vec<OrderReport>, Vec<Fill>), QueryError>,
    ) -> Result<(), EngineError> {
        self.reconciliation.running = false;
        let (reports, fills) = match result {
            Ok(found) => found,
            Err(e) => {
                warn!(reason = %e, "reconciliation failed, trying again");
                self.last_error = Some(e);
                let wait = self.backoff(self.reconciliation.failures);
                self.reconciliation.failures = self.reconciliation.failures.saturating_add(1);
                self.start_reconciliation(wait);
                return Ok(());
            }
        };
        self.reconciliation.failures = 0;
        for fill in fills {
            self.apply_fill(fill).await?;
        }
        let mut listed = BTreeSet::new();
        for report in reports {
            listed.insert(report.client_order_id.clone());
            self.apply_report(report, Source::Query).await?;
        }
        let missing: Vec<ClientOrderId> = self
            .book
            .undone()
            .map(|o| o.client_order_id.clone())
            .filter(|id| !listed.contains(id) && !self.placing.contains(id))
            .collect();
        for id in missing {
            self.resolve(&id);
        }
        if self.reconciliation.again {
            self.start_reconciliation(Duration::ZERO);
        } else if self.connected && !self.synced {
            self.synced = true;
            self.publish(EngineUpdate::Ready(true));
        }
        Ok(())
    }
}

/// Ends a halt once the truth is known.
fn release(order: &mut Order) {
    if order.status != OrderStatus::Unknown && order.is_settled() {
        order.halted = None;
    }
}

/// Applies a trigger to an order whose `filled` is already up to date.
fn advance(order: &mut Order, trigger: Trigger) {
    let progress = progress(order.filled, order.request.quantity);
    order.status = next_status(order.status, trigger, progress);
}
