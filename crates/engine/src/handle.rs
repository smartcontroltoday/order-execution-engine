use std::collections::BTreeMap;

use execution_gateway::{ClientOrderId, ExchangeGateway, Fill, InvalidId, QueryError, Symbol};
use rust_decimal::Decimal;
use thiserror::Error;
use tokio::{
    sync::{broadcast, mpsc, oneshot},
    task::{AbortHandle, JoinHandle},
};

use crate::{
    actor::{Actor, Command},
    clock::Clock,
    config::{ConfigError, EngineConfig},
    ids::IdGenerator,
    journal::{Journal, JournalError},
    order::{Order, OrderRequest},
    position::Position,
    risk::RiskRejection,
    state::OrderStatus,
};

/// The engine could not start.
#[derive(Debug, Error)]
pub enum StartError {
    /// Bad configuration.
    #[error(transparent)]
    Config(#[from] ConfigError),
    /// The engine failed while recovering.
    #[error(transparent)]
    Engine(#[from] EngineError),
    /// The venue did not answer well enough to reconcile in time.
    #[error("recovery did not finish in time; last venue error: {}",
        last_error.as_ref().map_or_else(|| "none".to_owned(), ToString::to_string))]
    RecoveryTimeout {
        /// The most recent failure of a venue request.
        last_error: Option<QueryError>,
    },
}

/// The engine stopped because it could no longer guarantee correct state.
#[derive(Debug, Error)]
pub enum EngineError {
    /// The journal failed. Continuing would let memory and disk diverge.
    #[error(transparent)]
    Journal(#[from] JournalError),
    /// A gateway call panicked.
    #[error("a gateway task failed: {0}")]
    GatewayTask(String),
    /// Client order id generation failed.
    #[error(transparent)]
    Id(#[from] InvalidId),
    /// Accounting failed on a fill that had passed validation.
    #[error(transparent)]
    Accounting(#[from] crate::position::Overflow),
}

/// Why an order was not accepted by the engine. Nothing was sent to the venue.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum SubmitError {
    /// A pre-trade check failed.
    #[error("risk check failed: {0}")]
    Risk(#[from] RiskRejection),
    /// The event stream is down or a reconciliation is running.
    #[error("the engine is not in sync with the venue")]
    NotReady,
    /// The request id was used before for a different order.
    #[error("this request id was already used for a different order")]
    RequestIdConflict,
    /// The engine has stopped.
    #[error("the engine has stopped")]
    Stopped,
}

/// Why a command was not executed.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum CommandError {
    /// No such order in the journal.
    #[error("unknown order")]
    UnknownOrder,
    /// The order is already final.
    #[error("the order is already {0}")]
    AlreadyFinal(OrderStatus),
    /// Reference prices must be positive.
    #[error("a reference price must be positive")]
    InvalidPrice,
    /// The engine has stopped.
    #[error("the engine has stopped")]
    Stopped,
}

/// A consistent copy of the engine's state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Snapshot {
    /// All orders, by id.
    pub orders: Vec<Order>,
    /// All booked fills in booking order.
    pub fills: Vec<Fill>,
    /// Positions by instrument.
    pub positions: BTreeMap<Symbol, Position>,
    /// Realised PnL of the current UTC day, net of fees in the settlement asset.
    pub daily_pnl: Decimal,
    /// The reason, if the kill switch is on.
    pub kill_switch: Option<String>,
    /// Whether new orders are accepted.
    pub ready: bool,
}

/// Notification about a change, sent after the change is durable.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EngineUpdate {
    /// An order was created or changed. Check [`Order::halted`] for escalations.
    Order(Order),
    /// A fill was booked.
    Fill(Fill),
    /// A venue message broke the contract and was quarantined.
    Anomaly(String),
    /// The kill switch was tripped (reason) or reset (`None`).
    KillSwitch(Option<String>),
    /// Repeated cancel attempts had no effect; the order is still live.
    CancelFailed(ClientOrderId),
    /// Whether new orders are accepted changed.
    Ready(bool),
}

/// What recovery did before the engine accepted commands.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RecoveryReport {
    /// Orders that were not final in the journal: id, state in the journal, state now.
    pub reconciled: Vec<(ClientOrderId, OrderStatus, OrderStatus)>,
    /// Fills that happened while the engine was away.
    pub recovered_fills: usize,
    /// Live orders at the venue that this engine did not place. They are left alone.
    pub foreign_open_orders: Vec<ClientOrderId>,
}

/// Cheap to clone; all methods are answered by the engine task.
#[derive(Debug, Clone)]
pub struct EngineHandle {
    commands: mpsc::Sender<Command>,
    updates: broadcast::Sender<EngineUpdate>,
}

impl EngineHandle {
    /// Checks, records and sends an order. Returns its id as soon as the order is
    /// durable; the venue's answer arrives as an [`EngineUpdate`].
    ///
    /// Submitting the same request again returns the id of its latest attempt, also if that one
    /// has ended. To try again on purpose, use a new request id.
    ///
    /// # Errors
    /// See [`SubmitError`]; the order was not sent.
    pub async fn submit(&self, request: OrderRequest) -> Result<ClientOrderId, SubmitError> {
        self.call(|reply| Command::Submit(request, reply)).await.ok_or(SubmitError::Stopped)?
    }

    /// Requests cancellation of an order or, if it was resent, of its current attempt.
    /// `Ok` means that the wish is durable, not that the order is canceled.
    ///
    /// # Errors
    /// If the order does not exist or is already final.
    pub async fn cancel(&self, id: &ClientOrderId) -> Result<(), CommandError> {
        let id = id.clone();
        self.call(|reply| Command::Cancel(id, reply)).await.ok_or(CommandError::Stopped)?
    }

    /// Requests cancellation of every order that is not final.
    ///
    /// # Errors
    /// Only if the engine has stopped.
    pub async fn cancel_all(&self) -> Result<(), CommandError> {
        self.call(Command::CancelAll).await.ok_or(CommandError::Stopped)
    }

    /// Refuses new orders and cancels all open ones. Survives a restart.
    ///
    /// # Errors
    /// Only if the engine has stopped.
    pub async fn trip_kill_switch(&self, reason: impl Into<String>) -> Result<(), CommandError> {
        let reason = Some(reason.into());
        self.call(|reply| Command::KillSwitch(reason, reply)).await.ok_or(CommandError::Stopped)
    }

    /// Allows new orders again.
    ///
    /// # Errors
    /// Only if the engine has stopped.
    pub async fn reset_kill_switch(&self) -> Result<(), CommandError> {
        self.call(|reply| Command::KillSwitch(None, reply)).await.ok_or(CommandError::Stopped)
    }

    /// Supplies the market price that the price collar and market order notional use.
    ///
    /// # Errors
    /// If the price is not positive.
    pub async fn set_reference_price(
        &self,
        symbol: Symbol,
        price: Decimal,
    ) -> Result<(), CommandError> {
        if price <= Decimal::ZERO {
            return Err(CommandError::InvalidPrice);
        }
        self.call(|reply| Command::ReferencePrice(symbol, price, reply))
            .await
            .ok_or(CommandError::Stopped)
    }

    /// The current version of an order.
    ///
    /// # Errors
    /// If the order does not exist.
    pub async fn order(&self, id: &ClientOrderId) -> Result<Order, CommandError> {
        let id = id.clone();
        self.call(|reply| Command::Order(id, reply)).await.ok_or(CommandError::Stopped)?
    }

    /// A copy of everything.
    ///
    /// # Errors
    /// Only if the engine has stopped.
    pub async fn snapshot(&self) -> Result<Snapshot, CommandError> {
        self.call(Command::Snapshot).await.ok_or(CommandError::Stopped)
    }

    /// Subscribes to changes. A slow receiver loses the oldest ones (`Lagged`)
    /// and should then take a [`snapshot`](Self::snapshot).
    #[must_use]
    pub fn updates(&self) -> broadcast::Receiver<EngineUpdate> {
        self.updates.subscribe()
    }

    async fn call<T>(&self, command: impl FnOnce(oneshot::Sender<T>) -> Command) -> Option<T> {
        let (reply, answer) = oneshot::channel();
        self.commands.send(command(reply)).await.ok()?;
        answer.await.ok()
    }
}

/// Entry point.
#[derive(Debug)]
pub struct Engine;

impl Engine {
    /// Recovers from the journal, reconciles with the venue and starts the engine task.
    ///
    /// Commands are impossible before the reconciliation has finished, because
    /// the handle does not exist until then.
    ///
    /// # Errors
    /// If the configuration, the journal or the reconciliation fails.
    pub async fn start<G: ExchangeGateway, J: Journal>(
        config: EngineConfig,
        gateway: G,
        journal: J,
        clock: Clock,
        ids: IdGenerator,
    ) -> Result<RunningEngine, StartError> {
        config.validate()?;
        let (commands, receiver) = mpsc::channel(config.command_capacity);
        let (updates, _) = broadcast::channel(config.update_capacity);
        let mut actor =
            Actor::restore(config, gateway, journal, clock, ids, receiver, updates.clone()).await?;
        let recovery = actor.recover().await?;
        let task = tokio::spawn(actor.run());
        let guard = AbortOnDrop(task.abort_handle());
        let handle = EngineHandle { commands, updates };
        Ok(RunningEngine { handle, recovery, task, _guard: guard })
    }
}

/// Aborts a task when dropped.
#[derive(Debug)]
struct AbortOnDrop(AbortHandle);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// A started engine. Dropping this value stops the engine task, so that no detached engine keeps
/// trading.
#[derive(Debug)]
pub struct RunningEngine {
    /// Use this to talk to the engine.
    pub handle: EngineHandle,
    /// What was found while recovering.
    pub recovery: RecoveryReport,
    task: JoinHandle<Result<(), EngineError>>,
    _guard: AbortOnDrop,
}

impl RunningEngine {
    /// Stops the engine task. Orders at the venue stay as they are.
    ///
    /// # Errors
    /// If the engine had failed.
    pub async fn shutdown(self) -> Result<(), EngineError> {
        // An error means that the task has already ended; `wait` reports why.
        let _ = self.handle.commands.send(Command::Shutdown).await;
        self.wait().await
    }

    /// Waits until the engine stops on its own.
    ///
    /// # Errors
    /// The reason, if it failed.
    pub async fn wait(self) -> Result<(), EngineError> {
        match self.task.await {
            Ok(result) => result,
            Err(error) => Err(EngineError::GatewayTask(error.to_string())),
        }
    }

    /// Drops the engine at its current await point without any cleanup, like a crash.
    pub async fn abort(self) {
        self.task.abort();
        let _ = self.task.await;
    }
}
