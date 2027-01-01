use std::{fmt::Display, path::Path, str::FromStr, time::Duration};

use chrono::{DateTime, SecondsFormat, Utc};
use execution_gateway::{
    ClientOrderId, Fill, OrderKind, Side, Symbol, TimeInForce, TradeId, VenueOrderId,
};
use rust_decimal::Decimal;
use sqlx::{
    ConnectOptions, Connection, Row, SqliteConnection,
    sqlite::{
        SqliteConnectOptions, SqliteJournalMode, SqliteLockingMode, SqliteRow, SqliteSynchronous,
    },
};

use crate::{
    journal::{Journal, JournalError, JournalState, JournalTx},
    order::{Order, OrderRequest, RequestId},
    state::OrderStatus,
};

const SCHEMA_VERSION: i64 = 1;
const LOCK_WAIT: Duration = Duration::from_secs(5);

/// The journal in one SQLite file.
///
/// Uses a single connection with an exclusive lock, held until the journal is dropped
/// or the process dies, so that a second engine cannot use the same file.
#[derive(Debug)]
pub struct SqliteJournal {
    connection: SqliteConnection,
}

impl From<sqlx::Error> for JournalError {
    fn from(error: sqlx::Error) -> Self {
        let code = error.as_database_error().and_then(|e| e.code().map(|c| c.into_owned()));
        // SQLITE_BUSY and its extended codes have the low byte 5.
        match code.and_then(|c| c.parse::<i32>().ok()) {
            Some(code) if code & 0xff == 5 => JournalError::Locked,
            _ => JournalError::Storage(Box::new(error)),
        }
    }
}

impl SqliteJournal {
    /// Opens or creates the file. Every commit is synced to disk (`synchronous = FULL`).
    ///
    /// # Errors
    /// [`JournalError::Locked`] if another engine holds the file, otherwise a storage error.
    pub async fn open(path: impl AsRef<Path>) -> Result<Self, JournalError> {
        Self::open_with(path.as_ref(), SqliteSynchronous::Full).await
    }

    /// Like [`open`](Self::open) without waiting for the disk. A process crash
    /// loses nothing, a power failure can. For tests that run thousands of commits.
    ///
    /// # Errors
    /// Same as [`open`](Self::open).
    pub async fn open_without_fsync(path: impl AsRef<Path>) -> Result<Self, JournalError> {
        Self::open_with(path.as_ref(), SqliteSynchronous::Off).await
    }

    async fn open_with(path: &Path, sync: SqliteSynchronous) -> Result<Self, JournalError> {
        let options = SqliteConnectOptions::new()
            .filename(path)
            .create_if_missing(true)
            .locking_mode(SqliteLockingMode::Exclusive)
            .journal_mode(SqliteJournalMode::Wal)
            .synchronous(sync)
            .foreign_keys(true)
            .busy_timeout(LOCK_WAIT)
            .disable_statement_logging();
        let mut connection = SqliteConnection::connect_with(&options).await?;
        // In exclusive locking mode the first write takes the lock and keeps it.
        let mut tx = connection.begin_with("BEGIN IMMEDIATE").await?;
        let version: i64 = sqlx::query_scalar("PRAGMA user_version").fetch_one(&mut *tx).await?;
        match version {
            0 => {
                sqlx::raw_sql(include_str!("schema.sql")).execute(&mut *tx).await?;
            }
            SCHEMA_VERSION => {}
            other => {
                return Err(JournalError::Corrupt(format!("unsupported schema version {other}")));
            }
        }
        tx.commit().await?;
        Ok(Self { connection })
    }

    /// Closes the file and waits until the lock is released. Dropping the journal does the
    /// same in the background.
    ///
    /// # Errors
    /// If the database reports a problem while closing.
    pub async fn close(self) -> Result<(), JournalError> {
        Ok(self.connection.close().await?)
    }

    /// The history of all steps as `(time, order id, event)`, oldest first.
    ///
    /// # Errors
    /// If the database cannot be read.
    pub async fn audit_log(
        &mut self,
    ) -> Result<Vec<(String, Option<String>, String)>, JournalError> {
        let rows = sqlx::query("SELECT at, client_order_id, event FROM audit_log ORDER BY seq")
            .fetch_all(&mut self.connection)
            .await?;
        rows.iter()
            .map(|r| Ok((r.try_get(0)?, r.try_get(1)?, r.try_get(2)?)))
            .collect::<Result<_, sqlx::Error>>()
            .map_err(Into::into)
    }

    /// Descriptions of all quarantined venue messages, oldest first.
    ///
    /// # Errors
    /// If the database cannot be read.
    pub async fn anomalies(&mut self) -> Result<Vec<String>, JournalError> {
        Ok(sqlx::query_scalar("SELECT description FROM anomalies ORDER BY seq")
            .fetch_all(&mut self.connection)
            .await?)
    }
}

fn time_text(at: DateTime<Utc>) -> String {
    at.to_rfc3339_opts(SecondsFormat::AutoSi, true)
}

fn tif_text(tif: TimeInForce) -> &'static str {
    match tif {
        TimeInForce::Gtc => "gtc",
        TimeInForce::Ioc => "ioc",
        TimeInForce::Fok => "fok",
    }
}

async fn audit(
    connection: &mut SqliteConnection,
    at: &str,
    id: Option<&ClientOrderId>,
    event: String,
) -> Result<(), sqlx::Error> {
    sqlx::query("INSERT INTO audit_log (at, client_order_id, event) VALUES (?, ?, ?)")
        .bind(at)
        .bind(id.map(ClientOrderId::as_str))
        .bind(event)
        .execute(connection)
        .await?;
    Ok(())
}

async fn insert_order(c: &mut SqliteConnection, order: &Order) -> Result<(), sqlx::Error> {
    let limit_price = match order.request.kind {
        OrderKind::Market => None,
        OrderKind::Limit { price } => Some(price.to_string()),
    };
    sqlx::query(
        "INSERT INTO orders (client_order_id, request_id, attempt, symbol, side, limit_price, \
         quantity, time_in_force, status, venue_filled, venue_order_id, acknowledged, \
         cancel_requested, halted, reason, created_at, accept_before) \
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
    )
    .bind(order.client_order_id.as_str())
    .bind(order.request.request_id.as_str())
    .bind(i64::from(order.attempt))
    .bind(order.request.symbol.as_str())
    .bind(order.request.side.to_string())
    .bind(limit_price)
    .bind(order.request.quantity.to_string())
    .bind(tif_text(order.request.time_in_force))
    .bind(order.status.as_str())
    .bind(order.venue_filled.to_string())
    .bind(order.venue_order_id.as_ref().map(VenueOrderId::as_str))
    .bind(order.acknowledged)
    .bind(order.cancel_requested)
    .bind(&order.halted)
    .bind(&order.reason)
    .bind(time_text(order.created_at))
    .bind(time_text(order.accept_before))
    .execute(c)
    .await?;
    Ok(())
}

async fn update_order(c: &mut SqliteConnection, order: &Order) -> Result<(), JournalError> {
    let result = sqlx::query(
        "UPDATE orders SET status = ?, venue_filled = ?, venue_order_id = ?, acknowledged = ?, \
         cancel_requested = ?, halted = ?, reason = ? WHERE client_order_id = ?",
    )
    .bind(order.status.as_str())
    .bind(order.venue_filled.to_string())
    .bind(order.venue_order_id.as_ref().map(VenueOrderId::as_str))
    .bind(order.acknowledged)
    .bind(order.cancel_requested)
    .bind(&order.halted)
    .bind(&order.reason)
    .bind(order.client_order_id.as_str())
    .execute(c)
    .await?;
    if result.rows_affected() == 1 {
        Ok(())
    } else {
        Err(JournalError::Corrupt(format!("order {} does not exist", order.client_order_id)))
    }
}

async fn insert_fill(c: &mut SqliteConnection, fill: &Fill) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO fills (symbol, trade_id, client_order_id, side, quantity, price, \
         commission, commission_asset, at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
    )
    .bind(fill.symbol.as_str())
    .bind(fill.trade_id.as_str())
    .bind(fill.client_order_id.as_str())
    .bind(fill.side.to_string())
    .bind(fill.quantity.to_string())
    .bind(fill.price.to_string())
    .bind(fill.commission.to_string())
    .bind(&fill.commission_asset)
    .bind(time_text(fill.at))
    .execute(c)
    .await?;
    Ok(())
}

fn order_event(order: &Order) -> String {
    let mut event = order.status.to_string();
    if order.cancel_requested && !order.status.is_terminal() {
        event.push_str(", cancel requested");
    }
    if let Some(why) = &order.halted {
        event.push_str(&format!(", halted: {why}"));
    }
    if let Some(why) = &order.reason {
        event.push_str(&format!(" ({why})"));
    }
    event
}

impl Journal for SqliteJournal {
    async fn load(&mut self) -> Result<JournalState, JournalError> {
        let orders = sqlx::query("SELECT * FROM orders ORDER BY rowid")
            .fetch_all(&mut self.connection)
            .await?;
        let fills =
            sqlx::query("SELECT * FROM fills ORDER BY seq").fetch_all(&mut self.connection).await?;
        let kill_switch = sqlx::query_scalar("SELECT reason FROM kill_switch")
            .fetch_optional(&mut self.connection)
            .await?;
        Ok(JournalState {
            orders: orders.iter().map(read_order).collect::<Result<_, _>>()?,
            fills: fills.iter().map(read_fill).collect::<Result<_, _>>()?,
            kill_switch,
        })
    }

    async fn commit(&mut self, step: &JournalTx) -> Result<(), JournalError> {
        let at = time_text(step.at);
        let mut tx = self.connection.begin().await?;
        if let Some(fill) = &step.fill {
            insert_fill(&mut tx, fill).await?;
            let event = format!("fill {}: {} @ {}", fill.trade_id, fill.quantity, fill.price);
            audit(&mut tx, &at, Some(&fill.client_order_id), event).await?;
        }
        for order in &step.updated {
            update_order(&mut tx, order).await?;
            audit(&mut tx, &at, Some(&order.client_order_id), order_event(order)).await?;
        }
        for order in &step.created {
            insert_order(&mut tx, order).await?;
            let event = format!("{} (attempt {})", order_event(order), order.attempt);
            audit(&mut tx, &at, Some(&order.client_order_id), event).await?;
        }
        if let Some(anomaly) = &step.anomaly {
            sqlx::query("INSERT INTO anomalies (at, description, fill) VALUES (?, ?, ?)")
                .bind(&at)
                .bind(&anomaly.description)
                .bind(anomaly.fill.as_ref().map(|f| format!("{f:?}")))
                .execute(&mut *tx)
                .await?;
            audit(&mut tx, &at, None, format!("anomaly: {}", anomaly.description)).await?;
        }
        match &step.kill_switch {
            Some(Some(reason)) => {
                sqlx::query("INSERT OR REPLACE INTO kill_switch (id, at, reason) VALUES (1, ?, ?)")
                    .bind(&at)
                    .bind(reason)
                    .execute(&mut *tx)
                    .await?;
                audit(&mut tx, &at, None, format!("kill switch on: {reason}")).await?;
            }
            Some(None) => {
                sqlx::query("DELETE FROM kill_switch").execute(&mut *tx).await?;
                audit(&mut tx, &at, None, "kill switch off".into()).await?;
            }
            None => {}
        }
        tx.commit().await?;
        Ok(())
    }
}

fn corrupt(column: &str, error: impl Display) -> JournalError {
    JournalError::Corrupt(format!("column {column}: {error}"))
}

fn text(row: &SqliteRow, column: &str) -> Result<String, JournalError> {
    row.try_get(column).map_err(|e| corrupt(column, e))
}

fn parsed<T: FromStr<Err: Display>>(row: &SqliteRow, column: &str) -> Result<T, JournalError> {
    text(row, column)?.parse().map_err(|e| corrupt(column, e))
}

fn wrapped<T: TryFrom<String, Error: Display>>(
    row: &SqliteRow,
    column: &str,
) -> Result<T, JournalError> {
    T::try_from(text(row, column)?).map_err(|e| corrupt(column, e))
}

fn side(row: &SqliteRow) -> Result<Side, JournalError> {
    match text(row, "side")?.as_str() {
        "buy" => Ok(Side::Buy),
        "sell" => Ok(Side::Sell),
        other => Err(corrupt("side", other)),
    }
}

fn read_order(row: &SqliteRow) -> Result<Order, JournalError> {
    let limit_price: Option<String> =
        row.try_get("limit_price").map_err(|e| corrupt("limit_price", e))?;
    let kind = match limit_price {
        None => OrderKind::Market,
        Some(_) => OrderKind::Limit { price: parsed::<Decimal>(row, "limit_price")? },
    };
    let time_in_force = match text(row, "time_in_force")?.as_str() {
        "gtc" => TimeInForce::Gtc,
        "ioc" => TimeInForce::Ioc,
        "fok" => TimeInForce::Fok,
        other => return Err(corrupt("time_in_force", other)),
    };
    let status = text(row, "status")?;
    let venue_order_id: Option<String> =
        row.try_get("venue_order_id").map_err(|e| corrupt("venue_order_id", e))?;
    let request_id =
        RequestId::new(text(row, "request_id")?).map_err(|e| corrupt("request_id", e))?;
    Ok(Order {
        client_order_id: wrapped(row, "client_order_id")?,
        request: OrderRequest {
            request_id,
            symbol: wrapped::<Symbol>(row, "symbol")?,
            side: side(row)?,
            kind,
            quantity: parsed(row, "quantity")?,
            time_in_force,
        },
        attempt: row.try_get("attempt").map_err(|e| corrupt("attempt", e))?,
        status: OrderStatus::parse(&status).ok_or_else(|| corrupt("status", &status))?,
        filled: Decimal::ZERO,
        venue_filled: parsed(row, "venue_filled")?,
        venue_order_id: venue_order_id
            .map(VenueOrderId::new)
            .transpose()
            .map_err(|e| corrupt("venue_order_id", e))?,
        acknowledged: row.try_get("acknowledged").map_err(|e| corrupt("acknowledged", e))?,
        cancel_requested: row
            .try_get("cancel_requested")
            .map_err(|e| corrupt("cancel_requested", e))?,
        halted: row.try_get("halted").map_err(|e| corrupt("halted", e))?,
        reason: row.try_get("reason").map_err(|e| corrupt("reason", e))?,
        created_at: parsed(row, "created_at")?,
        accept_before: parsed(row, "accept_before")?,
    })
}

fn read_fill(row: &SqliteRow) -> Result<Fill, JournalError> {
    Ok(Fill {
        trade_id: wrapped::<TradeId>(row, "trade_id")?,
        client_order_id: wrapped(row, "client_order_id")?,
        symbol: wrapped(row, "symbol")?,
        side: side(row)?,
        quantity: parsed(row, "quantity")?,
        price: parsed(row, "price")?,
        commission: parsed(row, "commission")?,
        commission_asset: text(row, "commission_asset")?,
        at: parsed(row, "at")?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::journal::Anomaly;

    fn order(id: &str) -> Order {
        Order {
            client_order_id: ClientOrderId::new(id).unwrap(),
            request: OrderRequest {
                request_id: RequestId::new(format!("r-{id}")).unwrap(),
                symbol: Symbol::new("BTCUSDT").unwrap(),
                side: Side::Sell,
                kind: OrderKind::Limit { price: "100.1000".parse().unwrap() },
                quantity: "0.123456789012345678".parse().unwrap(),
                time_in_force: TimeInForce::Gtc,
            },
            attempt: 0,
            status: OrderStatus::PendingNew,
            filled: Decimal::ZERO,
            venue_filled: Decimal::ZERO,
            venue_order_id: None,
            acknowledged: false,
            cancel_requested: false,
            halted: None,
            reason: None,
            created_at: "2026-01-02T03:04:05.123456789Z".parse().unwrap(),
            accept_before: "2026-01-02T03:04:10Z".parse().unwrap(),
        }
    }

    fn fill(order: &Order, trade: &str) -> Fill {
        Fill {
            trade_id: TradeId::new(trade).unwrap(),
            client_order_id: order.client_order_id.clone(),
            symbol: order.request.symbol.clone(),
            side: order.request.side,
            quantity: "0.1".parse().unwrap(),
            price: "100.10".parse().unwrap(),
            commission: "-0.0001".parse().unwrap(),
            commission_asset: "BNB".into(),
            at: order.created_at,
        }
    }

    fn step(created: Vec<Order>) -> JournalTx {
        JournalTx { created, ..JournalTx::new(DateTime::UNIX_EPOCH) }
    }

    #[tokio::test]
    async fn everything_survives_reopening() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("j.db");
        let mut original = order("a");
        let trade = fill(&original, "1");
        {
            let mut journal = SqliteJournal::open(&path).await.unwrap();
            journal.commit(&step(vec![original.clone()])).await.unwrap();
            original.status = OrderStatus::PendingCancel;
            original.venue_filled = "0.1".parse().unwrap();
            original.venue_order_id = Some(VenueOrderId::new("v9").unwrap());
            original.acknowledged = true;
            original.cancel_requested = true;
            original.halted = Some("why".into());
            original.reason = Some("because".into());
            let mut tx = JournalTx::update(DateTime::UNIX_EPOCH, original.clone());
            tx.fill = Some(trade.clone());
            tx.kill_switch = Some(Some("test".into()));
            tx.anomaly = Some(Anomaly { description: "odd".into(), fill: None });
            journal.commit(&tx).await.unwrap();
        }
        let mut journal = SqliteJournal::open(&path).await.unwrap();
        let state = journal.load().await.unwrap();
        assert_eq!(state.orders, vec![original]);
        assert_eq!(state.fills, vec![trade]);
        assert_eq!(state.fills[0].price.to_string(), "100.10");
        assert_eq!(state.kill_switch.as_deref(), Some("test"));
        assert_eq!(journal.anomalies().await.unwrap(), ["odd"]);
        assert_eq!(journal.audit_log().await.unwrap().len(), 5);
    }

    #[tokio::test]
    async fn a_client_order_id_can_never_be_stored_twice() {
        let dir = tempfile::tempdir().unwrap();
        let mut journal = SqliteJournal::open(dir.path().join("j.db")).await.unwrap();
        journal.commit(&step(vec![order("a")])).await.unwrap();
        let mut reused = order("a");
        reused.request.request_id = RequestId::new("other").unwrap();
        assert!(journal.commit(&step(vec![order("b"), reused])).await.is_err());
        // The failed step left nothing behind.
        assert_eq!(journal.load().await.unwrap().orders, vec![order("a")]);
    }

    #[tokio::test]
    async fn a_trade_can_never_be_stored_twice() {
        let dir = tempfile::tempdir().unwrap();
        let mut journal = SqliteJournal::open(dir.path().join("j.db")).await.unwrap();
        journal.commit(&step(vec![order("a")])).await.unwrap();
        let mut tx = JournalTx::new(DateTime::UNIX_EPOCH);
        tx.fill = Some(fill(&order("a"), "1"));
        journal.commit(&tx).await.unwrap();
        assert!(journal.commit(&tx).await.is_err());
        assert_eq!(journal.load().await.unwrap().fills.len(), 1);
    }

    #[tokio::test]
    async fn a_second_engine_cannot_open_the_same_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("j.db");
        let _first = SqliteJournal::open(&path).await.unwrap();
        let second = SqliteJournal::open(&path).await;
        assert!(matches!(second, Err(JournalError::Locked)), "{second:?}");
    }
}
