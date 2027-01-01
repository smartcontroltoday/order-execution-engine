//! The simulated venue over TCP: one JSON document per line.
//!
//! Each request uses its own connection, which makes the three outcomes easy to see: the
//! connection was refused (`NotSent`), an answer arrived, or the connection broke after the
//! request was written (`OutcomeUnknown`).

use std::{io, net::SocketAddr};

use chrono::{DateTime, Utc};
use execution_gateway::{
    CancelError, ClientOrderId, EventStream, ExchangeGateway, Fill, GatewayEvent, NewOrder,
    OrderReport, PlaceError, QueryError, QueryOutcome, SubscribeError, event_channel,
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
};

use crate::SimVenue;

#[derive(Debug, Serialize, Deserialize)]
enum Request {
    Place(NewOrder),
    Cancel(ClientOrderId),
    Query(ClientOrderId),
    OpenOrders,
    TradesSince(DateTime<Utc>),
    Subscribe,
}

/// Serves the venue until the task is dropped.
///
/// # Errors
/// If accepting connections fails.
pub async fn serve(venue: SimVenue, listener: TcpListener) -> io::Result<()> {
    loop {
        let (stream, _) = listener.accept().await?;
        let venue = venue.clone();
        // A broken connection concerns only its client.
        tokio::spawn(async move { handle(venue, stream).await });
    }
}

async fn handle(venue: SimVenue, stream: TcpStream) -> io::Result<()> {
    let (read, mut write) = stream.into_split();
    let mut line = String::new();
    BufReader::new(read).read_line(&mut line).await?;
    let reply = match serde_json::from_str(&line)? {
        Request::Place(order) => serde_json::to_string(&venue.place(order).await)?,
        Request::Cancel(id) => serde_json::to_string(&venue.cancel(&id).await)?,
        Request::Query(id) => serde_json::to_string(&venue.query(&id).await)?,
        Request::OpenOrders => serde_json::to_string(&venue.open_orders().await)?,
        Request::TradesSince(since) => serde_json::to_string(&venue.trades_since(since).await)?,
        Request::Subscribe => {
            let mut events = venue.open_stream();
            write_line(&mut write, "\"subscribed\"").await?;
            while let Some(event) = events.recv().await {
                write_line(&mut write, &serde_json::to_string(&event)?).await?;
            }
            return Ok(());
        }
    };
    write_line(&mut write, &reply).await
}

async fn write_line(write: &mut (impl AsyncWriteExt + Unpin), text: &str) -> io::Result<()> {
    write.write_all(format!("{text}\n").as_bytes()).await
}

/// Client side of [`serve`].
#[derive(Debug, Clone)]
pub struct RemoteGateway {
    address: SocketAddr,
}

enum CallError {
    NotSent(String),
    Unknown(String),
}

impl RemoteGateway {
    /// Connects to the venue at `address` on demand.
    #[must_use]
    pub fn new(address: SocketAddr) -> Self {
        Self { address }
    }

    async fn call<T: DeserializeOwned>(&self, request: &Request) -> Result<T, CallError> {
        let text = serde_json::to_string(request).map_err(|e| CallError::NotSent(e.to_string()))?;
        let mut stream = TcpStream::connect(self.address)
            .await
            .map_err(|e| CallError::NotSent(e.to_string()))?;
        let unknown = |e: io::Error| CallError::Unknown(e.to_string());
        write_line(&mut stream, &text).await.map_err(unknown)?;
        let mut line = String::new();
        BufReader::new(stream).read_line(&mut line).await.map_err(unknown)?;
        serde_json::from_str(&line).map_err(|e| CallError::Unknown(format!("bad answer: {e}")))
    }

    async fn read<T: DeserializeOwned>(&self, request: &Request) -> Result<T, QueryError> {
        self.call::<Result<T, QueryError>>(request).await.unwrap_or_else(|e| {
            let (CallError::NotSent(reason) | CallError::Unknown(reason)) = e;
            Err(QueryError::Unavailable { reason })
        })
    }
}

impl ExchangeGateway for RemoteGateway {
    async fn place(&self, order: NewOrder) -> Result<OrderReport, PlaceError> {
        self.call(&Request::Place(order)).await.unwrap_or_else(|e| {
            Err(match e {
                CallError::NotSent(reason) => PlaceError::NotSent { reason },
                CallError::Unknown(reason) => PlaceError::OutcomeUnknown { reason },
            })
        })
    }

    async fn cancel(&self, client_order_id: &ClientOrderId) -> Result<OrderReport, CancelError> {
        self.call(&Request::Cancel(client_order_id.clone())).await.unwrap_or_else(|e| {
            Err(match e {
                CallError::NotSent(reason) => CancelError::NotSent { reason },
                CallError::Unknown(reason) => CancelError::OutcomeUnknown { reason },
            })
        })
    }

    async fn query(&self, client_order_id: &ClientOrderId) -> Result<QueryOutcome, QueryError> {
        self.read(&Request::Query(client_order_id.clone())).await
    }

    async fn open_orders(&self) -> Result<Vec<OrderReport>, QueryError> {
        self.read(&Request::OpenOrders).await
    }

    async fn trades_since(&self, since: DateTime<Utc>) -> Result<Vec<Fill>, QueryError> {
        self.read(&Request::TradesSince(since)).await
    }

    async fn subscribe(&self) -> Result<EventStream, SubscribeError> {
        let failed = |e: String| SubscribeError { reason: e };
        let text = serde_json::to_string(&Request::Subscribe).map_err(|e| failed(e.to_string()))?;
        let mut stream =
            TcpStream::connect(self.address).await.map_err(|e| failed(e.to_string()))?;
        write_line(&mut stream, &text).await.map_err(|e| failed(e.to_string()))?;
        let mut lines = BufReader::new(stream).lines();
        match lines.next_line().await {
            Ok(Some(_)) => {}
            other => return Err(failed(format!("no confirmation: {other:?}"))),
        }
        let (sender, events) = event_channel(256);
        // Ending the task drops the sender, which the engine treats as a disconnect.
        tokio::spawn(async move {
            while let Ok(Some(line)) = lines.next_line().await {
                let event = serde_json::from_str(&line).unwrap_or_else(|e| {
                    GatewayEvent::GapDetected { at: Utc::now(), reason: e.to_string() }
                });
                if sender.send(event).await.is_err() {
                    return;
                }
            }
        });
        Ok(events)
    }
}
