//! The unreliable network between the caller and the venue.

use std::{future::pending, time::Duration};

use chrono::{DateTime, Utc};
use execution_gateway::{
    CancelError, ClientOrderId, EventStream, ExchangeGateway, Fill, NewOrder, OrderReport,
    PlaceError, QueryError, QueryOutcome, SubscribeError, VenueOrderStatus,
};
use tokio::{sync::oneshot, time::sleep};

use crate::{
    config::{NextCancel, NextPlace},
    venue::{SimVenue, State, chance, delay},
};

/// What the network does with one request.
struct Fate {
    not_sent: bool,
    /// `None`: the request is lost.
    arrives_after: Option<Duration>,
    /// `None`: the answer is lost.
    returns_after: Option<Duration>,
    /// When something is lost: report a connection error after this time, or hang forever.
    error_after: Option<Duration>,
}

fn draw(state: &mut State) -> Fate {
    let faults = state.faults.clone();
    let rng = &mut state.rng;
    let lost = chance(rng, faults.drop_request);
    let late = chance(rng, faults.late_request);
    let there = delay(rng, &faults.delay_ms);
    let late_by = delay(rng, &(1_000..=8_000));
    let back = delay(rng, &faults.delay_ms);
    Fate {
        not_sent: chance(rng, faults.not_sent),
        arrives_after: (!lost).then_some(if late { there + late_by } else { there }),
        returns_after: (!chance(rng, faults.drop_response)).then_some(back),
        error_after: chance(rng, 50).then(|| delay(rng, &(50..=1_500))),
    }
}

/// Runs `process` at the venue and carries the answer back. `None` means that the caller
/// saw the connection break.
///
/// The venue side runs in its own task: once a request is on its way, a caller that gives
/// up cannot take it back.
async fn exchange<T: Send + 'static>(
    fate: Fate,
    process: impl FnOnce() -> T + Send + 'static,
) -> Option<T> {
    let (answer, received) = oneshot::channel();
    tokio::spawn(async move {
        let Some(wait) = fate.arrives_after else { return };
        sleep(wait).await;
        let result = process();
        if let Some(wait) = fate.returns_after {
            sleep(wait).await;
            // Fails only if the caller has given up.
            let _ = answer.send(result);
        }
    });
    match received.await {
        Ok(result) => Some(result),
        Err(_) => match fate.error_after {
            Some(wait) => {
                sleep(wait).await;
                None
            }
            None => pending().await,
        },
    }
}

fn broken() -> String {
    "connection lost while waiting for the answer".into()
}

fn local() -> String {
    "simulated local failure".into()
}

impl SimVenue {
    async fn read<T: Send + 'static>(
        &self,
        process: impl FnOnce(&SimVenue) -> T + Send + 'static,
    ) -> Result<T, QueryError> {
        let fate = draw(&mut self.lock());
        if fate.not_sent {
            return Err(QueryError::Unavailable { reason: local() });
        }
        let venue = self.clone();
        exchange(fate, move || process(&venue))
            .await
            .ok_or_else(|| QueryError::Unavailable { reason: broken() })
    }
}

impl ExchangeGateway for SimVenue {
    async fn place(&self, order: NewOrder) -> Result<OrderReport, PlaceError> {
        let (mut fate, mut reject) = {
            let mut state = self.lock();
            let fate = draw(&mut state);
            let percent = state.faults.reject;
            let reject = chance(&mut state.rng, percent).then(|| "simulated reject".to_owned());
            (fate, reject)
        };
        match self.lock().next_place.pop_front() {
            None => {}
            Some(NextPlace::NotSent) => fate.not_sent = true,
            Some(NextPlace::DropRequest) => fate.arrives_after = None,
            Some(NextPlace::Delay(wait)) => fate.arrives_after = Some(wait),
            Some(NextPlace::DropResponse) => fate.returns_after = None,
            Some(NextPlace::Reject(reason)) => reject = Some(reason),
        }
        if fate.not_sent {
            return Err(PlaceError::NotSent { reason: local() });
        }
        let venue = self.clone();
        match exchange(fate, move || venue.process_place(order, reject)).await {
            Some(Ok(report)) => Ok(report),
            Some(Err(reason)) => Err(PlaceError::Rejected { reason }),
            None => Err(PlaceError::OutcomeUnknown { reason: broken() }),
        }
    }

    async fn cancel(&self, client_order_id: &ClientOrderId) -> Result<OrderReport, CancelError> {
        let mut fate = draw(&mut self.lock());
        match self.lock().next_cancel.pop_front() {
            None => {}
            Some(NextCancel::NotSent) => fate.not_sent = true,
            Some(NextCancel::DropRequest) => fate.arrives_after = None,
            Some(NextCancel::DropResponse) => fate.returns_after = None,
            Some(NextCancel::Delay(wait)) => fate.arrives_after = Some(wait),
        }
        if fate.not_sent {
            return Err(CancelError::NotSent { reason: local() });
        }
        let (venue, id) = (self.clone(), client_order_id.clone());
        let process = move || venue.finish(&id, VenueOrderStatus::Canceled, "canceled on request");
        match exchange(fate, process).await {
            Some(Ok(report)) => Ok(report),
            Some(Err(reason)) => Err(CancelError::Rejected { reason }),
            None => Err(CancelError::OutcomeUnknown { reason: broken() }),
        }
    }

    async fn query(&self, client_order_id: &ClientOrderId) -> Result<QueryOutcome, QueryError> {
        let id = client_order_id.clone();
        self.read(move |venue| venue.process_query(&id)).await
    }

    async fn open_orders(&self) -> Result<Vec<OrderReport>, QueryError> {
        self.read(SimVenue::process_open_orders).await
    }

    async fn trades_since(&self, since: DateTime<Utc>) -> Result<Vec<Fill>, QueryError> {
        self.read(move |venue| venue.process_trades_since(since)).await
    }

    async fn subscribe(&self) -> Result<EventStream, SubscribeError> {
        Ok(self.open_stream())
    }
}
