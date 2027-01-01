# execution-gateway

The contract between an order engine and a trading venue: one trait,
`ExchangeGateway`, and the plain data types it uses. The crate has no
dependency on the engine, on a database or on the simulator, and its manifest inherits
nothing from a workspace, so the folder can be vendored as it is.

## The rule behind the design

An engine can only avoid duplicate orders if the gateway never guesses. Every
call has to say which of these is true:

| What the gateway knows | `place` / `cancel` returns | What the engine does |
|---|---|---|
| The venue answered and accepted | `Ok(OrderReport)` | applies the report |
| The venue answered and refused | `Err(Rejected)` | closes the order (or the cancel attempt) |
| No byte of the request left this process | `Err(NotSent)` | may try again with a **new** id |
| Anything else | `Err(OutcomeUnknown)` | marks the order `Unknown`, queries, never resends blindly |

If in doubt, return `OutcomeUnknown`. A wrong `OutcomeUnknown` costs a query; a
wrong `Rejected` or `NotSent` can cost a duplicate position.

Typical mapping for an HTTP venue:

| Situation | Outcome |
|---|---|
| DNS failure, connection refused, TLS handshake failure, local rate limiter, local validation | `NotSent` |
| Business error with a venue error code (insufficient balance, filter failure), 4xx, 429 | `Rejected` |
| Timeout, connection reset after writing, 5xx, a body that cannot be parsed | `OutcomeUnknown` |
| A venue code that says "status unknown" (Binance -1006 and -1007) | `OutcomeUnknown` |

## Implementer checklist

1. **`place` sends at most once.** No internal retries, including retries hidden
   in the HTTP client. Turn them off.
2. **Honour `NewOrder::accept_before`.** Send it to the venue as the validity
   limit of the request, so that the venue itself refuses the order when it arrives later.
   On Binance: `timestamp = now`, `recvWindow = accept_before - now`. If the
   limit has already passed, return `NotSent`. If the venue has no such
   mechanism, see point 3.
3. **`query` must say how strong "not found" is.** `QueryOutcome::NotFound { complete_up_to }`
   means "every order the venue accepted up to this *venue* time would have been visible in
   this answer". The engine compares it with `accept_before`; only a later
   `complete_up_to` proves that the order can never execute. Subtract the venue's read lag
   (replicas, caches) and its internal processing time (Binance documents up to 10 seconds
   between accepting a request and answering `-1007`) from its server time. Return `None` if the venue does not enforce
   `accept_before` or gives no such guarantee: the engine will then halt the
   order for a human instead of resending it.
4. **`filled_quantity` is cumulative**, and in a terminal report (`Canceled`, `Expired`,
   `Rejected`, `Filled`) it is final. The engine never
   books position from it; it uses it to detect that fills are missing.
5. **Every execution becomes one `Fill`** with the venue's own trade id. Ids must be
   unique per symbol and identical in the stream and in `trades_since`;
   the engine deduplicates by `(symbol, trade_id)`, and treats the same id with different content as an error.
6. **`trades_since(ts)` is inclusive** and uses venue time. Page through until complete; if
   any page fails, return an error, not a partial list.
7. **Report every hole in the stream.** Send `Disconnected` when the link is lost
   and `Reconnected` when a new subscription is live. Events between them are assumed lost. Use
   `GapDetected` when the link stayed up but messages are missing (sequence
   gap, buffer overflow, unparsable message). The engine reconciles over the request API after
   either. Dropping an event silently is the one thing you must not do.
8. **`subscribe` returns only when the subscription is live**, so that nothing
   between a later snapshot and the stream is missed. The channel is bounded: wait on `send`, or drop
   and send `GapDetected`. Ending the stream (dropping the sender) is
   treated as a disconnect and makes the engine subscribe again.
9. **Futures may be dropped at any time** (the engine applies its own timeouts). A dropped
   `place` is treated as `OutcomeUnknown`; dropping must not corrupt the gateway.
10. **Calls run concurrently** through `&self`.
11. **Some venues need the symbol for `cancel` and `query`.** The trait identifies orders by
    client order id only. Keep a map from the orders you placed and reported, and after a
    restart fall back to asking each configured symbol. Do not answer
    `NotFound` until every configured symbol has been checked.
12. **A pending cancel at the venue is still a live order**: report `New` or
    `PartiallyFilled` until it is final.

## Minimal use

```rust
use execution_gateway::{ExchangeGateway, NewOrder, PlaceError};

async fn send<G: ExchangeGateway>(gateway: &G, order: NewOrder) -> &'static str {
    match gateway.place(order).await {
        Ok(_report) => "accepted",
        Err(PlaceError::Rejected { .. }) => "closed, nothing to clean up",
        Err(PlaceError::NotSent { .. }) => "safe to try again with a new id",
        Err(PlaceError::OutcomeUnknown { .. }) => "ask the venue before doing anything else",
    }
}
```

## Features

`serde` (off by default) derives `Serialize` and `Deserialize`. Decimals are
written as strings.
