# Architecture

## Crates

| Crate | Role | Depends on |
|---|---|---|
| `crates/gateway` (`execution-gateway`) | the venue contract: trait, domain types, error taxonomy | no other crate of this repo |
| `crates/engine` (`order-engine`) | state machine, accounting, risk, journal, engine task | gateway |
| `crates/simulator` (`venue-simulator`) | a venue behind a bad network, all randomness from a seed | gateway |
| `crates/harness` (`fault-harness`) | random cases, crash points, SIGKILL child, invariants | engine, simulator |
| `crates/cli` (`order-engine-cli`) | demo, fuzz, replay | harness |

The engine never sees the simulator, and the simulator never sees the engine. Neither can
be made to agree with the other by sharing code; the harness compares their books.

`execution-gateway` is standalone, so that another repository can vendor the folder unchanged. Its
[README](crates/gateway/README.md) is the document for implementers.

## One task owns the state

```mermaid
flowchart TB
    subgraph engine task
        L[select loop] --> C[compute new version] --> J[(commit to journal)] --> M[update memory] --> E[start effects]
        E --> L
    end
    H[EngineHandle] -- bounded mpsc --> L
    V[venue event stream] -- bounded mpsc --> L
    T[JoinSet: running gateway calls and timers] -- results --> L
    E --> T
```

The actor in `actor.rs` is the only code that changes orders. Gateway calls run in a `JoinSet` and come
back as messages, so a slow venue never blocks the loop, and there are no locks
and no lock order to get wrong. The price is that one engine handles one thing at a time,
including the disk sync of each commit. That suits strategies that trade on bars or minutes; it is not a
design for market making at microsecond latency. Throughput was not measured.

The `select!` is biased (commands, results, events). That gives a reproducible order in tests and lets
the kill switch overtake queued venue messages. Every caller waits for an answer to its
command, which bounds the load from that side, but a very large number of busy
callers could delay event processing.

## Journal first

Every change follows the same order: new version, commit, memory, effects. `Actor::commit` is the only
function that touches the book. This gives the crash guarantees:

| Death | Journal says | After the restart |
|---|---|---|
| before the id is committed | nothing | nothing was sent; the caller submits again |
| after the commit, before sending | `PendingNew` | `Unknown`, query, not found, conclusive after the validity window: `Rejected` |
| after sending, before the answer is recorded | `PendingNew` | `Unknown`, query, found: continues with the venue's state |
| before a fill is committed | fill missing | `trades_since` returns it, it is booked once |
| after `PendingCancel`, before or after the cancel is sent | `PendingCancel` | query; if still live, cancel again (canceling twice is harmless) |

If a commit fails, the engine stops. Going on would let memory and disk diverge.

The journal uses SQLite in WAL mode with `synchronous = FULL` and an exclusive lock: a second engine on the
same file could send an order twice, so it gets `JournalError::Locked`. Decimals are `TEXT`. Queries
are checked at run time, not by the sqlx macros, so a build needs neither a database nor an offline
cache. Position and PnL are not stored; they are recomputed by replaying the fills in
booking order, which leaves one source of truth. The start therefore takes time proportional to the history.

## Why an order is never sent twice

1. **Ids are never reused.** An id is `prefix-nonce-sequence`, with a random nonce per process start, so that
   even a deleted or restored journal does not repeat ids. It is the primary key of `orders`.
   The engine does not rely on the venue to refuse duplicates: Binance, for example,
   accepts a `newClientOrderId` again once the previous order with it is filled.
2. **Requests are idempotent.** The caller gives every order a `RequestId`. After a crash it does not
   know whether its last call was recorded; submitting again returns the existing order.
3. **A timeout is not a failure.** The order becomes `Unknown` and the engine asks.
4. **"Not found" is not proof.** The request may still be on its way. Every order carries `accept_before`, which the
   venue must enforce (`recvWindow` on Binance), and a "not found" answer carries the venue time up to which
   it is complete. Only if that time is later than `accept_before` can the order never
   execute. Then it is closed, and the intent may be sent again with a new id, if it is fresh, still wanted and
   passes the risk checks again. Closing and creating the next attempt is one journal step.
5. **No proof, no resend.** If the venue gives no such guarantee or does not answer, the order is halted: it
   stays `Unknown`, it is published as halted, its quantity counts in the risk checks, and the periodic
   reconciliation keeps asking. Nothing is resent automatically, even if the answer comes later.
6. **No resend during recovery.** The price may be hours old. The caller decides.

## Fills

Fills are the only source of position. Reports carry a cumulative quantity, which is used for one thing: to notice
that fills are missing and fetch them. Hence `Filled` is entered only through fills; if the
venue says "filled" and a fill has not arrived yet, the order stays live until it has.

A fill is booked whatever state the order is in, including `Canceled`. The key is `(symbol, trade_id)`, unique in
memory and in the database. A fill that contradicts the books (same id with different content, more than the order
quantity, wrong side) is not booked but quarantined in the `anomalies` table, and the
kill switch trips, because one side is wrong and the engine cannot know which.

Average cost: the cost of the open quantity is kept as an amount. Closing the position releases what is
left, so a flat position has realised PnL equal to its cash flow, without accumulated rounding.

## Losing the event stream

`Disconnected`, `Reconnected`, `GapDetected` and the end of the stream all mean the same: events may be missing.
New orders are refused until a reconciliation that started after the gap has finished. It compares open
orders and trades and queries every live order that the venue did not list. Trades are
requested from the creation of the oldest order that is not final and settled, minus a clock allowance;
older orders cannot have unseen fills, because final reports carry the final quantity.

Events that are lost without notice are found by the same reconciliation, every 30 seconds by default.

## Testing

- **Determinism.** The random suite runs on a single-threaded Tokio runtime with paused time. The simulator, the driver
  and the ids take their randomness from one seed. SQLite runs on the runtime thread there
  (`BlockingJournal`), because wake-ups of the sqlx background thread would arrive at random
  moments. A test runs seeds twice and compares every observed state.
- **Independent truth.** The simulator keeps its own orders and fills. Invariants are checked after every
  action, and at the end all orders must agree with the venue.
- **Crash points.** `CrashingJournal` counts journal writes and stops the engine before or after the
  chosen one. The sweep covers every write of a script that contains a lost answer, a lost request, a
  resend and a cancel. `process_kill.rs` does the same to a real process with SIGKILL; the venue lives in
  the parent process and is reached over TCP.
- **The suite can fail.** A test wraps the venue in a gateway that reports timeouts as "not sent" and requires
  that the suite finds the duplicate.

## Alternatives not taken

- **Event sourcing only.** Rebuilding orders from an event log is elegant, but recovery then depends on replaying old
  logic. The journal stores the current version of each order plus an audit log for humans.
- **A lock around shared state.** Simple until a network call happens while it is held.
- **Blocking resends on a fixed delay.** "Wait 10 seconds, then resend" is common and wrong: no delay proves anything
  unless the venue enforces a limit on its side.
- **Dynamic dispatch for the gateway.** The trait uses `impl Future` methods and the engine is generic. This avoids
  `async-trait` and allocation, and a process has one venue type anyway.

## Order state machine

Implemented as the pure function `next_status` in `state.rs`. Triggers that do not apply (late,
duplicated or reordered messages) leave the state unchanged. Tests check that this table,
the constant in the code and the function agree exactly.

<!-- transitions -->
| From | To | Cause |
|---|---|---|
| PendingNew | New | venue confirms the order |
| PendingNew | PartiallyFilled | fill or confirmation after a partial fill |
| PendingNew | Filled | fills complete the order before the acknowledgement |
| PendingNew | Canceled | venue reports a cancel |
| PendingNew | Rejected | venue refuses, or the request was never sent |
| PendingNew | Expired | IOC/FOK remainder or venue expiry |
| PendingNew | Unknown | timeout, or restart before the answer was recorded |
| New | PartiallyFilled | fill |
| New | PendingCancel | cancel is about to be sent |
| New | Filled | fill completes the order |
| New | Canceled | venue reports a cancel |
| New | Rejected | venue refuses after a first acknowledgement |
| New | Expired | venue expiry |
| New | Unknown | venue no longer knows a confirmed order |
| PartiallyFilled | PendingCancel | cancel is about to be sent |
| PartiallyFilled | Filled | fill completes the order |
| PartiallyFilled | Canceled | venue reports a cancel |
| PartiallyFilled | Expired | IOC remainder or venue expiry |
| PartiallyFilled | Unknown | venue no longer knows a confirmed order |
| PendingCancel | New | cancel had no effect, nothing filled |
| PendingCancel | PartiallyFilled | cancel had no effect, partly filled |
| PendingCancel | Filled | fill wins the race against the cancel |
| PendingCancel | Canceled | venue confirms the cancel |
| PendingCancel | Expired | venue expiry |
| PendingCancel | Unknown | cancel timed out, or venue lost the order |
| Canceled | Filled | late fill completes the order |
| Expired | Filled | late fill completes the order |
| Unknown | New | query finds the order live |
| Unknown | PartiallyFilled | fill, or query finds it partly filled |
| Unknown | Filled | fills complete the order |
| Unknown | Canceled | query finds it canceled |
| Unknown | Rejected | refused, or proven never accepted |
| Unknown | Expired | query finds it expired |
| Rejected | New | venue contradicts itself; kill switch trips |
| Rejected | PartiallyFilled | venue contradicts itself; kill switch trips |
| Rejected | Filled | venue contradicts itself; kill switch trips |
