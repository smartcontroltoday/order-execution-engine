# order-execution-engine

An order manager in Rust that keeps orders and position correct when the network and the exchange
misbehave. It talks to a simulated venue only; there is no connection to a real exchange in this repository.

## The problem

Sending an order is easy. The hard part is what happens when the answer does not come back:

- A request times out. Is the order live, filled, or did it never arrive? Resending
  blindly can double the position.
- A cancel and a fill cross on the wire.
- The event stream drops, repeats or reorders messages.
- The process dies between writing the order to disk and sending it, or between sending it and recording the
  answer.

This engine treats "I do not know" as a state of its own. An order with an unknown outcome is looked up at the venue and is sent
again only after the venue has proven that the first attempt can never execute. If there is
no proof, the order is halted for a human.

## Architecture

```mermaid
flowchart LR
    S[Strategy] -- "submit / cancel" --> H[EngineHandle]
    H -- bounded channel --> A["Engine task<br/>state machine, risk, accounting"]
    A -- "1. commit" --> J[("SQLite journal")]
    A -- "2. place / cancel / query" --> G{{ExchangeGateway trait}}
    G -- "orders, fills, disconnects" --> A
    G --- V["Simulated venue<br/>delay, loss, duplicates, reordering, outages"]
```

| Crate | Content |
|---|---|
| [`crates/gateway`](crates/gateway) | `ExchangeGateway` trait and domain types, standalone, with a checklist for implementers |
| [`crates/engine`](crates/engine) | the engine |
| [`crates/simulator`](crates/simulator) | seeded venue with fault injection, in process or over TCP |
| [`crates/harness`](crates/harness) | random fault suite, crash tests, invariants |
| [`crates/cli`](crates/cli) | demo, fuzz, replay |

## Quick start

Needs stable Rust with edition 2024 support (developed with 1.100.1) and a C compiler for the bundled SQLite. No
database, no keys, no network access at run time.

```bash
cargo run -p order-engine-cli -- demo
```

## Example output

```text
Simulated venue, simulated time. No real orders.

== The venue accepts an order, but its answer is lost: query, do not resend
  12:00:00.020  demo-000000000001-1  PendingNew      filled 0/4
  12:00:02.020  demo-000000000001-1  Unknown         filled 0/4
  12:00:02.040  demo-000000000001-1  New             filled 0/4

== A partial fill arrives while the cancel request is on its way
  12:00:06.020  demo-000000000001-1  New             filled 0/4  (cancel requested)
  12:00:06.020  demo-000000000001-1  PendingCancel   filled 0/4
  12:00:06.125  demo-000000000001-1  fill: buy 1 @ 100
  12:00:06.125  demo-000000000001-1  PendingCancel   filled 1/4
  12:00:06.325  demo-000000000001-1  Canceled        filled 1/4  (canceled on request)

== An order is lost on the way: resend with a new id, only once the old one has expired
  12:00:07.120  demo-000000000001-2  PendingNew      filled 0/3
  12:00:07.297  demo-000000000001-2  Unknown         filled 0/3
  12:00:12.156  demo-000000000001-2  Rejected        filled 0/3  (the venue never accepted it)
  12:00:12.156  demo-000000000001-3  PendingNew      filled 0/3
  12:00:12.166  demo-000000000001-3  New             filled 0/3

== The process dies with an order in flight; it fills while nobody is watching
  12:00:15.120  demo-000000000001-4  PendingNew      filled 0/2
  12:00:15.126  -- engine killed --
  12:01:15.146  -- engine restarted --
  demo-000000000001-3  journal said New, venue says New
  demo-000000000001-4  journal said PendingNew, venue says Filled
  submitting request "c" again returns the same order: true

== Risk checks refuse an order, the kill switch cancels the rest
  refused: risk check failed: price 150 is outside 95.00 to 105.00
  12:01:15.146  demo-000000000001-3  New             filled 0/3  (cancel requested)
  12:01:15.146  kill switch ON: operator
  12:01:15.146  demo-000000000001-3  PendingCancel   filled 0/3
  12:01:15.156  demo-000000000001-3  Canceled        filled 0/3  (canceled on request)

== Result
  position in the engine 3, at the venue 3
  place requests that reached the venue: 3, orders in the journal: 4

== 200 random cases with network faults and crashes
200 cases passed: 2432 orders, 2657 fills, 393 orders were Unknown at some point, 145 resends, 460 crashes
```

Time is simulated, so the demo finishes at once and prints the same text on every run.

## Tests

```bash
cargo test --workspace --all-features
cargo clippy --workspace --all-targets --all-features -- -D warnings
```

What they cover:

- **Random faults.** Sequences of orders, cancels, crashes and outages with random delay, loss, duplication, reordering
  and stale answers. After every action: no order is overfilled, the position equals the signed
  sum of unique fills, no request has two orders at the venue. At the end, all orders and fills must match the venue's
  own books.
- **Crash at every journal write.** In process, before and after each write, also with a second crash during recovery.
- **SIGKILL.** A real child process is killed at each journal write and while a request is in flight; the venue runs in
  the parent process and survives.

A failing random case prints its seed and the command that repeats it:

```text
request request-7 has 2 orders at the venue
  seed 11, 30 actions
  reproduce: cargo run -p order-engine-cli -- replay --seed 11 --actions 30
```

(This example comes from the test `a_contract_violation_is_caught_and_reproducible`, which runs the suite
against a gateway that lies about timeouts. With the real gateway seed 11 passes.) Add `--trace` to see every
order state or `--log` for the engine's log. More cases:

```bash
cargo run --release -p order-engine-cli -- fuzz --cases 3000 --first-seed 1000
```

```text
3000 cases passed: 36859 orders, 40425 fills, 5692 orders were Unknown at some point, 2149 resends, 7127 crashes
```

## Design decisions

- **The gateway has to say what it knows.** Errors are `Rejected`, `NotSent` or `OutcomeUnknown`; there is no generic
  failure.
- **Every order has an expiry for acceptance.** The venue must refuse it after `accept_before`. This turns
  "not found" from a guess into a proof.
- **Journal first.** Each change is committed before it is visible or has an effect. Client order ids are stored before
  sending and never reused.
- **One task owns all order state.** No locks; gateway calls run beside it and report back as messages.
- **Only fills move the position.** Order reports are used to detect missing fills, never to book them.
- **Recovery comes before commands.** `Engine::start` returns the handle only after the journal and the venue agree.

[ARCHITECTURE.md](ARCHITECTURE.md) has the reasoning, the crash table and all state transitions.

## Known limitations

- The venue is a simulator. It fills limit orders at random times and does not model an order book.
- Automatic resending needs a venue that enforces a time limit on requests. Without it, lost orders are halted.
- Position is the sum of fills. Fees paid in the base asset are recorded but do not reduce the position.
- The daily loss limit uses realised PnL plus fees in one settlement asset. It ignores unrealised losses, and all
  instruments must share the same quote currency.
- Lot size and tick size are not checked; the venue would reject such orders.
- All orders and fills stay in memory, and the start replays all fills. There is no archiving.
- Each journal write waits for the disk. Latency and throughput were not measured.
- One engine per journal and account. There is no failover.

## Disclaimer

Educational project. Not financial advice, and not meant for trading with real money.

MIT license.
