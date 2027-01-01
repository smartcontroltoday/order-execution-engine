# Changelog

## 0.1.0 (2027-01-01)

First version.

- `execution-gateway`: the `ExchangeGateway` trait, its domain types and a checklist for implementers.
- `order-engine`: order state machine, single-task engine, SQLite journal, restart recovery,
  pre-trade risk checks, kill switch.
- `venue-simulator`: seeded venue with injectable delay, loss, duplication, reordering and disconnects, in
  process or over TCP.
- `fault-harness`: random fault suite, crash sweep over every journal write, SIGKILL tests.
- `order-engine-cli`: demo, fuzz and replay commands.
