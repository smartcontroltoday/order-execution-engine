-- Decimals and timestamps (RFC 3339, UTC) are TEXT.
CREATE TABLE orders (
    client_order_id TEXT PRIMARY KEY NOT NULL,
    request_id      TEXT NOT NULL,
    attempt         INTEGER NOT NULL,
    symbol          TEXT NOT NULL,
    side            TEXT NOT NULL,
    limit_price     TEXT,
    quantity        TEXT NOT NULL,
    time_in_force   TEXT NOT NULL,
    status          TEXT NOT NULL,
    venue_filled    TEXT NOT NULL,
    venue_order_id  TEXT,
    acknowledged    INTEGER NOT NULL,
    cancel_requested INTEGER NOT NULL,
    halted          TEXT,
    reason          TEXT,
    created_at      TEXT NOT NULL,
    accept_before   TEXT NOT NULL,
    UNIQUE (request_id, attempt)
) STRICT;

CREATE TABLE fills (
    seq             INTEGER PRIMARY KEY AUTOINCREMENT,
    symbol          TEXT NOT NULL,
    trade_id        TEXT NOT NULL,
    client_order_id TEXT NOT NULL REFERENCES orders (client_order_id),
    side            TEXT NOT NULL,
    quantity        TEXT NOT NULL,
    price           TEXT NOT NULL,
    commission      TEXT NOT NULL,
    commission_asset TEXT NOT NULL,
    at              TEXT NOT NULL,
    UNIQUE (symbol, trade_id)
) STRICT;

CREATE TABLE anomalies (
    seq         INTEGER PRIMARY KEY AUTOINCREMENT,
    at          TEXT NOT NULL,
    description TEXT NOT NULL,
    fill        TEXT
) STRICT;

-- At most one row, present while the kill switch is on.
CREATE TABLE kill_switch (
    id     INTEGER PRIMARY KEY CHECK (id = 1),
    at     TEXT NOT NULL,
    reason TEXT NOT NULL
) STRICT;

-- Append-only history for humans; recovery does not read it.
CREATE TABLE audit_log (
    seq             INTEGER PRIMARY KEY AUTOINCREMENT,
    at              TEXT NOT NULL,
    client_order_id TEXT,
    event           TEXT NOT NULL
) STRICT;

PRAGMA user_version = 1;
