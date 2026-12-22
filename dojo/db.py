"""SQLite helpers and the warehouse schema.

Table prefixes play the role of schemas/layers:
    raw_    data exactly as it arrived (append-only, replayable)
    stg_    cleaned, typed, deduplicated
    dim_    dimensions (who/what)        fct_  facts (events, at a declared grain)
    mart_   answers to business questions
    ops_    pipeline metadata: file manifest, quarantine, run log, watermarks, DQ results
"""

from __future__ import annotations

import sqlite3
from contextlib import contextmanager
from pathlib import Path

from dojo import config

SCHEMA = """
CREATE TABLE IF NOT EXISTS ops_file_manifest (
    file_path   TEXT PRIMARY KEY,
    sha256      TEXT NOT NULL,
    rows        INTEGER NOT NULL,
    run_id      TEXT NOT NULL,
    loaded_at   TEXT NOT NULL DEFAULT (datetime('now'))
);
CREATE TABLE IF NOT EXISTS raw_orders (
    file_path   TEXT NOT NULL,
    line_no     INTEGER NOT NULL,
    payload     TEXT NOT NULL,
    arrival_date TEXT NOT NULL,
    run_id      TEXT NOT NULL,
    PRIMARY KEY (file_path, line_no)
);
CREATE TABLE IF NOT EXISTS raw_customers (
    snapshot_date TEXT NOT NULL,
    customer_id TEXT NOT NULL,
    name TEXT, email TEXT, city TEXT, tier TEXT, signup_date TEXT,
    PRIMARY KEY (snapshot_date, customer_id)
);
CREATE TABLE IF NOT EXISTS ops_quarantine (
    source      TEXT NOT NULL,
    file_path   TEXT,
    line_no     INTEGER,
    payload     TEXT,
    reason      TEXT NOT NULL,
    run_id      TEXT NOT NULL,
    quarantined_at TEXT NOT NULL DEFAULT (datetime('now')),
    UNIQUE (file_path, line_no)
);
CREATE TABLE IF NOT EXISTS ops_schema_drift (
    source TEXT NOT NULL, field TEXT NOT NULL, first_seen_file TEXT,
    first_seen_run TEXT, PRIMARY KEY (source, field)
);
CREATE TABLE IF NOT EXISTS stg_orders (
    order_id    TEXT PRIMARY KEY,
    customer_id TEXT NOT NULL,
    product_id  TEXT NOT NULL,
    quantity    INTEGER NOT NULL,
    amount      REAL NOT NULL,
    currency    TEXT NOT NULL,
    status      TEXT NOT NULL,
    order_ts    TEXT NOT NULL,
    updated_at  TEXT NOT NULL,
    source_file TEXT NOT NULL,
    last_run_id TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS stg_order_events (       -- every valid event, an audit trail
    file_path   TEXT NOT NULL,
    line_no     INTEGER NOT NULL,
    order_id    TEXT NOT NULL,
    status      TEXT NOT NULL,
    order_ts    TEXT NOT NULL,
    updated_at  TEXT NOT NULL,
    arrival_date TEXT NOT NULL,
    PRIMARY KEY (file_path, line_no)
);
CREATE INDEX IF NOT EXISTS ix_stg_order_events_order ON stg_order_events (order_id, updated_at);
CREATE TABLE IF NOT EXISTS dim_product (
    product_id TEXT PRIMARY KEY, name TEXT, category TEXT, unit_price REAL
);
CREATE TABLE IF NOT EXISTS dim_customer (
    customer_sk INTEGER PRIMARY KEY AUTOINCREMENT,
    customer_id TEXT NOT NULL,
    name TEXT, email TEXT, city TEXT, tier TEXT, signup_date TEXT,
    valid_from  TEXT NOT NULL,
    valid_to    TEXT NOT NULL DEFAULT '9999-12-31',
    is_current  INTEGER NOT NULL DEFAULT 1
);
CREATE INDEX IF NOT EXISTS ix_dim_customer_id ON dim_customer (customer_id, valid_from);
CREATE TABLE IF NOT EXISTS fct_orders (
    order_id    TEXT PRIMARY KEY,
    order_date  TEXT NOT NULL,
    customer_sk INTEGER NOT NULL,          -- -1 = customer not known yet
    customer_id TEXT NOT NULL,
    product_id  TEXT NOT NULL,
    quantity    INTEGER NOT NULL,
    amount_usd  REAL NOT NULL,
    status      TEXT NOT NULL,
    updated_at  TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_fct_orders_date ON fct_orders (order_date);
CREATE TABLE IF NOT EXISTS mart_daily_revenue (
    order_date  TEXT PRIMARY KEY,
    orders      INTEGER NOT NULL,
    customers   INTEGER NOT NULL,
    gross_usd   REAL NOT NULL,
    net_usd     REAL NOT NULL,             -- excludes cancelled and returned
    cancelled   INTEGER NOT NULL,
    returned    INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS ops_watermark (
    name TEXT PRIMARY KEY, value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS ops_dirty_partitions (
    table_name TEXT NOT NULL, partition_key TEXT NOT NULL,
    PRIMARY KEY (table_name, partition_key)
);
CREATE TABLE IF NOT EXISTS ops_run_log (
    run_id TEXT NOT NULL, logical_date TEXT NOT NULL, task TEXT NOT NULL,
    attempt INTEGER NOT NULL, status TEXT NOT NULL, rows INTEGER,
    started_at TEXT NOT NULL, finished_at TEXT, error TEXT
);
CREATE TABLE IF NOT EXISTS ops_dq_results (
    run_id TEXT NOT NULL, logical_date TEXT NOT NULL, check_name TEXT NOT NULL,
    severity TEXT NOT NULL, passed INTEGER NOT NULL, observed TEXT, details TEXT,
    checked_at TEXT NOT NULL DEFAULT (datetime('now'))
);
CREATE VIEW IF NOT EXISTS shared_customers AS
    SELECT customer_sk, customer_id, city, tier, signup_date, valid_from, valid_to, is_current,
           substr(email, instr(email, '@') + 1) AS email_domain
    FROM dim_customer;
"""


def connect(path: Path | None = None) -> sqlite3.Connection:
    path = path or config.warehouse_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    # isolation_level=None: we manage transactions ourselves with BEGIN/COMMIT
    con = sqlite3.connect(path, isolation_level=None)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA foreign_keys = ON")
    con.execute("PRAGMA journal_mode = WAL")
    con.executescript(SCHEMA)
    return con


@contextmanager
def transaction(con: sqlite3.Connection):
    """All-or-nothing: either every write in the block lands, or none does."""
    con.execute("BEGIN")
    try:
        yield con
    except BaseException:
        con.execute("ROLLBACK")
        raise
    else:
        con.execute("COMMIT")


def scalar(con: sqlite3.Connection, sql: str, params=()):
    row = con.execute(sql, params).fetchone()
    return None if row is None else row[0]


def print_query(con: sqlite3.Connection, sql: str, params=(), limit: int = 50) -> None:
    cur = con.execute(sql, params)
    if cur.description is None:
        print("ok")
        return
    cols = [c[0] for c in cur.description]
    rows = cur.fetchmany(limit)
    widths = [max(len(c), *(len(_fmt(r[i])) for r in rows)) if rows else len(c)
              for i, c in enumerate(cols)]  # fmt: skip
    print("  ".join(c.ljust(w) for c, w in zip(cols, widths)))
    print("  ".join("-" * w for w in widths))
    for r in rows:
        print("  ".join(_fmt(v).ljust(w) for v, w in zip(r, widths)))
    more = cur.fetchone()
    print(f"({len(rows)} rows{', more not shown' if more else ''})")


def _fmt(v) -> str:
    if isinstance(v, float):
        return f"{v:,.2f}"
    return "NULL" if v is None else str(v)
