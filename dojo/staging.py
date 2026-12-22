"""Staging: turn raw order events into one clean, current row per order.

Three jobs:
1. Validate against a contract (required fields, types, allowed values). Failures go to
   ops_quarantine with a reason; they never silently disappear and never block good rows.
2. Absorb schema drift we understand (`total_amount` is the new name for `amount`) and record
   fields we have never seen, so a human can decide what they mean.
3. Keep the latest version of each order. Events arrive duplicated and out of order, so an
   update only wins if its `updated_at` is newer than what we already have.
"""

from __future__ import annotations

import json
import sqlite3
from datetime import datetime

from dojo import chaos
from dojo.db import transaction

STATUSES = {"placed", "shipped", "cancelled", "returned"}
REQUIRED = ("order_id", "customer_id", "product_id", "quantity", "status", "order_ts",
            "updated_at")  # fmt: skip
KNOWN_FIELDS = set(REQUIRED) | {"amount", "total_amount", "currency"}
RENAMES = {"total_amount": "amount"}  # drift we have agreed to absorb
CURRENCIES = {"USD", "EUR", "GBP"}


class Invalid(ValueError):
    pass


def _parse_ts(v) -> str:
    try:
        return datetime.fromisoformat(str(v)).isoformat(timespec="seconds")
    except ValueError as e:
        raise Invalid(f"bad timestamp: {v!r}") from e


def validate(payload: str, products: set[str]) -> tuple[dict, set[str]]:
    """Return (clean record, unknown field names) or raise Invalid."""
    try:
        rec = json.loads(payload)
    except json.JSONDecodeError as e:
        raise Invalid("malformed JSON") from e
    if not isinstance(rec, dict):
        raise Invalid("not a JSON object")
    unknown = set(rec) - KNOWN_FIELDS
    for old, new in RENAMES.items():
        if old in rec and new not in rec:
            rec[new] = rec.pop(old)
    missing = [f for f in (*REQUIRED, "amount") if rec.get(f) in (None, "")]
    if missing:
        raise Invalid(f"missing {', '.join(missing)}")
    try:
        qty = int(rec["quantity"])
        amount = float(rec["amount"])
    except (TypeError, ValueError) as e:
        raise Invalid("quantity/amount not numeric") from e
    if qty <= 0:
        raise Invalid(f"quantity must be > 0, got {qty}")
    if amount < 0:
        raise Invalid(f"amount must be >= 0, got {amount}")
    if rec["status"] not in STATUSES:
        raise Invalid(f"unknown status {rec['status']!r}")
    currency = rec.get("currency", "USD")
    if currency not in CURRENCIES:
        raise Invalid(f"unknown currency {currency!r}")
    if rec["product_id"] not in products:
        raise Invalid(f"unknown product {rec['product_id']}")
    clean = {
        "order_id": str(rec["order_id"]),
        "customer_id": str(rec["customer_id"]),
        "product_id": str(rec["product_id"]),
        "quantity": qty,
        "amount": round(amount, 2),
        "currency": currency,
        "status": rec["status"],
        "order_ts": _parse_ts(rec["order_ts"]),
        "updated_at": _parse_ts(rec["updated_at"]),
    }
    return clean, unknown


UPSERT = """
INSERT INTO stg_orders (order_id, customer_id, product_id, quantity, amount, currency, status,
                        order_ts, updated_at, source_file, last_run_id)
VALUES (:order_id, :customer_id, :product_id, :quantity, :amount, :currency, :status,
        :order_ts, :updated_at, :source_file, :run_id)
ON CONFLICT (order_id) DO UPDATE SET
    customer_id = excluded.customer_id, product_id = excluded.product_id,
    quantity = excluded.quantity, amount = excluded.amount, currency = excluded.currency,
    status = excluded.status, order_ts = excluded.order_ts, updated_at = excluded.updated_at,
    source_file = excluded.source_file, last_run_id = excluded.last_run_id
WHERE excluded.updated_at > stg_orders.updated_at   -- older or equal versions never win
"""


def stage_orders(con: sqlite3.Connection, day: str, run_id: str) -> int:
    chaos.maybe_fail("stage_orders")
    products = {r[0] for r in con.execute("SELECT product_id FROM dim_product")}
    raw = con.execute(
        "SELECT file_path, line_no, payload FROM raw_orders WHERE arrival_date = ? "
        "ORDER BY file_path, line_no",
        (day,),
    ).fetchall()

    latest: dict[str, dict] = {}
    events: list[tuple] = []
    bad, drift = [], {}
    for r in raw:
        try:
            rec, unknown = validate(r["payload"], products)
        except Invalid as e:
            bad.append(("orders", r["file_path"], r["line_no"], r["payload"], str(e), run_id))
            continue
        for f in unknown:
            drift.setdefault(f, r["file_path"])
        events.append((r["file_path"], r["line_no"], rec["order_id"], rec["status"],
                       rec["order_ts"], rec["updated_at"], day))
        rec["source_file"] = r["file_path"]
        rec["run_id"] = run_id
        cur = latest.get(rec["order_id"])
        if cur is None or rec["updated_at"] > cur["updated_at"]:
            latest[rec["order_id"]] = rec  # in-batch dedupe: newest version wins

    with transaction(con):  # all of today's staging lands, or none of it
        rows = list(latest.values())
        for i, rec in enumerate(rows):
            chaos.maybe_crash("stage_orders", i, len(rows))
            con.execute(UPSERT, rec)
        con.executemany(
            "INSERT INTO stg_order_events VALUES (?,?,?,?,?,?,?) ON CONFLICT DO NOTHING", events
        )
        con.executemany(
            "INSERT INTO ops_quarantine (source, file_path, line_no, payload, reason, run_id) "
            "VALUES (?,?,?,?,?,?) ON CONFLICT DO NOTHING",
            bad,
        )
        con.executemany(
            "INSERT INTO ops_schema_drift (source, field, first_seen_file, first_seen_run) "
            "VALUES ('orders', ?, ?, ?) ON CONFLICT DO NOTHING",
            [(f, fp, run_id) for f, fp in drift.items()],
        )
    return len(latest)
