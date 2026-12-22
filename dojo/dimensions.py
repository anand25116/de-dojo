"""dim_customer as a Slowly Changing Dimension, type 2.

When a customer's city or tier changes, the current row is closed (valid_to = change date,
is_current = 0) and a new row opens. Facts point at the row that was valid when the order
happened, so "revenue by city" stays true to history even after people move.

Name and email are type-1 attributes: overwritten in place, no history.
"""

from __future__ import annotations

import sqlite3

from dojo import chaos
from dojo.db import scalar, transaction

TRACKED = ("city", "tier")  # type 2: keep history
OVERWRITE = ("name", "email")  # type 1: keep latest only


def build_dim_customer(con: sqlite3.Connection, day: str, run_id: str) -> int:
    chaos.maybe_fail("dim_customer")
    last = scalar(con, "SELECT value FROM ops_watermark WHERE name = 'dim_customer'")
    if last is not None and day <= last:
        # Replaying an old snapshot would "change" customers back to old values and corrupt
        # history. SCD2 must move forward in order. (Lab 7 shows what happens without this.)
        print(f"  dim_customer: snapshot {day} <= last applied {last}; skipping")
        return 0

    snap = {r["customer_id"]: r for r in con.execute(
        "SELECT * FROM raw_customers WHERE snapshot_date = ?", (day,))}  # fmt: skip
    if not snap:
        raise RuntimeError(f"no customer snapshot loaded for {day}")
    current = {r["customer_id"]: r for r in con.execute(
        "SELECT * FROM dim_customer WHERE is_current = 1")}  # fmt: skip

    changes = 0
    with transaction(con):
        for cid, s in snap.items():
            cur = current.get(cid)
            if cur is None:
                # first version is valid from signup, so orders placed before this
                # snapshot (late-arriving dimension) can still find it
                con.execute(
                    "INSERT INTO dim_customer (customer_id, name, email, city, tier, "
                    "signup_date, valid_from) VALUES (?,?,?,?,?,?,?)",
                    (cid, s["name"], s["email"], s["city"], s["tier"], s["signup_date"],
                     s["signup_date"]),
                )  # fmt: skip
                changes += 1
            elif any(cur[c] != s[c] for c in TRACKED):
                con.execute(
                    "UPDATE dim_customer SET valid_to = ?, is_current = 0 WHERE customer_sk = ?",
                    (day, cur["customer_sk"]),
                )
                con.execute(
                    "INSERT INTO dim_customer (customer_id, name, email, city, tier, "
                    "signup_date, valid_from) VALUES (?,?,?,?,?,?,?)",
                    (cid, s["name"], s["email"], s["city"], s["tier"], s["signup_date"], day),
                )
                changes += 1
            elif any(cur[c] != s[c] for c in OVERWRITE):
                con.execute(
                    "UPDATE dim_customer SET name = ?, email = ? WHERE customer_id = ?",
                    (s["name"], s["email"], cid),
                )
                changes += 1
        con.execute(
            "INSERT INTO ops_watermark (name, value) VALUES ('dim_customer', ?) "
            "ON CONFLICT (name) DO UPDATE SET value = excluded.value",
            (day,),
        )
    return changes
