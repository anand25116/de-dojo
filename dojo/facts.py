"""fct_orders: one row per order (its latest state), loaded incrementally.

Incremental loading uses a watermark: the newest `updated_at` already processed. Each run takes
staged rows newer than (watermark - LOOKBACK_DAYS). The lookback exists because events arrive
late: an order updated on Monday can land on Wednesday, *after* the watermark has moved past
Monday. Too small a lookback silently drops late data; too large wastes work.

Orders whose customer isn't in dim_customer yet get customer_sk = -1 (the "unknown member")
and are fixed up on later runs once the customer shows up (late-arriving dimension).
"""

from __future__ import annotations

import sqlite3
from datetime import datetime, timedelta

from dojo import chaos, config
from dojo.db import scalar, transaction

RESOLVE_SK = """
COALESCE((SELECT d.customer_sk FROM dim_customer d
          WHERE d.customer_id = s.customer_id
            AND d.valid_from <= substr(s.order_ts, 1, 10)
            AND substr(s.order_ts, 1, 10) < d.valid_to), -1)
"""


def _fx_case(col: str) -> str:
    whens = " ".join(f"WHEN '{c}' THEN {r}" for c, r in config.FX_TO_USD.items())
    return f"CASE {col} {whens} END"


def build_fct_orders(con: sqlite3.Connection, day: str, run_id: str) -> int:
    chaos.maybe_fail("fct_orders")
    wm = scalar(con, "SELECT value FROM ops_watermark WHERE name = 'fct_orders'")
    since = "0000"
    if wm:
        since = (datetime.fromisoformat(wm) - timedelta(days=config.LOOKBACK_DAYS)).isoformat()

    with transaction(con):
        con.execute("DROP TABLE IF EXISTS temp.changed")
        con.execute(
            f"""
            CREATE TEMP TABLE changed AS
            SELECT s.order_id, substr(s.order_ts, 1, 10) AS order_date, {RESOLVE_SK} AS customer_sk,
                   s.customer_id, s.product_id, s.quantity,
                   ROUND(s.amount * {_fx_case("s.currency")}, 2) AS amount_usd,
                   s.status, s.updated_at
            FROM stg_orders s
            WHERE s.updated_at > ?
            """,
            (since,),
        )
        n = scalar(con, "SELECT COUNT(*) FROM temp.changed")
        con.execute(
            """
            INSERT INTO fct_orders SELECT * FROM temp.changed WHERE true
            ON CONFLICT (order_id) DO UPDATE SET
                order_date = excluded.order_date, customer_sk = excluded.customer_sk,
                customer_id = excluded.customer_id, product_id = excluded.product_id,
                quantity = excluded.quantity, amount_usd = excluded.amount_usd,
                status = excluded.status, updated_at = excluded.updated_at
            """
        )
        # late-arriving dimension: retry orders whose customer we didn't know before
        fixed = con.execute(
            f"""
            UPDATE fct_orders SET customer_sk = (
                SELECT {RESOLVE_SK} FROM stg_orders s WHERE s.order_id = fct_orders.order_id)
            WHERE customer_sk = -1 AND order_id IN (
                SELECT s.order_id FROM stg_orders s WHERE {RESOLVE_SK} <> -1)
            """
        ).rowcount
        # remember which order_date partitions changed, so marts rebuild only those
        con.execute(
            "INSERT OR IGNORE INTO ops_dirty_partitions (table_name, partition_key) "
            "SELECT DISTINCT 'mart_daily_revenue', order_date FROM temp.changed"
        )
        new_wm = scalar(con, "SELECT MAX(updated_at) FROM stg_orders")
        if new_wm:
            con.execute(
                "INSERT INTO ops_watermark (name, value) VALUES ('fct_orders', ?) "
                "ON CONFLICT (name) DO UPDATE SET value = excluded.value",
                (new_wm,),
            )
    if fixed:
        print(f"  fct_orders: resolved {fixed} late-arriving customers")
    return n
