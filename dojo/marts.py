"""mart_daily_revenue: rebuilt one day (partition) at a time.

fct_orders records which order dates changed in ops_dirty_partitions. This step deletes and
recomputes exactly those dates, then clears them, all in one transaction. If it fails, the
dirty list survives and the next run picks it up: nothing is forgotten.
"""

from __future__ import annotations

import sqlite3

from dojo import chaos
from dojo.db import transaction


def build_mart_daily_revenue(con: sqlite3.Connection, day: str, run_id: str) -> int:
    chaos.maybe_fail("mart_daily_revenue")
    with transaction(con):
        dates = [r[0] for r in con.execute(
            "SELECT partition_key FROM ops_dirty_partitions "
            "WHERE table_name = 'mart_daily_revenue'")]  # fmt: skip
        if not dates:
            return 0
        con.execute("DROP TABLE IF EXISTS temp.dirty")
        con.execute("CREATE TEMP TABLE dirty (d TEXT PRIMARY KEY)")
        con.executemany("INSERT INTO temp.dirty VALUES (?)", [(d,) for d in dates])
        con.execute("DELETE FROM mart_daily_revenue WHERE order_date IN (SELECT d FROM temp.dirty)")
        con.execute(
            """
            INSERT INTO mart_daily_revenue
            SELECT order_date,
                   COUNT(*)                                                     AS orders,
                   COUNT(DISTINCT customer_id)                                  AS customers,
                   ROUND(SUM(amount_usd), 2)                                    AS gross_usd,
                   ROUND(SUM(CASE WHEN status IN ('cancelled', 'returned')
                                  THEN 0 ELSE amount_usd END), 2)               AS net_usd,
                   SUM(status = 'cancelled')                                    AS cancelled,
                   SUM(status = 'returned')                                     AS returned
            FROM fct_orders
            WHERE order_date IN (SELECT d FROM temp.dirty)
            GROUP BY order_date
            """
        )
        con.execute("DELETE FROM ops_dirty_partitions WHERE table_name = 'mart_daily_revenue'")
    return len(dates)
