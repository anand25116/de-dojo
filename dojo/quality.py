"""Data quality checks, run after every load.

`error` checks fail the run (the data is wrong and someone would act on it).
`warn` checks are recorded and printed (something is unusual; a human should look).
Every result is kept in ops_dq_results, so you can see when a problem started.
"""

from __future__ import annotations

import sqlite3
from dataclasses import dataclass
from datetime import date, timedelta

from dojo import chaos, config
from dojo.db import scalar, transaction


@dataclass
class Check:
    name: str
    severity: str
    passed: bool
    observed: str
    details: str = ""


class DataQualityError(RuntimeError):
    pass


def run_checks(con: sqlite3.Connection, day: str) -> list[Check]:
    s = lambda sql, *p: scalar(con, sql, p)  # noqa: E731
    out: list[Check] = []

    # 1. Volume: did roughly the normal amount of data arrive?
    today = s("SELECT COUNT(*) FROM raw_orders WHERE arrival_date = ?", day) or 0
    prev = [s("SELECT COUNT(*) FROM raw_orders WHERE arrival_date = ?",
              (date.fromisoformat(day) - timedelta(days=i)).isoformat()) for i in range(1, 8)]
    prev = [p for p in prev if p]  # fmt: skip
    if prev:
        avg = sum(prev) / len(prev)
        ok = abs(today - avg) <= config.VOLUME_TOLERANCE * avg
        out.append(Check("volume_vs_7day_avg", "warn", ok, f"{today} vs avg {avg:.0f}"))
    else:
        out.append(Check("volume_vs_7day_avg", "warn", today > 0, f"{today} (no history)"))

    # 2. Quarantine rate: a few bad records are normal, a lot means the source broke
    bad = s("SELECT COUNT(*) FROM ops_quarantine q JOIN raw_orders r "
            "USING (file_path, line_no) WHERE r.arrival_date = ?", day) or 0  # fmt: skip
    rate = bad / today if today else 0.0
    out.append(Check("quarantine_rate", "error", rate <= config.MAX_QUARANTINE_RATE,
                     f"{rate:.1%} ({bad}/{today})", f"limit {config.MAX_QUARANTINE_RATE:.0%}"))  # fmt: skip

    # 3. Completeness: every staged order made it into the fact table
    stg = s("SELECT COUNT(*) FROM stg_orders")
    missing = s("SELECT COUNT(*) FROM stg_orders s WHERE NOT EXISTS "
                "(SELECT 1 FROM fct_orders f WHERE f.order_id = s.order_id)")  # fmt: skip
    out.append(Check("fct_complete_vs_stg", "error", missing == 0, f"{missing} of {stg} missing"))

    # 4. Freshness of state: fact rows match the latest staged version
    stale = s("SELECT COUNT(*) FROM stg_orders s JOIN fct_orders f USING (order_id) "
              "WHERE f.updated_at <> s.updated_at")  # fmt: skip
    out.append(Check("fct_matches_latest_stg", "error", stale == 0, f"{stale} stale rows"))

    # 5. Reconciliation: the mart adds up to the fact table
    diff = s("SELECT ROUND(ABS((SELECT COALESCE(SUM(amount_usd),0) FROM fct_orders) - "
             "(SELECT COALESCE(SUM(gross_usd),0) FROM mart_daily_revenue)), 2)")  # fmt: skip
    out.append(Check("mart_reconciles_to_fct", "error", diff < 0.05, f"diff ${diff}"))

    # 6. Validity
    neg = s("SELECT COUNT(*) FROM fct_orders WHERE amount_usd < 0 OR quantity <= 0")
    out.append(Check("fct_amounts_valid", "error", neg == 0, f"{neg} invalid rows"))

    # 7. Referential integrity, allowing a little lag for late-arriving customers
    unk = s("SELECT AVG(customer_sk = -1) FROM fct_orders WHERE order_date = ?", day) or 0.0
    out.append(Check("unknown_customer_rate", "warn", unk <= config.MAX_UNKNOWN_CUSTOMER_RATE,
                     f"{unk:.1%}", "orders whose customer isn't in dim_customer yet"))  # fmt: skip
    old_unk = s("SELECT COUNT(*) FROM fct_orders WHERE customer_sk = -1 AND order_date < ?",
                (date.fromisoformat(day) - timedelta(days=3)).isoformat())  # fmt: skip
    out.append(Check("unknown_customer_older_than_3d", "error", old_unk == 0, f"{old_unk} rows"))

    # 8. SCD2 integrity: exactly one current row per customer, no overlapping versions
    multi = s("SELECT COUNT(*) FROM (SELECT customer_id FROM dim_customer WHERE is_current = 1 "
              "GROUP BY customer_id HAVING COUNT(*) > 1)")  # fmt: skip
    overlap = s("""SELECT COUNT(*) FROM dim_customer a JOIN dim_customer b
                   ON a.customer_id = b.customer_id AND a.customer_sk < b.customer_sk
                   AND a.valid_from < b.valid_to AND b.valid_from < a.valid_to""")
    out.append(Check("scd2_one_current_row", "error", multi == 0, f"{multi} customers"))
    out.append(Check("scd2_no_overlaps", "error", overlap == 0, f"{overlap} overlaps"))

    # 9. Schema drift seen today
    drift = [r[0] for r in con.execute(
        "SELECT field FROM ops_schema_drift WHERE first_seen_file LIKE ?", (f"%date={day}%",))]  # fmt: skip
    out.append(Check("no_new_fields", "warn", not drift, str(len(drift)), ", ".join(drift)))
    return out


def dq_checks(con: sqlite3.Connection, day: str, run_id: str) -> int:
    chaos.maybe_fail("dq_checks")
    results = run_checks(con, day)
    with transaction(con):
        con.executemany(
            "INSERT INTO ops_dq_results (run_id, logical_date, check_name, severity, passed, "
            "observed, details) VALUES (?,?,?,?,?,?,?)",
            [(run_id, day, c.name, c.severity, int(c.passed), c.observed, c.details)
             for c in results],
        )  # fmt: skip
    for c in results:
        tag = "PASS" if c.passed else ("FAIL" if c.severity == "error" else "WARN")
        print(f"  [{tag}] {c.name}: {c.observed} {c.details}".rstrip())
    failed = [c.name for c in results if not c.passed and c.severity == "error"]
    if failed:
        raise DataQualityError(f"blocking checks failed: {', '.join(failed)}")
    return len(results)
