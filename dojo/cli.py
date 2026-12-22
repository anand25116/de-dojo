"""Command line.

    python -m dojo generate [--days 30] [--late-rate 0.05] [...]   make source files
    python -m dojo run 2026-01-01                                   run the pipeline for one day
    python -m dojo backfill 2026-01-01 2026-01-30                   run a range of days in order
    python -m dojo status                                           recent runs and DQ results
    python -m dojo sql "SELECT * FROM mart_daily_revenue"           query the warehouse
    python -m dojo explain "SELECT ..."                             show SQLite's query plan
    python -m dojo tables                                           list tables and row counts
    python -m dojo reset                                            delete the warehouse (keeps files)
"""

from __future__ import annotations

import argparse
import sys
import time
from datetime import date

from dojo import config, db, generate, orchestrator


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="python -m dojo", description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)  # fmt: skip
    sub = p.add_subparsers(dest="cmd", required=True)

    g = sub.add_parser("generate", help="write source files into landing/")
    k = generate.Knobs()
    g.add_argument("--days", type=int, default=k.days)
    g.add_argument("--start", default=k.start.isoformat())
    g.add_argument("--orders-per-day", type=int, default=k.orders_per_day)
    g.add_argument("--dup-rate", type=float, default=k.dup_rate)
    g.add_argument("--late-rate", type=float, default=k.late_rate)
    g.add_argument("--bad-rate", type=float, default=k.bad_rate)
    g.add_argument("--drift-day", type=int, default=k.drift_day, help="0 = never")
    g.add_argument("--outage-day", type=int, default=0, help="0 = never")
    g.add_argument("--parts", type=int, default=k.parts, help="files per day")
    g.add_argument("--seed", type=int, default=k.seed)

    r = sub.add_parser("run", help="run the pipeline for one logical date")
    r.add_argument("date")
    b = sub.add_parser("backfill", help="run a date range in order")
    b.add_argument("start")
    b.add_argument("end")
    b.add_argument("--keep-going", action="store_true", help="don't stop at the first failure")
    sub.add_parser("status", help="recent task runs and failing checks")
    q = sub.add_parser("sql", help="run a SQL statement")
    q.add_argument("query")
    q.add_argument("--limit", type=int, default=50)
    e = sub.add_parser("explain", help="EXPLAIN QUERY PLAN for a SELECT")
    e.add_argument("query")
    sub.add_parser("tables", help="row count per table")
    sub.add_parser("reset", help="delete the warehouse database")

    a = p.parse_args(argv)

    if a.cmd == "generate":
        kn = generate.Knobs(days=a.days, start=date.fromisoformat(a.start),
                            orders_per_day=a.orders_per_day, dup_rate=a.dup_rate,
                            late_rate=a.late_rate, bad_rate=a.bad_rate,
                            drift_day=a.drift_day or None, outage_day=a.outage_day or None,
                            parts=a.parts, seed=a.seed)  # fmt: skip
        out = generate.generate(kn)
        n = sum(1 for _ in out.rglob("*") if _.is_file())
        print(f"wrote {n} files under {out}")
        return 0

    if a.cmd == "reset":
        for suffix in ("", "-wal", "-shm"):
            f = config.warehouse_path().with_name(config.warehouse_path().name + suffix)
            if f.exists():
                f.unlink()
        print("warehouse deleted (landing files kept)")
        return 0

    con = db.connect()
    if a.cmd == "run":
        return 0 if orchestrator.run_day(con, a.date) else 1
    if a.cmd == "backfill":
        t0 = time.perf_counter()
        ok = orchestrator.backfill(con, a.start, a.end, stop_on_failure=not a.keep_going)
        print(f"backfill took {time.perf_counter() - t0:.1f}s")
        return 0 if ok else 1
    if a.cmd == "status":
        db.print_query(con, """
            SELECT logical_date, task, MAX(attempt) AS attempts, status, rows, error
            FROM ops_run_log
            WHERE run_id IN (SELECT run_id FROM ops_run_log ORDER BY rowid DESC LIMIT 40)
            GROUP BY run_id, task ORDER BY MAX(rowid) DESC""", limit=30)  # fmt: skip
        print()
        db.print_query(con, """
            SELECT logical_date, check_name, severity, observed, details FROM ops_dq_results
            WHERE passed = 0 ORDER BY rowid DESC""", limit=15)  # fmt: skip
        return 0
    if a.cmd == "sql":
        t0 = time.perf_counter()
        db.print_query(con, a.query, limit=a.limit)
        print(f"{(time.perf_counter() - t0) * 1000:.1f} ms")
        return 0
    if a.cmd == "explain":
        db.print_query(con, "EXPLAIN QUERY PLAN " + a.query)
        return 0
    if a.cmd == "tables":
        names = [r[0] for r in con.execute(
            "SELECT name FROM sqlite_master WHERE type IN ('table','view') "
            "AND name NOT LIKE 'sqlite_%' ORDER BY name")]  # fmt: skip
        for n in names:
            print(f"{n:28s} {db.scalar(con, f'SELECT COUNT(*) FROM {n}'):>10,}")
        return 0
    return 2


if __name__ == "__main__":
    sys.exit(main())
