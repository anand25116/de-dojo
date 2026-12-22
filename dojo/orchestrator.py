"""A tiny orchestrator: what Airflow/Dagster/Prefect do, in ~80 lines.

- Tasks declare dependencies; they run in dependency order (a DAG).
- Each run has a logical date: "process the data for this day", not "process whatever is new".
- Failed tasks retry with backoff; tasks downstream of a failure are skipped.
- Every attempt is logged in ops_run_log.
"""

from __future__ import annotations

import sqlite3
import time
import traceback
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta

from dojo import dimensions, facts, ingest, marts, quality, staging

# Errors that will fail the same way every time: retrying them only wastes time.
NON_RETRYABLE = (quality.DataQualityError, ingest.ChangedFileError)


@dataclass
class Task:
    name: str
    fn: Callable[[sqlite3.Connection, str, str], int]
    upstream: list[str] = field(default_factory=list)
    retries: int = 2


DAG = [
    Task("ingest_orders", ingest.ingest_orders),
    Task("ingest_customers", ingest.ingest_customers),
    Task("load_products", ingest.load_products),
    Task("stage_orders", staging.stage_orders, ["ingest_orders", "load_products"]),
    Task("dim_customer", dimensions.build_dim_customer, ["ingest_customers"]),
    Task("fct_orders", facts.build_fct_orders, ["stage_orders", "dim_customer"]),
    Task("mart_daily_revenue", marts.build_mart_daily_revenue, ["fct_orders"]),
    Task("dq_checks", quality.dq_checks, ["mart_daily_revenue"], retries=0),
]


def topo_order(tasks: list[Task]) -> list[Task]:
    by_name = {t.name: t for t in tasks}
    done: list[Task] = []
    seen: set[str] = set()

    def visit(t: Task, path: tuple[str, ...] = ()) -> None:
        if t.name in path:
            raise ValueError(f"cycle: {' -> '.join((*path, t.name))}")
        if t.name in seen:
            return
        for u in t.upstream:
            visit(by_name[u], (*path, t.name))
        seen.add(t.name)
        done.append(t)

    for t in tasks:
        visit(t)
    return done


def run_day(con: sqlite3.Connection, day: str, backoff_s: float = 0.5) -> bool:
    run_id = f"{day}@{datetime.now().strftime('%Y%m%dT%H%M%S%f')}"
    print(f"== run {run_id}")
    state: dict[str, str] = {}
    for t in topo_order(DAG):
        if any(state.get(u) != "success" for u in t.upstream):
            state[t.name] = "upstream_failed"
            _log(con, run_id, day, t.name, 0, "upstream_failed", None, None)
            print(f"  - {t.name}: skipped (upstream failed)")
            continue
        for attempt in range(1, t.retries + 2):
            started = datetime.now().isoformat(timespec="seconds")
            try:
                rows = t.fn(con, day, run_id)
            except Exception as e:  # noqa: BLE001
                err = f"{type(e).__name__}: {e}"
                _log(con, run_id, day, t.name, attempt, "failed", None, err, started)
                print(f"  x {t.name} attempt {attempt}: {err}")
                if attempt <= t.retries and not isinstance(e, NON_RETRYABLE):
                    time.sleep(backoff_s * 2 ** (attempt - 1))
                    continue
                state[t.name] = "failed"
                if not isinstance(e, NON_RETRYABLE):
                    traceback.print_exc(limit=2)
                break
            else:
                _log(con, run_id, day, t.name, attempt, "success", rows, None, started)
                print(f"  ok {t.name}: {rows}")
                state[t.name] = "success"
                break
    ok = all(v == "success" for v in state.values())
    print(f"== {day}: {'SUCCESS' if ok else 'FAILED'}")
    return ok


def backfill(con: sqlite3.Connection, start: str, end: str, stop_on_failure: bool = True) -> bool:
    d, last = date.fromisoformat(start), date.fromisoformat(end)
    while d <= last:
        if not run_day(con, d.isoformat()) and stop_on_failure:
            print(f"stopping backfill at {d}: fix the failure, then resume from this date")
            return False
        d += timedelta(days=1)
    return True


def _log(con, run_id, day, task, attempt, status, rows, error, started=None) -> None:
    con.execute(
        "INSERT INTO ops_run_log (run_id, logical_date, task, attempt, status, rows, "
        "started_at, finished_at, error) VALUES (?,?,?,?,?,?,?,?,?)",
        (run_id, day, task, attempt, status, rows,
         started or datetime.now().isoformat(timespec="seconds"),
         datetime.now().isoformat(timespec="seconds"), error),
    )  # fmt: skip
