"""Ingestion: copy landed files into raw_ tables, exactly once.

The file manifest records every file loaded and its checksum. Re-running a day skips files
already loaded, so ingestion is idempotent. A file whose content changed after it was loaded
is an error: silently loading it again would double-count, silently skipping it would lose data.
"""

from __future__ import annotations

import csv
import hashlib
import sqlite3
from pathlib import Path

from dojo import chaos, config
from dojo.db import transaction


class ChangedFileError(RuntimeError):
    pass


def _rel(path: Path) -> str:
    return path.relative_to(config.landing()).as_posix()


def _sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _already_loaded(con: sqlite3.Connection, path: Path) -> bool:
    row = con.execute(
        "SELECT sha256 FROM ops_file_manifest WHERE file_path = ?", (_rel(path),)
    ).fetchone()
    if row is None:
        return False
    if row["sha256"] != _sha256(path):
        raise ChangedFileError(
            f"{_rel(path)} changed after it was loaded. Decide: is it a correction "
            "(reload it and dedupe downstream) or an accident? See Lab 1."
        )
    return True


def ingest_orders(con: sqlite3.Connection, day: str, run_id: str) -> int:
    chaos.maybe_fail("ingest_orders")
    folder = config.landing() / "orders" / f"date={day}"
    files = sorted(folder.glob("*.jsonl")) if folder.exists() else []
    loaded = 0
    for path in files:
        if _already_loaded(con, path):
            continue
        lines = path.read_text(encoding="utf-8").splitlines()
        with transaction(con):  # one file = one transaction: never half a file
            con.executemany(
                "INSERT INTO raw_orders (file_path, line_no, payload, arrival_date, run_id) "
                "VALUES (?, ?, ?, ?, ?)",
                [(_rel(path), i, line, day, run_id) for i, line in enumerate(lines, 1)
                 if line.strip()],
            )  # fmt: skip
            con.execute(
                "INSERT INTO ops_file_manifest (file_path, sha256, rows, run_id) VALUES (?,?,?,?)",
                (_rel(path), _sha256(path), len(lines), run_id),
            )
        loaded += len(lines)
    return loaded


def ingest_customers(con: sqlite3.Connection, day: str, run_id: str) -> int:
    chaos.maybe_fail("ingest_customers")
    path = config.landing() / "customers" / f"date={day}" / "customers.csv"
    if not path.exists():
        raise FileNotFoundError(f"customer snapshot missing for {day}: {path}")
    if _already_loaded(con, path):
        return 0
    with open(path, newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    with transaction(con):
        con.executemany(
            "INSERT INTO raw_customers (snapshot_date, customer_id, name, email, city, tier, "
            "signup_date) VALUES (?,?,?,?,?,?,?) ON CONFLICT DO NOTHING",
            [(day, r["customer_id"], r["name"], r["email"], r["city"], r["tier"],
              r["signup_date"]) for r in rows],
        )  # fmt: skip
        con.execute(
            "INSERT INTO ops_file_manifest (file_path, sha256, rows, run_id) VALUES (?,?,?,?)",
            (_rel(path), _sha256(path), len(rows), run_id),
        )
    return len(rows)


def load_products(con: sqlite3.Connection, day: str, run_id: str) -> int:
    """Reference data, overwritten in place (SCD type 1: no history kept)."""
    chaos.maybe_fail("load_products")
    path = config.landing() / "products" / "products.csv"
    with open(path, newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    with transaction(con):
        con.executemany(
            "INSERT INTO dim_product (product_id, name, category, unit_price) VALUES (?,?,?,?) "
            "ON CONFLICT (product_id) DO UPDATE SET name = excluded.name, "
            "category = excluded.category, unit_price = excluded.unit_price",
            [(r["product_id"], r["name"], r["category"], float(r["unit_price"])) for r in rows],
        )
    return len(rows)
