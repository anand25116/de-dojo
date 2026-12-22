"""End-to-end and unit tests. Standard library only: python -m unittest -v"""

import contextlib
import io
import os
import tempfile
import unittest
from datetime import date
from pathlib import Path
from unittest import mock

from dojo import config, db, dimensions, generate, orchestrator, staging
from dojo.db import scalar

PRODUCTS = {"P001"}


def quiet(fn, *a, **kw):
    with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
        return fn(*a, **kw)


class Env(unittest.TestCase):
    """Fresh DOJO_HOME with 8 small days of data for every test."""

    knobs = dict(days=8, orders_per_day=150, drift_day=5)

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.env = mock.patch.dict(os.environ, {"DOJO_HOME": self.tmp.name})
        self.env.start()
        generate.generate(generate.Knobs(**self.knobs))
        self.con = db.connect()

    def tearDown(self):
        self.con.close()
        self.env.stop()
        self.tmp.cleanup()

    def backfill(self, end="2026-01-08"):
        return quiet(orchestrator.backfill, self.con, "2026-01-01", end)


class TestPipeline(Env):
    def test_backfill_passes_all_blocking_checks(self):
        self.assertTrue(self.backfill())
        failed = scalar(self.con, "SELECT COUNT(*) FROM ops_dq_results "
                                  "WHERE passed = 0 AND severity = 'error'")  # fmt: skip
        self.assertEqual(failed, 0)
        self.assertGreater(scalar(self.con, "SELECT COUNT(*) FROM fct_orders"), 1000)

    def test_rerun_is_idempotent(self):
        self.backfill()
        before = self.con.execute("SELECT COUNT(*), SUM(amount_usd) FROM fct_orders").fetchone()
        raw = scalar(self.con, "SELECT COUNT(*) FROM raw_orders")
        self.assertTrue(quiet(orchestrator.run_day, self.con, "2026-01-04"))
        after = self.con.execute("SELECT COUNT(*), SUM(amount_usd) FROM fct_orders").fetchone()
        self.assertEqual(tuple(before), tuple(after))
        self.assertEqual(raw, scalar(self.con, "SELECT COUNT(*) FROM raw_orders"))

    def test_duplicates_and_out_of_order_updates(self):
        self.backfill()
        # every order appears once, with the newest status from all its events
        self.assertEqual(scalar(self.con, "SELECT COUNT(*) FROM fct_orders"),
                         scalar(self.con, "SELECT COUNT(DISTINCT order_id) FROM fct_orders"))  # fmt: skip
        stale = scalar(self.con, """
            SELECT COUNT(*) FROM stg_orders s JOIN raw_orders r
              ON json_extract(r.payload, '$.order_id') = s.order_id
            WHERE json_valid(r.payload) AND json_extract(r.payload, '$.updated_at') > s.updated_at
        """)  # fmt: skip
        self.assertEqual(stale, 0)
        # the event log keeps every valid event, the state table only the newest
        behind = scalar(self.con, """
            SELECT COUNT(*) FROM stg_orders s WHERE s.updated_at <
              (SELECT MAX(updated_at) FROM stg_order_events e WHERE e.order_id = s.order_id)""")
        self.assertEqual(behind, 0)

    def test_changed_file_is_refused(self):
        self.backfill("2026-01-02")
        f = config.landing() / "orders" / "date=2026-01-02" / "part-000.jsonl"
        f.write_text(f.read_text() + '{"order_id": "late-edit"}\n')
        self.assertFalse(quiet(orchestrator.run_day, self.con, "2026-01-02"))
        err = scalar(self.con, "SELECT error FROM ops_run_log WHERE task = 'ingest_orders' "
                               "ORDER BY rowid DESC LIMIT 1")  # fmt: skip
        self.assertIn("ChangedFileError", err)

    def test_crash_rolls_back_completely(self):
        self.backfill("2026-01-02")
        with mock.patch.dict(os.environ, {"DOJO_CRASH_AT": "stage_orders"}):
            self.assertFalse(quiet(orchestrator.run_day, self.con, "2026-01-03", backoff_s=0))
        n = scalar(self.con, "SELECT COUNT(*) FROM stg_orders WHERE last_run_id LIKE '2026-01-03%'")
        self.assertEqual(n, 0)
        self.assertTrue(quiet(orchestrator.run_day, self.con, "2026-01-03"))

    def test_retry_recovers_from_flaky_task(self):
        with mock.patch.dict(os.environ, {"DOJO_FAIL": "fct_orders:2"}):
            ok = quiet(orchestrator.run_day, self.con, "2026-01-01", backoff_s=0)
        self.assertTrue(ok)
        attempts = scalar(self.con, "SELECT MAX(attempt) FROM ops_run_log WHERE task='fct_orders'")
        self.assertEqual(attempts, 3)

    def test_zero_lookback_loses_late_data_and_dq_catches_it(self):
        with mock.patch.object(config, "LOOKBACK_DAYS", 0):
            self.assertFalse(self.backfill())
        msg = scalar(self.con, "SELECT observed FROM ops_dq_results "
                               "WHERE check_name = 'fct_complete_vs_stg' AND passed = 0")  # fmt: skip
        self.assertIsNotNone(msg)

    def test_unhandled_drift_trips_quarantine_check(self):
        with mock.patch.dict(staging.RENAMES, clear=True):
            self.assertFalse(self.backfill())
        self.assertEqual(
            scalar(self.con, "SELECT logical_date FROM ops_dq_results "
                             "WHERE check_name = 'quarantine_rate' AND passed = 0"),
            "2026-01-05",  # drift_day
        )  # fmt: skip

    def test_scd2_history(self):
        self.backfill()
        changed = scalar(self.con, "SELECT COUNT(DISTINCT customer_id) FROM dim_customer "
                                   "WHERE is_current = 0")  # fmt: skip
        self.assertGreater(changed, 0)
        # replaying an old snapshot is refused, history unchanged
        n = scalar(self.con, "SELECT COUNT(*) FROM dim_customer")
        self.assertEqual(quiet(dimensions.build_dim_customer, self.con, "2026-01-03", "x"), 0)
        self.assertEqual(n, scalar(self.con, "SELECT COUNT(*) FROM dim_customer"))

    def test_late_arriving_customers_get_resolved(self):
        self.backfill()
        old_unknown = scalar(self.con, "SELECT COUNT(*) FROM fct_orders "
                                       "WHERE customer_sk = -1 AND order_date < '2026-01-08'")  # fmt: skip
        self.assertEqual(old_unknown, 0)


class TestUnits(unittest.TestCase):
    def ok(self, **kw):
        rec = {"order_id": "O1", "customer_id": "C1", "product_id": "P001", "quantity": 2,
               "amount": 10, "status": "placed", "order_ts": "2026-01-01T10:00:00",
               "updated_at": "2026-01-01T10:00:00"}  # fmt: skip
        rec.update(kw)
        return rec

    def check(self, rec):
        import json

        return staging.validate(json.dumps(rec), PRODUCTS)

    def test_valid_and_rename(self):
        rec = self.ok()
        rec.pop("amount")
        clean, unknown = self.check({**rec, "total_amount": 5, "currency": "EUR"})
        self.assertEqual((clean["amount"], clean["currency"], unknown), (5.0, "EUR", set()))

    def test_unknown_field_reported(self):
        _, unknown = self.check(self.ok(coupon="X"))
        self.assertEqual(unknown, {"coupon"})

    def test_rejections(self):
        for bad, why in [({"quantity": -1}, "quantity"), ({"status": "lost"}, "status"),
                         ({"order_ts": "nope"}, "timestamp"), ({"product_id": "P9"}, "product"),
                         ({"order_id": None}, "missing")]:  # fmt: skip
            with self.subTest(why=why), self.assertRaisesRegex(staging.Invalid, why):
                self.check(self.ok(**bad))
        with self.assertRaisesRegex(staging.Invalid, "JSON"):
            staging.validate("{broken", PRODUCTS)

    def test_dag_order_and_cycles(self):
        names = [t.name for t in orchestrator.topo_order(orchestrator.DAG)]
        self.assertLess(names.index("stage_orders"), names.index("fct_orders"))
        self.assertEqual(names[-1], "dq_checks")
        a = orchestrator.Task("a", lambda *x: 0, ["b"])
        b = orchestrator.Task("b", lambda *x: 0, ["a"])
        with self.assertRaisesRegex(ValueError, "cycle"):
            orchestrator.topo_order([a, b])

    def test_generator_is_deterministic(self):
        with tempfile.TemporaryDirectory() as t1, tempfile.TemporaryDirectory() as t2:
            k = generate.Knobs(days=3, orders_per_day=50, start=date(2026, 1, 1))
            generate.generate(k, Path(t1))
            generate.generate(k, Path(t2))
            f = "orders/date=2026-01-02/part-000.jsonl"
            self.assertEqual((Path(t1) / f).read_text(), (Path(t2) / f).read_text())


if __name__ == "__main__":
    unittest.main()
