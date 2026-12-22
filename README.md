# de-dojo

Learn core data engineering by running, breaking and fixing a real pipeline.
**Only needs Python 3.9+.** No Docker, no Java, no database server, no admin rights,
no `pip install`. SQLite ships inside Python.

It's a daily batch pipeline for a fake online shop, fed by deliberately messy source data:
duplicate deliveries, late and out-of-order events, broken records, schema drift, new customers
who order before they exist in the customer feed, and customers who move cities.

```
landing/ (files)            warehouse.db (SQLite)
 orders/date=D/*.jsonl  ->  raw_orders ----> stg_orders (+ stg_order_events) --+--> fct_orders --> mart_daily_revenue
 customers/date=D/*.csv ->  raw_customers -> dim_customer (SCD2) --+
 products/products.csv  ->  dim_product (SCD1) -------------------+
                            ops_*: file manifest, quarantine, schema drift, watermarks,
                                   dirty partitions, run log, data-quality results
```

## Quick start

```bash
python -m dojo generate                          # 30 days of source files in data/landing
python -m dojo backfill 2026-01-01 2026-01-30    # run the pipeline day by day (seconds)
python -m dojo status                            # what ran, what warned
python -m dojo tables                            # row counts per table
python -m dojo sql "SELECT * FROM mart_daily_revenue ORDER BY order_date"
python -m unittest -v                            # 15 tests, ~4 s
```

On Windows use `py -m dojo ...` if `python` isn't on your PATH. Put SQL in double quotes.

## What each step teaches

| Step | File | Concepts |
|---|---|---|
| Generate | `dojo/generate.py` | at-least-once delivery, event vs arrival time, CDC-style updates |
| Ingest | `dojo/ingest.py` | idempotency, file manifests, checksums, atomic loads |
| Stage | `dojo/staging.py` | data contracts, quarantine, schema drift, dedupe, out-of-order upserts |
| Dimensions | `dojo/dimensions.py` | SCD type 1 vs type 2, ordering, valid_from/valid_to |
| Facts | `dojo/facts.py` | grain, incremental loads, watermarks, lookback, late-arriving dimensions |
| Marts | `dojo/marts.py` | partition overwrite, dirty-partition tracking |
| Quality | `dojo/quality.py` | volume, completeness, reconciliation, integrity, severity levels |
| Orchestrate | `dojo/orchestrator.py` | DAGs, logical dates, retries, backoff, backfills |
| Faults | `dojo/chaos.py` | `DOJO_FAIL=task:n` flaky tasks, `DOJO_CRASH_AT=task` mid-write crashes |

## Knobs

```bash
python -m dojo generate --late-rate 0.2 --dup-rate 0.1 --bad-rate 0.08 --drift-day 10 \
                        --outage-day 15 --parts 50 --orders-per-day 5000
DOJO_LOOKBACK_DAYS=0 python -m dojo backfill 2026-01-01 2026-01-30
DOJO_FAIL=fct_orders:2 python -m dojo run 2026-01-05
DOJO_CRASH_AT=stage_orders python -m dojo run 2026-01-05
python -m dojo reset                             # wipe the warehouse, keep landing files
```

On Windows PowerShell set variables with `$env:DOJO_LOOKBACK_DAYS=0` (and
`Remove-Item Env:DOJO_LOOKBACK_DAYS` to clear); in cmd.exe use `set DOJO_LOOKBACK_DAYS=0`.

## Learn

- **`docs/LABS.md`**: the learning guide, 12 labs plus a troubleshooting playbook and design questions.
- **`CLAUDE.md`**: project rules and context for Claude Code. With Claude Code you can run
  `/lab 5` to be coached through a lab, or `/verify` after you change something.
- Keep your own notes in `JOURNAL.md`.
