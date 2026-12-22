# CLAUDE.md

Guidance for Claude Code when working in this repository.

## What this project is

de-dojo is a **learning project**: a small but complete daily batch pipeline (online-shop
orders, customers, products) built to teach core data engineering by breaking and fixing it.
The owner is learning. The 12 labs are in `docs/LABS.md`; their notes go in `JOURNAL.md`.

## Hard constraints (the reason this project exists)

- **Python standard library only.** No pip packages, no Docker, no Java, no database server.
  It must run on a locked-down office Windows PC without admin rights. Never add a dependency,
  even for tests (use `unittest`, not pytest). If something truly needs a package, say so and
  stop; don't add it.
- **Python 3.9 compatible.** Any module with type hints starts with `from __future__ import annotations`.
  No `match`, no `X | Y` outside annotations (use tuples in `isinstance`), no 3.10+ stdlib APIs.
- **SQLite from Python's `sqlite3` module.** Assume SQLite >= 3.31: UPSERT, window functions,
  `json_extract` are fine; `RETURNING`, `STRICT` tables and `UPDATE ... FROM` are not.
- **Cross-platform.** Use `pathlib`, `encoding="utf-8"` on every file open, `newline=""` for CSV.
  In docs, give Windows PowerShell and macOS/Linux variants for environment variables.

## Commands

```bash
python -m unittest -v                              # all tests (about 4 s)
python -m dojo generate                            # write 30 days of source files to data/landing
python -m dojo backfill 2026-01-01 2026-01-30      # full pipeline, ~3 s; must end with all SUCCESS
python -m dojo run 2026-01-05                      # one logical date
python -m dojo status | tables | reset
python -m dojo sql "SELECT ..." | explain "SELECT ..."
```

`DOJO_HOME` sets the data folder (default `./data`, git-ignored). Fault injection:
`DOJO_FAIL=task:n`, `DOJO_CRASH_AT=task`. Tunables are in `dojo/config.py`.

After any change to `dojo/`, run the tests **and** a fresh `reset` + `generate` + full backfill;
reference numbers with default knobs: `fct_orders` 14,950, `raw_orders` 20,320,
`ops_quarantine` 151, every day SUCCESS. If these numbers change, the labs in `docs/LABS.md`
that quote them must be updated in the same change.

## Architecture

```
landing files -> raw_* -> stg_orders / stg_order_events -> dim_customer (SCD2), dim_product (SCD1)
              -> fct_orders -> mart_daily_revenue                  ops_*: pipeline metadata
```

| Module | Responsibility |
|---|---|
| `dojo/generate.py` | deterministic messy source data; every mess is a `Knobs` field |
| `dojo/db.py` | schema (all DDL lives here), `connect()`, `transaction()` |
| `dojo/ingest.py` | files -> raw tables, file manifest with SHA-256 |
| `dojo/staging.py` | contract validation, quarantine, drift, newest-wins upsert |
| `dojo/dimensions.py` | SCD2 `dim_customer`, forward-only |
| `dojo/facts.py` | incremental `fct_orders` (watermark + lookback), late-arriving customers |
| `dojo/marts.py` | partition rebuild driven by `ops_dirty_partitions` |
| `dojo/quality.py` | checks; `error` fails the run, `warn` records it |
| `dojo/orchestrator.py` | `DAG` list, topological order, retries, `NON_RETRYABLE`, backfill |
| `dojo/chaos.py` | fault injection for labs |
| `dojo/cli.py` | `python -m dojo ...` |

Tasks have the signature `fn(con, day: str, run_id: str) -> int` (rows affected) and are
registered in `orchestrator.DAG` with their upstream tasks.

## Invariants: never break these in committed code

1. **Idempotent.** Running any day twice changes nothing. Raw loads are guarded by
   `ops_file_manifest` and primary keys; later layers use upserts or delete-and-rebuild.
2. **Atomic.** Every task's writes happen inside one `with transaction(con):` block
   (ingestion: one per file). A failed task leaves no partial rows.
3. **Newest wins.** Order state only changes when the incoming `updated_at` is newer.
4. **Nothing silently dropped.** Invalid records go to `ops_quarantine` with a reason;
   unknown fields go to `ops_schema_drift`.
5. **SCD2 moves forward only** (guarded by the `dim_customer` watermark); versions never overlap
   and each customer has exactly one current row.
6. **Every changed partition is rebuilt.** Anything that changes `fct_orders` rows records their
   `order_date` in `ops_dirty_partitions`.
7. **Deterministic.** Same knobs + seed = same files. Never use unseeded randomness or the
   wall clock in `generate.py`.
8. All DDL goes in `db.SCHEMA` with `IF NOT EXISTS` (note: `connect()` re-applies it, so a
   dropped schema index comes back on the next command).

## How to extend

- **New table:** DDL in `db.SCHEMA` with the right prefix (`raw_`, `stg_`, `dim_`, `fct_`,
  `mart_`, `ops_`); declare its grain in a comment.
- **New task:** a module function with the task signature, chaos hook
  `chaos.maybe_fail("<name>")` first, writes in a transaction, then add it to `DAG`.
- **New check:** add to `run_checks()` in `quality.py`; choose `error` only if the data would
  mislead someone, and say in `details` what a person should do.
- **Every behaviour change gets a test** in `tests/test_pipeline.py` (`Env` gives a fresh
  8-day dataset per test). Prefer proving a failure is *caught* over proving the happy path.
- Keep code readable for a learner: short functions, a module docstring that explains the
  concept, comments that say *why*.

## Lab conventions

- Labs break code on purpose. Temporary lab edits are marked `# LAB` or `-- LAB`. Before any
  commit, run `git diff` and make sure no `LAB` edit or lab-only setting remains.
- `docs/LABS.md` is a copy of the learning guide. Numbers quoted there were measured with
  default knobs; keep them true.

## How to help the owner (important)

The goal is for the owner to **understand**, not just to have working code.

- When asked about a lab or a concept, **coach first**: ask what they predicted and what they
  observed, give a hint or a query to run, and let them find the cause. Give the full answer
  only if they ask for it or are stuck after a hint.
- When they ask for a feature or capstone, first ask them to fill the design template from
  `docs/LABS.md` (source, grain, idempotency, late data, checks); review it, then implement
  together in small steps, explaining each pattern by name.
- Explain errors by layer: which layer first went wrong, and how you know (row counts per layer).
- Never edit `JOURNAL.md` unless asked; it is the owner's.
- Keep explanations plain and concrete, with real numbers from their warehouse.
