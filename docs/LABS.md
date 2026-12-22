# Learn core data engineering with de-dojo

Dec 22, 2026 · @Anand

de-dojo is a small but complete batch pipeline you can run on a locked-down office PC: it needs only Python 3.9+, and SQLite comes with it. Its 12 labs each break one thing on purpose, so you see the problem, find the cause and learn the fix that every data team uses.

## How to use this guide

Do one lab at a time, in order, and follow the same six steps every time. Each lab takes 30 to 90 minutes.

1. **Predict.** Before running anything, write down what you think will happen.
2. **Break.** Run the experiment exactly as written.
3. **Observe.** Look at row counts, `python -m dojo status`, and the tables, not just the error message.
4. **Explain.** Say why it happened in two sentences. If you can’t, you haven’t found the cause yet.
5. **Fix.** Undo the break or apply the fix, then prove it with a query or a test.
6. **Reflect.** Answer the lab’s design question. This is the part interviews ask about.

Every lab starts from a clean warehouse, so earlier experiments can’t confuse you:

```bash
python -m dojo reset
```

If a lab asks you to edit code, use `git diff` to see your change and `git checkout -- .` to undo it afterwards.

### Keep a learning journal

Create `JOURNAL.md` in the repo. For every lab, write:

- **Prediction:** what I expected
- **What happened:** the numbers and messages I saw
- **Why:** the root cause in my own words
- **Fix and proof:** the change, and the query or test that shows it works
- **Design answer:** my answer to the lab’s question, and when I would choose differently

Twelve entries like this are 12 interview stories: each one is a real failure you caused, diagnosed and fixed.

## Setup and first run

Unzip de-dojo, open a terminal in its folder, and run four commands. Nothing gets installed. On Windows, use `py` instead of `python` if `python` isn’t found.

```bash
python --version                                 # needs 3.9 or newer
python -m unittest                               # 15 tests, should say OK
python -m dojo generate                          # 30 days of messy source files in data/landing
python -m dojo backfill 2026-01-01 2026-01-30    # runs the pipeline day by day, ~3 seconds
```

Check your run with `python -m dojo tables`. You should see **14,950** rows in `fct_orders`, **20,320** in `raw_orders` and **151** in `ops_quarantine`. Those three numbers already tell a story: 20,320 events arrived, 151 were broken, and they collapsed into 14,950 real orders. Every lab is about where the difference goes.

### A tour of the warehouse

Open the folder `data/landing` and look at a few files before you look at any code. Then read the tables in this order:

| Layer | Tables | What it holds | Question to ask it |
| --- | --- | --- | --- |
| Landing | files in `data/landing` | exactly what the source sent | What did they actually send us? |
| Raw | `raw_orders`, `raw_customers` | every line, untouched, with file name and line number | Can I replay history? |
| Staging | `stg_orders` | one clean row per order, latest version | What is true right now? |
| Dimensions | `dim_customer`, `dim_product` | who and what, with history for customers | Who was this customer *at the time*? |
| Facts | `fct_orders` | one row per order, money in USD | What happened, and how much? |
| Marts | `mart_daily_revenue` | answers to one business question | How did we do each day? |
| Ops | `ops_file_manifest`, `ops_quarantine`, `ops_schema_drift`, `ops_watermark`, `ops_dirty_partitions`, `ops_run_log`, `ops_dq_results` | the pipeline’s memory | What ran, what failed, what was rejected? |

Three commands you will use in every lab:

```bash
python -m dojo status                                   # recent task runs + failed or warned checks
python -m dojo sql "SELECT * FROM ops_quarantine LIMIT 5"
python -m dojo sql "SELECT reason, COUNT(*) FROM ops_quarantine GROUP BY reason"
```

Final warm-up: read `dojo/orchestrator.py` from top to bottom. It is 120 lines and shows the order everything runs in. Then answer in your journal: which tasks could run at the same time, and which must wait?

## Part 1: Getting data in

The first job of any pipeline is to load each piece of data exactly once, reject what is broken without losing it, and notice when the source changes shape.

### Lab 1: Idempotency, or “what if it runs twice?”

**Concept.** A job is idempotent when running it twice gives the same result as running it once. Pipelines get re-run all the time: after a crash, a fix, or a mistake. If a re-run doubles your revenue, nobody can trust the numbers.

**Experiment.**

```bash
python -m dojo reset
python -m dojo backfill 2026-01-01 2026-01-05
python -m dojo sql "SELECT COUNT(*) FROM raw_orders"     # 3196
python -m dojo run 2026-01-05                            # run day 5 again
python -m dojo sql "SELECT COUNT(*) FROM raw_orders"     # still 3196
```

Now remove the first safety net and run again:

```bash
python -m dojo sql "DELETE FROM ops_file_manifest WHERE file_path LIKE 'orders/date=2026-01-05%'"
python -m dojo run 2026-01-05
```

Finally, change a file that was already loaded:

```bash
python -m dojo reset
python -m dojo backfill 2026-01-01 2026-01-02
# open data/landing/orders/date=2026-01-02/part-000.jsonl, add one line: {"order_id": "O9999999"}
python -m dojo run 2026-01-02
```

**What you’ll see.** The second run loads 0 lines. With the manifest row deleted, `ingest_orders` fails with `UNIQUE constraint failed: raw_orders.file_path, raw_orders.line_no`. The edited file fails with `ChangedFileError`.

**Why.** There are two safety nets. `ops_file_manifest` remembers every file and its SHA-256 checksum, so known files are skipped. The primary key `(file_path, line_no)` on `raw_orders` refuses a line that is already there. A changed checksum means the source rewrote history, and the code stops instead of guessing.

**Read the code:** `_already_loaded` in `dojo/ingest.py`.

**Design question.** A vendor re-sends yesterday’s file with 3 corrected rows. What should happen: reload all of it, load only the changes, or reject it? Who should decide, and how does your pipeline find out?

### Lab 2: Bad records and data contracts

**Concept.** A data contract is the list of rules a record must meet: required fields, types, allowed values. You have three choices for a record that breaks it: **fail** the whole load, **drop** the record, or **quarantine** it (set it aside with a reason). Dropping is almost never right, because nobody ever finds out.

**Experiment.**

```bash
python -m dojo sql "SELECT reason, COUNT(*) FROM ops_quarantine GROUP BY reason"
python -m dojo generate --bad-rate 0.08          # 8% broken records instead of 1%
python -m dojo reset
python -m dojo backfill 2026-01-01 2026-01-30
```

**What you’ll see.** Day 1 fails: `[FAIL] quarantine_rate: 7.9% (41/521) limit 5%`, and the backfill stops. Five reasons appear in roughly equal numbers: negative quantity, malformed JSON, missing `order_id`, bad timestamp, unknown product.

**Why.** Quarantine keeps one bad record from blocking good ones, but a high rate means the source itself is broken. The 5% limit turns “a few bad rows” into “stop and look”.

**Fix.** If the business accepts more bad data, raise the limit for this run (PowerShell: `$env:DOJO_MAX_QUARANTINE_RATE="0.10"`; macOS or Linux: `DOJO_MAX_QUARANTINE_RATE=0.10 python -m dojo backfill ...`). Then run `python -m dojo generate` to restore the default data.

**Read the code:** `validate()` in `dojo/staging.py`.

**Design question.** Which is worse for a finance team: a dashboard that is one day late, or one that is on time but 8% short? Write down who should own the 5% number.

### Lab 3: Schema drift

**Concept.** Sources change shape without telling you: a field gets renamed, a new one appears, a type changes. Good pipelines absorb changes they understand and flag the ones they don’t.

**Experiment A: a rename you didn’t handle.** From day 20, the source renames `amount` to `total_amount` and adds `currency`. In `dojo/staging.py`, change the line `RENAMES = {"total_amount": "amount"}` to `RENAMES = {}`. Then:

```bash
python -m dojo reset
python -m dojo backfill 2026-01-01 2026-01-30
```

You’ll see day 20 fail with `quarantine_rate: 71.3%`, and almost every quarantined row says `missing amount`. Undo the edit with `git checkout -- dojo/staging.py`.

**Experiment B: a field you’ve never seen.** Save this as `add_field.py` in the repo folder and run it after `python -m dojo generate`:

```python
# Adds a new field the pipeline has never seen to every order in one day's file.
import json, pathlib
f = pathlib.Path("data/landing/orders/date=2026-01-03/part-000.jsonl")
out = []
for line in f.read_text(encoding="utf-8").splitlines():
    try:
        rec = json.loads(line)
        rec["coupon_code"] = "NEWYEAR10"
        out.append(json.dumps(rec))
    except json.JSONDecodeError:
        out.append(line)          # leave broken lines broken
f.write_text("\n".join(out) + "\n", encoding="utf-8")
print("added coupon_code to", f)
```

```bash
python -m dojo reset
python -m dojo backfill 2026-01-01 2026-01-05
python -m dojo sql "SELECT * FROM ops_schema_drift"
```

Day 3 passes with `[WARN] no_new_fields: 1 coupon_code`, and `ops_schema_drift` records where it first appeared.

**Why.** A rename breaks a required field, so it’s an error. A new field breaks nothing yet, so it’s a warning: the pipeline keeps going, and a person decides whether `coupon_code` matters.

**Design question.** Data with a currency field is mixed with older data that has none. What does a missing currency mean: USD, unknown, or an error? Find where de-dojo answers this, and decide whether you agree.

## Part 2: Getting it right over time

Data doesn’t arrive in order, once, on time. These labs are about events that come twice, come late, come backwards, and describe things that change.

### Lab 4: Duplicates and out-of-order updates

**Concept.** Orders change: placed, then shipped, then maybe returned. Each change arrives as an event, sometimes twice, sometimes in the wrong order. The current state must always come from the **newest** event, not the **last one to arrive**.

**Explore first.**

```bash
python -m dojo reset
python -m dojo backfill 2026-01-01 2026-01-30
python -m dojo sql "SELECT events, COUNT(*) AS orders FROM (SELECT order_id, COUNT(*) events FROM stg_order_events GROUP BY order_id) GROUP BY events"
python -m dojo sql "SELECT COUNT(*) FROM stg_order_events p JOIN stg_order_events u ON u.order_id = p.order_id WHERE p.status = 'placed' AND u.status <> 'placed' AND p.arrival_date > u.arrival_date"
```

Most orders have 1 event, about 3,500 have 2, and some have 3 or 4. In **27** cases an update (shipped, cancelled) arrived *before* the order it updates.

**Break it.** In `dojo/staging.py`, delete the line that starts `WHERE excluded.updated_at > stg_orders.updated_at`. Reset and backfill again. Then ask: is any order’s state older than its newest event?

```bash
python -m dojo sql "SELECT COUNT(*) FROM stg_orders s WHERE s.updated_at < (SELECT MAX(updated_at) FROM stg_order_events e WHERE e.order_id = s.order_id)"
```

**What you’ll see.** The backfill **passes every check**, yet **13** orders went backwards, for example an order that says `placed` when its newest event says `cancelled`. Revenue is now wrong and nothing alerted you.

**Why.** Without the guard, the last event to *arrive* wins. Your checks compare `fct_orders` to `stg_orders`, and both are equally wrong, so they agree.

**Fix.** Restore the line (`git checkout -- dojo/staging.py`). Then add the query above to `dojo/quality.py` as a new `error` check named `state_not_behind_events`, and prove it fails when the guard is missing.

**Design question.** What if two events have the same `updated_at`? Which should win, and what would you ask the source team to add so you never have to guess?

### Lab 5: Late data, watermarks and lookback

**Concept.** **Event time** is when something happened. **Arrival time** is when you got it. The fact table loads incrementally: it remembers a **watermark** (the newest `updated_at` it has processed) and next time takes only newer rows. Events that arrive after the watermark has passed them are silently skipped, unless you re-check a **lookback** window.

**Explore.**

```bash
python -m dojo sql "SELECT CAST(julianday(arrival_date) - julianday(substr(updated_at,1,10)) AS INT) AS days_late, COUNT(*) FROM stg_order_events GROUP BY 1"
python -m dojo sql "SELECT * FROM ops_watermark"
```

About 97% of events arrive the same day; a few hundred arrive 1, 2 or 3 days late.

**Break it.** Turn the lookback off (PowerShell: `$env:DOJO_LOOKBACK_DAYS="0"`; macOS or Linux: prefix the command with `DOJO_LOOKBACK_DAYS=0`):

```bash
python -m dojo reset
python -m dojo backfill 2026-01-01 2026-01-30
```

**What you’ll see.** Day 2 fails: `fct_complete_vs_stg: 6 of 960 missing`. Now make data later and the lookback shorter: `python -m dojo generate --late-rate 0.3`, set the lookback to 1, reset and backfill. Day 3 fails with 18 missing. With the default lookback of 3 days, it passes.

**Why.** The watermark moved past those events before they arrived. Only the completeness check (every staged order must be in the fact table) caught it.

**Fix.** Clear the variable (PowerShell: `Remove-Item Env:DOJO_LOOKBACK_DAYS`) and run `python -m dojo generate` to restore normal data.

**Design question.** A lookback costs work on every run. How would you choose its size from the `days_late` query? What do you do with an event that arrives 30 days late?

### Lab 6: Slowly changing dimensions (SCD type 2)

**Concept.** Customers move and change tier. **SCD type 1** overwrites the old value: simple, but history is lost. **SCD type 2** closes the old row and opens a new one, each with `valid_from` and `valid_to`, so a fact can point at the version that was true when it happened.

**Explore.**

```bash
python -m dojo reset
python -m dojo backfill 2026-01-01 2026-01-30
python -m dojo sql "SELECT customer_sk, customer_id, city, tier, valid_from, valid_to, is_current FROM dim_customer WHERE customer_id = 'C00076' ORDER BY valid_from"
python -m dojo sql "SELECT d.city, ROUND(SUM(f.amount_usd)) AS revenue FROM fct_orders f JOIN dim_customer d USING (customer_sk) GROUP BY 1 ORDER BY 2 DESC LIMIT 3"
python -m dojo sql "SELECT c.city, ROUND(SUM(f.amount_usd)) AS revenue FROM fct_orders f JOIN dim_customer c ON c.customer_id = f.customer_id AND c.is_current = 1 GROUP BY 1 ORDER BY 2 DESC LIMIT 3"
```

Customer C00076 has 4 versions (bronze, gold, silver, bronze). The two revenue queries disagree: by city **at the time of the order**, Denver is first; by each customer’s **current** city, Austin is first. Both are correct answers to different questions.

**Break it.** SCD2 must apply snapshots in order. In `dojo/dimensions.py`, change `if last is not None and day <= last:` to `if False:`, then replay an old day:

```bash
python -m dojo run 2026-01-03
```

**What you’ll see.** `dim_customer` applies 62 “changes”, and `[FAIL] scd2_no_overlaps: 66 overlaps`. The old snapshot made customers change *back*, and their new versions now overlap later ones.

**Fix.** `git checkout -- dojo/dimensions.py`, then reset and backfill.

**Design question.** The marketing team asks for “revenue by city”. Which of the two queries do you give them, and what question do you ask back?

### Lab 7: Late-arriving dimensions

**Concept.** A new customer can sign up and order on the same day, but the customer file is a snapshot taken at the start of the day. The order arrives before its customer exists. de-dojo gives such orders `customer_sk = -1` (the **unknown member**) and fixes them on a later run.

**Explore.**

```bash
python -m dojo sql "SELECT order_date, SUM(customer_sk = -1) AS unknown FROM fct_orders WHERE order_date >= '2026-01-27' GROUP BY 1"
```

Only the last day has unknowns (24). Every earlier day was fixed by the next day’s run: watch for `resolved 24 late-arriving customers` in the backfill output.

**Break it.** In `dojo/dimensions.py`, the first version of a customer is valid from their `signup_date`. Change the second `s["signup_date"]` in the `INSERT` for new customers to `day`, so it’s valid only from the snapshot date. Reset and backfill.

**What you’ll see.** Day 5 fails: `unknown_customer_older_than_3d: 17 rows`. Those orders happened before their customer’s first version began, so they can never be matched.

**Fix.** `git checkout -- dojo/dimensions.py`.

**Design question.** Three options exist for an order whose customer is unknown: load it with an unknown member (de-dojo), hold it back until the customer arrives, or create a placeholder customer from the order. What does each cost the finance team, and when would you choose each?

## Part 3: Running it

A pipeline that is correct once is easy. One that stays correct through crashes, retries, re-runs and backfills is the actual job.

### Lab 8: Crashes and atomicity

**Concept.** A step is **atomic** when it either finishes completely or leaves no trace. Without that, a crash halfway through leaves half a day of data that other jobs, and people, will read as if it were complete.

**Experiment.** Simulate a crash halfway through staging (PowerShell: `$env:DOJO_CRASH_AT="stage_orders"`; macOS or Linux: prefix with `DOJO_CRASH_AT=stage_orders`):

```bash
python -m dojo reset
python -m dojo backfill 2026-01-01 2026-01-04
python -m dojo run 2026-01-05                  # with DOJO_CRASH_AT set
python -m dojo sql "SELECT COUNT(*) FROM stg_orders WHERE last_run_id LIKE '2026-01-05%'"
```

**What you’ll see.** `injected crash in stage_orders after 331 of 663 writes`, and **0** rows from that run in `stg_orders`.

**Break it.** In `dojo/staging.py`, inside `stage_orders`, change `with transaction(con):` to `if True:`. Run day 5 again with the crash set.

**What you’ll see now.** **331** rows from the failed run are in `stg_orders`, and **253** staged orders are missing from `fct_orders`. Anyone querying right now sees a half-loaded day that looks normal.

**Why.** `dojo/db.py` opens SQLite in autocommit mode. `transaction()` wraps a block in `BEGIN`/`COMMIT` and rolls back on any error. Without it, every write commits on its own.

**Fix.** `git checkout -- dojo/staging.py`, clear the variable, run day 5 again. It succeeds and the numbers are whole again, because staging is also idempotent: atomicity limits the damage, idempotency lets you repair it.

**Design question.** Some systems can’t wrap a whole step in one transaction (many files on cloud storage, for example). How else can you make a load all-or-nothing? Hint: write to a new place, then switch readers over in one step.

### Lab 9: Retries, backfills and logical dates

**Concept.** Every run has a **logical date**: “process the data for 5 January”, not “process whatever is new”. That’s what makes re-running a day or **backfilling** a range possible. **Retries** handle temporary failures; they can’t fix permanent ones.

**Experiment A: a flaky task.** With `DOJO_FAIL` set to `fct_orders:2`, run one day. It fails twice and succeeds on attempt 3. Set it to `fct_orders:5`, then:

```bash
python -m dojo reset
python -m dojo backfill 2026-01-01 2026-01-03
python -m dojo status
```

`fct_orders` fails 3 times, `mart_daily_revenue` and `dq_checks` show `upstream_failed`, and the backfill stops at 1 January so you can fix it and resume from there.

**Experiment B: retrying the unfixable.** Look back at Lab 1: the `UNIQUE constraint failed` error was retried 3 times, with waits in between, and could never succeed. Find `NON_RETRYABLE` in `dojo/orchestrator.py` and add `sqlite3.IntegrityError` (you’ll need `import sqlite3`). Prove it with Lab 1’s experiment.

**Experiment C: backfilling in the wrong order.** Clear `DOJO_FAIL`, then:

```bash
python -m dojo reset
python -m dojo run 2026-01-10
python -m dojo backfill 2026-01-01 2026-01-09
```

**What you’ll see.** `dim_customer` skips every old snapshot, and day 1 fails with `fct_complete_vs_stg: 457 of 1123 missing`.

**Why.** Two steps keep state that only moves forward: the SCD2 watermark and the fact table’s watermark. After day 10 ran, both were already past 1 January, so the older data looked “already processed”.

**Design question.** Which de-dojo steps would give the same result whatever order days run in, and which wouldn’t? How would you redesign `fct_orders` to use the logical date instead of a stored watermark, and what would you lose?

### Lab 10: Partition overwrite and dirty partitions

**Concept.** Rebuilding a whole table every run is simple but slow. Rebuilding only today’s partition is fast but wrong when old data changes. de-dojo records which `order_date` partitions changed in `ops_dirty_partitions`, then deletes and rebuilds exactly those.

**Explore.** Run the full backfill and watch `ok mart_daily_revenue: N`. By day 30, a single run rebuilds about 30 dates.

**Break it.** In `dojo/marts.py`, replace the two lines `if not dates:` and `return 0` with one line: `dates = [day]`. Now only the run’s own date is rebuilt. Reset and backfill.

**What you’ll see.** Day 2 fails: `mart_reconciles_to_fct: diff $2314.87`.

**Why.** On day 2, orders from day 1 got cancelled or shipped. Their partition (1 January) changed, but only 2 January was rebuilt. A new day’s data touches old partitions all the time.

**Fix.** `git checkout -- dojo/marts.py`. Notice also that the dirty list is cleared in the same transaction as the rebuild: if the mart fails, the list survives for the next run.

**Design question.** Why does a day-30 run touch almost every date? Write a query against `stg_order_events` that shows how far back status changes reach, and decide whether “30 days of history” is enough to keep rebuilding.

## Part 4: Trust and speed

Data people use has to be checked, and it has to be fast enough to query. These two labs cover both.

### Lab 11: Data quality and alerting

**Concept.** Checks fall into a few families: **volume** (did the normal amount arrive?), **completeness** (did everything flow through?), **validity** (are values sensible?), **integrity** (do keys match?), and **reconciliation** (do totals agree across layers?). Each check needs a **severity**: an `error` stops the pipeline, a `warn` asks a person to look.

**Experiment A: the silent outage.**

```bash
python -m dojo generate --outage-day 15       # day 15 gets ~5% of normal volume
python -m dojo reset
python -m dojo backfill 2026-01-01 2026-01-30
```

**What you’ll see.** Every day succeeds. Day 15 shows only `[WARN] volume_vs_7day_avg: 60 vs avg 683`. The day 15 dashboard is 91% short, and the pipeline calls it a success.

**Experiment B: alert fatigue.** Run `python -m dojo generate`, then backfill with `DOJO_MAX_UNKNOWN_CUSTOMER_RATE` set to `0.02`. You get **30 warnings in 30 days**. After a week of that, nobody reads warnings, including the one that matters.

**Explore.** Every check result is kept:

```bash
python -m dojo sql "SELECT logical_date, check_name, observed FROM ops_dq_results WHERE passed = 0"
```

**Your turn.** Read `dojo/quality.py`, then:

1. Decide whether `volume_vs_7day_avg` should be an `error`. What breaks if Christmas Day really has low volume?
2. Add the `state_not_behind_events` check from Lab 4, if you haven’t yet.
3. Add a check that `net_usd` is never greater than `gross_usd` in `mart_daily_revenue`.

**Design question.** Who gets woken up for each check, and what are they supposed to do? A check with no owner and no action is noise.

### Lab 12: Query plans, indexes and scale

**Concept.** A database answers a query either by **scanning** every row or by **searching** an index. `EXPLAIN QUERY PLAN` tells you which. Indexes speed up reads, slow down writes and use disk. Data stored as raw JSON can’t be indexed by its fields, which is one reason pipelines parse data into typed tables.

**Experiment A: 10x the data.**

```bash
python -m dojo generate --orders-per-day 5000
python -m dojo reset
python -m dojo backfill 2026-01-01 2026-01-30     # ~30 s, ~150,000 orders, ~165 MB
```

**Experiment B: scan versus search.**

```bash
python -m dojo explain "SELECT COUNT(*) FROM fct_orders WHERE customer_id = 'C00042'"
python -m dojo sql "SELECT COUNT(*) FROM fct_orders WHERE customer_id = 'C00042'"
python -m dojo sql "CREATE INDEX ix_fct_orders_customer ON fct_orders (customer_id)"
python -m dojo explain "SELECT COUNT(*) FROM fct_orders WHERE customer_id = 'C00042'"
python -m dojo sql "SELECT COUNT(*) FROM fct_orders WHERE customer_id = 'C00042'"
```

The plan changes from `SCAN fct_orders` to `SEARCH fct_orders USING INDEX`, and the time drops from about 9 ms to about 1 ms. Now try `WHERE lower(customer_id) = 'c00042'`: the plan goes back to a scan, because a function on the column hides it from the index.

**Experiment C: parsed versus raw.**

```bash
python -m dojo sql "SELECT COUNT(*) FROM raw_orders WHERE json_valid(payload) AND json_extract(payload,'$.order_id') = 'O0000871'"
python -m dojo sql "SELECT COUNT(*) FROM stg_order_events WHERE order_id = 'O0000871'"
```

Same answer: about 200 ms against 0.1 ms. While building this guide, a join written against the raw JSON took **280 seconds**; the same join on `stg_order_events` took 13 ms.

**Experiment D: small files.** `python -m dojo generate --parts 50` writes 50 files a day instead of 1. Reset and backfill: about 3.6 s instead of 2.9 s here. On a laptop that’s small. On cloud storage, where every file means a network request, thousands of tiny files are a classic cause of slow jobs.

**Design question.** Which columns in `fct_orders` deserve an index, judging by the queries in this guide? What would you check before adding one to a table that receives millions of writes a day?

When you’re done, run `python -m dojo generate` and `python -m dojo reset` to go back to normal size.

## Troubleshooting playbook

When numbers look wrong, find which layer they went wrong in, from the source forward: landing, raw, staging, facts, marts. The first layer where the count or total is off is where the bug lives.

| Symptom | Likely cause | How to check in de-dojo | Usual fix | Lab |
| --- | --- | --- | --- | --- |
| Totals doubled after a re-run | job isn’t idempotent (append instead of upsert, no file tracking) | compare `COUNT(*)` with `COUNT(DISTINCT key)` in each layer | natural key + upsert; file manifest | 1 |
| Load fails on a file that worked yesterday | source rewrote a file | `ChangedFileError`; compare checksums in `ops_file_manifest` | agree a correction process with the source | 1 |
| Sudden spike of rejected rows | source changed format or broke | `SELECT reason, COUNT(*) FROM ops_quarantine GROUP BY 1` | handle the change in the contract, or push back on the source | 2, 3 |
| A column is suddenly all NULL or zero | field renamed upstream | `ops_schema_drift`; inspect a raw line | map old name to new; add a check | 3 |
| Status or value went “backwards” | last-arrived event wins instead of newest | compare state with newest event per key | upsert only when `updated_at` is newer | 4 |
| Some recent records never show up | watermark passed them before they arrived | lag histogram (event vs arrival time); completeness check | lookback window sized from the lag | 5 |
| Historical report changed after customers moved | SCD1 where SCD2 was needed, or joined on current row | join on surrogate key vs on `is_current` | SCD2 + point-in-time join | 6 |
| Overlapping or duplicate dimension versions | snapshots applied out of order or twice | `scd2_no_overlaps`, `scd2_one_current_row` | process in order; guard with a watermark | 6, 9 |
| Facts with unknown or missing customers | dimension arrives after the fact | `customer_sk = -1` counts by date | unknown member + re-resolve later | 7 |
| Half a day of data visible after a failure | non-atomic writes | rows from a failed `run_id` | transactions, or write-then-swap | 8 |
| Same error repeated on every retry | permanent error treated as temporary | `ops_run_log` attempts and error text | don’t retry deterministic errors | 9 |
| Backfill “succeeds” but old days are empty | stateful step already past those dates | watermarks in `ops_watermark` | backfill in order, or rebuild state from scratch | 9 |
| Mart disagrees with fact table | only today’s partition rebuilt | `mart_reconciles_to_fct` | track and rebuild every changed partition | 10 |
| Pipeline green, dashboard obviously short | only a warning fired | `ops_dq_results` warnings for that day | raise severity, add an owner and an action | 11 |
| Query fine last month, slow now | full scan grew with the data | `python -m dojo explain` | index, partition, or stop wrapping columns in functions | 12 |

Three habits that solve most problems:

1. **Reproduce on a small, known input** before reading code. The `small 8-day test data in tests/test_pipeline.py` is how teams do this.
2. **Count at every layer.** Rows in, rows quarantined, rows deduplicated, rows out. Every difference needs a reason.
3. **Change one thing at a time,** then re-run. Two changes at once can hide each other.

## Design thinking: questions before you build

Before writing a pipeline, answer these on paper. Every one maps to a lab, so after the 12 labs you’ll know why each matters.

**About the source**

1. How does data arrive: files, an API, a database, a stream? How often?
2. Can the same record arrive twice? (Assume yes.) What is its unique key? (Lab 1, 4)
3. Can records arrive late or out of order? How late, at most? (Lab 5)
4. Do records change after they’re created? Do I get the whole new version, or only what changed? (Lab 4)
5. Who tells me when the format changes, and how? (Lab 3)

**About the output**

6. Who uses this, for what decision, and how fresh must it be?
7. What is the **grain**: what does one row in each table mean? Write it as a sentence, for example “one row per order, latest state”.
8. Do people need history (“as it was”) or only the current state (“as it is”)? (Lab 6)
9. Which is worse for them: late data or incomplete data? (Lab 2, 11)

**About running it**

10. What happens if a step runs twice? Halfway? (Lab 1, 8)
11. How do I reprocess one bad day without touching the others? (Lab 9, 10)
12. Which steps keep state, and what happens if they run out of order? (Lab 9)
13. How will I know it’s wrong before a user tells me? Who gets told, and what do they do? (Lab 11)
14. How big will this be in a year, and which query gets slow first? (Lab 12)

### A one-page design template

Copy this into `designs/<pipeline-name>.md` whenever you plan something new:

```markdown
# <Pipeline name>
Purpose: <decision it supports>          Users: <who>        Freshness: <e.g. by 7am daily>
Sources: <system, format, frequency, unique key, late/duplicate behaviour>
Tables: <name - grain - key - load type (full / incremental / SCD2)>
Idempotency: <how a re-run is safe>
Late data: <lookback / watermark / reprocess policy>
Quality checks: <check - severity - owner - action>
Failure + backfill: <retries, what isn't retried, how to rerun a day>
Open questions: <what you still need to find out>
```

Practise it by writing one for de-dojo itself, then compare your answers with the code.

## Where to go next

After the 12 labs, build something new on top of de-dojo. Each capstone below still runs on an office PC. Do them with Claude Code: the repo’s `CLAUDE.md` tells it how the project works, the rules it must keep, and to coach you rather than just write the answer.

| Capstone | What you’ll build | What it teaches |
| --- | --- | --- |
| Refunds | a new `refunds` source with partial refunds, joined into `net_usd` | adding a source end to end, many-to-one facts |
| Logical-date facts | rewrite `fct_orders` to use the run’s date window instead of a stored watermark | stateless vs stateful loads, safe backfills (Lab 9) |
| Customer lifetime value | a weekly mart of revenue per customer, by tier at the time | snapshot facts, SCD2 point-in-time joins |
| Data contract file | move the rules in `staging.py` into a `contracts/orders.json` the code reads | contracts as config, versioning schemas |
| Micro-batches | run ingestion every few minutes on partial files instead of daily | streaming ideas: late events, out-of-order, exactly-once |
| Your own data | swap the generator for a public dataset you care about | applying the patterns to real mess |

### When you have a machine with admin rights

The same patterns appear in the big tools. Moving to them will feel familiar:

- **DuckDB + Parquet** (one `pip install`): columnar files and partition pruning, the next step after SQLite.
- **dbt**: SQL models with tests, essentially your `facts.py` and `quality.py` as a framework.
- **Airflow or Dagster**: a production version of `orchestrator.py`.
- **Spark + Iceberg**: the same lab ideas at cluster scale. Your Mini-Veritas project is built on these, so it’s the natural next step at home.

### Reading

- *Designing Data-Intensive Applications*, Martin Kleppmann: why idempotency, ordering and consistency are hard. Chapters 10 and 11 match Parts 2 and 3.
- *Fundamentals of Data Engineering*, Joe Reis and Matt Housley: the whole lifecycle and how teams work.
- *The Data Warehouse Toolkit*, Ralph Kimball and Margy Ross: dimensional modelling, grain and SCDs, the source of Labs 6 and 7.
