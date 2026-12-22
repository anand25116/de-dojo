"""Fake-but-realistic source data for an online shop, written as daily files.

    landing/products/products.csv                      reference data
    landing/customers/date=YYYY-MM-DD/customers.csv    full snapshot taken at the START of each day
    landing/orders/date=YYYY-MM-DD/part-000.jsonl      order events that ARRIVED that day

Real sources are messy, so this one is too. Every problem is a knob:

    dup_rate     the same event delivered twice (at-least-once delivery)
    late_rate    events that arrive 1-3 days after they happened (event time != arrival time)
    bad_rate     broken records: bad JSON, missing ids, negative quantities, bad timestamps
    drift_day    from this day on, `amount` is renamed `total_amount` and `currency` appears
    outage_day   on this day only ~5% of the normal volume arrives
    parts        files per day (try 50 to feel the small-files problem)

Orders also change after they are placed (placed -> shipped / cancelled / returned), and new
customers can order on the day they sign up, before they appear in any customer snapshot.
Same seed, same data: deterministic, so your results are reproducible.
"""

from __future__ import annotations

import csv
import json
import random
import shutil
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path

from dojo import config

CITIES = ["Austin", "Seattle", "San Diego", "Boston", "Denver", "Chicago", "Miami", "Portland"]
TIERS = ["bronze", "silver", "gold"]
CATEGORIES = ["books", "games", "kitchen", "outdoor", "office"]
FIRST = ["ana", "ben", "chen", "dia", "eli", "fay", "gus", "hana", "ivan", "jo", "kai", "lena"]
LAST = ["smith", "patel", "garcia", "kim", "nguyen", "brown", "silva", "khan", "lopez", "wu"]


@dataclass
class Knobs:
    days: int = 30
    start: date = date(2026, 1, 1)
    orders_per_day: int = 500
    customers_at_start: int = 300
    new_customers_per_day: int = 6
    dup_rate: float = 0.02
    late_rate: float = 0.05
    bad_rate: float = 0.01
    drift_day: int | None = 20  # 1-based day number; None = never
    outage_day: int | None = None
    parts: int = 1
    seed: int = 42


def _ts(d: date, rnd: random.Random) -> datetime:
    return datetime(d.year, d.month, d.day) + timedelta(seconds=rnd.randint(0, 86399))


def generate(k: Knobs, out: Path | None = None) -> Path:
    out = out or config.landing()
    if out.exists():
        shutil.rmtree(out)
    rnd = random.Random(k.seed)

    # --- products (static reference data)
    products = {}
    for i in range(1, 41):
        products[f"P{i:03d}"] = {
            "product_id": f"P{i:03d}",
            "name": f"{rnd.choice(['Basic', 'Pro', 'Mini', 'Max'])} item {i}",
            "category": rnd.choice(CATEGORIES),
            "unit_price": round(rnd.uniform(3, 120), 2),
        }
    _write_csv(out / "products" / "products.csv", list(products.values()))

    # --- customers (evolving state)
    customers: dict[str, dict] = {}

    def new_customer(signup: date) -> dict:
        cid = f"C{len(customers) + 1:05d}"
        f, l_ = rnd.choice(FIRST), rnd.choice(LAST)
        c = {"customer_id": cid, "name": f"{f.title()} {l_.title()}",
             "email": f"{f}.{l_}{len(customers)}@example.com", "city": rnd.choice(CITIES),
             "tier": "bronze", "signup_date": signup.isoformat()}  # fmt: skip
        customers[cid] = c
        return c

    for _ in range(k.customers_at_start):
        new_customer(k.start - timedelta(days=rnd.randint(30, 900)))

    # --- orders
    orders: dict[str, dict] = {}  # current state of every order
    inbox: dict[date, list[str]] = {}  # arrival date -> serialized lines
    n_orders = 0

    def deliver(arrival: date, rec: dict | str) -> None:
        line = rec if isinstance(rec, str) else json.dumps(rec)
        inbox.setdefault(arrival, []).append(line)
        if rnd.random() < k.dup_rate:  # duplicate delivery, sometimes next day
            again = arrival + timedelta(days=rnd.choice([0, 0, 1]))
            inbox.setdefault(again, []).append(line)

    for day_no in range(1, k.days + 1):
        d = k.start + timedelta(days=day_no - 1)
        drift = k.drift_day is not None and day_no >= k.drift_day

        # snapshot taken at the start of the day: today's signups are not in it yet
        _write_csv(out / "customers" / f"date={d}" / "customers.csv",
                   sorted(customers.values(), key=lambda c: c["customer_id"]))  # fmt: skip

        # during the day: some customers move city or change tier, some new ones sign up
        for c in rnd.sample(list(customers.values()), k=max(1, len(customers) // 100)):
            if rnd.random() < 0.5:
                c["city"] = rnd.choice([x for x in CITIES if x != c["city"]])
            else:
                c["tier"] = rnd.choice([t for t in TIERS if t != c["tier"]])
        todays_new = [new_customer(d) for _ in range(k.new_customers_per_day)]

        volume = k.orders_per_day
        if k.outage_day == day_no:
            volume = max(1, volume // 20)

        for _ in range(volume):
            n_orders += 1
            if todays_new and rnd.random() < 0.03:
                cust = rnd.choice(todays_new)  # brand-new customer: not in today's snapshot
            else:
                cust = rnd.choice(list(customers.values()))
            prod = rnd.choice(list(products.values()))
            qty = rnd.randint(1, 4)
            ts = _ts(d, rnd)
            rec = {"order_id": f"O{n_orders:07d}", "customer_id": cust["customer_id"],
                   "product_id": prod["product_id"], "quantity": qty, "status": "placed",
                   "order_ts": ts.isoformat(timespec="seconds"),
                   "updated_at": ts.isoformat(timespec="seconds")}  # fmt: skip
            usd = round(qty * prod["unit_price"], 2)
            if drift:
                cur = rnd.choice(["USD", "USD", "EUR", "GBP"])
                rec["total_amount"] = round(usd / config.FX_TO_USD[cur], 2)
                rec["currency"] = cur
            else:
                rec["amount"] = usd
            orders[rec["order_id"]] = rec
            arrival = d + timedelta(days=rnd.randint(1, 3)) if rnd.random() < k.late_rate else d
            deliver(arrival, rec)

        # status changes to older orders (a change event carries the full new state)
        older = [o for o in orders.values() if o["status"] in ("placed", "shipped")
                 and o["order_ts"] < d.isoformat()]  # fmt: skip
        for o in rnd.sample(older, k=min(len(older), volume // 3)):
            nxt = {"placed": rnd.choice(["shipped", "shipped", "cancelled"]),
                   "shipped": "returned"}[o["status"]]  # fmt: skip
            o["status"] = nxt
            o["updated_at"] = _ts(d, rnd).isoformat(timespec="seconds")
            deliver(d, dict(o))

        # broken records
        for _ in range(int(volume * k.bad_rate)):
            deliver(d, _bad_record(rnd, d))

    # --- write orders by arrival date
    for day_no in range(1, k.days + 1):
        d = k.start + timedelta(days=day_no - 1)
        lines = inbox.get(d, [])
        rnd.shuffle(lines)
        folder = out / "orders" / f"date={d}"
        folder.mkdir(parents=True, exist_ok=True)
        size = max(1, -(-len(lines) // k.parts))
        for p in range(k.parts):
            chunk = lines[p * size : (p + 1) * size]
            (folder / f"part-{p:03d}.jsonl").write_text(
                "".join(x + "\n" for x in chunk), encoding="utf-8"
            )
    return out


def _bad_record(rnd: random.Random, d: date) -> str | dict:
    base = {"order_id": f"X{rnd.randint(0, 10**7):07d}", "customer_id": "C00001",
            "product_id": "P001", "quantity": 1, "amount": 9.99, "status": "placed",
            "order_ts": _ts(d, rnd).isoformat(timespec="seconds")}  # fmt: skip
    base["updated_at"] = base["order_ts"]
    kind = rnd.choice(["json", "no_id", "negative", "bad_ts", "bad_product"])
    if kind == "json":
        return json.dumps(base)[:-7]  # truncated line
    if kind == "no_id":
        base.pop("order_id")
    elif kind == "negative":
        base["quantity"] = -3
    elif kind == "bad_ts":
        base["order_ts"] = "yesterday-ish"
    elif kind == "bad_product":
        base["product_id"] = "P999"
    return base


def _write_csv(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)
