"""Generate realistic, deliberately messy sample data for local runs and demos.

Creates:
  sample_data/landing/orders/dt=YYYY-MM-DD/orders_<n>.json   JSON-lines order events (S3 source)
  sample_data/landing/fx/fx_YYYY-MM-DD.json                   FX API responses (web API source)
  sample_data/snowflake/customers.csv, products.csv           Snowflake table exports

Messiness baked in on purpose (each one is something silver must handle):
  * duplicate events (same event delivered twice: at-least-once delivery)
  * late updates: orders created on day 1 get SHIPPED / CANCELLED events on day 2 and 3
  * malformed JSON lines, null customer_id, negative quantity, unsupported currency (XYZ)
  * mixed-case / padded strings ("  eur ", "shipped")
  * an orphan customer id that is not in Snowflake yet
  * a weekend date where the FX API returns Friday's rates

Usage: python scripts/generate_sample_data.py [--start 2026-12-04] [--days 3] [--orders-per-day 400]
"""
from __future__ import annotations

import argparse
import csv
import json
import random
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent / "sample_data"
SEED = 42

COUNTRIES = {"US": "USD", "GB": "GBP", "DE": "EUR", "FR": "EUR", "IN": "INR", "JP": "JPY", "CA": "CAD", "AU": "AUD"}
COUNTRY_WEIGHTS = [35, 12, 10, 7, 14, 8, 8, 6]
CATEGORIES = {
    "electronics": (40, 900), "home": (10, 250), "books": (5, 60),
    "fashion": (15, 200), "sports": (10, 300), "beauty": (5, 90),
}
# Approximate USD-based rates (units of currency per 1 USD). Sample values, not real quotes.
BASE_RATES = {"EUR": 0.86, "GBP": 0.75, "INR": 89.5, "JPY": 154.0, "CAD": 1.39, "AUD": 1.52}
FIRST_NAMES = ["aarav", "maya", "liam", "sofia", "noah", "priya", "lucas", "emma", "kenji", "olivia",
               "arjun", "mia", "ethan", "ananya", "leo", "chloe", "ravi", "hana", "jack", "zara"]
LAST_NAMES = ["sharma", "smith", "muller", "dubois", "tanaka", "patel", "brown", "martin", "wilson", "khan"]


def gen_products(rng: random.Random, n: int = 40) -> list[dict]:
    rows = []
    for i in range(1, n + 1):
        cat = rng.choice(list(CATEGORIES))
        lo, hi = CATEGORIES[cat]
        rows.append({
            "product_id": f"P-{i:04d}",
            "product_name": f"{cat.title()} Item {i}",
            "category": cat if i % 7 else cat.upper(),      # inconsistent casing from the source
            "list_price_usd": f"{rng.uniform(lo, hi):.2f}",
            "is_active": "true" if i % 13 else "false",
            "updated_at": "2026-11-20T08:00:00Z",
        })
    return rows


def gen_customers(rng: random.Random, n: int = 150) -> list[dict]:
    rows = []
    for i in range(1, n + 1):
        country = rng.choices(list(COUNTRIES), COUNTRY_WEIGHTS)[0]
        first, last = rng.choice(FIRST_NAMES), rng.choice(LAST_NAMES)
        rows.append({
            "customer_id": f"C-{i:05d}",
            "full_name": f"  {first} {last} ",
            "email": f"{first}.{last}{i}@Example.com",
            "country": country.lower() if i % 9 == 0 else country,
            "signup_date": (date(2024, 1, 1) + timedelta(days=rng.randint(0, 680))).isoformat(),
            "loyalty_tier": rng.choice(["basic", "basic", "plus", "premium"]),
            "updated_at": "2026-11-25T10:00:00Z",
        })
    # The same customer changed tier later: silver must keep the newest version only.
    changed = dict(rows[0]); changed["loyalty_tier"] = "premium"; changed["updated_at"] = "2026-11-30T09:00:00Z"
    rows.append(changed)
    return rows


def iso(ts: datetime) -> str:
    return ts.strftime("%Y-%m-%dT%H:%M:%SZ")


def gen_orders_for_day(rng: random.Random, day: date, n: int, products: list[dict],
                       customers: list[dict], start_seq: int) -> tuple[list[str], list[dict]]:
    events, created = [], []
    for k in range(n):
        seq = start_seq + k
        cust = rng.choice(customers)
        country = cust["country"].upper()
        currency = COUNTRIES[country]
        order_ts = datetime(day.year, day.month, day.day, tzinfo=timezone.utc) + timedelta(seconds=rng.randint(0, 86399))
        items = []
        for _ in range(rng.choices([1, 2, 3, 4], [50, 30, 15, 5])[0]):
            p = rng.choice(products)
            usd = float(p["list_price_usd"]) * rng.uniform(0.85, 1.0)
            local = usd * (BASE_RATES.get(currency, 1.0))
            items.append({"product_id": p["product_id"], "quantity": rng.choices([1, 2, 3], [70, 20, 10])[0],
                          "unit_price": round(local, 2)})
        ev = {
            "order_id": f"O-{seq:07d}", "event_id": f"E-{seq:07d}-1", "event_ts": iso(order_ts),
            "event_type": "order_created", "order_ts": iso(order_ts), "status": "PLACED",
            "customer_id": cust["customer_id"], "currency": currency,
            "channel": rng.choice(["web", "web", "mobile", "mobile", "marketplace"]),
            "shipping_country": country, "items": items,
        }
        created.append(ev)

        r = rng.random()
        if r < 0.03:   # duplicate delivery of the exact same event
            events.append(json.dumps(ev))
        elif r < 0.05:
            ev = {**ev, "customer_id": None}
        elif r < 0.06:
            ev = {**ev, "items": [{**ev["items"][0], "quantity": -1}]}
        elif r < 0.07:
            ev = {**ev, "currency": "XYZ"}
        elif r < 0.09:
            ev = {**ev, "currency": f"  {currency.lower()} ", "status": "placed"}
        elif r < 0.10:
            ev = {**ev, "customer_id": "C-99999"}     # orphan: not in Snowflake yet
        events.append(json.dumps(ev))

    # a couple of truncated / malformed lines, like a producer crashing mid-write
    for _ in range(3):
        events.append(json.dumps(rng.choice(created))[: rng.randint(20, 60)])
    return events, created


def late_updates(rng: random.Random, earlier: list[dict], day: date, share: float) -> list[str]:
    """Status-change events for orders created on earlier days (full-state snapshots)."""
    out = []
    for ev in rng.sample(earlier, int(len(earlier) * share)):
        if ev["customer_id"] in (None, "C-99999") or ev["currency"] not in COUNTRIES.values():
            continue
        status = rng.choices(["SHIPPED", "CANCELLED"], [85, 15])[0]
        ts = datetime(day.year, day.month, day.day, tzinfo=timezone.utc) + timedelta(seconds=rng.randint(0, 86399))
        out.append(json.dumps({**ev, "event_id": ev["event_id"][:-1] + ("2" if status == "SHIPPED" else "3"),
                               "event_type": "order_updated", "status": status, "event_ts": iso(ts)}))
    return out


def fx_payload(rng: random.Random, day: date) -> dict:
    ecb_day = day
    while ecb_day.weekday() >= 5:      # weekend: API answers with Friday's rates
        ecb_day -= timedelta(days=1)
    drift = 1 + (ecb_day.toordinal() % 7 - 3) * 0.002
    return {"amount": 1.0, "base": "USD", "date": ecb_day.isoformat(),
            "rates": {c: round(r * drift, 4) for c, r in BASE_RATES.items()}}


def write_csv(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", default="2026-12-04", help="first date (2026-12-05/06 is a weekend)")
    ap.add_argument("--days", type=int, default=3)
    ap.add_argument("--orders-per-day", type=int, default=400)
    args = ap.parse_args()

    rng = random.Random(SEED)
    products, customers = gen_products(rng), gen_customers(rng)
    write_csv(ROOT / "snowflake" / "products.csv", products)
    write_csv(ROOT / "snowflake" / "customers.csv", customers)

    history: list[dict] = []
    start = date.fromisoformat(args.start)
    for d in range(args.days):
        day = start + timedelta(days=d)
        events, created = gen_orders_for_day(rng, day, args.orders_per_day, products, customers[:-1],
                                             start_seq=1 + d * 100000)
        if history:
            events += late_updates(rng, history, day, share=0.25)
        history += created
        rng.shuffle(events)

        out_dir = ROOT / "landing" / "orders" / f"dt={day.isoformat()}"
        out_dir.mkdir(parents=True, exist_ok=True)
        half = len(events) // 2
        for i, chunk in enumerate((events[:half], events[half:])):   # several files per day, like a real feed
            (out_dir / f"orders_{i:03d}.json").write_text("\n".join(chunk) + "\n", encoding="utf-8")
        (out_dir / "_SUCCESS").write_text("", encoding="utf-8")       # what the Airflow S3KeySensor waits for

        fx_dir = ROOT / "landing" / "fx"
        fx_dir.mkdir(parents=True, exist_ok=True)
        (fx_dir / f"fx_{day.isoformat()}.json").write_text(json.dumps(fx_payload(rng, day), indent=2), encoding="utf-8")
        print(f"{day}: {len(events)} order events")


if __name__ == "__main__":
    main()
