"""Reproduce fictional historical source; does not inject anomalies or replay events."""
import argparse
import csv
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path

FIELDS = ["event_id", "order_id", "event_timestamp", "customer_id", "product_id", "product_category", "region", "sales_channel", "quantity", "unit_price_inr", "discount_amount_inr", "payment_method", "payment_status", "order_value_inr"]

def money(paise):
    return f"{paise // 100}.{paise % 100:02d}"

def generate(path, overwrite=False):
    if path.exists() and not overwrite:
        raise FileExistsError("Source exists; do not regenerate frozen data.")
    rng = random.Random(15015)
    start = datetime(2026, 10, 1, tzinfo=timezone.utc)
    # Five days of five-minute buckets with IST hour-of-day variation.
    buckets = list(range(5 * 24 * 12))
    weights = []
    for b in buckets:
        hour = ((b * 5 + 330) // 60) % 24
        weights.append((0.35 if hour < 7 else 1.5 if 10 <= hour < 22 else 0.8) * rng.uniform(0.8, 1.2))
    seconds = sorted(b * 300 + rng.randrange(300) for b in rng.choices(buckets, weights=weights, k=15000))
    categories = ["Electronics", "Apparel", "Home and Kitchen", "Beauty", "Grocery"]
    price_ranges = [(80000, 3500000), (25000, 350000), (40000, 700000), (15000, 180000), (5000, 100000)]
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(FIELDS)
        for i, sec in enumerate(seconds, 1):
            cat = rng.choices(range(5), [20, 25, 20, 15, 20])[0]
            region = rng.choices(["North", "South", "East", "West", "Central"], [25, 26, 15, 23, 11])[0]
            channel = rng.choices(["Website", "Mobile App", "Physical Store"], [45, 45, 10])[0]
            qty = rng.choices([1, 2, 3, 4, 5], [60, 25, 10, 4, 1])[0]
            lo, hi = price_ranges[cat]
            price = int(rng.triangular(lo, hi, lo))
            gross = price * qty
            discount = gross * rng.choices([0, 5, 10, 15, 20], [40, 20, 20, 15, 5])[0] // 100
            method = rng.choices(["UPI", "Card", "Net Banking", "Wallet"], [55, 30, 10, 5])[0]
            failed = rng.random() < (0.045 + (0.025 if method == "Card" else 0))
            w.writerow([f"EVT-{i:06d}", f"ORD-{i:06d}", (start + timedelta(seconds=sec)).isoformat().replace("+00:00", "Z"), f"CUS-{rng.randint(1, 6000):05d}", f"PRD-{cat+1}-{rng.randint(1, 80):03d}", categories[cat], region, channel, qty, money(price), money(discount), method, "Failed" if failed else "Successful", money(gross-discount)])
    print(f"Generated 15000 fictional transactions: {path}")

if __name__ == "__main__":
    p = argparse.ArgumentParser(); p.add_argument("--overwrite", action="store_true"); args = p.parse_args()
    generate(Path(__file__).resolve().parents[1] / "data" / "sales_transactions.csv", args.overwrite)
