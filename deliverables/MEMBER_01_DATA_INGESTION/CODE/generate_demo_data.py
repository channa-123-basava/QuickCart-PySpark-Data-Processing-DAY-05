"""Reproducible synthetic-data demonstration; never replace the team inputs."""
import argparse
import csv
import json
import random
from datetime import date, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
def generate(output, lines=100_000, seed=20261225):
    if lines < 20:
        raise ValueError("At least 20 base order lines are required")
    output = Path(output).resolve()
    shared = (ROOT / "data" / "raw").resolve()
    if output == shared or shared in output.parents:
        raise ValueError("Refusing to write inside the shared raw data directory")
    output.mkdir(parents=True, exist_ok=False)
    rng = random.Random(seed)
    headers = json.loads((ROOT / "reports/shared_input_manifest.json").read_text())["files"]
    cities = ["Bengaluru", "Chennai", "Hyderabad", "Mumbai", "Delhi", "Pune"]
    categories = ["Electronics", "Beauty", "Home", "Books", "Fashion", "Grocery", "Sports", "Toys"]
    customers = [(f"C{i:06}", f"Demo Customer {i}", f"demo{i}@example.com",
                  rng.choice(cities), rng.choice(["Consumer", "Corporate", "Home Office"]), "2024-01-01")
                 for i in range(1, 15001)]
    products = [(f"P{i:05}", f"Demo Product {i}", rng.choice(categories), "DemoBrand",
                 f"{rng.randrange(10000, 1000000)/100:.2f}", "true") for i in range(1,1501)]
    counts = {}
    def save(name, rows):
        with (output / name).open("w", encoding="utf-8", newline="") as stream:
            w = csv.writer(stream)
            w.writerow(headers[name]["header"])
            n = 0
            for row in rows:
                w.writerow(row); n += 1
        counts[name] = n
    save("customers.csv", customers)
    save("products.csv", products)
    payments, deliveries = [], []
    first = None
    def orders():
        nonlocal first
        line = 0
        for order in range(1, (lines+1)//2+1):
            customer = rng.choice(customers)
            oid = f"O{order:07}"
            day = date(2025,1,1) + timedelta(days=rng.randrange(365))
            total = 0
            channel = rng.choice(["WEB", "MOBILE", "MARKETPLACE"])
            for _ in range(2):
                if line >= lines: break
                line += 1
                product = rng.choice(products)
                price = int(product[4].replace(".", ""))
                qty = rng.randint(1,5)
                discount = price * qty // 10
                total += price * qty - discount
                row = [oid, f"OL{line:08}", day.isoformat(), customer[0], product[0], qty,
                       f"{price/100:.2f}", f"{discount/100:.2f}", channel, customer[3]]
                if line == 1: first = row.copy()
                if line == 2: row[5] = "bad_qty"
                if line == 3: row[2] = "not-a-date"
                if line == 4: row[3] = ""
                if line == 5: row[4] = "P99999"
                if line == 6: row[7] = "-10"
                if line == 7: row[8] = "UNKNOWN"
                yield row
            if order % 97:
                payment_day = "not-a-date" if order == 3 else day.isoformat()
                payments.append([f"PAY{order:08}", oid, payment_day, "CARD", f"{total/100:.2f}", "PAID"])
            if order % 103:
                dispatch = day + timedelta(days=1)
                delivery = dispatch + timedelta(days=rng.randint(1,8))
                deliveries.append([f"DEL{order:08}", oid, dispatch.isoformat(), delivery.isoformat(),
                                   "DELIVERED", "DemoCourier"])
        yield first
    save("orders.csv", orders())
    save("payments.csv", payments)
    save("deliveries.csv", deliveries)
    (output / "demo_manifest.json").write_text(json.dumps({"seed":seed, "base_order_lines":lines,
        "counts":counts, "note":"Independent demo dataset, not the team input"}, indent=2), encoding="utf-8")
    return counts

if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--output", required=True, type=Path)
    p.add_argument("--order-lines", type=int, default=100000)
    p.add_argument("--seed", type=int, default=20261225)
    a = p.parse_args()
    print(json.dumps(generate(a.output, a.order_lines, a.seed), indent=2))
