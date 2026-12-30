"""Generate business activity through HTTP, never by inserting directly into PostgreSQL."""
import argparse
import json
import random
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
from uuid import uuid4


def call(base, path, data=None):
    req = Request(base.rstrip("/") + path, data=json.dumps(data).encode() if data is not None else None,
                  headers={"Content-Type": "application/json"} if data is not None else {})
    try:
        with urlopen(req, timeout=15) as response:
            return json.load(response)
    except HTTPError as exc:
        raise RuntimeError(f"{req.method} {path}: HTTP {exc.code}: {exc.read().decode()}") from exc
    except URLError as exc:
        raise RuntimeError(f"Cannot reach {base}; check docker compose ps and logs: {exc.reason}") from exc


def catalog(base, kind):
    result = []
    while True:
        rows = call(base, f"/api/{kind}?limit=500&offset={len(result)}")
        result.extend(rows)
        if len(rows) < 500:
            return result


def positive(value):
    result = int(value)
    if result < 1:
        raise argparse.ArgumentTypeError("must be positive")
    return result


def nonnegative(value):
    result = float(value)
    if not 0 <= result < float("inf"):
        raise argparse.ArgumentTypeError("must be finite and nonnegative")
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", default="http://127.0.0.1:8000")
    parser.add_argument("--customers", type=positive, default=12, help="number of deterministic demo customers to ensure exist")
    parser.add_argument("--products", type=positive, default=8, help="number of deterministic demo products to ensure exist")
    parser.add_argument("--orders", type=positive, default=20, help="orders per invocation (ignored with --continuous)")
    parser.add_argument("--continuous", action="store_true", help="run until Ctrl+C")
    parser.add_argument("--interval", type=nonnegative, default=0.5, help="seconds between orders")
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()
    rng = random.Random(args.seed)
    customers = {row["email"]: row for row in catalog(args.base_url, "customers")}
    products = {row["sku"]: row for row in catalog(args.base_url, "products")}
    for i in range(1, args.customers + 1):
        email = f"customer{i:05d}@demo.shopnova.test"
        if email not in customers:
            customers[email] = call(args.base_url, "/api/customers", {"name": f"Demo Customer {i:05d}", "email": email})
    names = ["Canvas Tote", "Ceramic Mug", "Desk Notebook", "Cotton T-Shirt", "Water Bottle", "Desk Lamp", "Travel Pouch", "Wireless Mouse"]
    for i in range(1, args.products + 1):
        sku = f"DEMO-{i:04d}"
        if sku not in products:
            products[sku] = call(args.base_url, "/api/products", {"name": f"{names[(i-1) % len(names)]} {i:04d}", "sku": sku, "price": f"{5 + (i * 7) % 95}.99"})
    # Select only this simulator's deterministic seed set, leaving manual records intact.
    customer_rows = [customers[f"customer{i:05d}@demo.shopnova.test"] for i in range(1, args.customers + 1)]
    product_rows = [products[f"DEMO-{i:04d}"] for i in range(1, args.products + 1)]
    print(json.dumps({"seed_customers": len(customer_rows), "seed_products": len(product_rows)}), flush=True)
    created = changed = 0
    try:
        while args.continuous or created < args.orders:
            selected = rng.sample(product_rows, k=rng.randint(1, min(3, len(product_rows))))
            order = call(args.base_url, "/api/orders", {"customer_id": rng.choice(customer_rows)["id"],
                "request_key": str(uuid4()), "items": [{"product_id": p["id"], "quantity": rng.randint(1, 4)} for p in selected]})
            # Every third order changes: ceil(N/3)/N >= 1/3, even for small runs.
            if created % 3 == 0:
                path = rng.choice([["paid"], ["paid", "shipped"], ["cancelled"], ["paid", "refunded"], ["paid", "shipped", "refunded"]])
                for status in path:
                    order = call(args.base_url, f"/api/orders/{order['id']}/status", {"status": status})
                changed += 1
            created += 1
            print(json.dumps({"order_id": order["id"], "status": order["status"], "created_this_run": created,
                              "changed_this_run": changed, "changed_percent": round(100 * changed / created, 1)}), flush=True)
            if args.continuous or created < args.orders:
                time.sleep(args.interval)
    except KeyboardInterrupt:
        print(f"\nStopped: {created} orders, {changed} changed", flush=True)


if __name__ == "__main__":
    main()
