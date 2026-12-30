"""Replay a bounded Olist order sample through the ShopNova HTTP API.

This loader deliberately uses the application API instead of writing to
PostgreSQL. It creates synthetic local identities, keeps a JSON checkpoint,
and reuses deterministic request keys so retries do not duplicate orders.
"""

import argparse
import csv
import hashlib
import json
import sys
import time
import urllib.error
import urllib.request
from collections import defaultdict
from decimal import Decimal, InvalidOperation
from pathlib import Path
from uuid import UUID, uuid5


NAMESPACE = UUID("b1d5cb80-799f-4b54-ae37-ec72d3c7c24a")
DEFAULT_RAW = Path(__file__).resolve().parents[1] / "data" / "raw"
DEFAULT_CHECKPOINT = Path("output/olist-loader-checkpoint.json")

STATUS_PATHS = {
    "created": (),
    "approved": ("paid",),
    "processing": ("paid",),
    "invoiced": ("paid",),
    "shipped": ("paid", "shipped"),
    "delivered": ("paid", "shipped"),
    "canceled": ("cancelled",),
    "cancelled": ("cancelled",),
    "unavailable": ("cancelled",),
}
STATUS_RANK = {"created": 0, "paid": 1, "shipped": 2}


class LoaderError(Exception):
    """Raised for invalid source data or an API failure."""


def positive_int(value):
    number = int(value)
    if number < 1:
        raise argparse.ArgumentTypeError("must be positive")
    return number


def nonnegative_float(value):
    number = float(value)
    if number < 0:
        raise argparse.ArgumentTypeError("must be nonnegative")
    return number


def read_csv(raw_dir, filename):
    path = raw_dir / filename
    try:
        handle = path.open(newline="", encoding="utf-8-sig")
    except OSError as exc:
        raise LoaderError(f"cannot read {path}: {exc}") from exc
    return handle


def deterministic_uuid(source_order_id):
    return str(uuid5(NAMESPACE, f"order:{source_order_id}"))


def source_email(source_customer_id):
    digest = hashlib.sha256(source_customer_id.encode()).hexdigest()[:16]
    return f"olist-{digest}@simulator.shopnova.test"


def source_sku(source_product_id):
    return f"OLIST-{source_product_id.upper()}"


def api_call(base_url, path, payload=None):
    body = None if payload is None else json.dumps(payload).encode()
    request = urllib.request.Request(
        base_url.rstrip("/") + path,
        data=body,
        headers={"Content-Type": "application/json"} if body else {},
        method="POST" if body else "GET",
    )
    try:
        with urllib.request.urlopen(request, timeout=20) as response:
            return response.status, json.load(response)
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode(errors="replace")
        raise LoaderError(f"{request.method} {path} returned HTTP {exc.code}: {detail}") from exc
    except urllib.error.URLError as exc:
        raise LoaderError(f"cannot reach {base_url}: {exc.reason}") from exc


def load_source_orders(raw_dir, limit):
    with read_csv(raw_dir, "olist_orders_dataset.csv") as handle:
        rows = list(csv.DictReader(handle))
    rows.sort(key=lambda row: (row["order_purchase_timestamp"], row["order_id"]))
    return rows[:limit]


def load_items(raw_dir, selected_order_ids):
    grouped = defaultdict(list)
    prices = {}
    with read_csv(raw_dir, "olist_order_items_dataset.csv") as handle:
        for row in csv.DictReader(handle):
            if row["order_id"] not in selected_order_ids:
                continue
            try:
                price = Decimal(row["price"])
                if not price.is_finite() or price <= 0 or price != price.quantize(Decimal("0.01")):
                    raise InvalidOperation
            except (InvalidOperation, ValueError):
                raise LoaderError(f"invalid price for source product {row['product_id']}")
            try:
                quantity = int(row["order_item_id"])
            except ValueError:
                raise LoaderError(f"invalid order item position for {row['order_id']}")
            if quantity < 1:
                raise LoaderError(f"invalid order item position for {row['order_id']}")
            prices.setdefault(row["product_id"], price)
            grouped[row["order_id"]].append((row["product_id"], price))
    return grouped, prices


def load_products(raw_dir, product_ids):
    categories = {}
    translation_path = raw_dir / "product_category_name_translation.csv"
    with translation_path.open(newline="", encoding="utf-8-sig") as handle:
        for row in csv.DictReader(handle):
            categories[row["product_category_name"]] = row["product_category_name_english"]

    products = {}
    with read_csv(raw_dir, "olist_products_dataset.csv") as handle:
        for row in csv.DictReader(handle):
            if row["product_id"] in product_ids:
                category = row["product_category_name"] or "uncategorized"
                products[row["product_id"]] = {
                    "name": f"{categories.get(category, category)} product {row['product_id'][:8]}",
                    "category": category,
                }
    missing = product_ids - products.keys()
    if missing:
        raise LoaderError(f"missing product definitions: {sorted(missing)[:3]}")
    return products


def load_customers(raw_dir, customer_ids):
    customers = {}
    with read_csv(raw_dir, "olist_customers_dataset.csv") as handle:
        for row in csv.DictReader(handle):
            if row["customer_id"] in customer_ids:
                customers[row["customer_id"]] = row
    missing = customer_ids - customers.keys()
    if missing:
        raise LoaderError(f"missing customer definitions: {sorted(missing)[:3]}")
    return customers


def load_checkpoint(path):
    if not path.exists():
        return {"customers": {}, "products": {}, "orders": {}, "source": {}}
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise LoaderError(f"invalid checkpoint {path}: {exc}") from exc


def save_checkpoint(path, checkpoint):
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(checkpoint, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    temporary.replace(path)


def ensure_customer(base_url, source_id, row, checkpoint, dry_run):
    existing = checkpoint["customers"].get(source_id)
    if existing:
        return existing
    payload = {
        "name": f"Olist customer {source_id[:8]}",
        "email": source_email(source_id),
    }
    if dry_run:
        return {"id": f"dry-run-customer-{source_id}"}
    status, result = api_call(base_url, "/api/customers", payload)
    if status != 201:
        raise LoaderError(f"customer creation returned HTTP {status}")
    checkpoint["customers"][source_id] = {"id": result["id"], "email": payload["email"]}
    return checkpoint["customers"][source_id]


def ensure_product(base_url, source_id, row, price, checkpoint, dry_run):
    existing = checkpoint["products"].get(source_id)
    if existing:
        return existing
    payload = {
        "name": row["name"][:120],
        "sku": source_sku(source_id),
        "price": f"{price:.2f}",
    }
    if dry_run:
        return {"id": f"dry-run-product-{source_id}"}
    status, result = api_call(base_url, "/api/products", payload)
    if status != 201:
        raise LoaderError(f"product creation returned HTTP {status}")
    checkpoint["products"][source_id] = {"id": result["id"], "sku": payload["sku"]}
    return checkpoint["products"][source_id]


def grouped_items(items):
    result = {}
    for product_id, _price in items:
        result[product_id] = result.get(product_id, 0) + 1
    return [{"product_id": product_id, "quantity": quantity} for product_id, quantity in sorted(result.items())]


def replay_order(base_url, row, items, customer, products, checkpoint, checkpoint_path, dry_run, interval):
    source_id = row["order_id"]
    existing = checkpoint["orders"].get(source_id)
    request_key = deterministic_uuid(source_id)
    payload_items = grouped_items(items)
    if not payload_items:
        raise LoaderError(f"source order {source_id} has no items")
    payload = {
        "customer_id": customer["id"],
        "request_key": request_key,
        "items": [
            {"product_id": products[item["product_id"]]["id"], "quantity": item["quantity"]}
            for item in payload_items
        ],
    }
    if not existing and not dry_run:
        status, result = api_call(base_url, "/api/orders", payload)
        if status not in (200, 201):
            raise LoaderError(f"order creation returned HTTP {status}")
        existing = {"id": result["id"], "status": result["status"], "request_key": request_key}
        checkpoint["orders"][source_id] = existing
        save_checkpoint(checkpoint_path, checkpoint)
    if dry_run:
        existing = {"id": f"dry-run-order-{source_id}", "status": "created"}

    for target_status in STATUS_PATHS.get(row["order_status"], ()):
        current_status = existing["status"]
        if current_status == target_status:
            continue
        if target_status in STATUS_RANK and current_status in STATUS_RANK:
            if STATUS_RANK[current_status] > STATUS_RANK[target_status]:
                continue
        if target_status == "cancelled" and current_status == "cancelled":
            continue
        if target_status == "paid" and current_status == "shipped":
            continue
        if target_status == "shipped" and current_status == "shipped":
            continue
        if dry_run:
            existing["status"] = target_status
            continue
        status, result = api_call(
            base_url,
            f"/api/orders/{existing['id']}/status",
            {"status": target_status},
        )
        if status != 200:
            raise LoaderError(f"status update returned HTTP {status}")
        existing["status"] = result["status"]
        checkpoint["orders"][source_id] = existing
        save_checkpoint(checkpoint_path, checkpoint)
        if interval:
            time.sleep(interval)
    return existing


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", default="http://127.0.0.1:8000")
    parser.add_argument("--raw-dir", type=Path, default=DEFAULT_RAW)
    parser.add_argument("--checkpoint", type=Path, default=DEFAULT_CHECKPOINT)
    parser.add_argument("--limit", type=positive_int, default=10)
    parser.add_argument("--interval", type=nonnegative_float, default=0)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument(
        "--skip-invalid",
        action="store_true",
        help="skip source orders without usable item rows instead of failing preflight",
    )
    return parser.parse_args()


def main():
    args = parse_args()
    checkpoint = load_checkpoint(args.checkpoint)
    orders = load_source_orders(args.raw_dir, args.limit)
    order_ids = {row["order_id"] for row in orders}
    items_by_order, prices = load_items(args.raw_dir, order_ids)
    invalid_orders = [row for row in orders if not items_by_order.get(row["order_id"])]
    if invalid_orders and not args.skip_invalid:
        examples = ", ".join(row["order_id"] for row in invalid_orders[:3])
        raise LoaderError(
            f"{len(invalid_orders)} selected orders have no item rows "
            f"(examples: {examples}); rerun with --skip-invalid to exclude them"
        )
    if invalid_orders:
        orders = [row for row in orders if items_by_order.get(row["order_id"])]
        print(
            json.dumps(
                {"skipped_orders_without_items": len(invalid_orders)},
                sort_keys=True,
            ),
            file=sys.stderr,
        )
    products = load_products(args.raw_dir, set(prices))
    customer_ids = {row["customer_id"] for row in orders}
    customers = load_customers(args.raw_dir, customer_ids)

    if args.dry_run:
        print(json.dumps({"orders": len(orders), "customers": len(customers), "products": len(products)}))

    for source_id, row in customers.items():
        ensure_customer(args.base_url, source_id, row, checkpoint, args.dry_run)
    for source_id, row in products.items():
        ensure_product(args.base_url, source_id, row, prices[source_id], checkpoint, args.dry_run)

    created = 0
    for row in orders:
        customer = checkpoint["customers"].get(row["customer_id"])
        if args.dry_run:
            customer = {"id": f"dry-run-customer-{row['customer_id']}"}
        product_map = {
            source_id: checkpoint["products"].get(source_id, {"id": f"dry-run-product-{source_id}"})
            for source_id in prices
        }
        replay_order(
            args.base_url,
            row,
            items_by_order.get(row["order_id"], []),
            customer,
            product_map,
            checkpoint,
            args.checkpoint,
            args.dry_run,
            args.interval,
        )
        created += 1
        print(json.dumps({"source_order_id": row["order_id"], "processed": created}), flush=True)

    if not args.dry_run:
        save_checkpoint(args.checkpoint, checkpoint)
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except LoaderError as exc:
        print(f"error: {exc}", file=sys.stderr)
        raise SystemExit(1)
