"""Import a bounded Olist slice into ShopNova while preserving source order time.

This is intentionally separate from the HTTP traffic simulator. Historical
backfill needs source-controlled timestamps, which the public API does not
accept. It uses one PostgreSQL transaction and deterministic source identities.
"""

import argparse
import csv
import hashlib
import json
import sys
from collections import defaultdict
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from uuid import UUID, uuid5

import psycopg


NAMESPACE = UUID("b1d5cb80-799f-4b54-ae37-ec72d3c7c24a")
RAW_DIR = Path(__file__).resolve().parents[1] / "data" / "raw"


class ImportError_(Exception):
    """Raised when source data cannot be imported safely."""


def read_rows(path):
    try:
        with path.open(newline="", encoding="utf-8-sig") as handle:
            return list(csv.DictReader(handle))
    except OSError as exc:
        raise ImportError_(f"cannot read {path}: {exc}") from exc


def source_uuid(kind, value):
    return uuid5(NAMESPACE, f"{kind}:{value}")


def source_email(value):
    return f"olist-{hashlib.sha256(value.encode()).hexdigest()[:16]}@historical.shopnova.test"


def source_sku(value):
    return f"OLIST-{value.upper()}"


def parse_timestamp(value, field):
    if not value:
        return None
    try:
        return datetime.strptime(value, "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)
    except ValueError as exc:
        raise ImportError_(f"invalid {field}: {value}") from exc


def status_path(source_status):
    return {
        "approved": ("paid",),
        "processing": ("paid",),
        "invoiced": ("paid",),
        "shipped": ("paid", "shipped"),
        "delivered": ("paid", "shipped"),
        "canceled": ("cancelled",),
        "cancelled": ("cancelled",),
        "unavailable": ("cancelled",),
    }.get(source_status, ())


def price_map(item_rows):
    result = {}
    items = defaultdict(list)
    for row in item_rows:
        try:
            price = Decimal(row["price"])
            if not price.is_finite() or price <= 0 or price != price.quantize(Decimal("0.01")):
                raise InvalidOperation
        except (InvalidOperation, ValueError) as exc:
            raise ImportError_(f"invalid price for {row['product_id']}") from exc
        items[row["order_id"]].append(row)
        result.setdefault(row["product_id"], price)
    return result, items


def fingerprint(customer_id, item_rows, product_ids):
    lines = sorted(
        (product_ids[row["product_id"]], 1)
        for row in item_rows
    )
    return hashlib.sha256(
        json.dumps([customer_id, lines], separators=(",", ":")).encode()
    ).hexdigest()


def insert_customer(conn, row):
    return conn.execute(
        """
        INSERT INTO shopnova.customers(name, email)
        VALUES (%s, %s)
        ON CONFLICT (email) DO UPDATE SET email = EXCLUDED.email
        RETURNING id
        """,
        (f"Olist customer {row['customer_id'][:8]}", source_email(row["customer_id"])),
    ).fetchone()["id"]


def insert_product(conn, source_id, product, price):
    return conn.execute(
        """
        INSERT INTO shopnova.products(sku, name, price)
        VALUES (%s, %s, %s)
        ON CONFLICT (sku) DO UPDATE SET price = EXCLUDED.price
        RETURNING id
        """,
        (
            source_sku(source_id),
            f"Olist {product.get('product_category_name') or 'uncategorized'} product {source_id[:8]}"[:120],
            price,
        ),
    ).fetchone()["id"]


def import_slice(conn, raw_dir, limit):
    orders = read_rows(raw_dir / "olist_orders_dataset.csv")
    orders.sort(key=lambda row: (row["order_purchase_timestamp"], row["order_id"]))
    orders = orders[:limit]
    selected = {row["order_id"] for row in orders}
    item_rows = [row for row in read_rows(raw_dir / "olist_order_items_dataset.csv") if row["order_id"] in selected]
    prices, items = price_map(item_rows)
    orders = [row for row in orders if items.get(row["order_id"])]
    customer_rows = {
        row["customer_id"]: row
        for row in read_rows(raw_dir / "olist_customers_dataset.csv")
        if row["customer_id"] in {order["customer_id"] for order in orders}
    }
    product_rows = {
        row["product_id"]: row
        for row in read_rows(raw_dir / "olist_products_dataset.csv")
        if row["product_id"] in prices
    }
    if len(customer_rows) != len({order["customer_id"] for order in orders}):
        raise ImportError_("selected orders reference missing customers")
    if len(product_rows) != len(prices):
        raise ImportError_("selected items reference missing products")

    customer_ids = {
        source_id: insert_customer(conn, row)
        for source_id, row in customer_rows.items()
    }
    product_ids = {
        source_id: insert_product(conn, source_id, product_rows[source_id], prices[source_id])
        for source_id in prices
    }
    imported = []
    for row in orders:
        order_time = parse_timestamp(row["order_purchase_timestamp"], "order_purchase_timestamp")
        update_time = (
            parse_timestamp(row["order_delivered_customer_date"], "order_delivered_customer_date")
            or parse_timestamp(row["order_approved_at"], "order_approved_at")
            or order_time
        )
        lines = items[row["order_id"]]
        quantities = defaultdict(int)
        for line in lines:
            quantities[line["product_id"]] += 1
        if any(quantity > 1000 for quantity in quantities.values()):
            raise ImportError_(f"quantity limit exceeded for {row['order_id']}")
        request_key = source_uuid("order", row["order_id"])
        order = conn.execute(
            """
            INSERT INTO shopnova.orders
                (customer_id, request_key, request_fingerprint, created_at, updated_at)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (request_key) DO NOTHING
            RETURNING id, status
            """,
            (
                customer_ids[row["customer_id"]],
                request_key,
                fingerprint(customer_ids[row["customer_id"]], lines, product_ids),
                order_time,
                update_time,
            ),
        ).fetchone()
        if order is None:
            order = conn.execute(
                "SELECT id, status FROM shopnova.orders WHERE request_key = %s",
                (request_key,),
            ).fetchone()
            imported.append({"source_order_id": row["order_id"], "shopnova_order_id": order["id"], "existing": True})
            continue
        conn.execute("SET LOCAL shopnova.import_timestamp = 'on'")
        for product_id, quantity in quantities.items():
            conn.execute(
                """
                INSERT INTO shopnova.order_items(order_id, product_id, quantity, unit_price)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (order_id, product_id) DO NOTHING
                """,
                (order["id"], product_ids[product_id], quantity, prices[product_id]),
            )
        current = order["status"]
        for target in status_path(row["order_status"]):
            if current == target:
                continue
            conn.execute(
                "UPDATE shopnova.orders SET status=%s, updated_at=%s WHERE id=%s",
                (target, update_time, order["id"]),
            )
            current = target
        conn.execute(
            """
            UPDATE shopnova.order_status_history
            SET changed_at = CASE
                WHEN from_status IS NULL THEN %s
                ELSE %s
            END
            WHERE order_id = %s
            """,
            (order_time, update_time, order["id"]),
        )
        imported.append({"source_order_id": row["order_id"], "shopnova_order_id": order["id"]})
    return imported


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--raw-dir", type=Path, default=RAW_DIR)
    parser.add_argument("--limit", type=int, default=10)
    parser.add_argument("--database-url", default="")
    return parser.parse_args()


def main():
    args = parse_args()
    if args.limit < 1:
        raise ImportError_("--limit must be positive")
    with psycopg.connect(args.database_url, row_factory=psycopg.rows.dict_row) as conn:
        imported = import_slice(conn, args.raw_dir, args.limit)
    print(json.dumps({"imported_orders": imported}, indent=2))


if __name__ == "__main__":
    try:
        main()
    except ImportError_ as exc:
        print(f"error: {exc}", file=sys.stderr)
        raise SystemExit(1)
