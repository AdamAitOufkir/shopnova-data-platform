"""All writes, whether from a browser or simulator, pass through these rules."""
from decimal import Decimal, InvalidOperation
import hashlib
import json
import re
from uuid import UUID, uuid4

TRANSITIONS = {"created": ("paid", "cancelled"), "paid": ("shipped", "refunded"), "shipped": ("refunded",), "cancelled": (), "refunded": ()}


class BusinessError(Exception):
    def __init__(self, message, status=400):
        super().__init__(message)
        self.status = status


def text_field(value, label, maximum=120):
    if not isinstance(value, str) or not 1 <= len(value.strip()) <= maximum:
        raise BusinessError(f"{label} must contain 1–{maximum} characters")
    return value.strip()


def positive_int(value, label, maximum=9223372036854775807):
    if isinstance(value, bool) or not re.fullmatch(r"[0-9]+", str(value)):
        raise BusinessError(f"{label} must be a positive integer")
    number = int(value)
    if not 1 <= number <= maximum:
        raise BusinessError(f"{label} must be between 1 and {maximum}")
    return number


def create_customer(conn, data):
    name = text_field(data.get("name"), "Name")
    email = text_field(data.get("email"), "Email", 254).lower()
    if not re.fullmatch(r"[^\s@]+@[^\s@]+\.[^\s@]+", email):
        raise BusinessError("Enter a valid email address")
    return conn.execute("INSERT INTO customers(name,email) VALUES (%s,%s) RETURNING *", (name, email)).fetchone()


def create_product(conn, data):
    name = text_field(data.get("name"), "Name")
    sku = text_field(data.get("sku"), "SKU", 64).upper()
    try:
        price = Decimal(str(data.get("price")))
    except InvalidOperation:
        raise BusinessError("Price must be a positive decimal with at most two decimal places") from None
    if not price.is_finite() or not 0 < price < Decimal("10000000000") or price != price.quantize(Decimal("0.01")):
        raise BusinessError("Price must be positive, below 10000000000, with at most two decimal places")
    return conn.execute("INSERT INTO products(name,sku,price) VALUES (%s,%s,%s) RETURNING *", (name, sku, price)).fetchone()


def get_order(conn, order_id):
    order = conn.execute("""SELECT o.*, c.name AS customer_name, c.email AS customer_email,
        COALESCE((SELECT sum(line_total) FROM order_items WHERE order_id=o.id),0) AS total
        FROM orders o JOIN customers c ON c.id=o.customer_id WHERE o.id=%s""", (order_id,)).fetchone()
    if not order:
        raise BusinessError("Order not found", 404)
    order["items"] = conn.execute("""SELECT i.*, p.name AS product_name, p.sku FROM order_items i
        JOIN products p ON p.id=i.product_id WHERE order_id=%s ORDER BY i.id""", (order_id,)).fetchall()
    order["history"] = conn.execute("SELECT * FROM order_status_history WHERE order_id=%s ORDER BY id", (order_id,)).fetchall()
    order["allowed_statuses"] = TRANSITIONS[order["status"]]
    order["payment_state"] = {"created": "unpaid", "paid": "paid", "shipped": "paid", "cancelled": "unpaid", "refunded": "refunded"}[order["status"]]
    return order


def create_order(conn, data):
    customer = positive_int(data.get("customer_id"), "Customer ID")
    items = data.get("items")
    if not isinstance(items, list) or not 1 <= len(items) <= 50:
        raise BusinessError("An order needs 1–50 distinct products")
    normalized = []
    for item in items:
        if not isinstance(item, dict):
            raise BusinessError("Each item must contain product_id and quantity")
        normalized.append((positive_int(item.get("product_id"), "Product ID"), positive_int(item.get("quantity"), "Quantity", 1000)))
    normalized.sort()
    if len({p for p, _ in normalized}) != len(normalized):
        raise BusinessError("Combine duplicate products into one line")
    try:
        key = UUID(str(data.get("request_key") or uuid4()))
    except (ValueError, TypeError, AttributeError):
        raise BusinessError("request_key must be a UUID") from None
    fingerprint = hashlib.sha256(json.dumps([customer, normalized]).encode()).hexdigest()
    # Serializes retries of one key only, including simultaneous requests.
    conn.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (str(key),))
    existing = conn.execute("SELECT id,request_fingerprint FROM orders WHERE request_key=%s", (key,)).fetchone()
    if existing:
        if existing["request_fingerprint"] != fingerprint:
            raise BusinessError("request_key already belongs to a different order request", 409)
        return get_order(conn, existing["id"]), False
    if not conn.execute("SELECT id FROM customers WHERE id=%s", (customer,)).fetchone():
        raise BusinessError("Customer not found", 404)
    # Header, trigger-generated history and all lines share one transaction.
    order = conn.execute("INSERT INTO orders(customer_id,request_key,request_fingerprint) VALUES (%s,%s,%s) RETURNING id", (customer, key, fingerprint)).fetchone()
    for product, quantity in normalized:
        row = conn.execute("SELECT price FROM products WHERE id=%s FOR SHARE", (product,)).fetchone()
        if not row:
            raise BusinessError(f"Product {product} not found; the entire order was rolled back", 404)
        conn.execute("INSERT INTO order_items(order_id,product_id,quantity,unit_price) VALUES (%s,%s,%s,%s)", (order["id"], product, quantity, row["price"]))
    return get_order(conn, order["id"]), True


def change_status(conn, order_id, status):
    row = conn.execute("SELECT status FROM orders WHERE id=%s FOR UPDATE", (order_id,)).fetchone()
    if not row:
        raise BusinessError("Order not found", 404)
    if not isinstance(status, str) or status not in TRANSITIONS:
        raise BusinessError("Unknown order status")
    if status == row["status"]:
        return get_order(conn, order_id)
    if status not in TRANSITIONS[row["status"]]:
        raise BusinessError(f"Cannot change {row['status']} to {status}", 409)
    conn.execute("UPDATE orders SET status=%s WHERE id=%s", (status, order_id))
    return get_order(conn, order_id)
