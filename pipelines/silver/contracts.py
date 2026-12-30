"""Strict Bronze CDC contract; independent of Spark so validation is easy to inspect."""

import hashlib
import json
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation

# Column types are also the Spark SQL schema. Deletes need only their primary key.
TABLES = {
    "customers": {"id": "BIGINT", "name": "STRING", "email": "STRING", "created_at": "TIMESTAMP"},
    "products": {"id": "BIGINT", "sku": "STRING", "name": "STRING", "price": "DECIMAL(12,2)", "created_at": "TIMESTAMP", "category": "STRING", "brand": "STRING", "description": "STRING", "image_url": "STRING", "featured": "BOOLEAN"},
    "orders": {"id": "BIGINT", "customer_id": "BIGINT", "status": "STRING", "currency": "STRING", "request_key": "STRING", "request_fingerprint": "STRING", "created_at": "TIMESTAMP", "updated_at": "TIMESTAMP"},
    "order_items": {"id": "BIGINT", "order_id": "BIGINT", "product_id": "BIGINT", "quantity": "INT", "unit_price": "DECIMAL(12,2)", "line_total": "DECIMAL(16,2)"},
    "order_status_history": {"id": "BIGINT", "order_id": "BIGINT", "from_status": "STRING", "to_status": "STRING", "changed_at": "TIMESTAMP"},
    "order_delivery": {"order_id": "BIGINT", "recipient": "STRING", "address": "STRING", "city": "STRING", "postal_code": "STRING", "country": "STRING", "payment_method": "STRING"},
}
META = {"_lsn": "BIGINT", "_live": "INT", "_offset": "BIGINT", "_is_deleted": "BOOLEAN", "_event_hash": "STRING", "_bronze_object": "STRING"}
STATUSES = {"created", "paid", "shipped", "cancelled", "refunded"}


def primary_key(table):
    return "order_id" if table == "order_delivery" else "id"


def unwrap(value):
    return value["payload"] if isinstance(value, dict) and "payload" in value else value


def integer(value, minimum=0):
    if type(value) is not int or not minimum <= value <= 9223372036854775807:
        raise ValueError("expected bounded integer")
    return value


def convert(value, kind):
    if kind in {"BIGINT", "INT"}:
        number = integer(value, 1)
        if kind == "INT" and number > 2147483647:
            raise ValueError("integer exceeds source INT range")
        return number
    if kind.startswith("DECIMAL"):
        # Decimal string mode is required; reject floats, base64 and precision loss.
        if not isinstance(value, str):
            raise ValueError("money must be a decimal string")
        try:
            number = Decimal(value)
            precision = int(kind.split("(")[1].split(",")[0])
            if not number.is_finite() or number <= 0 or number >= Decimal(10) ** (precision - 2) or number != number.quantize(Decimal("0.01")):
                raise ValueError("invalid money precision or value")
            return number
        except InvalidOperation as exc:
            raise ValueError("invalid decimal") from exc
    if kind == "TIMESTAMP":
        stamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if stamp.tzinfo is None:
            raise ValueError("timestamp requires timezone")
        return stamp.astimezone(timezone.utc)
    if kind == "BOOLEAN":
        if type(value) is not bool:
            raise ValueError("expected boolean")
    elif not isinstance(value, str):
        raise ValueError("expected string")
    elif value == "__debezium_unavailable_value":
        raise ValueError("unavailable TOAST value; restore a complete row image")
    return value


def normalize(record, table, object_name):
    """Return one typed change, or None for a Kafka compaction tombstone.

    One unchanged source lineage, topic per table, partition 0. Order by LSN,
    snapshot/live rank, then Kafka offset (ties within the WAL position).
    """
    kafka = record["kafka"]
    if kafka["topic"] != f"shopnova.shopnova.{table}" or kafka["partition"] != 0:
        raise ValueError("unexpected topic/partition; source lineage must remain unchanged")
    offset = integer(kafka["offset"])
    key = record["key"]
    key = unwrap(json.loads(key) if isinstance(key, str) else key)
    pk = primary_key(table)
    identity = integer(key[pk], 1)
    value = unwrap(record["value"])
    if value is None:
        return None  # The preceding op=d is the deletion, not this tombstone.
    op = value["op"]
    source = value["source"]
    if op not in {"r", "c", "u", "d"}:
        raise ValueError("unsupported CDC operation")
    if (source["db"], source["schema"], source["table"]) != ("shopnova", "shopnova", table):
        raise ValueError("unexpected source identity")
    lsn = integer(source["lsn"])
    deleted = op == "d"
    data = value.get("before") if deleted else value["after"]
    if not isinstance(data, dict) or integer(data[pk], 1) != identity:
        raise ValueError("key/row identity mismatch or missing row")
    columns = TABLES[table]
    if not deleted and set(data) - set(columns):
        raise ValueError("unknown columns; review source schema evolution")
    row = {}
    for name, kind in columns.items():
        cell = data.get(name)
        # PostgreSQL 17 logical replication can omit generated columns.
        if not deleted and table == "order_items" and name == "line_total" and cell is None:
            cell = str(convert(data["unit_price"], "DECIMAL(12,2)") * integer(data["quantity"], 1))
        if deleted:
            row[name] = identity if name == pk else None
        elif cell is None and table == "order_status_history" and name == "from_status":
            row[name] = None
        else:
            row[name] = convert(cell, kind)
    if not deleted:
        if "status" in row and row["status"] not in STATUSES:
            raise ValueError("unknown order status")
        if table == "orders" and row["currency"] != "USD":
            raise ValueError("unsupported currency")
        if table == "order_items" and (row["quantity"] > 1000 or row["line_total"] != row["unit_price"] * row["quantity"]):
            raise ValueError("invalid quantity or line total")
        if table == "order_status_history" and (row["to_status"] not in STATUSES or row["from_status"] not in STATUSES | {None}):
            raise ValueError("unknown history status")
        if table == "order_delivery" and row["payment_method"] != "pay_on_delivery":
            raise ValueError("unknown payment method")
    # Hash semantic change only: schema wrappers, arrival date and raw path do not alter identity.
    semantic = {"row": row, "lsn": lsn, "live": int(op != "r"), "offset": offset, "deleted": deleted}
    fingerprint = hashlib.sha256(json.dumps(semantic, sort_keys=True, default=str).encode()).hexdigest()
    row.update(_lsn=lsn, _live=int(op != "r"), _offset=offset, _is_deleted=deleted, _event_hash=fingerprint, _bronze_object=object_name)
    return row


def version(row):
    return row["_lsn"], row["_live"], row["_offset"]


def retain_latest(rows, incoming, table):
    pk = primary_key(table)
    old = rows.get(incoming[pk])
    if old and version(old) == version(incoming) and old["_event_hash"] != incoming["_event_hash"]:
        raise ValueError("conflicting payload at the same source position")
    if old is None or version(incoming) > version(old):
        rows[incoming[pk]] = incoming
