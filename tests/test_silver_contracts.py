"""CDC correctness checks requiring no running services or third-party packages."""

from copy import deepcopy
from decimal import Decimal
import json
import unittest

from pipelines.silver.contracts import normalize, retain_latest


def event(table="orders", identity=1, lsn=100, offset=1, op="c", **changes):
    data = {"id": identity, "customer_id": 1, "status": "created", "currency": "USD", "request_key": "test-key", "request_fingerprint": "test-fingerprint", "created_at": "2026-11-11T10:00:00Z", "updated_at": "2026-11-11T10:00:00Z"}
    data.update(changes)
    return {"kafka": {"topic": f"shopnova.shopnova.{table}", "partition": 0, "offset": offset}, "key": json.dumps({"id": identity}), "value": {"op": op, "source": {"db": "shopnova", "schema": "shopnova", "table": table, "lsn": lsn}, "after": None if op == "d" else data, "before": {"id": identity} if op == "d" else None}}


class SilverContractsTest(unittest.TestCase):
    def test_wrapped_and_unwrapped_are_equivalent(self):
        raw = event()
        wrapped = deepcopy(raw)
        wrapped["key"] = json.dumps({"schema": {}, "payload": json.loads(raw["key"])})
        wrapped["value"] = {"schema": {}, "payload": raw["value"]}
        self.assertEqual(normalize(raw, "orders", "one"), normalize(wrapped, "orders", "one"))

    def test_late_event_and_retry_do_not_overwrite_latest(self):
        rows = {}
        for raw in [event(lsn=200, status="paid"), event(lsn=100, offset=99), event(lsn=200, status="paid")]:
            retain_latest(rows, normalize(raw, "orders", "one"), "orders")
        self.assertEqual(rows[1]["status"], "paid")
        self.assertEqual(len(rows), 1)

    def test_live_beats_snapshot_at_same_lsn(self):
        rows = {}
        for raw in [event(op="u", status="paid"), event(op="r", offset=100)]:
            retain_latest(rows, normalize(raw, "orders", "one"), "orders")
        self.assertEqual(rows[1]["status"], "paid")

    def test_same_lsn_uses_partition_offset(self):
        rows = {}
        for raw in [event(offset=3, status="shipped"), event(offset=2, status="paid")]:
            retain_latest(rows, normalize(raw, "orders", "one"), "orders")
        self.assertEqual(rows[1]["status"], "shipped")

    def test_delete_marker_prevents_resurrection(self):
        rows = {}
        for raw in [event(op="d", lsn=200), event(lsn=100, offset=99)]:
            retain_latest(rows, normalize(raw, "orders", "one"), "orders")
        self.assertTrue(rows[1]["_is_deleted"])
        self.assertIsNone(rows[1]["status"])

    def test_conflicting_duplicate_fails(self):
        rows = {}
        retain_latest(rows, normalize(event(), "orders", "one"), "orders")
        with self.assertRaisesRegex(ValueError, "conflicting"):
            retain_latest(rows, normalize(event(status="paid"), "orders", "two"), "orders")

    def test_tombstone_is_not_a_second_delete(self):
        raw = event()
        raw["value"] = {"schema": {}, "payload": None}
        self.assertIsNone(normalize(raw, "orders", "one"))

    def test_bad_identity_partition_currency_lsn_and_schema_fail(self):
        cases = []
        raw = event(); raw["value"]["after"]["id"] = 2; cases.append(raw)
        raw = event(); raw["kafka"]["partition"] = 1; cases.append(raw)
        cases += [event(currency="EUR"), event(lsn=None), event(unknown_column="new"), event(status="broken")]
        for raw in cases:
            with self.subTest(raw=raw), self.assertRaises((ValueError, TypeError)):
                normalize(raw, "orders", "one")

    def test_decimal_and_generated_total(self):
        raw = event(table="order_items")
        raw["value"]["after"] = {"id": 1, "order_id": 1, "product_id": 1, "quantity": 3, "unit_price": "0.10", "line_total": None}
        self.assertEqual(normalize(raw, "order_items", "one")["line_total"], Decimal("0.30"))
        raw["value"]["after"]["line_total"] = "0.31"
        with self.assertRaises(ValueError):
            normalize(raw, "order_items", "one")
        raw["value"]["after"].update(line_total=None, unit_price="0.101")
        with self.assertRaises(ValueError):
            normalize(raw, "order_items", "one")

    def test_timestamp_requires_timezone(self):
        with self.assertRaises(ValueError):
            normalize(event(created_at="2026-11-11T10:00:00"), "orders", "one")


if __name__ == "__main__":
    unittest.main()
