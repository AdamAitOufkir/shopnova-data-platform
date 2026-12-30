"""Isolated integration evidence: Spark MERGE, replay, delete, recovery, time travel.

Run in the Silver image. Uses a unique namespace; drops only its own test tables.
"""

from io import BytesIO
import json
import os
import uuid

from minio import Minio
from pipelines.silver.contracts import TABLES, normalize
from pipelines.silver.iceberg import initialize, merge_changes, publish_current
from pipelines.silver.runtime import spark_session
from pipelines.silver.silver_job import run
from tests.test_silver_contracts import event


def main():
    namespace = "verify_" + uuid.uuid4().hex[:12]
    bucket = "shopnova-verify-" + uuid.uuid4().hex[:12]
    client = Minio(os.environ.get("MINIO_ENDPOINT", "minio:9000"), access_key=os.environ.get("MINIO_ACCESS_KEY", "minioadmin"), secret_key=os.environ.get("MINIO_SECRET_KEY", "minioadmin"), secure=False)
    client.make_bucket(bucket)
    os.environ["SILVER_BUCKET"] = bucket
    spark = spark_session()
    try:
        initialize(spark, namespace)
        current = f"lake.{namespace}.orders"
        state = f"lake.{namespace}_state.orders"

        def merge(raw):
            row = normalize(raw, "orders", "verify")
            merge_changes(spark, namespace, "orders", {row["id"]: row})

        merge(event())
        publish_current(spark, namespace, "orders")
        first = spark.sql(f"SELECT snapshot_id FROM {current}.snapshots ORDER BY committed_at DESC").first()[0]
        merge(event(lsn=200, offset=2, status="paid"))
        publish_current(spark, namespace, "orders")
        assert spark.table(current).first().status == "paid"
        assert spark.sql(f"SELECT status FROM {current} VERSION AS OF {first}").first().status == "created"
        print("PASS: actual Iceberg update and time travel", flush=True)
        merge(event())
        merge(event(lsn=200, offset=2, status="paid"))
        publish_current(spark, namespace, "orders")
        assert spark.table(current).count() == 1 and spark.table(current).first().status == "paid"
        print("PASS: repeated and older changes preserve the latest state", flush=True)
        try:
            merge(event(lsn=200, offset=2, status="cancelled"))
        except ValueError:
            print("PASS: conflicting committed source position rejected", flush=True)
        else:
            raise AssertionError("ambiguous source version was accepted")
        merge(event(op="d", lsn=300, offset=3))
        # Simulate a process stopping after the durable-state commit, before publication.
        assert spark.table(current).count() == 1
        assert spark.table(state).first()._is_deleted
        publish_current(spark, namespace, "orders")
        merge(event(lsn=200, offset=2, status="paid"))
        publish_current(spark, namespace, "orders")
        assert spark.table(current).count() == 0
        print("PASS: partial-commit recovery and no resurrection after delete", flush=True)
        # Test the full object reader, quarantine, multi-batch replay and rebuild.
        records = [event(identity=2), event(identity=2, lsn=200, offset=2, status="paid"), event(identity=2), event(identity=3, lsn=300, offset=3), event(identity=3, lsn=400, offset=4, op="d")]
        for n, raw in enumerate(records):
            data = json.dumps(raw).encode()
            client.put_object(bucket, f"cdc/shopnova.shopnova.orders/date=test/{n}.json", BytesIO(data), len(data))
        client.put_object(bucket, "cdc/shopnova.shopnova.orders/date=test/bad.json", BytesIO(b"not json"), 8)
        counts = run(spark, client, bucket, bucket, namespace, 2)
        assert counts["quarantined"] == 1
        expected = [(2, "paid")]
        assert [(r.id, r.status) for r in spark.table(current).collect()] == expected
        run(spark, client, bucket, bucket, namespace, 2)
        assert [(r.id, r.status) for r in spark.table(current).collect()] == expected
        for ns in (namespace, namespace + "_state"):
            for table in TABLES:
                spark.sql(f"DROP TABLE lake.{ns}.{table} PURGE")
        run(spark, client, bucket, bucket, namespace, 2)
        assert [(r.id, r.status) for r in spark.table(current).collect()] == expected
        print("PASS: Bronze reader, quarantine, batch boundaries, run twice and rebuild", flush=True)
    finally:
        for ns in (namespace, namespace + "_state"):
            for table in TABLES:
                spark.sql(f"DROP TABLE IF EXISTS lake.{ns}.{table} PURGE")
            spark.sql(f"DROP NAMESPACE IF EXISTS lake.{ns}")
        spark.stop()
        for obj in client.list_objects(bucket, recursive=True):
            client.remove_object(bucket, obj.object_name)
        client.remove_bucket(bucket)


if __name__ == "__main__":
    main()
