"""Replay retained Bronze into typed Iceberg current-state tables."""

import argparse
from collections import Counter
import hashlib
from io import BytesIO
import json
import os
import re

from minio import Minio
import psycopg

from pipelines.silver.contracts import TABLES, normalize, retain_latest
from pipelines.silver.iceberg import initialize, merge_changes, publish_current
from pipelines.silver.runtime import spark_session


def quarantine(client, bucket, name, raw, error):
    key = "quarantine/" + hashlib.sha256(name.encode() + raw).hexdigest() + ".json"
    data = json.dumps({"bronze_object": name, "error": str(error), "raw": raw.decode("utf-8", errors="replace")}, sort_keys=True).encode()
    client.put_object(bucket, key, BytesIO(data), len(data), content_type="application/json")


def run(spark, client, bronze_bucket, silver_bucket, namespace, batch_size, fail_after_state_table=None):
    initialize(spark, namespace)
    counts = Counter()
    for table in TABLES:
        rows = {}
        buffered = 0
        for obj in client.list_objects(bronze_bucket, prefix=f"cdc/shopnova.shopnova.{table}/", recursive=True):
            if not obj.object_name.endswith(".json"):
                continue
            response = client.get_object(bronze_bucket, obj.object_name)
            try:
                raw = response.read()
            finally:
                response.close()
                response.release_conn()
            counts["objects"] += 1
            try:
                change = normalize(json.loads(raw), table, obj.object_name)
                if change is None:
                    counts["tombstones"] += 1
                    continue
            except (ValueError, KeyError, TypeError, AttributeError, OverflowError, UnicodeDecodeError) as exc:
                quarantine(client, silver_bucket, obj.object_name, raw, exc)
                counts["quarantined"] += 1
                continue
            # Ambiguous versions must stop publication; silently choosing either
            # payload would make replay depend on object listing/batch order.
            try:
                retain_latest(rows, change, table)
            except ValueError as exc:
                quarantine(client, silver_bucket, obj.object_name, raw, exc)
                raise RuntimeError(str(exc)) from exc
            counts["valid_events"] += 1
            buffered += 1
            if buffered >= batch_size:
                merge_changes(spark, namespace, table, rows)
                rows, buffered = {}, 0
        merge_changes(spark, namespace, table, rows)
        if fail_after_state_table == table:
            print(f"Controlled exit after durable {table} state commit, before publication", flush=True)
            os._exit(75)
        publish_current(spark, namespace, table)
        counts[table] = spark.table(f"lake.{namespace}.{table}").count()
        print(json.dumps({"table": table, "current_rows": counts[table]}), flush=True)
    print(json.dumps({"summary": dict(counts)}, sort_keys=True), flush=True)
    return counts


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--namespace", default="silver")
    parser.add_argument("--batch-size", type=int, default=5000)
    parser.add_argument("--fail-after-state-table", choices=TABLES, help="Fault injection for recovery tests: exit after the state commit, before publication")
    parser.add_argument("--sql", help="Run inspection SQL instead of ingestion")
    args = parser.parse_args()
    if not re.fullmatch(r"[a-z][a-z0-9_]{0,47}", args.namespace) or args.namespace.endswith("_state") or args.batch_size <= 0:
        parser.error("invalid namespace or batch size")
    client = Minio(os.environ.get("MINIO_ENDPOINT", "minio:9000"), access_key=os.environ.get("MINIO_ACCESS_KEY", "minioadmin"), secret_key=os.environ.get("MINIO_SECRET_KEY", "minioadmin"), secure=False)
    silver_bucket = os.environ.get("SILVER_BUCKET", "shopnova-silver")
    spark = None
    # Held across all table commits, including repair after a partial run.
    with psycopg.connect(os.environ.get("CATALOG_DSN", ""), autocommit=True) as lock:
        if not lock.execute("SELECT pg_try_advisory_lock(73501942)").fetchone()[0]:
            raise RuntimeError("another Silver job is running; retry after it finishes")
        try:
            if not client.bucket_exists(silver_bucket):
                client.make_bucket(silver_bucket)
            spark = spark_session()
            if args.sql:
                spark.sql(args.sql).show(100, truncate=False)
                return
            counts = run(spark, client, os.environ.get("MINIO_BUCKET", "shopnova-bronze"), silver_bucket, args.namespace, args.batch_size, args.fail_after_state_table)
            if counts["quarantined"]:
                raise SystemExit(1)
        finally:
            if spark:
                spark.stop()


if __name__ == "__main__":
    main()
