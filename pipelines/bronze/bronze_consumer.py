"""Persist Debezium Kafka records as deterministic JSON objects in MinIO."""

import argparse
import json
import os
from datetime import datetime, timezone

from kafka import KafkaConsumer
from kafka.structs import OffsetAndMetadata, TopicPartition
from minio import Minio
from minio.error import S3Error


def decode_value(value):
    """Kafka delete tombstones are a null byte value, not JSON bytes."""
    return None if value is None else json.loads(value.decode("utf-8"))


def object_name(record):
    day = datetime.now(timezone.utc).date().isoformat()
    topic = record.topic.replace("/", "_")
    return f"cdc/{topic}/date={day}/partition={record.partition}/offset={record.offset}.json"


def persist_record(client, consumer, bucket, record, after_write=None):
    """Persist one raw record before acknowledging only its own next offset."""
    from io import BytesIO

    name = object_name(record)
    payload = {
        "kafka": {"topic": record.topic, "partition": record.partition, "offset": record.offset},
        "key": record.key,
        "value": record.value,
        "ingested_at": datetime.now(timezone.utc).isoformat(),
    }
    data = json.dumps(payload, separators=(",", ":"), sort_keys=True).encode()
    try:
        client.stat_object(bucket, name)
    except S3Error as exc:
        if exc.code != "NoSuchKey":
            raise
        client.put_object(bucket, name, BytesIO(data), len(data), content_type="application/json")
    if after_write:
        after_write()
    consumer.commit({TopicPartition(record.topic, record.partition): OffsetAndMetadata(record.offset + 1, "", -1)})
    return name


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "kafka:9094"))
    parser.add_argument("--group", default=os.environ.get("KAFKA_GROUP", "shopnova-bronze"))
    parser.add_argument("--topic", action="append", required=True)
    parser.add_argument("--endpoint", default=os.environ.get("MINIO_ENDPOINT", "minio:9000"))
    parser.add_argument("--access-key", default=os.environ.get("MINIO_ACCESS_KEY", "minioadmin"))
    parser.add_argument("--secret-key", default=os.environ.get("MINIO_SECRET_KEY", "minioadmin"))
    parser.add_argument("--bucket", default=os.environ.get("MINIO_BUCKET", "shopnova-bronze"))
    parser.add_argument("--max-messages", type=int, default=0)
    parser.add_argument("--fail-after-write", action="store_true", help="Fault injection for recovery tests: exit after the first object write, before Kafka acknowledgement; use an isolated group/bucket")
    args = parser.parse_args()

    client = Minio(args.endpoint, access_key=args.access_key, secret_key=args.secret_key, secure=False)
    if not client.bucket_exists(args.bucket):
        client.make_bucket(args.bucket)
    consumer = KafkaConsumer(
        *args.topic,
        bootstrap_servers=args.bootstrap,
        group_id=args.group,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        value_deserializer=decode_value,
        key_deserializer=lambda value: None if value is None else value.decode("utf-8"),
    )
    processed = 0
    for record in consumer:
        def fail():
            print("Controlled exit after durable object write, before offset acknowledgement", flush=True)
            os._exit(75)

        name = persist_record(client, consumer, args.bucket, record, after_write=fail if args.fail_after_write else None)
        processed += 1
        print(json.dumps({"bucket": args.bucket, "object": name, "offset": record.offset}), flush=True)
        if args.max_messages and processed >= args.max_messages:
            break
    consumer.close()


if __name__ == "__main__":
    main()
