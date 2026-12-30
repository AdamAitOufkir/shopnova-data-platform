"""Actual process exit between durable Bronze write and Kafka commit, then restart."""

import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import uuid

from kafka import KafkaConsumer, KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.structs import TopicPartition
from minio import Minio


def run(output):
    tag = uuid.uuid4().hex[:16]
    topic, group, bucket = 'shopnova.bronze-verify.' + tag, 'bronze-verify-' + tag, 'bronze-verify-' + tag
    bootstrap = os.environ.get('KAFKA_BOOTSTRAP', 'kafka:9094')
    client = Minio(os.environ.get('MINIO_ENDPOINT', 'minio:9000'), access_key=os.environ.get('MINIO_ACCESS_KEY', 'minioadmin'), secret_key=os.environ.get('MINIO_SECRET_KEY', 'minioadmin'), secure=False)
    admin = KafkaAdminClient(bootstrap_servers=bootstrap)
    producer = consumer = None
    client.make_bucket(bucket)
    try:
        admin.create_topics([NewTopic(topic, num_partitions=1, replication_factor=1)])
        producer = KafkaProducer(bootstrap_servers=bootstrap, acks='all')
        record = producer.send(topic, key=b'{"id":1}', value=b'{"operation":"durable-write-test"}').get(timeout=20)
        command = [sys.executable, 'pipelines/bronze/bronze_consumer.py', '--topic', topic, '--group', group, '--bucket', bucket, '--max-messages', '1']
        interrupted = subprocess.run(command + ['--fail-after-write'], capture_output=True, text=True, timeout=90)
        assert interrupted.returncode == 75, interrupted.stderr
        objects = list(client.list_objects(bucket, recursive=True))
        assert len(objects) == 1
        response = client.get_object(bucket, objects[0].object_name)
        try:
            original = response.read()
        finally:
            response.close(); response.release_conn()
        consumer = KafkaConsumer(bootstrap_servers=bootstrap, group_id=group, enable_auto_commit=False)
        partition = TopicPartition(topic, record.partition)
        consumer.assign([partition])
        assert consumer.committed(partition) is None
        restarted = subprocess.run(command, capture_output=True, text=True, timeout=90)
        assert restarted.returncode == 0, restarted.stderr
        assert consumer.committed(partition) == record.offset + 1
        response = client.get_object(bucket, objects[0].object_name)
        try:
            assert response.read() == original
        finally:
            response.close(); response.release_conn()
        result = {'topic': topic, 'group': group, 'crash_exit_code': interrupted.returncode, 'restart_exit_code': restarted.returncode, 'committed_next_offset': consumer.committed(partition), 'original_object_unchanged': True, 'objects_after_retry': len(list(client.list_objects(bucket, recursive=True)))}
        path = Path(output)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(result, indent=2) + '\n')
        print(json.dumps({'PASS': 'real Bronze process interruption, durable raw evidence and safe restart', 'evidence': result}), flush=True)
        return result
    finally:
        if consumer: consumer.close()
        if producer: producer.close()
        admin.delete_topics([topic])
        admin.delete_consumer_groups([group])
        admin.close()
        for obj in client.list_objects(bucket, recursive=True):
            client.remove_object(bucket, obj.object_name)
        client.remove_bucket(bucket)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', default='/tmp/shopnova-bronze-restart.json')
    run(parser.parse_args().output)


if __name__ == '__main__':
    main()
