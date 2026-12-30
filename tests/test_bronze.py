"""Durable object/offset boundary: failures must never acknowledge missing evidence."""

from types import SimpleNamespace
import unittest
from unittest.mock import Mock

from kafka.structs import TopicPartition
from minio.error import S3Error
from pipelines.bronze.bronze_consumer import decode_value, persist_record


def missing():
    return S3Error(response=None, code='NoSuchKey', message='absent', resource='resource', request_id='request', host_id='host')


class BronzeCommitTests(unittest.TestCase):
    def setUp(self):
        self.client, self.consumer = Mock(), Mock()
        self.record = SimpleNamespace(topic='orders', partition=0, offset=7, key='{"id":1}', value={'op': 'c'})
        self.client.stat_object.side_effect = missing()

    def test_null_kafka_tombstone_is_retained_and_acknowledged(self):
        self.assertIsNone(decode_value(None))
        self.assertIsNone(decode_value(b'null'))
        self.assertEqual(decode_value(b'{"op":"d"}'), {"op": "d"})
        self.record.value = decode_value(None)
        persist_record(self.client, self.consumer, 'test', self.record)
        written = self.client.put_object.call_args.args[2].getvalue()
        self.assertIn(b'"value":null', written)
        self.consumer.commit.assert_called_once()

    def test_failed_object_write_does_not_commit(self):
        self.client.put_object.side_effect = OSError('storage unavailable')
        with self.assertRaises(OSError):
            persist_record(self.client, self.consumer, 'test', self.record)
        self.consumer.commit.assert_not_called()

    def test_crash_boundary_leaves_durable_object_unacknowledged(self):
        def crash():
            raise RuntimeError('stopped after write')
        with self.assertRaises(RuntimeError):
            persist_record(self.client, self.consumer, 'test', self.record, after_write=crash)
        self.client.put_object.assert_called_once()
        self.consumer.commit.assert_not_called()

    def test_retry_does_not_overwrite_and_commits_only_written_partition(self):
        self.client.stat_object.side_effect = None
        persist_record(self.client, self.consumer, 'test', self.record)
        self.client.put_object.assert_not_called()
        committed = self.consumer.commit.call_args.args[0]
        self.assertEqual(set(committed), {TopicPartition('orders', 0)})
        self.assertEqual(committed[TopicPartition('orders', 0)].offset, 8)

    def test_write_precedes_acknowledgement(self):
        order = []
        self.client.put_object.side_effect = lambda *a, **kw: order.append('write')
        self.consumer.commit.side_effect = lambda *a, **kw: order.append('commit')
        persist_record(self.client, self.consumer, 'test', self.record)
        self.assertEqual(order, ['write', 'commit'])


if __name__ == '__main__':
    unittest.main()
