"""Source and CDC probes used by scripts/verify_platform.py; run in the app image."""

import argparse
from collections import Counter
import hashlib
from html.parser import HTMLParser
from http.cookiejar import CookieJar
import json
import os
from pathlib import Path
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

from kafka import KafkaConsumer
from kafka.structs import TopicPartition
from minio import Minio
import psycopg
from psycopg.rows import dict_row
from pipelines.silver.contracts import TABLES, primary_key, unwrap


class Inputs(HTMLParser):
    def __init__(self, text):
        super().__init__()
        self.values = {}
        self.feed(text)

    def handle_starttag(self, tag, attrs):
        values = dict(attrs)
        if tag == 'input' and 'name' in values:
            self.values[values['name']] = values.get('value', '')


def write_json(path, data):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=2, sort_keys=True, default=str) + '\n')


def snapshot(path):
    tables = {}
    with psycopg.connect('', row_factory=dict_row) as conn:
        for table in TABLES:
            tables[table] = conn.execute(f'SELECT * FROM shopnova.{table} ORDER BY {primary_key(table)}').fetchall()
    hashes = {t: hashlib.sha256(json.dumps(rows, sort_keys=True, default=str).encode()).hexdigest() for t, rows in tables.items()}
    result = {'tables': tables, 'hashes': hashes, 'counts': {t: len(rows) for t, rows in tables.items()}}
    write_json(path, result)
    print(json.dumps({'source_counts': result['counts'], 'source_hashes': hashes}))
    return result


def http(opener, path, payload=None, form=False, expected=200):
    headers = {}
    if payload is not None:
        data = urllib.parse.urlencode(payload).encode() if form else json.dumps(payload).encode()
        headers['Content-Type'] = 'application/x-www-form-urlencoded' if form else 'application/json'
    else:
        data = None
    base = os.environ.get('APP_BASE_URL', 'http://127.0.0.1:8000')
    request = urllib.request.Request(base + path, data=data, headers=headers)
    try:
        response = opener.open(request, timeout=20)
    except urllib.error.HTTPError as error:
        response = error
    body = response.read().decode()
    assert response.status == expected, (path, response.status, body[:500])
    return response.geturl(), json.loads(body) if response.headers.get_content_type() == 'application/json' else body


def refresh_fixture(fixture):
    with psycopg.connect('', row_factory=dict_row) as conn:
        fixture['keys'] = {
            'customers': [fixture['customer_id']], 'products': [fixture['product_id']],
            'orders': [fixture['order_id']], 'order_delivery': [fixture['order_id']],
            'order_items': [r['id'] for r in conn.execute('SELECT id FROM shopnova.order_items WHERE order_id=%s', (fixture['order_id'],))],
            'order_status_history': [r['id'] for r in conn.execute('SELECT id FROM shopnova.order_status_history WHERE order_id=%s', (fixture['order_id'],))],
        }
    return fixture


def create(path):
    tag = uuid.uuid4().hex
    opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(CookieJar()))
    _, product = http(opener, '/api/products', {'name': 'Platform verification product', 'sku': 'VERIFY-' + tag, 'price': '12.34'}, expected=201)
    _, customer = http(opener, '/api/customers', {'name': 'Platform verification customer', 'email': tag + '@verification.shopnova.test'}, expected=201)
    _, html = http(opener, f"/products/{product['id']}")
    csrf = Inputs(html).values['csrf_token']
    http(opener, '/cart', {'csrf_token': csrf, 'product_id': product['id'], 'quantity': '2', 'destination': 'cart'}, form=True)
    _, html = http(opener, '/checkout')
    inputs = Inputs(html).values
    order_url, _ = http(opener, '/checkout', {'csrf_token': csrf, 'request_key': inputs['request_key'], 'name': 'Platform verification recipient', 'email': customer['email'], 'address': '12 Verification Street', 'city': 'Casablanca', 'postal_code': '20000', 'country': 'Morocco'}, form=True)
    order_id = int(urllib.parse.urlsplit(order_url).path.rsplit('/', 1)[1])
    _, order = http(opener, f'/api/orders/{order_id}')
    assert order['status'] == 'created' and order['total'] == '24.68'
    # Storefront order tracking is scoped to that browser cookie.
    http(urllib.request.build_opener(), f'/orders/{order_id}', expected=404)
    http(opener, f'/api/orders/{order_id}/status', {'status': 'shipped'}, expected=409)
    retry = {'customer_id': customer['id'], 'request_key': inputs['request_key'], 'items': [{'product_id': product['id'], 'quantity': 2}]}
    _, repeated = http(opener, '/api/orders', retry)
    assert repeated['id'] == order_id
    retry['items'][0]['quantity'] = 3
    http(opener, '/api/orders', retry, expected=409)
    fixture = refresh_fixture({'tag': tag, 'customer_id': customer['id'], 'product_id': product['id'], 'product_sku': product['sku'], 'order_id': order_id, 'request_key': inputs['request_key'], 'total': '24.68'})
    write_json(path, fixture)
    write_json(Path(path).with_name('fixture-' + tag + '.json'), fixture)
    print(json.dumps({'PASS': 'HTTP storefront checkout, delivery, browser ownership, valid transition and command retry', 'fixture': fixture}))


def update(path, status):
    fixture = json.loads(Path(path).read_text())
    opener = urllib.request.build_opener()
    _, order = http(opener, f"/api/orders/{fixture['order_id']}/status", {'status': status})
    assert order['status'] == status
    write_json(path, refresh_fixture(fixture))
    print(json.dumps({'PASS': 'live HTTP status update', 'order_id': order['id'], 'status': status}))


def delete(path):
    fixture = json.loads(Path(path).read_text())
    with psycopg.connect('') as conn:
        assert conn.execute('SELECT email FROM shopnova.customers WHERE id=%s', (fixture['customer_id'],)).fetchone()[0] == fixture['tag'] + '@verification.shopnova.test'
        assert conn.execute('SELECT sku FROM shopnova.products WHERE id=%s', (fixture['product_id'],)).fetchone()[0] == fixture.get('product_sku', 'VERIFY-' + fixture['tag'].upper())
        assert conn.execute('SELECT customer_id FROM shopnova.orders WHERE id=%s', (fixture['order_id'],)).fetchone()[0] == fixture['customer_id']
        for table in ('order_delivery', 'order_status_history', 'order_items'):
            conn.execute(f'DELETE FROM shopnova.{table} WHERE order_id=%s', (fixture['order_id'],))
        conn.execute('DELETE FROM shopnova.orders WHERE id=%s', (fixture['order_id'],))
        conn.execute('DELETE FROM shopnova.customers WHERE id=%s', (fixture['customer_id'],))
        conn.execute('DELETE FROM shopnova.products WHERE id=%s', (fixture['product_id'],))
    print(json.dumps({'PASS': 'removed only this verification fixture', 'order_id': fixture['order_id']}))


def kafka_events(fixture):
    events = []
    consumer = KafkaConsumer(bootstrap_servers=os.environ.get('KAFKA_BOOTSTRAP', 'kafka:9094'), enable_auto_commit=False, group_id=None, request_timeout_ms=15000)
    try:
        for table in TABLES:
            partition = TopicPartition('shopnova.shopnova.' + table, 0)
            consumer.assign([partition])
            # Resolve the retained beginning explicitly: position() before poll
            # can wait indefinitely while seek_to_beginning is still pending.
            beginning = consumer.beginning_offsets([partition])[partition]
            consumer.seek(partition, beginning)
            end = consumer.end_offsets([partition])[partition]
            deadline = time.monotonic() + 30
            while consumer.position(partition) < end:
                assert time.monotonic() < deadline, ('Kafka read timeout', table)
                for records in consumer.poll(timeout_ms=500).values():
                    for record in records:
                        key = unwrap(json.loads(record.key)) if record.key else {}
                        if key.get(primary_key(table)) in fixture['keys'][table]:
                            value = None if record.value is None else unwrap(json.loads(record.value))
                            events.append({'table': table, 'kafka': {'topic': record.topic, 'partition': record.partition, 'offset': record.offset}, 'key': key, 'value': value})
    finally:
        consumer.close()
    return events


def capture(path, output, status):
    fixture = json.loads(Path(path).read_text())
    client = Minio(os.environ.get('MINIO_ENDPOINT', 'minio:9000'), access_key=os.environ.get('MINIO_ACCESS_KEY', 'minioadmin'), secret_key=os.environ.get('MINIO_SECRET_KEY', 'minioadmin'), secure=False)
    bucket = os.environ.get('MINIO_BUCKET', 'shopnova-bronze')
    deadline = time.monotonic() + 90
    while True:
        events = kafka_events(fixture)
        order_events = [e for e in events if e['table'] == 'orders' and e['value'] is not None]
        ready = bool(order_events) and (order_events[-1]['value']['op'] == 'd' if status == 'deleted' else (order_events[-1]['value'].get('after') or {}).get('status') == status)
        observed = {(e['table'], e['key'].get(primary_key(e['table']))) for e in events}
        ready = ready and all((table, key) in observed for table in TABLES for key in fixture['keys'][table])
        if status == 'deleted':
            deleted = {(e['table'], e['key'].get(primary_key(e['table']))) for e in events if e['value'] and e['value']['op'] == 'd'}
            tombstones = {(e['table'], e['key'].get(primary_key(e['table']))) for e in events if e['value'] is None}
            ready = ready and all((table, key) in deleted and (table, key) in tombstones for table in TABLES for key in fixture['keys'][table])
        if ready:
            expected = {(e['kafka']['topic'], e['kafka']['partition'], e['kafka']['offset']): e for e in events}
            found = {}
            for table in TABLES:
                for obj in client.list_objects(bucket, prefix='cdc/shopnova.shopnova.' + table + '/', recursive=True):
                    # Object path gives an inexpensive filter, but validate retained Kafka identity/content too.
                    try:
                        offset = int(obj.object_name.rsplit('offset=', 1)[1].removesuffix('.json'))
                        partition = int(obj.object_name.split('/partition=', 1)[1].split('/')[0])
                    except (ValueError, IndexError):
                        continue
                    identity = ('shopnova.shopnova.' + table, partition, offset)
                    if identity not in expected:
                        continue
                    response = client.get_object(bucket, obj.object_name)
                    try:
                        raw = json.load(response)
                    finally:
                        response.close(); response.release_conn()
                    assert raw['kafka'] == expected[identity]['kafka']
                    assert unwrap(raw['value']) == expected[identity]['value']
                    found[identity] = obj.object_name
            if expected.keys() <= found.keys():
                break
        assert time.monotonic() < deadline, 'CDC/Bronze did not capture the fixture before timeout'
        time.sleep(1)
    assert {e['table'] for e in events} == set(TABLES)
    if status == 'deleted':
        assert {e['table'] for e in events if e['value'] and e['value']['op'] == 'd'} == set(TABLES)
    else:
        assert all(e['value']['source'].get('lsn') is not None for e in events if e['value'])
    result = {'order_id': fixture['order_id'], 'status': status, 'events': events, 'bronze_objects': list(found.values()), 'operations': dict(Counter(e['value']['op'] if e['value'] else 'tombstone' for e in events))}
    write_json(output, result)
    print(json.dumps({'PASS': 'same fixture and raw content in all six Kafka topics and Bronze', 'order_id': fixture['order_id'], 'status': status, 'events': len(events), 'operations': result['operations']}))


def wal_state(output):
    with psycopg.connect('', row_factory=dict_row) as conn:
        state = conn.execute("SELECT slot_name,active,restart_lsn::text,confirmed_flush_lsn::text,pg_wal_lsn_diff(pg_current_wal_lsn(),restart_lsn)::bigint AS retained_bytes FROM pg_replication_slots WHERE slot_name='shopnova_debezium_slot'").fetchone()
        assert state
    write_json(output, state)
    print(json.dumps({'replication_slot': state}))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=['snapshot', 'create', 'update', 'delete', 'capture', 'wal-state'])
    parser.add_argument('--fixture', default='/tmp/shopnova-platform-fixture.json')
    parser.add_argument('--output', default='/tmp/shopnova-platform-source.json')
    parser.add_argument('--status', default='paid')
    args = parser.parse_args()
    if args.action == 'snapshot': snapshot(args.output)
    elif args.action == 'create': create(args.fixture)
    elif args.action == 'update': update(args.fixture, args.status)
    elif args.action == 'delete': delete(args.fixture)
    elif args.action == 'wal-state': wal_state(args.output)
    else: capture(args.fixture, args.output, args.status)


if __name__ == '__main__':
    main()
