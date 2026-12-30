"""Compare every source column against current Silver at a quiet source cutoff."""

import argparse
from datetime import datetime
from decimal import Decimal
import json
from pathlib import Path

from pipelines.silver.contracts import TABLES, normalize, primary_key
from pipelines.silver.runtime import spark_session


def run(source, output, fixture_path=None, status=None, historical_snapshot=None, namespace='silver', cleanup=False):
    source = json.loads(Path(source).read_text())
    fixture = json.loads(Path(fixture_path).read_text()) if fixture_path else None
    spark = spark_session()
    evidence = {'namespace': namespace, 'tables': {}}
    try:
        for table, columns in TABLES.items():
            pk = primary_key(table)
            expected = {}
            for offset, row in enumerate(source['tables'][table]):
                normalized = normalize({'kafka': {'topic': 'shopnova.shopnova.' + table, 'partition': 0, 'offset': offset}, 'key': {pk: row[pk]}, 'value': {'op': 'r', 'source': {'db': 'shopnova', 'schema': 'shopnova', 'table': table, 'lsn': 0}, 'after': row}}, table, 'source-snapshot')
                expected[row[pk]] = {name: value.replace(tzinfo=None) if isinstance(value, datetime) else value for name, value in normalized.items() if name in columns}
            records = spark.table(f'lake.{namespace}.{table}').select(*columns).collect()
            actual = {r[pk]: r.asDict() for r in records}
            assert len(records) == len(actual), f'duplicate current primary key: {table}'
            assert actual == expected, {'table': table, 'missing_keys': sorted(expected.keys()-actual.keys()), 'extra_keys': sorted(actual.keys()-expected.keys()), 'different_keys': sorted(k for k in actual.keys() & expected.keys() if actual[k] != expected[k])}
            evidence['tables'][table] = {'rows': len(records), 'all_source_columns_equal': True}
            if fixture and status == 'deleted':
                for key in fixture['keys'][table]:
                    assert key not in actual
                    state = spark.table(f'lake.{namespace}_state.{table}').filter(f'{pk}={key}').first()
                    assert state and state['_is_deleted'], (table, key, 'missing durable deletion marker')
        if fixture and status != 'deleted':
            order = spark.table(f'lake.{namespace}.orders').filter(f"id={fixture['order_id']}").first()
            assert order.status == status
            delivery = spark.table(f'lake.{namespace}.order_delivery').filter(f"order_id={fixture['order_id']}").first()
            assert delivery.city == 'Casablanca'
            total = spark.sql(f"SELECT sum(line_total) FROM lake.{namespace}.order_items WHERE order_id={fixture['order_id']}").first()[0]
            assert total == Decimal(fixture['total'])
        snapshot = spark.sql(f'SELECT snapshot_id FROM lake.{namespace}.orders.snapshots ORDER BY committed_at DESC,snapshot_id DESC LIMIT 1').first()[0]
        evidence['orders_snapshot'] = snapshot
        if historical_snapshot:
            old = spark.sql(f"SELECT status FROM lake.{namespace}.orders VERSION AS OF {int(historical_snapshot)} WHERE id={fixture['order_id']}").first()
            assert old and old.status == 'created'
            evidence['historical_created_order'] = {'snapshot_id': int(historical_snapshot), 'order_id': fixture['order_id'], 'status': old.status}
        evidence['valid_paid_revenue'] = str(spark.sql(f"SELECT coalesce(sum(i.line_total),0) FROM lake.{namespace}.orders o JOIN lake.{namespace}.order_items i ON o.id=i.order_id WHERE o.status IN ('paid','shipped')").first()[0])
        print(json.dumps({'PASS': 'every current source column equals Silver; identity, deletes and cutoff checked', 'evidence': evidence}), flush=True)
    finally:
        if cleanup:
            assert namespace.startswith('platform_replay_'), 'refusing to clean a non-test namespace'
            for ns in (namespace, namespace + '_state'):
                for table in TABLES:
                    spark.sql(f'DROP TABLE IF EXISTS lake.{ns}.{table} PURGE')
                spark.sql(f'DROP NAMESPACE IF EXISTS lake.{ns}')
        spark.stop()
    path = Path(output)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(evidence, indent=2) + '\n')
    return evidence


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source', required=True)
    parser.add_argument('--output', required=True)
    parser.add_argument('--fixture')
    parser.add_argument('--status')
    parser.add_argument('--historical-snapshot', type=int)
    parser.add_argument('--namespace', default='silver')
    parser.add_argument('--cleanup', action='store_true', help='Remove only a platform_replay_ test namespace after checking')
    args = parser.parse_args()
    if not args.namespace.replace('_','').isalnum():
        parser.error('invalid namespace')
    if args.cleanup and not args.namespace.startswith('platform_replay_'):
        parser.error('cleanup requires a platform_replay_ namespace')
    run(args.source, args.output, args.fixture, args.status, args.historical_snapshot, args.namespace, args.cleanup)


if __name__ == '__main__':
    main()
