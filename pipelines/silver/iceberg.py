"""Iceberg MERGE logic. Durable tombstones and current rows use separate tables."""

from pipelines.silver.contracts import TABLES, META, primary_key


def initialize(spark, namespace):
    for ns in (namespace, namespace + "_state"):
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS lake.{ns}")
        for table, columns in TABLES.items():
            ddl = ", ".join(f"`{name}` {kind}" for name, kind in (columns | META).items())
            spark.sql(f"CREATE TABLE IF NOT EXISTS lake.{ns}.{table} ({ddl}) USING iceberg TBLPROPERTIES ('format-version'='2')")


def merge_changes(spark, namespace, table, rows):
    if not rows:
        return
    schema = ", ".join(f"`{name}` {kind}" for name, kind in (TABLES[table] | META).items())
    frame = spark.createDataFrame(list(rows.values()), schema=schema)
    frame.createOrReplaceTempView("incoming_changes")
    pk = primary_key(table)
    target = f"lake.{namespace}_state.{table}"
    # Compare the entire durable source ordering tuple, never processing time.
    equal = " AND ".join(f"s.{c} = t.{c}" for c in ("_lsn", "_live", "_offset"))
    conflicts = spark.sql(f"SELECT s.{pk} FROM incoming_changes s JOIN {target} t ON s.{pk}=t.{pk} WHERE {equal} AND s._event_hash <> t._event_hash LIMIT 1").collect()
    if conflicts:
        raise ValueError(f"conflicting committed source position for {table}: {conflicts[0][0]}")
    newer = "s._lsn > t._lsn OR (s._lsn=t._lsn AND s._live>t._live) OR (s._lsn=t._lsn AND s._live=t._live AND s._offset>t._offset)"
    spark.sql(f"""MERGE INTO {target} t USING incoming_changes s ON t.{pk}=s.{pk}
        WHEN MATCHED AND ({newer}) THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *""")


def publish_current(spark, namespace, table):
    pk = primary_key(table)
    # Reconcile from all durable state, even on an empty input/recovery run.
    spark.sql(f"""MERGE INTO lake.{namespace}.{table} t
        USING lake.{namespace}_state.{table} s ON t.{pk}=s.{pk}
        WHEN MATCHED AND s._is_deleted THEN DELETE
        WHEN MATCHED AND s._event_hash <> t._event_hash THEN UPDATE SET *
        WHEN NOT MATCHED AND NOT s._is_deleted THEN INSERT *""")
