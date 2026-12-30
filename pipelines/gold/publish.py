"""Publish DuckDB Gold tables to PostgreSQL for BI tools without DuckDB drivers."""

import os
from pathlib import Path

import duckdb
import psycopg
from psycopg import sql


TABLES = (
    "dim_customers",
    "dim_products",
    "dim_dates",
    "fact_orders",
    "fact_order_items",
    "customer_features",
    "customer_segments",
    "gold_metrics",
    "customer_recommendations",
    "customer_segment_history",
    "customer_snapshot",
)


def main():
    database = Path(os.environ.get("GOLD_DB_PATH", "/data/gold.duckdb"))
    source = duckdb.connect(str(database), read_only=True)
    target = psycopg.connect(
        host=os.environ.get("PGHOST", "gold-serving"),
        port=int(os.environ.get("PGPORT", "5432")),
        dbname=os.environ.get("PGDATABASE", "gold"),
        user=os.environ.get("PGUSER", "gold"),
        password=os.environ.get("PGPASSWORD", "gold_dev_password"),
    )
    try:
        with target.cursor() as cursor:
            for table in TABLES:
                description = source.sql(f"select * from main.{table} limit 0").description
                columns = [column[0] for column in description]
                rows = source.sql(f"select * from main.{table}").fetchall()
                cursor.execute(sql.SQL("drop table if exists {}").format(sql.Identifier(table)))
                definitions = sql.SQL(", ").join(
                    sql.SQL("{} text").format(sql.Identifier(column)) for column in columns
                )
                cursor.execute(
                    sql.SQL("create table {} ({})").format(sql.Identifier(table), definitions)
                )
                if rows:
                    placeholders = sql.SQL(", ").join(sql.Placeholder() for _ in columns)
                    cursor.executemany(
                        sql.SQL("insert into {} values ({})").format(
                            sql.Identifier(table), placeholders
                        ),
                        [[None if value is None else str(value) for value in row] for row in rows],
                    )
        target.commit()
    finally:
        target.close()
        source.close()


if __name__ == "__main__":
    main()
