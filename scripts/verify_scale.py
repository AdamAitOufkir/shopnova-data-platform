"""Run a bounded source-volume check for the simulator and report counts."""

import argparse
import os

import psycopg


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--customers", type=int, default=5000)
    parser.add_argument("--products", type=int, default=200)
    args = parser.parse_args()
    connection = psycopg.connect(
        host=os.environ.get("PGHOST", "127.0.0.1"),
        port=int(os.environ.get("PGPORT", "5433")),
        dbname=os.environ.get("PGDATABASE", "shopnova"),
        user=os.environ.get("PGUSER", "shopnova"),
        password=os.environ.get("PGPASSWORD", "shopnova_dev_password"),
    )
    try:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                select
                    (select count(*) from shopnova.customers),
                    (select count(*) from shopnova.products),
                    (select count(*) from shopnova.orders)
                """
            )
            customers, products, orders = cursor.fetchone()
        print(
            f"customers={customers} (target={args.customers}), "
            f"products={products} (target={args.products}), orders={orders}"
        )
        if customers < args.customers or products < args.products:
            raise SystemExit("scale target not reached; run the simulator/importer first")
    finally:
        connection.close()


if __name__ == "__main__":
    main()
