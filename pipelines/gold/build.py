"""Export current Silver tables and build the DuckDB/dbt Gold layer."""

import os
from pathlib import Path
import shutil
import subprocess

from pipelines.silver.runtime import spark_session


TABLES = (
    "customers",
    "products",
    "orders",
    "order_items",
    "order_status_history",
    "order_delivery",
)


def export_silver(input_dir):
    if input_dir.exists():
        shutil.rmtree(input_dir)
    input_dir.mkdir(parents=True)
    spark = spark_session()
    try:
        for table in TABLES:
            target = input_dir / table
            spark.table(f"lake.silver.{table}").write.mode("overwrite").parquet(str(target))
    finally:
        spark.stop()


def main():
    input_dir = Path(os.environ.get("GOLD_INPUT_DIR", "/data/input"))
    db_path = os.environ.get("GOLD_DB_PATH", "/data/gold.duckdb")
    export_silver(input_dir)
    subprocess.run(
        [
            "dbt",
            "build",
            "--project-dir",
            "/app/dbt",
            "--profiles-dir",
            "/app/dbt",
            "--vars",
            f'{{"input_dir": "{input_dir}"}}',
            "--target",
            "local",
        ],
        check=True,
        env={**os.environ, "GOLD_DB_PATH": db_path},
    )
    subprocess.run(
        [
            "dbt",
            "snapshot",
            "--project-dir",
            "/app/dbt",
            "--profiles-dir",
            "/app/dbt",
            "--target",
            "local",
        ],
        check=True,
        env={**os.environ, "GOLD_DB_PATH": db_path},
    )
    subprocess.run(
        ["python", "-m", "pipelines.gold.cluster"],
        check=True,
        env={**os.environ, "GOLD_DB_PATH": db_path},
    )


if __name__ == "__main__":
    main()
