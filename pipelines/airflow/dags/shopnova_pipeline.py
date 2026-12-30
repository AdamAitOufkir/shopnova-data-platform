import os
from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator


# "docker compose" by default; docker-compose.yml passes COMPOSE_CMD into the container.
COMPOSE = os.environ.get("COMPOSE_CMD", "docker compose")

with DAG(
    dag_id="shopnova_pipeline",
    start_date=datetime(2026, 1, 1),
    schedule="@hourly",
    catchup=False,
    max_active_runs=1,
    tags=["shopnova", "cdc", "lakehouse"],
) as dag:
    ingest_bronze = BashOperator(
        task_id="ingest_bronze",
        bash_command="test -d /opt/shopnova && echo 'Bronze consumer is continuously managed by Compose'",
    )
    process_silver = BashOperator(
        task_id="process_silver",
        bash_command=f"cd /opt/shopnova && {COMPOSE} --profile silver run --rm silver",
    )
    build_gold = BashOperator(
        task_id="build_gold",
        bash_command=f"cd /opt/shopnova && {COMPOSE} --profile gold run --rm gold",
    )
    quality = BashOperator(
        task_id="quality",
        bash_command=f"cd /opt/shopnova && {COMPOSE} --profile quality run --rm quality",
    )

    ingest_bronze >> process_silver >> build_gold >> quality
