# Operations

Run all commands from the repository root. Addresses and passwords below are the defaults from `.env.example`.

## Services

| Service | Address on your machine | Sign-in |
| --- | --- | --- |
| Storefront and admin | http://127.0.0.1:8000 and http://127.0.0.1:8000/admin | None |
| PostgreSQL | `127.0.0.1:5433`, database `shopnova` | `shopnova` / `shopnova_dev_password` |
| Kafka | `127.0.0.1:9092` | None |
| Kafka UI | http://127.0.0.1:8080 | None |
| Debezium API | http://127.0.0.1:8083 | None |
| MinIO console | http://127.0.0.1:9001 | `minioadmin` / `minioadmin` |
| Superset | http://127.0.0.1:8088 | `admin` / `shopnova_admin_password` |
| Airflow | http://127.0.0.1:8081 | `admin` / generated password |

`cdc-init` and `connector-init` are setup jobs. In `docker compose ps -a`, `Exited (0)` means they succeeded.

## Inspect the pipeline

**Store database:** row counts, recent orders and revenue.

```bash
docker compose exec -T postgres psql -U shopnova -d shopnova < sql/inspect.sql
```

**Debezium:** the connector and its task should both be `RUNNING`.

```bash
curl -fsS http://127.0.0.1:8083/connectors/shopnova-postgres/status
```

**Bronze:** a `LAG` of 0 on every topic means all events are stored. Check this before running Silver.

```bash
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka:9094 --describe --group shopnova-bronze
```

**Silver:** query any table with Spark SQL.

```bash
docker compose --profile silver run --rm silver python -m pipelines.silver.silver_job \
  --sql 'SELECT id, status, _lsn FROM lake.silver.orders ORDER BY id DESC LIMIT 10'
```

To see an earlier version of a table, list its snapshots:

```bash
docker compose --profile silver run --rm silver python -m pipelines.silver.silver_job \
  --sql 'SELECT snapshot_id, committed_at FROM lake.silver.orders.snapshots'
```

Then query one, replacing `SNAPSHOT_ID`:

```bash
docker compose --profile silver run --rm silver python -m pipelines.silver.silver_job \
  --sql 'SELECT id, status FROM lake.silver.orders VERSION AS OF SNAPSHOT_ID'
```

## Rebuild Silver from Bronze

This builds a second copy and leaves the current tables alone:

```bash
docker compose --profile silver run --rm silver python -m pipelines.silver.silver_job --namespace silver_replay
```

The new tables are in `lake.silver_replay`.

## Schedule with Airflow

Airflow starts the same Compose jobs you run by hand, so it needs access to the Docker socket. That gives it full control of the containers on your machine. Use it only on a computer you trust.

Build the Silver, Gold and quality images first, as shown in the [README](../README.md#2-build-silver-and-gold-then-check-them). Then find the group that owns the socket:

```bash
stat -c %g /var/run/docker.sock
```

Set `CONTAINER_SOCKET_GID` in `.env` to that number and start Airflow:

```bash
docker compose --profile orchestration up -d --build airflow
```

Get the generated password:

```bash
docker compose exec airflow cat /opt/airflow/standalone_admin_password.txt
```

Sign in as `admin` and turn on `shopnova_pipeline`. It runs Silver, Gold and the quality checks every hour. Run `gold-publish` afterwards to refresh the dashboard.

## Sample data

**Simulator.** Creates orders through the API and changes the status of one in three. Add `--continuous` to keep it running until you press Ctrl+C.

```bash
docker compose exec shopnova python scripts/simulate.py --orders 100 --interval 0
```

**Olist dataset.** You can load real orders from the [Brazilian E-Commerce dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce). Download it and put these files in `data/raw/`:

```text
olist_customers_dataset.csv
olist_order_items_dataset.csv
olist_orders_dataset.csv
olist_products_dataset.csv
product_category_name_translation.csv
```

To keep the original order dates, import directly into the database:

```bash
docker compose run --rm --no-deps -v "$PWD/data/raw:/app/data/raw:ro" \
  shopnova python scripts/import_olist.py --limit 1000
```

To replay orders through the API as live traffic instead:

```bash
python3 scripts/load_olist.py --limit 100 --skip-invalid
```

Use only one of these two methods in a database, because both create the same products. The replay saves its progress in `output/olist-loader-checkpoint.json`. Keep that file if you want to run it again. Prices are treated as USD, because the store supports a single currency.

## Stop and reset

| Command | Effect |
| --- | --- |
| `docker compose --profile '*' stop` | Stops everything and keeps the data |
| `docker compose --profile '*' down` | Removes the containers and keeps the data |
| `docker compose --profile '*' down -v` | **Deletes all data**, including orders, events, tables and dashboards |

## Podman

Set these values in `.env` and use `podman compose` in place of `docker compose`:

```text
CONTAINER_SOCKET=/run/user/1000/podman/podman.sock
COMPOSE_CMD=podman compose
```

## Troubleshooting

| Problem | What to do |
| --- | --- |
| A port is already in use | Change it in `.env` and run `docker compose up -d` again |
| A new password in `.env` has no effect | Existing databases keep their old password. Restore it, or change it in the database too |
| The store returns 503 | Check `docker compose logs shopnova postgres` |
| "Request Header Fields Too Large" | Clear the cookies for `localhost`, or open the store at `127.0.0.1` |
| No events in Kafka | Check the Debezium status above, then `docker compose logs connect` |
| The connector status is 404 | Run `docker compose run --rm connector-init` |
| Bronze lag keeps growing | Check `docker compose logs bronze minio` |
| Silver exits with code 1 and reports `quarantined` | Valid data was loaded. Review the rejected events in `shopnova-silver/quarantine/` |
| "another Silver job is running" | Wait for the other run to finish |
| Migration checksum error at startup | Restore the edited file in `sql/` and put the change in a new numbered file |
| Superset shows old data | Run `gold-publish` after the Gold build |
| Airflow gets "permission denied" on the socket | Set `CONTAINER_SOCKET_GID` as described above and recreate the container |
