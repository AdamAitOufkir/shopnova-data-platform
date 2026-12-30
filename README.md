# ShopNova Data Platform

ShopNova is an online store with a full data pipeline behind it. Place an order in the storefront, and the change flows from PostgreSQL through Kafka and a lakehouse to a Superset dashboard. Everything runs locally with Docker Compose.

![ShopNova Executive Overview dashboard in Superset](docs/images/superset-overview.png)

## Architecture

```mermaid
flowchart LR
    store["Storefront<br/>Flask"] --> oltp[("PostgreSQL")]
    oltp --> capture["Debezium"]
    capture --> kafka["Kafka"]
    kafka --> bronze[("Bronze<br/>MinIO")]
    bronze --> silver[("Silver<br/>Spark + Iceberg")]
    silver --> gold[("Gold<br/>dbt + DuckDB")]
    gold --> serving[("Serving<br/>PostgreSQL")]
    serving --> dashboard["Superset"]
    gold -.-> quality["Soda checks"]
```

| Layer | What it holds | Tools |
| --- | --- | --- |
| Source | Customers, products, orders and deliveries | Flask, PostgreSQL |
| Capture | A change event for every committed insert, update and delete | Debezium, Kafka |
| Bronze | Raw events, stored unchanged so they can be replayed | Python, MinIO |
| Silver | The current state of each source table | Spark, Iceberg |
| Gold | Facts, dimensions, metrics, customer segments and recommendations | dbt, DuckDB, scikit-learn |
| Quality and BI | Data checks and an eight-chart dashboard | Soda, Superset |

An optional Airflow DAG runs Silver, Gold and the quality checks every hour.

## Highlights

- **No lost events.** Bronze commits its Kafka offset only after the event is stored. A crash between the two steps repeats the event instead of dropping it.
- **Safe replays.** Silver orders changes by their PostgreSQL log position, so late or repeated events never overwrite newer data.
- **Correct deletes.** Silver remembers deleted keys, so replaying old events does not bring rows back. Gold drops deleted orders on the next build.
- **Bad data is set aside.** Events that break the expected format go to quarantine with the reason, and the job reports a failure after it processes the valid ones.
- **Reliable checkout.** Retrying an order request returns the same order instead of creating a second one.

## Quick start

You need Docker with Compose v2, on Linux or WSL. The first build downloads several large images.

### 1. Start the store and the capture pipeline

```bash
git clone https://github.com/AdamAitOufkir/shopnova-data-platform.git
cd shopnova-data-platform
cp -n .env.example .env
docker compose up -d --build --wait
```

Open the [storefront](http://127.0.0.1:8000) and place an order, or generate some traffic:

```bash
docker compose exec -T shopnova python scripts/simulate.py --customers 12 --products 8 --orders 30 --interval 0
```

![ShopNova storefront home page](docs/images/storefront.png)

### 2. Build Silver and Gold, then check them

```bash
docker compose --profile silver run --rm --build silver
docker compose --profile gold run --rm --build gold
docker compose --profile quality run --rm --build quality
```

### 3. Open the dashboard

```bash
docker compose --profile bi up -d --wait gold-serving
docker compose --profile bi run --rm gold-publish
docker compose --profile bi run --rm --build superset-init
docker compose --profile bi up -d --build --wait superset
docker compose --profile bi run --rm --build superset-bootstrap
```

Open [Superset](http://127.0.0.1:8088) and sign in with the admin username and password from `.env`. The dashboard is called **ShopNova Executive Overview**. After each new Gold build, run `gold-publish` again to refresh it.

### 4. Stop

```bash
docker compose --profile '*' stop
```

Your data stays in Docker volumes.

## Local addresses

| Service | Address |
| --- | --- |
| Storefront | http://127.0.0.1:8000 |
| Store admin | http://127.0.0.1:8000/admin |
| Kafka UI | http://127.0.0.1:8080 |
| MinIO console | http://127.0.0.1:9001 |
| Superset | http://127.0.0.1:8088 |
| Airflow (optional) | http://127.0.0.1:8081 |

Change the ports and passwords in `.env`. The store has no login and the default passwords are public, so keep it on your own machine and use made-up customer details.

## Tests

```bash
docker compose exec -T shopnova python -m unittest discover -v
```

These 30 tests cover the store, the Bronze writer and the Silver event rules. dbt runs its own tests during every Gold build. See [testing](docs/testing.md) for the end-to-end check, which also covers restarts, crashes, replays and deletes.

## Documentation

- [Architecture](docs/architecture.md): how each step works, the design choices and the known limits
- [Data model](docs/data-model.md): tables, columns and metric definitions
- [Operations](docs/operations.md): inspecting each service, Airflow, sample data and troubleshooting
- [API](docs/api.md): store endpoints and order rules
- [Testing](docs/testing.md): what is tested and how to run it
- [Credits](docs/credits.md): photos and icons

## Project structure

| Path | Contents |
| --- | --- |
| `shopnova/` | Storefront, admin pages and API |
| `sql/` | Database migrations |
| `infrastructure/` | Debezium connector setup |
| `pipelines/` | Bronze, Silver, Gold, quality, Superset and Airflow jobs |
| `dbt/` | Gold models, tests and snapshot |
| `scripts/` | Traffic simulator, sample data import and end-to-end check |
| `tests/` | Unit and integration tests |

## Authors

Built by [Adam Ait Oufkir](https://github.com/AdamAitOufkir) and [Bilal Ziyane](https://github.com/bilalziyane1).
