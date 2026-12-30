# Testing

## Unit and integration tests

With the stack running:

```bash
docker compose exec -T shopnova python -m unittest discover -v
```

| Suite | Tests | Covers |
| --- | --- | --- |
| `test_operational.py` | 15 | Order rules, exact money, concurrent retries, rollbacks, database constraints and checkout |
| `test_silver_contracts.py` | 10 | Event validation, ordering, deletes and conflicts |
| `test_bronze.py` | 5 | Storing events before committing offsets, repeated events and delete markers |

The store tests use the running PostgreSQL database and remove the records they create.

## Gold tests

Every Gold build runs the dbt tests. They check keys and relationships between tables, and that:

- recommendations never include a product the customer already bought
- recommendation counts match the number of customers who bought both products
- orders and items deleted in the source are absent from the facts

Soda then checks the finished database:

```bash
docker compose --profile quality run --rm quality
```

## Silver check

This runs real Spark and Iceberg jobs on temporary tables. It covers updates, repeated and late events, deletes, conflicts, quarantine, interrupted runs and a full rebuild.

```bash
docker compose --profile silver run --rm silver python -m pipelines.silver.verify
```

## End-to-end check

Stop the simulator and any imports first, then run:

```bash
python3 scripts/verify_platform.py
```

The script places an order through the storefront and follows it through every change topic, Bronze and Silver. Along the way it:

1. recreates the database and store containers and confirms no records changed
2. stops Debezium during a checkout, then confirms it catches up
3. restarts Kafka and stops Bronze during a status change
4. interrupts Bronze and Silver partway through a write and confirms both recover
5. compares every column in Silver with the source after the order is created, paid, refunded and deleted
6. rebuilds Silver from Bronze and compares it again

It removes its test order at the end. Logs and a summary are written to `output/verification/`. The check covers the pipeline up to Silver; Gold and Superset are not included.

Use `--skip-build` to reuse existing images, or `--skip-recreate` to skip step 1.
