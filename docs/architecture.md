# Architecture

## From checkout to dashboard

1. **Store.** The storefront, admin pages and API share one set of business rules in `shopnova/service.py`. An order, its items, its first history entry and any delivery details are saved in one PostgreSQL transaction.
2. **Capture.** Debezium reads PostgreSQL's write-ahead log and sends each committed change to Kafka. There is one topic per table, with one partition each.
3. **Bronze.** A Python consumer writes every event to MinIO as a JSON file, then commits the Kafka offset.
4. **Silver.** A Spark job reads the Bronze files, checks them and merges them into Iceberg tables.
5. **Gold.** Silver is exported to Parquet, and dbt builds the analytical tables in DuckDB. A K-Means step then groups customers by behavior.
6. **Quality.** Soda checks the Gold tables for missing rows, duplicate keys, missing values and invalid order totals.
7. **Dashboard.** `gold-publish` copies Gold to a separate PostgreSQL database, which Superset reads.

The store, capture and Bronze run continuously. Silver, Gold, quality and publishing are jobs that run once and exit.

## How Silver stays correct

**Ordering.** Each change is ranked by its PostgreSQL log position, then live changes over snapshot rows, then its Kafka offset. A row is replaced only by a newer version. The time an event arrived is never used.

**Two tables per source table.** `silver_state` keeps the latest version of every key, including deleted ones. `silver` holds only the rows that exist now. Keeping deleted keys stops an old event from restoring a deleted row.

**Recovery.** Every run reads all of Bronze and compares it with the saved state. If a run stops halfway, run it again and it repairs what is missing. There is no separate checkpoint that could get out of step.

**Conflicts.** Two different events with the same position stop the job, because choosing one would make the result depend on read order.

**One run at a time.** A database lock stops two Silver jobs from running together.

## Design choices

| Choice | Reason |
| --- | --- |
| Change capture instead of scheduled queries | It records deletes and every intermediate status, and adds no polling queries to the store database |
| Kafka between PostgreSQL and storage | Capture and storage can stop and restart independently |
| Raw events kept in Bronze | Silver and Gold can be rebuilt from scratch |
| Iceberg for Silver | It supports row-level merges and queries on earlier versions of a table |
| PostgreSQL as the Iceberg catalog | Table updates are atomic and no extra catalog server is needed |
| Spark in local mode | The data fits on one machine, so a cluster would only add overhead |
| DuckDB for Gold | It runs dbt models quickly without another server |
| Full Gold rebuilds | Status changes and deletes in the source are always reflected |
| PostgreSQL copy for Superset | Superset needs no DuckDB driver and never locks the build database |

## Known limits

- This is a local setup with one Kafka broker, local Spark, no login on the store and no backups.
- Silver reads all of Bronze on every run, so runs get slower as events accumulate.
- Each Silver table updates atomically, but the six tables do not update together. Run Silver while the store is quiet if you need an exact match with the source.
- Silver expects a stable source schema. New columns are quarantined until `pipelines/silver/contracts.py` is updated.
- Replacing the source database breaks the ordering. Start again with empty Kafka, Bronze and Silver storage.
- `gold-publish` stores every column as text. The dashboard queries convert the types they need.
- The Airflow DAG does not start the Bronze consumer or refresh the dashboard tables. Compose keeps Bronze running, and `gold-publish` is run by hand.
