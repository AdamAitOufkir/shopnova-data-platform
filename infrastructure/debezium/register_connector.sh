#!/bin/sh
set -eu

until curl -fsS http://connect:8083/ >/dev/null; do
  sleep 2
done

curl -fsS -X PUT http://connect:8083/connectors/shopnova-postgres/config \
  -H 'Content-Type: application/json' \
  --data-binary @- <<JSON
{
  "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
  "database.hostname": "postgres",
  "database.port": "5432",
  "database.user": "shopnova_cdc",
  "database.password": "${CDC_PASSWORD}",
  "database.dbname": "shopnova",
  "plugin.name": "pgoutput",
  "slot.name": "shopnova_debezium_slot",
  "publication.name": "shopnova_publication",
  "publication.autocreate.mode": "disabled",
  "schema.include.list": "shopnova",
  "table.include.list": "shopnova.customers,shopnova.products,shopnova.orders,shopnova.order_items,shopnova.order_status_history,shopnova.order_delivery",
  "snapshot.mode": "initial",
  "provide.transaction.metadata": "true",
  "heartbeat.interval.ms": "10000",
  "tombstones.on.delete": "true",
  "topic.prefix": "shopnova",
  "decimal.handling.mode": "string"
}
JSON

curl -fsS http://connect:8083/connectors/shopnova-postgres/status
