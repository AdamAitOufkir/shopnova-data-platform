# Data model

## Store database

All tables are in the `shopnova` schema of the `shopnova` database.

| Table | One row is | Main rules |
| --- | --- | --- |
| `customers` | A customer | Unique lowercase email |
| `products` | A catalog product | Unique SKU, positive price |
| `orders` | An order | Valid status, USD only, unique request key |
| `order_items` | A product in an order | Quantity from 1 to 1,000, price fixed at checkout |
| `order_status_history` | An order's creation or status change | Written by a database trigger |
| `order_delivery` | Delivery details for a storefront order | At most one per order |

Order totals are not stored. They are the sum of `order_items.line_total`.

## Kafka and Bronze

Topics are named `shopnova.shopnova.<table>`: the connector prefix, the schema, then the table.

Bronze stores one file per event:

```text
shopnova-bronze/cdc/<topic>/date=<UTC date>/partition=<n>/offset=<n>.json
```

| Field | Contents |
| --- | --- |
| `kafka` | Topic, partition and offset |
| `key` | The row's primary key |
| `value` | The Debezium event, or `null` for the marker that follows a delete |
| `ingested_at` | When the event was stored |

The date in the path is the storage date, not the order date.

## Silver

Silver has the same six tables as the source, with the same column names. Each exists twice: `lake.silver.<table>` for current rows, and `lake.silver_state.<table>` for the latest version of every key, including deleted ones.

| PostgreSQL type | Silver type |
| --- | --- |
| `bigint` | `BIGINT` |
| `integer` | `INT` |
| `numeric(12,2)` | `DECIMAL(12,2)` |
| `numeric(16,2)` | `DECIMAL(16,2)` |
| `timestamptz` | `TIMESTAMP`, in UTC |
| `text`, `uuid` | `STRING` |
| `boolean` | `BOOLEAN` |

Every table also has these columns:

| Column | Meaning |
| --- | --- |
| `_lsn` | Position in the PostgreSQL log |
| `_live` | 0 for a snapshot row, 1 for a live change |
| `_offset` | Kafka offset of the event |
| `_is_deleted` | Whether the row was deleted |
| `_event_hash` | Hash used to detect conflicting events |
| `_bronze_object` | Bronze file the row came from |

The full column list and validation rules are in [`contracts.py`](../pipelines/silver/contracts.py). Rejected events go to `shopnova-silver/quarantine/` with the error and the original content.

## Gold

| Table | One row is |
| --- | --- |
| `dim_customers`, `dim_products` | A current customer or product |
| `dim_dates` | A date with at least one order |
| `fact_orders` | An order, with its status, value and item count |
| `fact_order_items` | A product in an order |
| `gold_metrics` | A day with at least one valid order |
| `customer_features` | A customer's buying behavior |
| `customer_segments` | A customer's RFM scores and segment |
| `customer_segment_history` | A customer's K-Means cluster on one observation date |
| `customer_recommendations` | A suggested product, based on one the customer bought |
| `customer_snapshot` | A version of a customer's name and email over time |

### Definitions

- **Valid order:** its current status is `paid` or `shipped`.
- **Revenue:** the total value of valid orders, grouped by the day the order was created. A refund therefore lowers the revenue of the original day.
- **Average basket:** revenue divided by the number of valid orders.
- **Cancellation rate:** cancelled orders divided by all orders. It is one overall figure, repeated on each row of `gold_metrics`.
- **RFM scores:** recency, frequency and spending, each scored from 1 to 5 against other customers. Tied customers get the same score.
- **Recommendations:** products most often bought by customers who also bought the same item. Products the customer already owns are left out, with up to five suggestions per purchased product.

Recency is measured from the date of the newest order, not from today.
