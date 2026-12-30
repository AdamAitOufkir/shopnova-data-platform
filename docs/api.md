# API

The API runs with the storefront at `http://127.0.0.1:8000`. It uses JSON and has no authentication, so keep it on your own machine. Amounts are decimal strings in USD.

| Method | Path | Purpose |
| --- | --- | --- |
| GET | `/health` | Check that the store and its database are ready |
| GET, POST | `/api/customers` | List customers, or create one with `name` and `email` |
| GET, POST | `/api/products` | List products, or create one with `name`, `sku` and `price` |
| GET, POST | `/api/orders` | List or create orders |
| GET | `/api/orders/{id}` | Get an order with its items, total and history |
| POST | `/api/orders/{id}/status` | Change an order's status |

Lists accept `limit` (1 to 500) and `offset`. Customers and products also accept a search term in `q`.

## Create an order

```bash
curl -X POST http://127.0.0.1:8000/api/orders \
  -H 'Content-Type: application/json' \
  -d '{"customer_id": 1, "request_key": "30d1bead-3a82-4369-b9b3-8921fcf62391", "items": [{"product_id": 1, "quantity": 2}]}'
```

Use IDs that exist in your database. An order has 1 to 50 different products, each with a quantity from 1 to 1,000. The store sets the prices from its catalog.

`request_key` is a UUID that makes retries safe. Sending the same order with the same key returns the original order. Using the key for a different order returns an error. If you leave it out, the store generates one.

## Order statuses

```mermaid
stateDiagram-v2
    [*] --> created
    created --> paid
    created --> cancelled
    paid --> shipped
    paid --> refunded
    shipped --> refunded
```

Change a status by sending `{"status": "paid"}`. Repeating the current status has no effect. Payment is simulated, and no payment details are collected.

## Responses

| Code | Meaning |
| --- | --- |
| 200 | Success, including a repeated order request |
| 201 | Created |
| 400 | Invalid request |
| 404 | Not found |
| 409 | Duplicate email or SKU, reused request key, or status change that is not allowed |
| 503 | Database unavailable or busy |

Errors look like `{"error": "..."}`.
