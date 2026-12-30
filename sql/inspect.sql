\pset pager off
SELECT 'customers' AS entity, count(*) AS rows FROM shopnova.customers
UNION ALL SELECT 'products', count(*) FROM shopnova.products
UNION ALL SELECT 'orders', count(*) FROM shopnova.orders
UNION ALL SELECT 'order_items', count(*) FROM shopnova.order_items
UNION ALL SELECT 'order_status_history', count(*) FROM shopnova.order_status_history;

SELECT o.id, c.email, o.status, o.currency, sum(i.line_total) AS total,
       o.created_at, o.updated_at
FROM shopnova.orders o
JOIN shopnova.customers c ON c.id=o.customer_id
JOIN shopnova.order_items i ON i.order_id=o.id
GROUP BY o.id,c.email ORDER BY o.id DESC LIMIT 10;

SELECT * FROM shopnova.order_status_history ORDER BY id DESC LIMIT 15;

SELECT count(*) AS total_orders,
       count(*) FILTER (WHERE EXISTS (
           SELECT 1 FROM shopnova.order_status_history h
           WHERE h.order_id=o.id AND h.from_status IS NOT NULL
       )) AS orders_changed,
       round(100.0 * count(*) FILTER (WHERE EXISTS (
           SELECT 1 FROM shopnova.order_status_history h
           WHERE h.order_id=o.id AND h.from_status IS NOT NULL
       )) / nullif(count(*),0),2) AS changed_percent
FROM shopnova.orders o;

-- Current-state net valid-paid revenue, NOT accounting revenue by payment date.
SELECT coalesce(sum(i.line_total),0) AS valid_paid_revenue_usd
FROM shopnova.orders o JOIN shopnova.order_items i ON i.order_id=o.id
WHERE o.status IN ('paid','shipped');

SELECT name,applied_at FROM public.schema_migrations ORDER BY name;
