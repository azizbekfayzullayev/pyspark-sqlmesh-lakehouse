MODEL (
  name gold.dim_customers,
  kind FULL,
  cron '@daily',
  grain customer_id,
  description 'SCD Type 1 customer dimension enriched with lifetime order metrics.',
  audits (
    not_null(columns := (customer_id, email)),
    unique_values(columns := (customer_id))
  )
);

WITH order_metrics AS (
  SELECT
    customer_id,
    MIN(order_date) AS first_order_date,
    MAX(order_date) AS last_order_date,
    COUNT(DISTINCT order_id) AS lifetime_orders,
    COUNT(DISTINCT CASE WHEN status = 'completed' THEN order_id END) AS lifetime_completed_orders,
    COUNT(DISTINCT CASE WHEN status = 'refunded' THEN order_id END) AS lifetime_refunded_orders
  FROM staging.stg_orders
  GROUP BY customer_id
),
revenue_metrics AS (
  SELECT
    o.customer_id,
    SUM(oi.quantity * oi.unit_price * (1 - oi.discount_pct)) AS lifetime_net_revenue
  FROM staging.stg_orders AS o
  INNER JOIN staging.stg_order_items AS oi
    ON o.order_id = oi.order_id
  WHERE o.status IN ('paid', 'shipped', 'completed')
  GROUP BY o.customer_id
)
SELECT
  c.customer_id,
  c.first_name,
  c.last_name,
  c.first_name || ' ' || c.last_name AS full_name,
  c.email,
  c.country,
  c.city,
  c.signup_date,
  c.is_active,
  c.signup_date AS valid_from,
  CAST(NULL AS DATE) AS valid_to,
  TRUE AS is_current,
  m.first_order_date,
  m.last_order_date,
  COALESCE(m.lifetime_orders, 0) AS lifetime_orders,
  COALESCE(m.lifetime_completed_orders, 0) AS lifetime_completed_orders,
  COALESCE(m.lifetime_refunded_orders, 0) AS lifetime_refunded_orders,
  ROUND(COALESCE(r.lifetime_net_revenue, 0), 2) AS lifetime_net_revenue,
  CASE
    WHEN COALESCE(m.lifetime_orders, 0) = 0 THEN 'prospect'
    WHEN COALESCE(m.lifetime_orders, 0) = 1 THEN 'new'
    WHEN COALESCE(r.lifetime_net_revenue, 0) >= 1000 THEN 'vip'
    ELSE 'returning'
  END AS customer_segment,
  c.updated_at
FROM staging.stg_customers AS c
LEFT JOIN order_metrics AS m
  ON c.customer_id = m.customer_id
LEFT JOIN revenue_metrics AS r
  ON c.customer_id = r.customer_id;
