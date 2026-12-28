MODEL (
  name gold.fct_orders,
  kind INCREMENTAL_BY_TIME_RANGE (
    time_column order_date,
    lookback 1
  ),
  start '2026-12-01',
  cron '@daily',
  grain order_item_id,
  description 'Order-line fact at grain order_item_id, incremental by order_date.',
  depends_on (staging.stg_order_items, staging.stg_orders, staging.stg_payments, gold.dim_customers),
  audits (
    not_null(columns := (order_item_id, order_id, customer_id, product_id, order_date)),
    unique_values(columns := (order_item_id)),
    accepted_values(
      column := status,
      is_in := ('pending', 'paid', 'shipped', 'completed', 'cancelled', 'refunded')
    ),
    assert_positive_line_amount,
    assert_fct_orders_customer_exists
  )
);

SELECT
  oi.order_item_id,
  o.order_id,
  o.customer_id,
  oi.product_id,
  o.order_date,
  o.order_ts,
  o.status,
  o.currency,
  o.channel,
  oi.quantity,
  oi.unit_price,
  oi.discount_pct,
  ROUND(oi.quantity * oi.unit_price, 2) AS gross_amount,
  ROUND(oi.quantity * oi.unit_price * oi.discount_pct, 2) AS discount_amount,
  ROUND(oi.quantity * oi.unit_price * (1 - oi.discount_pct), 2) AS net_amount,
  p.payment_id,
  p.payment_method,
  p.payment_status,
  p.amount AS payment_amount,
  CASE WHEN o.status IN ('paid', 'shipped', 'completed') THEN TRUE ELSE FALSE END AS is_completed,
  CASE WHEN o.status = 'refunded' THEN TRUE ELSE FALSE END AS is_refunded,
  CASE WHEN o.status = 'cancelled' THEN TRUE ELSE FALSE END AS is_cancelled
FROM staging.stg_order_items AS oi
INNER JOIN staging.stg_orders AS o
  ON oi.order_id = o.order_id
LEFT JOIN staging.stg_payments AS p
  ON o.order_id = p.order_id
WHERE o.order_date BETWEEN @start_date AND @end_date;
