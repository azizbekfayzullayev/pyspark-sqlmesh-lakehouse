MODEL (
  name staging.stg_orders,
  kind VIEW,
  cron '@daily',
  grain order_id,
  description 'Clean, deduplicated orders from Silver Parquet.',
  audits (
    not_null(columns := (order_id, customer_id, order_date, status)),
    unique_values(columns := (order_id)),
    accepted_values(
      column := status,
      is_in := ('pending', 'paid', 'shipped', 'completed', 'cancelled', 'refunded')
    ),
    accepted_values(column := currency, is_in := ('USD', 'EUR', 'GBP'))
  )
);

SELECT
  order_id,
  customer_id,
  CAST(order_ts AS TIMESTAMP) AS order_ts,
  CAST(order_date AS DATE) AS order_date,
  status,
  currency,
  channel,
  CAST(updated_at AS TIMESTAMP) AS updated_at
FROM read_parquet('data/silver/orders/*.parquet');
