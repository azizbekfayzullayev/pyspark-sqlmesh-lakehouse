MODEL (
  name staging.stg_order_items,
  kind VIEW,
  cron '@daily',
  grain order_item_id,
  description 'Clean order lines from Silver Parquet.',
  audits (
    not_null(columns := (order_item_id, order_id, product_id)),
    unique_values(columns := (order_item_id))
  )
);

SELECT
  order_item_id,
  order_id,
  product_id,
  CAST(quantity AS INTEGER) AS quantity,
  CAST(unit_price AS DOUBLE) AS unit_price,
  CAST(discount_pct AS DOUBLE) AS discount_pct,
  CAST(updated_at AS TIMESTAMP) AS updated_at
FROM read_parquet('data/silver/order_items/*.parquet');
