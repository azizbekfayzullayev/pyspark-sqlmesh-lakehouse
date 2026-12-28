MODEL (
  name staging.stg_products,
  kind VIEW,
  cron '@daily',
  grain product_id,
  description 'Clean product catalog from Silver Parquet.',
  audits (
    not_null(columns := (product_id, category)),
    unique_values(columns := (product_id))
  )
);

SELECT
  product_id,
  product_name,
  category,
  subcategory,
  CAST(unit_price AS DOUBLE) AS unit_price,
  currency,
  CAST(updated_at AS TIMESTAMP) AS updated_at
FROM read_parquet('data/silver/products/*.parquet');
