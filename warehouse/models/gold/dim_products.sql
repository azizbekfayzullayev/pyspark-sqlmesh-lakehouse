MODEL (
  name gold.dim_products,
  kind FULL,
  cron '@daily',
  grain product_id,
  description 'Product and category dimension for Gold analytics.',
  audits (
    not_null(columns := (product_id, product_name, category)),
    unique_values(columns := (product_id)),
    accepted_values(
      column := category,
      is_in := ('electronics', 'home', 'apparel', 'beauty', 'sports')
    )
  )
);

SELECT
  product_id,
  product_name,
  category,
  subcategory,
  unit_price AS list_price,
  currency,
  CASE
    WHEN unit_price < 25 THEN 'budget'
    WHEN unit_price < 100 THEN 'mid_market'
    ELSE 'premium'
  END AS price_band,
  updated_at
FROM staging.stg_products;
