MODEL (
  name staging.stg_customers,
  kind VIEW,
  cron '@daily',
  grain customer_id,
  description 'Clean customer master from Silver Parquet.',
  audits (
    not_null(columns := (customer_id, email)),
    unique_values(columns := (customer_id))
  )
);

SELECT
  customer_id,
  first_name,
  last_name,
  email,
  country,
  city,
  CAST(signup_date AS DATE) AS signup_date,
  CAST(updated_at AS TIMESTAMP) AS updated_at,
  CAST(is_active AS BOOLEAN) AS is_active
FROM read_parquet('data/silver/customers/*.parquet');
