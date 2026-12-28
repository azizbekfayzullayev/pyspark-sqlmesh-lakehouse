MODEL (
  name staging.stg_payments,
  kind VIEW,
  cron '@daily',
  grain payment_id,
  description 'Clean payments from Silver Parquet.',
  audits (
    not_null(columns := (payment_id, order_id, amount)),
    unique_values(columns := (payment_id)),
    accepted_values(column := currency, is_in := ('USD', 'EUR', 'GBP'))
  )
);

SELECT
  payment_id,
  order_id,
  payment_method,
  CAST(amount AS DOUBLE) AS amount,
  currency,
  payment_status,
  CAST(paid_at AS TIMESTAMP) AS paid_at,
  CAST(updated_at AS TIMESTAMP) AS updated_at
FROM read_parquet('data/silver/payments/*.parquet');
