MODEL (
  name gold.dim_date,
  kind FULL,
  cron '@daily',
  grain date_day,
  description 'Calendar date dimension covering the lakehouse history window.',
  audits (
    not_null(columns := (date_key, date_day)),
    unique_values(columns := (date_day))
  )
);

WITH calendar AS (
  SELECT CAST(day_ts AS DATE) AS date_day
  FROM generate_series(
    DATE '2026-11-01',
    DATE '2027-01-31',
    INTERVAL 1 DAY
  ) AS t(day_ts)
)
SELECT
  CAST(strftime(date_day, '%Y%m%d') AS INTEGER) AS date_key,
  date_day,
  EXTRACT(YEAR FROM date_day) AS year,
  EXTRACT(QUARTER FROM date_day) AS quarter,
  EXTRACT(MONTH FROM date_day) AS month,
  EXTRACT(DAY FROM date_day) AS day_of_month,
  EXTRACT(DOW FROM date_day) AS day_of_week,
  strftime(date_day, '%A') AS day_name,
  strftime(date_day, '%B') AS month_name,
  CASE WHEN EXTRACT(DOW FROM date_day) IN (0, 6) THEN TRUE ELSE FALSE END AS is_weekend
FROM calendar;
