MODEL (
  name gold.mart_daily_revenue,
  kind INCREMENTAL_BY_TIME_RANGE (
    time_column revenue_date,
    lookback 1
  ),
  start '2026-12-01',
  cron '@daily',
  grain revenue_date,
  description 'Daily revenue KPIs: gross, net, completed orders, AOV, refund rate, new vs returning.',
  audits (
    not_null(columns := (revenue_date, gross_revenue, net_revenue, completed_orders)),
    unique_values(columns := (revenue_date)),
    assert_positive_revenue
  )
);

WITH daily_lines AS (
  SELECT
    order_date AS revenue_date,
    order_id,
    customer_id,
    status,
    gross_amount,
    net_amount,
    is_completed,
    is_refunded
  FROM gold.fct_orders
  WHERE order_date BETWEEN @start_date AND @end_date
),
order_level AS (
  SELECT
    revenue_date,
    order_id,
    customer_id,
    MAX(status) AS status,
    SUM(gross_amount) AS order_gross,
    SUM(net_amount) AS order_net,
    BOOL_OR(is_completed) AS is_completed,
    BOOL_OR(is_refunded) AS is_refunded
  FROM daily_lines
  GROUP BY revenue_date, order_id, customer_id
),
first_completed AS (
  SELECT
    customer_id,
    MIN(order_date) AS first_completed_date
  FROM gold.fct_orders
  WHERE is_completed
  GROUP BY customer_id
),
customer_day AS (
  SELECT
    ol.revenue_date,
    ol.customer_id,
    BOOL_OR(ol.is_completed) AS completed_today,
    MIN(fc.first_completed_date) AS first_completed_date
  FROM order_level AS ol
  LEFT JOIN first_completed AS fc
    ON ol.customer_id = fc.customer_id
  GROUP BY ol.revenue_date, ol.customer_id
)
SELECT
  ol.revenue_date,
  ROUND(SUM(CASE WHEN ol.is_completed THEN ol.order_gross ELSE 0 END), 2) AS gross_revenue,
  ROUND(SUM(CASE WHEN ol.is_completed THEN ol.order_net ELSE 0 END), 2) AS net_revenue,
  COUNT(DISTINCT CASE WHEN ol.is_completed THEN ol.order_id END) AS completed_orders,
  COUNT(DISTINCT CASE WHEN ol.is_refunded THEN ol.order_id END) AS refunded_orders,
  COUNT(DISTINCT ol.order_id) AS total_orders,
  ROUND(
    CASE
      WHEN COUNT(DISTINCT CASE WHEN ol.is_completed THEN ol.order_id END) = 0 THEN 0
      ELSE SUM(CASE WHEN ol.is_completed THEN ol.order_net ELSE 0 END)
        / COUNT(DISTINCT CASE WHEN ol.is_completed THEN ol.order_id END)
    END,
    2
  ) AS aov,
  ROUND(
    CASE
      WHEN COUNT(DISTINCT ol.order_id) = 0 THEN 0
      ELSE COUNT(DISTINCT CASE WHEN ol.is_refunded THEN ol.order_id END) * 1.0
        / COUNT(DISTINCT ol.order_id)
    END,
    4
  ) AS refund_rate,
  COUNT(DISTINCT CASE
    WHEN cd.completed_today AND cd.first_completed_date = ol.revenue_date THEN ol.customer_id
  END) AS new_customers,
  COUNT(DISTINCT CASE
    WHEN cd.completed_today AND cd.first_completed_date < ol.revenue_date THEN ol.customer_id
  END) AS returning_customers
FROM order_level AS ol
LEFT JOIN customer_day AS cd
  ON ol.revenue_date = cd.revenue_date
 AND ol.customer_id = cd.customer_id
GROUP BY ol.revenue_date;
