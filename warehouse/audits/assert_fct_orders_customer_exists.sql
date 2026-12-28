AUDIT (
  name assert_fct_orders_customer_exists,
  dialect duckdb
);

SELECT
  f.order_item_id,
  f.order_id,
  f.customer_id
FROM @this_model AS f
LEFT JOIN gold.dim_customers AS c
  ON f.customer_id = c.customer_id
WHERE c.customer_id IS NULL;
