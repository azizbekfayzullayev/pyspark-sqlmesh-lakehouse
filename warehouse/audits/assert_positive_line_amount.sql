AUDIT (
  name assert_positive_line_amount,
  dialect duckdb
);

SELECT *
FROM @this_model
WHERE quantity <= 0
   OR unit_price <= 0
   OR gross_amount <= 0
   OR net_amount < 0;
