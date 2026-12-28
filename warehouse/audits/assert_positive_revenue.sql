AUDIT (
  name assert_positive_revenue,
  dialect duckdb
);

SELECT *
FROM @this_model
WHERE gross_revenue < 0
   OR net_revenue < 0
   OR aov < 0
   OR refund_rate < 0
   OR refund_rate > 1;
