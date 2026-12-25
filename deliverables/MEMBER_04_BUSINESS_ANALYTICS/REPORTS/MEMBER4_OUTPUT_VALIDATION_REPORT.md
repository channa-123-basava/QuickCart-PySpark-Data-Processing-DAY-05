# Member 4 – Output Validation Report

Independent cross-validation comparing **PySpark DataFrames** (`src/member4_analytics.py`) against **Spark SQL CTEs** (`src/spark_sql_queries.py`).

## 1. Reconciliation Checks
| Validation Check | PySpark DataFrame | Spark SQL | Status |
|---|---|---|---|
| Accepted order lines | 99,154 | 99,154 | PASS |
| Rejected order lines | 1,096 | 1,096 | PASS |
| Integrated order lines | 99,154 | 99,154 | PASS |
| Net sales before integration | ₹4,643,579,119.07 | ₹4,643,579,119.07 | PASS |
| Net sales after integration | ₹4,643,579,119.07 | ₹4,643,579,119.07 | PASS |
| Integration net sales delta | ₹0.00 | ₹0.00 | PASS |
| `net_sales == gross - discount` mismatches | 0 | 0 | PASS |

## 2. Aggregation Cross-Checks
- Sum of `daily_sales.net_sales` == Sum of `monthly_sales.net_sales` == Sum of `channel_performance.net_sales` == **₹4,643,579,119.07** (verified automatically by `tests/test_pipeline_outputs.py`).
- `spark_sql_monthly_sales` matches DataFrame `monthly_sales` identically.

## 3. Window Function Ranking Verification
- `top_10_products` (`category`, `category_rank`, `product_id`) matches `spark_sql_top_10_products` **100% row-for-row** (automated test passed).
- `top_10_customers` (`customer_city`, `city_rank`, `customer_id`) matches `spark_sql_top_10_customers` **100% row-for-row** (automated test passed).

## 4. A4 Cache Integrity Verification
- `results_match`: **True** (all 4 aggregations returned identical results uncached vs cached).
- `plan_uses_in_memory_table_scan`: **True** (`InMemoryTableScan` confirmed in `cache_explain_plans.txt`).

## 5. Reconciliation References
- Shared pipeline reconciliation: `reports/reconciliation_report/`
- Spark SQL validation summary: `reports/member4/spark_sql_validation_summary/`
- Combined SQL scripts: `reports/member4/spark_sql_queries.sql`
