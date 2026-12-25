# Member 4 – Personal Demonstration Guide

## 1. What I Implemented
I own **Member 4 – Business Analytics, Window Functions & Advanced Extension A4 (Cache/Persist)**:
- `src/member4_analytics.py`
- `src/spark_sql_queries.py`

## 2. Exact Files to Open During Demo
1. `src/member4_analytics.py` (business metrics, Window functions, A4 cache benchmark)
2. `src/spark_sql_queries.py` (independent Spark SQL cross-validation)
3. `reports/member4/spark_sql_queries.sql` (ready-to-read SQL file)
4. `reports/member4/cache_comparison/` and `reports/member4/cache_explain_plans.txt`
5. `deliverables/MEMBER_04_BUSINESS_ANALYTICS/SCREENSHOTS/` (20 numbered screenshots)

## 3. Exact Screenshot Presentation Order
1. `01_member4_code_structure.png` – Module overview & ownership
2. `02_spark_sql_execution.png` – Spark SQL execution & cross-validation summary
3. `03_net_sales_calculation.png` – `gross_amount`, `discount_amount`, `net_sales` (0 mismatches)
4. `04_daily_sales_output.png` – Daily net sales sample
5. `05_monthly_sales_output.png` – Monthly net sales trend
6. `06_category_performance.png` – Revenue across 8 product categories
7. `07_channel_performance.png` – WEB, MOBILE, MARKETPLACE comparison
8. `08_top_10_products.png` – Window `partitionBy('category')` top 10
9. `09_top_10_customers.png` – Window `partitionBy('customer_city')` top 10
10. `10_customer_lifetime_spend.png` – LTV, order count, AOV, latest order
11. `11_repeat_customer_results.png` – Repeat vs one-time customer breakdown
12. `12_running_daily_revenue.png` – Cumulative running revenue window frame
13. `13_payment_status_summary.png` – Order-level payment status & missing payment analysis
14. `14_delivery_metrics.png` – Delivery statuses & duration metrics (valid vs inverted)
15. `15_cache_without_cache_execution.png` – Uncached physical plan & timing
16. `16_cache_with_cache_execution.png` – Cached `InMemoryTableScan` plan & timing
17. `17_cache_comparison_report.png` – Side-by-side honest A4 comparison
18. `18_member4_test_results.png` – Live `unittest` execution output
19. `19_member4_validation_report.png` – PySpark vs Spark SQL reconciliation
20. `20_member4_final_outputs.png` – Complete `reports/member4/` directory listing

## 4. Simple Spoken Explanations
- **Business Metrics:** "We verify `gross_amount = quantity × unit_price` and `net_sales = gross_amount - discount_amount` across every accepted order line with zero mismatches."
- **Window Functions:** "`groupBy()` collapses rows into one summary row per group. Window functions keep every row's identity while calculating rankings or running totals within a `partitionBy()` group sorted by `orderBy()`."
- **row_number() vs rank():** "`row_number()` guarantees exactly 10 unique rows per category/city using a deterministic tie-breaker (`product_id`/`customer_id`). `rank()` gives tied items the same rank and skips the next number."
- **Cache/Persist (A4):** "Caching only helps when a DataFrame is reused multiple times **and** the savings exceed the initial materialisation cost. We time both separately and prove `InMemoryTableScan` appears in the physical plan."

## 5. Likely Evaluator Questions & Concise Answers
- **Q: Why did you deduplicate to `order_id` before payment/delivery summaries?**
  *A: `orders.csv` is at order-line grain (up to 2+ lines per order). Counting statuses at line grain would double-count multi-line orders.*
- **Q: How did you validate your rankings and revenue numbers?**
  *A: Independently using Spark SQL CTEs in `src/spark_sql_queries.py`. Daily, monthly, channel, and top-10 rankings match identically.*
- **Q: Why exclude inverted delivery durations (`< 0` days) from the average?**
  *A: A few source rows intentionally have `delivery_date < dispatch_date`. Flagging them separately prevents bad dates from skewing the true average/median delivery duration.*
- **Q: Did `cache()` always make the total runtime faster?**
  *A: Check `reports/member4/cache_comparison/` for the exact measured numbers on this laptop—we report both post-warm speedup and total runtime including materialisation honestly.*
