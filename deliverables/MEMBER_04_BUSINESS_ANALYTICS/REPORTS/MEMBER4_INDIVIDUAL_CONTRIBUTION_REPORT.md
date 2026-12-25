# Member 4 – Individual Contribution Report

**Role:** Member 4 – Business Analytics, Window Functions & Advanced Extension A4 (Cache/Persist)  
**Project:** QuickCart – Large-Scale Data Processing Using PySpark (Day 05 Hackathon)  
**Git Branch:** `day05/siddiq`  
**Owned Files:**
- `src/member4_analytics.py`
- `src/spark_sql_queries.py`
- `tests/test_member4_analytics.py`

## 1. What I Implemented
1. Explicit calculation and row-level verification of `gross_amount`, `discount_amount`, and `net_sales` (99,154 rows, **0 formula mismatches**).
2. Daily and monthly net sales summaries (`order_date` and `order_month`).
3. Revenue by product category (8 categories + 49 unmatched-product order lines explicitly preserved as null category) and sales channel (`WEB`, `MOBILE`, `MARKETPLACE`).
4. Window function rankings using `Window.partitionBy()`, `Window.orderBy()`, `row_number()`, and `rank()`:
   - Top 10 products within each category.
   - Top 10 customers within each city.
5. Running daily cumulative revenue using `rowsBetween(Window.unboundedPreceding, Window.currentRow)`.
6. Customer lifetime spend, order count, average order value, repeat-customer identification (`is_repeat_customer`), and latest order date/ID (verified via Window function).
7. Order-grain deduplicated payment status summary, missing/multiple payment exception summary, delivery status summary, and delivery duration metrics separating valid durations (`>= 0` days) from inverted anomalies (`< 0` days).
8. **Advanced Extension A4 – Cache/Persist:** Timed 4-action workload without cache vs with `cache()`, capturing physical `explain()` plans and verifying `InMemoryTableScan` and output equality.
9. Independent **Spark SQL** cross-validation suite (`src/spark_sql_queries.py`) generating 11 analytical SQL outputs, 7 validation SQL checks, and combined `spark_sql_queries.sql`.

## 2. Key Measured Results
- **Total Gross Amount:** ₹5,218,118,764.74
- **Total Discount Amount:** ₹574,539,645.67
- **Total Net Sales:** ₹4,643,579,119.07
- **Accepted vs Integrated Net Sales Difference:** ₹0.00
- **Repeat Customers:** 13,629 (92.6% of active customers; avg 4.31 orders; avg LTV ₹334,524.80)
- **One-Time Customers:** 1,085 (avg LTV ₹77,733.35)
- **Valid Delivery Duration (57,175 orders):** avg 5.0 days, median 5 days, min 1 day, max 10 days (19 inverted anomalies excluded separately; 2,626 null)
- **A4 Cache/Persist Result:** Uncached 4 actions = **28.1593 s** vs Cached total incl. materialization = **7.3685 s** (materialization: 4.3446 s; post-warm 4 actions: 3.0239 s) → **3.82× faster total** and **9.31× faster post-warm**!

## 3. Challenges & Solutions
- **Challenge 1 – Double counting order-level statuses at line grain:** Multi-line orders appeared multiple times in the integrated table. *Solution:* Collapsed `order_id` to unique order grain before computing payment status counts, missing payments, and delivery duration stats.
- **Challenge 2 – Inverted delivery dates skewing averages:** 19 source orders had `delivery_date < dispatch_date`. *Solution:* Filtered valid durations (`>= 0` days) for average/median calculations while reporting inverted and null counts explicitly in separate columns.
- **Challenge 3 – PySpark 4.2 ANSI casting & Windows writes:** Strict ANSI mode crashed on malformed strings; missing `winutils.exe` blocked writes. *Solution:* Configured `spark.sql.ansi.enabled=false` and built a clean pure-Java `WinLocalFileSystem` shim for local development.

## 4. What I Learned
- How Window functions (`partitionBy`, `orderBy`, `rowsBetween`) differ from `groupBy()` aggregations and why deterministic tie-breakers matter with `row_number()` vs `rank()`.
- Why order-grain vs line-grain discipline prevents subtle financial and status double-counting.
- How to evaluate `cache()` honestly by measuring both materialization overhead and warm-scan speed while confirming `InMemoryTableScan` in Spark's physical plan.
- How independent Spark SQL cross-checks provide strong confidence in DataFrame analytics.

## 5. Team Integration
- **Consumes:** `integrated_orders` DataFrame produced by Member 3 (`src/member3_integration.py`).
- **Produces:** `reports/member4/*` (15 CSV outputs + SQL + cache explain plans) consumed by Member 5 and final validation reporting.
