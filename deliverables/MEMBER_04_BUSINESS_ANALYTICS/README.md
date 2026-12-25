# Member 04 – Business Analytics, Window Functions & A4 Cache/Persist ★ (Personal Contribution)

## Responsibility
This folder is the **complete, self-contained evaluation package for Member 4**.

- Derive and validate `gross_amount`, `discount_amount`, and `net_sales`.
- Compute daily, monthly, category, and channel sales summaries.
- Implement PySpark Window functions (`Window.partitionBy()`, `Window.orderBy()`, `row_number()`, `rank()`, running sums with `rowsBetween`).
- Identify top 10 products per category, top 10 customers per city, customer lifetime spend, order count, repeat-customer flag, and latest order date.
- Compute order-level payment status summary, missing/unmatched payment analysis, delivery status summary, and delivery duration metrics (separating valid `>= 0` durations from inverted `< 0` anomalies).
- Implement **Advanced Extension A4 – Cache/Persist** with real timed benchmarks (uncached vs materialisation vs post-warm vs total) and physical `explain()` plans (`InMemoryTableScan`).
- Execute independent **Spark SQL** queries (`src/spark_sql_queries.py`) to cross-validate every PySpark DataFrame output.

## Owned Source Files
- `src/member4_analytics.py`
- `src/spark_sql_queries.py`

## Dedicated Member 4 Folder Structure
- `CODE/` – full Member 4 Python modules, combined SQL file, and calculation explanations
- `OUTPUTS/` – all Member 4 CSV reports + cache explain plan
- `REPORTS/` – individual contribution, business analytics, testing, validation, and A4 cache reports
- `TESTS/` – dedicated unit test suite (`test_member4_analytics.py`) and captured execution log
- `SCREENSHOTS/` – 20 numbered real execution screenshots (`01_` through `20_`)
- `ARCHITECTURE/` – overall architecture + 4 Member 4 diagrams (`.png` + editable `.mmd`)
- `DEMO_NOTES/` – speaking guide, Q&A preparation, and screenshot presentation order

## Run Member 4 Tests
```powershell
python -m unittest tests/test_member4_analytics.py -v
```
