# QuickCart – Day 05 PySpark Hackathon | Member 4 (Business Analytics & Window Functions)

**Branch:** `day05/siddiq`  
**Responsibility:** **Member 4 – Business Metrics, Window Functions, Spark SQL & Advanced Extension A4 (Cache/Persist)**  

This branch contains **only Member 4's work** — clean, self-contained PySpark analytics code, Spark SQL cross-validation queries, unit tests, verified CSV outputs, architecture diagrams, reports, and 20 real execution screenshots.

---

## Folder Structure
```text
QuickCart-PySpark-Data-Processing-DAY-05/
├── src/
│   ├── common.py                  # Shared SparkSession, pure-JVM rows_to_df & CSV helpers
│   ├── member4_analytics.py       # Member 4: business metrics, Window functions & A4 cache
│   └── spark_sql_queries.py       # Member 4: Spark SQL analytics & validation queries
├── tests/
│   └── test_member4_analytics.py  # 10 dedicated unit tests for Member 4
├── scripts/
│   └── win_fs_shim/               # Pure-Java helper for Windows local CSV/Parquet writes
├── reports/
│   └── member4/                   # 15 generated CSV reports, SQL file & cache explain plans
├── deliverables/
│   └── MEMBER_04_BUSINESS_ANALYTICS/
│       ├── CODE/                  # Code snapshot + calculation explanations
│       ├── OUTPUTS/               # Verified CSV reports + cache explain plans
│       ├── REPORTS/               # Individual contribution, analytics, validation & cache reports
│       ├── TESTS/                 # Test suite + captured execution log (10/10 passed)
│       ├── SCREENSHOTS/           # 20 numbered real execution screenshots (01–20)
│       ├── ARCHITECTURE/          # Overall + 4 Member 4 diagrams (.png & editable .mmd)
│       └── DEMO_NOTES/            # Demo speaking guide & evaluator Q&A
├── requirements.txt
└── README.md
```

---

## What Member 4 Implemented
1. **Financial Metrics & Verification:** `gross_amount`, `discount_amount`, and `net_sales = ROUND((quantity * unit_price) - discount_amount, 2)` (**0 mismatch rows**).
2. **Revenue Aggregations:** Daily sales, monthly sales (12 months), product category performance (8 categories + unmatched lines), and sales channel performance (`WEB`, `MOBILE`, `MARKETPLACE`).
3. **Window Functions (`Window.partitionBy`, `Window.orderBy`, `row_number()`, `rank()`, `rowsBetween`):**
   - Top 10 products within each category.
   - Top 10 customers within each city.
   - Cumulative running daily revenue.
   - Customer latest order identification.
4. **Customer Metrics:** Lifetime spend, order count, average order value, repeat-customer identification (`order_count > 1`).
5. **Order-Grain Payment & Delivery Metrics:** Payment status summary, missing/multiple payment exception analysis, delivery status summary, and delivery duration metrics (separating valid `>= 0` day durations from inverted `< 0` anomalies).
6. **Advanced Extension A4 – Cache/Persist:** Timed 4-action workload uncached vs `cache()`, capturing physical `explain()` plans and verifying `InMemoryTableScan`.
7. **Spark SQL Cross-Validation:** 11 analytical queries + 7 validation checks in `src/spark_sql_queries.py` and `reports/member4/spark_sql_queries.sql`.

---

## Key Verified Business Insights (From 99,154 Accepted Order Lines)
- **Gross Amount:** ₹5,218,118,764.74 | **Discount:** ₹574,539,645.67 | **Net Sales:** ₹4,643,579,119.07 (**0 mismatches**, **₹0.00 integration delta**)
- **Top Channel:** `WEB` (₹2.12B) > `MOBILE` (₹1.81B) > `MARKETPLACE` (₹713.2M)
- **Top Category:** `Grocery` (₹614.3M), followed by `Sports` (₹591.0M) and `Books` (₹590.5M)
- **Repeat Customers:** 13,629 (avg **4.31 orders**, avg LTV **₹334,524.80**, total **₹4.56B**) vs One-Time: 1,085 (avg LTV **₹77,733.35**)
- **Payments (Order-Grain):** 46,408 `PAID` | 4,578 `PENDING` | 4,126 `FAILED` | 3,517 `MISSING` (₹272.6M) | 1,807 `REFUNDED`
- **Deliveries:** Avg **5.0 days** (median **5**, min **1**, max **10**) across 57,175 valid orders; 19 inverted anomalies & 2,626 null flagged separately
- **A4 Cache/Persist Result:** Uncached 4 actions **28.1593 s** vs Cached total incl. materialization **7.3685 s** (warm: **3.0239 s**) → **3.82× faster total** (**9.31× faster post-warm**)

---

## How to Run

### Setup
```powershell
pip install -r requirements.txt
```

### Run Member 4 Unit Tests (10 tests)
```powershell
python -m unittest tests/test_member4_analytics.py -v
```

### Run Member 4 Analytics on Integrated Orders Parquet
```powershell
python -m src.member4_analytics --integrated-path <path-to-integrated_orders_parquet>
```
