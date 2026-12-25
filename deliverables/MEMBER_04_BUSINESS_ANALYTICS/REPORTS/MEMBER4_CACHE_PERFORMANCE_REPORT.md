# Member 4 – Advanced Extension A4: Cache / Persist Performance Report

## Experiment Setup
- **Reused DataFrame:** Projected 6-column subset of `integrated_orders` (`order_date`, `order_month`, `category`, `channel`, `net_sales`, `quantity`) filtered to `order_date IS NOT NULL` (**99,154 rows**).
- **Repeated Workload:** 4 separate aggregations evaluated back-to-back:
  1. `groupBy("category").agg(sum("net_sales"))`
  2. `groupBy("order_date").agg(sum("net_sales"))`
  3. `groupBy("channel").agg(sum("net_sales"))`
  4. `groupBy("order_month").agg(sum("net_sales"))`
- **Cleanup:** `cached.unpersist()` executed immediately after benchmarking.

## Actual Measured Results (From This Machine)
| Execution Mode | Runtime (seconds) | Observation |
|---|---|---|
| `uncached_4_actions` | **28.1593 s** | Re-evaluated full lineage 4 times without cache |
| `cached_materialization_only` | **4.3446 s** | One-time `count()` to populate in-memory cache |
| `cached_4_actions_after_warm` | **3.0239 s** | All 4 aggregations served from `InMemoryTableScan` |
| `cached_total_incl_materialization` | **7.3685 s** | Materialization + 4 reused aggregations combined |

## Physical Plan Verification
- `results_match`: **True**
- `plan_uses_in_memory_table_scan`: **True**
- Full physical plans saved at:
  - `reports/member4/cache_explain_plans.txt`
  - `logs/member4_cache_explain.txt`

## Conclusion (Evidence-Based)
**YES — caching materially improved performance in this actual run:**
- **Total speedup (including materialization):** 28.1593 s / 7.3685 s = **3.82× faster** (saved **20.79 s**).
- **Post-warm speedup (once cached):** 28.1593 s / 3.0239 s = **9.31× faster**.
- Caching is **only** recommended when a DataFrame is reused across multiple actions. For single-use DataFrames, caching adds memory and materialization overhead without benefit.
