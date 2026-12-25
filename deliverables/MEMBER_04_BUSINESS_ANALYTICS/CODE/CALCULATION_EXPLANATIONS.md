# Member 4 – Business Calculations & Window Function Explanations

## 1. Core Financial Formulas
- **Gross Amount:** `gross_amount = ROUND(quantity * unit_price, 2)`
- **Discount Amount:** `discount_amount = CAST(discount AS DECIMAL(18,2))` (validated `0 <= discount <= gross_amount` in Member 2)
- **Net Sales:** `net_sales = ROUND(gross_amount - discount_amount, 2)`
- Verified across every row in `net_sales_formula_check` (`formula_mismatch_rows = 0`) and independently in Spark SQL (`spark_sql_net_sales_formula_validation`).

## 2. Revenue Aggregations (`groupBy` + `agg`)
- **Daily Net Sales:** Grouped by `order_date` (`gross_amount`, `discount_amount`, `net_sales`, distinct `order_id`, line count).
- **Monthly Net Sales:** Grouped by `order_month` (`yyyy-MM`).
- **Category Performance:** Grouped by `category` with `net_sales`, `order_count`, and `units_sold`.
- **Channel Performance:** Grouped by `channel` (`WEB`, `MOBILE`, `MARKETPLACE`).

## 3. Window Functions (`Window.partitionBy` & `Window.orderBy`)
Unlike `groupBy()`, Window functions preserve row detail while computing rankings or running aggregates over logical partitions:

1. **Top 10 Products per Category**
   - `Window.partitionBy("category").orderBy(F.desc("net_sales"), F.asc("product_id"))`
   - Uses `row_number()` for deterministic top-10 slicing (`category_rank <= 10`) **and** `rank()` (`category_sales_rank`) to expose ties transparently.
2. **Top 10 Customers per City**
   - `Window.partitionBy("customer_city").orderBy(F.desc("total_spend"), F.asc("customer_id"))`
   - Uses both `row_number()` (`city_rank`) and `rank()` (`city_spend_rank`).
3. **Running Daily Revenue**
   - `Window.orderBy("order_date").rowsBetween(Window.unboundedPreceding, Window.currentRow)`
   - Computes cumulative `running_net_sales` and `cumulative_orders` chronologically day by day.
4. **Customer Latest Order**
   - `Window.partitionBy("customer_id").orderBy(F.desc("order_date"), F.desc("order_id"))`
   - Filters `row_number() == 1` to obtain the exact latest `order_id` and `order_date` (cross-checked against `MAX(order_date)`).

## 4. Customer Lifetime Metrics
- `total_spend = ROUND(SUM(net_sales), 2)`
- `order_count = COUNT(DISTINCT order_id)`
- `is_repeat_customer = order_count > 1`
- `average_order_value = ROUND(total_spend / order_count, 2)`
- `latest_order_date = MAX(order_date)`

## 5. Order-Grain Payment & Delivery Metrics
Because `orders.csv` is at order-line grain, multi-line orders are first collapsed to **one row per `order_id`** before counting payment statuses, missing payments, or delivery durations. This avoids double-counting order-level payment/delivery statuses!
- Payment statuses are exploded on comma so split-payment orders (`PAID,PENDING`) count accurately toward each status they contain.
- Delivery duration metrics separate **valid durations (`>= 0` days)** from **inverted anomalies (`delivery_date < dispatch_date`)** and **missing/null durations** so averages and medians are not distorted by bad dates.

## 6. Extension A4 – Cache / Persist
A reusable 6-column DataFrame (`order_date`, `order_month`, `category`, `channel`, `net_sales`, `quantity`) feeds four separate aggregations (`category`, `order_date`, `channel`, `order_month`):
- **Uncached run:** Re-evaluates the full read/filter/projection lineage four times.
- **Cached run:** Calls `.cache()`, triggers one materialisation `count()`, runs the exact same four aggregations via `InMemoryTableScan`, then calls `.unpersist()`.
- Both **post-warm** and **total (including materialisation)** timings are recorded honestly alongside physical execution plans.
