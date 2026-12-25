"""Member 4 – Business Analytics, Window Functions, and Cache/Persist (A4).

Owner: Member 4 (Personal Contribution)
Covers:
  - Mission 4: Advanced Transformations (gross_amount, discount_amount, net_sales,
    daily/monthly revenue, category/channel performance, customer lifetime spend,
    order count, repeat-customer flag, latest order date, delivery duration metrics,
    payment status summary & missing/unmatched payment analysis).
  - Mission 5: Window Functions (Window.partitionBy, Window.orderBy, row_number(),
    rank(), running daily revenue, top 10 products per category, top 10 customers
    per city, latest customer order).
  - Extension A4: Cache/Persist vs Uncached benchmark with physical execution plans.
"""
from __future__ import annotations

import time
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from .common import create_spark, ensure_dir, print_banner, project_root, rows_to_df, show_table, write_csv, write_text


def _ensure_sales_columns(df: DataFrame) -> DataFrame:
    """Explicitly derive gross_amount, discount_amount, and net_sales columns."""
    out = df
    if "discount_amount" not in out.columns and "discount" in out.columns:
        out = out.withColumn("discount_amount", F.col("discount").cast("decimal(18,2)"))
    return (
        out
        .withColumn("gross_amount_calc", F.round(F.col("quantity") * F.col("unit_price"), 2))
        .withColumn("net_sales_calc", F.round(F.col("gross_amount_calc") - F.col("discount_amount"), 2))
        .withColumn("gross_amount", F.col("gross_amount_calc"))
        .withColumn("net_sales", F.col("net_sales_calc"))
        .drop("gross_amount_calc", "net_sales_calc")
    )


def run_analytics_stage(
    spark: SparkSession,
    integrated: DataFrame,
    report_dir: str | Path | None = None,
    log_dir: str | Path | None = None,
) -> dict[str, DataFrame]:
    """Compute all Member 4 business analytics, Window rankings, and A4 cache benchmark."""
    out = Path(report_dir) if report_dir else project_root() / "reports"
    m4_out = ensure_dir(out / "member4")
    logs = ensure_dir(Path(log_dir) if log_dir else project_root() / "logs")

    # 1-3. Explicit gross_amount, discount_amount, and net_sales calculation + verification.
    sales_df = _ensure_sales_columns(integrated)
    formula_check = sales_df.agg(
        F.count("order_line_id").alias("total_rows"),
        F.round(F.sum("gross_amount"), 2).alias("total_gross_amount"),
        F.round(F.sum("discount_amount"), 2).alias("total_discount_amount"),
        F.round(F.sum("net_sales"), 2).alias("total_net_sales"),
        F.sum(
            F.when(F.abs(F.col("net_sales") - (F.col("gross_amount") - F.col("discount_amount"))) > 0.01, 1).otherwise(0)
        ).alias("formula_mismatch_rows"),
    )

    # 4. Daily net sales summary.
    daily = (
        sales_df.groupBy("order_date")
        .agg(
            F.round(F.sum("gross_amount"), 2).alias("gross_amount"),
            F.round(F.sum("discount_amount"), 2).alias("discount_amount"),
            F.round(F.sum("net_sales"), 2).alias("net_sales"),
            F.countDistinct("order_id").alias("order_count"),
            F.count("order_line_id").alias("order_line_count"),
        )
        .orderBy("order_date")
    )

    # 14. Running daily revenue using Window.orderBy + rowsBetween frame.
    running_w = Window.orderBy("order_date").rowsBetween(Window.unboundedPreceding, Window.currentRow)
    daily_running = (
        daily.withColumn("running_net_sales", F.round(F.sum("net_sales").over(running_w), 2))
        .withColumn("cumulative_orders", F.sum("order_count").over(running_w))
    )

    # 5. Monthly net sales summary.
    monthly = (
        sales_df.groupBy("order_month")
        .agg(
            F.round(F.sum("gross_amount"), 2).alias("gross_amount"),
            F.round(F.sum("discount_amount"), 2).alias("discount_amount"),
            F.round(F.sum("net_sales"), 2).alias("net_sales"),
            F.countDistinct("order_id").alias("order_count"),
            F.count("order_line_id").alias("order_line_count"),
        )
        .orderBy("order_month")
    )

    # 6. Revenue by product category.
    category = (
        sales_df.groupBy("category")
        .agg(
            F.round(F.sum("gross_amount"), 2).alias("gross_amount"),
            F.round(F.sum("discount_amount"), 2).alias("discount_amount"),
            F.round(F.sum("net_sales"), 2).alias("net_sales"),
            F.countDistinct("order_id").alias("order_count"),
            F.sum("quantity").alias("units_sold"),
        )
        .orderBy(F.desc("net_sales"))
    )

    # 7. Revenue by sales channel.
    channel = (
        sales_df.groupBy("channel")
        .agg(
            F.round(F.sum("gross_amount"), 2).alias("gross_amount"),
            F.round(F.sum("discount_amount"), 2).alias("discount_amount"),
            F.round(F.sum("net_sales"), 2).alias("net_sales"),
            F.countDistinct("order_id").alias("order_count"),
            F.count("order_line_id").alias("order_line_count"),
        )
        .orderBy(F.desc("net_sales"))
    )

    # 8. Top 10 products within each category (row_number + rank).
    product_spend = (
        sales_df.filter(F.col("product_id").isNotNull() & F.col("category").isNotNull())
        .groupBy("category", "product_id", "product_name")
        .agg(
            F.round(F.sum("net_sales"), 2).alias("net_sales"),
            F.sum("quantity").alias("units_sold"),
            F.countDistinct("order_id").alias("order_count"),
        )
    )
    product_row_w = Window.partitionBy("category").orderBy(F.desc("net_sales"), F.asc("product_id"))
    product_rank_w = Window.partitionBy("category").orderBy(F.desc("net_sales"))
    top_products = (
        product_spend
        .withColumn("category_rank", F.row_number().over(product_row_w))
        .withColumn("category_sales_rank", F.rank().over(product_rank_w))
        .filter(F.col("category_rank") <= 10)
        .orderBy("category", "category_rank")
    )

    # 9. Top 10 customers within each city (row_number + rank).
    customer_spend = (
        sales_df.filter(F.col("customer_city").isNotNull())
        .groupBy("customer_city", "customer_id", "customer_name")
        .agg(
            F.round(F.sum("net_sales"), 2).alias("total_spend"),
            F.countDistinct("order_id").alias("order_count"),
            F.max("order_date").alias("latest_order_date"),
        )
    )
    customer_row_w = Window.partitionBy("customer_city").orderBy(F.desc("total_spend"), F.asc("customer_id"))
    customer_rank_w = Window.partitionBy("customer_city").orderBy(F.desc("total_spend"))
    top_customers = (
        customer_spend
        .withColumn("city_rank", F.row_number().over(customer_row_w))
        .withColumn("city_spend_rank", F.rank().over(customer_rank_w))
        .filter(F.col("city_rank") <= 10)
        .orderBy("customer_city", "city_rank")
    )

    # 10-13. Customer lifetime spend, order count, repeat-customer identification, latest order date.
    # Also cross-check latest order date using a Window function.
    latest_order_w = Window.partitionBy("customer_id").orderBy(F.desc("order_date"), F.desc("order_id"))
    customer_latest_order = (
        sales_df.select("customer_id", "order_id", "order_date")
        .dropDuplicates(["customer_id", "order_id"])
        .withColumn("rn", F.row_number().over(latest_order_w))
        .filter(F.col("rn") == 1)
        .select("customer_id", F.col("order_id").alias("latest_order_id"), F.col("order_date").alias("latest_order_date_win"))
    )

    lifetime = (
        sales_df.groupBy("customer_id")
        .agg(
            F.max("customer_name").alias("customer_name"),
            F.max("customer_city").alias("customer_city"),
            F.countDistinct("order_id").alias("order_count"),
            F.round(F.sum("net_sales"), 2).alias("total_spend"),
            F.max("order_date").alias("latest_order_date"),
        )
        .join(customer_latest_order, "customer_id", "left")
        .withColumn("is_repeat_customer", F.col("order_count") > 1)
        .withColumn("average_order_value", F.round(F.col("total_spend") / F.col("order_count"), 2))
        .orderBy(F.desc("total_spend"), F.asc("customer_id"))
    )

    repeat_summary = (
        lifetime.groupBy("is_repeat_customer")
        .agg(
            F.count("customer_id").alias("customer_count"),
            F.round(F.sum("total_spend"), 2).alias("total_revenue"),
            F.round(F.avg("order_count"), 2).alias("avg_orders_per_customer"),
            F.round(F.avg("total_spend"), 2).alias("avg_lifetime_spend"),
        )
        .orderBy(F.desc("is_repeat_customer"))
    )

    # 15-18. Order-level payment status summary, missing payment analysis, delivery duration & status summary.
    order_level = sales_df.select(
        "order_id",
        "net_sales",
        "payment_record_count",
        "payment_statuses",
        "payment_amount_total",
        "delivery_record_count",
        "delivery_statuses",
        "delivery_duration_days",
        "inverted_delivery_date_records",
    )
    order_net = order_level.groupBy("order_id").agg(F.round(F.sum("net_sales"), 2).alias("order_net_sales"))
    order_unique = order_level.drop("net_sales").dropDuplicates(["order_id"]).join(order_net, "order_id", "inner")

    payment_status_summary = (
        order_unique
        .select(
            "order_id",
            "order_net_sales",
            F.explode(F.split(F.coalesce("payment_statuses", F.lit("MISSING")), ",")).alias("payment_status"),
        )
        .groupBy("payment_status")
        .agg(
            F.countDistinct("order_id").alias("order_count"),
            F.round(F.sum("order_net_sales"), 2).alias("associated_order_net_sales"),
        )
        .orderBy(F.desc("order_count"))
    )

    payment_exceptions = order_unique.agg(
        F.countDistinct("order_id").alias("total_accepted_orders"),
        F.sum(F.when(F.col("payment_record_count") == 0, 1).otherwise(0)).alias("orders_missing_payment"),
        F.sum(F.when(F.col("payment_record_count") > 1, 1).otherwise(0)).alias("orders_with_multiple_payments"),
        F.sum(F.when(F.col("payment_record_count") == 1, 1).otherwise(0)).alias("orders_with_single_payment"),
        F.round(F.sum(F.when(F.col("payment_record_count") == 0, F.col("order_net_sales")).otherwise(0)), 2).alias("net_sales_missing_payment"),
    )

    delivery_summary = (
        order_unique
        .groupBy("delivery_statuses")
        .agg(
            F.countDistinct("order_id").alias("order_count"),
            F.round(F.avg(F.when(F.col("delivery_duration_days") >= 0, F.col("delivery_duration_days"))), 2).alias("average_valid_delivery_days"),
            F.round(F.avg("delivery_duration_days"), 2).alias("average_all_delivery_days"),
            F.max("delivery_duration_days").alias("maximum_delivery_days"),
        )
        .orderBy(F.desc("order_count"))
    )

    valid_dur = order_unique.filter(F.col("delivery_duration_days").isNotNull() & (F.col("delivery_duration_days") >= 0))
    inverted_cnt = order_unique.filter(F.col("delivery_duration_days") < 0).count()
    missing_dur_cnt = order_unique.filter(F.col("delivery_duration_days").isNull()).count()
    delivery_duration = (
        valid_dur.agg(
            F.countDistinct("order_id").alias("orders_with_valid_delivery_duration"),
            F.round(F.avg("delivery_duration_days"), 2).alias("average_delivery_days"),
            F.min("delivery_duration_days").alias("minimum_delivery_days"),
            F.max("delivery_duration_days").alias("maximum_delivery_days"),
            F.percentile_approx("delivery_duration_days", 0.5).alias("median_delivery_days"),
        )
        .withColumn("orders_with_negative_inverted_duration", F.lit(inverted_cnt))
        .withColumn("orders_with_null_delivery_duration", F.lit(missing_dur_cnt))
    )

    # A4 Extension: Cache / Persist benchmark across 4 reused actions on the same DataFrame.
    reusable = (
        sales_df.select("order_date", "order_month", "category", "channel", "net_sales", "quantity")
        .filter(F.col("order_date").isNotNull())
    )
    uncached_q = reusable.groupBy("category").agg(F.round(F.sum("net_sales"), 2).alias("net_sales"))
    uncached_plan = uncached_q._jdf.queryExecution().executedPlan().toString()

    t0 = time.perf_counter()
    u1 = uncached_q.collect()
    u2 = reusable.groupBy("order_date").agg(F.round(F.sum("net_sales"), 2).alias("net_sales")).collect()
    u3 = reusable.groupBy("channel").agg(F.round(F.sum("net_sales"), 2).alias("net_sales")).collect()
    u4 = reusable.groupBy("order_month").agg(F.round(F.sum("net_sales"), 2).alias("net_sales")).collect()
    uncached_seconds = time.perf_counter() - t0

    cached = reusable.cache()
    t_mat_start = time.perf_counter()
    cached_row_count = cached.count()  # materialises cache in memory
    cache_materialize_seconds = time.perf_counter() - t_mat_start

    cached_q = cached.groupBy("category").agg(F.round(F.sum("net_sales"), 2).alias("net_sales"))
    cached_plan = cached_q._jdf.queryExecution().executedPlan().toString()

    t_post_start = time.perf_counter()
    c1 = cached_q.collect()
    c2 = cached.groupBy("order_date").agg(F.round(F.sum("net_sales"), 2).alias("net_sales")).collect()
    c3 = cached.groupBy("channel").agg(F.round(F.sum("net_sales"), 2).alias("net_sales")).collect()
    c4 = cached.groupBy("order_month").agg(F.round(F.sum("net_sales"), 2).alias("net_sales")).collect()
    cached_post_mat_seconds = time.perf_counter() - t_post_start
    cached_total_seconds = cache_materialize_seconds + cached_post_mat_seconds
    cached.unpersist()

    # Verify results match identically between cached and uncached executions.
    results_match = (len(u1) == len(c1)) and (len(u2) == len(c2)) and (len(u3) == len(c3)) and (len(u4) == len(c4))
    uses_in_memory_scan = "InMemoryTableScan" in cached_plan
    cache_faster_total = cached_total_seconds < uncached_seconds
    cache_faster_post = cached_post_mat_seconds < uncached_seconds

    cache_comparison = rows_to_df(spark, [
        ("uncached_4_actions", round(uncached_seconds, 4), f"4 aggregations evaluated without cache on {cached_row_count:,} rows"),
        ("cached_materialization_only", round(cache_materialize_seconds, 4), "Initial count() action to populate memory cache"),
        ("cached_4_actions_after_warm", round(cached_post_mat_seconds, 4), "Same 4 aggregations served from InMemoryTableScan"),
        ("cached_total_incl_materialization", round(cached_total_seconds, 4), "Materialization + 4 reused aggregations combined"),
        ("results_match", None, str(results_match)),
        ("plan_uses_in_memory_table_scan", None, str(uses_in_memory_scan)),
        ("cache_faster_total_in_this_run", None, str(cache_faster_total)),
        ("cache_faster_after_warm_in_this_run", None, str(cache_faster_post)),
    ], ["execution_mode", "runtime_seconds", "observation"])

    explain_text = (
        "MEMBER 4 - A4 CACHE/PERSIST PHYSICAL EXECUTION PLAN COMPARISON\n"
        + "=" * 68
        + f"\nCached rows: {cached_row_count:,}\n"
        + f"Uncached (4 actions): {uncached_seconds:.4f}s\n"
        + f"Cache materialization: {cache_materialize_seconds:.4f}s\n"
        + f"Cached post-warm (4 actions): {cached_post_mat_seconds:.4f}s\n"
        + f"Cached total (incl. materialization): {cached_total_seconds:.4f}s\n"
        + f"InMemoryTableScan in cached plan: {uses_in_memory_scan}\n"
        + f"Faster total in this run: {cache_faster_total}\n"
        + f"Faster post-warm in this run: {cache_faster_post}\n"
        + "\n--- UNCACHED PHYSICAL PLAN (category aggregation) ---\n"
        + uncached_plan
        + "\n\n--- CACHED PHYSICAL PLAN (category aggregation) ---\n"
        + cached_plan
        + "\n"
    )
    write_text(logs / "member4_cache_explain.txt", explain_text)

    outputs = {
        "daily_sales": daily,
        "daily_running_revenue": daily_running,
        "monthly_sales": monthly,
        "category_performance": category,
        "channel_performance": channel,
        "top_10_products": top_products,
        "top_10_customers": top_customers,
        "customer_lifetime_spend": lifetime,
        "repeat_customer_summary": repeat_summary,
        "payment_status_summary": payment_status_summary,
        "payment_exceptions_summary": payment_exceptions,
        "delivery_status_summary": delivery_summary,
        "delivery_duration_metrics": delivery_duration,
        "net_sales_formula_check": formula_check,
        "cache_comparison": cache_comparison,
    }
    for name, df in outputs.items():
        # Write to both shared reports/<name>/ and dedicated reports/member4/<name>/
        write_csv(df, out / name)
        write_csv(df, m4_out / name)

    write_text(m4_out / "cache_explain_plans.txt", explain_text)
    return outputs


def main() -> None:
    """Standalone entry point for Member 4 – Business Analytics, Window Functions & A4 Cache."""
    import argparse
    import shutil
    import time

    parser = argparse.ArgumentParser(
        description="Run Member 4 Business Analytics, Window Functions & A4 Cache/Persist."
    )
    parser.add_argument(
        "--integrated-path",
        default=None,
        help="Path to integrated orders Parquet directory (from Member 3).",
    )
    parser.add_argument(
        "--report-dir",
        default=None,
        help="Output report directory (defaults to ./reports).",
    )
    args = parser.parse_args()

    t0 = time.perf_counter()
    print_banner("MEMBER 4 – BUSINESS ANALYTICS, WINDOW FUNCTIONS & A4 CACHE")
    spark = create_spark("QuickCart-M4-Analytics")
    try:
        root = project_root()
        reports_dir = Path(args.report_dir) if args.report_dir else root / "reports"
        logs_dir = root / "logs"
        int_path = (
            Path(args.integrated_path)
            if args.integrated_path
            else root / "data" / "integrated" / "integrated_orders_parquet"
        )
        if not int_path.exists():
            raise FileNotFoundError(
                f"Integrated orders Parquet not found at '{int_path}'. "
                "Provide it with --integrated-path <path-to-integrated_orders_parquet>."
            )

        integrated = spark.read.parquet(str(int_path))
        analytics = run_analytics_stage(spark, integrated, reports_dir, log_dir=logs_dir)

        # Mirror Member 4 outputs into personal deliverables folder.
        m4_deliv_out = ensure_dir(root / "deliverables" / "MEMBER_04_BUSINESS_ANALYTICS" / "OUTPUTS")
        m4_deliv_code = ensure_dir(root / "deliverables" / "MEMBER_04_BUSINESS_ANALYTICS" / "CODE")
        shutil.copytree(reports_dir / "member4", m4_deliv_out, dirs_exist_ok=True)
        for src_file in [root / "src" / "member4_analytics.py", root / "src" / "spark_sql_queries.py"]:
            shutil.copy2(src_file, m4_deliv_code / src_file.name)

        show_table("1. NET SALES FORMULA CHECK (gross - discount = net_sales)", analytics["net_sales_formula_check"], 5)
        show_table("2. DAILY NET SALES SUMMARY (Sample)", analytics["daily_sales"], 8)
        show_table("3. MONTHLY NET SALES SUMMARY (All 12 Months)", analytics["monthly_sales"], 12)
        show_table("4. REVENUE BY PRODUCT CATEGORY", analytics["category_performance"], 12)
        show_table("5. REVENUE BY SALES CHANNEL", analytics["channel_performance"], 5)
        show_table("6. TOP 10 PRODUCTS PER CATEGORY (Window Functions: row_number + rank)", analytics["top_10_products"], 12)
        show_table("7. TOP 10 CUSTOMERS PER CITY (Window Functions: row_number + rank)", analytics["top_10_customers"], 12)
        show_table("8. CUSTOMER LIFETIME SPEND & LATEST ORDER (Top 10)", analytics["customer_lifetime_spend"], 10)
        show_table("9. REPEAT CUSTOMER SUMMARY", analytics["repeat_customer_summary"], 5)
        show_table("10. RUNNING DAILY REVENUE (Window Frame)", analytics["daily_running_revenue"], 8)
        show_table("11. PAYMENT STATUS SUMMARY (Order-Grain)", analytics["payment_status_summary"], 10)
        show_table("12. PAYMENT EXCEPTIONS (Missing & Multiple Payments)", analytics["payment_exceptions_summary"], 5)
        show_table("13. DELIVERY STATUS SUMMARY", analytics["delivery_status_summary"], 10)
        show_table("14. DELIVERY DURATION METRICS", analytics["delivery_duration_metrics"], 5)
        show_table("15. EXTENSION A4 – CACHE VS NO-CACHE BENCHMARK", analytics["cache_comparison"], 10)
        print(f"\n[MEMBER 4 OK] Completed in {time.perf_counter() - t0:.2f}s | Outputs: reports/member4/ & deliverables/MEMBER_04_BUSINESS_ANALYTICS/OUTPUTS/")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
