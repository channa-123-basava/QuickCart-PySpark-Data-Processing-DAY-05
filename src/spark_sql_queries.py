"""Member 4 – Spark SQL Business Analytics & Validation Queries.

Owner: Member 4 (Personal Contribution)
Executes independent Spark SQL equivalents of the PySpark DataFrame & Window
analytics to cross-validate revenue, rankings, customer metrics, payments,
deliveries, and reconciliation invariants.
"""
from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from .common import ensure_dir, project_root, rows_to_df, write_csv

SQL_REPORTS = {
    "spark_sql_daily_sales": """
        SELECT order_date,
               ROUND(SUM(gross_amount), 2) AS gross_amount,
               ROUND(SUM(discount_amount), 2) AS discount_amount,
               ROUND(SUM(net_sales), 2) AS net_sales,
               COUNT(DISTINCT order_id) AS order_count,
               COUNT(*) AS order_line_count
        FROM integrated_orders
        GROUP BY order_date
        ORDER BY order_date
    """,
    "spark_sql_daily_running_revenue": """
        WITH daily AS (
            SELECT order_date,
                   ROUND(SUM(net_sales), 2) AS net_sales,
                   COUNT(DISTINCT order_id) AS order_count
            FROM integrated_orders
            GROUP BY order_date
        )
        SELECT order_date,
               net_sales,
               order_count,
               ROUND(SUM(net_sales) OVER (
                   ORDER BY order_date ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
               ), 2) AS running_net_sales
        FROM daily
        ORDER BY order_date
    """,
    "spark_sql_monthly_sales": """
        SELECT order_month,
               ROUND(SUM(gross_amount), 2) AS gross_amount,
               ROUND(SUM(discount_amount), 2) AS discount_amount,
               ROUND(SUM(net_sales), 2) AS net_sales,
               COUNT(DISTINCT order_id) AS order_count,
               COUNT(*) AS order_line_count
        FROM integrated_orders
        GROUP BY order_month
        ORDER BY order_month
    """,
    "spark_sql_category_performance": """
        SELECT category,
               ROUND(SUM(net_sales), 2) AS net_sales,
               COUNT(DISTINCT order_id) AS order_count,
               SUM(quantity) AS units_sold
        FROM integrated_orders
        GROUP BY category
        ORDER BY net_sales DESC
    """,
    "spark_sql_channel_performance": """
        SELECT channel,
               ROUND(SUM(net_sales), 2) AS net_sales,
               COUNT(DISTINCT order_id) AS order_count,
               COUNT(*) AS order_line_count
        FROM integrated_orders
        GROUP BY channel
        ORDER BY net_sales DESC
    """,
    "spark_sql_top_10_products": """
        WITH product_totals AS (
            SELECT category, product_id, product_name,
                   ROUND(SUM(net_sales), 2) AS net_sales,
                   SUM(quantity) AS units_sold
            FROM integrated_orders
            WHERE category IS NOT NULL AND product_id IS NOT NULL
            GROUP BY category, product_id, product_name
        ), ranked AS (
            SELECT *,
                   ROW_NUMBER() OVER (
                       PARTITION BY category ORDER BY net_sales DESC, product_id ASC
                   ) AS category_rank,
                   RANK() OVER (
                       PARTITION BY category ORDER BY net_sales DESC
                   ) AS category_sales_rank
            FROM product_totals
        )
        SELECT * FROM ranked WHERE category_rank <= 10
        ORDER BY category, category_rank
    """,
    "spark_sql_top_10_customers": """
        WITH customer_totals AS (
            SELECT customer_city, customer_id, customer_name,
                   ROUND(SUM(net_sales), 2) AS total_spend,
                   COUNT(DISTINCT order_id) AS order_count,
                   MAX(order_date) AS latest_order_date
            FROM integrated_orders
            WHERE customer_city IS NOT NULL
            GROUP BY customer_city, customer_id, customer_name
        ), ranked AS (
            SELECT *,
                   ROW_NUMBER() OVER (
                       PARTITION BY customer_city ORDER BY total_spend DESC, customer_id ASC
                   ) AS city_rank,
                   RANK() OVER (
                       PARTITION BY customer_city ORDER BY total_spend DESC
                   ) AS city_spend_rank
            FROM customer_totals
        )
        SELECT * FROM ranked WHERE city_rank <= 10
        ORDER BY customer_city, city_rank
    """,
    "spark_sql_customer_lifetime_spend": """
        SELECT customer_id,
               MAX(customer_name) AS customer_name,
               MAX(customer_city) AS customer_city,
               COUNT(DISTINCT order_id) AS order_count,
               ROUND(SUM(net_sales), 2) AS total_spend,
               MAX(order_date) AS latest_order_date,
               COUNT(DISTINCT order_id) > 1 AS is_repeat_customer
        FROM integrated_orders
        GROUP BY customer_id
        ORDER BY total_spend DESC, customer_id ASC
    """,
    "spark_sql_payment_status_summary": """
        WITH order_level AS (
            SELECT DISTINCT order_id, COALESCE(payment_statuses, 'MISSING') AS payment_statuses
            FROM integrated_orders
        ), exploded AS (
            SELECT order_id, EXPLODE(SPLIT(payment_statuses, ',')) AS payment_status
            FROM order_level
        )
        SELECT payment_status, COUNT(DISTINCT order_id) AS order_count
        FROM exploded
        GROUP BY payment_status
        ORDER BY order_count DESC
    """,
    "spark_sql_delivery_status_summary": """
        WITH order_level AS (
            SELECT DISTINCT order_id, delivery_statuses, delivery_duration_days
            FROM integrated_orders
        )
        SELECT delivery_statuses,
               COUNT(DISTINCT order_id) AS order_count,
               ROUND(AVG(CASE WHEN delivery_duration_days >= 0 THEN delivery_duration_days END), 2) AS average_valid_delivery_days,
               MAX(delivery_duration_days) AS maximum_delivery_days
        FROM order_level
        GROUP BY delivery_statuses
        ORDER BY order_count DESC
    """,
    "spark_sql_net_sales_formula_validation": """
        SELECT COUNT(*) AS total_rows,
               ROUND(SUM(quantity * unit_price), 2) AS sum_gross_formula,
               ROUND(SUM(discount_amount), 2) AS sum_discount,
               ROUND(SUM((quantity * unit_price) - discount_amount), 2) AS sum_net_formula,
               ROUND(SUM(net_sales), 2) AS sum_net_column,
               SUM(CASE WHEN ABS(net_sales - ((quantity * unit_price) - discount_amount)) > 0.01 THEN 1 ELSE 0 END) AS mismatch_rows
        FROM integrated_orders
    """,
}

VALIDATION_SQL = {
    "duplicate_order_line_keys": """
        SELECT order_line_id, COUNT(*) AS source_count
        FROM raw_orders
        WHERE order_line_id IS NOT NULL AND TRIM(order_line_id) <> ''
        GROUP BY order_line_id HAVING COUNT(*) > 1
    """,
    "unmatched_customer_keys": """
        SELECT o.customer_id, COUNT(*) AS order_line_count
        FROM accepted_order_lines o LEFT JOIN clean_customers c
          ON o.customer_id = c.customer_id
        WHERE c.customer_id IS NULL GROUP BY o.customer_id
    """,
    "unmatched_product_keys": """
        SELECT o.product_id, COUNT(*) AS order_line_count
        FROM accepted_order_lines o LEFT JOIN clean_products p
          ON o.product_id = p.product_id
        WHERE p.product_id IS NULL GROUP BY o.product_id
    """,
    "multiple_payment_orders": """
        SELECT order_id, COUNT(*) AS payment_record_count
        FROM raw_payments GROUP BY order_id HAVING COUNT(*) > 1
    """,
    "multiple_delivery_orders": """
        SELECT order_id, COUNT(*) AS delivery_record_count
        FROM raw_deliveries GROUP BY order_id HAVING COUNT(*) > 1
    """,
    "orders_missing_payments": """
        SELECT DISTINCT o.order_id
        FROM accepted_order_lines o LEFT JOIN raw_payments p ON o.order_id = p.order_id
        WHERE p.order_id IS NULL
    """,
    "orders_missing_deliveries": """
        SELECT DISTINCT o.order_id
        FROM accepted_order_lines o LEFT JOIN raw_deliveries d ON o.order_id = d.order_id
        WHERE d.order_id IS NULL
    """,
}


def run_spark_sql_reports(
    spark: SparkSession,
    accepted_orders: DataFrame,
    rejected_orders: DataFrame,
    integrated: DataFrame,
    clean_customers: DataFrame,
    clean_products: DataFrame,
    raw_orders: DataFrame,
    raw_payments: DataFrame,
    raw_deliveries: DataFrame,
    report_dir: str | Path | None = None,
) -> dict[str, DataFrame]:
    out = Path(report_dir) if report_dir else project_root() / "reports"
    m4_out = ensure_dir(out / "member4")

    integrated.createOrReplaceTempView("integrated_orders")
    accepted_orders.createOrReplaceTempView("accepted_order_lines")
    rejected_orders.createOrReplaceTempView("rejected_order_lines")
    clean_customers.createOrReplaceTempView("clean_customers")
    clean_products.createOrReplaceTempView("clean_products")
    raw_orders.createOrReplaceTempView("raw_orders")
    raw_payments.createOrReplaceTempView("raw_payments")
    raw_deliveries.createOrReplaceTempView("raw_deliveries")

    results: dict[str, DataFrame] = {}
    for name, sql in SQL_REPORTS.items():
        df = spark.sql(sql)
        write_csv(df, out / name)
        results[name] = df

    validation_counts = []
    for name, sql in VALIDATION_SQL.items():
        df = spark.sql(sql)
        write_csv(df, out / f"sql_check_{name}")
        validation_counts.append((name, df.count()))
        results[f"sql_check_{name}"] = df

    accepted_count = accepted_orders.count()
    rejected_count = rejected_orders.count()
    integrated_count = integrated.count()
    accepted_sales = accepted_orders.agg(F.round(F.sum("net_sales"), 2).alias("v")).first()["v"] or 0
    integrated_sales = integrated.agg(F.round(F.sum("net_sales"), 2).alias("v")).first()["v"] or 0
    formula_row = results["spark_sql_net_sales_formula_validation"].first()

    # Cross-check Spark SQL totals vs DataFrame net_sales.
    summary = rows_to_df(spark, [
        ("accepted_order_lines", str(accepted_count)),
        ("rejected_order_lines", str(rejected_count)),
        ("integrated_order_lines", str(integrated_count)),
        ("accepted_net_sales_before_integration", str(accepted_sales)),
        ("integrated_net_sales_after_integration", str(integrated_sales)),
        ("net_sales_difference", str(round(float(integrated_sales - accepted_sales), 2))),
        ("sql_formula_mismatch_rows", str(formula_row["mismatch_rows"])),
        *[(f"{name}_count", str(count)) for name, count in validation_counts],
    ], ["validation", "result"])

    write_csv(summary, out / "spark_sql_validation_summary")
    write_csv(summary, m4_out / "spark_sql_validation_summary")
    results["spark_sql_validation_summary"] = summary

    combined_sql = "\n\n".join(
        f"-- {name}\n{query.strip()};" for name, query in {**SQL_REPORTS, **VALIDATION_SQL}.items()
    )
    (out / "spark_sql_queries.sql").write_text(combined_sql, encoding="utf-8")
    (m4_out / "spark_sql_queries.sql").write_text(combined_sql, encoding="utf-8")
    return results
