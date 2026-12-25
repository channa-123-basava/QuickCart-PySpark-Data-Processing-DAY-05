"""Compatibility boundary for the merged Member 2/3 and Member 4/5 APIs.

Keep original team outputs immutable. Typed downstream views retain the accepted
line grain, attach only one row per customer/order, and preserve the sales totals.
"""
from pyspark.sql import functions as F


def typed_orders(orders):
    out = (orders
           .withColumn("order_date", F.try_to_date(F.trim("order_date"), "yyyy-MM-dd"))
           .withColumn("quantity", F.expr("try_cast(trim(quantity) as int)"))
           .withColumn("unit_price", F.expr("try_cast(trim(unit_price) as decimal(18,2))"))
           .withColumn("discount", F.expr("try_cast(trim(discount) as decimal(18,2))"))
           .withColumn("order_month", F.date_format("order_date", "yyyy-MM"))
           .withColumn("gross_amount", F.col("quantity") * F.col("unit_price"))
           .withColumn("discount_amount", F.col("discount"))
           .withColumn("net_sales", F.col("gross_amount") - F.col("discount_amount")))
    return out


def _unique(df, key):
    r = df.agg(F.count("*").alias("rows"), F.countDistinct(key).alias("keys")).first()
    if r.rows != r.keys:
        raise ValueError(f"Null or duplicate {key}: rows={r.rows}, distinct={r.keys}")
    return r.rows


def adapt_integrated(integrated, customers, deliveries, rejected_deliveries):
    # Member 3 retained the order city; use the actual clean master city, not a
    # fabricated fallback, for Member 4's customer rankings.
    customer_city = customers.select("customer_id", F.col("city").alias("customer_city"))
    _unique(customer_city, "customer_id")
    # One duration per order: earliest accepted dispatch to latest accepted delivery.
    # Both dates come from accepted events; do not mix rejected events into revenue.
    earliest_dispatch = deliveries.groupBy("order_id").agg(
        F.min(F.try_to_date(F.trim("dispatch_date"), "yyyy-MM-dd")).alias("first_dispatch_date")
    )
    # Preserve the number of rejected inverted-date records as a quality diagnostic.
    inverted = (rejected_deliveries
                .filter(F.try_to_date(F.trim("delivery_date"), "yyyy-MM-dd")
                        < F.try_to_date(F.trim("dispatch_date"), "yyyy-MM-dd"))
                .groupBy("order_id").agg(F.count("*").alias("inverted_delivery_date_records")))
    out = (integrated.join(customer_city, "customer_id", "left")
           .join(earliest_dispatch, "order_id", "left")
           .join(inverted, "order_id", "left")
           .withColumn("payment_record_count", F.coalesce(F.col("payment_count"), F.lit(0)))
           .withColumn("payment_statuses", F.coalesce(F.col("payment_status_summary"), F.lit("MISSING")))
           .withColumn("payment_amount_total", F.col("total_payment_amount"))
           .withColumn("delivery_record_count", F.coalesce(F.col("delivery_count"), F.lit(0)))
           .withColumn("delivery_statuses", F.coalesce(F.col("delivery_status_summary"), F.lit("MISSING")))
           .withColumn("delivery_duration_days", F.datediff("latest_delivery_date", "first_dispatch_date"))
           .withColumn("inverted_delivery_date_records",
                       F.coalesce(F.col("inverted_delivery_date_records"), F.lit(0))))
    # Retain Member 3's original calculated amounts; validate against the independently
    # typed accepted orders rather than silently replacing them.
    return (out.withColumn("order_date", F.try_to_date(F.trim("order_date"), "yyyy-MM-dd"))
            .withColumn("quantity", F.expr("try_cast(trim(quantity) as int)"))
            .withColumn("unit_price", F.expr("try_cast(trim(unit_price) as decimal(18,2))"))
            .withColumn("discount", F.expr("try_cast(trim(discount) as decimal(18,2))"))
            .withColumn("order_month", F.date_format("order_date", "yyyy-MM")))


def validate_line_contract(accepted, integrated):
    cols = ["order_line_id", "order_id", "order_date", "customer_id", "product_id",
            "quantity", "unit_price", "discount", "channel", "city",
            "gross_amount", "discount_amount", "net_sales", "order_month"]
    n = _unique(accepted, "order_line_id")
    if _unique(integrated, "order_line_id") != n:
        raise ValueError("Adapter changed the accepted order-line grain")
    for df in (accepted, integrated):
        required = ("order_date", "quantity", "unit_price", "discount", "net_sales", "order_month")
        pred = F.lit(False)
        for c in required:
            pred = pred | F.col(c).isNull()
        if df.filter(pred).limit(1).count():
            raise ValueError("Unexpected null after typing a validated order line")
    a, b = accepted.select(*cols), integrated.select(*cols)
    if a.exceptAll(b).limit(1).count() or b.exceptAll(a).limit(1).count():
        raise ValueError("Core order-line content differs after integration")
    return n, accepted.agg(F.sum("net_sales")).first()[0]


def cross_validate_analytics(analytics, sql):
    """Compare independent DataFrame and SQL results on their common metrics."""
    spec = {
        "daily_sales": ["order_date", "gross_amount", "discount_amount", "net_sales", "order_count", "order_line_count"],
        "monthly_sales": ["order_month", "gross_amount", "discount_amount", "net_sales", "order_count", "order_line_count"],
        "category_performance": ["category", "net_sales", "order_count", "units_sold"],
        "channel_performance": ["channel", "net_sales", "order_count", "order_line_count"],
        "top_10_products": ["category", "product_id", "product_name", "net_sales", "units_sold", "category_rank", "category_sales_rank"],
        "top_10_customers": ["customer_city", "customer_id", "customer_name", "total_spend", "order_count", "latest_order_date", "city_rank", "city_spend_rank"],
        "customer_lifetime_spend": ["customer_id", "customer_name", "customer_city", "order_count", "total_spend", "latest_order_date", "is_repeat_customer"],
        "daily_running_revenue": ["order_date", "net_sales", "order_count", "running_net_sales"],
        "payment_status_summary": ["payment_status", "order_count"],
        "delivery_status_summary": ["delivery_statuses", "order_count", "average_valid_delivery_days", "maximum_delivery_days"],
    }
    rows = []
    for name, cols in spec.items():
        a, b = analytics[name].select(*cols), sql["spark_sql_" + name].select(*cols)
        if a.exceptAll(b).limit(1).count() or b.exceptAll(a).limit(1).count():
            raise ValueError(f"DataFrame / Spark SQL mismatch: {name}")
        rows.append((name, a.count(), "PASS"))
    if analytics["net_sales_formula_check"].first()["formula_mismatch_rows"] != 0:
        raise ValueError("DataFrame net sales formula mismatch")
    if sql["spark_sql_net_sales_formula_validation"].first()["mismatch_rows"] != 0:
        raise ValueError("Spark SQL net sales formula mismatch")
    return rows
