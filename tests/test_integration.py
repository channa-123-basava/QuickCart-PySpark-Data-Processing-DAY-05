from decimal import Decimal

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.integration import build_integration_summary, integrate_datasets
from src.reconciliation import build_reconciliation_report


def _spark():
    return (
        SparkSession.builder.master("local[1]")
        .appName("QuickCart-IntegrationTests")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


def _clean_datasets(spark):
    orders = spark.createDataFrame(
        [
            (
                "O1",
                "OL1",
                "2025-01-01",
                "C1",
                "P1",
                "2",
                "10",
                "2",
                "WEB",
                "Bengaluru",
            ),
            (
                "O2",
                "OL2",
                "2025-01-02",
                "C999",
                "P999",
                "1",
                "5",
                "0",
                "MOBILE",
                "Pune",
            ),
            (
                "O3",
                "OL3",
                "2025-01-03",
                "C3",
                "P3",
                "3",
                "7",
                "1",
                "WEB",
                "Delhi",
            ),
        ],
        [
            "order_id",
            "order_line_id",
            "order_date",
            "customer_id",
            "product_id",
            "quantity",
            "unit_price",
            "discount",
            "channel",
            "city",
        ],
    )
    customers = spark.createDataFrame(
        [
            ("C1", "Customer 1", "c1@example.com", "Consumer", "2025-01-01"),
            ("C3", "Customer 3", "c3@example.com", "Corporate", "2025-01-01"),
        ],
        [
            "customer_id",
            "customer_name",
            "email",
            "customer_segment",
            "registration_date",
        ],
    )
    products = spark.createDataFrame(
        [
            ("P1", "Product 1", "Books", "Brand 1", "10"),
            ("P3", "Product 3", "Books", "Brand 3", "7"),
        ],
        [
            "product_id",
            "product_name",
            "category",
            "brand",
            "list_price",
        ],
    )
    payments = spark.createDataFrame(
        [
            ("PAY1", "O1", "2025-01-01", "10", "PAID"),
            ("PAY2", "O1", "2025-01-02", "20", "PAID"),
            ("PAY3", "O2", "2025-01-03", "5", "PENDING"),
            ("PAY4", "O4", "2025-01-04", "99", "PAID"),
        ],
        [
            "payment_id",
            "order_id",
            "payment_date",
            "payment_amount",
            "payment_status",
        ],
    )
    deliveries = spark.createDataFrame(
        [
            ("DEL1", "O1", "2025-01-01", "2025-01-03", "DELIVERED"),
            ("DEL2", "O1", "2025-01-04", "2025-01-05", "DELIVERED"),
            ("DEL3", "O2", "2025-01-03", "2025-01-04", "IN_TRANSIT"),
            ("DEL4", "O4", "2025-01-04", "2025-01-05", "DELIVERED"),
        ],
        [
            "delivery_id",
            "order_id",
            "dispatch_date",
            "delivery_date",
            "delivery_status",
        ],
    )
    return {
        "orders": orders,
        "customers": customers,
        "products": products,
        "payments": payments,
        "deliveries": deliveries,
    }


def test_join_aggregation_and_row_preservation():
    spark = _spark()
    clean = _clean_datasets(spark)
    result = integrate_datasets(clean)

    assert result.metrics["input_order_lines"] == 3
    assert result.metrics["integrated_order_lines"] == 3
    assert result.metrics["unmatched_customer_count"] == 1
    assert result.metrics["unmatched_product_count"] == 1
    assert result.metrics["missing_payment_count"] == 1
    assert result.metrics["missing_delivery_count"] == 1
    assert result.metrics["unmatched_payment_count"] == 1
    assert result.metrics["unmatched_delivery_count"] == 1
    assert result.metrics["multiple_payment_count"] == 1
    assert result.metrics["multiple_delivery_count"] == 1

    line = result.integrated.filter(
        F.col("order_line_id") == "OL1"
    ).first()
    assert line["payment_count"] == 2
    assert line["total_payment_amount"] == Decimal("30.00")
    assert line["delivery_count"] == 2
    assert line["gross_amount"] == Decimal("20.00")
    assert line["net_sales"] == Decimal("18.00")
    assert result.integrated.groupBy("order_line_id").count().filter(
        F.col("count") > 1
    ).count() == 0


def test_t03_summary_join_prevents_multiplication():
    spark = _spark()
    clean = _clean_datasets(spark)
    result = integrate_datasets(clean)
    summary = build_integration_summary(spark, result, clean)
    rows = {
        row["metric_name"]: row
        for row in summary.collect()
    }
    assert rows["t03_problematic_payment_join"]["output_rows"] > 3
    assert rows["t03_problematic_delivery_join"]["output_rows"] > 3
    assert rows["t03_corrected_summary_join"]["output_rows"] == 3
    assert rows["t03_corrected_summary_join"][
        "duplicate_order_line_key_count"
    ] == 0


def test_reconciliation_correctness():
    spark = _spark()
    clean = _clean_datasets(spark)
    result = integrate_datasets(clean)
    rejected = spark.createDataFrame(
        [], clean["orders"].schema
    )
    report = build_reconciliation_report(
        spark,
        clean["orders"],
        clean["orders"],
        rejected,
        result.integrated,
        result.unmatched_customers,
        result.unmatched_products,
        result.missing_payments,
        result.missing_deliveries,
        result.unmatched_payments,
        result.unmatched_deliveries,
    )
    checks = {
        row["check_name"]: row
        for row in report.collect()
    }
    assert checks["accepted_plus_rejected"]["status"] == "PASS"
    assert checks["integrated_order_lines"]["status"] == "PASS"
    assert checks["net_sales_total"]["status"] == "PASS"
