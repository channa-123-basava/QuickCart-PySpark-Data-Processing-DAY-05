from decimal import Decimal

from pyspark.sql import SparkSession

from src.quality import (
    build_advanced_quality_report,
    validate_customers,
    validate_orders,
)


def _spark():
    return (
        SparkSession.builder.master("local[1]")
        .appName("QuickCart-QualityTests")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


def test_orders_validation_rules():
    spark = _spark()
    df = spark.createDataFrame(
        [
            (
                "",
                "OL1",
                "2025-19-45",
                "C1",
                "P1",
                "0",
                "bad_price",
                "bad_discount",
                "UNKNOWN_CHANNEL",
                "",
            )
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
    reason = validate_orders(df).first()["rejection_reason"]
    for expected in [
        "null_or_empty_order_id",
        "invalid_quantity",
        "invalid_unit_price",
        "invalid_discount",
        "invalid_order_date",
        "invalid_channel",
        "invalid_city",
    ]:
        assert expected in reason


def test_discount_must_not_exceed_gross():
    spark = _spark()
    df = spark.createDataFrame(
        [
            (
                "O1",
                "OL1",
                "2025-01-01",
                "C1",
                "P1",
                "2",
                "10",
                "21",
                "WEB",
                "Bengaluru",
            )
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
    assert "discount_exceeds_gross" in validate_orders(df).first()[
        "rejection_reason"
    ]


def test_customer_email_validation():
    spark = _spark()
    df = spark.createDataFrame(
        [
            (
                "C1",
                "Customer",
                "invalid-email",
                "Bengaluru",
                "Consumer",
                "2025-01-01",
            )
        ],
        [
            "customer_id",
            "customer_name",
            "email",
            "city",
            "customer_segment",
            "registration_date",
        ],
    )
    assert "invalid_email" in validate_customers(df).first()[
        "rejection_reason"
    ]


def test_advanced_quality_checks():
    spark = _spark()
    orders = spark.createDataFrame(
        [("O1", "OL1", "2", "300000")],
        ["order_id", "order_line_id", "quantity", "unit_price"],
    )
    payments = spark.createDataFrame(
        [("PAY1", "O1"), ("PAY1", "O2")],
        ["payment_id", "order_id"],
    )
    deliveries = spark.createDataFrame(
        [("DEL1", "O1", "2025-02-01", "2025-01-01")],
        ["delivery_id", "order_id", "dispatch_date", "delivery_date"],
    )
    report = build_advanced_quality_report(
        spark,
        orders,
        payments,
        deliveries,
        Decimal("500000"),
    )
    rule_ids = {row["rule_id"] for row in report.collect()}
    assert {
        "A6_DUPLICATE_PAYMENT_REFERENCES",
        "A6_DELIVERY_BEFORE_DISPATCH",
        "A6_HIGH_TRANSACTION_VALUE",
    }.issubset(rule_ids)
