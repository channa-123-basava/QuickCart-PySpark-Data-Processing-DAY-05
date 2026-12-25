from pyspark.sql import SparkSession

from src.cleaning import clean_dataset
from src.quality import validate_orders


def _spark():
    return (
        SparkSession.builder.master("local[1]")
        .appName("QuickCart-CleaningTests")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


def _orders_df(spark, rows):
    return spark.createDataFrame(
        rows,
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


def test_exact_duplicate_is_rejected_once_and_reconciles():
    spark = _spark()
    row = (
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
    )
    result = clean_dataset(
        _orders_df(spark, [row, row]),
        validate_orders,
        ["order_line_id"],
        "orders",
    )
    assert result.metrics["input_count"] == 2
    assert result.metrics["accepted_count"] == 1
    assert result.metrics["rejected_count"] == 1
    assert result.metrics["exact_duplicate_rows_before"] == 1
    assert "exact_duplicate_row" in result.rejected.first()[
        "rejection_reason"
    ]


def test_conflicting_duplicate_key_rejects_all_records():
    spark = _spark()
    first = (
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
    )
    second = first[:-1] + ("MOBILE",)
    result = clean_dataset(
        _orders_df(spark, [first, second]),
        validate_orders,
        ["order_line_id"],
        "orders",
    )
    assert result.metrics["accepted_count"] == 0
    assert result.metrics["rejected_count"] == 2
    assert result.rejected.filter(
        result.rejected.rejection_reason.contains(
            "conflicting_duplicate_order_line_id"
        )
    ).count() == 2


def test_null_key_and_multiple_reasons_are_preserved():
    spark = _spark()
    row = (
        "O1",
        "",
        "bad-date",
        "C1",
        "P1",
        "bad",
        "bad",
        "bad",
        "UNKNOWN",
        "",
    )
    result = clean_dataset(
        _orders_df(spark, [row]),
        validate_orders,
        ["order_line_id"],
        "orders",
    )
    reason = result.rejected.first()["rejection_reason"]
    assert "null_or_empty_order_line_id" in reason
    assert "invalid_quantity" in reason
    assert "invalid_unit_price" in reason
    assert "invalid_discount" in reason
