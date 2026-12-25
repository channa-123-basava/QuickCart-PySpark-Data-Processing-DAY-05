from decimal import Decimal
from typing import Dict

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


def _safe_cast(field: str, data_type: str):
    return F.expr(f"try_cast(trim(`{field}`) as {data_type})")


def _net_sales(df: DataFrame) -> DataFrame:
    quantity = _safe_cast("quantity", "int")
    unit_price = _safe_cast("unit_price", "decimal(18,2)")
    discount = _safe_cast("discount", "decimal(18,2)")
    return df.withColumn(
        "net_sales",
        quantity * unit_price - discount,
    )


def _sum_net_sales(df: DataFrame) -> Decimal:
    value = _net_sales(df).agg(
        F.sum("net_sales").alias("__net_sales")
    ).first()["__net_sales"]
    return Decimal(str(value or 0))


def _check(
    check_name: str,
    source_value: object,
    expected_value: object,
    actual_value: object,
    status: str,
    reason: str,
) -> Dict[str, str]:
    return {
        "check_name": check_name,
        "source_value": str(source_value),
        "expected_value": str(expected_value),
        "actual_value": str(actual_value),
        "difference": str(
            Decimal(str(actual_value)) - Decimal(str(expected_value))
        ),
        "status": status,
        "reason": reason,
    }


def build_reconciliation_report(
    spark: SparkSession,
    raw_orders: DataFrame,
    clean_orders: DataFrame,
    rejected_orders: DataFrame,
    integrated: DataFrame,
    unmatched_customers: DataFrame,
    unmatched_products: DataFrame,
    missing_payments: DataFrame,
    missing_deliveries: DataFrame,
    unmatched_payments: DataFrame,
    unmatched_deliveries: DataFrame,
) -> DataFrame:
    raw_count = raw_orders.count()
    clean_count = clean_orders.count()
    rejected_count = rejected_orders.count()
    integrated_count = integrated.count()
    accepted_net_sales = _sum_net_sales(clean_orders)
    integrated_net_sales = _sum_net_sales(integrated)

    rows = [
        _check(
            "source_order_rows",
            raw_count,
            raw_count,
            raw_count,
            "PASS",
            "Original source order-line row count.",
        ),
        _check(
            "accepted_plus_rejected",
            raw_count,
            raw_count,
            clean_count + rejected_count,
            "PASS" if raw_count == clean_count + rejected_count else "FAIL",
            "Accepted and rejected rows must reconcile to source.",
        ),
        _check(
            "integrated_order_lines",
            clean_count,
            clean_count,
            integrated_count,
            "PASS" if clean_count == integrated_count else "FAIL",
            "Integrated output must preserve the clean order-line grain.",
        ),
        _check(
            "customer_join_grain",
            clean_count,
            clean_count,
            integrated_count,
            "PASS" if clean_count == integrated_count else "FAIL",
            "Customer left join must not multiply order lines.",
        ),
        _check(
            "product_join_grain",
            clean_count,
            clean_count,
            integrated_count,
            "PASS" if clean_count == integrated_count else "FAIL",
            "Product left join must not multiply order lines.",
        ),
        _check(
            "net_sales_total",
            accepted_net_sales,
            accepted_net_sales,
            integrated_net_sales,
            (
                "PASS"
                if abs(integrated_net_sales - accepted_net_sales)
                < Decimal("0.01")
                else "FAIL"
            ),
            "Net sales must remain unchanged by integration.",
        ),
        _check(
            "unmatched_customer_order_lines",
            0,
            0,
            unmatched_customers.count(),
            "INFO",
            "Count of order lines without customer master records.",
        ),
        _check(
            "unmatched_product_order_lines",
            0,
            0,
            unmatched_products.count(),
            "INFO",
            "Count of order lines without product master records.",
        ),
        _check(
            "missing_payment_orders",
            0,
            0,
            missing_payments.count(),
            "INFO",
            "Count of orders without payment records.",
        ),
        _check(
            "missing_delivery_orders",
            0,
            0,
            missing_deliveries.count(),
            "INFO",
            "Count of orders without delivery records.",
        ),
        _check(
            "unmatched_payment_records",
            0,
            0,
            unmatched_payments.count(),
            "INFO",
            "Count of payment records without matching orders.",
        ),
        _check(
            "unmatched_delivery_records",
            0,
            0,
            unmatched_deliveries.count(),
            "INFO",
            "Count of delivery records without matching orders.",
        ),
    ]
    return spark.createDataFrame(rows)
