import logging
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, List

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


LOGGER = logging.getLogger(__name__)


@dataclass
class IntegrationResult:
    integrated: DataFrame
    unmatched_customers: DataFrame
    unmatched_products: DataFrame
    missing_payments: DataFrame
    unmatched_payments: DataFrame
    missing_deliveries: DataFrame
    unmatched_deliveries: DataFrame
    metrics: Dict[str, object]


def _safe_cast(field: str, data_type: str):
    return F.expr(f"try_cast(trim(`{field}`) as {data_type})")


def _with_net_sales(df: DataFrame) -> DataFrame:
    quantity = _safe_cast("quantity", "int")
    unit_price = _safe_cast("unit_price", "decimal(18,2)")
    discount = _safe_cast("discount", "decimal(18,2)")
    gross = quantity * unit_price
    return df.withColumn("gross_amount", gross).withColumn(
        "discount_amount", discount
    ).withColumn("net_sales", gross - discount)


def load_clean_datasets(
    spark: SparkSession, cleaned_root: Path
) -> Dict[str, DataFrame]:
    names = ["orders", "customers", "products", "payments", "deliveries"]
    return {
        name: spark.read.parquet(str(cleaned_root / f"clean_{name}"))
        for name in names
    }


def _payment_summary(payments: DataFrame) -> DataFrame:
    return payments.groupBy("order_id").agg(
        F.sum(
            _safe_cast("payment_amount", "decimal(18,2)")
        ).alias("total_payment_amount"),
        F.count("*").alias("payment_count"),
        F.concat_ws(
            ",",
            F.sort_array(F.collect_set("payment_status")),
        ).alias("payment_status_summary"),
        F.max(
            F.try_to_date(
                F.trim(F.col("payment_date")), "yyyy-MM-dd"
            )
        ).alias("latest_payment_date"),
    )


def _delivery_summary(deliveries: DataFrame) -> DataFrame:
    return deliveries.groupBy("order_id").agg(
        F.count("*").alias("delivery_count"),
        F.max(
            F.try_to_date(
                F.trim(F.col("dispatch_date")), "yyyy-MM-dd"
            )
        ).alias("latest_dispatch_date"),
        F.max(
            F.try_to_date(
                F.trim(F.col("delivery_date")), "yyyy-MM-dd"
            )
        ).alias("latest_delivery_date"),
        F.concat_ws(
            ",",
            F.sort_array(F.collect_set("delivery_status")),
        ).alias("delivery_status_summary"),
    )


def integrate_datasets(
    clean_datasets: Dict[str, DataFrame]
) -> IntegrationResult:
    orders = clean_datasets["orders"]
    customers = clean_datasets["customers"]
    products = clean_datasets["products"]
    payments = clean_datasets["payments"]
    deliveries = clean_datasets["deliveries"]

    customer_enriched = orders.join(
        customers.drop("city"), "customer_id", "left"
    )
    unmatched_customers = orders.join(
        customers.select("customer_id"),
        "customer_id",
        "left_anti",
    )

    product_enriched = customer_enriched.join(
        products, "product_id", "left"
    )
    unmatched_products = customer_enriched.join(
        products.select("product_id"),
        "product_id",
        "left_anti",
    )

    payment_summary = _payment_summary(payments)
    delivery_summary = _delivery_summary(deliveries)
    order_ids = orders.select("order_id").distinct()

    missing_payments = order_ids.join(
        payment_summary.select("order_id"),
        "order_id",
        "left_anti",
    )
    unmatched_payments = payments.join(
        order_ids, "order_id", "left_anti"
    )
    multiple_payment_orders = payment_summary.filter(
        F.col("payment_count") > 1
    )

    missing_deliveries = order_ids.join(
        delivery_summary.select("order_id"),
        "order_id",
        "left_anti",
    )
    unmatched_deliveries = deliveries.join(
        order_ids, "order_id", "left_anti"
    )
    multiple_delivery_orders = delivery_summary.filter(
        F.col("delivery_count") > 1
    )

    integrated = (
        product_enriched.join(payment_summary, "order_id", "left")
        .join(delivery_summary, "order_id", "left")
    )
    integrated = _with_net_sales(integrated)
    integrated = integrated.select(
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
        "customer_name",
        "email",
        "customer_segment",
        "registration_date",
        "product_name",
        "category",
        "brand",
        "list_price",
        "gross_amount",
        "discount_amount",
        "net_sales",
        "total_payment_amount",
        "payment_count",
        "payment_status_summary",
        "latest_payment_date",
        "delivery_count",
        "latest_dispatch_date",
        "latest_delivery_date",
        "delivery_status_summary",
    )

    metrics = {
        "input_order_lines": orders.count(),
        "integrated_order_lines": integrated.count(),
        "unmatched_customer_count": unmatched_customers.count(),
        "unmatched_product_count": unmatched_products.count(),
        "missing_payment_count": missing_payments.count(),
        "unmatched_payment_count": unmatched_payments.count(),
        "multiple_payment_count": multiple_payment_orders.count(),
        "missing_delivery_count": missing_deliveries.count(),
        "unmatched_delivery_count": unmatched_deliveries.count(),
        "multiple_delivery_count": multiple_delivery_orders.count(),
        "net_sales_total": integrated.agg(
            F.sum("net_sales").alias("__net_sales")
        ).first()["__net_sales"],
    }
    LOGGER.info(
        "Integrated %s order lines; unmatched customers=%s, "
        "unmatched products=%s",
        metrics["integrated_order_lines"],
        metrics["unmatched_customer_count"],
        metrics["unmatched_product_count"],
    )
    return IntegrationResult(
        integrated=integrated,
        unmatched_customers=unmatched_customers,
        unmatched_products=unmatched_products,
        missing_payments=missing_payments,
        unmatched_payments=unmatched_payments,
        missing_deliveries=missing_deliveries,
        unmatched_deliveries=unmatched_deliveries,
        metrics=metrics,
    )


def _t03_metric(
    metric_name: str,
    df: DataFrame,
    input_rows: int,
    description: str,
) -> Dict[str, object]:
    output_rows = df.count()
    distinct_keys = df.select(
        F.countDistinct("order_line_id").alias("__distinct")
    ).first()["__distinct"]
    net_sales = df.agg(
        F.sum("net_sales").alias("__net_sales")
    ).first()["__net_sales"]
    return {
        "metric_name": metric_name,
        "input_rows": input_rows,
        "output_rows": output_rows,
        "distinct_order_line_key_count": int(distinct_keys or 0),
        "duplicate_order_line_key_count": (
            output_rows - int(distinct_keys or 0)
        ),
        "net_sales_total": str(net_sales or 0),
        "description": description,
    }


def investigate_t03(
    orders: DataFrame,
    payments: DataFrame,
    deliveries: DataFrame,
    payment_summary: DataFrame,
    delivery_summary: DataFrame,
) -> List[Dict[str, object]]:
    input_rows = orders.count()
    net_sales_orders = _with_net_sales(orders)
    problematic_payments = net_sales_orders.join(
        payments, "order_id", "left"
    )
    problematic_deliveries = net_sales_orders.join(
        deliveries, "order_id", "left"
    )
    corrected = (
        net_sales_orders.join(payment_summary, "order_id", "left")
        .join(delivery_summary, "order_id", "left")
    )
    return [
        _t03_metric(
            "t03_problematic_payment_join",
            problematic_payments,
            input_rows,
            "Unaggregated payment events joined to order lines.",
        ),
        _t03_metric(
            "t03_problematic_delivery_join",
            problematic_deliveries,
            input_rows,
            "Unaggregated delivery events joined to order lines.",
        ),
        _t03_metric(
            "t03_corrected_summary_join",
            corrected,
            input_rows,
            "One payment summary and one delivery summary per order.",
        ),
    ]


def build_integration_summary(
    spark: SparkSession,
    result: IntegrationResult,
    clean_datasets: Dict[str, DataFrame],
) -> DataFrame:
    payment_summary = _payment_summary(clean_datasets["payments"])
    delivery_summary = _delivery_summary(clean_datasets["deliveries"])
    rows = investigate_t03(
        clean_datasets["orders"],
        clean_datasets["payments"],
        clean_datasets["deliveries"],
        payment_summary,
        delivery_summary,
    )
    exception_metrics = [
        (
            "unmatched_customer_order_lines",
            result.metrics["unmatched_customer_count"],
            "Order lines with no customer master record.",
        ),
        (
            "unmatched_product_order_lines",
            result.metrics["unmatched_product_count"],
            "Order lines with no product master record.",
        ),
        (
            "missing_payment_orders",
            result.metrics["missing_payment_count"],
            "Orders with no payment event.",
        ),
        (
            "unmatched_payment_records",
            result.metrics["unmatched_payment_count"],
            "Payment records with no matching order.",
        ),
        (
            "multiple_payment_orders",
            result.metrics["multiple_payment_count"],
            "Orders with more than one legitimate payment event.",
        ),
        (
            "missing_delivery_orders",
            result.metrics["missing_delivery_count"],
            "Orders with no delivery event.",
        ),
        (
            "unmatched_delivery_records",
            result.metrics["unmatched_delivery_count"],
            "Delivery records with no matching order.",
        ),
        (
            "multiple_delivery_orders",
            result.metrics["multiple_delivery_count"],
            "Orders with more than one legitimate delivery event.",
        ),
    ]
    for metric_name, count, description in exception_metrics:
        rows.append(
            {
                "metric_name": metric_name,
                "input_rows": result.metrics["input_order_lines"],
                "output_rows": int(count),
                "distinct_order_line_key_count": int(count),
                "duplicate_order_line_key_count": 0,
                "net_sales_total": "",
                "description": description,
            }
        )
    return spark.createDataFrame(rows)


def write_integration_outputs(
    result: IntegrationResult,
    data_root: Path,
) -> None:
    result.integrated.write.mode("overwrite").parquet(
        str(data_root / "integrated" / "integrated_orders")
    )
    paths = {
        "unmatched_customers": result.unmatched_customers,
        "unmatched_products": result.unmatched_products,
        "missing_payments": result.missing_payments,
        "unmatched_payments": result.unmatched_payments,
        "missing_deliveries": result.missing_deliveries,
        "unmatched_deliveries": result.unmatched_deliveries,
    }
    for name, df in paths.items():
        df.write.mode("overwrite").parquet(
            str(data_root / "exceptions" / name)
        )
    LOGGER.info("Wrote integrated and exception datasets")
