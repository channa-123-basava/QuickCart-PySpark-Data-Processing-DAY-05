from decimal import Decimal
from functools import reduce
from operator import and_
from typing import Callable, Dict, Iterable, List, Tuple

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DecimalType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)


RAW_SCHEMAS: Dict[str, StructType] = {
    "orders": StructType(
        [
            StructField("order_id", StringType(), True),
            StructField("order_line_id", StringType(), True),
            StructField("order_date", StringType(), True),
            StructField("customer_id", StringType(), True),
            StructField("product_id", StringType(), True),
            StructField("quantity", StringType(), True),
            StructField("unit_price", StringType(), True),
            StructField("discount", StringType(), True),
            StructField("channel", StringType(), True),
            StructField("city", StringType(), True),
        ]
    ),
    "customers": StructType(
        [
            StructField("customer_id", StringType(), True),
            StructField("customer_name", StringType(), True),
            StructField("email", StringType(), True),
            StructField("city", StringType(), True),
            StructField("customer_segment", StringType(), True),
            StructField("registration_date", StringType(), True),
        ]
    ),
    "products": StructType(
        [
            StructField("product_id", StringType(), True),
            StructField("product_name", StringType(), True),
            StructField("category", StringType(), True),
            StructField("brand", StringType(), True),
            StructField("list_price", StringType(), True),
            StructField("active_flag", StringType(), True),
        ]
    ),
    "payments": StructType(
        [
            StructField("payment_id", StringType(), True),
            StructField("order_id", StringType(), True),
            StructField("payment_date", StringType(), True),
            StructField("payment_method", StringType(), True),
            StructField("payment_amount", StringType(), True),
            StructField("payment_status", StringType(), True),
        ]
    ),
    "deliveries": StructType(
        [
            StructField("delivery_id", StringType(), True),
            StructField("order_id", StringType(), True),
            StructField("dispatch_date", StringType(), True),
            StructField("delivery_date", StringType(), True),
            StructField("delivery_status", StringType(), True),
            StructField("courier_partner", StringType(), True),
        ]
    ),
}

VALID_CHANNELS = {"WEB", "MOBILE", "MARKETPLACE"}
VALID_CITIES = {
    "Ahmedabad",
    "Bengaluru",
    "Bhopal",
    "Chennai",
    "Coimbatore",
    "Delhi",
    "Hyderabad",
    "Indore",
    "Jaipur",
    "Kochi",
    "Kolkata",
    "Lucknow",
    "Mumbai",
    "Mysuru",
    "Nagpur",
    "Nellore",
    "Pune",
    "Surat",
    "Vijayawada",
    "Visakhapatnam",
}
VALID_SEGMENTS = {"Consumer", "Corporate", "Home Office"}
VALID_CATEGORIES = {
    "Beauty",
    "Books",
    "Electronics",
    "Fashion",
    "Grocery",
    "Home",
    "Sports",
    "Toys",
}
VALID_PAYMENT_STATUSES = {"PAID", "PENDING", "FAILED", "REFUNDED"}
VALID_DELIVERY_STATUSES = {
    "DELIVERED",
    "IN_TRANSIT",
    "CANCELLED",
    "RETURNED",
}

PROFILE_REASON_MAP = {
    "orders": {
        "malformed_date_values": ["invalid_order_date"],
        "invalid_numeric_values": [
            "invalid_quantity",
            "invalid_unit_price",
            "invalid_discount",
        ],
    },
    "customers": {
        "malformed_date_values": ["invalid_registration_date"],
        "invalid_numeric_values": [],
    },
    "products": {
        "malformed_date_values": [],
        "invalid_numeric_values": ["invalid_list_price"],
    },
    "payments": {
        "malformed_date_values": ["invalid_payment_date"],
        "invalid_numeric_values": ["invalid_payment_amount"],
    },
    "deliveries": {
        "malformed_date_values": [
            "invalid_dispatch_date",
            "invalid_delivery_date",
        ],
        "invalid_numeric_values": [],
    },
}


def empty_or_null(field: str):
    value = F.trim(F.col(field))
    return F.col(field).isNull() | value.eqNullSafe("") | value.isNull()


def valid_date(field: str):
    value = F.trim(F.col(field))
    parsed = F.try_to_date(value, "yyyy-MM-dd")
    return parsed.isNotNull() & (F.date_format(parsed, "yyyy-MM-dd") == value)


def safe_cast(field: str, data_type: str):
    return F.expr(
        f"try_cast(trim(`{field}`) as {data_type})"
    )


def combine_reasons(
    df: DataFrame, rules: Iterable[Tuple["Column", str]]
) -> DataFrame:
    reason_parts = [F.when(condition, F.lit(reason)) for condition, reason in rules]
    combined = F.concat_ws("; ", F.array_distinct(F.array(*reason_parts)))
    return df.withColumn(
        "rejection_reason",
        F.when(combined != "", combined).otherwise(F.lit(None).cast(StringType())),
    )


def validate_orders(df: DataFrame) -> DataFrame:
    quantity = safe_cast("quantity", "int")
    unit_price = safe_cast("unit_price", "decimal(18,2)")
    discount = safe_cast("discount", "decimal(18,2)")
    gross = quantity * unit_price

    quantity_text = F.trim(F.col("quantity"))
    quantity_valid = (
        quantity_text.rlike("^[0-9]+$")
        & quantity.isNotNull()
        & (quantity > 0)
    )
    unit_price_valid = unit_price.isNotNull() & (unit_price > 0)
    discount_valid = discount.isNotNull() & (discount >= 0)
    order_date_valid = valid_date("order_date")

    rules = [
        (empty_or_null("order_id"), "null_or_empty_order_id"),
        (empty_or_null("order_line_id"), "null_or_empty_order_line_id"),
        (empty_or_null("customer_id"), "null_or_empty_customer_id"),
        (empty_or_null("product_id"), "null_or_empty_product_id"),
        (~quantity_valid, "invalid_quantity"),
        (~unit_price_valid, "invalid_unit_price"),
        (~discount_valid, "invalid_discount"),
        (
            discount.isNotNull()
            & gross.isNotNull()
            & (discount > gross),
            "discount_exceeds_gross",
        ),
        (~order_date_valid, "invalid_order_date"),
        (
            ~F.trim(F.col("channel")).isin(*VALID_CHANNELS),
            "invalid_channel",
        ),
        (~F.trim(F.col("city")).isin(*VALID_CITIES), "invalid_city"),
    ]
    return combine_reasons(df, rules)


def validate_customers(df: DataFrame) -> DataFrame:
    email = F.trim(F.col("email"))
    rules = [
        (empty_or_null("customer_id"), "null_or_empty_customer_id"),
        (empty_or_null("customer_name"), "empty_customer_name"),
        (
            ~email.rlike(r"^[^@\s]+@[^@\s]+\.[^@\s]+$"),
            "invalid_email",
        ),
        (~valid_date("registration_date"), "invalid_registration_date"),
        (~F.trim(F.col("city")).isin(*VALID_CITIES), "invalid_city"),
        (
            ~F.trim(F.col("customer_segment")).isin(*VALID_SEGMENTS),
            "invalid_customer_segment",
        ),
    ]
    return combine_reasons(df, rules)


def validate_products(df: DataFrame) -> DataFrame:
    list_price = safe_cast("list_price", "decimal(18,2)")
    rules = [
        (empty_or_null("product_id"), "null_or_empty_product_id"),
        (empty_or_null("product_name"), "empty_product_name"),
        (
            ~F.trim(F.col("category")).isin(*VALID_CATEGORIES),
            "invalid_category",
        ),
        (
            list_price.isNull() | (list_price <= 0),
            "invalid_list_price",
        ),
        (
            ~F.lower(F.trim(F.col("active_flag"))).isin("true", "false"),
            "invalid_active_flag",
        ),
    ]
    return combine_reasons(df, rules)


def validate_payments(df: DataFrame) -> DataFrame:
    payment_amount = safe_cast(
        "payment_amount", "decimal(18,2)"
    )
    rules = [
        (empty_or_null("payment_id"), "null_or_empty_payment_id"),
        (empty_or_null("order_id"), "null_or_empty_order_id"),
        (
            payment_amount.isNull() | (payment_amount <= 0),
            "invalid_payment_amount",
        ),
        (~valid_date("payment_date"), "invalid_payment_date"),
        (
            ~F.trim(F.col("payment_status")).isin(*VALID_PAYMENT_STATUSES),
            "invalid_payment_status",
        ),
    ]
    return combine_reasons(df, rules)


def validate_deliveries(df: DataFrame) -> DataFrame:
    dispatch_date = F.try_to_date(
        F.trim(F.col("dispatch_date")), "yyyy-MM-dd"
    )
    delivery_date = F.try_to_date(
        F.trim(F.col("delivery_date")), "yyyy-MM-dd"
    )
    dispatch_valid = valid_date("dispatch_date")
    delivery_text = F.trim(F.col("delivery_date"))
    delivery_valid = (
        (delivery_text == "")
        | (
            delivery_date.isNotNull()
            & (
                F.date_format(delivery_date, "yyyy-MM-dd")
                == delivery_text
            )
        )
    )
    rules = [
        (empty_or_null("delivery_id"), "null_or_empty_delivery_id"),
        (empty_or_null("order_id"), "null_or_empty_order_id"),
        (~dispatch_valid, "invalid_dispatch_date"),
        (~delivery_valid, "invalid_delivery_date"),
        (
            ~F.trim(F.col("delivery_status")).isin(*VALID_DELIVERY_STATUSES),
            "invalid_delivery_status",
        ),
        (
            dispatch_valid
            & delivery_valid
            & (delivery_text != "")
            & (delivery_date < dispatch_date),
            "delivery_before_dispatch",
        ),
    ]
    return combine_reasons(df, rules)


def validation_reason_counts(
    df: DataFrame,
    validator: Callable[[DataFrame], DataFrame],
    reasons: Iterable[str],
) -> Dict[str, int]:
    validated = validator(df)
    counts = {}
    for reason in reasons:
        counts[reason] = validated.filter(
            F.col("rejection_reason").contains(reason)
        ).count()
    return counts


def build_advanced_quality_report(
    spark: SparkSession,
    orders_df: DataFrame,
    payments_df: DataFrame,
    deliveries_df: DataFrame,
    high_transaction_threshold: Decimal = Decimal("500000"),
) -> DataFrame:
    """Build reproducible A6 quality issue rows."""
    issue_schema = StructType(
        [
            StructField("rule_id", StringType(), False),
            StructField("record_key", StringType(), False),
            StructField("severity", StringType(), False),
            StructField("reason", StringType(), False),
            StructField("dataset_name", StringType(), False),
            StructField("issue_count", IntegerType(), False),
        ]
    )

    duplicate_payments = (
        payments_df.filter(
            F.trim(F.col("payment_id")) != ""
        )
        .groupBy("payment_id")
        .agg(F.count("*").alias("__payment_count"))
        .filter(F.col("__payment_count") > 1)
    )
    duplicate_payment_issues = duplicate_payments.select(
        F.lit("A6_DUPLICATE_PAYMENT_REFERENCES").alias("rule_id"),
        F.col("payment_id").alias("record_key"),
        F.lit("WARNING").alias("severity"),
        F.lit("Duplicate payment_id value").alias("reason"),
        F.lit("payments").alias("dataset_name"),
        F.lit(1).alias("issue_count"),
    )
    duplicate_payment_count = duplicate_payment_issues.count()

    dispatch = F.try_to_date(
        F.trim(F.col("dispatch_date")), "yyyy-MM-dd"
    )
    delivery = F.try_to_date(
        F.trim(F.col("delivery_date")), "yyyy-MM-dd"
    )
    delivery_before_dispatch = deliveries_df.filter(
        dispatch.isNotNull()
        & delivery.isNotNull()
        & (delivery < dispatch)
    )
    delivery_before_dispatch_issues = delivery_before_dispatch.select(
        F.lit("A6_DELIVERY_BEFORE_DISPATCH").alias("rule_id"),
        F.col("delivery_id").alias("record_key"),
        F.lit("ERROR").alias("severity"),
        F.lit("delivery_date earlier than dispatch_date").alias("reason"),
        F.lit("deliveries").alias("dataset_name"),
        F.lit(1).alias("issue_count"),
    )
    delivery_before_dispatch_count = (
        delivery_before_dispatch_issues.count()
    )

    quantity = safe_cast("quantity", "decimal(18,2)")
    unit_price = safe_cast("unit_price", "decimal(18,2)")
    gross = quantity * unit_price
    high_transactions = orders_df.filter(
        gross > F.lit(high_transaction_threshold)
    )
    high_transaction_issues = high_transactions.select(
        F.lit("A6_HIGH_TRANSACTION_VALUE").alias("rule_id"),
        F.col("order_line_id").alias("record_key"),
        F.lit("WARNING").alias("severity"),
        F.lit(
            f"gross_amount exceeds configured threshold "
            f"{high_transaction_threshold}"
        ).alias("reason"),
        F.lit("orders").alias("dataset_name"),
        F.lit(1).alias("issue_count"),
    )
    high_transaction_count = high_transaction_issues.count()

    summary_rows = [
        (
            "A6_DUPLICATE_PAYMENT_REFERENCES",
            "SUMMARY",
            "INFO",
            (
                f"{duplicate_payment_count} duplicate payment_id values found"
                if duplicate_payment_count
                else "No duplicate payment_id values found"
            ),
            "payments",
            duplicate_payment_count,
        ),
        (
            "A6_DELIVERY_BEFORE_DISPATCH",
            "SUMMARY",
            "INFO",
            (
                f"{delivery_before_dispatch_count} delivery records have "
                "delivery_date earlier than dispatch_date"
            ),
            "deliveries",
            delivery_before_dispatch_count,
        ),
        (
            "A6_HIGH_TRANSACTION_VALUE",
            "SUMMARY",
            "INFO",
            (
                f"{high_transaction_count} order lines exceed configured "
                f"threshold {high_transaction_threshold}"
            ),
            "orders",
            high_transaction_count,
        ),
    ]
    summaries = spark.createDataFrame(summary_rows, issue_schema)
    return duplicate_payment_issues.unionByName(
        delivery_before_dispatch_issues
    ).unionByName(high_transaction_issues).unionByName(summaries)
