import logging
from dataclasses import dataclass
from functools import reduce
from operator import and_
from pathlib import Path
from typing import Callable, Dict, List

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from src.quality import (
    validate_customers,
    validate_deliveries,
    validate_orders,
    validate_payments,
    validate_products,
)


LOGGER = logging.getLogger(__name__)


@dataclass
class CleaningResult:
    accepted: DataFrame
    rejected: DataFrame
    metrics: Dict[str, object]


def _nonempty_key_condition(df: DataFrame, key_cols: List[str]):
    conditions = [
        F.col(column).isNotNull() & (F.trim(F.col(column)) != "")
        for column in key_cols
    ]
    return reduce(and_, conditions)


def _count_duplicate_key_occurrences(
    df: DataFrame, key_cols: List[str]
) -> int:
    key = F.struct(*[F.col(column) for column in key_cols])
    nonempty = _nonempty_key_condition(df, key_cols)
    nonempty_rows = (
        df.filter(nonempty)
        .agg(
            F.count("*").alias("__row_count"),
            F.countDistinct(key).alias("__distinct_count"),
        )
        .first()
    )
    empty_row_count = df.filter(~nonempty).count()
    duplicate_count = (
        int(nonempty_rows["__row_count"] or 0)
        - int(nonempty_rows["__distinct_count"] or 0)
    )
    if empty_row_count:
        duplicate_count += empty_row_count - 1
    return duplicate_count


def _count_exact_duplicate_rows(df: DataFrame) -> int:
    row = F.struct(*[F.col(column) for column in df.columns])
    result = (
        df.agg(
            (
                F.count("*") - F.countDistinct(row)
            ).alias("__exact_duplicate_count")
        )
        .first()
    )
    return int(result["__exact_duplicate_count"] or 0)


def _rejection_counts(rejected: DataFrame) -> Dict[str, int]:
    rows = (
        rejected.select(
            F.explode(
                F.split(F.col("rejection_reason"), "; ")
            ).alias("__issue")
        )
        .groupBy("__issue")
        .count()
        .collect()
    )
    return {row["__issue"]: int(row["count"]) for row in rows}


def clean_dataset(
    df: DataFrame,
    validator: Callable[[DataFrame], DataFrame],
    key_cols: List[str],
    dataset_name: str,
) -> CleaningResult:
    """Validate and deterministically resolve duplicate business keys."""
    original_columns = df.columns
    work_df = df.withColumn(
        "__quickcart_row_id",
        F.monotonically_increasing_id(),
    )
    validated = validator(work_df)
    nonempty_key = _nonempty_key_condition(work_df, key_cols)

    duplicate_meta = (
        work_df.filter(nonempty_key)
        .groupBy(*key_cols)
        .agg(
            F.count("*").alias("__key_count"),
            F.countDistinct(
                F.struct(*[F.col(column) for column in original_columns])
            ).alias("__distinct_row_count"),
        )
    )
    with_meta = work_df.join(duplicate_meta, key_cols, "left")

    exact_row_window = Window.partitionBy(
        *[F.col(column) for column in original_columns]
    ).orderBy(F.lit(1))
    with_meta = with_meta.withColumn(
        "__exact_row_number",
        F.row_number().over(exact_row_window),
    )

    key_label = "_".join(key_cols)
    duplicate_reason = (
        F.when(
            nonempty_key
            & (F.col("__key_count") > 1)
            & (F.col("__distinct_row_count") > 1),
            F.lit(f"conflicting_duplicate_{key_label}"),
        )
        .when(
            nonempty_key
            & (F.col("__key_count") > 1)
            & (F.col("__distinct_row_count") == 1)
            & (F.col("__exact_row_number") > 1),
            F.lit("exact_duplicate_row"),
        )
        .otherwise(F.lit(None).cast("string"))
    )

    combined_reason = F.concat_ws(
        "; ",
        F.array_distinct(
            F.array(
                F.col("rejection_reason"),
                duplicate_reason,
            )
        ),
    )
    resolved = validated.join(
        with_meta.select(
            "__quickcart_row_id",
            F.col("__key_count"),
            F.col("__distinct_row_count"),
            F.col("__exact_row_number"),
        ),
        "__quickcart_row_id",
        "left",
    ).withColumn(
        "__duplicate_reason",
        duplicate_reason,
    ).withColumn(
        "rejection_reason",
        F.when(
            combined_reason != "",
            combined_reason,
        ).otherwise(F.lit(None).cast("string")),
    )

    accepted = resolved.filter(
        F.col("rejection_reason").isNull()
    ).select(*original_columns)
    rejected = resolved.filter(
        F.col("rejection_reason").isNotNull()
    ).select(*original_columns, "rejection_reason")

    input_count = df.count()
    accepted_count = accepted.count()
    rejected_count = rejected.count()
    metrics = {
        "dataset_name": dataset_name,
        "input_count": input_count,
        "accepted_count": accepted_count,
        "rejected_count": rejected_count,
        "duplicate_key_occurrences_before": (
            _count_duplicate_key_occurrences(df, key_cols)
        ),
        "exact_duplicate_rows_before": _count_exact_duplicate_rows(df),
        "duplicate_key_occurrences_after": (
            _count_duplicate_key_occurrences(accepted, key_cols)
        ),
        "exact_duplicate_rows_after": _count_exact_duplicate_rows(accepted),
        "rejection_counts": _rejection_counts(rejected),
    }
    LOGGER.info(
        "%s: input=%s accepted=%s rejected=%s",
        dataset_name,
        input_count,
        accepted_count,
        rejected_count,
    )
    return CleaningResult(accepted, rejected, metrics)


def clean_all(raw_datasets: Dict[str, DataFrame]) -> Dict[str, CleaningResult]:
    specifications = {
        "orders": (validate_orders, ["order_line_id"]),
        "customers": (validate_customers, ["customer_id"]),
        "products": (validate_products, ["product_id"]),
        "payments": (validate_payments, ["payment_id"]),
        "deliveries": (validate_deliveries, ["delivery_id"]),
    }
    results = {}
    for dataset_name, (validator, key_cols) in specifications.items():
        results[dataset_name] = clean_dataset(
            raw_datasets[dataset_name],
            validator,
            key_cols,
            dataset_name,
        )
    return results


def write_cleaning_outputs(
    results: Dict[str, CleaningResult],
    cleaned_root: Path,
    rejected_root: Path,
) -> None:
    for dataset_name, result in results.items():
        clean_path = cleaned_root / f"clean_{dataset_name}"
        rejected_path = rejected_root / f"rejected_{dataset_name}"
        result.accepted.write.mode("overwrite").parquet(str(clean_path))
        result.rejected.write.mode("overwrite").parquet(str(rejected_path))
        LOGGER.info(
            "Wrote %s clean=%s rejected=%s",
            dataset_name,
            result.accepted.count(),
            result.rejected.count(),
        )
