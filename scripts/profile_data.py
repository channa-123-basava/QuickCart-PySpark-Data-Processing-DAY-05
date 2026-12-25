import argparse
import json
import logging
import sys
from pathlib import Path
from typing import Dict

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from src.quality import (
    PROFILE_REASON_MAP,
    RAW_SCHEMAS,
    validation_reason_counts,
    validate_customers,
    validate_deliveries,
    validate_orders,
    validate_payments,
    validate_products,
)
from src.spark_session import create_spark_session


LOGGER = logging.getLogger(__name__)


VALIDATORS = {
    "orders": validate_orders,
    "customers": validate_customers,
    "products": validate_products,
    "payments": validate_payments,
    "deliveries": validate_deliveries,
}
KEY_COLUMNS = {
    "orders": "order_line_id",
    "customers": "customer_id",
    "products": "product_id",
    "payments": "payment_id",
    "deliveries": "delivery_id",
}


def load_raw_data(spark, raw_dir: Path) -> Dict[str, DataFrame]:
    datasets = {}
    for dataset_name, schema in RAW_SCHEMAS.items():
        path = raw_dir / f"{dataset_name}.csv"
        datasets[dataset_name] = (
            spark.read.schema(schema)
            .option("header", "true")
            .option("emptyValue", "")
            .option("nullValue", "null")
            .csv(str(path))
        )
    return datasets


def _write_single_csv(df: DataFrame, output_path: Path) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    temp_dir = output_path.parent / f".{output_path.name}.tmp"
    if temp_dir.exists():
        import shutil

        shutil.rmtree(temp_dir)
    df.coalesce(1).write.mode("overwrite").option("header", "true").csv(
        str(temp_dir)
    )
    part_file = next(temp_dir.glob("part-*.csv"))
    output_path.unlink(missing_ok=True)
    part_file.replace(output_path)
    import shutil

    shutil.rmtree(temp_dir)


def profile_dataframe(
    df: DataFrame,
    dataset_name: str,
    key_column: str,
) -> Dict[str, object]:
    row_count = df.count()
    exact_row = F.struct(*[F.col(column) for column in df.columns])
    duplicate_row_count = (
        df.agg(
            (F.count("*") - F.countDistinct(exact_row)).alias(
                "__duplicate_row_count"
            )
        )
        .first()[0]
    )
    distinct_key_count = df.select(
        F.countDistinct(
            F.coalesce(F.trim(F.col(key_column)), F.lit(""))
        ).alias("__distinct_key_count")
    ).first()[0]
    null_counts = (
        df.select(
            *[
                F.count(
                    F.when(
                        F.col(column).isNull()
                        | (F.trim(F.col(column)) == ""),
                        1,
                    )
                ).alias(column)
                for column in df.columns
            ]
        )
        .first()
        .asDict()
    )
    reason_map = PROFILE_REASON_MAP[dataset_name]
    validator = VALIDATORS[dataset_name]
    malformed = validation_reason_counts(
        df,
        validator,
        reason_map["malformed_date_values"],
    )
    invalid_numeric = validation_reason_counts(
        df,
        validator,
        reason_map["invalid_numeric_values"],
    )
    sample_records = [
        row.asDict(recursive=True)
        for row in df.limit(3).collect()
    ]
    return {
        "dataset_name": dataset_name,
        "total_rows": row_count,
        "total_columns": len(df.columns),
        "column_names": json.dumps(df.columns),
        "data_types": json.dumps(dict(df.dtypes)),
        "null_counts": json.dumps(null_counts),
        "duplicate_row_count": int(duplicate_row_count or 0),
        "distinct_key_count": int(distinct_key_count or 0),
        "sample_records": json.dumps(sample_records),
        "malformed_date_values": json.dumps(malformed),
        "invalid_numeric_values": json.dumps(invalid_numeric),
    }


def run_profile(
    spark,
    raw_dir: Path,
    report_path: Path,
) -> None:
    datasets = load_raw_data(spark, raw_dir)
    profiles = [
        profile_dataframe(
            datasets[name],
            name,
            KEY_COLUMNS[name],
        )
        for name in RAW_SCHEMAS
    ]
    profile_df = spark.createDataFrame(profiles)
    _write_single_csv(profile_df, report_path)
    LOGGER.info("Wrote source profile to %s", report_path)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--raw-dir", default="data/raw")
    parser.add_argument("--report-path", default="reports/source_profile.csv")
    parser.add_argument("--master", default="local[*]")
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    spark = create_spark_session(master=args.master)
    try:
        run_profile(
            spark,
            Path(args.raw_dir).resolve(),
            Path(args.report_path).resolve(),
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
