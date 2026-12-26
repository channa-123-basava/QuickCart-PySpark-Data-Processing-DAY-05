

import csv
import argparse
import sys
from pathlib import Path

from pyspark.sql import functions as F

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from src.spark_session import create_spark_session
from src.cleaning import clean_all
from scripts.profile_data import load_raw_data
def _write_single_csv(df, output_path):
    output_path = Path(output_path)

    output_path.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    with output_path.open(
        "w",
        newline="",
        encoding="utf-8"
    ) as file:
        writer = csv.writer(file)

        writer.writerow(df.columns)

        for row in df.toLocalIterator():
            writer.writerow(list(row))

    print(f"Report saved: {output_path}")


FIELD_TYPES = {
    "orders": {
        "quantity": "int",
        "unit_price": "decimal(18,2)",
        "discount": "decimal(18,2)",
        "order_date": "date",
    },
    "customers": {
        "registration_date": "date",
    },
    "products": {
        "list_price": "decimal(18,2)",
    },
    "payments": {
        "payment_amount": "decimal(18,2)",
        "payment_date": "date",
    },
    "deliveries": {
        "dispatch_date": "date",
        "delivery_date": "date",
    },
}

BUSINESS_KEYS = {
    "orders": "order_line_id",
    "customers": "customer_id",
    "products": "product_id",
    "payments": "payment_id",
    "deliveries": "delivery_id",
}


def converted_value(field, data_type):
    if data_type == "date":
        return F.try_to_date(
            F.trim(F.col(field)), "yyyy-MM-dd"
        )

    return F.expr(
        f"try_cast(trim(`{field}`) as {data_type})"
    )


def malformed_condition(field, data_type):
    original = F.trim(F.col(field))
    converted = converted_value(field, data_type)

    return (
        original.isNotNull()
        & (original != "")
        & converted.isNull()
    )


def build_evidence(df, dataset, field, data_type):
    return df.filter(
        malformed_condition(field, data_type)
    ).select(
        F.lit(dataset).alias("dataset_name"),
        F.col(BUSINESS_KEYS[dataset]).alias("record_key"),
        F.lit(field).alias("column_name"),
        F.col(field).cast("string").alias("original_value"),
        converted_value(field, data_type)
        .cast("string").alias("converted_value"),
        F.lit(data_type).alias("target_type"),
        F.lit("TYPE_CONVERSION_FAILURE").alias("quality_issue"),
    )


def run_t06(spark, raw_dir, output_dir):
    raw = load_raw_data(spark, raw_dir)
    results = clean_all(raw)

    evidence = None
    summary = []

    for dataset, fields in FIELD_TYPES.items():
        print(f"\nProcessing {dataset.upper()}")

        accepted = results[dataset].accepted
        rejected = results[dataset].rejected

        for field, data_type in fields.items():
            condition = malformed_condition(field, data_type)

            before_count = raw[dataset].filter(condition).count()
            after_count = accepted.filter(condition).count()
            quarantined_count = rejected.filter(condition).count()

            field_evidence = build_evidence(
                rejected, dataset, field, data_type
            )

            if evidence is None:
                evidence = field_evidence
            else:
                evidence = evidence.unionByName(field_evidence)

            passed = (
                after_count == 0
                and before_count == quarantined_count
            )

            summary.append((
                dataset,
                field,
                data_type,
                before_count,
                after_count,
                quarantined_count,
                "PASS" if passed else "FAIL",
            ))

            print(
                f"{field}: "
                f"before={before_count}, "
                f"after={after_count}, "
                f"quarantined={quarantined_count}, "
                f"status={'PASS' if passed else 'FAIL'}"
            )

    summary_df = spark.createDataFrame(
        summary,
        [
            "dataset_name",
            "column_name",
            "target_type",
            "malformed_before",
            "malformed_after",
            "quarantined_count",
            "status",
        ],
    )

    print("\nT06 BEFORE AND AFTER SUMMARY")
    summary_df.show(50, truncate=False)

    print("\nMALFORMED VALUE EVIDENCE")
    evidence.show(20, truncate=False)

    output_dir.mkdir(parents=True, exist_ok=True)

    _write_single_csv(
        summary_df,
        output_dir / "t06_conversion_summary.csv",
    )

    _write_single_csv(
        evidence,
        output_dir / "t06_malformed_values.csv",
    )

    failures = summary_df.filter(
        F.col("status") == "FAIL"
    ).count()

    if failures:
        raise RuntimeError(
            f"T06 validation failed for {failures} fields"
        )

    print("\nT06 VALIDATION PASSED")
    print(f"Reports saved to: {output_dir}")


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--raw-dir", default="data/raw"
    )

    parser.add_argument(
        "--output-dir",
        default="deliverables/MEMBER_02_DATA_QUALITY/OUTPUTS",
    )

    parser.add_argument(
        "--master", default="local[2]"
    )

    args = parser.parse_args()

    spark = create_spark_session(master=args.master)

    try:
        run_t06(
            spark,
            Path(args.raw_dir).resolve(),
            Path(args.output_dir).resolve(),
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
