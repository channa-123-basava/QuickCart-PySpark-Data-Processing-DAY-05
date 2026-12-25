import argparse
import logging
import shutil
import sys
from pathlib import Path

from pyspark.sql import DataFrame


PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from src.integration import (
    build_integration_summary,
    integrate_datasets,
    load_clean_datasets,
    write_integration_outputs,
)
from src.quality import RAW_SCHEMAS
from src.reconciliation import build_reconciliation_report
from src.spark_session import create_spark_session


LOGGER = logging.getLogger(__name__)


def _write_single_csv(df: DataFrame, output_path: Path) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    temp_dir = output_path.parent / f".{output_path.name}.tmp"
    if temp_dir.exists():
        shutil.rmtree(temp_dir)
    df.coalesce(1).write.mode("overwrite").option("header", "true").csv(
        str(temp_dir)
    )
    part_file = next(temp_dir.glob("part-*.csv"))
    output_path.unlink(missing_ok=True)
    part_file.replace(output_path)
    shutil.rmtree(temp_dir)


def _load_raw_orders(spark, raw_dir: Path) -> DataFrame:
    return (
        spark.read.schema(RAW_SCHEMAS["orders"])
        .option("header", "true")
        .option("emptyValue", "")
        .option("nullValue", "null")
        .csv(str(raw_dir / "orders.csv"))
    )


def run_member3(
    spark,
    raw_dir: Path,
    cleaned_root: Path,
    rejected_root: Path,
    data_root: Path,
    reports_dir: Path,
) -> None:
    clean_datasets = load_clean_datasets(spark, cleaned_root)
    result = integrate_datasets(clean_datasets)
    write_integration_outputs(result, data_root)

    integration_summary = build_integration_summary(
        spark, result, clean_datasets
    )
    _write_single_csv(
        integration_summary,
        reports_dir / "integration_summary.csv",
    )

    raw_orders = _load_raw_orders(spark, raw_dir)
    rejected_orders = spark.read.parquet(
        str(rejected_root / "rejected_orders")
    )
    reconciliation = build_reconciliation_report(
        spark,
        raw_orders,
        clean_datasets["orders"],
        rejected_orders,
        result.integrated,
        result.unmatched_customers,
        result.unmatched_products,
        result.missing_payments,
        result.missing_deliveries,
        result.unmatched_payments,
        result.unmatched_deliveries,
    )
    _write_single_csv(
        reconciliation,
        reports_dir / "reconciliation_report.csv",
    )
    LOGGER.info(
        "Member 3 complete: integrated=%s, unmatched_customers=%s, "
        "unmatched_products=%s",
        result.metrics["integrated_order_lines"],
        result.metrics["unmatched_customer_count"],
        result.metrics["unmatched_product_count"],
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--raw-dir", default="data/raw")
    parser.add_argument("--cleaned-root", default="data/cleaned")
    parser.add_argument("--rejected-root", default="data/rejected")
    parser.add_argument("--data-root", default="data")
    parser.add_argument("--reports-dir", default="reports")
    parser.add_argument("--master", default="local[*]")
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    spark = create_spark_session(master=args.master)
    try:
        run_member3(
            spark,
            Path(args.raw_dir).resolve(),
            Path(args.cleaned_root).resolve(),
            Path(args.rejected_root).resolve(),
            Path(args.data_root).resolve(),
            Path(args.reports_dir).resolve(),
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
