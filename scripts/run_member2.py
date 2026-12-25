import argparse
import hashlib
import json
import logging
import sys
from decimal import Decimal
from pathlib import Path
from typing import Dict

from pyspark.sql import DataFrame


PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from src.cleaning import clean_all, write_cleaning_outputs
from src.quality import build_advanced_quality_report
from src.spark_session import create_spark_session
from scripts.profile_data import load_raw_data


LOGGER = logging.getLogger(__name__)


def _hash_files(raw_dir: Path) -> Dict[str, str]:
    return {
        path.name: hashlib.sha256(path.read_bytes()).hexdigest()
        for path in sorted(raw_dir.glob("*.csv"))
    }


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


def _rejection_summary(spark, results) -> DataFrame:
    rows = []
    for dataset_name, result in results.items():
        metrics = result.metrics
        if (
            metrics["input_count"]
            != metrics["accepted_count"] + metrics["rejected_count"]
        ):
            raise RuntimeError(
                f"Reconciliation failed for {dataset_name}: "
                f"{metrics['input_count']} != "
                f"{metrics['accepted_count']} + {metrics['rejected_count']}"
            )
        rows.append(
            {
                "dataset_name": dataset_name,
                "input_count": metrics["input_count"],
                "accepted_count": metrics["accepted_count"],
                "rejected_count": metrics["rejected_count"],
                "rejection_counts": json.dumps(
                    metrics["rejection_counts"], sort_keys=True
                ),
                "final_output_rows": metrics["accepted_count"],
                "duplicate_key_occurrences_before": metrics[
                    "duplicate_key_occurrences_before"
                ],
                "exact_duplicate_rows_before": metrics[
                    "exact_duplicate_rows_before"
                ],
                "duplicate_key_occurrences_after": metrics[
                    "duplicate_key_occurrences_after"
                ],
                "exact_duplicate_rows_after": metrics[
                    "exact_duplicate_rows_after"
                ],
            }
        )
    return spark.createDataFrame(rows)


def run_member2(
    spark,
    raw_dir: Path,
    cleaned_root: Path,
    rejected_root: Path,
    reports_dir: Path,
    high_transaction_threshold: Decimal,
) -> None:
    raw_hashes_before = _hash_files(raw_dir)
    raw_datasets = load_raw_data(spark, raw_dir)
    results = clean_all(raw_datasets)

    write_cleaning_outputs(results, cleaned_root, rejected_root)
    summary = _rejection_summary(spark, results)
    _write_single_csv(summary, reports_dir / "rejection_summary.csv")

    quality_report = build_advanced_quality_report(
        spark,
        raw_datasets["orders"],
        raw_datasets["payments"],
        raw_datasets["deliveries"],
        high_transaction_threshold,
    )
    _write_single_csv(
        quality_report,
        reports_dir / "data_quality_report.csv",
    )

    raw_hashes_after = _hash_files(raw_dir)
    if raw_hashes_before != raw_hashes_after:
        raise RuntimeError("Raw CSV SHA-256 hashes changed during processing")

    for dataset_name, result in results.items():
        metrics = result.metrics
        LOGGER.info(
            "%s input=%s accepted=%s rejected=%s",
            dataset_name,
            metrics["input_count"],
            metrics["accepted_count"],
            metrics["rejected_count"],
        )
    LOGGER.info("Raw SHA-256 hashes preserved")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--raw-dir", default="data/raw")
    parser.add_argument("--cleaned-root", default="data/cleaned")
    parser.add_argument("--rejected-root", default="data/rejected")
    parser.add_argument("--reports-dir", default="reports")
    parser.add_argument("--master", default="local[*]")
    parser.add_argument(
        "--high-transaction-threshold",
        default="500000",
    )
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    spark = create_spark_session(master=args.master)
    try:
        run_member2(
            spark,
            Path(args.raw_dir).resolve(),
            Path(args.cleaned_root).resolve(),
            Path(args.rejected_root).resolve(),
            Path(args.reports_dir).resolve(),
            Decimal(args.high_transaction_threshold),
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
