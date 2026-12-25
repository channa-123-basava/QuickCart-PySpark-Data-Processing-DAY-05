"""Member 5 final orchestration of the merged team implementations."""
from __future__ import annotations
import argparse
import csv
import logging
from decimal import Decimal
from pathlib import Path

from .common import project_root, write_csv, rows_to_df
from pyspark.sql import SparkSession
from scripts.verify_team_inputs import verify
from scripts.profile_data import run_profile, load_raw_data
from scripts.run_member2 import run_member2
from scripts.run_member3 import run_member3
from .integration import load_clean_datasets
from .member5_contract import typed_orders, adapt_integrated, validate_line_contract, cross_validate_analytics
from .member4_analytics import run_analytics_stage
from .spark_sql_queries import run_spark_sql_reports
from .member5_storage_performance import run_storage_and_performance


def run(raw_dir: str | None = None, output_root: str | None = None,
        member5_only: bool = False, master: str = "local[4]") -> None:
    project = project_root().resolve()
    raw = Path(raw_dir).resolve() if raw_dir else project / "data" / "raw"
    root = Path(output_root).resolve() if output_root else project / "final_output"
    if root == project or root in raw.parents or root == raw or raw in root.parents:
        raise ValueError("Use a separate output root, never the repository root or raw input tree.")
    reports, logs, data = root / "reports", root / "logs", root / "data"
    cleaned, rejected = data / "cleaned", data / "rejected"
    logs.mkdir(parents=True, exist_ok=True)
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s",
        handlers=[logging.FileHandler(logs / "pipeline.log", mode="a", encoding="utf-8"),
                  logging.StreamHandler()], force=True)
    logger = logging.getLogger("quickcart")
    original_hashes = verify(raw)
    spark = (SparkSession.builder.appName("QuickCart-Day05-Final")
             .master(master).config("spark.sql.shuffle.partitions", "8")
             .config("spark.sql.adaptive.enabled", "true")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.ansi.enabled", "false").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        logger.info("STAGE 1/5: Member 1 source profiling and ingestion")
        run_profile(spark, raw, reports / "source_profile.csv")
        logger.info("STAGE 2/5: Member 2 data quality and cleansing")
        run_member2(spark, raw, cleaned, rejected, reports, Decimal("500000"))
        logger.info("STAGE 3/5: Member 3 multi-source integration and reconciliation")
        run_member3(spark, raw, cleaned, rejected, data, reports)
        with (reports / "reconciliation_report.csv").open(encoding="utf-8-sig", newline="") as stream:
            checks = list(csv.DictReader(stream))
        if not checks or any(row["status"] not in ("PASS", "INFO") for row in checks):
            raise ValueError("Member 3 reconciliation failed")
        # Read the actual handoff files, preserving the original teammate outputs.
        clean = load_clean_datasets(spark, cleaned)
        rejected_orders = spark.read.parquet(str(rejected / "rejected_orders"))
        rejected_deliveries = spark.read.parquet(str(rejected / "rejected_deliveries"))
        native_integrated = spark.read.parquet(str(data / "integrated" / "integrated_orders"))
        accepted = typed_orders(clean["orders"])
        adapted = adapt_integrated(native_integrated, clean["customers"], clean["deliveries"], rejected_deliveries)
        adapted_path = data / "integrated" / "integrated_orders_parquet"
        adapted.write.mode("overwrite").parquet(str(adapted_path))
        integrated = spark.read.parquet(str(adapted_path))
        n, net = validate_line_contract(accepted, integrated)
        logger.info("INTEGRATION CONTRACT PASS | %s unique order lines | net sales %s", f"{n:,}", net)
        logger.info("STAGE 4/5: Member 4 business analytics and Spark SQL")
        analytics = {}
        if member5_only:
            logger.info("Skipping Member 4 by request; not a complete team run")
        else:
            analytics = run_analytics_stage(spark, integrated, reports, logs)
            sources = load_raw_data(spark, raw)
            sql = run_spark_sql_reports(
                spark, accepted, rejected_orders, integrated, clean["customers"], clean["products"],
                sources["orders"], sources["payments"], sources["deliveries"], reports)
            results = cross_validate_analytics(analytics, sql)
            write_csv(rows_to_df(spark, results, ["report", "matched_rows", "status"]),
                      reports / "team_analytics_cross_validation")
            logger.info("ANALYTICS CROSS-VALIDATION PASS: %s DataFrame/SQL comparisons", len(results))
        logger.info("STAGE 5/5: Member 5 storage, performance and incremental processing")
        run_storage_and_performance(spark, accepted, clean["products"], integrated, analytics, root)
        if verify(raw) != original_hashes:
            raise ValueError("Raw input bytes changed during execution")
        if member5_only:
            logger.info("MEMBER 5 TEST COMPLETED SUCCESSFULLY (Member 4 intentionally skipped)")
        else:
            logger.info("FULL TEAM PIPELINE COMPLETED SUCCESSFULLY")
    except Exception:
        logger.exception("PIPELINE FAILED")
        raise
    finally:
        spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description="QuickCart integrated team pipeline")
    parser.add_argument("--raw-dir", default=None)
    parser.add_argument("--output-root", default=None)
    parser.add_argument("--member5-only", action="store_true")
    parser.add_argument("--master", default="local[4]")
    args = parser.parse_args()
    run(args.raw_dir, args.output_root, args.member5_only, args.master)


if __name__ == "__main__":
    main()
