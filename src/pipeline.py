from __future__ import annotations
import argparse, logging
from pathlib import Path
from .common import project_root, write_csv
from pyspark.sql import SparkSession
from .member1_ingestion import read_source_datasets, profile_sources
from .member2_quality import run_quality_stage
from .member3_integration import run_integration_stage
from .member4_analytics import run_analytics_stage
from .spark_sql_queries import run_spark_sql_reports
from .member5_storage_performance import run_storage_and_performance


def run(raw_dir: str | None = None, output_root: str | None = None, member5_only: bool = False, master: str = "local[4]") -> None:
    root = Path(output_root) if output_root else project_root()
    reports = root / "reports"
    logs = root / "logs"
    logs.mkdir(parents=True, exist_ok=True)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
        handlers=[logging.FileHandler(logs / "pipeline.log", mode="a", encoding="utf-8"), logging.StreamHandler()],
        force=True,
    )
    logger = logging.getLogger("quickcart")
    spark = (SparkSession.builder.appName("QuickCart-Day05")
        .master(master).config("spark.sql.shuffle.partitions","8")
        .config("spark.sql.adaptive.enabled","true").config("spark.sql.session.timeZone","UTC")
        .config("spark.sql.ansi.enabled","false").getOrCreate())
    # Shared starter casts malformed inputs to null for rejection. Spark 4 ANSI mode
    # would throw before the quality stage can quarantine them.
    spark.sparkContext.setLogLevel("WARN")
    try:
        logger.info("STAGE 1/5: distributed data ingestion")
        sources = read_source_datasets(spark, raw_dir)
        profile_sources(spark, sources, reports)
        for name, df in sources.items():
            logger.info("Loaded %s rows from %s", f"{df.count():,}", name)

        logger.info("STAGE 2/5: data quality and cleansing")
        quality = run_quality_stage(spark, sources, reports)
        clean_dir = root / "data" / "clean"
        rejected_dir = root / "data" / "rejected"
        write_csv(quality["accepted_orders"], clean_dir / "accepted_orders")
        write_csv(quality["clean_customers"], clean_dir / "customers")
        write_csv(quality["clean_products"], clean_dir / "products")
        write_csv(quality["rejected_orders"], rejected_dir / "orders")
        write_csv(quality["rejected_customers"], rejected_dir / "customers")
        write_csv(quality["rejected_products"], rejected_dir / "products")
        logger.info("Accepted order lines: %s | Rejected order lines: %s", f"{quality['accepted_orders'].count():,}", f"{quality['rejected_orders'].count():,}")

        logger.info("STAGE 3/5: multi-source integration and reconciliation")
        integration = run_integration_stage(spark, quality, sources, reports)
        integrated = integration["integrated_orders"]
        integrated_dir = root / "data" / "integrated"
        (integrated.write.mode("overwrite").parquet(str(integrated_dir / "integrated_orders_parquet")))
        logger.info("Integrated order lines: %s", f"{integrated.count():,}")

        logger.info("STAGE 4/5: business analytics and window functions")
        if member5_only:
            analytics = {}
            logger.info("Skipping Member 4 analytics for provisional Member 5 test")
        else:
            analytics = run_analytics_stage(spark, integrated, reports)
            sql_outputs = run_spark_sql_reports(
                spark, quality["accepted_orders"], quality["rejected_orders"], integrated,
                quality["clean_customers"], quality["clean_products"],
                sources["orders"], sources["payments"], sources["deliveries"], reports
            )
            logger.info("Generated %s DataFrame analytics and %s Spark SQL outputs", len(analytics), len(sql_outputs))

        logger.info("STAGE 5/5: partitioned Parquet, performance and incremental pipeline")
        storage = run_storage_and_performance(
            spark, quality["accepted_orders"], quality["clean_products"], integrated, analytics, root
        )
        logger.info("Completed storage/performance outputs: %s", ", ".join(storage.keys()))
        logger.info("PIPELINE COMPLETED SUCCESSFULLY")
    except Exception:
        logger.exception("PIPELINE FAILED")
        raise
    finally:
        spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the complete QuickCart Day 05 PySpark pipeline")
    parser.add_argument("--raw-dir", default=None, help="Optional path to source CSV directory")
    parser.add_argument("--output-root", default=None, help="Optional output project root")
    parser.add_argument("--member5-only", action="store_true", help="Run starter stages 1-3 and 5; not final team integration")
    parser.add_argument("--master", default="local[4]")
    args = parser.parse_args()
    run(args.raw_dir, args.output_root, args.member5_only, args.master)

if __name__ == "__main__":
    main()
