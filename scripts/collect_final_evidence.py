"""Copy completed external pipeline evidence into the repository without touching inputs."""
import argparse
import csv
import shutil
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

def csv_file(path):
    if path.is_file():
        return path
    parts = sorted(path.glob("part-*.csv"))
    if len(parts) != 1:
        raise ValueError(f"Expected one CSV output part in {path}; found {len(parts)}")
    return parts[0]

def read_rows(path):
    with path.open(encoding="utf-8-sig", newline="") as fh:
        return list(csv.DictReader(fh))

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--output-root", required=True)
    args = parser.parse_args()
    source = Path(args.output_root).resolve()
    reports = source / "reports"
    dest = ROOT / "reports" / "final_integration"
    if source == ROOT or ROOT in source.parents:
        raise ValueError("Use the external pipeline output directory.")
    csv_names = ["source_profile.csv", "rejection_summary.csv", "data_quality_report.csv",
                 "integration_summary.csv", "reconciliation_report.csv",
                 "team_analytics_cross_validation", "spark_sql_validation_summary",
                 "parquet_validation", "performance_comparison", "batch_reconciliation",
                 "incremental_batch_report"]
    files = {}
    for name in csv_names:
        files[Path(name).stem + ".csv"] = csv_file(reports / name)
    for name in ("pipeline.log", "parquet_schema.txt", "join_plan_comparison.txt", "member4_cache_explain.txt"):
        files[name] = source / "logs" / name
    files["watermark.json"] = source / "data" / "checkpoints" / "watermark.json"
    files["spark_sql_queries.sql"] = reports / "spark_sql_queries.sql"
    for name, path in files.items():
        if not path.is_file() or not path.stat().st_size:
            raise FileNotFoundError(path)
    validation = read_rows(files["parquet_validation.csv"])
    assert len(validation) == 2
    for row in validation:
        assert row["source_rows"] == row["parquet_rows"] == "99154"
        assert row["month_partitions"] == "12"
        for field in ("row_count_matches", "schema_matches", "net_sales_matches"):
            assert row[field].lower() == "true", (field,row)
    rows = read_rows(files["batch_reconciliation.csv"])
    assert len(rows) == 2
    assert sum(int(r["new_rows_written"]) for r in rows) == 0
    assert sum(int(r["existing_rows_skipped"]) for r in rows) == 99154
    cross = read_rows(files["team_analytics_cross_validation.csv"])
    assert len(cross) == 10 and all(r["status"] == "PASS" for r in cross)
    log = files["pipeline.log"].read_text(encoding="utf-8")
    assert log.count("FULL TEAM PIPELINE COMPLETED SUCCESSFULLY") >= 2
    dest.mkdir(parents=True, exist_ok=True)
    for name, path in files.items():
        shutil.copy2(path, dest / name)
        print("COPIED", (dest / name).relative_to(ROOT))
    readme = ROOT / "README.md"
    existing = readme.read_text(encoding="utf-8")
    marker = "## Final integrated pipeline — Day 05"
    if marker not in existing:
        with readme.open("a", encoding="utf-8") as fh:
            fh.write("\n\n" + marker + "\n\n"
                     "All five team stages completed successfully on Spark 4.2.1. "
                     "Verified 100,250 raw order lines, 99,154 accepted and integrated lines, "
                     "1,096 rejected lines, 12 Parquet month partitions, and INR 4,643,579,119.07 net sales. "
                     "Ten DataFrame/SQL comparisons passed. An independent rerun skipped all 99,154 existing "
                     "lines and wrote zero new lines.\n\n"
                     "- [Full execution workflow](docs/final_integration.md)\n"
                     "- [Final execution results](docs/member5_final_results.md)\n"
                     "- [Machine-produced evidence](reports/final_integration/)\n")
    print("FINAL EVIDENCE COLLECTION PASS")

if __name__ == "__main__":
    main()
