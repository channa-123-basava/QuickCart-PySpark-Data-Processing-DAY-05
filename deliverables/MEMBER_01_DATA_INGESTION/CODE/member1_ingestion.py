"""Read-only Mission 1 runner, using the team's exact source schemas and rules."""
import argparse
import csv
import hashlib
import json
import logging
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
MEMBER = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from pyspark.sql import functions as F
from scripts.verify_team_inputs import verify
from scripts.profile_data import load_raw_data, profile_dataframe, KEY_COLUMNS
from src.spark_session import create_spark_session


def install_date_compatibility():
    """Provide the missing API only in this Python process, not shared code."""
    if not hasattr(F, "try_to_date"):
        def try_to_date_compat(value, fmt):
            return F.try_to_timestamp(value, F.lit(fmt)).cast("date")
        F.try_to_date = try_to_date_compat
        return "try_to_timestamp + cast(date)"
    return "native try_to_date"


def write_csv(path, rows):
    """Only tiny aggregated reports enter the driver; no raw DataFrame collect."""
    if not rows:
        raise ValueError(f"No report rows for {path.name}")
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(path.suffix + ".tmp")
    with temp.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    temp.replace(path)


def inspect_source_structure(raw_dir, manifest):
    """Check CSV field counts independently; respect quoted CSV fields."""
    result = []
    for name, entry in manifest["files"].items():
        p = raw_dir / name
        with p.open(encoding="utf-8-sig", newline="") as stream:
            reader = csv.reader(stream, strict=True)
            header = next(reader)
            rows = 0
            bad_width = 0
            for row in reader:
                if row:
                    rows += 1
                    bad_width += len(row) != len(header)
        if header != entry["header"] or rows != entry["data_rows"]:
            raise ValueError(f"Header/record count mismatch: {name}")
        result.append({
            "dataset": name, "rows": rows, "columns": len(header),
            "malformed_field_count_rows": bad_width,
            "normalized_sha256": hashlib.sha256(p.read_bytes().replace(b"\r\n", b"\n")).hexdigest(),
        })
    return result


def key_metrics(df, name, column):
    """Count missing keys separately from repeated nonblank business keys."""
    key = F.trim(F.col(column))
    groups = df.select(key.alias("business_key")).groupBy("business_key").count()
    m = groups.agg(
        F.sum(F.when(F.col("business_key").isNull() | (F.col("business_key") == ""), F.col("count")).otherwise(0)).alias("missing"),
        F.sum(F.when(F.col("business_key").isNotNull() & (F.col("business_key") != ""), 1).otherwise(0)).alias("distinct"),
        F.sum(F.when(F.col("business_key").isNotNull() & (F.col("business_key") != "") & (F.col("count") > 1), 1).otherwise(0)).alias("repeated"),
        F.sum(F.when(F.col("business_key").isNotNull() & (F.col("business_key") != "") & (F.col("count") > 1), F.col("count") - 1).otherwise(0)).alias("extra"),
    ).first()
    return {"dataset": name, "business_key": column,
            "missing_key_rows": int(m.missing or 0),
            "distinct_nonblank_keys": int(m.distinct or 0),
            "repeated_key_groups": int(m.repeated or 0),
            "extra_rows_on_repeated_keys": int(m.extra or 0)}


def reference_checks(profiles, path):
    with path.open(encoding="utf-8-sig", newline="") as stream:
        baseline = {r["dataset_name"]: r for r in csv.DictReader(stream, escapechar="\\")}
    checks = []
    fields = ["total_rows", "total_columns", "duplicate_row_count", "distinct_key_count",
              "column_names", "data_types", "null_counts", "invalid_numeric_values", "malformed_date_values"]
    for p in profiles:
        name = p["dataset_name"]
        for field in fields:
            actual = p[field]
            expected = baseline[name][field]
            if isinstance(actual, int):
                expected = int(expected)
            else:
                actual, expected = json.loads(actual), json.loads(expected)
            checks.append({"dataset": name, "check": field, "expected": json.dumps(expected, sort_keys=True),
                           "actual": json.dumps(actual, sort_keys=True), "status": "PASS" if actual == expected else "FAIL"})
    return checks


def run(master, report_dir):
    raw_dir = ROOT / "data" / "raw"
    manifest_path = ROOT / "reports" / "shared_input_manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    before = verify(raw_dir, manifest_path)
    structure = inspect_source_structure(raw_dir, manifest)
    mode = install_date_compatibility()
    print(f"DATE COMPATIBILITY: {mode}", flush=True)
    spark = create_spark_session(app_name="QuickCart_Member1", master=master)
    profiles, keys, schemas = [], [], []
    try:
        print(f"SPARK SESSION: version={spark.version}; master={spark.sparkContext.master}", flush=True)
        datasets = load_raw_data(spark, raw_dir)
        for name, df in datasets.items():
            print(f"PROFILING {name} ...", flush=True)
            profiles.append(profile_dataframe(df, name, KEY_COLUMNS[name]))
            keys.append(key_metrics(df, name, KEY_COLUMNS[name]))
            schemas.append(f"{name}\n{df.schema.simpleString()}\n{df.schema.json()}\n")
            p = profiles[-1]
            print(f"{name}: {p['total_rows']:,} rows, {p['total_columns']} columns; exact duplicate rows={p['duplicate_row_count']}", flush=True)
    finally:
        spark.stop()
    checks = reference_checks(profiles, ROOT / "reports" / "source_profile.csv")
    after = verify(raw_dir, manifest_path)
    checks.append({"dataset": "all", "check": "raw_sha256_unchanged", "expected": "true",
                   "actual": json.dumps(before == after), "status": "PASS" if before == after else "FAIL"})
    checks.append({"dataset": "all", "check": "malformed_csv_row_width", "expected": "0",
                   "actual": str(sum(r["malformed_field_count_rows"] for r in structure)),
                   "status": "PASS" if all(r["malformed_field_count_rows"] == 0 for r in structure) else "FAIL"})
    write_csv(report_dir / "source_profile.csv", profiles)
    write_csv(report_dir / "source_file_integrity.csv", structure)
    write_csv(report_dir / "business_key_profile.csv", keys)
    write_csv(report_dir / "validation_summary.csv", checks)
    (report_dir / "schema_report.txt").write_text("\n".join(schemas), encoding="utf-8")
    passed = sum(c["status"] == "PASS" for c in checks)
    print(f"TOTAL SOURCE ROWS: {sum(p['total_rows'] for p in profiles):,}", flush=True)
    print(f"VALIDATION: {passed}/{len(checks)} checks passed", flush=True)
    if passed != len(checks):
        raise RuntimeError("Baseline checks failed; see validation_summary.csv")
    print("MEMBER 1 INGESTION AND PROFILING PASSED; RAW FILES UNCHANGED.", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--master", default="local[2]")
    parser.add_argument("--report-dir", type=Path, default=MEMBER / "REPORTS")
    args = parser.parse_args()
    if args.report_dir.resolve() == (ROOT / "reports").resolve():
        parser.error("Do not write to the team's shared reports directory.")
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")
    run(args.master, args.report_dir.resolve())
