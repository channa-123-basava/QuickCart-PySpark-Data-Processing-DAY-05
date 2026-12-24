# QuickCart Day 05 — Setup and execution

## Current project status

The Member 5 storage/performance implementation and its provisional test evidence are merged.
The tested workload used the shared starter CSVs and the starter implementations of stages 1–3;
stage 4 was intentionally skipped. Final end-to-end integration awaits the committed Member 1–4 modules,
shared helper and verified source files. The current merged repository is not yet standalone-runnable.

The architecture diagram in this directory depicts the intended complete workflow; it does not
represent a completed final team execution.

## Verified environment

- Docker Desktop in Linux-container mode (Windows host)
- Apache Spark 4.2.1, Java 21, official image `apache/spark:4.2.1-java21-python3`
- Local execution: 4 threads, driver memory 2 GB, 8 shuffle partitions
- The native Windows PySpark 4.2.0 calculation test worked, but writing failed because Hadoop 3.5.0's
  Windows native DLL was missing. Linux containers avoided that error without modifying the source files.
- `requirements.txt` preserves the starter dependency declaration. The verified runtime is the Docker image above;
  other PySpark versions have not been tested by Member 5.

## Required handoff

Before running the final project, ensure the repository contains `src/common.py`,
`src/member1_ingestion.py`, `src/member2_quality.py`, `src/member3_integration.py`,
`src/member4_analytics.py`, and `src/spark_sql_queries.py` with the agreed starter interfaces,
plus the five CSV files in `data/raw/`, the manifest and `scripts/verify_dataset.py`.
Do not replace a teammate's implementation with the starter version without agreement.

Expected source counts: orders 100,250; customers 15,000; products 1,500;
payments 58,568; deliveries 58,081. Verify their hashes against the team manifest.

## Windows CMD

From a complete repository checkout, or the shared kit with the Member 5 overlay for provisional testing:

```cmd
python scripts\verify_dataset.py
python tests\test_member5_checkpoint.py
docker info --format "{{.OSType}}"
docker pull apache/spark:4.2.1-java21-python3
set "QCOUT=%USERPROFILE%\Documents\QuickCart_Final_Results"
mkdir "%QCOUT%"
```

Docker must report `linux`. The following command runs all five stages after the final handoff.
For a provisional starter-only test, append `--member5-only` and use a separate output folder.

```cmd
docker run --rm -v "%CD%:/work" -v "%QCOUT%:/results" -w /work --entrypoint /opt/spark/bin/spark-submit apache/spark:4.2.1-java21-python3 --master local[4] --driver-memory 2g /work/run_pipeline.py --output-root /results --master local[4]
```

Repeat the same command against the same output folder to verify safe rerun. Do not remove the checkpoint.
Use a fresh output root if teammate data/logic changes. The standalone two-batch demo rejects historical changes.

## Verified Member 5 provisional results

| Metric | First run | Rerun |
|---|---:|---:|
| Source order lines | 100,250 | 100,250 |
| Accepted / integrated order lines | 99,154 | 99,154 |
| Rejected order lines | 1,096 | 1,096 |
| Parquet monthly partitions per output | 12 | 12 |
| Net sales (accepted and integrated) | 4,643,579,119.07 | 4,643,579,119.07 |
| Baseline join median (s) | 0.4023 | 0.6171 |
| Broadcast join median (s) | 0.2593 | 0.4605 |
| Time reduction | 35.55% | 25.38% |
| Incremental new rows | 99,154 | 0 |
| Incremental existing rows skipped | 0 | 99,154 |
| Final committed rows | 99,154 | 99,154 |
| Internal replay rows added | 0 | 0 |

Checkpoint unit tests: 2 passed. Parquet read-back and exact join equivalence checks passed.
Watermark: 2025-12-31. Batch 1: 49,583 rows. Batch 2: 49,571 rows.
These timings describe the actual local test only and are not universal performance guarantees.

## Outputs and submission

- `data/curated/`: partitioned accepted, integrated and committed incremental Parquet datasets
- `data/checkpoints/watermark.json`: persistent committed batch state
- `reports/parquet_validation/`, `performance_comparison/`, `batch_reconciliation/` and
  `incremental_batch_report/`: generated Spark CSV directories
- `logs/`: execution log, schema and join plans

For the provisional run, the generated data remain in the external Docker output folder. The merged
repository stores evidence from both runs in `reports/member5/` and labeled reconstructed evidence
images in `docs/screenshots/member5/`. These images are not original screen captures.
Submit actual final Parquet outputs, checkpoint, final reconciliations, business outputs and logs
after integration, using the team's agreed delivery location.

See [Member 5 execution notes](member5_execution.md) for design and limitations.
