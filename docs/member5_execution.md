# QuickCart Member 5 - storage, performance and pipeline

This overlay owns only the Member 5 modules, a checkpoint helper, test, and this document. Use the team's shared raw files and starter code unchanged for provisional testing; run the final pipeline using committed versions of Members 1-4. No source CSVs or generated outputs are included in this overlay.

## Run
From the full shared kit (not an empty branch):
```cmd
python tests\test_member5_checkpoint.py
python run_pipeline.py --member5-only --output-root "%USERPROFILE%\Documents\QuickCart_Member5_Results"
```
Repeat the exact same command and output root to demonstrate committed batch replay. The first run publishes two date-range batches; the second verifies existing output content and writes zero new rows. Use a separate output root for final integration when teammates' outputs have changed. Remove `--member5-only` for all five stages.

Spark 4 enables ANSI casts by default. The starter Member 2 code needs malformed values to become null so it can report them. The runner explicitly disables ANSI mode for this compatibility reason; do not use this setting as a substitute for validation. The local session uses four worker threads and eight shuffle partitions; use `--master local[2]` if resources are limited.

## Storage and validation (Mission 6)
Accepted and integrated order-line outputs use Parquet partitioned by order_month. Read-back checks require matching counts, distinct non-null keys, named field types, and net sales; nullability metadata and column order can differ in Parquet. Actual month-partition directories are counted.

## Performance (Mission 7 / T05)
For recent orders (after 2025-06-30), compare the regular nonbroadcast join (AQE and automatic broadcast disabled) with explicit broadcast of the small, unique product master. Early filter and column selection are shown; Catalyst may also push down the baseline filter. The same output rows and aggregate control results must agree. Warm both arms, then time three alternating runs; report median seconds and execution plans. Runtime is measured, not guaranteed to improve. Configuration restored afterward.

## Incremental and rerun (Mission 9 / A2 / T08)
The fixed shared dataset is divided at 2025-06-30. Batch 1 records the latest successfully processed order date; Batch 2 is newer and advances the watermark after read-back. Each committed batch is immutable in data/curated/incremental_demo/batch1 or batch2 (partitioned by order_month). The local checkpoint JSON is published atomically after the data is written and verified. The committed data is the union of the two batch locations. A failed uncommitted batch can be overwritten on retry. A committed batch is checked exactly against its expected rows and never overwritten. Reruns verify equality and skip existing rows, keeping the original watermark and counts. Changed historical payloads are deliberately rejected rather than silently overwritten. This is a bounded, single-writer two-batch demonstration, not a general CDC system or distributed transaction mechanism.

## Evidence locations (under the chosen output root)
- data/curated/accepted_order_lines_parquet and integrated_orders_parquet
- data/checkpoints/watermark.json
- reports/parquet_validation/part-*.csv
- reports/performance_comparison/part-*.csv
- reports/batch_reconciliation/part-*.csv
- reports/incremental_batch_report/part-*.csv
- logs/join_plan_comparison.txt, parquet_schema.txt and pipeline.log

## Verified execution results

- Spark 4.2.1 running in Docker/Linux.
- Checkpoint tests: 2 passed.
- Source orders: 100250; accepted: 99154; rejected: 1096.
- Parquet validation: PASS; 12 monthly partitions per dataset.
- First run performance improvement: 35.55 percent.
- Second run performance improvement: 25.38 percent.
- Incremental batches: 49583 and 49571 records.
- Pipeline rerun: 0 new records; 99154 existing records skipped.
- Final watermark: 2025-12-31.
- Final team integration pending; tested using shared starter modules.
- Execution reports are available in reports/member5/.
