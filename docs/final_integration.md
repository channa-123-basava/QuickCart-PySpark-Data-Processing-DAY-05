# QuickCart — Final team pipeline integration

Member 5: Nimmanapalli Ukesh Reddy. Review basis: supplied snapshot of main at 784a646.
This integration update preserves Members 1–4 source modules and their native outputs.
The full Spark run and replay must be verified before describing this as final execution evidence.

## Run (Windows CMD + Linux Docker Desktop)

From the cloned project root, verify the approved five source CSVs:
```cmd
python scripts\verify_team_inputs.py
python tests\test_team_input_manifest.py
python tests\test_member5_checkpoint.py
set "QCOUT=%USERPROFILE%\Documents\QuickCart_Final_Results"
if not exist "%QCOUT%" mkdir "%QCOUT%"
docker run --rm -v "%CD%:/work" -v "%QCOUT%:/results" -w /work --entrypoint /opt/spark/bin/spark-submit apache/spark:4.2.1-java21-python3 --master local[4] --driver-memory 2g /work/run_pipeline.py --output-root /results --master local[4]
```
Use a fresh output directory for the first run, not the earlier provisional checkpoint.
After successful completion repeat the same Docker command against the same output directory.
Do not supply --member5-only for the final team execution.

## Integration contract

1. Run the team's profiling script against the shared raw inputs; check all five SHA-256 digests.
2. Run Member 2 validation and cleansing, preserving rejected records and reason reports.
3. Run Member 3 joins and reconciliation with the cleaned tables, keeping native Parquet and exceptions.
4. Produce a typed compatibility view for Members 4 and 5: order_date as date, quantity as integer, decimal unit price/discount, month partition, actual customer master city, order-level payment and delivery metrics. Payment and delivery aggregates are joined only at order grain, not raw event grain. Delivery duration is earliest accepted dispatch to latest accepted delivery; missing dates remain null. Rejected inverted-date event counts are retained separately. The accepted-order line count, keys and core values must match the integrated view exactly.
5. Run Member 4 DataFrame analytics and independent Spark SQL reports. Validate ten corresponding result sets using bidirectional multiset comparison and check both revenue formulas. Member 4 cache timing is informational; its original equality flag only compares result lengths.
6. Run Member 5 storage, physical-plan comparison, performance benchmark and checkpoint-based incremental replay. Verify raw bytes again.

## Acceptance targets (from prior reports, not proof of a new execution)

| Check | Expected |
|---|---:|
| Raw order lines | 100,250 |
| Accepted order lines | 99,154 |
| Rejected order lines | 1,096 |
| Integrated order lines | 99,154 |
| Net sales (INR) | 4,643,579,119.07 |
| Month partitions | 12 |
| Batch 1 (through 2025-06-30) | 49,583 |
| Batch 2 (after 2025-06-30) | 49,571 |
| Final unique order lines | 99,154 |
| Rows added on replay | 0 |
| DataFrame / SQL report comparisons | 10 PASS |

The native Member 3 and adapted analytics metrics may differ from previously published Member 4 standalone results where payment and delivery cleaning or delivery-duration definitions differ. Reports with raw-event validation and accepted-event analytics intentionally use different populations. Do not copy provisional report numbers into final evidence.
Runtime and speedup vary by environment; equal benchmark outputs, not a guaranteed speedup, are the required correctness check.

## Outputs

All generated outputs live beneath the chosen external output root. Raw input and committed teammate artifacts are untouched.

- reports/source_profile.csv, rejection_summary.csv, data_quality_report.csv, integration_summary.csv, reconciliation_report.csv
- reports/member4/ (analytics), reports/spark_sql_* and reports/team_analytics_cross_validation/
- data/cleaned/, data/rejected/, data/integrated/, data/exceptions/
- data/curated/, data/checkpoints/watermark.json
- reports/parquet_validation/, performance_comparison/, batch_reconciliation/, incremental_batch_report/
- logs/pipeline.log, logs/parquet_schema.txt and execution plan logs

Spark CSV output directories contain part-*.csv. Preserve genuine execution screenshots and logs after both runs. Review generated reports before committing only the required files. Do not commit the entire external output tree by accident.
