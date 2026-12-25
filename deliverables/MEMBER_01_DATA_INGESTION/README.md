# QuickCart — Member 1: Distributed Ingestion & Source Profiling

**Role:** Channabasava, Member 1, Day 05. **Mission 1:** SparkSession, explicit source schemas, all five CSVs, row counts, nulls and malformed values. The shared team dataset was already present on main; it is preserved, verified and used without regeneration. A separate reproducible generator demonstrates how independent synthetic data can be created.

![Member 1 workflow](ARCHITECTURE/member1_workflow.png)

## Verified outcomes (actual independent run)
- Python 3.12.16, Java 21, PySpark 4.0.1, local[2] in a Linux execution environment.
- All five exact shared files match the normalized SHA-256 manifest (Windows CRLF/Linux LF equivalent).
- 233,399 source rows, including 100,250 order lines, 250 exact duplicate order rows.
- 47/47 baseline/structural/integrity validation checks passed; 4/4 focused tests passed.
- Raw inputs and other team stages were not edited; outputs are stored only inside this deliverable.
- The independent demonstration generator produced 100,000 base order lines plus one injected duplicate in a separate temporary folder.

## Execute on Windows (from repository root)
Run `deliverables\MEMBER_01_DATA_INGESTION\run_member1_windows.bat` to execute both steps and save the new local reports under REPORTS/windows_rerun, preserving the independent verification outputs.
Use the already verified Python 3.12 and Java 17 installation. Keep PySpark 4.0.1; the runner supplies a process-local safe date fallback. Do not upgrade packages blindly.

```cmd
set SPARK_HOME=
python deliverables\MEMBER_01_DATA_INGESTION\CODE\member1_ingestion.py
python deliverables\MEMBER_01_DATA_INGESTION\TESTS\test_member1.py
```

To demonstrate generation separately (the output directory must not exist):
```cmd
python deliverables\MEMBER_01_DATA_INGESTION\CODE\generate_demo_data.py --output "%TEMP%\QuickCart_Member1_Demo" --order-lines 100000
```
Do not point the generator at `data/raw`. The demo does not reproduce the team's exact seed, distribution or hashes; never mix it into the integrated team pipeline.

## Deliverables
- CODE: integrated read-only runner and independent synthetic-data generator.
- REPORTS: fresh source profile, schema, source integrity, business-key metrics, 47 checks, execution log, demo generation log, technical daily report, testing/errors, handover, contribution report and evaluator guide.
- TESTS: four focused tests and actual execution result.
- ARCHITECTURE: editable Graphviz source and PNG.
- SCREENSHOTS: user-provided genuine Windows Spark environment screenshot. Additional local screenshots and team video must be captured during the live demonstration. The Linux execution logs are real, not claimed as Windows screenshots.

## Important limits
This is Spark local mode on one machine, not a multi-node cluster. Large source transforms run in Spark; only aggregate profiles and three sample rows per source are collected. A Python CSV structural check and hash verification read the input files on the driver; at much greater scale these checks would need streaming/cloud checksums or distributed manifest tooling. Cleaning, joins, business outputs, partitioned storage and end-to-end team performance are outside this member's scope.
